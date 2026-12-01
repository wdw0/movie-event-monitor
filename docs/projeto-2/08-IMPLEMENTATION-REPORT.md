# 08 — Relatório de implementação

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | 01/12/2026

Este relatório descreve o que foi **efetivamente implementado e executado**. Todos os números citados vêm de execuções reais (build Docker, `TopologyTestDriver` e Docker Compose com três brokers) feitas em 01/12/2026. Decisões e simplificações estão em [07-FINAL-SIMPLIFICATIONS.md](07-FINAL-SIMPLIFICATIONS.md).

---

## 1. Resumo

- Uma única aplicação Kafka Streams (`MovieStreamsApp`) detecta as quatro situações aprovadas — S01 `MOVIE_TRENDING`, S02 `POPULARITY_SURGE`, S03 `MOVIE_RESURGENCE` e S05 `MOVIE_RECEPTION_DIVERGENCE` — com três ramificações: comparação consecutiva (S01), agregação **Hopping** compartilhada (S02 e S05) e agregação **Tumbling** (S03).
- Allen: **Before** na S03 e **Overlaps** (estrito) na S05, sempre aplicados por um `filter` depois do Join, sobre os instantes da primeira e da última observação de cada janela.
- Ambientes real e simulado isolados por tópicos, `application.id`, grupo do dashboard, estado e serviços (`--profile sim` / `--profile real`).
- Simulador determinístico com cinco filmes fictícios (quatro cenários + controle). Execução integrada: **24 eventos compostos** (S01×1, S02×11, S03×1, S05×11), exatamente os previstos por um cálculo independente, e nenhum para o filme neutro.
- **35 testes JUnit, 0 falhas**, incluindo 12 testes de topologia com `TopologyTestDriver`.
- Continuidade após falha verificada no cenário testado: com o Kafka Streams **morto com SIGKILL** no meio da simulação e o volume de estado local mantido, o sistema terminou com os mesmos 24 eventos, sem perdas e sem duplicatas observadas, inclusive pares S03/S05 cujo primeiro lado foi detectado antes da queda. O teste não isola a restauração exclusivamente pelo changelog nem comprova exactly-once.
- Dashboard do colega reaproveitado e adaptado: mostra os quatro eventos, evidências e intervalos, o ambiente ativo e não recalcula nenhuma regra.

## 2. Componentes

### Preservados

Infraestrutura de três brokers KRaft, `Dockerfile` (imagem única), `config/Json`, `config/KafkaSupport.producer`, `TmdbClient` (mapa de gêneros), `DashboardServer` e `KafkaMonitor` (HTTP e estado do cluster), interface em `src/main/resources/static/`, `MovieInterval`, a estrutura de teste com `TopologyTestDriver` e o código dos consumidores legados (desativados no Compose).

### Modificados

| Arquivo | Mudança |
|---|---|
| `config/Config.java` | `MONITOR_MODE` (`sim`/`real`) define tópicos, `application.id`, grupo e fonte; `threshold()` lê limiares como `BigDecimal` positivo. |
| `model/MovieEvent.java` | Mesmos campos do P1 + `eventId`, `schemaVersion`, `source`; fábrica `observation(...)` com ID determinístico. |
| `model/MovieAlertEvent.java` | + `eventId`, `schemaVersion`, `source`, `detectedAt`. |
| `streams/MovieStreamsTopology.java` | Reescrita: S01 endurecida, Hopping compartilhada (S02/S05), Tumbling (S03), Joins e Allen. Situações fora do escopo removidas. |
| `streams/MovieStreamsApp.java` | `properties()` centralizado, at-least-once, handler de desserialização, retenção de changelog no modo sim. |
| `streams/JsonSerde.java` | Leitura estrita (campo ausente não vira zero). |
| `streams/AllenIntervalAlgebra.java` | + `before`. |
| `streams/model/TrendState.java` | Estado S01: anterior, atual e resultado explícito da transição. |
| `producer/SyntheticMovieGenerator.java` / `SyntheticMovieProducer.java` | Simulador do colega reescrito: cenários em event-time, termina ao fim. |
| `producer/MovieProducer.java` / `TmdbClient.java` | Contrato v2, um instante por consulta, 30 min / 5 páginas. |
| `dashboard/DashboardState.java`, `DashboardConsumer.java`, `DashboardServer.java` | Sem regras locais; deduplicação por `eventId`; releitura dos tópicos ao iniciar; saída limpa do grupo. |
| `static/index.html`, `app.js`, `styles.css` | Quatro tipos, evidências, intervalos, indicador de ambiente. Sem reformulação visual. |
| `docker-compose.yml`, `Dockerfile`, `.env.example`, `scripts/create-topics.sh` | Perfis `sim`/`real`, tópicos `sim.*`, volumes de estado, legados removidos, criação automática de tópicos desligada. |

### Adicionados

`streams/CepRules.java` (regras puras), `streams/CepEvents.java` (montagem dos eventos), `streams/ObservationValidator.java`, `streams/LoggingDeserializationHandler.java`, `streams/model/WindowSummary.java`, `streams/model/IntervalPair.java`, `scripts/reset-sim.sh`, testes `CepRulesTest` e novos casos em `MovieStreamsTopologyTest`, `DashboardStateTest`, `AllenIntervalAlgebraTest`, `SyntheticMovieGeneratorTest`.

### Removidos

`HIGH_RATING_STREAK`, `POPULARITY_RATING_OVERLAP`, `MetricEpisodeState`, `RatingStreakState`, `PopularityWindowState` (máquina de estados de episódios — fora do escopo).

---

## 3. Conceitos usados (base para a defesa)

**KStream × KTable.** Um `KStream` é uma sequência de fatos independentes ("o filme 42 foi observado com popularidade 50 às 10h"). Uma `KTable` é o estado mais recente por chave ("a última situação conhecida do filme 42"). Uma agregação transforma um stream em tabela; `toStream()` transforma cada atualização da tabela de volta em evento.

**Stateless × stateful.** `filter`, `mapValues`, `selectKey` e `peek` olham apenas o registro atual (stateless). `aggregate`, `suppress` e `join` precisam lembrar registros anteriores (stateful) e guardam esse estado em **State Stores**.

**GroupByKey e Aggregate.** `groupByKey` agrupa registros com a mesma chave (aqui, `movieId`) sem reparticionar, porque a chave já é o filme. `aggregate` mantém um acumulador por chave (ou por chave e janela) e o atualiza a cada registro.

**State Store e changelog.** Os stores do `aggregate` e dos joins são persistentes em disco local (RocksDB, o padrão do Kafka Streams). O buffer do `suppress` é mantido em memória. Todos registram suas mudanças em um tópico interno *changelog*, a partir do qual o estado pode ser reconstruído se o disco local for perdido. No teste com SIGKILL o volume local foi mantido; por isso o teste demonstra continuidade, mas não isola a restauração exclusivamente pelo changelog.

**Event-time × stream-time.** Event-time é o instante em que a observação foi feita (`timestamp`). Stream-time é o maior event-time já visto pela tarefa; ele só avança quando chegam registros. O relógio de parede não fecha janelas.

**Hopping × Tumbling.** Tumbling: janelas fixas, sem sobreposição (um dia = uma janela). Hopping: janelas de tamanho fixo que avançam em passos menores que o tamanho (24h a cada 6h), então cada observação pertence a quatro janelas. A sobreposição reduz o efeito de fronteira, ao custo de mais resultados.

**Grace period e Suppress.** O grace (1h) é a tolerância a atrasos: uma janela `[início, fim)` aceita registros até o stream-time alcançar `fim + 1h`; depois disso ela fecha e atrasos são descartados. Sem `suppress`, cada atualização da janela seria emitida; com `suppress(untilWindowCloses)` sai **um único resultado final por janela**, quando ela fecha.

**Stream-stream Inner Join.** Junta dois streams com a mesma chave cujos timestamps estão a no máximo X de distância (7 dias na S03, 24h na S05). "Inner" significa que só sai resultado quando os dois lados existem. Os dois lados precisam estar co-particionados, por isso o Kafka Streams cria tópicos de *repartition* depois do `selectKey`.

**Allen.** Relações entre dois intervalos A e B. *Before*: `A.fim < B.início`. *Meets*: `A.fim = B.início`. *Overlaps*: `A.início < B.início < A.fim < B.fim`. *Equals*, *During* e *Overlapped-by* são outras relações, rejeitadas aqui.

**Join ≠ Allen.** A condição temporal do Join só diz "os fins estão a até X de distância" — é simétrica e não sabe qual veio primeiro. Por isso o Join produz *candidatos*, e um `filter` posterior verifica a relação de Allen sobre os quatro extremos.

---

## 4. Topologias implementadas

Os nomes entre crases são os nós reais do `Topology.describe()` (apêndice A). Uma única fonte (`read-observations`) e um único filtro de validação (`validate-observation`) alimentam as três ramificações.

```mermaid
flowchart TD
  IN[(sim.movie-events / movie-events)] --> V[filter validate-observation]
  V --> S01[S01: groupByKey → aggregate]
  V --> H[Hopping 24h / 6h: aggregate → suppress]
  V --> T[Tumbling 24h: aggregate → suppress]
  H --> S02[S02: filter surge]
  H --> RD[filter queda de avaliação]
  S02 --> J5[Inner Join 24h]
  RD --> J5
  J5 --> O5[filter Allen Overlaps → S05]
  T --> D[filter queda]
  T --> G[filter crescimento]
  D --> J3[Inner Join 7 dias]
  G --> J3
  J3 --> O3[filter Allen Before + recuperação → S03]
  S01 --> OUT[(sim.movie-derived-events / movie-derived-events)]
  S02 --> OUT
  O5 --> OUT
  O3 --> OUT
```

Entrada comum a todas: observações `MOVIE_UPDATE` (chave `movieId`) com `popularity`, `rating`, `voteCount`, `timestamp` (event-time) e os campos v2 (`eventId`, `schemaVersion = 2`, `source`). O filtro de validação descarta, com log, contrato antigo, fonte de outro ambiente, chave divergente do `movieId`, popularidade negativa, nota fora de 0–10, votos negativos e timestamp ausente. JSON ilegível é descartado antes, pelo `LoggingDeserializationHandler`.

### 4.1 S01 — MOVIE_TRENDING

1. **Objetivo.** Migrar para o Kafka Streams o evento composto do Projeto 1: pelo menos dois de três indicadores crescem entre observações consecutivas (popularidade ≥ +5, votos ≥ +100, avaliação ≥ +0,5).
2. **Entrada.** Observações validadas.
3. **Operadores.**

```mermaid
flowchart LR
  V[validate-observation] --> A["groupByKey + aggregate<br/>s01-compare-with-previous<br/>(store s01-previous-observation-store)"]
  A --> T[toStream<br/>s01-transitions] --> F[filter<br/>s01-filter-confirmed] --> M[mapValues<br/>s01-build-event] --> P[peek s01-log] --> O[to s01-write]
```

4. **Responsabilidades.** `groupByKey` agrupa por filme; `aggregate` compara a observação com a anterior e guarda o resultado da transição; `toStream` emite cada transição; `filter` mantém só as confirmadas; `mapValues` monta o evento com as evidências; `peek` registra no log.
5. **Justificativa.** A regra depende só da observação anterior, então basta um acumulador por chave — não há janela. `aggregate` (e não `reduce`) porque o estado tem formato diferente da entrada (anterior + atual + resultado). Cache desligado (`withCachingDisabled`) para que duas confirmações seguidas não sejam fundidas em uma.
6. **Estado.** `TrendState(previous, current, confirmed)` no store `s01-previous-observation-store` (changelog compactado).
7. **Semântica temporal.** Sem janela. Observação com `timestamp ≤` o último aceito é rejeitada: não altera a base e zera `confirmed`, então nada é reemitido. Comparações em `BigDecimal` (7,7 → 8,2 vale exatamente +0,5).
8. **Evento produzido.** `MOVIE_TRENDING`, uma emissão por par consecutivo positivo, com valores anterior/atual, instantes e `matchedIndicators`.
9. **Alternativas descartadas.** Janela temporal (a regra original não tem duração); HashMap em memória como no P1 (perde estado no reinício); Processor API (a DSL basta).
10. **Limitações.** A sensibilidade depende da frequência de coleta (30 s no P1, 30 min agora no ambiente real); crescimentos graduais abaixo do limiar a cada passo não disparam; não há controle de episódios.

### 4.2 S02 — POPULARITY_SURGE

1. **Objetivo.** Crescimento intenso de popularidade dentro de 24h: ΔP ≥ 20, crescimento ≥ 50%, popularidade final ≥ 40, base positiva, ≥ 12 observações distintas e ≥ 6h entre a primeira e a última.
2. **Entrada.** Observações validadas.
3. **Operadores.**

```mermaid
flowchart LR
  V[validate-observation] --> W["groupByKey + windowedBy Hopping 24h/6h/grace 1h<br/>aggregate hopping-aggregate<br/>(hopping-summary-store)"]
  W --> S["suppress untilWindowCloses<br/>hopping-final-result"] --> T[toStream] --> MW[mapValues<br/>attach-window-bounds] --> K[selectKey movieId]
  K --> F[filter<br/>s02-filter-popularity-surge] --> M[mapValues s02-build-event] --> O[to s02-write]
  F --> J5[(para o Join da S05)]
```

4. **Responsabilidades.** `windowedBy` define as janelas; `aggregate` mantém primeira e última observação **por event-time** e o conjunto de instantes distintos (`WindowSummary`); `suppress` segura o resultado até a janela fechar; `mapValues` copia as fronteiras da janela para o valor; `selectKey` volta a chave para `movieId`; `filter` aplica a regra; `mapValues` monta o evento.
5. **Justificativa.** Hopping capta crescimentos que atravessam a meia-noite. `aggregate` e não `count`, porque precisamos de valores iniciais e finais, e não só da quantidade. `suppress` evita resultados preliminares. Avanço de 6h (decisão D1) mantém a sobreposição com um número administrável de eventos.
6. **Estado.** `hopping-summary-store` (janelas, retenção 48h) e `hopping-final-result-store` (buffer do Suppress, mantido em memória), ambos com changelog.
7. **Semântica temporal.** Janelas UTC `[início, fim)` alinhadas a 00h/06h/12h/18h; fecham quando o stream-time alcança `fim + 1h`. Atraso dentro do grace atualiza a janela; depois dela, é descartado (testado). Duplicatas (mesmo instante) contam uma vez. O timestamp do resultado é o da **última observação** (validado em teste).
8. **Evento produzido.** `POPULARITY_SURGE`, um por janela fechada positiva, com janela nominal, intervalo observado, valores, crescimento absoluto/percentual e contagem.
9. **Alternativas descartadas.** Tumbling (perde crescimentos entre dois dias); avanço de 1h (22 eventos para um único surto no cenário de teste); emissão sem Suppress.
10. **Limitações.** Um mesmo surto gera vários eventos (4 no cenário simulado), um por janela — não são episódios independentes; não há garantia de cobertura uniforme dentro da janela.

### 4.3 S05 — MOVIE_RECEPTION_DIVERGENCE

1. **Objetivo.** Crescimento de popularidade (A = S02) que se **sobrepõe** a uma queda da avaliação média (B: queda ≥ 0,5 e ≥ +100 votos líquidos, com a mesma suficiência).
2. **Entrada.** Os resultados finais da mesma agregação Hopping da S02 (sem agregação duplicada).
3. **Operadores.**

```mermaid
flowchart LR
  K[hopping-key-by-movie] --> A[filter s02-filter-popularity-surge]
  K --> B[filter s05-filter-rating-decline]
  A --> RA[(repartition left)] --> J["Inner Join ±24h, grace 26h<br/>(s05-join-store)"]
  B --> RB[(repartition right)] --> J
  J --> F[filter s05-filter-allen-overlaps] --> M[mapValues s05-build-event] --> O[to s05-write]
```

4. **Responsabilidades.** Dois `filter` classificam os resumos (A e B); o `join` reúne pares do mesmo filme com fins a até 24h; o `filter` exige `A.início < B.início < A.fim < B.fim` com os instantes observados; `mapValues` monta o evento.
5. **Justificativa.** Inner Join porque os dois comportamentos são necessários. A relação de Allen não é feita pelo Join (que é simétrico); é feita depois, explicitamente. Reaproveitar a Hopping evita um segundo estado igual.
6. **Estado.** Os dois *join stores* (`s05-join-store-this/other`) com changelog, além dos stores da Hopping.
7. **Semântica temporal.** Join com distância entre timestamps (fins observados) de até 24h; grace de 26h. O evento sai com timestamp = maior dos dois fins (validado). Same-window (*Equals*), *Meets*, *During*, *Overlapped-by* e *Before* são rejeitados (testados).
8. **Evento produzido.** `MOVIE_RECEPTION_DIVERGENCE`, um por par válido, com os dois intervalos (janela e observado), valores e o trecho sobreposto.
9. **Alternativas descartadas.** Comparar A e B na mesma janela (seria *Equals*, sem composição temporal); máquina de estados de episódios (fora do escopo).
10. **Limitações.** Pares múltiplos: 11 para um único filme no cenário simulado; o Overlaps se refere a intervalos de análise e não identifica causa.

### 4.4 S03 — MOVIE_RESURGENCE

1. **Objetivo.** Queda relevante (A: −20 e −30% num dia) seguida, em outro dia, de crescimento relevante (B: +20 e +30%), com B terminando em até 7 dias após A, popularidade final ≥ 40 e recuperação ≥ 50% da perda.
2. **Entrada.** Observações validadas.
3. **Operadores.**

```mermaid
flowchart LR
  V[validate-observation] --> W["groupByKey + windowedBy Tumbling 24h/grace 1h<br/>aggregate tumbling-aggregate"]
  W --> S[suppress tumbling-final-result] --> T[toStream] --> MW[mapValues attach-window-bounds] --> K[selectKey movieId]
  K --> D[filter s03-filter-popularity-decline] --> RD[(repartition left)] --> J["Inner Join ±7 dias, grace 26h<br/>(s03-join-store)"]
  K --> G[filter s03-filter-popularity-growth] --> RG[(repartition right)] --> J
  J --> F[filter s03-filter-allen-before-and-recovery] --> M[mapValues s03-build-event] --> O[to s03-write]
```

4. **Responsabilidades.** Uma única agregação diária; dois `filter` classificam queda e crescimento; o `join` reúne pares do mesmo filme; o `filter` exige `A.fim < B.início` (Before), horizonte de 7 dias, final ≥ 40 e recuperação = `100 × (B.final − A.final) / (A.inicial − A.final) ≥ 50%`.
5. **Justificativa.** Tumbling porque cada dia é um comportamento independente e evita pares sobrepostos. O Join é por chave; a ordem temporal (queda antes do crescimento) é responsabilidade do Allen Before.
6. **Estado.** `tumbling-summary-store`, `tumbling-final-result-store` e `s03-join-store-this/other`.
7. **Semântica temporal.** Dias UTC; fecham em `fim + 1h`; Join de 7 dias entre os fins observados; timestamp do evento = fim do crescimento.
8. **Evento produzido.** `MOVIE_RESURGENCE`, um por par válido, com os dois intervalos e `recoveryPercentage`.
9. **Alternativas descartadas.** Exigir estabilidade intermediária ou retorno integral (não aprovados); FSM.
10. **Limitações.** Variações dentro do mesmo dia não são vistas; o par não significa que A seja a queda mais recente nem B a primeira recuperação.

---

## 5. Decisões técnicas adotadas

Resumo — detalhes e justificativas no documento 07.

| Tema | Decisão |
|---|---|
| Garantia | at-least-once; `eventId` determinístico; dashboard deduplica. |
| Precisão | `BigDecimal.valueOf` nas regras; percentuais sem divisão; limiares positivos lidos na inicialização. |
| Timestamps | Sem Processor API: agregação, Suppress e repartição preservam o fim observado; Join emite o maior. Validado nos testes e no Kafka real. |
| Grace / retenção | Agregações: grace 1h, retenção 48h. Joins: grace 26h. |
| Falhas de leitura | `LoggingDeserializationHandler` + `filter` de validação; sem DLQ. |
| Isolamento | `MONITOR_MODE` + perfis do Compose; tópicos, `application.id`, grupos e volumes separados. |
| Modo sim | Tópicos `sim.*` com `retention.ms=-1` e changelogs de janela com retenção longa (event-time fixo em jan/2026). |
| Brokers | Criação automática de tópicos desligada. |
| Dashboard | Releitura dos tópicos ao iniciar; protocolo de grupo KIP-848; fechamento limpo do consumidor. |

Tópicos internos criados pelo Kafka Streams (observados no reset do ambiente sim): 9 changelogs (`s01-previous-observation-store`, `hopping-summary-store`, `hopping-final-result-store`, `tumbling-summary-store`, `tumbling-final-result-store`, `s05-join-store-this/other-join-store`, `s03-join-store-this/other-join-store`) e 4 repartitions (`s05-join-left/right`, `s03-join-left/right`), todos prefixados por `movie-monitor-v2-sim-`.

---

## 6. Resultados dos testes

Execução: `docker build --target build .` em 01/12/2026 — **35 testes, 0 falhas, 0 erros**.

| Classe | Testes | O que cobre |
|---|---|---|
| `CepRulesTest` | 8 | Limites exatos S01 (7,7→8,2), S02 (40→60 = +20 e +50%), S03 (−30%/+30%, recuperação de 50% exatos, 7 dias exatos), S05 (−0,5 e +100 votos); base zero; 11 observações; 5h30 de cobertura; duplicata e chegada fora de ordem; Allen dentro das regras. |
| `AllenIntervalAlgebraTest` | 2 | Overlaps × Equals, Meets, During, Overlapped-by, Before, Starts, Finished-by; Before × Meets, Overlaps, After. |
| `MovieStreamsTopologyTest` | 12 | Topologia real com `TopologyTestDriver` (ver abaixo). |
| `DashboardStateTest` | 5 | Sem regras locais; deduplicação por `eventId`; contrato antigo e outro ambiente ignorados; última observação por event-time; evento antes da observação. |
| `SyntheticMovieGeneratorTest` | 1 | Determinismo, ordem cronológica, validade e títulos `[SIM]`. |
| `InterestRulesTest`, `TmdbClientGenresTest` | 7 | Legados mantidos. |

Casos do `MovieStreamsTopologyTest`:

| Teste | Resultado verificado |
|---|---|
| `s01FirstObservationOnlyInitializesState` | Primeira observação não emite. |
| `s01EmitsAtExactDecimalLimitsWithEvidenceAndEventTime` | 7,7→8,2 emite com três indicadores; timestamp Kafka = observação atual; `eventId` esperado. |
| `s01OneCriterionDoesNotEmitAndConsecutiveConfirmationsEmitTwice` | Um critério não emite; duas confirmações seguidas = dois eventos. |
| `s01RejectsDuplicateAndOlderObservationsWithoutReemitting` | Duplicata e observação antiga não reemitem e não viram base. |
| `s01ComparesWithTheActualPreviousObservation` | Compara com a anterior real, mesmo após uma queda. |
| `invalidRecordsAreDiscardedWithoutStoppingTheTopology` | JSON inválido, contrato v1, fonte TMDB no modo sim, chave divergente e popularidade negativa são descartados; a topologia continua. |
| `s02EmitsOnlyFinalResultsAfterEachWindowCloses` | Nada antes do fechamento; janela `[-12h, 12h)` sai só quando o stream-time chega a 13h; intervalo observado ≠ fronteira; timestamp = fim observado; três janelas sobrepostas = três eventos. |
| `s02CountsRepeatedInstantsOnlyOnce` | 11 instantes distintos (com repetições) não confirmam; 12 confirmam. |
| `s02LateObservationCountsWithinGraceAndIsDroppedAfterIt` | Atraso às 24h30 entra na janela `[0h, 24h)`; às 25h30 é descartado. |
| `simulatorScenariosProduceTheExpectedCompositeEvents` | Os 24 eventos esperados; `eventId` únicos; Overlaps estrito; timestamp do Join = maior dos fins; S03 com recuperação de 75%. |
| `joinsOnlyCorrelateBehavioursOfTheSameMovie` | Comportamentos de filmes diferentes nunca formam par. |
| `s03RejectsInsufficientRecoveryAndGrowthBeforeDecline` | Recuperação de 36,7% e crescimento antes da queda não emitem. |

### Execução integrada (Docker Compose, 3 brokers, 3 partições)

| Verificação | Resultado |
|---|---|
| Demonstração sim do zero | 24 eventos (S01×1, S02×11, S03×1, S05×11), 1225 observações, 5 filmes, 0 duplicatas. Simulação ≈ 1 min (245 passos × 250 ms). |
| Recuperação de estado | Streams morto com `docker kill` no dia 1 simulado e religado 10 s depois: 9 eventos antes + 15 depois = 24, sem duplicatas. Pares S05 e o par S03 combinaram um lado detectado **antes** da queda com o outro **depois**: o estado sobreviveu ao reinício. Como o volume local foi mantido, o teste não isola a restauração exclusivamente pelo changelog nem comprova exactly-once. |
| Isolamento real × sim | Os dois ambientes rodando ao mesmo tempo: o real recebeu 100 observações da TMDB (93 distintas; 7 repetidas entre páginas do Discover reconhecidas pelo `eventId`) e 0 eventos compostos; o sim continuou com os mesmos 24. |
| Dashboard | Reinício reconstrói a projeção a partir dos tópicos (24 eventos, 1225 observações). Captura conferida em Chrome headless. |
| Repetição da demonstração | Passos do `reset-sim.sh` executados individualmente (reset da aplicação, recriação dos tópicos `sim.*`, remoção do volume) e nova execução com o mesmo resultado. |

---

## 7. Exemplos JSON reais (tópico `sim.movie-derived-events`)

**S01 — MOVIE_TRENDING**

```json
{"eventType":"MOVIE_TRENDING","movieId":900001,"title":"[SIM] Estrela em Ascensão (S01)",
 "timestamp":"2026-01-05T10:00:00Z",
 "details":{"previousObservedAt":"2026-01-05T09:30:00Z","observedAt":"2026-01-05T10:00:00Z",
   "previousPopularity":20.0,"currentPopularity":25.0,"previousVoteCount":100,"currentVoteCount":200,
   "previousRating":7.7,"currentRating":8.2,"matchedIndicators":["popularity","voteCount","rating"],
   "thresholds":{"trendPopularityIncrease":5.0,"trendVoteIncrease":100,"trendRatingIncrease":0.5}},
 "eventId":"MOVIE_TRENDING:SIMULATION:900001:1767607200000","schemaVersion":2,"source":"SIMULATION",
 "detectedAt":"2026-12-01T18:16:28.566568761Z"}
```

**S02 — POPULARITY_SURGE** (janela do dia 1 inteiro)

```json
{"eventType":"POPULARITY_SURGE","movieId":900002,"title":"[SIM] Onda de Popularidade (S02)",
 "timestamp":"2026-01-06T23:30:00Z",
 "details":{"windowStart":"2026-01-06T00:00:00Z","windowEnd":"2026-01-07T00:00:00Z",
   "firstObservedAt":"2026-01-06T00:00:00Z","lastObservedAt":"2026-01-06T23:30:00Z",
   "initialPopularity":40.0,"finalPopularity":85.0,"absoluteGrowth":45.0,"percentageGrowth":112.50,
   "observationCount":48,
   "thresholds":{"surgeMinGrowth":20,"surgeMinPercent":50,"surgeMinFinalPopularity":40,"minObservations":12,"minCoverageHours":6}},
 "eventId":"POPULARITY_SURGE:SIMULATION:900002:1767657600000","schemaVersion":2,"source":"SIMULATION",
 "detectedAt":"2026-12-01T18:08:54.087382258Z"}
```

**S03 — MOVIE_RESURGENCE** (queda no dia 1 BEFORE crescimento no dia 4)

```json
{"eventType":"MOVIE_RESURGENCE","movieId":900004,"title":"[SIM] A Volta por Cima (S03)",
 "timestamp":"2026-01-09T23:30:00Z",
 "details":{"temporalRelation":"BEFORE",
   "popularityDecline":{"windowStart":"2026-01-06T00:00:00Z","windowEnd":"2026-01-07T00:00:00Z",
     "firstObservedAt":"2026-01-06T00:00:00Z","lastObservedAt":"2026-01-06T23:30:00Z",
     "initialPopularity":100.0,"finalPopularity":40.0,"initialRating":7.5,"finalRating":7.5,
     "initialVoteCount":2000,"finalVoteCount":2000,"observationCount":48},
   "popularityGrowth":{"windowStart":"2026-01-09T00:00:00Z","windowEnd":"2026-01-10T00:00:00Z",
     "firstObservedAt":"2026-01-09T00:00:00Z","lastObservedAt":"2026-01-09T23:30:00Z",
     "initialPopularity":41.0,"finalPopularity":85.0,"initialRating":7.5,"finalRating":7.5,
     "initialVoteCount":2000,"finalVoteCount":2000,"observationCount":48},
   "popularityLoss":60.0,"recoveryPercentage":75.00,
   "thresholds":{"resurgenceMinDrop":20,"resurgenceMinDropPercent":30,"resurgenceMinGrowth":20,
     "resurgenceMinGrowthPercent":30,"resurgenceMinRecoveryPercent":50,"resurgenceMinFinalPopularity":40,
     "resurgenceHorizonDays":7,"minObservations":12,"minCoverageHours":6}},
 "eventId":"MOVIE_RESURGENCE:SIMULATION:900004:1767657600000:1767916800000","schemaVersion":2,
 "source":"SIMULATION","detectedAt":"2026-12-01T18:09:36.502905792Z"}
```

**S05 — MOVIE_RECEPTION_DIVERGENCE** (A observado 05/01 12:00–06/01 11:30 OVERLAPS B observado 06/01 00:00–23:30)

```json
{"eventType":"MOVIE_RECEPTION_DIVERGENCE","movieId":900003,"title":"[SIM] Recepção Dividida (S05)",
 "timestamp":"2026-01-06T23:30:00Z",
 "details":{"temporalRelation":"OVERLAPS",
   "popularitySurge":{"windowStart":"2026-01-05T12:00:00Z","windowEnd":"2026-01-06T12:00:00Z",
     "firstObservedAt":"2026-01-05T12:00:00Z","lastObservedAt":"2026-01-06T11:30:00Z",
     "initialPopularity":40.0,"finalPopularity":62.02,"initialRating":8.1,"finalRating":8.1,
     "initialVoteCount":1000,"finalVoteCount":1000,"observationCount":48},
   "ratingDecline":{"windowStart":"2026-01-06T00:00:00Z","windowEnd":"2026-01-07T00:00:00Z",
     "firstObservedAt":"2026-01-06T00:00:00Z","lastObservedAt":"2026-01-06T23:30:00Z",
     "initialPopularity":40.0,"finalPopularity":85.0,"initialRating":8.1,"finalRating":7.56,
     "initialVoteCount":1000,"finalVoteCount":1122,"observationCount":48},
   "overlapStart":"2026-01-06T00:00:00Z","overlapEnd":"2026-01-06T11:30:00Z",
   "thresholds":{"surgeMinGrowth":20,"surgeMinPercent":50,"surgeMinFinalPopularity":40,
     "divergenceMinRatingDrop":0.5,"divergenceMinVoteIncrease":100,"minObservations":12,"minCoverageHours":6}},
 "eventId":"MOVIE_RECEPTION_DIVERGENCE:SIMULATION:900003:1767614400000:1767657600000","schemaVersion":2,
 "source":"SIMULATION","detectedAt":"2026-12-01T18:08:54.212892717Z"}
```

O `trendPopularityIncrease` aparece como `5.0` porque o `.env` local ainda tinha `TREND_POPULARITY_INCREASE=5.0`; o valor é o mesmo do limiar aprovado.

---

## 8. Como iniciar e repetir a demonstração

```bash
docker compose --profile sim up --build -d   # primeira vez (build + testes ≈ 1 min)
# abrir http://localhost:8080 — eventos aparecem ao longo de ≈ 1 min
sh scripts/reset-sim.sh                      # para repetir do zero (somente ambiente sim)
docker compose --profile sim up -d
docker compose --profile sim logs -f streams-sim   # detecções em tempo real e Topology.describe()
```

Roteiro sugerido para a demo: abrir o dashboard antes de iniciar o simulador; mostrar o indicador "Ambiente SIMULADO"; acompanhar S01 (logo no início), S02/S05 (dia 1–2 simulado) e S03 (só no fim, quando o dia 4 fecha); filtrar por tipo e ler as evidências e intervalos de um evento de cada.

---

## 9. Limitações conhecidas

- **Muitos eventos por fenômeno.** Com avanço de 6h, um surto gera 4 eventos S02 e o cenário S05 gera 11 pares. É o comportamento aprovado (uma emissão por janela/par); não são episódios independentes.
- **At-least-once.** Após uma falha, um resultado pode ser publicado de novo; o `eventId` permite reconhecê-lo (o dashboard ignora repetições). Na execução com SIGKILL não houve repetição, mas ela não é impossível.
- **Fechamento depende do stream-time.** Sem novas observações, as janelas não fecham; no ambiente real, as regras com janela só aparecem depois de horas de coleta.
- **Simulação não é calibração.** Os limiares são hipóteses configuráveis; os cenários validam a lógica, não a representatividade de mercado.
- **Uma instância do Kafka Streams por ambiente.** O estado é recuperável e particionado, mas não testamos escalabilidade horizontal.
- **Dashboard em memória.** Reconstrói a projeção relendo os tópicos ao iniciar; mostra os 200 eventos mais recentes.
- **Coleta real.** Discover de até 5 páginas: filmes podem entrar e sair da lista; lacunas não viram zero, mas reduzem a suficiência das janelas.

## 10. Diferenças em relação à documentação original (01–06)

| Documento original | Implementação | Motivo |
|---|---|---|
| Hopping com avanço de 1h | 6h | Decisão do grupo (07, D1). |
| Contrato v2 com `voteAverage`, `observedAt`, `genreIds` | Nomes do P1 + `eventId`, `schemaVersion`, `source` | Decisão do grupo (D4). |
| Migração de registros v1 | Rejeição com log | Decisão do grupo (D5). |
| Processor API para fixar timestamp | Não usada | A DSL já preserva o fim observado (testado). |
| Universo fixo de até 100 IDs com consulta de detalhes | Discover, 5 páginas, 30 min | Decisão do grupo (D9). |
| Tipo `BehaviorInterval` separado | `WindowSummary` com janela e extremos observados | Um tipo a menos, mesma informação. |
| Matriz de testes T01–T18 completa | Casos essenciais (seção 6) | Decisão do grupo (D10). |
| — | Retenção infinita nos tópicos `sim.*`, criação automática de tópicos desligada, protocolo KIP-848 no dashboard | Problemas reais encontrados na validação (07). |

## 11. Pendências

1. Rodar uma vez `sh scripts/reset-sim.sh` como script — seus passos foram validados individualmente porque o sandbox do assistente não executa scripts com acesso ao Docker.
2. Atualizar o `.env` local a partir do novo `.env.example` (o `.env` atual ainda tem `POLL_INTERVAL_MS=30000`, do P1; o padrão aprovado é 1800000).
3. Autorizar o commit das mudanças na branch `feature/projeto-2`.
4. Slides (não produzidos nesta etapa).

## 12. Informações para os slides e a defesa

- **Mensagem de abertura.** P1 detectava uma situação com um `HashMap` num consumidor manual; P2 detecta quatro situações com Kafka Streams, estado tolerante a falhas, janelas por event-time, joins e álgebra de Allen.
- **Um slide por situação** com o diagrama da seção 4, o exemplo numérico do simulador e uma frase de justificativa:
  - S01: 20→25, 100→200 votos, 7,7→8,2 — "três critérios, sem janela, porque a regra é entre observações consecutivas".
  - S02: 40→85 no dia (+45; +112,5%) — "janela Hopping fechada, um resultado final por janela".
  - S03: dia 1 100→40, dia 4 41→85, recuperação 75% — "Join junta, Allen Before ordena".
  - S05: A 05/01 12:00–06/01 11:30, B 06/01 00:00–23:30 — "Overlaps estrito sobre o observado, não sobre a janela".
- **Números para citar.** 24 eventos na demo; 35 testes; recuperação após SIGKILL sem perda nem duplicata; avanço de 1h teria gerado 22 S02 e 400 S05 para um único filme.
- **Perguntas prováveis** — respostas no documento 06 e na seção 3; acrescentar: "Por que retenção infinita no modo sim?" (o simulador usa datas fixas no passado e o Kafka apaga por timestamp) e "Por que tópicos de repartition?" (o `selectKey` depois da janela exige co-particionamento antes do Join).
- **Evidência visual.** Capturas do dashboard e o `Topology.describe()` abaixo; preferir diagramas simplificados nos slides.

---

## Apêndice A — `Topology.describe()` (saída real de `movie-streams-sim`)

```text
Topologies:
   Sub-topology: 0
    Source: read-observations (topics: [sim.movie-events])
      --> validate-observation
    Processor: validate-observation (stores: [])
      --> hopping-aggregate, s01-compare-with-previous, tumbling-aggregate
      <-- read-observations
    Processor: hopping-aggregate (stores: [hopping-summary-store])
      --> hopping-final-result
      <-- validate-observation
    Processor: hopping-final-result (stores: [hopping-final-result-store])
      --> hopping-closed-windows
      <-- hopping-aggregate
    Processor: hopping-closed-windows (stores: [])
      --> hopping-attach-window-bounds
      <-- hopping-final-result
    Processor: hopping-attach-window-bounds (stores: [])
      --> hopping-key-by-movie
      <-- hopping-closed-windows
    Processor: tumbling-aggregate (stores: [tumbling-summary-store])
      --> tumbling-final-result
      <-- validate-observation
    Processor: hopping-key-by-movie (stores: [])
      --> s02-filter-popularity-surge, s05-filter-rating-decline
      <-- hopping-attach-window-bounds
    Processor: tumbling-final-result (stores: [tumbling-final-result-store])
      --> tumbling-closed-windows
      <-- tumbling-aggregate
    Processor: tumbling-closed-windows (stores: [])
      --> tumbling-attach-window-bounds
      <-- tumbling-final-result
    Processor: tumbling-attach-window-bounds (stores: [])
      --> tumbling-key-by-movie
      <-- tumbling-closed-windows
    Processor: tumbling-key-by-movie (stores: [])
      --> s03-filter-popularity-decline, s03-filter-popularity-growth
      <-- tumbling-attach-window-bounds
    Processor: s01-compare-with-previous (stores: [s01-previous-observation-store])
      --> s01-transitions
      <-- validate-observation
    Processor: s02-filter-popularity-surge (stores: [])
      --> s02-build-event, s05-join-left-repartition-filter
      <-- hopping-key-by-movie
    Processor: s01-transitions (stores: [])
      --> s01-filter-confirmed
      <-- s01-compare-with-previous
    Processor: s01-filter-confirmed (stores: [])
      --> s01-build-event
      <-- s01-transitions
    Processor: s01-build-event (stores: [])
      --> s01-log
      <-- s01-filter-confirmed
    Processor: s02-build-event (stores: [])
      --> s02-log
      <-- s02-filter-popularity-surge
    Processor: s03-filter-popularity-decline (stores: [])
      --> s03-join-left-repartition-filter
      <-- tumbling-key-by-movie
    Processor: s03-filter-popularity-growth (stores: [])
      --> s03-join-right-repartition-filter
      <-- tumbling-key-by-movie
    Processor: s05-filter-rating-decline (stores: [])
      --> s05-join-right-repartition-filter
      <-- hopping-key-by-movie
    Processor: s01-log (stores: [])
      --> s01-write
      <-- s01-build-event
    Processor: s02-log (stores: [])
      --> s02-write
      <-- s02-build-event
    Processor: s03-join-left-repartition-filter (stores: [])
      --> s03-join-left-repartition-sink
      <-- s03-filter-popularity-decline
    Processor: s03-join-right-repartition-filter (stores: [])
      --> s03-join-right-repartition-sink
      <-- s03-filter-popularity-growth
    Processor: s05-join-left-repartition-filter (stores: [])
      --> s05-join-left-repartition-sink
      <-- s02-filter-popularity-surge
    Processor: s05-join-right-repartition-filter (stores: [])
      --> s05-join-right-repartition-sink
      <-- s05-filter-rating-decline
    Sink: s01-write (topic: sim.movie-derived-events)
      <-- s01-log
    Sink: s02-write (topic: sim.movie-derived-events)
      <-- s02-log
    Sink: s03-join-left-repartition-sink (topic: s03-join-left-repartition)
      <-- s03-join-left-repartition-filter
    Sink: s03-join-right-repartition-sink (topic: s03-join-right-repartition)
      <-- s03-join-right-repartition-filter
    Sink: s05-join-left-repartition-sink (topic: s05-join-left-repartition)
      <-- s05-join-left-repartition-filter
    Sink: s05-join-right-repartition-sink (topic: s05-join-right-repartition)
      <-- s05-join-right-repartition-filter

  Sub-topology: 1
    Source: s05-join-left-repartition-source (topics: [s05-join-left-repartition])
      --> s05-join-this-windowed
    Source: s05-join-right-repartition-source (topics: [s05-join-right-repartition])
      --> s05-join-other-windowed
    Processor: s05-join-other-windowed (stores: [s05-join-store-other-join-store])
      --> s05-join-other-join
      <-- s05-join-right-repartition-source
    Processor: s05-join-this-windowed (stores: [s05-join-store-this-join-store])
      --> s05-join-this-join
      <-- s05-join-left-repartition-source
    Processor: s05-join-other-join (stores: [s05-join-store-this-join-store])
      --> s05-join-merge
      <-- s05-join-other-windowed
    Processor: s05-join-this-join (stores: [s05-join-store-other-join-store])
      --> s05-join-merge
      <-- s05-join-this-windowed
    Processor: s05-join-merge (stores: [])
      --> s05-filter-allen-overlaps
      <-- s05-join-this-join, s05-join-other-join
    Processor: s05-filter-allen-overlaps (stores: [])
      --> s05-build-event
      <-- s05-join-merge
    Processor: s05-build-event (stores: [])
      --> s05-log
      <-- s05-filter-allen-overlaps
    Processor: s05-log (stores: [])
      --> s05-write
      <-- s05-build-event
    Sink: s05-write (topic: sim.movie-derived-events)
      <-- s05-log

  Sub-topology: 2
    Source: s03-join-left-repartition-source (topics: [s03-join-left-repartition])
      --> s03-join-this-windowed
    Source: s03-join-right-repartition-source (topics: [s03-join-right-repartition])
      --> s03-join-other-windowed
    Processor: s03-join-other-windowed (stores: [s03-join-store-other-join-store])
      --> s03-join-other-join
      <-- s03-join-right-repartition-source
    Processor: s03-join-this-windowed (stores: [s03-join-store-this-join-store])
      --> s03-join-this-join
      <-- s03-join-left-repartition-source
    Processor: s03-join-other-join (stores: [s03-join-store-this-join-store])
      --> s03-join-merge
      <-- s03-join-other-windowed
    Processor: s03-join-this-join (stores: [s03-join-store-other-join-store])
      --> s03-join-merge
      <-- s03-join-this-windowed
    Processor: s03-join-merge (stores: [])
      --> s03-filter-allen-before-and-recovery
      <-- s03-join-this-join, s03-join-other-join
    Processor: s03-filter-allen-before-and-recovery (stores: [])
      --> s03-build-event
      <-- s03-join-merge
    Processor: s03-build-event (stores: [])
      --> s03-log
      <-- s03-filter-allen-before-and-recovery
    Processor: s03-log (stores: [])
      --> s03-write
      <-- s03-build-event
    Sink: s03-write (topic: sim.movie-derived-events)
      <-- s03-log
```

A Sub-topology 0 contém a entrada, as três agregações e a S01/S02. As sub-topologias 1 (S05) e 2 (S03) existem porque o `selectKey` depois das janelas exige reparticionar antes do Join; cada uma lê seus dois tópicos de repartition e mantém os *join stores*.
