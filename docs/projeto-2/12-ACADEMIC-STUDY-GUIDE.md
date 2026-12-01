# 12 — Guia de estudo e defesa acadêmica

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | 01/12/2026

## 1. Como estudar

Este guia complementa os documentos 10 e 11. Não é um roteiro para decorar nem conteúdo integral para projetar. Todos os integrantes devem compreender todas as situações, mesmo que apresentem apenas uma. Os 15 minutos são referência para a exposição; o estudo não tem limite de extensão. Priorizar correção, clareza e completude. Os resultados reais ainda estão em coleta.

Base consultada: enunciado Projeto2.pdf; Aula5CEP .pdf; Aula6(KafkaStreams)-parte1.pdf; KafkaStreams_parte2 (1).pdf; KafkaStreams_parte3 (1).pdf; relatório 08; documentos 10 e 11 revisados; código Java do ZIP atualizado, especialmente MovieStreamsTopology, CepRules, WindowSummary e TrendState. As explicações de engenharia complementam as aulas, sem atribuir à professora decisões específicas do projeto. Os testes citados são os relatados no documento 08, não uma nova execução independente.

## 2. O problema e o atendimento ao enunciado

O sistema monitora indicadores cinematográficos para identificar comportamentos relevantes e apoiar decisões. Não prevê sucesso comercial, não mede audiência diretamente e não infere causalidade. A TMDB fornece snapshots de popularidade, avaliação média e quantidade acumulada de votos. Uma observação é um fato sobre o que a API retornou em determinado instante, não um voto individual. A coleta periódica limita a resolução temporal.

| Exigência (Projeto2.pdf, p.2) | Evidência |
|---|---|
| Evento composto da etapa 1 em Kafka Streams | S01, regra original de dois entre três indicadores |
| Outras três situações | S02, S03, S05 |
| Álgebra de Allen em pelo menos uma | Before na S03 e Overlaps na S05 |
| DSL stateless e stateful | filter, mapValues, selectKey; aggregate, suppress, join |
| Filtros, maps, joins, agregações e janelas | Presentes nas topologias; mapValues é a transformação de valores utilizada |
| Criatividade | Composição de comportamentos, simulação determinística, evidências no dashboard |

O enunciado também considera continuidade, arquitetura Web e visualização amigável (p.1). Preservamos domínio e infraestrutura, com dashboard HTTP. Não alegar que o Projeto 1 não era orientado a eventos: a diferença é a migração da análise manual para a DSL e a ampliação da composição temporal.

## 3. Fundamentos das aulas

### 3.1 Eventos, streams e CEP

Aula 5, pp.5–7, 10–20: evento representa ocorrência de interesse, tem tipo e timestamp(s), pode ser pontual ou ter duração. Eventos simples são primitivos no modelo; compostos derivam de outros eventos. CEP detecta situações, padrões e comportamentos em streams em tempo real. No projeto, MOVIE_UPDATE é primitivo; Trending, Surge, Resurgence e Reception Divergence são derivados. Um resumo de janela é um comportamento intermediário, com intervalo observado, mesmo quando não é publicado em tópico de negócio.

Aula 5, p.12: fonte, distribuição/broker, processamento, consumidor/sink. Correspondência: TMDB/simulador e produtor; Kafka; aplicação Streams; dashboard. Desacoplamento temporal permite consumir depois da produção, sujeito à retenção. Desacoplamento espacial evita dependência direta entre produtor e dashboard. O sistema é distribuído, mas três brokers locais não equivalem a três domínios físicos de falha.

### 3.2 Kafka Streams e DSL

Aula 6 parte 1: biblioteca que executa em JVMs de aplicações, não dentro dos brokers. Atua como consumidora e produtora. Topologia é grafo direcionado de processadores; DSL descreve transformações. Lambdas Java fornecem predicados e funções de agregação/mapeamento. A biblioteca cuida da execução, particionamento e manutenção do estado, mas o programador define semântica, chaves, serdes, tempo e regras.

KStream: sequência de registros imutáveis; duas observações com mesma chave continuam dois fatos. KTable: visão atualizada por chave, como tabela de estado. A agregação gera KTable; em janela, a chave é Windowed<movieId>. toStream transforma atualizações em registros de stream; não recupera automaticamente todos os fatos originais. Dualidade stream-table (parte 2): log de mudanças e visão materializada.

| Operador | Papel no projeto | Estado |
|---|---|---|
| stream | lê tópico e desserializa | fonte |
| filter | valida ou seleciona comportamento | stateless |
| groupByKey | prepara agrupamento pela chave existente | não é por si a agregação |
| windowedBy | define escopo temporal | configuração da agregação |
| aggregate | atualiza acumulador por chave/janela | stateful |
| suppress | retém atualizações até fechamento | stateful |
| toStream | expõe atualizações da tabela | conversão |
| mapValues | transforma valor sem mudar chave | stateless |
| selectKey | restaura chave movieId | stateless; pode exigir repartition posterior |
| join | correlaciona registros de dois fluxos | stateful |
| peek | log sem alterar registro | stateless na lógica |
| to | publica no tópico | sink |

Aggregate em vez de count porque precisamos de extremos e valores; em vez de reduce porque acumulador tem tipo diferente da entrada. Materialized configura nome, serdes, retenção e cache do store. Serde combina serialização e desserialização. A chave String movieId é preservada para agrupar e correlacionar o mesmo filme. Não há ordenação global Kafka; a ordem de offsets é por partição e não garante ordem de event-time.

### 3.3 Estado, paralelismo e resiliência

Parte 2, slides de tasks, resiliência, stores e agregações: tasks são unidades de paralelismo, threads executam tasks, instâncias podem distribuir carga. State Stores permitem manter acumuladores sem banco externo: no projeto, os stores do aggregate e dos joins são persistentes (RocksDB, padrão do Kafka Streams) e o buffer do Suppress fica em memória; todos têm changelog Kafka, que possibilita reconstrução quando necessário. Repartition redistribui registros por chave; changelog registra mudanças de estado. Não confundir ambos. RF3 replica dados em três brokers, mas tolerância efetiva depende de ISR, acks e configuração de eleição; não prometer sobrevivência irrestrita a duas falhas. Standby replicas são alternativa para reduzir recuperação, não funcionalidade comprovada aqui.

At-least-once permite reprocessamento após falha. IDs determinísticos permitem deduplicação no dashboard; não tornam o Kafka exactly-once. Exactly-once v2 pode tornar atômicos offsets, estado e saídas Kafka no processamento Streams, mas não garante unicidade de coleta TMDB ou efeitos externos. O teste SIGKILL manteve o volume local; demonstra continuidade no cenário, não reconstrução exclusiva por changelog. A aula parte 2 recomenda garantias mais fortes para produção; nossa escolha acadêmica é deliberadamente mais simples.

### 3.4 Tempo e janelas

Parte 3, p.2 e parte 2, slides finais: event-time = instante de geração/observação; processing-time = processamento; ingestion-time = entrada no tópico; stream-time = progresso temporal observado. Exemplo de aula: eventos 10:00, 10:05, 10:02 chegam nessa ordem; stream-time 10:00, 10:05, 10:05. Na prática o progresso relevante depende das tasks e operadores; não é um relógio global nem um timer de parede. No projeto timestamp representa coleta, não instante em que usuário votou.

| Janela | Semântica | Escolha |
|---|---|---|
| Tumbling | tamanho fixo, consecutiva, sem sobreposição | S03, dias UTC |
| Hopping | tamanho fixo, avanço menor que tamanho | S02/S05, 24h/6h |
| Sliding | baseada em diferenças entre timestamps | não necessária para períodos fixos |
| Session | duração variável, separada por inatividade | não corresponde ao comportamento definido |
| De eventos | quantidade de eventos, não duração | não garante horizonte temporal |

Parte 3 pp.3–9 contém tabela e exemplos de Hopping e Tumbling. A tabela extraída tem descrição de Tumbling ambígua (non-overlapping, gap-less); seguir exemplos de janelas consecutivas. Janelas nominais são semiabertas [início,fim). Uma observação pertence a quatro janelas Hopping de 24h com avanço 6h. Grace de 1h permite chegada atrasada enquanto a janela estiver aberta. Suppress só libera resultado final quando o progresso temporal relevante alcança fim+grace; não cria evento por relógio. Retenção de 48h é duração de armazenamento do resumo, não tolerância a atraso. O buffer Suppress é unbounded no código: risco de memória em produção. Atrasos de uma janela não são necessariamente atrasos em todas as janelas sobrepostas.

Exemplo: janela [06/01 00h,07/01 00h) fecha com progresso em 07/01 01h. Um registro de 06/01 23h recebido com progresso 07/01 00h30 pode atualizar a janela; depois do fechamento não. Se não chegarem registros novos, o fechamento pode ficar pendente. Com coleta de 30min, 12 observações consecutivas cobrem 5h30; são necessárias 13 para cobrir 6h nessa cadência. Os critérios de quantidade e cobertura são independentes e não garantem ausência de lacunas.

### 3.5 Joins e Allen

Parte 3 pp.22–25: stream-stream join correlaciona mesma chave dentro de janela temporal, com estado dos dois lados. Inner só produz quando ambos existem; left/outer permitiriam ausência de um lado, inadequada às nossas situações. Stream-table consulta estado de referência; table-table combina visões atualizadas. Nenhuma substitui diretamente a correlação entre dois comportamentos históricos. ValueJoiner constrói IntervalPair. Repartition dos lados após selectKey assegura chave e co-particionamento. Não há tópico de negócio intermediário.

Aula 5 pp.15–18: Allen compara intervalos A e B. Before: A.fim < B.início; Meets: igualdade; Overlaps: A.início < B.início < A.fim < B.fim. Relações inversas After, Met-by, Overlapped-by; outras: Starts/Started-by, During/Contains, Finishes/Finished-by, Equals. Overlaps não significa qualquer interseção. Exemplo A=[1,4], B=[3,6] satisfaz; A=[1,4], B=[4,6] é Meets; A=[1,6], B=[2,4] é Contains. Before: A=[1,3], B=[4,6].

O join usa distância simétrica entre timestamps dos resumos (fins observados), não os quatro extremos. O filtro Allen posterior confirma ordem ou sobreposição estrita. Janela nominal não é intervalo observado. Grace do join 26h acomoda atraso de emissão dos resumos após fechamento; é escolha testada, não prova universal de ausência de perda. O horizonte de correlação continua 24h ou 7 dias, não aumenta em 26h. A ordem de chegada não é a ordem de negócio.

## 4. Arquitetura e contratos

```mermaid
flowchart LR
 P[Produtor TMDB ou simulador] --> I[(Observações)] --> V[Validação]
 V --> A[S01 sem janela]
 V --> H[Hopping compartilhada]
 V --> T[Tumbling]
 H --> B[S02]
 H --> C[S05 join + Overlaps]
 T --> E[S03 join + Before]
 A --> O[(Compostos)]
 B --> O
 C --> O
 E --> O
 I --> D[Dashboard]
 O --> D
```

Cada ambiente tem dois tópicos de negócio, três partições e RF3. Real: movie-events, movie-derived-events, application.id movie-monitor-v2-live, dashboard 8081. Sim: sim.movie-events, sim.movie-derived-events, movie-monitor-v2-sim, dashboard 8080. Grupos e volumes separados. Uma implementação Streams, uma instância por ambiente; três ramificações lógicas, não três aplicações. O describe registra subtopologias físicas separadas por repartition. Relatório 08 registra nove changelogs e quatro repartitions. Brokers KRaft, Java 17, Kafka Streams, JSON, Docker Compose. Dashboard passivo recebe os dois tópicos, deduplica e reconstrói projeção por replay; não calcula CEP. Sem banco externo, sem migração v1.

Contrato primitivo v2 preserva rating, timestamp, genres e demais campos anteriores, adicionando eventId, schemaVersion e source. Validação rejeita fonte incompatível, chave divergente, valores inválidos e contrato antigo. JSON ilegível tratado antes do filtro por handler. Não existe DLQ. Evento composto inclui identidade determinística, tipo, filme, fonte, evidências, timestamp lógico e detectedAt. ID não depende do instante de detecção. Duplicatas de observação são tratadas por timestamp na S01 e nos resumos; dashboard por eventId. Não afirmar deduplicação global do tópico bruto. WindowSummary usa lista ordenada de milissegundos e busca binária, não TreeSet; primeiro registro do mesmo instante vence, inclusive em conflito, sem log específico de conflito. Isso é limitação.

## 5. S01 — MOVIE_TRENDING

Problema: identificar crescimento relevante entre observações consecutivas. P=popularidade, V=votos, R=avaliação. Pelo menos dois: ΔP≥5, ΔV≥100, ΔR≥0,5. Limites inclusivos. Exemplo P20→25, V100→200, R7,7→8,2: três critérios, um evento. P20→25, V100→101, R7,7→7,8: apenas um, nenhum evento.

```mermaid
flowchart LR
 I[KStream validado] --> G[groupByKey] --> A[aggregate TrendState] --> T[toStream] --> F[filter confirmed] --> M[mapValues] --> L[peek] --> O[to]
 A --- S[(s01-previous-observation-store)]
```

Leia MovieStreamsTopology.addTrending, TrendState.next, CepRules.trendingIndicators/isTrending. Aggregate inicializa estado vazio; primeira observação vira current sem confirmação. Próxima observação estritamente mais recente compara com current e atualiza current mesmo quando negativa. Registro antigo/igual mantém current e zera confirmação; evita reemitir resultado positivo anterior. previous é a base da comparação atual, não histórico inteiro. toStream expõe transições; filter elimina não confirmadas; mapValues cria evidências; peek loga; to publica. Cache desligado evita fundir transições positivas sucessivas. BigDecimal.valueOf evita erro binário na comparação 7,7→8,2. Sem janela porque a regra original não define horizonte; pode comparar observações muito distantes. Um evento lógico por par positivo, não episódio. Estado cresce com quantidade de filmes, sem TTL específico.

Exercício: P20,V100,R7 → P25,V200,R7 → P26,V201,R7,1 → P31,V301,R7,1. Saem dois eventos (primeiro e terceiro pares). A observação intermediária sem confirmação precisa atualizar a base. Se chegar uma observação mais antiga, não substitui current.

## 6. S02 — POPULARITY_SURGE

Problema: crescimento acumulado relevante que pode não aparecer entre duas coletas. Base P0>0; P1−P0≥20; 100(P1−P0)≥50P0; P1≥40; ≥12 instantes distintos e cobertura≥6h. Exemplo P40→85: +45 e +112,5%; 48 observações em 23h30. P40→60 satisfaz exatamente os limites; P100→125 falha percentual; P10→30 falha final; P0=0 não define crescimento relativo.

```mermaid
flowchart LR
 I[KStream] --> G[groupByKey] --> W[Hopping 24h/6h] --> A[aggregate WindowSummary] --> S[suppress] --> T[toStream] --> M[mapValues limites] --> K[selectKey movieId] --> F[filter surge] --> E[mapValues evento] --> O[to]
 F --> J[S05 lado A]
```

Leia summarize, addPopularitySurgeAndReceptionDivergence, WindowSummary.add e CepRules.hasEnoughData/isPopularitySurge. WindowSummary guarda first/last por event-time e lista de instantes distintos; não usa ordem de chegada. Um atraso aceito pode mudar first/last. Aggregate gera KTable com chave Windowed; suppress retém atualizações; toStream expõe final; mapValues copia fronteiras nominais antes de selectKey recuperar movieId. Filtro aplica todos os critérios; ramo positivo também alimenta S05 antes da montagem do evento S02. Stores hopping-summary-store e hopping-final-result-store. Grace 1h, retenção 48h, cache desligado. Sem Suppress, atualizações preliminares poderiam produzir confirmações que mudariam depois.

Hopping reduz efeito de fronteira da meia-noite; não garante capturar todo crescimento. Avanço 6h reduz multiplicidade frente a 1h, ao custo de resolução. A simulação de planejamento indicou 400→11 pares S05 em um cenário específico; não generalizar como benchmark. Um resultado por janela positiva fechada; quatro janelas podem representar o mesmo fenômeno. Não há análise de monotonicidade: P40→100→85 ainda pode satisfazer, porque usamos extremos temporais, não mínimo/máximo dos valores.

## 7. S03 — MOVIE_RESURGENCE

Problema: identificar recuperação após perda relevante de popularidade. A: queda absoluta≥20 e relativa≥30%. B: crescimento absoluto≥20 e relativo≥30%. Cada lado exige base positiva, ≥12 instantes e cobertura≥6h. B.final≥40; A.fim<B.início; B.fim−A.fim≤7 dias; recuperação≥50% da perda original.

Recuperação = 100 × (B.final−A.final)/(A.inicial−A.final). Exemplo A100→40 em 06/01, B41→85 em 09/01: perda60, recuperado45, 75%. Não confundir recuperação com crescimento percentual de B. B41→63 recupera 23/60=38,33%, portanto falha mesmo com crescimento relevante.

```mermaid
flowchart LR
 I[KStream] --> G[groupByKey] --> W[Tumbling 24h] --> A[aggregate] --> S[suppress] --> T[toStream] --> M[mapValues limites] --> K[selectKey movieId]
 K --> D[filter queda A] --> R1[repartition] --> J[Inner Join ±7d]
 K --> B[filter crescimento B] --> R2[repartition] --> J
 J --> F[filter Before + horizonte + recuperação] --> E[mapValues] --> O[to]
```

Leia summarize, addResurgence, CepRules.isPopularityDecline/isPopularityGrowth/isResurgence e AllenIntervalAlgebra.before. Tumbling separa dias UTC sem sobreposição; não detecta necessariamente queda e recuperação no mesmo dia. Dois filtros classificam resumos finais; join reúne candidatos do mesmo filme com fins próximos; IntervalPair mantém A e B; filtro posterior exige Before estrito e critérios adicionais. Grace da agregação 1h, join 26h. Stores tumbling-summary-store, tumbling-final-result-store e dois stores do join. Timestamp de saída é fim de B para par Before válido. Não exige estabilidade entre A e B, retorno integral, queda mais recente ou primeira recuperação. Cada par válido é evento lógico.

## 8. S05 — MOVIE_RECEPTION_DIVERGENCE

Problema: correlacionar crescimento de popularidade com deterioração da avaliação média acompanhada de aumento líquido de votos. A = regra S02. B: R.inicial−R.final≥0,5 e V.final−V.inicial≥100, mesma suficiência. Overlaps estrito A.início<B.início<A.fim<B.fim. Join ±24h entre fins observados, grace26h.

Exemplo do relatório 08: A 05/01 12h–06/01 11h30, P40→62,02 (+22,02; +55,05%); B 06/01 00h–23h30, R8,1→7,56 (queda0,54), V1000→1122 (+122). Fins distantes 12h; interseção observada 06/01 00h–11h30. A começa antes e termina dentro de B. Não afirmar que a popularidade causou a queda ou que cada mudança ocorreu durante a interseção.

```mermaid
flowchart LR
 H[Resumo Hopping fechado] --> A[filter surge] --> R1[repartition] --> J[Inner Join ±24h]
 H --> B[filter rating decline] --> R2[repartition] --> J
 A --> S2[Saída S02]
 J --> F[filter Allen Overlaps] --> M[mapValues] --> O[to]
```

Leia addPopularitySurgeAndReceptionDivergence, CepRules.isRatingDecline/isReceptionDivergence e AllenIntervalAlgebra.overlaps. Reutilização da Hopping evita duplicar agregação e estado. Não lê o tópico de saída S02. Inner Join guarda candidatos de ambos os lados; filtro Allen usa intervalos observados. Equals (mesma janela), Meets, During e Overlapped-by não satisfazem. Tumbling com janelas distintas do mesmo esquema não oferece sobreposição. Timestamp de saída é maior fim observado. Dois stores do join além dos compartilhados. Um evento por par válido; 11 pares no cenário simulado não significam 11 fenômenos independentes. Aumento líquido de votos não prova que os novos votos foram negativos; alterações de dados também podem afetar médias.

## 9. Validação e interpretação

Relatório 08 §6: 35 JUnit, incluindo 12 TopologyTestDriver, zero falhas. Testes de regras cobrem limites, base zero, suficiência e Allen; driver executa topologia com entradas controladas e timestamps, mas não reproduz cluster, rebalanceamento ou falhas reais. Compose verifica integração de três brokers, isolamento e continuidade após SIGKILL. Simulador gera apenas eventos primitivos fictícios, determinísticos, em passos de 30min de event-time a cada 250ms de execução. Não injeta alertas esperados.

| Resultado simulado | Quantidade |
|---|---:|
| Filmes | 5 |
| Observações | 1225 |
| S01 | 1 |
| S02 | 11 |
| S03 | 1 |
| S05 | 11 |
| Total compostos | 24 |
| Controle neutro | 0 compostos |

Uma janela positiva adicional do cenário S03 não fecha antes do fim da simulação; isso explica por que não há mais um S02. O relógio não fecha janelas sem avanço temporal. Reinício: 9 antes +15 depois, sem duplicatas observadas, inclusive pares cruzando reinício. Não prova exactly-once nem recuperação sem volume. IDs únicos no cenário não garantem ausência de duplicatas em produção.

Dados reais: experimento iniciado 01/12/2026 19:29:34Z, coleta 30min/5 páginas. Primeira coleta 100 registros, 93 filmes distintos, sete repetições entre páginas, zero compostos, conforme relato do Claude. Isso demonstra ingestão, não calibração. Discover tem universo variável; ausência de filme não significa popularidade zero. Consultar documento 09 quando concluído. Não antecipar frequência de atualização, resultados ou causas. Ausência de detecção pode decorrer de limiares, cobertura, fechamento, horizonte, fonte estável ou problema técnico; distinguir por evidências. 48h é insuficiente para avaliar todo horizonte de S03. Demonstração principal permanece sim.

## 10. Evolução para produção — decisões condicionadas a requisitos

| Limitação atual | Evolução possível | Justificativa / custo |
|---|---|---|
| At-least-once | EOS v2 + idempotência externa | reduz duplicação no processamento Kafka; transações têm custo |
| Limiares acadêmicos | histórico, validação de falsos positivos/negativos | exige dados representativos e definição de relevância |
| Múltiplas janelas/pares | episódios com início/fim e política de reabertura | reduz ruído, aumenta estado e complexidade |
| Discover variável | catálogo estável, política de entrada/saída e coleta | melhora cobertura; mais chamadas e custo |
| Estado e buffer sem limites de negócio | orçamento de memória, TTL, retenção, backpressure e testes | evitar crescimento indefinido; não descartar silenciosamente finais |
| Dashboard em memória | projeção persistente e API paginada | replay e memória crescem; nova infraestrutura |
| Logs básicos | métricas, lag, latência, DLQ e alertas | diagnósticos e reprocessamento controlado |
| Cluster local | domínios de falha, ISR/acks, standby, testes de carga e recuperação | disponibilidade e capacidade comprováveis |
| Configuração local | TLS, ACL, gestão de segredos, autenticação | proteção de dados e acesso |
| Contrato JSON v2 estrito | política de compatibilidade e evolução de schema | atualização coordenada de produtores/consumidores |

Não afirmar que todas as melhorias são obrigatórias. Definir SLOs, volume, custo, requisitos de segurança e licenciamento da fonte antes de escolher soluções. Não implementar essas propostas agora. O trabalho acadêmico demonstra os conceitos com menor complexidade, não certifica prontidão de produção.

## 11. Perguntas de defesa com respostas esperadas

1. **Por que Kafka Streams?** Biblioteca nativa, DSL, estado, janelas e joins; atende enunciado e preserva Java/Kafka. Não precisa de motor externo.
2. **Por que não consumidor manual?** Poderia implementar as regras, mas teria de gerenciar estado, recuperação e tempo manualmente; DSL expressa diretamente os conceitos.
3. **Kafka Streams roda nos brokers?** Não, nas JVMs da aplicação.
4. **Uma topologia ou quatro?** Uma topologia lógica com três ramificações e quatro saídas; repartitions criam subtopologias físicas.
5. **Por que movieId?** Identidade estável para estado e correlação; título pode repetir ou mudar.
6. **Por que KTable?** Representa estado atualizado por chave/janela; aggregate retorna tabela.
7. **Por que toStream?** Precisamos tratar atualizações como registros para filtrar e publicar/correlacionar.
8. **Por que mapValues?** Transforma evidência em evento sem mudar chave; selectKey é usado quando a chave Windowed precisa voltar a movieId.
9. **GroupByKey sempre reparticiona?** Não; entrada já chaveada. Após mudança de chave, join exige redistribuição adequada.
10. **Aggregate ou reduce?** Aggregate permite acumulador diferente do tipo de entrada; count não guarda valores extremos.
11. **Por que cache desligado?** Evitar coalescência de transições e garantir que a lógica receba atualizações necessárias; custo de mais operações.
12. **Por que S01 sem janela?** Regra consecutiva original; não há duração especificada. Distância temporal grande é limitação.
13. **Primeira observação gera alerta?** Não, inicializa estado.
14. **Observação negativa atualiza base?** Sim, se mais recente; caso contrário compararíamos com referência errada.
15. **Evento antigo na S01?** Rejeitado na ramificação, sem trocar base; janelas podem aceitar atraso dentro de grace.
16. **Por que 12 e 6h?** Suficiência mínima acadêmica; quantidade e cobertura evitam confirmação com poucos pontos concentrados. Não são calibração estatística.
17. **Por que base zero é rejeitada?** Percentual relativo indefinido; não inventar infinito ou denominador.
18. **Por que BigDecimal?** Limites inclusivos decimais; percentual comparado por multiplicação, arredondamento só para exibição.
19. **Hopping versus Tumbling?** Sobreposição reduz fronteira para S02/S05; dias separados favorecem sequência S03.
20. **Por que avanço 6h?** Compromisso entre resolução e multiplicidade; não muda tamanho 24h.
21. **Por que não Sliding ou Session?** O domínio foi definido por períodos fixos, não diferenças arbitrárias de timestamps nem sessões de atividade.
22. **O que fecha janela?** Progresso temporal observado até fim+grace; não esperar relógio de parede.
23. **Grace e retenção são iguais?** Não; aceitação tardia versus conservação do estado.
24. **Suppress é stateless?** Não; mantém buffer de resultados até fechamento.
25. **Por que Inner Join?** Os dois comportamentos precisam existir; não queremos pares incompletos.
26. **Join já implementa Allen?** Não; distância entre fins e chave formam candidatos; Allen compara quatro extremos.
27. **Por que Before não aceita igualdade?** Igualdade é Meets, relação distinta.
28. **Qualquer sobreposição serve?** Não, Overlaps é direcional e estrito.
29. **Por que grace26h no join?** Resumos chegam após fechamento com timestamp antigo; margem de engenharia validada nos cenários, não garantia universal.
30. **Por que não usar fronteiras da janela para Allen?** Representariam cobertura artificial; usamos primeira/última observação real.
31. **Se B chega antes de A?** Join simétrico pode correlacionar ambos se ainda disponíveis; filtro usa tempo de negócio. Não houve teste dedicado de toda ordem de chegada.
32. **Por que compartilhar Hopping?** Mesmos dados e janela; evita estado duplicado. S05 usa resumo, não alerta publicado.
33. **S03 recupera 50% de quê?** Da perda original, não da popularidade inicial ou do crescimento de B.
34. **S05 demonstra causalidade?** Não; associação temporal de indicadores agregados.
35. **24 eventos são 24 fenômenos?** Não; resultados por pares/janelas, sobreposição pode multiplicar evidências.
36. **Por que dados sintéticos?** Teste determinístico de casos positivos, negativos e limites; não prova distribuição real.
37. **E se TMDB não mudar?** Nenhum evento pode ser correto; analisar suficiência e fechamento, não forçar limiares.
38. **Como estado sobrevive a falha?** Stores persistentes locais (RocksDB) e changelogs; o buffer do Suppress, em memória, é reconstruído pelo seu changelog. O teste comprova continuidade com volume mantido, não restauração exclusiva por changelog.
39. **Exactly-once?** Não; at-least-once, IDs determinísticos e dedup no dashboard.
40. **Por que dashboard não detecta?** Fonte única de regras no Streams; evita divergência e facilita auditoria.
41. **Como separar real e sim?** Tópicos, IDs, grupos, volumes, perfis e validação de fonte.
42. **Python integra stack?** Não; apenas cálculo/análise auxiliar fora da execução Java.
43. **Por que não banco externo?** Estado nativo satisfaz processamento acadêmico; projeção durável pode ser útil em produção.
44. **Como escalar?** Mais tasks/threads/instâncias conforme partições e gargalos; não prometer ganho sem teste.
45. **O que melhoraria primeiro em produção?** Depende dos requisitos; priorizar qualidade da fonte, calibração, observabilidade e garantias operacionais antes de adicionar funcionalidades.

## 12. Exercícios de domínio e checklist coletivo

Sem consultar respostas, desenhe a arquitetura e cada topologia, identificando chave, tipo de fluxo, estado, timestamp e saída após cada operador. Explique a diferença entre janela nominal e intervalo observado. Calcule os exemplos S01–S05 à mão. Classifique intervalos [1,3]/[3,5], [1,4]/[3,6], [1,6]/[2,4], [1,3]/[4,6]. Respostas: Meets, Overlaps, Contains, Before. Explique por que 12 observações a cada 30min não bastam para 6h. Simule uma chegada tardia e um reinício, distinguindo comportamento esperado de comprovado.

Leitura mínima no repositório: MovieStreamsTopology.java inteiro; CepRules.java; TrendState.java; WindowSummary.java; AllenIntervalAlgebra.java; MovieStreamsApp.java; teste simulatorScenariosProduceTheExpectedCompositeEvents; relatório 08 §4–7 e apêndice A. Conferir diagramas finais com código, não decorar nomes de tópicos internos.

- [ ] Cada integrante explica o fluxo completo e a diferença P1/P2.
- [ ] Cada integrante explica todos os operadores e escolhas temporais.
- [ ] Cada integrante calcula regras e distingue join de Allen.
- [ ] Cada integrante reconhece limitações de estado, duplicação e dados reais.
- [ ] Grupo ensaia demonstração sim sem tocar ambiente real.
- [ ] Grupo atualiza resultados com documento 09 e não antecipa conclusões.
- [ ] Grupo distingue implementação atual de proposta de produção.
- [ ] Ensaio avalia clareza e completude, com 15min como referência; consultar professora se necessário exceder significativamente.

## 13. Referências de revisão

Projeto2.pdf pp.1–2; Aula5CEP .pdf pp.5–20 e seção de janelas/joins; Aula6(KafkaStreams)-parte1.pdf, seções Stream, APS, Processor Topology, Stateless/Stateful; KafkaStreams_parte2 (1).pdf, seções Resiliência, Streams e Tables, State Stores, Grouping, Aggregation e Stream-time; KafkaStreams_parte3 (1).pdf pp.2–9 e 22–25. Relatório 08 §§3–7 e apêndice A; documentos 10 e 11 revisados. Código do ZIP atualizado. Suppress, EOS v2, detalhes de repartition, BigDecimal e grace26h são complementos técnicos da implementação, não afirmações de que todos foram ensinados em aula.
