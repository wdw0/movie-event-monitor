# 07 — Simplificações finais e decisões adotadas

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | 01/12/2026

Este documento registra as decisões definitivas tomadas pelo grupo depois do relatório de análise. **Em caso de conflito com os documentos 01 a 06, vale este documento.** Os documentos anteriores não foram reescritos.

## 1. Decisões do grupo (aprovadas)

| # | Decisão | Substitui |
|---|---|---|
| D1 | Hopping Window de 24h com **avanço de 6h** (antes 1h) na S02 e na S05. Grace de 1h mantido. | Docs 01–04 (avanço 1h) |
| D2 | Mantidas as quatro situações: S01, S02, S03 e S05, com os limiares do documento 02. | — |
| D3 | Reaproveitar ao máximo a branch do colega: infraestrutura de Compose, `JsonSerde`, `MovieStreamsApp`, `AllenIntervalAlgebra`, testes com `TopologyTestDriver`, simulador e dashboard. | — |
| D4 | Contrato primitivo mantém os nomes do Projeto 1 (`rating`, `timestamp`, `genres`, ...) e acrescenta somente `eventId`, `schemaVersion` e `source`. | Doc 03 (`voteAverage`, `observedAt`, `genreIds`) |
| D5 | Sem migração de eventos antigos: registros sem `schemaVersion = 2` são rejeitados com log. | Doc 03 (normalização de v1) |
| D6 | Semântica **at-least-once**; repetição física reconhecida pelo `eventId` determinístico. | ADR-15 (EOS opcional) |
| D7 | Sem Processor API enquanto a DSL bastar. | Doc 03 (adaptação de timestamp) |
| D8 | Dashboard atual do colega reaproveitado, sem aba de recomendações. | — |
| D9 | Produtor TMDB simples: Discover, até 5 páginas, a cada 30 min. | Doc 03 (universo fixo de IDs) |
| D10 | Testes reduzidos aos cenários essenciais. Sem novas tecnologias ou funcionalidades. | Doc 05 (matriz completa) |
| D11 | **Não** agrupar episódios para compensar a quantidade de eventos das janelas sobrepostas. | — |

## 2. Decisões técnicas adotadas (delegadas)

| Tema | Decisão | Por quê |
|---|---|---|
| Isolamento real/sim | Uma variável `MONITOR_MODE` (`sim` / `real`) define tópicos, `application.id`, grupo do dashboard e fonte esperada. O Compose tem um perfil por ambiente (`--profile sim` / `--profile real`) com serviços próprios. | Um único ponto de configuração; não há como misturar tópicos de ambientes. |
| Nomes | Tópicos `sim.movie-events`/`sim.movie-derived-events` e `movie-events`/`movie-derived-events`; `application.id` `movie-monitor-v2-sim` e `movie-monitor-v2-live`; grupos `movie-dashboard-sim` e `movie-dashboard-real`. | Conforme o documento 03. |
| Precisão | Valores continuam `double` no JSON; as regras convertem com `BigDecimal.valueOf` (representação decimal) e comparam percentuais sem divisão (`100·Δ ≥ p·base`). | 7,7 → 8,2 vale exatamente +0,5 sem alterar o contrato. |
| Timestamps | Sem Processor API. Agregações propagam o maior timestamp dos registros (= fim observado, porque a janela guarda os instantes distintos); Suppress e repartição preservam esse timestamp; o Join emite o maior dos dois. **Validado por testes.** | Proposta do doc 03 dispensada pela própria semântica da DSL. |
| Retenção/grace | Agregações: retenção de 48h, grace de 1h. Joins: grace de 26h (S03 e S05). | Valores sugeridos no doc 03; os testes de fechamento, atraso e pares passam. |
| Deduplicação | S01 rejeita `timestamp ≤ último aceito`. Janelas guardam a lista de instantes distintos (uma observação por instante; empate = duplicata). Dashboard deduplica por `eventId`. | Simples e suficiente para os testes de duplicatas e atrasos. |
| Falhas de leitura | `LogAndContinueExceptionHandler` para JSON inválido, mais um `filter` de validação com log do motivo. Sem DLQ. | Uma linha de configuração; nada derruba a topologia. |
| Estado | State Stores nativos com changelog (RocksDB para aggregate e joins; buffer do Suppress em memória). Volume Docker nomeado por ambiente (`streams-sim-state`, `streams-real-state`). | Recuperação no reinício sem banco externo. |
| Simulador | Época fixa `2026-01-05T00:00Z`, passos de 30 min, 245 passos (até o dia 5 às 02:00), ritmo `SIMULATOR_STEP_DELAY_MS` (padrão 250 ms ≈ 1 min de demonstração). Publica e termina. | Determinístico e repetível com `scripts/reset-sim.sh`. |
| Reset | `scripts/reset-sim.sh` para os serviços sim, roda `kafka-streams-application-reset`, recria só os tópicos `sim.*` e apaga só o volume `streams-sim-state`. | Nunca toca o ambiente real. |
| Dashboard | Relê os tópicos do ambiente desde o início ao iniciar (projeção em memória, deduplicada por `eventId`). | Reinício não perde histórico, sem persistência nova. |
| Consumidores legados | Removidos do Compose (código mantido no repositório). O dashboard não calcula mais `HIGH_RATING`, `HIGH_POPULARITY` nem `NEW_MOVIE`. | Toda a lógica CEP fica no Kafka Streams. |
| Situações do protótipo | `HIGH_RATING_STREAK` e `POPULARITY_RATING_OVERLAP` (máquina de estados de episódios) removidos. | Fora do escopo aprovado. |
| Retenção no modo sim | Tópicos `sim.*` com `retention.ms=-1`; no modo sim, `windowstore.changelog.additional.retention.ms` = 10 anos. | Descoberto na validação: o Kafka aplica retenção pelo timestamp do registro e apagava os dados simulados de jan/2026 (inclusive o evento S01). |
| Criação automática de tópicos | `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` nos brokers. | Descoberto na validação: um consumidor esquecido recriou um tópico com replicação 1. |
| Grupo do dashboard | Protocolo de grupo do Kafka 4 (`group.protocol=consumer`, KIP-848) e fechamento do consumidor no encerramento. | Descoberto na validação: sem isso, reiniciar o dashboard deixava o grupo preso em rebalanceamento por minutos. |
| Log de descarte | `LoggingDeserializationHandler` (subclasse do `LogAndContinueExceptionHandler`) imprime o motivo. | O projeto não tem backend SLF4J; sem isso o descarte seria silencioso. |

## 3. Efeito do avanço de 6h nos cenários (revalidado)

Com o cenário S05 do documento 05, o avanço de 1h produziria 22 eventos S02 e 400 pares S05 para um único filme. Com 6h, os cenários do simulador produzem:

| Filme simulado | Eventos esperados e obtidos |
|---|---|
| 900001 S01 | 1 `MOVIE_TRENDING` |
| 900002 S02 | 4 `POPULARITY_SURGE` |
| 900003 S05 | 4 `POPULARITY_SURGE` + 11 `MOVIE_RECEPTION_DIVERGENCE` |
| 900004 S03 | 1 `MOVIE_RESURGENCE` + 3 `POPULARITY_SURGE` (a alta do dia 4 também é um surto) |
| 900005 controle | nenhum |

Os números foram calculados de forma independente (script com `Decimal`) e conferidos pelo teste `simulatorScenariosProduceTheExpectedCompositeEvents`. Cada evento corresponde a uma janela ou a um par de janelas, e não a um episódio.
