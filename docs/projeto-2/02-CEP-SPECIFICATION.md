# 02 — Especificação CEP

## Convenções comuns
P = popularidade; R = avaliação; V = total de votos. ΔX = final − inicial; percentual = 100 × ΔX / inicial. Comparações inclusivas nos limiares; usar decimal exato (BigDecimal a partir da representação decimal, não do binário double). Percentual com base zero é indeterminado; não confirmar regra percentual. Para queda usar magnitude inicial − final. Configurações positivas e válidas, lidas na inicialização. Não alterar limiares silenciosamente.

Observações válidas: chave movieId coerente, ID positivo, timestamp válido, P finita e não negativa, R entre 0 e 10, V inteiro não negativo, fonte coerente com ambiente. Ausência/erro não vira zero. Uma observação por filme e instante; duplicatas não contam novamente. S01 rejeita timestamp <= último aceito; ramos temporais aceitam atrasos dentro do grace. Não usar filtro global de monotonicidade. Empates de timestamp devem ser tratados como duplicata ou conflito registrado, não duas amostras.

Janelas UTC semiabertas [start,end), event-time. Agregações guardam primeira/última observação por timestamp, não ordem de chegada, e contagem distinta. Mínimo 12 observações e distância entre primeira/última >= 6h, ambos exigidos. Não garante cobertura uniforme. Resultados finais após fechamento pelo stream-time e grace de 1h. Sem interpolação, controle de episódios ou agregação hierárquica. Intervalos de comportamento = timestamps observados, não fronteiras da janela. São intervalos de análise de variação líquida, não prova de crescimento/queda contínuos.

## S01 — MOVIE_TRENDING
Comparar cada observação aceita à imediatamente anterior do mesmo filme. Confirmar se pelo menos dois: ΔP >= 5; ΔV >= 100; ΔR >= 0,5. Variáveis existentes TREND_POPULARITY_INCREASE, TREND_VOTE_INCREASE, TREND_RATING_INCREASE. Primeira observação só inicializa; atualizar anterior mesmo se regra falsa. Rejeitada não altera anterior nem reemite resultado positivo. Sem janela; uma emissão por par consecutivo positivo. A regra original não usa percentual nem duração.

Exemplo: P 20→25, V 100→200, R 7,7→8,2: três critérios; emitir. Apenas R 7→7,5: não emitir. Duas confirmações consecutivas: dois eventos.

Topologia: Filter → GroupByKey → Aggregate persistente → KTable.toStream → Filter → MapValues → saída. Cache da agregação desabilitado. Estado deve conter anterior e resultado explícito da transição atual; ao rejeitar, limpar resultado emitível ou garantir ausência de encaminhamento. Não confiar em retornar estado antigo como deduplicação. Testar isso.

## S02 — POPULARITY_SURGE
Hopping 24h, avanço 1h, grace 1h. Confirmar se ΔP >= 20, percentual >= 50%, P final >= 40, base positiva e suficiência comum. Exemplo 40→85: +45 e +112,5%; confirma. 100→130: não confirma. 0→50: indeterminado. Uma emissão por filme e janela final positiva; sobreposições podem representar o mesmo fenômeno, não episódios independentes.

Topologia: Filter → GroupByKey → WindowedBy → Aggregate → Suppress → ToStream → SelectKey(movieId) → Filter → MapValues → saída. Agregação compartilhada com S05 guarda também R e V iniciais/finais. Janela e intervalo observado são campos distintos.

## S03 — MOVIE_RESURGENCE
Tumbling 24h, grace 1h. Uma agregação diária, duas classificações:
- A POPULARITY_DECLINE: P inicial − P final >= 20 e perda percentual >= 30%, base positiva, suficiência comum.
- B POPULARITY_GROWTH: ΔP >= 20 e percentual >= 30%, base positiva, suficiência comum.

Inner Join por movieId com distância entre timestamps finais de até 7 dias; Filter exige A.end < B.start (Allen Before), B.end − A.end <= 7 dias, B.Pfinal >= 40 e recuperação = 100 × (B.Pfinal − A.Pfinal)/(A.Pinitial − A.Pfinal) >= 50%. Não exigir estabilidade intermediária nem retorno integral. Recuperação pode exceder 100%. Não implica que B seja a primeira recuperação ou A a queda mais recente. Uma emissão por par válido.

Exemplo: D1 100→40; D4 41→85. Perda 60, crescimento 44, recuperação 75%; confirma se intervalos e suficiência válidos. D4 41→62: crescimento 21 e 51,2%, mas recuperação 36,7%; rejeitar. Crescimento antes da queda, mesmo limite temporal (Meets), após 7 dias ou filme diferente: rejeitar.

Topologia: Filter → GroupByKey → Tumbling Aggregate → Suppress → ToStream → SelectKey → duas ramificações Filter/MapValues → Inner Join → Filter Before e recuperação → MapValues → saída.

## S05 — MOVIE_RECEPTION_DIVERGENCE
Reutilizar S02 como A (POPULARITY_SURGE). B RATING_DECLINE: R inicial − R final >= 0,5; ΔV >= 100; suficiência comum. Sem percentual de R. Inner Join por movieId com horizonte 24h entre timestamps finais. Filter exige A.start < B.start < A.end < B.end (Allen Overlaps estrito). Não aceitar Equals, Meets, During ou Overlapped-by. Uma emissão por par válido. Não afirmar causalidade.

Exemplo: A janela [00h,24h), observações 00h–23h30, P 40→85; B janela [12h,36h), observações 12h–35h30, R 8,1→7,0, V 1000→1250. Confirma se dados suficientes. Mesma janela para A e B com limites observados iguais: não confirma. O intervalo observado sobreposto é 11h30, não as 12h das janelas nominais.

Topologia: agregação Hopping compartilhada → dois Filter/MapValues (A também vai à saída S02) → Inner Join → Filter Overlaps → MapValues → saída S05.

## Contratos de saída
Campos comuns: eventId determinístico, eventType, schemaVersion, movieId, title, source, detectedAt (relógio de processamento), timestamp de negócio (fim observado; máximo dos fins para pares). S01: previousObservedAt, observedAt, valores anteriores/atuais e matchedIndicators. S02: windowStart/End, first/lastObservedAt, initial/finalPopularity, absoluteGrowth, percentageGrowth, observationCount. S03/S05: dois intervalos com fronteiras da janela, início/fim observados, valores inicial/final e contagem; S03 recoveryPercentage; S05 temporalRelation OVERLAPS; S03 temporalRelation BEFORE. Incluir limiares efetivos relevantes ou disponibilizá-los na configuração exibida. ID baseado em tipo, fonte, filme e identidade da observação/par/janela; não usar detectedAt no ID. Para S02 identidade é janela, para S03/S05 par de janelas ordenado por papel. Repetição física por falha não equivale a novo resultado lógico.

## Pontos de implementação que exigem validação
Timestamp Kafka dos eventos intermediários deve representar fim observado. Suppress pode liberar resultados antigos após avanço do stream-time; não presumir que MapValues altera timestamp. Ver 03 para proposta de adaptação mínima e grace de join. Validar limites exatos, registros atrasados, reparticionamento, reinício e ausência de reemissão indevida. Não substituir regra Allen por simples proximidade do Join.
