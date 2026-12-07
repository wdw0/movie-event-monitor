# 09 — Experimento com dados reais da TMDB

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos

> **RELATÓRIO PRELIMINAR — PRIMEIRAS 24 HORAS.**
> Período analisado: **01/12/2026 19:29:34 UTC → 02/12/2026 19:29:34 UTC** (16:29:34 → 16:29:34, horário de Brasília).
> O experimento continua em execução e **a duração total foi ampliada para 96 horas**, com marcos em 48h, 72h e 96h (ver §13).
> Os números das seções 1 a 11 valem somente para as primeiras 24 horas. Eles ficam preservados como um **recorte experimental independente**, que não será reescrito pelas análises seguintes, e não devem ser generalizados.
>
> **Atualização de 48 horas:** a **seção 14** traz as segundas 24 horas (P2: 02/12 19:29:34 → 03/12 19:29:34 UTC) e o acumulado de 48h, com comparação com P1. Correções de detalhe sobre o recorte de 24h ficam registradas no §14.5.4, sem alterar o texto original.
>
> **Análise final (06/12/2026):** a **seção 15** consolida os quatro períodos de 24h (P1–P4), o **resultado oficial de 96h**, o **período excedente** (05/12 19:29:34 → 06/12 12:17:05) e o total disponível. Ela inclui a validação independente, a evolução final das hipóteses e as conclusões finais. As correções sobre o §14 estão no §15.14. A análise de sensibilidade está no [doc 13](13-PARAMETER-SENSITIVITY-ANALYSIS.md), e a preservação e a operação estão no [doc 14](14-DATA-PRESERVATION-AND-OPERATIONS.md).
>
> **Encerramento (06/12/2026):** a coleta foi encerrada às 12:45:25 UTC (última observação 12:36:47; 227 coletas). O **§16** registra o encerramento, as janelas que ficaram abertas, a retenção infinita aplicada, o backup consistente e o teste de restauração. Os resultados oficiais de 96h não mudaram.

Convenções: horários em UTC, salvo indicação. **Fato** = medido nos dados. **Hipótese** = explicação possível ainda não verificada. A popularidade é o índice da TMDB e não equivale a audiência nem a bilheteria.

---

## 1. Resumo executivo

| Item | Resultado em 24h |
|---|---|
| Coletas | **48 de 48 esperadas**, todas com 100 registros. Nenhuma falha de requisição. Intervalo entre 1801,7 s e 1803,6 s. |
| Observações | 4800 recebidas, **4650 distintas** e 150 repetidas (mesmo filme duas vezes na mesma coleta). Nenhuma inválida. |
| Filmes | **103 distintos**. 76 estiveram em todas as coletas e 102 tiveram pelo menos 12 observações e 6h de cobertura. |
| Saúde | 3 brokers saudáveis com ISR completo. Nenhum reinício de contêiner. Lag 0. Nenhuma rejeição no Streams. Ambientes real e simulado isolados. |
| Eventos compostos publicados | **3, todos S02 `POPULARITY_SURGE`, do mesmo filme (*Whalefall*)**. Nenhum S01, S03 ou S05. |
| Achado principal (fato) | A popularidade mudou **uma única vez** em cada um dos 100 filmes que mudaram, em 7 das 48 coletas. Em 97,8% dos pares consecutivos ela ficou igual. |
| Achado principal (fato) | Votos cresceram no máximo **+39 em 24h** por filme, e a avaliação variou no máximo **0,275**. Os critérios ΔV ≥ 100 e ΔR ≥ 0,5 não foram atingidos em nenhum par nem em nenhuma janela. |
| S03 (fato estrutural) | Nenhuma janela Tumbling suficiente fechou em 24h. A S03 exige duas janelas Tumbling fechadas em dias diferentes, por isso **não pode ocorrer antes de 04/12 ≈ 01:00 UTC**, depois do marco de 48h. |

As 24 horas mostram três coisas:

- A infraestrutura funcionou de ponta a ponta com dados reais.
- O pipeline Hopping → Suppress → S02 produziu detecções reais coerentes com a reconstrução independente.
- O comportamento da TMDB neste período (degraus diários de popularidade e crescimento lento de votos) torna S01 e S05 muito restritivas.

Essas observações são preliminares e se referem a um único dia.

---

## 2. Metodologia

### 2.1 Configuração em execução

Nada foi alterado desde o início do experimento.

| Item | Valor |
|---|---|
| Código | Topologias do commit `4957328`, sem alterações. |
| Perfil | `--profile real`, `MONITOR_MODE=real`, `application.id` `movie-monitor-v2-live`, fonte `TMDB`. |
| Coleta | Discover `sort_by=popularity.desc`, 5 páginas (até 100 filmes), uma vez a cada `POLL_INTERVAL_MS=1800000` (30 min). Todas as observações de uma consulta recebem o mesmo instante (`timestamp`). |
| Tópicos | `movie-events` (entrada) e `movie-derived-events` (saída), com 3 partições e replicação 3. |
| Limiares | Os aprovados: S01 ΔP ≥ 5, ΔV ≥ 100, ΔR ≥ 0,5 (2 de 3); suficiência ≥ 12 instantes distintos e ≥ 6h; S02 ΔP ≥ 20, ≥ 50% e final ≥ 40; S03 queda ≥ 20 e ≥ 30%, crescimento ≥ 20 e ≥ 30%, recuperação ≥ 50%, final ≥ 40, horizonte 7 dias; S05-B queda de avaliação ≥ 0,5 e votos +100. Os limiares S02 aparecem nos próprios eventos publicados. |
| Janelas | Hopping 24h com avanço de 6h e Tumbling 24h, ambas alinhadas à época (00:00, 06:00, 12:00, 18:00 UTC) com grace de 1h. Join S05 de ±24h e Join S03 de ±7 dias. |

### 2.2 Delimitação do período

- **Início:** 2026-12-01T19:29:34Z, depois do reset autorizado do ambiente real. A primeira coleta ocorreu às 19:29:41Z.
- **Corte:** foram incluídas as observações com `timestamp` (event-time) menor que 2026-12-02T19:29:34Z. A última coleta do período é a das 19:01:07Z. A coleta seguinte, das 19:31:11Z, ficou fora porque o atraso acumulado do ciclo deslocou a 49ª coleta 1min37s para depois do marco (ver §3).
- **Eventos compostos:** foram considerados os eventos publicados com `detectedAt` antes do corte. Os três eventos existentes atendem a essa condição.
- **Excluídos:**
  - o teste abortado de 19:20:30Z (`ABORTED-*.dump`), que não está nos tópicos atuais porque eles foram recriados;
  - todos os dados simulados (`sim.*`);
  - as 200 observações posteriores ao corte, que aparecem só no §11.

### 2.3 Fontes de evidência

Todas foram obtidas por procedimentos que não interferem na aplicação:

1. **Exportação dos tópicos** com `kafka-console-consumer`, executado dentro do broker.
   - O consumidor foi criado sem `--group`, recebeu um grupo efêmero próprio e rodou com `enable.auto.commit=false`.
   - Os grupos `movie-monitor-v2-live` e `movie-dashboard-real` não são tocados, nem os offsets ou os State Stores.
   - Os dumps foram gravados em 02/12 por volta das 20:03Z, com 5000 registros em `movie-events` e 3 em `movie-derived-events`.
2. **Descrição de grupos e tópicos** com `kafka-consumer-groups.sh --describe` e `kafka-topics.sh --describe`, ambos somente leitura.
3. **Logs** dos contêineres (`docker logs`) e dos brokers (`/opt/kafka/logs/server.log*`), além de `docker inspect` para contar reinícios.
4. **API do dashboard real** (`/api/stats`), consultada por uma requisição HTTP na rede do Compose.
5. **Análise auxiliar** `analyze_period.py` (§12).
   - O script reconstrói em Python as janelas e as regras apenas para **explicar** detecções e quase-detecções.
   - **Os eventos oficiais são somente os publicados pelo Kafka Streams.** A reconstrução produziu exatamente os mesmos três eventos S02 (§6.2), o que funciona como verificação cruzada.

### 2.4 Definições usadas

- **Observação distinta:** um `eventId` único (`TMDB:<movieId>:<instante>`). Quando o mesmo filme vem duas vezes na mesma coleta, vale a primeira cópia, como fazem `WindowSummary.add` e `TrendState.next`.
- **Par consecutivo:** duas observações distintas sucessivas do mesmo filme. Em 4539 dos 4547 pares, elas estão em coletas adjacentes.
- **Janela fechada:** fim + 1h ≤ stream-time. No corte, o stream-time era 19:01:07 (última observação processada).
- **Janela suficiente:** ≥ 12 instantes distintos e ≥ 6h entre a primeira e a última observação.

---

## 3. Saúde da execução

| Verificação | Evidência | Resultado |
|---|---|---|
| Continuidade do produtor | `docker logs movie-producer`: 48 linhas `Published 100 observations` no período, nenhum `Poll failed`, 0 reinícios (`docker inspect`). | Contínuo |
| Coletas realizadas / esperadas | 48 / 48. O laço dorme 30 min **depois** de publicar, por isso o intervalo efetivo é de 1801,7 s a 1803,6 s (média 1801,8 s) e o atraso acumulado foi de cerca de 1,5 min em 24h. | Completo |
| Interrupções ou falhas de requisição | Nenhuma. Toda coleta trouxe exatamente 100 registros. Entre o instante da coleta e o log de publicação passaram de ~1,7 s a ~3,7 s (5 páginas). | Nenhuma |
| Brokers | 3 brokers `healthy` desde 01/12 18:16Z, sem reinício. ISR completo (3/3) em todas as partições de `movie-events`, `movie-derived-events` e `__consumer_offsets`. Logs sem `ERROR`/`FATAL` durante o experimento. Os 2 únicos `ERROR` (broker 1) são de 18:16Z: registro de controladores na partida do cluster, antes do início. | Disponíveis |
| Lag dos consumidores | Medido às ~20:05Z. `movie-monitor-v2-live` em `movie-events`: 2137/2137, 1936/1936, 927/927, lag **0**. `movie-dashboard-real`: lag **0** nos dois tópicos. | Sem atraso |
| Latência de detecção | Cada evento S02 foi publicado de 1,1 s a 3,0 s depois da coleta que avançou o stream-time além de fim + grace: 07:00:25 → 07:00:26, 13:00:46 → 13:00:47 e 19:01:07 → 19:01:10. | Imediata após o fechamento |
| Kafka Streams | Um único `REBALANCING → RUNNING` às 19:29:43Z e nenhuma transição depois. Nenhuma linha `Rejected observation` e nenhum erro de desserialização. | Estável |
| Registros inválidos | 0 ilegíveis, 0 de outro contrato ou fonte. Os 5000 registros são `MOVIE_UPDATE`, `schemaVersion` 2, `source` `TMDB`. | Nenhum |
| Isolamento real × simulado | O real usa `movie-events`/`movie-derived-events`, `application.id` `movie-monitor-v2-live`, grupo `movie-dashboard-real` e `/api/stats` com `"mode":"real"`. O simulado usa `sim.movie-events`/`sim.movie-derived-events`, `movie-monitor-v2-sim` e `movie-dashboard-sim`. Nenhum grupo lê tópicos do outro ambiente. O gerador simulado não está em execução e `sim.movie-derived-events` continua com os 24 eventos da validação. | Isolados |

**Duplicatas.** O dashboard real informa `duplicatesIgnored: 156` porque conta também a coleta das 20:01, posterior ao corte. No período, foram 150.

---

## 4. Caracterização dos dados

### 4.1 Volume

| Medida | Valor |
|---|---|
| Observações recebidas | 4800 (48 × 100) |
| Válidas e distintas (`eventId`) | **4650** |
| Repetidas (mesmo filme, mesma coleta) | 150, em 25 das 48 coletas e envolvendo 22 filmes |
| Repetições com valores diferentes entre as cópias | **68 de 150** (rating+votos 31; votos 18; popularidade+rating+votos 7; popularidade 6; popularidade+votos 6) |
| Filmes distintos | **103** |
| Filmes distintos por coleta | 89 a 100. As repetições ocupam posições das 100 retornadas. |
| Filmes sem nenhuma avaliação (nota 0 e 0 votos) | 4 lançamentos futuros: *Avengers: Doomsday*, *Dune: Part Three*, *Star Wars: Starfighter*, *Recep Ivedik 8* |
| Votos que diminuíram entre observações | 3, sempre −1 voltando ao valor anterior na coleta seguinte (*Inception*, *Wicker*, *Ghost Soldier*) |

**Fato.** O mesmo filme apareceu em duas páginas da mesma consulta, às vezes com valores diferentes em cada cópia. Exemplo: *Wildwood* na coleta de 19:29:41, com nota 8,5 e 341 votos em uma página e 8,459 e 342 na outra.

**Hipótese.** As páginas do Discover são servidas a partir de caches ou réplicas em estados diferentes. A ordenação muda entre uma página e outra, o que faz um filme se repetir e outro ser pulado. Isso também explicaria os **21 retornos A → B → A da avaliação**, como *The Dark Knight* 8,541 → 8,5 → 8,541 e *The Godfather* 8,7 → 8,69 → 8,7. A popularidade não teve nenhum retorno.

### 4.2 Presença e cobertura

| Observações por filme | 48 | 46 | 44 | 42 | 41 | 40 | 33 | 32 | 30 | 27 | 25 | 21 | 6 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Filmes | 76 | 1 | 11 | 2 | 1 | 3 | 1 | 2 | 1 | 1 | 1 | 2 | 1 |

- **Presentes durante todo o período:** 76 filmes.
- **Cobertura efetiva** (primeira → última observação): mediana de 23,5h e mínimo de 2,5h (*Backrooms*). 102 dos 103 filmes atingiram 12 observações e 6h de cobertura no período inteiro.
- **Entraram depois da 1ª coleta:** 10.
  - 8 entraram juntos às 21:29:49: *The Matrix*, *Se7en*, *Blade Runner 2049*, *Dracula Eternal*, *A Dog's Perfect Christmas*, *Conjuring: The Beyond*, *The Beast* e *The Shadow's Edge*.
  - *Backrooms* entrou às 06:00 e *Star Wars: Starfighter* às 09:00.
- **Ausentes na última coleta:** 14, 9 deles saindo juntos às 17:31.
- **Presença intermitente** (saíram e voltaram): 8 filmes.
- **Mudanças do conjunto** concentradas em 9 coletas: 21:29, 06:00, 06:30, 07:00, 09:00, 09:30, 14:30, 17:31 e 18:31.

---

## 5. Comportamento dos indicadores

### 5.1 Frequência e magnitude

Base: 4547 pares consecutivos de observações distintas do mesmo filme.

| Indicador | Pares com alteração | Subidas / quedas | Filmes com ≥ 1 alteração | \|Δ\| quando muda (mediana / p75 / máx.) | Coletas com alguma alteração |
|---|---|---|---|---|---|
| Popularidade | **100 (2,2%)** | 12 / 88 | 100 de 103 | 4,42 / 9,23 / **93,34** | **7 de 48** |
| Avaliação | 148 (3,3%) | 71 / 77 | 72 de 103 | 0,015 / 0,037 / 0,144 | 16 de 48 |
| Votos | 202 (4,4%) | 199 / 3 | 82 de 103 | 2 / 3 / 21 | 17 de 48 |

**Variação da primeira à última observação** (103 filmes com ≥ 2 observações):

- |ΔP%|: mediana 6,65% e máximo 88,73%.
- Δ votos: mediana +4 e máximo **+39**.
- |Δ nota|: mediana 0,001 e máximo **0,275**.

### 5.2 Popularidade: um degrau por filme

**Fato.** Cada um dos 100 filmes cuja popularidade mudou teve **exatamente uma** alteração no período. Os 3 filmes sem alteração estiveram presentes só por parte do período:

- *LA BOLA NEGRA*, 19:29 → 05:30;
- *Backrooms*, 06:00 → 08:30;
- *Star Wars: Starfighter*, 09:00 → 19:01.

Fora o degrau, a popularidade ficou **constante**. A maior sequência de pares sem alteração por filme tem mediana de 25 pares (≈ 12,5h).

As alterações caíram em 7 coletas, de forma síncrona para grupos de 17 a 21 filmes:

```mermaid
xychart-beta
    title "Filmes com popularidade alterada por coleta (UTC)"
    x-axis ["19:29","20:29","21:29","22:29","23:29","00:30","01:30","02:30","03:30","04:30","05:30","06:00","06:30","07:00","08:00","09:00","09:30","10:30","11:30","12:30","13:30","14:30","15:30","16:30","17:31","18:31","19:01"]
    y-axis "filmes" 0 --> 25
    bar [0,0,0,0,0,0,0,20,0,0,0,18,17,19,0,1,21,0,0,0,0,4,0,0,0,0,0]
```

*O eixo mostra todas as coletas com alteração. As coletas omitidas entre os rótulos não tiveram nenhuma alteração de popularidade.*

| Coleta (UTC / Brasília) | Filmes alterados | Quedas / subidas |
|---|---|---|
| 02/12 02:30 / 23:30 (01/12) | 20 | 16 / 4 |
| 02/12 06:00 / 03:00 | 18 | 18 / 0 |
| 02/12 06:30 / 03:30 | 17 | 15 / 2 |
| 02/12 07:00 / 04:00 | 19 | 17 / 2 |
| 02/12 09:00 / 06:00 | 1 | 1 / 0 |
| 02/12 09:30 / 06:30 | 21 | 19 / 2 |
| 02/12 14:30 / 11:30 | 4 | 2 / 2 |

Exemplos reais, com valores e instantes de coleta:

| Filme | Antes | Depois | Coleta da alteração | Variação |
|---|---|---|---|---|
| *Whalefall* (1255833) | 71,2474 | 134,4671 | 02/12 02:30:09 | +63,22 (+88,73%) |
| *Kalki 2898-AD* (801688) | 171,2747 | 77,9392 | 02/12 07:00:25 | −93,34 (−54,49%) |
| *Iron Man* (1726) | 181,7538 | 110,3682 | 02/12 07:00:25 | −71,39 (−39,28%) |
| *Heart of the Beast* (1263337) | 171,1080 | 143,6574 | 02/12 07:00:25 | −27,45 (−16,04%) |
| *The Odyssey* (1368337) | 235,0188 | 211,9341 | 02/12 07:00:25 | −23,08 (−9,82%) |
| *Dune: Part Three* (1170608) | 62,9370 | 72,5836 | 02/12 02:30:09 | +9,65 (+15,33%) |

**Hipóteses (não verificadas):**

- A TMDB recalcula a popularidade aproximadamente uma vez por dia e propaga o novo valor em lotes, em horários diferentes para grupos diferentes de filmes.
- O predomínio de quedas (88 de 100) pode refletir o dia observado, como o fim de um pico de lançamento ou o dia da semana. Com um só dia, não é possível distinguir.
- Não se atribui causa a nenhuma variação individual.

### 5.3 Avaliação e votos: mudanças pequenas e frequentes

**Fatos:**

- As alterações de avaliação e de votos ocorrem quase sempre nas **mesmas coletas**, em 16 a 17 das 48. O intervalo entre lotes varia de 30 min a 2h30, tipicamente de 1h a 2h.
- Cada lote altera de 6 a 23 filmes.
- O incremento típico de votos é de **+2 por alteração** (máximo de +21, *Whalefall* às 02:30).
- O maior crescimento de votos em 24h foi de +39 (*Whalefall*, 196 → 235).
- A avaliação muda na terceira casa decimal (mediana de 0,015).
- A maior queda de nota em 24h foi de −0,10 (*Hexed* 6,5 → 6,4) e a maior alta foi de +0,275 (*Whalefall* 6,699 → 6,974).

```mermaid
xychart-beta
    title "Filmes com votos alterados por coleta (UTC, todas as 48 coletas)"
    x-axis ["19:29","19:59","20:29","20:59","21:29","21:59","22:29","22:59","23:29","00:00","00:30","01:00","01:30","02:00","02:30","03:00","03:30","04:00","04:30","05:00","05:30","06:00","06:30","07:00","07:30","08:00","08:30","09:00","09:30","10:00","10:30","11:00","11:30","12:00","12:30","13:00","13:30","14:00","14:30","15:00","15:30","16:00","16:30","17:01","17:31","18:01","18:31","19:01"]
    y-axis "filmes" 0 --> 25
    line [0,0,0,0,13,0,0,0,16,0,13,0,0,0,11,0,0,0,15,0,0,9,11,16,0,0,0,2,15,0,0,0,0,7,0,1,23,0,14,0,12,0,0,0,13,0,11,0]
```

**Hipótese.** Contagem e média de votos são atualizadas em lotes periódicos, mais frequentes que a popularidade, e não continuamente.

### 5.4 Concentração temporal

- **Fato.** Nenhuma alteração de popularidade ocorreu entre 19:29 e 02:00 (6,5h) nem entre 14:30 e 19:01 (4,5h). Todas se concentraram entre 02:30 e 14:30 UTC, ou seja, de 23:30 a 11:30 em Brasília.
- **Limite.** Com um único ciclo diário observado, não é possível afirmar que esse horário se repete. Essa verificação é a primeira questão para as 48h.

---

## 6. Situações de interesse

Classificação usada:

- **Detectado** — eventos publicados.
- **Ausência de detecção com dados suficientes** — janelas ou pares avaliados, nenhum satisfez a regra.
- **Insuficiência de dados** — janelas fechadas com menos de 12 observações ou de 6h.
- **Janela não fechada** — o resultado ainda não pode existir.

### 6.1 S01 — `MOVIE_TRENDING`

| Item | Resultado |
|---|---|
| Eventos publicados | **0** |
| Pares avaliados | 4547 (cada par conta só uma vez; as repetições na mesma coleta são descartadas pelo `TrendState`) |
| Pares por nº de critérios atingidos | 0 critérios: 4544; **1 critério: 3**; 2 ou 3: **0** |
| Pares que atingem cada critério | ΔP ≥ 5: 3; ΔV ≥ 100: **0**; ΔR ≥ 0,5: **0** |
| Quase-detecções | *Whalefall* às 02:30:09: ΔP +63,22, ΔV +21, ΔR +0,144 (1 de 3). *Dune: Part Three* às 02:30:09: ΔP +9,65, ΔV 0. *Clayface* às 07:00:25: ΔP +5,98, ΔV +1. |
| Maiores valores dos outros critérios | ΔV máximo em um par: +21. ΔR máximo: +0,144. |
| Classificação | **Ausência de detecção com dados suficientes.** |

Os critérios de votos e de avaliação impediram a detecção:

- O maior ganho de votos em **um dia inteiro** (+39) não chega ao exigido em **30 minutos** (+100).
- A maior alta de nota no dia (+0,275) é pouco mais da metade de 0,5.

**Influência da frequência.** A S01 compara observações consecutivas, então sua sensibilidade depende do intervalo de coleta: intervalos maiores acumulam variações maiores. Neste conjunto, porém, nem um intervalo de 24h atingiria ΔV ≥ 100. A restrição está nos dados, não apenas na frequência. A S01 não usa janelas, então fechamento e grace não se aplicam.

### 6.2 S02 — `POPULARITY_SURGE`

| Item | Resultado |
|---|---|
| Eventos publicados | **3**, todos de *Whalefall* (1255833) |
| Janelas Hopping fechadas no período | 4 intervalos × filmes = 408 janelas, das quais **302 suficientes** |
| Janelas suficientes que atingem cada critério | ΔP ≥ 20: 3; ≥ 50%: 3; final ≥ 40: 200 |
| Reconstrução independente | Os mesmos 3 eventos, nas mesmas janelas e com os mesmos valores |
| Classificação | **Detectado**. Nas demais janelas, ausência de detecção com dados suficientes, exceto no primeiro intervalo, por insuficiência (abaixo). |

**Detecções:**

| Janela Hopping | Fechou (fim + 1h) | Publicado (`detectedAt`) | Inicial → final | Crescimento | Observações | Cobertura |
|---|---|---|---|---|---|---|
| 01/12 06:00 → 02/12 06:00 | 02/12 07:00 | 02/12 07:00:26 | 71,2474 → 134,4671 | +63,22 (+88,73%) | 21 | 10h00 |
| 01/12 12:00 → 02/12 12:00 | 02/12 13:00 | 02/12 13:00:47 | 71,2474 → 134,4671 | +63,22 (+88,73%) | 33 | 16h01 |
| 01/12 18:00 → 02/12 18:00 | 02/12 19:00 | 02/12 19:01:10 | 71,2474 → 134,4671 | +63,22 (+88,73%) | 45 | 22h01 |

Trecho real do primeiro evento:

```json
{"eventType":"POPULARITY_SURGE","movieId":1255833,"title":"Whalefall","timestamp":"2026-12-02T05:30:19.780681711Z",
 "details":{"windowStart":"2026-12-01T06:00:00Z","windowEnd":"2026-12-02T06:00:00Z",
  "firstObservedAt":"2026-12-01T19:29:41.653627544Z","lastObservedAt":"2026-12-02T05:30:19.780681711Z",
  "initialPopularity":71.2474,"finalPopularity":134.4671,"absoluteGrowth":63.2197,"percentageGrowth":88.73,
  "observationCount":21,"thresholds":{"surgeMinGrowth":20,"surgeMinPercent":50,"surgeMinFinalPopularity":40,
  "minObservations":12,"minCoverageHours":6}},
 "eventId":"POPULARITY_SURGE:TMDB:1255833:1796104800000","schemaVersion":2,"source":"TMDB",
 "detectedAt":"2026-12-02T07:00:26.174499797Z"}
```

**Leitura dos fatos:**

1. **Um único degrau gerou três eventos.** A alta de *Whalefall* aconteceu entre as coletas de 02:00 e 02:30. Cada janela Hopping que contém observações antes e depois do degrau, e tem dados suficientes, publica o seu evento. Os `eventId` são distintos porque incluem o início da janela. Esse é o comportamento projetado das janelas sobrepostas: o mesmo crescimento é reportado por janelas diferentes. Não são duplicatas técnicas.
2. **Latência estrutural.** A alta foi observada às 02:30. O primeiro evento saiu às 07:00:26, quando fechou a primeira janela que a continha com dados suficientes. A janela que fechou às 01:00 terminava antes do degrau.
3. **Primeiro intervalo insuficiente.** A janela 01/12 00:00 → 02/12 00:00 fechou para os 101 filmes com no máximo 9 observações e 4h30 de cobertura, porque o experimento começou às 19:29. É o efeito esperado de aquecimento.
4. **A janela S02 também é o lado A da S05.** O tópico interno `s05-join-left-repartition` recebeu 3 registros, que são os três S02.

**Quase-detecções.** Nenhum filme além de *Whalefall* chegou perto. O segundo maior crescimento em janela suficiente foi *Dune: Part Three*, com 62,937 → 72,584 (+9,65, +15,3%), e falhou em ΔP ≥ 20 e em ≥ 50%. O critério final ≥ 40 não foi restritivo: 200 das 302 janelas o atingem.

**Janelas ainda abertas (provisório).** Na janela 02/12 00:00 → 03/12 00:00, que fecha em 03/12 01:00, *Whalefall* também contém o degrau (71,2474 às 00:00 → 134,4671). Se a popularidade final da janela for ≥ 106,8711, deve haver um **quarto** S02. A janela que começa às 06:00 já parte do valor posterior ao degrau e não deve detectar o mesmo crescimento. Isso só será confirmado na análise de 48h.

**Influência da frequência.** Com degraus diários, a coleta de 30 min só determina **em qual meia hora** o degrau é visto. O crescimento medido pela janela (primeira → última observação) não depende da frequência. A frequência importa para a suficiência: com 30 min, uma janela acumula 12 observações em 5h30 e cobre 6h em cerca de 13 coletas.

### 6.3 S03 — `MOVIE_RESURGENCE`

| Item | Resultado |
|---|---|
| Eventos publicados | **0** |
| Janelas Tumbling fechadas | Uma por filme (01/12 00:00 → 02/12 00:00, fechada às 01:00): 101 janelas, **0 suficientes** (máx. 9 observações e 4h30) |
| Tópicos internos do Join | `s03-join-left-repartition` e `s03-join-right-repartition` vazios: nenhuma queda (A) nem crescimento (B) qualificados |
| Classificação | **Insuficiência de dados** na janela fechada. **Janela não fechada** na de 02/12. **Impossível no período** pela estrutura temporal (abaixo). |

**Fato estrutural (decorre da especificação, não dos dados).** A S03 precisa de:

- uma janela Tumbling suficiente com queda (A);
- **e depois**, em relação Allen *Before*, outra janela Tumbling suficiente com crescimento (B).

A primeira janela suficiente possível é a de 02/12, que fecha em 03/12 01:00. O primeiro crescimento posterior possível está na janela de 03/12, que fecha em **04/12 01:00 UTC**, desde que haja uma coleta depois desse instante para avançar o stream-time. Portanto:

- **nenhuma S03 pode ser publicada antes de 04/12 ≈ 01:00 UTC (03/12 22:00 em Brasília)**, que é **5h30 depois do marco de 48h**;
- o horizonte de 7 dias da S03 vai muito além da duração prevista do experimento.

**Candidatos provisórios** (janela de 02/12 ainda aberta; o resultado pode mudar até 03/12 00:00):

| Filme | Primeira (00:00) → última (19:01) | Variação | Lado da S03 |
|---|---|---|---|
| *Kalki 2898-AD* | 171,2747 → 77,9392 | −54,5% | queda (A) |
| *Iron Man* | 181,7538 → 110,3682 | −39,3% | queda (A) |
| *Whalefall* | 71,2474 → 134,4671 | +88,7% | crescimento (B), mas sem queda anterior |

Se as quedas se mantiverem, elas aparecerão em `s03-join-left-repartition` depois de 03/12 01:00. Isso é uma evidência intermediária verificável na análise de 48h. Uma S03 para esses filmes exigiria, no dia 03/12:

- crescimento ≥ 20 e ≥ 30%;
- final ≥ 40;
- recuperação ≥ 50% da perda, ou seja, voltar a ≥ 124,61 no caso de *Kalki* e a ≥ 146,06 no caso de *Iron Man*.

Não há base para prever se isso vai ocorrer.

### 6.4 S05 — `MOVIE_RECEPTION_DIVERGENCE`

| Item | Resultado |
|---|---|
| Eventos publicados | **0** |
| Lado A (S02) | 3 registros em `s05-join-left-repartition` (*Whalefall*) |
| Lado B (queda de avaliação) | **0 registros** em `s05-join-right-repartition` |
| Janelas suficientes fechadas com queda de nota ≥ 0,5 | **0 de 302** (maior queda: *Focker In-Law*, 7,3 → 7,192, −0,108, +6 votos) |
| Janelas suficientes fechadas com votos +100 | **0 de 302** (maior: +39) |
| Classificação | **Ausência de detecção com dados suficientes** no lado B. O Join nunca teve par para avaliar a relação *Overlaps*. |

**Critérios que impediram.** Os dois critérios do lado B falharam com folga: a queda de nota ficou em menos de 1/4 do exigido, e o ganho de votos em menos de 2/5. Além disso, o único filme do lado A (*Whalefall*) teve **alta** de nota (+0,275).

**Hipótese.** A combinação de queda ≥ 0,5 e +100 votos em 24h exige um filme com base de votos moderada e votação rápida, como um lançamento recente na primeira semana. Neste conjunto, quem tem votos estáveis tem notas estáveis, e quem tem notas voláteis (poucos votos) não ganha 100 votos por dia.

**Fechamento das janelas.** O lado B usa a mesma agregação Hopping da S02, então valem a mesma latência e o mesmo aquecimento. O Join de ±24h com grace de 26h não foi exercitado, porque não houve registros do lado B.

---

## 7. Avaliação crítica

**1. Os dados reais apresentam variações relevantes?**
Sim, mas raras e em forma de degrau.

- Houve 1 crescimento acima de 50% (*Whalefall*, +88,7%) e 2 quedas acima de 30% (*Kalki*, −54,5%; *Iron Man*, −39,3%) entre 103 filmes.
- A popularidade mediana variou 6,65% no dia.
- Avaliação e votos variaram muito pouco: mediana de +4 votos e |Δ nota| mediano de 0,001.

**2. A coleta de 30 minutos é adequada?**

- **Para detectar:** é suficiente. Nenhuma alteração foi perdida (os degraus ficam visíveis) e a suficiência (12 observações e 6h) é atingida com folga.
- **Para o conteúdo informativo:** é redundante para a popularidade, que ficou inalterada em 97,8% dos pares. É razoável para votos e avaliação, que mudam em lotes a cada 30 min a 2h30.
- **Compromisso:** a regra de suficiência foi definida pensando em 30 min. Com 2h, por exemplo, uma janela de 24h teria no máximo 12 observações e janelas parciais seriam descartadas. Qualquer mudança exigiria rever as duas coisas juntas, e **nenhuma foi feita**.

**3. Há atualizações concentradas em determinados horários?**
Neste dia, sim.

- 100% das alterações de popularidade caíram em 7 coletas entre 02:30 e 14:30 UTC, 74% delas entre 02:30 e 07:00.
- Votos e avaliação mudam juntos, em lotes.
- Um único ciclo **não permite** afirmar que há um horário fixo.

**4. Quais critérios parecem mais restritivos?**
Em ordem, pelo que foi medido:

1. **ΔV ≥ 100** (S01, por par, e S05-B, por janela): 0 ocorrências. O máximo foi +21 por par e +39 por janela.
2. **ΔR ≥ 0,5** (S01) e **queda ≥ 0,5** (S05-B): 0 ocorrências. Máximo de +0,144 por par e queda de 0,108 por janela.
3. **≥ 50% e ΔP ≥ 20** (S02): 3 janelas de 302, todas do mesmo degrau.
4. Para a S03, a restrição atual é **temporal** (janelas Tumbling diárias), não de limiar.
5. **Final ≥ 40** não foi restritivo, porque o conjunto do Discover já é de filmes populares (popularidade mediana de 44,2 na última observação de cada filme).

**5. O que ainda não pode ser sustentado?**

- Que a TMDB atualiza a popularidade uma vez por dia em horários fixos.
- Que S01 e S05 nunca ocorrem com dados reais.
- Que os limiares estão "errados". Eles foram mantidos e não há base para calibrá-los com um único dia.
- Que o predomínio de quedas é uma tendência.
- Qualquer conclusão sobre a S03.
- Qualquer relação causal ou interpretação da popularidade como audiência.
- A taxa de eventos por dia: 3 eventos de 1 filme não formam uma amostra.

**6. O que investigar nas próximas 24 horas?** Ver §10.

---

## 8. Limitações

- **Um único dia, um único ciclo de atualização.** Não há réplica nem comparação entre dias da semana.
- **Amostra definida pelo Discover:** 100 posições por coleta, ordenadas por popularidade. Filmes fora do topo não são acompanhados e o conjunto muda ao longo do tempo (§4.2).
- **Inconsistência entre páginas do Discover:** 150 repetições, 68 com valores diferentes, e oscilações A → B → A da avaliação (§4.1). A aplicação usa a primeira cópia. Isso afeta pouco as regras atuais (as oscilações são ≤ 0,144), mas é uma fonte de ruído.
- **Aquecimento:** as primeiras janelas Hopping e Tumbling fecharam com dados insuficientes. Em 24h, só 3 dos 4 intervalos Hopping fechados eram úteis, e nenhum Tumbling.
- **S03 fora do alcance** do período de 48h por construção (§6.3). O horizonte de 7 dias não pode ser exercitado.
- **Reconstrução auxiliar:** o diagnóstico de janelas e quase-detecções é feito em Python e serve só para explicar. Ele coincidiu com os eventos publicados, mas não é a fonte oficial.
- **Lag medido uma vez** (~20:05Z), não continuamente. A ausência de atraso no período é sustentada pela latência de 1 a 3 s dos três eventos e pela ausência de reinícios e rebalanceamentos.

---

## 9. Conclusões preliminares

1. **A execução real foi íntegra:** 48/48 coletas, nenhuma falha, nenhum reinício, lag 0, nenhum registro inválido e ambientes isolados.
2. **O pipeline com janelas funcionou com dados reais:** a S02 detectou o único crescimento qualificado do dia, em três janelas Hopping. Os resultados coincidem com a reconstrução independente, e a latência corresponde ao fechamento de janela mais grace.
3. **O comportamento observado da TMDB é de degraus diários de popularidade e incrementos pequenos de votos e avaliação.** Isso explica por que só a S02 detectou algo, sem precisar supor erro na implementação.
4. **S01 e S05 ficaram limitadas pelos critérios de votos e avaliação**, que estão uma ordem de grandeza acima do que o conjunto produziu no dia. Isso é uma constatação, não uma recomendação de mudar limiares.
5. **A S03 não pode ser avaliada em 48h.** O resultado esperado dela no experimento é "sem detecção por limitação temporal", e não "sem ressurgimento".

---

## 10. Questões para a análise de 48 horas

1. A popularidade volta a mudar **uma vez por filme** em 24h? Os lotes caem nos mesmos horários (02:30, 06:00–07:00, 09:30, 14:30 UTC)?
2. Aparece o **quarto S02** de *Whalefall* na janela 02/12 00:00 → 03/12 00:00, a ser publicado por volta de 03/12 01:00?
3. A janela Tumbling de 02/12 (fecha em 03/12 01:00) publica quedas qualificadas (*Kalki 2898-AD*, *Iron Man*) em `s03-join-left-repartition`?
4. Algum filme atinge o lado B da S05? Basta conferir se `s05-join-right-repartition` continua vazio.
5. Surge alguma S02 em outro filme? Há outra alta de ≥ 50%?
6. As repetições e divergências entre páginas do Discover persistem na mesma proporção?
7. Como o conjunto acompanhado muda (entradas e saídas) em 48h?
8. Saúde: as coletas continuam completas e sem falhas, o lag continua 0 e não há reinícios?
9. **Decisão do grupo, não técnica:** estender a execução para além de 04/12 01:00 UTC, se houver interesse em dar alguma chance à S03. Isso não exige mudar código nem configuração, só manter os serviços em execução.
   **Decidido após esta análise:** a coleta foi ampliada para 96 horas, até 05/12/2026 19:29:34 UTC. O planejamento atualizado está no §13.

---

## 11. Estado atual da execução (fora do período analisado)

Medido em 02/12 entre ~20:00 e ~20:50 UTC. Não faz parte dos resultados acima.

- Serviços reais (`movie-producer`, `movie-streams-real`, `movie-dashboard-real`) e brokers em execução desde 01/12, com 0 reinícios.
- As coletas das 19:31, 20:01 e 20:31 foram publicadas normalmente, com 100 observações cada.
- `movie-events` tem 5000 registros no dump das ~20:03Z. O dashboard real, às 20:48Z, informava 4944 observações distintas, 108 filmes e 156 duplicatas ignoradas.
- 3 eventos compostos, todos S02, os mesmos do período. Nenhum evento novo depois do corte.
- O experimento **não foi interrompido, reiniciado nem reconfigurado**. Ele continua até o marco de 96h (§13).

---

## 12. Procedimentos de reprodução

Ferramentas auxiliares em `data/experiment-real/`. Essa pasta é ignorada pelo Git e guarda dumps e scripts fora do projeto. Todos os comandos abaixo são somente leitura em relação à aplicação.

```bash
# 1. Exportar os tópicos (consumidor efêmero, sem grupo da aplicação e sem commit de offsets)
docker exec kafka-broker1 sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:19092 \
  --topic movie-events --from-beginning --timeout-ms 20000 --consumer-property enable.auto.commit=false \
  --formatter-property print.timestamp=true --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.key=true > /tmp/me.dump 2>/dev/null; wc -l < /tmp/me.dump"
# (idem para movie-derived-events → /tmp/de.dump)
docker cp kafka-broker1:/tmp/me.dump data/experiment-real/movie-events-2026-12-02T2003Z.dump
docker cp kafka-broker1:/tmp/de.dump data/experiment-real/movie-derived-events-2026-12-02T2003Z.dump
# remover dos dumps a linha de aviso "Option --consumer-property is deprecated" (impressa na saída padrão)

# 2. Análise delimitada ao período
python3 -I data/experiment-real/analyze_period.py data/experiment-real/movie-events-2026-12-02T2003Z.dump \
  --derived data/experiment-real/movie-derived-events-2026-12-02T2003Z.dump \
  --since 2026-12-01T19:29:34Z --until 2026-12-02T19:29:34Z --json data/experiment-real/analysis-24h.json

# 3. Saúde e isolamento
docker logs --timestamps movie-producer          # "Published 100 observations at ..." / "Poll failed"
docker logs --timestamps movie-streams-real      # estados, "Detected ...", "Rejected observation ..."
docker inspect --format '{{.Name}} restarts={{.RestartCount}} started={{.State.StartedAt}}' movie-producer movie-streams-real movie-dashboard-real kafka-broker1 kafka-broker2 kafka-broker3
docker exec kafka-broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:19092 --describe
docker exec kafka-broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:19092 --describe --all-groups
docker exec kafka-broker1 sh -c "grep -h -E ' (ERROR|FATAL) ' /opt/kafka/logs/server.log*"   # idem broker2/3
docker run --rm --network movie-event-monitor_default curlimages/curl -s http://dashboard-real:8080/api/stats
```

O que `analyze_period.py` calcula:

- volume, repetições e divergências entre cópias;
- coletas e intervalos;
- presença, entradas e saídas;
- frequência, magnitude e concentração por coleta e por hora das alterações de cada indicador;
- maiores variações;
- pares S01 por critério;
- reconstrução das janelas Hopping e Tumbling (alinhadas à época, grace de 1h, deduplicação por instante como `WindowSummary`), com estado fechada ou aberta no stream-time do corte, suficiência e quase-detecções S02/S05-B;
- candidatos provisórios da S03;
- eventos publicados até o corte.

As saídas desta análise estão em `data/experiment-real/analysis-24h.txt` e `analysis-24h.json`. Para as 48h, basta repetir com `--until 2026-12-03T19:29:34Z` sobre um novo dump.

---

## 13. Planejamento da continuidade (atualizado em 02/12/2026)

Os resultados das primeiras 24 horas foram aprovados como base para a continuidade. O grupo decidiu **ampliar a coleta para 96 horas**. Nada foi alterado na aplicação, nos limiares, na frequência de coleta ou nas configurações, e a execução não foi interrompida nem reiniciada.

### 13.1 Marcos

| Marco | Instante (UTC) | Brasília | Período de 24h | Situação |
|---|---|---|---|---|
| 24h | 02/12/2026 19:29:34 | 16:29:34 | P1: 01/12 19:29:34 → 02/12 19:29:34 | **Concluído** (seções 1–11) |
| 48h | 03/12/2026 19:29:34 | 16:29:34 | P2: 02/12 19:29:34 → 03/12 19:29:34 | **Concluído** (seção 14) |
| 72h | 04/12/2026 19:29:34 | 16:29:34 | P3: 03/12 19:29:34 → 04/12 19:29:34 | **Concluído** (seção 15, analisado em 06/12) |
| 96h | 05/12/2026 19:29:34 | 16:29:34 | P4: 04/12 19:29:34 → 05/12 19:29:34 | **Concluído** (seção 15). A coleta continuou depois do marco |
| Excedente | — | — | 05/12 19:29:34 → 06/12 12:17:05 (corte da exportação) | **Analisado separadamente** (seção 15) |

### 13.2 Forma de apresentação das próximas análises

- **Recorte de 24h preservado.** As seções 1 a 11 descrevem P1 e não serão reescritas. As análises seguintes serão acrescentadas como novas seções.
- **Dois níveis de resultado em cada marco:**
  - **por período**: P2, P3 e P4 isoladamente, sempre comparados com P1;
  - **acumulado**: do início até o marco (0–48h, 0–72h, 0–96h).
- **Atribuição das observações a um período:** pelo `timestamp` da coleta (event-time), no intervalo [início do período, marco). Um par consecutivo entra no período da sua segunda observação, então os pares que atravessam um marco contam no período seguinte.

### 13.3 Três tempos distintos nos eventos compostos

Cada evento composto será reportado com três referências, que podem cair em períodos diferentes:

| Referência | Campo | O que significa |
|---|---|---|
| Período das observações | `firstObservedAt` → `lastObservedAt`, além de `windowStart`/`windowEnd` | Intervalo de comportamento usado pela regra. Uma janela de 24h quase sempre atravessa um marco. |
| Timestamp do evento | `timestamp` | Instante da última observação que sustenta o evento. |
| Publicação efetiva | `detectedAt` e o `CreateTime` do registro | Quando o Kafka Streams publicou. Nas janelas, isso é fim + 1h de grace, liberado pela primeira coleta depois desse instante. |

Regras de contagem:

- **"Publicados até o marco"** conta os eventos com `detectedAt` menor que o marco. É o número oficial de cada marco.
- **Os eventos publicados depois de um marco** cujas observações pertencem a um período anterior serão sinalizados e atribuídos ao período da publicação. A tabela de eventos também mostra o período das observações.
- **Janelas não fechadas no corte** serão listadas como **pendentes de fechamento**, nunca como ausência de detecção. Sua avaliação é provisória.

Fechamentos previstos:

- Hopping: às 01:00, 07:00, 13:00 e 19:00 UTC.
- Tumbling: às 01:00 UTC.

| Janela Tumbling (dia UTC) | Fecha em | Período da publicação |
|---|---|---|
| 01/12 | 02/12 01:00 | P1 (insuficiente, aquecimento) |
| 02/12 | 03/12 01:00 | P2 |
| 03/12 | 04/12 01:00 | P3 |
| 04/12 | 05/12 01:00 | P4 |
| 05/12 | 06/12 01:00 | **Depois do marco de 96h** |

**Consequência para a S03.** Dentro das 96h, os únicos pares possíveis de queda (A) seguida de crescimento (B) em janelas Tumbling distintas são:

- 02/12 → 03/12, publicação por volta de 04/12 01:00 (P3);
- 02/12 → 04/12, por volta de 05/12 01:00 (P4);
- 03/12 → 04/12, por volta de 05/12 01:00 (P4).

O horizonte de 7 dias continua maior que o experimento.

**Fim da coleta.** O stream-time só avança com novas observações. Se a coleta parar no marco de 96h, ficam sem fechar:

- as janelas Hopping iniciadas em 05/12 (00:00, 06:00, 12:00 e 18:00);
- a janela Tumbling de 05/12.

Nesse caso, elas serão reportadas como não fechadas. Fechá-las exigiria manter a coleta até cerca de 06/12 19:00 UTC, o que é uma decisão do grupo e ainda não foi tomada.

### 13.4 Objetivos adicionais das próximas análises

| Objetivo | Medidas planejadas |
|---|---|
| Recorrência dos degraus de popularidade | Por período, quantas alterações cada filme teve (0, 1 ou mais), a fração de pares sem alteração e se o padrão de "um degrau por dia" se repete em P2–P4. |
| Frequência e horários das alterações por filme | Coleta e hora (UTC e Brasília) de cada alteração, e intervalo entre degraus sucessivos do mesmo filme. Os horários dos lotes de P1 (02:30, 06:00–07:00, 09:30 e 14:30 UTC) serão comparados com os seguintes. |
| Evolução das detecções S02 | Eventos por período e acumulados, filmes distintos e os três tempos de cada evento. Verificar o 4º S02 de *Whalefall* (janela 02/12 00:00, fechamento em 03/12 01:00). |
| Intervalos candidatos à S03 | Confirmar se as quedas provisórias (*Kalki 2898-AD*, *Iron Man*) chegam a `s03-join-left-repartition` depois de 03/12 01:00. Acompanhar crescimentos posteriores e a recuperação exigida (≥ 124,61 e ≥ 146,06, respectivamente). |
| Critérios de votos e avaliação (S01, S05) | Por período: máximo de Δvotos e de Δnota por par e por janela suficiente, e a distância até ΔV ≥ 100 e ΔR ≥ 0,5. Verificar se `s05-join-right-repartition` continua vazio. |
| Duplicatas conflitantes do Discover | Por período: repetições, fração com valores divergentes, campos divergentes e retornos A → B → A. |
| Multiplicidade por janelas sobrepostas | Agrupar os eventos S02 por episódio (o mesmo degrau do mesmo filme) e contar eventos por episódio (até 4 por janela Hopping 24h/6h). Separar multiplicidade projetada de duplicata técnica pelo `eventId`. |
| Saúde | Coletas realizadas e esperadas por período, falhas, intervalos, reinícios, lag, erros nos brokers e isolamento real × simulado. |

### 13.5 Procedimento

Segue `data/experiment-real/PROCEDURE.md`, com estas regras:

- exportação somente leitura e um dump novo por marco, com o instante no nome;
- os dumps e saídas de 24h nunca são sobrescritos;
- análise por período e acumulada.

Para as estatísticas por período, o `analyze_period.py` precisa de um ajuste: as janelas devem ser reconstruídas com **todas** as observações desde o início, para que as janelas que atravessam o marco fiquem corretas, enquanto as estatísticas ficam restritas ao período. Esse ajuste será feito na análise de 48h e não afeta a aplicação.

Os slides seguem pendentes até a incorporação dos resultados finais.

---

## 14. Análise de 48 horas: segundas 24 horas (P2) e acumulado

> **Recortes.** P1 = 01/12 19:29:34 → 02/12 19:29:34 UTC (seções 1–11, preservadas). **P2 = 02/12 19:29:34 → 03/12 19:29:34 UTC.** **Acumulado 48h** = 01/12 19:29:34 → 03/12 19:29:34 UTC. Intervalos semiabertos [início, fim), sem sobreposição.
> Nenhuma observação com `timestamp` ≥ 03/12 19:29:34 entra nos resultados. O estado posterior ao marco está apenas no §14.12.
> A coleta continua até o marco de 96h (05/12 19:29:34 UTC). Nada foi alterado na aplicação, nas configurações, nos limiares ou na frequência de coleta.

### 14.1 Resumo comparativo

| Item | P1 (0–24h) | P2 (24–48h) | Acumulado 48h |
|---|---|---|---|
| Coletas realizadas / esperadas | 48 / 48 | 48 / 48 | **96 / 96** |
| Observações recebidas / distintas / repetidas | 4800 / 4650 / 150 | 4800 / 4729 / 71 | 9600 / **9379** / 221 |
| Repetições com valores diferentes | 68 de 150 | 62 de 71 | 130 de 221 |
| Filmes distintos / em todas as coletas | 103 / 76 | 112 / 76 | 114 / 64 |
| Falhas de coleta, reinícios, lag, registros rejeitados | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| Pares com alteração de popularidade | 100 de 4547 (2,2%) | 102 de 4718 (2,2%) | 202 de 9265 (2,2%) |
| Filmes com exatamente 1 degrau de popularidade | 100 de 103 | 100 de 112 (1 com 2; 11 com 0, todos com presença parcial) | — |
| Coletas com degraus de popularidade | 7 | 8 | 15 |
| Máx. Δvotos: par / janela 24h / primeira→última | +21 / +39 / +39 | +15 / +46 / +25 | +21 / +46 / **+71** |
| Máx. alta de nota em um par / maior queda em janela | +0,144 / −0,108 | +0,200 / −0,121 | +0,200 / −0,121 |
| **Eventos publicados** (`detectedAt` no recorte) | **3** S02 | **1** S02 | **4** S02 (1 filme, 1 episódio) |
| S01 / S03 / S05 publicados | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| Intervalos S03 confirmados (Tumbling fechada) | nenhum (aquecimento) | quedas: *Kalki 2898-AD*, *Iron Man*; crescimento: *Whalefall* | idem P2 |

**Principais achados das 48h:**

1. **Fato, reforçado.** Cada filme presente o período todo teve **exatamente um degrau de popularidade em cada período**. O intervalo entre degraus sucessivos do mesmo filme teve mediana de **23,0h**.
2. **Fato, novo.** Os **mesmos grupos de filmes** mudam juntos nos dois dias: 76% dos filmes ficaram no mesmo lote. Os **horários dos lotes, porém, mudaram**: só 11 de 93 filmes repetiram o horário com diferença de até 1h. A hipótese de "horário fixo" ficou enfraquecida.
3. **Fato, novo.** O Discover devolveu na mesma consulta o valor **antigo e o novo** da popularidade de um filme por até 9 coletas seguidas. Como vale a primeira cópia, a aplicação registrou o degrau de *Kalki 2898-AD* 4h30 depois de ele já aparecer na resposta.
4. **Fato, novo.** Cerca de metade das alterações de avaliação (153 de 315) é a troca entre um valor e o **mesmo valor arredondado a uma casa decimal**, como 8,541 ↔ 8,5.
5. **S02.** O **4º evento de *Whalefall*** previsto no recorte de 24h foi publicado em 03/12 01:01:31. Assim, **um único degrau gerou 4 eventos**, o máximo possível com janelas Hopping de 24h e avanço de 6h. Nenhum novo filme atingiu ≥ 50%.
6. **S03.** As quedas provisórias de 24h foram **confirmadas** pela Tumbling de 02/12 e estão no store do Join, junto com um crescimento qualificado (*Whalefall*). **Nenhuma S03** foi publicada, porque nenhum filme tem queda seguida de crescimento. Até o marco de 48h, a S03 ainda era estruturalmente impossível.
7. **S01 e S05 seguem sem detecção.** Nenhum filme ganhou 100 votos **nem em 48h** (máximo de +71), e nenhuma janela teve queda de nota ≥ 0,5 (máximo de 0,121).

### 14.2 Método da análise de 48h

- **Exportação.** Os tópicos foram exportados em 03/12 às ~20:15Z, depois do marco, com o mesmo procedimento somente leitura do §12:
  - consumidor efêmero sem `--group`, com `enable.auto.commit=false`;
  - dumps `movie-events-2026-12-03T2015Z.dump` (9800 registros) e `movie-derived-events-2026-12-03T2015Z.dump` (4 registros);
  - os dumps de 24h foram preservados.
- **Estados internos.** Os tópicos `*-repartition` são purgados pelo Kafka Streams depois do commit, e por isso a leitura deles não traz registros. Os intervalos S03 foram lidos nos **changelogs dos stores do Join** (`s03-join-store-this/other-join-store-changelog`), também por um consumidor efêmero e sem commit.
- **Recortes.** `analyze_period.py` recebeu a opção `--period-start`:
  - as estatísticas ficam restritas a [P2);
  - os **pares de fronteira** (última observação de P1 → primeira de P2) contam em P2;
  - as **janelas** são reconstruídas com todas as observações desde o início, porque uma janela de 24h quase sempre atravessa um marco.
  - Sem a opção, a saída de 24h é reproduzida exatamente (verificado por comparação). A versão de 24h foi preservada como `analyze_period.v24h.py`.
- **Comparação entre períodos.** O novo script auxiliar `analyze_compare.py` calcula:
  - degraus por filme e por período;
  - correspondência dos lotes P1 → P2;
  - lotes de avaliação e votos;
  - retornos A → B → A;
  - duplicatas conflitantes;
  - janelas fechadas em cada período;
  - os três tempos de cada evento composto.
- **Regras de contagem (do §13).**
  - Evento "publicado no período" = `detectedAt` dentro do período.
  - Janela "fechada no período" = fim + 1h dentro do período, liberada pela primeira coleta posterior.
  - Janela aberta no marco = **pendente**.

### 14.3 Continuidade e integridade

| Verificação | P1 | P2 | Evidência em P2 |
|---|---|---|---|
| Coletas realizadas / esperadas | 48 / 48 | **48 / 48** | `docker logs movie-producer`: 48 linhas `Published 100 observations`, de 02/12 19:31:11 a 03/12 19:02:40. Nenhum `Poll failed`. |
| Intervalo entre coletas | 1801,7–1803,6 s | 1801,6–1803,8 s (média 1801,9 s) | Nenhum intervalo acima de 31 min. O atraso acumulado é de ~1,5 min por dia: a 1ª coleta de P1 foi às 19:29:41 e a última de P2 às 19:02:40. |
| Registros por coleta | 100 em todas | 100 em todas | Nenhuma coleta parcial. |
| Reinícios | 0 | **0** | `docker inspect`: produtor, Streams e dashboard reais iniciados em 01/12 19:29:40Z, brokers em 01/12 18:16Z, `RestartCount=0` e `OOMKilled=false`. |
| Brokers | ISR completo, sem erros no período | **ISR completo**, sem `ERROR`/`WARN` | `--under-replicated-partitions` vazio. Nos `server.log*` dos 3 brokers, as linhas `ERROR`/`WARN` são todas de 01/12 18h–19:08, antes do início. |
| Lag | 0 | **0** | Às ~20:16Z, `movie-monitor-v2-live` estava em 4192/3647/1961 = 9800 = fim do log, e `movie-dashboard-real` também estava com lag 0. |
| Registros rejeitados pelo Streams | 0 | **0** | Os changelogs `tumbling-summary-store` e `s01-previous-observation-store` (sem cache) têm exatamente 4192/3647/1961 registros, um por registro de entrada **aceito**: todos passaram pela validação. Os logs de P2 do Streams contêm só uma linha `Detected ...`. |
| Registros ilegíveis ou de outro contrato | 0 | **0** | Os 9800 registros são `MOVIE_UPDATE`, `schemaVersion` 2, `source` `TMDB`. |
| Configuração preservada | sim | **sim** | Nenhum contêiner foi recriado ou reiniciado (o ambiente é fixado na partida). Os eventos publicados carregam os mesmos limiares (20 / 50% / 40 / 12 obs / 6h). Frequência medida de 30 min e 5 páginas × 20 = 100 registros. |
| Isolamento real × simulado | sim | **sim** | `sim.movie-derived-events` continua com 24 eventos (15+5+4), o simulador está parado desde 01/12 e cada grupo lê só os tópicos do seu ambiente. |
| Consistência com o dashboard | 156 duplicatas (com 1 coleta pós-corte) | — | Às 20:18Z, o `/api/stats` dava 9577 observações e 223 duplicatas. Isso é igual a 9379 + 198 e 221 + 2 das 2 coletas posteriores ao corte, o que confere com o dump. |

**Conclusão.** As 48h foram íntegras. As 96 coletas esperadas foram feitas, sem nenhuma falha, reinício, atraso de consumo ou rejeição, e os ambientes continuaram isolados.

### 14.4 Caracterização dos dados

| Medida | P1 | P2 | Acumulado 48h |
|---|---|---|---|
| Observações distintas | 4650 | 4729 | 9379 |
| Coletas com repetição | 25 de 48 | 24 de 48 | 49 de 96 |
| Filmes envolvidos em repetições | 22 | 16 | 31 |
| Filmes distintos por coleta | 89–100 | 91–100 | 89–100 |
| Filmes distintos | 103 | 112 | 114 |
| Entraram depois da 1ª coleta / ausentes na última / intermitentes | 10 / 14 / 8 | 18 / 13 / 11 | 21 / 15 / 28 |
| Filmes com ≥ 12 obs e ≥ 6h | 102 | 102 | 109 |
| Filmes sem avaliação (nota 0, 0 votos) | 4 | 4 (os mesmos) | 4 |

- **Mudanças do conjunto em P2.** Ficaram concentradas em 02/12 20:01 (12 entradas e 6 saídas), 03/12 16:02 (1 entrada e 9 saídas) e 18:02 (9 entradas e 3 saídas). Nas coletas de 16:02 a 17:32, a amostra teve 91 filmes distintos, porque as repetições ocupam posições das 100 retornadas.
- **Novos filmes.** Exemplos: *Star Wars*, *How the Grinch Stole Christmas*, *Violent Night 2*, *Jailer 2*, *Zootopia 2*, *Whiplash*. Nenhuma interpretação é feita sobre por que entraram.

### 14.5 Comportamento dos indicadores

#### 14.5.1 Frequência e magnitude por período

| Indicador | Período | Pares com alteração | Subidas / quedas | Filmes com ≥ 1 alteração | \|Δ\| (mediana / p75 / máx.) | Coletas com alteração |
|---|---|---|---|---|---|---|
| Popularidade | P1 | 100 (2,2%) | 12 / 88 | 100 de 103 | 4,42 / 9,23 / 93,34 | 7 de 48 |
| | P2 | 102 (2,2%) | 23 / 79 | 101 de 112 | 2,67 / 7,09 / 50,35 | 8 de 48 |
| | 48h | 202 (2,2%) | 35 / 167 | 108 de 114 | 3,34 / 7,88 / 93,34 | 15 de 96 |
| Avaliação | P1 | 148 (3,3%) | 71 / 77 | 72 de 103 | 0,015 / 0,037 / 0,144 | 16 de 48 |
| | P2 | 167 (3,5%) | 75 / 92 | 76 de 112 | 0,013 / 0,032 / 0,200 | 14 de 48 |
| | 48h | 315 (3,4%) | 146 / 169 | 91 de 114 | 0,015 / 0,035 / 0,200 | 30 de 96 |
| Votos | P1 | 202 (4,4%) | 199 / 3 | 82 de 103 | 2 / 3 / 21 | 17 de 48 |
| | P2 | 248 (5,3%) | 248 / 0 | 90 de 112 | 2 / 3 / 15 | 14 de 48 |
| | 48h | 450 (4,9%) | 447 / 3 | 96 de 114 | 2 / 3 / 21 | 31 de 96 |

**Variação primeira → última observação de cada filme:**

| Medida | P1 | P2 | 48h |
|---|---|---|---|
| \|ΔP%\| mediana / máx. | 6,65% / 88,73% (*Whalefall*) | 4,58% / 64,60% (*Kalki 2898-AD*) | 10,75% / 98,17% (*Whalefall*) |
| Δ votos mediana / máx. | +4 / +39 (*Whalefall*) | +5 / +25 (*Whalefall*) | +9 / **+71** (*Whalefall*, 196 → 267) |
| \|Δ nota\| mediana / máx. | 0,001 / 0,275 (*Whalefall*) | 0,001 / 0,200 (*Violent Night 2*, 6,6 → 6,8 com 8 → 10 votos) | 0,0025 / 0,401 (*Whalefall*, 6,699 → 7,1) |

**Maiores crescimentos e quedas de popularidade em P2** (primeira → última observação do período):

| Filme | P2: início → fim | Variação | Acumulado 48h |
|---|---|---|---|
| *Recep Ivedik 8: On Tab* (1584720) | 64,7230 → 85,2269 (degrau em 03/12 01:01) | +20,50 (+31,68%) | 66,2963 → 85,2269 (+28,55%) |
| *Clayface* (1400940) | 109,4001 → 120,6767 (12:32) | +11,28 (+10,31%) | +16,69% |
| *Whalefall* (1255833) | 134,4671 → 141,1921 (12:32) | +6,73 (+5,00%) | 71,2474 → 141,1921 (**+98,17%**) |
| *Kalki 2898-AD* (801688) | 77,9392 → 27,5877 (12:32) | **−50,35 (−64,60%)** | 171,2747 → 27,5877 (**−83,89%**) |
| *Iron Man* (1726) | 110,3682 → 78,8510 (12:32) | −31,52 (−28,56%) | 181,7538 → 78,8510 (−56,62%) |
| *Heart of the Beast* (1263337) | 143,6574 → 124,0350 (12:32) | −19,62 (−13,66%) | −27,51% |

#### 14.5.2 Popularidade: degraus em P2

**Fatos:**

- Os 76 filmes presentes em todas as coletas tiveram degrau **nos dois períodos**.
- Em P2, 100 filmes tiveram exatamente 1 degrau. O único com 2 (*LA BOLA NEGRA*) teve um deles num par que atravessa a ausência do filme entre 02/12 05:30 e 20:01.
- Os 11 filmes sem degrau em P2 tiveram presença parcial.
- Não houve nenhum retorno A → B → A da popularidade com a primeira cópia, em nenhum período.

```mermaid
xychart-beta
    title "P2 — filmes com popularidade alterada por coleta (UTC, todas as 48 coletas)"
    x-axis ["19:31","20:01","20:31","21:01","21:31","22:01","22:31","23:01","23:31","00:01","00:31","01:01","01:31","02:01","02:31","03:01","03:31","04:01","04:31","05:01","05:31","06:01","06:31","07:01","07:31","08:01","08:32","09:02","09:32","10:02","10:32","11:02","11:32","12:02","12:32","13:02","13:32","14:02","14:32","15:02","15:32","16:02","16:32","17:02","17:32","18:02","18:32","19:02"]
    y-axis "filmes" 0 --> 25
    bar [0,1,0,0,0,0,0,0,0,0,0,20,0,0,20,0,0,0,0,0,0,0,0,0,0,19,19,0,0,1,0,0,0,0,20,0,0,0,0,0,0,0,0,0,0,2,0,0]
```

| Lotes de P1 (UTC) | Filmes | Lotes de P2 (UTC) | Filmes |
|---|---|---|---|
| 02/12 02:30 | 20 | 03/12 01:01 | 20 |
| 02/12 06:00 | 18 | 03/12 02:31 | 20 |
| 02/12 06:30 | 17 | 03/12 08:01 | 19 |
| 02/12 07:00 | 19 | 03/12 08:32 | 19 |
| 02/12 09:30 | 21 | 03/12 12:32 | 20 |
| 02/12 09:00 e 14:30 | 1 e 4 | 02/12 20:01, 03/12 10:02 e 18:02 | 1, 1 e 2 |

- **Horários.** Em P1 os degraus caíram entre 02:30 e 14:30 e em P2 entre 01:01 e 18:02, com os 5 lotes grandes entre 01:01 e 12:32. Nenhuma alteração ocorreu entre 02/12 20:01 e 03/12 01:01 (5h) nem depois de 12:32, exceto 2 filmes às 18:02.

**Os mesmos filmes mudam juntos, mas em outro horário.** Os 93 filmes com exatamente 1 degrau em cada período foram cruzados entre o lote de P1 e o de P2:

| Lote em P1 | → Lote em P2 (filmes) | Fração no lote modal | Deslocamento do lote modal |
|---|---|---|---|
| 02:30 (20) | 01:01: **17**; 08:01: 2; 12:32: 1 | 17/20 | −1h29 |
| 06:00 (14 dos 18) | 02:31: **8**; 08:32: 4; 10:02: 1; 18:02: 1 | 8/14 | −3h29 |
| 06:30 (16 dos 17) | 08:01: **13**; 08:32: 3 | 13/16 | +1h31 |
| 07:00 (19) | 12:32: **19** | 19/19 | +5h32 |
| 09:30 (20 dos 21) | 08:32: **11**; 02:31: 5; 08:01: 3; 18:02: 1 | 11/20 | −0h58 |
| 14:30 (4) | 01:01: **3**; 08:01: 1 | 3/4 | +10h31 |

- **71 de 93 filmes (76%)** caíram no lote modal do seu grupo de P1.
- O intervalo entre os dois degraus do mesmo filme ficou entre 10,5h e 36,0h, com mediana de 23,0h. Só **11 de 93** repetiram o horário com diferença de até ±1h.
- O predomínio de quedas continuou: 79 de 102 em P2 (77%), contra 88 de 100 em P1.

#### 14.5.3 Avaliação e votos: lotes em P2

| Medida | P1 | P2 |
|---|---|---|
| Coletas com alteração de avaliação / de votos | 16 / 17 | 14 / 14 (as mesmas coletas) |
| Dessas, coincidem com um lote de popularidade | 7 | 8 |
| Intervalo entre coletas com alteração | 30 min a 2h30 | **30 min a 5h30** |
| Votos que diminuíram | 3 | 0 |

```mermaid
xychart-beta
    title "P2 — filmes com votos alterados por coleta (UTC, todas as 48 coletas)"
    x-axis ["19:31","20:01","20:31","21:01","21:31","22:01","22:31","23:01","23:31","00:01","00:31","01:01","01:31","02:01","02:31","03:01","03:31","04:01","04:31","05:01","05:31","06:01","06:31","07:01","07:31","08:01","08:32","09:02","09:32","10:02","10:32","11:02","11:32","12:02","12:32","13:02","13:32","14:02","14:32","15:02","15:32","16:02","16:32","17:02","17:32","18:02","18:32","19:02"]
    y-axis "filmes" 0 --> 40
    line [35,12,0,0,0,0,0,0,0,0,0,10,26,0,30,0,0,0,0,0,0,0,0,0,0,23,11,0,0,13,0,0,0,0,18,14,0,0,0,0,11,14,0,0,0,13,18,0]
```

**Fatos:**

- Em P2, avaliação e votos mudaram exatamente nas mesmas 14 coletas, quase sempre em **pares de coletas seguidas**: 19:31+20:01, 01:01+01:31, 08:01+08:32, 12:32+13:02, 15:32+16:02 e 18:02+18:32.
- Houve dois silêncios longos, sem nenhuma alteração de indicador: 02/12 20:01 → 03/12 01:01 (5h) e 03/12 02:31 → 08:01 (5h30).
- A coleta das 19:31 inclui os pares de fronteira com a última coleta de P1.

#### 14.5.4 Duplicatas conflitantes, valores simultâneos e oscilações

**Persistência das duplicatas.**

| Medida | P1 | P2 |
|---|---|---|
| Repetições (mesmo `eventId`) | 150 | 71 |
| Com valores diferentes entre as cópias | 68 (45%), em 13 filmes | **62 (87%)**, em 12 filmes |
| Campos divergentes (repetições) | votos 62, avaliação 38, popularidade 19 | votos 53, avaliação 30, popularidade 9 |
| Filmes com duplicata conflitante nos dois períodos | *Deadpool & Wolverine*, *Fight Club*, *Oppenheimer*, *The Batman* | |

- **Fato.** As repetições caíram à metade, mas a fração conflitante subiu.
- **Fato.** Os filmes envolvidos mudaram quase todos. Em P2, os mais repetidos foram *Fight Club* (17) e *Kalki 2898-AD* (9).

**Fato novo: dois valores de popularidade na mesma consulta.** Entre 03/12 08:01:59 e 12:02:15 (9 coletas), *Kalki 2898-AD* veio duas vezes em cada coleta, sempre com o valor antigo na primeira cópia e o novo na segunda:

| Coleta | 1ª cópia (usada) | 2ª cópia (ignorada) |
|---|---|---|
| 03/12 08:01:59 … 12:02:15 | pop. 77,9392, nota 6,4, 218 votos | pop. **27,5877**, nota 6,432, 219 votos |
| 03/12 12:32:17 em diante | 27,5877 (cópia única) | — |

- **Efeito.** A aplicação, que usa a primeira cópia (`TrendState`/`WindowSummary`), registrou o degrau de *Kalki* às **12:32:17**, embora o novo valor já aparecesse na resposta às **08:01:59**: um atraso de 4h30 no instante observado do degrau.
- **Resultados das regras.** Nenhum mudou:
  - a S01 vê o mesmo Δ (queda, não alta);
  - as janelas Hopping e Tumbling têm os mesmos valores inicial e final no fechamento.
- **P1.** O mesmo padrão aparece com *Dracula Eternal* (31,162 / 43,0175, 6 coletas), *The Hunger Games: Mockingjay – Part 2* (39,4499 / 34,6806, 7 coletas) e *Spirited Away* (41,9284 / 43,709, 6 coletas), entre 06:00 e 09:00 de 02/12.
- **Hipótese.** Páginas da mesma consulta do Discover refletem estados diferentes de atualização. Isso é compatível com a hipótese do §4.1, mas **não foi comprovado**.

**Fato novo: avaliação alternando com o próprio arredondamento a uma casa.**

| Medida | P1 | P2 |
|---|---|---|
| Alterações de avaliação entre observações distintas sucessivas | 148 | 167 |
| Em que um valor é o outro arredondado a 1 casa (ex.: 8,459 ↔ 8,5) | **76 (51%)** | **77 (46%)** |
| Retornos A → B → A da avaliação | 21 (19 filmes) | 33 (25 filmes) |
| Dos retornos, com o padrão de arredondamento | 18 | 26 |
| Duplicatas com avaliação divergente / com o padrão | 38 / 15 | 30 / 23 |

- **Verificação aritmética.**
  - *The Dark Knight* foi 8,541 → 8,5 → 8,541 enquanto os votos passaram de 37525 para 37529.
  - Com +2 votos sobre ~37,5 mil, a média só pode variar no máximo ~0,0001, de modo que a variação de 0,041 **não pode vir dos votos novos**.
- **Hipótese.** Parte das respostas traz a média arredondada a uma casa decimal.
- **Efeito.**
  - Cerca de metade das "alterações" de avaliação pode ser de representação, e não de mudança real.
  - A diferença é ≤ 0,05, então não altera nenhum resultado frente a ΔR ≥ 0,5 ou à queda ≥ 0,5.

**Votos.** Em P2 não houve nenhuma diminuição. O único retorno foi *Ghost Soldier*: 43 → 42 em 02/12 14:30, de volta a 43 em 03/12 01:01.

**Correções de detalhe sobre o recorte de 24h** (o texto do §4.1 foi preservado):

1. **"Votos −1 voltando ao valor anterior na coleta seguinte" (§4.1).** Isso vale só para *Inception*, de 13:00 para 13:30.
   - *Wicker* voltou a 106 às 18:31, 4h depois.
   - *Ghost Soldier* voltou a 43 só em 03/12 01:01, em P2.
2. **"21 retornos A → B → A".** O número está correto com esta definição: retorno ao valor anterior **na sequência de valores distintos** do filme, com a primeira cópia. O retorno não acontece necessariamente na coleta seguinte. Com três observações consecutivas, o número seria 0.

Nenhuma das duas correções altera eventos ou conclusões.

### 14.6 Situações de interesse

#### 14.6.1 S01 — `MOVIE_TRENDING`

| Item | P1 | P2 | 48h |
|---|---|---|---|
| Eventos publicados | 0 | **0** | 0 |
| Pares avaliados | 4547 | 4718 (inclui os de fronteira) | 9265 |
| Pares com 1 critério / 2 ou 3 critérios | 3 / 0 | 4 / **0** | 7 / 0 |
| Pares com ΔP ≥ 5 / ΔV ≥ 100 / ΔR ≥ 0,5 | 3 / 0 / 0 | 4 / **0** / **0** | 7 / 0 / 0 |
| Maior ΔV em um par | +21 | +15 (*Clayface*, 03/12 12:32) | +21 |
| Maior ΔR em um par | +0,144 | +0,200 (*Violent Night 2*, 08:32, +2 votos) | +0,200 |

**Quase-detecções em P2** (1 de 3 critérios):

| Filme | Coleta | ΔP | ΔV | ΔR |
|---|---|---|---|---|
| *Recep Ivedik 8: On Tab* | 01:01 | +20,50 | 0 | 0 |
| *Clayface* | 12:32 | +11,28 | +15 | +0,058 |
| *Whalefall* | 12:32 | +6,73 | +12 | +0,055 |
| *Violent Night 2* | 02:31 | +5,87 | 0 | 0 |

*Recep Ivedik 8* ainda não tem nenhum voto.

**Restrição, comparada entre períodos.** O ΔV máximo por par caiu de +21 para +15. Em 48h, o maior ganho de votos de **um filme no período inteiro** foi de +71, ainda abaixo do ΔV ≥ 100 exigido em 30 min.

A restrição é dos dados, com qualquer frequência de coleta entre 30 min e 48h. A S01 não depende de janela, fechamento ou grace.

#### 14.6.2 S02 — `POPULARITY_SURGE`

| Item | P1 | P2 | 48h |
|---|---|---|---|
| Eventos publicados (`detectedAt` no recorte) | 3 | **1** | **4** |
| Filmes / episódios (degraus) | 1 / 1 | 1 / o mesmo episódio | **1 / 1** (*Whalefall*) |
| Janelas Hopping fechadas no período (suficientes) | 408 (302) | 432 (418) | 840 (720) |
| Janelas suficientes com ΔP ≥ 20 / ≥ 50% / final ≥ 40 | 3 / 3 / 200 | 4 / 1 / 239 | 7 / 4 / 439 |
| Novos filmes com ≥ 50% | — | **nenhum** | — |

**O 4º evento de *Whalefall* foi publicado.** Ele veio da janela 02/12 00:00 → 03/12 00:00:

- 71,2474 → 134,4671 (+63,22; +88,73%);
- 48 observações e cobertura de 23h31;
- valor final ≥ 106,8711, como previsto no §6.2.

**Três tempos de cada evento.** Todos os eventos vêm do mesmo degrau, observado em 02/12 02:30:09 (P1).

| # | Janela (fecha em fim + 1h) | Período das observações | `timestamp` | Coleta que avançou o stream-time | `detectedAt` (período) | Publicação − (fim + 1h) | Publicação − degrau |
|---|---|---|---|---|---|---|---|
| 1 | 01/12 06:00 → 02/12 06:00 (07:00) | 01/12 19:29:41 → 02/12 05:30:19 (P1) | 02/12 05:30:19 | 07:00:25 | 02/12 07:00:26 (**P1**) | 26 s | 4h30 |
| 2 | 01/12 12:00 → 02/12 12:00 (13:00) | 01/12 19:29:41 → 02/12 11:30:40 (P1) | 02/12 11:30:40 | 13:00:46 | 02/12 13:00:47 (**P1**) | 47 s | 10h31 |
| 3 | 01/12 18:00 → 02/12 18:00 (19:00) | 01/12 19:29:41 → 02/12 17:31:02 (P1) | 02/12 17:31:02 | 19:01:07 | 02/12 19:01:10 (**P1**) | 70 s | 16h31 |
| 4 | 02/12 00:00 → 03/12 00:00 (03/12 01:00) | 02/12 00:00:00 → 23:31:25 (**P1 e P2**) | 02/12 23:31:25 (**P2**) | 03/12 01:01:30 | 03/12 01:01:31 (**P2**) | 91 s | **22h31** |

**Leitura:**

1. **O 4º evento atravessa o marco de 24h.**
   - O degrau e 39 das 48 observações estão em P1.
   - O `timestamp` e a publicação estão em P2.
   - Pelas regras do §13.3, ele conta como publicado em **P2**.
2. **A multiplicidade é projetada, não duplicata técnica.**
   - Uma janela de 24h com avanço de 6h é coberta por 24/6 = **4** janelas.
   - As 4 que contêm o degrau começam em 01/12 06:00, 12:00 e 18:00 e em 02/12 00:00. Todas tinham dados suficientes e observação anterior ao degrau, por isso as 4 publicaram.
   - A janela de 02/12 06:00 já começa depois do degrau. A reconstrução confirma que ela e as seguintes não detectam nada.
   - São 4 `eventId` distintos e 4 registros no tópico, sem nenhuma repetição: **1 episódio → 4 eventos**, o máximo possível.
3. **A latência é estrutural e cresce janela a janela, de 4h30 a 22h31 depois do degrau.**
   - A publicação ocorre ~1 s depois da coleta que leva o stream-time além de fim + 1h (01:01:30,4 → 01:01:31,5).
   - A diferença entre a publicação e fim + 1h subiu de 26 s para 91 s só por causa do deslocamento acumulado dos horários de coleta.
4. **Quase-detecção.** *Recep Ivedik 8: On Tab* subiu 64,7230 → 85,2269 (+20,50; +31,7%) em 3 janelas fechadas em P2, com início em 02/12 06:00, 12:00 e 18:00.
   - Falhou só no critério de ≥ 50%.
   - Em P2, o critério de ≥ 50% foi o que limitou a S02. O critério final ≥ 40 não foi restritivo.

#### 14.6.3 S03 — `MOVIE_RESURGENCE`

| Item | P1 | P2 | 48h |
|---|---|---|---|
| Eventos publicados | 0 | **0** | 0 |
| Janelas Tumbling fechadas (suficientes) | 101 (0), dia 01/12 | 108 (**103**), dia 02/12, fechada em 03/12 01:00 (coleta 01:01:30) | 209 (103) |
| Quedas qualificadas (lado A) | — | **2**: *Kalki 2898-AD*, *Iron Man* | 2 |
| Crescimentos qualificados (lado B) | — | **1**: *Whalefall* | 1 |

**Classificação dos intervalos:**

| Filme | Janela | Primeira → última | Variação | Situação no marco de 48h |
|---|---|---|---|---|
| *Kalki 2898-AD* | 02/12 | 171,2747 → 77,9392 | −93,34 (−54,49%) | **Queda confirmada.** Fechada e no store do Join (`s03-join-store-this`, partição 1). |
| *Iron Man* | 02/12 | 181,7538 → 110,3682 | −71,39 (−39,28%) | **Queda confirmada.** Store do Join (partição 2). |
| *Whalefall* | 02/12 | 71,2474 → 134,4671 | +63,22 (+88,73%) | **Crescimento confirmado.** `s03-join-store-other`. Sem queda anterior, não forma S03. |
| *Kalki 2898-AD* | 03/12 | 77,9392 → 27,5877 | −64,60% | **Provisório** (janela aberta, fecha em 04/12 01:00). |
| *Recep Ivedik 8* | 03/12 | 64,7230 → 85,2269 | +31,68% | **Provisório**, crescimento. Sem queda anterior. |
| *Iron Man* | 03/12 | 110,3682 → 78,8510 | −28,56% | Não qualifica, porque < 30%. |

**As recuperações não ocorreram.** *Kalki* e *Iron Man* continuaram caindo em P2 e não tiveram nenhuma subida.

- **Recuperação exigida contra a queda de 02/12:** final ≥ 124,61 (*Kalki*) e ≥ 146,06 (*Iron Man*).
- **No marco de 48h:** 27,5877 e 78,8510.
- Não há recuperação provisória a relatar.

**Por que nenhuma S03 foi publicada até 48h.** Há duas razões independentes:

- **Estrutural.** O lado B precisa vir de uma janela Tumbling **posterior** (Allen *Before*). A primeira possível (03/12) só fecha em 04/12 01:00, depois do marco: "janela não fechada".
- **Correlação.** O único crescimento confirmado (*Whalefall*) é de um filme sem queda. O Join é por `movieId`, e quedas e crescimento de filmes diferentes não se combinam.

A presença de intervalos A e B nos stores sem publicação mostra que **intervalos qualificados isolados não bastam**. A situação composta exige a correlação temporal no mesmo filme, e o sistema não gerou nenhum falso positivo.

**Limites que permanecem.**

- Pares ainda possíveis dentro das 96h (§13.3):
  - 02/12 → 03/12, publicação em ~04/12 01:00;
  - 02/12 → 04/12 e 03/12 → 04/12, publicação em ~05/12 01:00.
- O horizonte de 7 dias não será exercitado.
- Uma queda forte pode **tirar o filme da amostra do Discover**, que tem só os 100 primeiros por popularidade. Isso tornaria a recuperação inobservável (questão para 72h).

#### 14.6.4 S05 — `MOVIE_RECEPTION_DIVERGENCE`

| Item | P1 | P2 | 48h |
|---|---|---|---|
| Eventos publicados | 0 | **0** | 0 |
| Lado A (S02) no Join | 3 | 1 | **4** (`s05-join-left-repartition` = 4 e `s05-join-store-this` = 4) |
| Lado B (queda ≥ 0,5 e +100 votos) | 0 | **0** | **0** (`s05-join-right-repartition` e `s05-join-store-other` vazios) |
| Janelas suficientes fechadas no período | 302 | 418 | 720 |
| Maior queda de nota em janela | 0,108 (*Focker In-Law*) | 0,121 (*THE FURTHER MIS-ADVENTURES OF CLIFF BOOTH*, 7,8 → 7,679, +1 voto) | 0,121 |
| Maior ganho de votos em janela | +39 | +46 (*Whalefall*, 02/12 00:00) | +46 |
| Janelas com queda ≥ 0,1 / ganho ≥ 20 votos / ambos | 4 / 6 / 0 | 5 / 24 / **0** | 9 / 30 / 0 |

**Os dois critérios continuam restringindo:**

- a queda de nota chegou a 24% do exigido (0,121 de 0,5);
- o ganho de votos chegou a 46%;
- e eles nunca ocorreram na mesma janela.

Não há candidato à relação *Overlaps*, e o Join de ±24h com grace de 26h continua sem exercício do lado B.

**Hipótese do §6.4, sem refutação nem confirmação.** No conjunto, quem ganha votos tem nota estável ou em alta, e quem tem nota volátil tem poucos votos. Exemplo: o maior ganho em janela (*Whalefall*) veio com **alta** de nota.

### 14.7 Validação independente

A reconstrução auxiliar (`analyze_period.py`) foi comparada com o que o Kafka Streams publicou ou guardou:

| Item | Esperado pela reconstrução | Observado na aplicação | Divergência |
|---|---|---|---|
| S02 em 48h | 4 (*Whalefall*, janelas 01/12 06:00, 12:00, 18:00 e 02/12 00:00), com os mesmos valores e n = 21, 33, 45 e 48 | 4 eventos, mesmas janelas, valores e `observationCount` | Nenhuma |
| S02 em janelas fechadas em P2 | 1 | 1 (`detectedAt` 03/12 01:01:31) | Nenhuma |
| S03 lado A, Tumbling de 02/12 | *Kalki*, *Iron Man* | Os 2 no changelog `s03-join-store-this` (offsets de `s03-join-left-repartition` = 2) | Nenhuma |
| S03 lado B, Tumbling de 02/12 | *Whalefall* | 1 no changelog `s03-join-store-other` (`s03-join-right-repartition` = 1) | Nenhuma |
| S03 publicados | 0 | 0 | Nenhuma |
| S05 lado A / lado B / publicados | 4 / 0 / 0 | 4 / 0 / 0 | Nenhuma |
| S01 | 0 | 0 | Nenhuma |

**Fatores verificados:**

- **Fechamento das janelas.** O fechamento acontece na primeira coleta depois de fim + 1h (01:01:30, 07:00:25, 13:00:46, 19:01:07), e a reconstrução usa a mesma condição: fim + 1h ≤ stream-time.
- **Stream-time.** É o maior event-time processado. No marco de 48h era 03/12 19:02:40. As janelas que fecham em 04/12 ficaram pendentes.
- **Grace e ordenação.**
  - O `CreateTime` de cada registro coincide com o `timestamp` da observação (diferença < 1 ms).
  - Dentro de cada partição, os instantes são não decrescentes.
  - **Nenhum registro chegou atrasado**, e o grace de 1h só atrasou a publicação, sem nunca acolher dados tardios.
- **Observações repetidas.**
  - A reconstrução usa a primeira cópia, como a aplicação.
  - O caso *Kalki* (§14.5.4) mostra que a ordem das cópias pode deslocar **o instante observado** de um degrau. Neste período, isso não mudou nenhum resultado.
  - `observationCount` = 48 no 4º evento confirma a deduplicação por instante: 48 coletas e nenhuma cópia contada duas vezes.
- **Cobertura mínima.**
  - Em P2, 14 das 432 janelas Hopping e 5 das 108 Tumbling fechadas foram insuficientes.
  - Todas são de filmes que entraram no conjunto ou saíram dele.
  - O aquecimento só afetou as primeiras janelas de P1.
- **Multiplicidade.** Há 4 eventos por episódio de S02, explicada no §14.6.2. A multiplicidade também vale para o lado A da S05, que recebeu os 4.
- **Correlação entre intervalos.**
  - S05: nenhum par, porque o lado B está vazio.
  - S03: há intervalos A e B, mas de filmes diferentes e na mesma janela, sem relação *Before*.

**Conclusão.** Não houve divergência entre a reconstrução independente e a aplicação em nenhuma situação, nem em P1, nem em P2, nem no acumulado.

### 14.8 Evolução das hipóteses

| Hipótese (origem) | Evidência em P1 | Evidência em P2 | Situação em 48h |
|---|---|---|---|
| A popularidade é recalculada ~1 vez por dia e propagada em lotes (§5.2) | 100 filmes com 1 degrau | 100 filmes com 1 degrau. Intervalo mediano de 23,0h entre degraus. Lotes de ~20 filmes. | **Reforçada.** Continua sendo hipótese sobre a TMDB. |
| Os lotes caem em horários fixos (§5.4, §10.1) | Um só ciclo, sem conclusão | Lotes deslocados de −3h29 a +10h31. Só 11/93 filmes com o mesmo horário ±1h. | **Enfraquecida** |
| Os mesmos grupos de filmes são atualizados juntos (nova) | — | 76% dos filmes no mesmo lote modal. 19/19 do lote de 07:00 juntos às 12:32. | **Nova, sustentada por 2 ciclos** |
| O predomínio de quedas reflete o dia observado (§5.2) | 88/100 quedas | 79/102 quedas | **Persistiu.** Uma alternativa compatível é o efeito de seleção da amostra: o Discover ordena por popularidade, então os filmes entram no topo em alta e tendem a cair depois. Não é possível distinguir. |
| As páginas do Discover refletem estados diferentes (§4.1) | 68 duplicatas conflitantes | 62 conflitantes. Valor antigo e novo na mesma consulta por 9 coletas (*Kalki*). | **Compatível e mais detalhada.** Não comprovada. |
| Avaliação e votos são atualizados em lotes de 30 min a 2h30 (§5.3) | 16–17 coletas | 14 coletas, aos pares, com silêncios de até 5h30 | **Parcialmente enfraquecida.** Os lotes persistem, mas a periodicidade não. |
| Parte das alterações de avaliação é arredondamento a 1 casa (nova) | 76/148 (verificado depois) | 77/167 | **Nova.** O padrão é um fato. A origem é hipótese. |
| S01 e S05 limitadas pelos critérios de votos e avaliação (§9.4) | máx. +39 votos/24h | máx. +71 votos/48h. Queda de nota ≤ 0,121. | **Reforçada.** É uma constatação, não uma recomendação. |
| A S05-B exige um lançamento recente com votação rápida (§6.4) | — | Nenhum filme com +100 votos | **Sem teste possível** nesta amostra |

### 14.9 Avaliação crítica

**1. Descobertas de 24h reforçadas (com números):**

- **Integridade:** 96/96 coletas, 0 falhas, 0 reinícios, lag 0 e 0 rejeições.
- **Um degrau de popularidade por filme e por dia:** 100/100 em P2, com intervalo mediano de 23,0h.
- **Votos e nota restringem S01 e S05:** máximo de +71 votos em 48h e queda máxima de nota de 0,121 em janela.
- **S02 coerente com a reconstrução:** 4/4.

**2. Hipóteses enfraquecidas:**

- horários fixos dos lotes (só 11/93 dentro de ±1h);
- periodicidade de 30 min a 2h30 nas atualizações de avaliação e votos (silêncios de 5h e 5h30).

**3. Comportamentos novos:**

- os mesmos grupos de filmes mudam juntos (76%);
- valor antigo e novo na mesma consulta (*Kalki*, 9 coletas; 3 casos em P1);
- avaliação alternando com o próprio arredondamento (cerca de 50% das alterações);
- crescimento S03 qualificado (*Whalefall*) e quedas confirmadas sem par possível;
- a primeira janela S02 a atravessar um marco (o 4º evento).

**4. Frequência de coleta:**

- **Popularidade:** com um degrau diário, a coleta de 30 min é redundante para o valor (97,8% dos pares sem alteração nos dois períodos). Ela só define em que meia hora o degrau é visto.
- **Duplicatas:** o caso *Kalki* mostra que o instante observado do degrau pode depender **mais da composição das páginas** do que da frequência.
- **Avaliação e votos:** mudam em lotes separados por até 5h30.
- **Cadência e suficiência:** a frequência continua acoplada à regra de suficiência (12 observações e 6h).
- **Deslocamento:** a cadência atrasa ~1,8 s por coleta e já deslocou os horários de :29/:59 para :02/:32, o que adia alguns segundos a coleta que fecha cada janela.
- **Sem mudança:** nada disso justifica mudar a frequência durante o experimento, e nada foi mudado.

**5. Limiares:**

- **ΔV ≥ 100** (S01 por par, S05-B por janela) ficou **inalcançável para qualquer filme mesmo em 48h**: o máximo foi +71.
- **ΔR ≥ 0,5 e queda ≥ 0,5:** o máximo absoluto foi 0,401 em 48h (alta), e a queda máxima em janela, 0,121.
- **S02 ≥ 50%:** foi o critério que separou *Whalefall* (+88,7%) de *Recep Ivedik 8* (+31,7%). O ΔP ≥ 20 sozinho seria atingido por 2 filmes.
- **S03:** os limiares de queda (≥ 30%) e de crescimento foram atingidos por 3 filmes em um dia. O que falta é a recuperação do **mesmo** filme, e o padrão observado foi de quedas sucessivas.
- **Final ≥ 40:** segue não restritivo.
- **Sem recalibração:** essas são constatações sobre esta amostra e este período, não uma recalibração.

**6. Decisões de arquitetura com relevância prática demonstrada:**

1. **Suppress `untilWindowCloses` com grace de 1h.** Um único resultado final por janela, publicado na primeira coleta depois de fim + 1h, sem resultados intermediários ou retratados. Foram 4 eventos e 0 duplicatas técnicas.
2. **`eventId` com início da janela.** Distingue a multiplicidade projetada (4 por episódio) de uma duplicata técnica.
3. **Deduplicação por `eventId`/instante (primeira cópia).** Indispensável com 221 repetições em 48h, 130 delas conflitantes. A contrapartida é a sensibilidade à ordem das cópias (*Kalki*).
4. **Event-time e stream-time movidos pelos dados.** O fechamento depende da próxima coleta, o que explica a latência e o problema do fim da coleta (§13.3).
5. **Regra de suficiência.** Impediu avaliar janelas de aquecimento e de filmes que entram ou saem do conjunto (19 janelas em P2).
6. **Agregação Hopping compartilhada S02/S05.** O lado A da S05 foi alimentado sem custo adicional (4 registros).
7. **Join S03 com stores persistentes (changelog).** Os intervalos A e B de 02/12 ficaram retidos à espera de um par em dias seguintes. Isso é visível nos changelogs. A tolerância a falhas não foi testada, porque não houve reinício.
8. **Isolamento por tópicos e `application.id`.** O ambiente simulado ficou intacto durante 48h com tudo em execução no mesmo cluster.

**7. Resultados de interesse para a apresentação acadêmica:**

- **Um degrau, quatro eventos.** *Whalefall* mostra janelas sobrepostas, Suppress e latência estrutural de 4h30 a 22h31, com os três tempos do 4º evento atravessando o marco.
- **Os mesmos filmes mudam juntos, mas não na mesma hora.** A tabela de lotes de P1 → P2 ilustra isso.
- **Dois valores na mesma resposta** (*Kalki*) e o efeito da regra "primeira cópia vence".
- **8,541 ↔ 8,5 com 37 mil votos:** um ruído de representação detectável por aritmética.
- **S03:** intervalos A e B qualificados existem, mas não do mesmo filme. A ausência de evento é a resposta correta de uma situação composta.
- **Limiares em perspectiva:** o gráfico abaixo compara o ΔV observado com o exigido.

```mermaid
xychart-beta
    title "Maior ganho de votos observado × limiar ΔV ≥ 100"
    x-axis ["Par (30 min)", "Janela 24h (P1)", "Janela 24h (P2)", "Filme em 48h"]
    y-axis "votos" 0 --> 110
    bar [21, 39, 46, 71]
    line [100, 100, 100, 100]
```

**8. O que investigar nas próximas 48h:** ver §14.11.

**Possibilidades futuras** (registradas para depois do experimento, **não** aplicadas):

- registrar a página e a posição de cada registro, para estudar as duplicatas;
- avaliar a política de escolha entre cópias divergentes;
- normalizar a avaliação para neutralizar o arredondamento;
- discutir os limiares de votos e avaliação com base em mais dias ou em outra fonte de amostra;
- emitir um marcador de tempo periódico que permita fechar janelas sem novos dados.

### 14.10 Conclusões intermediárias (48h)

1. **Execução íntegra nas 48h:** 96/96 coletas, sem falhas, reinícios, atraso de consumo nem rejeições, e com ambientes isolados.
2. **Nenhuma divergência entre a aplicação e a reconstrução independente** em S01, S02, S03 (lados A e B) e S05.
3. **A S02 é a única situação detectada até 48h:** 4 eventos de um único episódio, e a multiplicidade é a projetada.
4. **A S03 avançou do "impossível por estrutura" para "intervalos qualificados confirmados, sem correlação no mesmo filme".** A primeira publicação possível é em 04/12 ≈ 01:00, fora deste recorte.
5. **O comportamento da TMDB foi caracterizado em dois ciclos.** São degraus diários por grupos estáveis de filmes, em horários variáveis. As duplicatas conflitantes podem trazer valores de estados diferentes na mesma consulta, e a avaliação tem ruído de arredondamento.
6. **S01 e S05 seguem limitadas por votos e avaliação, agora com 48h de evidência.** Isso é uma constatação, não uma alteração proposta.

### 14.11 Questões para a análise de 72 horas

1. **Tumbling de 03/12 (fecha em 04/12 01:00).**
   - A queda de *Kalki* (−64,6%) e o crescimento de *Recep Ivedik 8* (+31,7%) são confirmados?
   - Surge alguma S03 do par 02/12 → 03/12?
2. **Recuperação exigida em 04/12 (Tumbling que fecha em 05/12 01:00):**
   - *Kalki*: ≥ 124,61 contra a queda de 02/12, ou ≥ 52,76 (e ≥ 40) contra a de 03/12;
   - *Iron Man*: ≥ 146,06;
   - o filme continua na amostra do Discover depois de quedas fortes?
3. **Lotes.** Os grupos de P1/P2 continuam juntos em P3? O deslocamento dos horários se repete ou é aleatório?
4. **Duplicatas.** Valores simultâneos (antigo/novo) e arredondamento da avaliação persistem na mesma proporção? Algum caso muda o resultado de uma regra?
5. **Outros candidatos à S02 (≥ 50%).** O caso *Recep Ivedik 8* mostrou que o critério de ≥ 50% decide.
6. **Saúde.** Coletas 48/48, lag 0, nenhum reinício ou erro nos brokers?
7. **Pendente para o grupo.** Manter a coleta até ~06/12 19:00 para fechar as janelas de 05/12 (§13.3)?

### 14.12 Estado atual da execução (fora do recorte de 48h)

Medido em 04/12 às ~12:33 UTC. Pertence a P3, **não entra nos resultados acima** e será analisado formalmente no marco de 72h.

- **Serviços.**
  - Produtor, Streams, dashboard e brokers em execução, com 0 reinícios.
  - Coletas publicadas normalmente a cada 30 min, de 03/12 19:32:42 a 04/12 12:33:44, sem `Poll failed`.
  - O Streams não registrou nenhuma linha nova desde o marco.
- **Lag.** `movie-monitor-v2-live` estava em 5506/4894/2700 (13100 registros), com lag 0.
- **Dashboard.** O `/api/stats` mostrava 116 filmes, 12745 observações distintas, 255 duplicatas ignoradas e **4 eventos compostos**, todos S02, os mesmos de 48h. Nenhum evento novo foi publicado depois de 03/12 01:01:31.
- **Tumbling de 03/12 fechada.** A coleta de 04/12 01:03:02 fechou a janela, e os stores do Join S03 passaram a conter:
  - lado A: *Kalki 2898-AD*, 03/12, 77,9392 → 27,5877;
  - lado B: *Recep Ivedik 8*, 03/12, 64,7230 → 85,2269.
- **Nenhuma S03 publicada.** São filmes diferentes. *Iron Man* não entrou no lado A de 03/12 (−28,6%).
- **Indício a verificar em 72h.** A última observação de *Kalki* na janela de 03/12 é de 22:32:52. O filme pode ter saído da amostra.
- **O experimento não foi interrompido, reiniciado nem reconfigurado.**

### 14.13 Reprodução (48h)

```bash
# Exportação (somente leitura; um único comando docker por chamada)
docker exec kafka-broker1 sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:19092 \
  --topic movie-events --from-beginning --timeout-ms 30000 --consumer-property enable.auto.commit=false \
  --formatter-property print.key=true --formatter-property print.timestamp=true \
  --formatter-property print.partition=true --formatter-property print.offset=true 2>/dev/null \
  | grep -v deprecated > /tmp/me48.dump; wc -l < /tmp/me48.dump"
# (idem movie-derived-events → /tmp/de48.dump)
docker cp kafka-broker1:/tmp/me48.dump data/experiment-real/movie-events-2026-12-03T2015Z.dump
docker cp kafka-broker1:/tmp/de48.dump data/experiment-real/movie-derived-events-2026-12-03T2015Z.dump

# Stores do Join S03/S05 (changelogs; consumidor efêmero, sem commit)
docker exec kafka-broker1 sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:19092 \
  --topic movie-monitor-v2-live-s03-join-store-this-join-store-changelog --from-beginning --timeout-ms 15000 \
  --consumer-property enable.auto.commit=false \
  --key-deserializer org.apache.kafka.common.serialization.ByteArrayDeserializer 2>/dev/null | grep -v deprecated"
# (idem s03-join-store-other-join-store-changelog e s05-join-store-*-join-store-changelog)

# Análises (cd data/experiment-real)
python3 -I analyze_period.py movie-events-2026-12-03T2015Z.dump --derived movie-derived-events-2026-12-03T2015Z.dump \
  --since 2026-12-01T19:29:34Z --until 2026-12-03T19:29:34Z --json analysis-48h-acumulado.json > analysis-48h-acumulado.txt
python3 -I analyze_period.py movie-events-2026-12-03T2015Z.dump --derived movie-derived-events-2026-12-03T2015Z.dump \
  --since 2026-12-01T19:29:34Z --period-start 2026-12-02T19:29:34Z --until 2026-12-03T19:29:34Z \
  --json analysis-48h-periodo.json > analysis-48h-periodo.txt
python3 -I analyze_compare.py movie-events-2026-12-03T2015Z.dump --derived movie-derived-events-2026-12-03T2015Z.dump \
  --since 2026-12-01T19:29:34Z --cuts 2026-12-02T19:29:34Z,2026-12-03T19:29:34Z \
  --json analysis-48h-comparacao.json > analysis-48h-comparacao.txt
```

- **Saúde.** Os comandos são os mesmos do §12, com `kafka-get-offsets.sh` para os offsets de todos os tópicos, inclusive os internos.
- **Saídas preservadas** em `data/experiment-real/`, fora do Git:
  - `analysis-48h-acumulado.*`;
  - `analysis-48h-periodo.*`;
  - `analysis-48h-comparacao.*`.

---

## 15. Análise final: 96 horas oficiais, período excedente e consolidação (06/12/2026)

> **Recortes sem sobreposição** (UTC; atribuição pelo `timestamp` da coleta):
>
> | Recorte | Intervalo |
> |---|---|
> | P1 | 01/12 19:29:34 → 02/12 19:29:34 |
> | P2 | 02/12 19:29:34 → 03/12 19:29:34 |
> | P3 | 03/12 19:29:34 → 04/12 19:29:34 |
> | P4 | 04/12 19:29:34 → 05/12 19:29:34 |
> | **Oficial de 96h** | P1 a P4 |
> | **Excedente** | 05/12 19:29:34 → corte da exportação (06/12 12:17:05; última observação às 12:06:46) |
> | **Total disponível** | Oficial + excedente |
>
> - **O excedente não entra no resultado oficial.** Os eventos contam no recorte em que foram **publicados** (`detectedAt`).
> - **Preservação:** as seções 1 a 14 ficam preservadas. As correções estão no §15.14.
> - **Documentos complementares:**
>   - [13 — Análise de sensibilidade](13-PARAMETER-SENSITIVITY-ANALYSIS.md);
>   - [14 — Preservação dos dados e operação](14-DATA-PRESERVATION-AND-OPERATIONS.md).

### 15.1 Resumo executivo final

| Item | P1 | P2 | P3 | P4 | **Oficial 96h** | Excedente | Total |
|---|---|---|---|---|---|---|---|
| Coletas (esperadas) | 48 (48) | 48 (48) | 48 (48) | 48 (48) | **192 (192)** | 34 (34) | 226 (226) |
| Registros recebidos | 4800 | 4800 | 4800 | 4800 | **19200** | 3400 | 22600 |
| Observações distintas | 4650 | 4729 | 4744 | 4706 | **18829** | 3392 | 22221 |
| Repetidas (conflitantes) | 150 (68) | 71 (62) | 56 (39) | 94 (73) | **371 (242)** | 8 (5) | 379 (247) |
| Filmes distintos (em todas as coletas) | 103 (76) | 112 (76) | 103 (87) | 110 (74) | **122 (46)** | 102 (93) | 122 (44) |
| Alterações de popularidade (subidas/quedas) | 100 (12/88) | 102 (23/79) | 99 (37/62) | 144 (75/69) | **445 (147/298)** | 100 (53/47) | 545 (200/345) |
| Alterações de avaliação | 148 | 167 | 184 | 202 | **701** | 125 | 826 |
| Alterações de votos (reduções) | 202 (3) | 248 (0) | 270 (0) | 317 (19) | **1037 (22)** | 212 (0) | 1249 (22) |
| **S02 publicados** (`detectedAt` no recorte) | 3 | 1 | 0 | 5 | **9** | 4 | **13** |
| S01 / S03 / S05 publicados | 0/0/0 | 0/0/0 | 0/0/0 | 0/0/0 | **0/0/0** | 0/0/0 | 0/0/0 |
| Divergências na reconstrução independente | 0 | 0 | 0 | 0 | **0** | 0 | 0 |

**Principais resultados:**

1. **Execução íntegra.** Foram 226/226 coletas, com intervalos entre 1801,6 s e 1804,8 s, 0 falhas, 0 reinícios, 0 linhas de erro ou aviso nos brokers durante todo o experimento, lag 0, 0 registros rejeitados e o ambiente simulado intacto.
2. **S02 foi a única situação detectada:** 9 eventos oficiais e 13 no total, de **3 filmes** e **5 comportamentos** (degraus).
   - *Whalefall*: 1 degrau, 4 eventos;
   - *In the Two Family* / *Between 2 Families*: 2 degraus, 4 + 1 eventos;
   - *Scene*: 2 degraus, 3 + 1 eventos.
3. **Descoberta principal sobre a fonte.** Os degraus de popularidade chegam **por página do Discover**, ou seja, por blocos de 20 posições da resposta (§15.5.2).
   - Todos os 23 lotes de alteração, que somam 519 alterações entre coletas adjacentes, ocupam blocos contíguos da ordem de publicação.
   - Uma página inteira (20 filmes) mostrou valores novos, voltou aos antigos e retomou os novos (05/12 07:34 → 08:04 → 13:35).
   - É **evidência forte** de que o instante observado de uma mudança é o da **atualização da página**. Isso continua sendo **hipótese** sobre o funcionamento interno da TMDB.
4. **S03:** os lados A e B foram qualificados, mas nunca no mesmo filme e na ordem Before.
   - *Kalki 2898-AD* saiu da amostra depois de duas quedas.
   - *Iron Man* caiu em todos os dias.
   - Na análise de sensibilidade, nenhum dos cenários testados produziu S03 com limiares não degenerados: nesta amostra, a ausência acompanha os comportamentos observados (nenhuma recuperação do mesmo filme), e não a escolha dos limiares testados. Não se generaliza para outros períodos ou fontes.
5. **S05 e S01:** os critérios de avaliação já foram atingidos, mas o de **votos (+100) nunca**.
   - O ganho máximo foi 31 votos num par e 48 numa janela de 24h.
   - Quedas de nota ≥ 0,5 aconteceram só em filmes com 15 a 35 votos.
6. **Validação independente:** 13/13 eventos reconstruídos com a mesma janela, os mesmos valores e o mesmo `eventId`, e 0 detecções a mais ou a menos em todas as situações.

### 15.2 Metodologia e delimitação

- **Exportação de 06/12 12:17:05Z, com recorte consistente por offsets:**
  - cada partição foi lida do offset 0 até o *log-end* capturado, num consumidor efêmero sem grupo e sem commit;
  - formato JSON Lines com gzip, sem deduplicação, com manifesto e SHA-256;
  - recuperação testada em ambiente isolado (doc 14, §3).
- **Reprodutibilidade dos recortes anteriores:**
  - os registros de 24h e 48h são idênticos aos dos dumps anteriores (5000 e 9800 + 4 registros comparados);
  - reexecutar `analyze_period.py` sobre a nova exportação reproduz `analysis-24h` e `analysis-48h-*`, com diferenças apenas nas linhas que contam registros posteriores ao corte.
- **Ferramentas:**
  - `analyze_period.py` (por período e acumulado);
  - `analyze_compare.py` com 5 cortes;
  - `sensitivity.py` (doc 13), que também serve de reconstrução de referência;
  - um script auxiliar de lotes, páginas e trajetórias, com saída em `analysis-final-extras.txt`.
- **Stream-time nos cortes:**
  - 96h: 05/12 19:05:41, a última observação antes do marco;
  - total: 06/12 12:06:46.
  - Uma janela só conta como fechada quando stream-time ≥ fim + 1h.
- **Três tempos por evento composto:**
  1. o período das observações (`firstObservedAt` → `lastObservedAt`, dentro de `windowStart`/`windowEnd`);
  2. o `timestamp` do evento, que é a última observação da janela;
  3. a publicação (`detectedAt`).
  - O `detectedAt` é o relógio da aplicação no processamento. O instante exato de escrita no tópico não é registrado. O `CreateTime` do registro derivado é o `timestamp` do evento, não a hora da escrita.

### 15.3 Infraestrutura e continuidade

| Aspecto | Evidência durante o experimento | Estado atual (06/12 12:17–12:25) |
|---|---|---|
| Coletas | 226/226 com 100 registros cada. Intervalos de 1801,6 a 1804,8 s, nenhum acima de 31 min. Log do produtor: 226 `Published 100 observations`, sem `Poll failed` | Em execução, com coletas às :06 e :36 |
| Interrupções e reinícios | 0 reinícios (`docker inspect`) em produtor, Streams, dashboard e brokers. Contêineres iniciados em 01/12 18:16 (brokers) e 19:29:40 (aplicações) | Idem |
| Brokers | **0** linhas `ERROR`/`WARN`/`FATAL`/exceção nos 3 brokers desde 01/12 19:29:34 (820–837 linhas de log cada) | Sem partições sub-replicadas. Quorum de 3 votantes, *follower lag* 0 |
| Lag | 0 nos marcos de 48h e 72h (§14.12) e em 06/12 | 0 em `movie-monitor-v2-live` e em `movie-dashboard-real` |
| Registros rejeitados | Os offsets finais de `tumbling-summary-store-changelog` e de `s01-previous-observation-store-changelog` (9030/8730/4840) são iguais aos de `movie-events`: **0 rejeições** | — |
| Streams | 9 linhas `Detected POPULARITY_SURGE` depois de 48h, que batem 1:1 com o tópico. **Limitação:** o Streams não tem *binding* SLF4J, então avisos internos do Kafka Streams não são registrados. A ausência de erros no log do Streams não é evidência | — |
| Armazenamento | `movie-events` ≈ 383 B/registro (~1,8 MB/dia por réplica). `log.dirs` do broker1: 321 MB reais. Estado RocksDB: 124 MB | 406 GB livres na VM do Docker |
| Isolamento | Ambiente simulado intacto: tópicos `sim.*`, `movie-monitor-v2-sim` e o grupo do dashboard simulado sem interferência | Idem |
| Contagens do dashboard | — | 122 filmes, 22221 observações distintas, 379 duplicatas ignoradas, 13 eventos (13 S02) |

**Limites de evidência:** o estado de saúde "durante" o experimento vem de logs, contadores e offsets. Não houve monitoramento contínuo de CPU, memória ou rede.

### 15.4 Caracterização das observações

- **Cobertura:**
  - 122 filmes distintos em 96h. Só 46 estiveram em todas as 192 coletas oficiais;
  - por período, de 74 a 93 filmes estiveram em todas as coletas;
  - mediana de cobertura de 23,5h por filme em cada período de 24h.
- **Entradas e saídas:** 29 filmes entraram e 25 saíram ao longo das 96h. Os 50 filmes com presença intermitente (saíram e voltaram) concentram-se em P4: 15 entradas, 13 saídas e 12 intermitentes.
- **Mudanças grandes do conjunto:**
  - 04/12 21:34: 10 entradas, 6 saídas;
  - 05/12 18:35: 5 entradas, 6 saídas;
  - 05/12 20:05–20:35: 7 entradas, 4 saídas.
- **Lacunas nas observações de um filme** acontecem quando ele sai do Discover. Exemplo: *Scene* ficou ausente de 05/12 06:04 a 10:35 e voltou às 11:05 **já com o valor novo** (34,94 → 83,28).
- **Filmes sem avaliações** (nota 0 e 0 votos) em todos os períodos: *Dune: Part Three*, *Recep Ivedik 8* e *Avengers: Doomsday*. A popularidade deles varia sem nenhum voto, o que confirma que **popularidade não é audiência nem recepção**.
- **Mudança de título:** o filme 1301248 passou de *In the Two Family* para ***Between 2 Families*** em 06/12 01:06:04, e os eventos S02 seguiram corretos. A chave é o `movieId`, não o título.

### 15.5 Comportamento dos indicadores

#### 15.5.1 Frequência e magnitude

| Indicador | Pares com alteração (96h) | Mudança típica | Observação |
|---|---|---|---|
| Popularidade | 445/18707 (2,4%) | mediana de \|Δ\| de 2,2 (P3), 2,8 (P4) e 1,7 (excedente); máximo 53,909 (oficial) e 149,245 (excedente) | Cada filme teve 1 alteração por dia: 100/100 em P1, 99 em P3, 100 no excedente. Em P4 houve 20 filmes com 3 alterações, por causa do *flap* da página (§15.5.2) |
| Avaliação | 701 (3,7%) | mediana \|Δ\| ≈ 0,012–0,015; máximo 0,5 | 45% são trocas entre o valor e o seu arredondamento (§15.5.5) |
| Votos | 1037 (5,5%) | mediana de 2 a 3 votos; máximo 31 por par | 22 reduções, 19 delas em P4 (§15.5.6) |

```mermaid
xychart-beta
    title "Alterações de popularidade por período: quedas (barras) e subidas (linha)"
    x-axis ["P1", "P2", "P3", "P4", "Excedente"]
    y-axis "alterações" 0 --> 100
    bar [88, 79, 62, 69, 47]
    line [12, 23, 37, 75, 53]
```

#### 15.5.2 Degraus de popularidade por página do Discover

**Fato observado.** Entre coletas adjacentes, **100% das 519 alterações de popularidade** ocorreram em **23 lotes**:

| Corte | Alterações |
|---|---|
| P1 | 92 |
| P2 | 96 |
| P3 | 95 |
| P4 | 136 |
| Excedente | 100 |

As alterações isoladas de 1 a 4 filmes que aparecem em §14 e em `analysis-final-comparacao` são pares que atravessam uma ausência do filme no Discover.

**Tamanho dos lotes.** O padrão é **17 a 20** filmes (20 lotes), **36 a 40** (2 lotes) ou **58** (1 lote). Isso corresponde a 1, 2 ou 3 páginas de 20 resultados.

**Teste de página.** O produtor publica as 5 páginas em ordem, e cada partição preserva a ordem de publicação. Em todos os 23 lotes, os filmes alterados formam **blocos contíguos** dessa ordem em cada partição: em 15 lotes, exatamente um bloco por partição. Pelo ranking de popularidade da coleta anterior, os lotes cobrem faixas como:

| Coleta | Posições cobertas |
|---|---|
| 02/12 07:00 e 06/12 01:06 | 1–20 |
| 02/12 02:30, 03/12 01:01 e 06/12 09:36 | 21–40 |
| 03/12 02:31, 04/12 02:03 e 06/12 02:36 | 81–100 |

**Exemplo de *flap* de página (05/12):**

| Filme | 07:04 | 07:34 | 08:04 | 13:35 |
|---|---|---|---|---|
| *The Shawshank Redemption* (popularidade, votos) | 47,9496; 32005 | 50,3348; 32009 | 47,9496; 32005 | novo valor |
| *The Godfather* | 46,633; 24107 | 47,9844; 24111 | 46,633; 24107 | novo valor |
| 20 filmes da mesma página | antigo | **novo** | **antigo** | **novo** (os 20) |

Essa reversão explica as 19 reduções de votos de P4 e as 20 oscilações A→B→A de popularidade em `analysis-final-comparacao`.

**Interpretação (hipótese):**

- **Mecanismo provável.** As páginas do Discover parecem ser entregues por um cache por página, com renovação aproximadamente diária e possivelmente réplicas em estados diferentes. Isso explicaria, sem supor nada sobre o cálculo da popularidade:
  - o "degrau diário";
  - os lotes de 20;
  - os horários deslocados de um dia para o outro;
  - os "mesmos grupos" (filmes vizinhos no ranking);
  - as duplicatas conflitantes entre páginas, como *Kalki* com valor antigo e novo na mesma consulta;
  - o *flap*.
- **O que não se pode afirmar.** Os dados mostram **quando a resposta mudou**, não quando a TMDB recalculou o índice.
- **Consequência para a arquitetura (fato).**
  - O event-time usado pela aplicação é o **instante da coleta**, ou seja, o instante em que o sistema **observou** a mudança.
  - A diferença entre esse instante e a mudança real é desconhecida e pode chegar a horas.
  - Nenhum grace period corrige isso, porque o atraso está na fonte, antes da ingestão.

#### 15.5.3 Recorrência diária e horários

- **Intervalo entre degraus sucessivos do mesmo filme:** mediana de 22,0h, com n = 423, mínimo de 0,5h (o *flap*) e máximo de 84,6h (filme ausente).
- **Lote modal entre P1 e P2:** 76% dos filmes estão no mesmo lote modal.
- **Horários:** os lotes mudam de horário a cada dia, sem um padrão fixo:

| Período | Horários dos lotes |
|---|---|
| P1 | 02:30, 06:00, 06:30, 07:00 e 09:30 |
| P2 | 01:01, 02:31, 08:01, 08:32 e 12:32 |
| P3 | 02:03, 05:33 e 11:03 |
| P4 | 03:34, 05:04, 07:34, 08:04 e 13:35 |
| Excedente | 01:06, 02:36, 03:06, 09:36 e 11:36 |

- **Leitura:** a hipótese de "horário fixo" está **refutada** para esta amostra. A de "renovação por página" é compatível com o deslocamento.

#### 15.5.4 Crescimentos e quedas

- **Proporção de quedas por período:**

| P1 | P2 | P3 | P4 | Excedente |
|---|---|---|---|---|
| 88% | 77% | 63% | 48% | 47% |

- **Leitura:** o predomínio de quedas de P1 **não se manteve**.
- **Uma explicação compatível** é o efeito de seleção da amostra: o Discover ordena por popularidade, e no início o conjunto tinha filmes em alta que depois caíram. Os dados não permitem distinguir essa explicação de outras.

#### 15.5.5 Avaliação: precisão e arredondamento

- **Trocas entre um valor e o seu arredondamento a 1 casa** (8,541 ↔ 8,5), contadas com arredondamento decimal "meio para cima":

| Corte | Trocas / alterações de avaliação | % |
|---|---|---|
| P1 | 76/148 | 51% |
| P2 | 78/167 | 47% |
| P3 | 82/184 | 45% |
| P4 | 81/202 | 40% |
| **96h** | **317/701** | **45%** |
| Excedente | 36/125 | 29% |

- **Retornos A→B→A** na série de valores distintos: 21, 33, 45 e 59 nos períodos P1 a P4 (158 em 96h), e 20 no excedente.
- **Consequência:** comparar extremos de uma janela pode misturar o valor preciso com o arredondado.
  - Exemplo: *The Hunger Games: Sunrise on the Reaping*, 7,669 → 7,6 (−0,069).
  - Na análise de sensibilidade, 8 de 10 janelas S05-B do cenário permissivo têm um extremo com 1 casa decimal (doc 13, §2.3).

#### 15.5.6 Votos

- **Crescimento lento:** a mediana é de 2 a 3 votos por alteração, e as alterações caem em 11 a 17 coletas por período.
- **Maiores ganhos por par:** 31 (*The Dog Stars*, 04/12 21:34, num par que atravessa a entrada do filme no conjunto), 23 (*Verity*) e 21 (*Whalefall*).
- **Ganhos por janela de 24h:** no máximo 48 (*The Man with the Bag* 04/12; *Clayface* 05/12).
- **Ao longo de vários dias o ganho passa de 100:**
  - *Whalefall*: 196 → 346 em 96h (+150) e 370 em 06/12;
  - *The Man with the Bag*: 53 → 180 entre 03/12 e 06/12 (+127).
  - O limiar de +100 é atingível, mas **não** dentro dos horizontes das regras: 30 min na S01 e 24h na S05.
- **Reduções:**
  - P1: 3 (*Inception*, *Wicker*, *Ghost Soldier*; ver §14.5.4);
  - P4: 19, sendo 18 do *flap* de página e 1 de *Dune* às 17:05;
  - nenhuma nos demais períodos.

#### 15.5.7 Duplicatas conflitantes

- **Volume:** 242 repetições conflitantes em 96h:

| P1 | P2 | P3 | P4 | Excedente |
|---|---|---|---|---|
| 68 | 62 | 39 | 73 | 5 |

- **Casos com mais repetições:** *Oppenheimer* e *Parasite* (P4, 20 e 16), *Hope* (P4, 16) e *Iron Man* (P3, 14).
- **Campos que divergem:** sobretudo votos, depois avaliação e popularidade.
- **Explicação compatível:** com páginas em estados diferentes, um filme que muda de posição pode aparecer em duas páginas, uma renovada e outra não (§15.5.2).
- **Efeito na aplicação:** nenhum resultado publicado foi afetado. A reconstrução com a mesma política (primeira cópia por instante) reproduz 13/13. O efeito de outras políticas não foi testado.

#### 15.5.8 Evidência observada × hipótese sobre a TMDB

| Fato medido | Hipótese (não verificável com estes dados) |
|---|---|
| As alterações de popularidade vêm em blocos contíguos de 20 posições, cerca de uma vez por dia por bloco, em horários variáveis | Cache por página do Discover com renovação aproximadamente diária |
| Uma página exibiu valores novos, depois antigos, depois novos | Réplicas de cache em estados diferentes |
| O mesmo filme aparece duas vezes na mesma coleta com valores diferentes | Páginas renovadas em momentos diferentes |
| 45% das alterações de nota são trocas com o arredondamento | Duas representações do mesmo valor convivendo na API |
| Filmes sem votos têm popularidade variável | A popularidade combina sinais além de votos. A popularidade não deve ser tomada como audiência nem bilheteria |

### 15.6 Avaliação final das situações de interesse

#### 15.6.1 S01 — `MOVIE_TRENDING`

- **Publicados:** 0 (oficial e total).
- **Valores:**
  - 28 pares (40 no total) atingiram só ΔP ≥ 5;
  - nenhum par atingiu ΔV ≥ 100 (máximo 31) nem ΔR ≥ 0,5 (máximo 0,333, de *In the Two Family*, com 2 → 3 votos).
- **Critérios que impediram a detecção:** votos e avaliação.
- **Influência da granularidade:** como a popularidade muda uma vez por dia por página, o par consecutivo de 30 min só tem ΔP ≠ 0 na coleta da renovação.
- **Limitação:** depois de uma ausência no Discover, o par compara valores separados por horas (*The Dog Stars*).

#### 15.6.2 S02 — `POPULARITY_SURGE`

**Eventos publicados (13):**

| # | Filme | Janela | Observações (1º → último) | `timestamp` | `detectedAt` | Recorte | Popularidade | n | Após o degrau |
|---|---|---|---|---|---|---|---|---|---|
| 1 | *Whalefall* | 01/12 06:00 | 01/12 19:29 → 02/12 05:30 | 02/12 05:30:19 | 02/12 07:00:26 | P1 | 71,2474 → 134,4671 (+88,73%) | 21 | 4h30 |
| 2 | *Whalefall* | 01/12 12:00 | → 02/12 11:30 | 02/12 11:30:40 | 02/12 13:00:47 | P1 | idem | 33 | 10h31 |
| 3 | *Whalefall* | 01/12 18:00 | → 02/12 17:31 | 02/12 17:31:02 | 02/12 19:01:10 | P1 | idem | 45 | 16h31 |
| 4 | *Whalefall* | 02/12 00:00 | 02/12 00:00 → 23:31 | 02/12 23:31:25 | 03/12 01:01:31 | P2 | idem | 48 | 22h31 |
| 5 | *In the Two Family* | 04/12 06:00 | 04/12 21:34 → 05/12 05:34 | 05/12 05:34:49 | 05/12 07:04:55 | P4 | 36,8243 → 90,7333 (+146,40%) | 17 | 2h00 |
| 6 | *In the Two Family* | 04/12 12:00 | → 05/12 11:35 | 05/12 11:35:10 | 05/12 13:05:20 | P4 | idem | 29 | 8h00 |
| 7 | *Scene* | 04/12 12:00 | 04/12 12:03 → 05/12 11:35 | 05/12 11:35:10 | 05/12 13:05:20 | P4 | 34,9439 → 83,2786 (+138,32%) | 36 | 2h00 |
| 8 | *In the Two Family* | 04/12 18:00 | → 05/12 17:35 | 05/12 17:35:35 | 05/12 19:05:42 | P4 | 36,8243 → 90,7333 | 41 | 14h00 |
| 9 | *Scene* | 04/12 18:00 | 04/12 18:04 → 05/12 17:35 | 05/12 17:35:35 | 05/12 19:05:42 | P4 | 34,9439 → 83,2786 | 36 | 8h00 |
| 10 | *In the Two Family* | 05/12 00:00 | 05/12 00:04 → 23:35 | 05/12 23:35:58 | 06/12 01:06:05 | Excedente | 36,8243 → 90,7333 | 48 | 20h00 |
| 11 | *Scene* | 05/12 00:00 | 05/12 00:04 → 23:35 | 05/12 23:35:58 | 06/12 01:06:05 | Excedente | 34,9439 → 83,2786 | 36 | 14h00 |
| 12 | *Between 2 Families* | 05/12 06:00 | 05/12 06:04 → 06/12 05:36 | 06/12 05:36:20 | 06/12 07:06:27 | Excedente | 90,7333 → 239,9785 (+164,49%) | 48 | 6h00 |
| 13 | *Scene* | 05/12 06:00 | 05/12 11:05 → 06/12 05:36 | 06/12 05:36:20 | 06/12 07:06:27 | Excedente | 83,2786 → 179,1479 (+115,12%) | 38 | 6h00 |

**Multiplicidade:**

- **4 eventos:** os primeiros degraus de *Whalefall* e de *In the Two Family*.
- **3 eventos:** o primeiro degrau de *Scene*. Na janela de 05/12 06:00, a primeira observação de *Scene* (11:05, depois de 4h30 ausente do Discover) já trazia o valor novo, então essa janela passou a medir o **segundo** degrau.
- **1 evento até o corte:** os segundos degraus (06/12 01:06), que ainda podem gerar até 3 eventos cada se a coleta continuar (§15.6.5).

**Latência:**

- **Após o degrau:** entre 2h00 e 22h31.
- **Publicação − (fim + 1h):** cresceu de 26 s (02/12) para 387 s (06/12).
- **Causa:** a cadência atrasa ~1,8 s por coleta, e o fechamento só ocorre na primeira coleta depois de fim + 1h. As coletas passaram de :29/:59 para :06/:36. É um efeito do stream-time movido pelos dados, não do processamento.

**Próximos do limiar:**

- *In a Holidaze*: +19,313 (+53,2%), faltaram 0,687 de ΔP;
- *The Man with the Bag*: +34,5%;
- *Recep Ivedik 8*: +31,7%;
- *The Green Mile*: +45,4%;
- *Clayface* (excedente): +43,3%.

**Critério decisivo:** o percentual (doc 13, §2.2).

**Contagem nas janelas suficientes fechadas (96h):**

- ΔP ≥ 20: 22 janelas;
- % ≥ 50: 12;
- final ≥ 40: 908.
- **Um caso de exigência conjunta:** *In a Holidaze* atingiu o percentual, mas não o ΔP.

#### 15.6.3 S03 — `MOVIE_RESURGENCE`

**Intervalos que chegaram aos stores do Join** (changelogs, lidos em 06/12):

| Lado | Filme | Dia (Tumbling) | Popularidade | Variação | Fechou | Recorte |
|---|---|---|---|---|---|---|
| A (queda) | *Iron Man* | 02/12 | 181,7538 → 110,3682 | −39,3% | 03/12 01:01 | P2 |
| A | *Kalki 2898-AD* | 02/12 | 171,2747 → 77,9392 | −54,5% | 03/12 01:01 | P2 |
| A | *Kalki 2898-AD* | 03/12 | 77,9392 → 27,5877 | −64,6% | 04/12 01:03 | P3 |
| B (crescimento) | *Whalefall* | 02/12 | 71,2474 → 134,4671 | +88,7% | 03/12 01:01 | P2 |
| B | *Recep Ivedik 8* | 03/12 | 64,723 → 85,2269 | +31,7% | 04/12 01:03 | P3 |
| B | *The Man with the Bag* | 04/12 | 111,6445 → 150,1633 | +34,5% | 05/12 01:04 | P4 |
| B | *In the Two Family* | 05/12 | 36,8243 → 90,7333 | +146,4% | 06/12 01:06 | Excedente |
| B | *Scene* | 05/12 | 34,9439 → 83,2786 | +138,3% | 06/12 01:06 | Excedente |

- **Publicados:** 0. Nenhum filme tem A seguido de B.
- **Trajetórias:**
  - *Kalki* **saiu da amostra** depois de 03/12 22:32. A recuperação exigida (≥ 124,61, ou ≥ 52,76 e ≥ 40) não pôde ocorrer dentro da amostra.
  - *Iron Man* caiu todos os dias: 110,37 → 78,85 → 70,06 → 64,06 → 55,97. A recuperação exigida é ≥ 146,06. As quedas de 03/12 em diante ficaram abaixo de 30% por dia (−28,6% em 03/12), então não geraram novos intervalos A.
  - *Recep Ivedik 8* fez o padrão inverso: cresceu em 03/12 e caiu em 04/12 (−17,2%).
- **Diagnóstico:** com limiares ≈ 0, os pares "queda → crescimento" do mesmo filme são oscilações de 1% a 10% (doc 13, §2.4). **Nesta amostra e nos cenários testados, a ausência de S03 decorre dos comportamentos observados** (quedas sem recuperação posterior do mesmo filme), não dos limiares; não é uma propriedade geral da regra nem da TMDB.
- **Limitações:**
  - o horizonte da regra (7 dias) excede o experimento (~4,7 dias);
  - um filme que sai do Discover deixa de ser observado, porque o produtor não consulta filmes específicos.

#### 15.6.4 S05 — `MOVIE_RECEPTION_DIVERGENCE`

- **Publicados:** 0.
- **Lado A:** o changelog `s05-join-store-this` tem 13 registros, um por surge S02.
- **Lado B:** vazio em todo o experimento (`s05-join-store-other` com 0 registros e `s05-join-right-repartition` com offsets 0).
- **Valores mais próximos:**
  - *In a Holidaze* (P3): 7,5 → 7,0 (**−0,500**, atingiu a queda) com +6 votos (15 → 21);
  - *The Gallerist* (excedente): 6,841 → 6,3 (**−0,541**) com +13 votos (22 → 35).
- **Critério que impediu:** votos, cujo máximo por janela foi +48 e sempre em filmes **sem** queda de nota.
- **Ponto metodológico:** as duas quedas que atingiram 0,5 são de filmes com poucos votos, em que um único voto move a média. Mesmo com +100 votos, a regra seria sensível a essas amostras pequenas. É uma constatação, não uma alteração proposta.

#### 15.6.5 Janelas que fecharam no excedente e janelas ainda abertas

**Fecharam no excedente:**

- Hopping [05/12 00:00, 06/12 00:00) e [05/12 06:00, 06/12 06:00): 4 eventos S02;
- Tumbling de 05/12: 2 novos intervalos B, sem S03.

**Abertas no corte**, que fechariam na primeira coleta depois de fim + 1h, **se a coleta continuar**:

| Janela | Fecha em | Situação provisória com os dados atuais |
|---|---|---|
| Hopping 05/12 12:00 | 06/12 ~13:06 | S02 de *Scene* (83,28 → 179,15) e de *Between 2 Families* (90,73 → 239,98) |
| Hopping 05/12 18:00 | 06/12 ~19:06 | idem |
| Hopping 06/12 00:00 | 07/12 ~01:06 | idem |
| Hopping 06/12 06:00 e 12:00 | 07/12 07:00 e 13:00 | indefinido |
| Tumbling 06/12 | 07/12 ~01:06 | B provisórios: *Clayface* (+43,3%), *Scene*, *Between 2 Families* |

**Se o produtor parar,** essas janelas **não fecham**, porque o stream-time só avança com novos registros, e nenhum desses eventos será publicado. Isso é o comportamento projetado (§13.3). **Nada foi forçado.**

### 15.7 Validação independente

| Situação | Reconstrução (parâmetros originais) | Publicado | Divergências |
|---|---|---|---|
| S01 | 0 pares com ≥ 2 critérios (22099 pares) | 0 | 0 |
| S02 | 13 janelas (9 até 96h), com os mesmos início, valores, `n` e `eventId` | 13 (9) | 0 |
| S03 | A: Iron Man 02/12, Kalki 02/12, Kalki 03/12. B: 5 intervalos (3 até 96h). 0 pares Before | 0. Changelogs com os mesmos 3 A e 5 B | 0 |
| S05 | A = 13 surges. B = 0. 0 pares Overlaps | 0. Changelogs: A 13, B 0 | 0 |

**Aspectos considerados:**

- ordem de processamento por partição;
- chaves (`movieId`);
- duplicatas (primeira cópia);
- event-time e stream-time;
- grace de 1h e fechamento de janelas;
- cobertura mínima (12 observações e 6h);
- relações de Allen;
- multiplicidade das janelas;
- horizontes de correlação de 24h e 7 dias.

**Limitações da reconstrução:**

- não reproduz caches, commits nem a expiração dos stores;
- não reproduz uma eventual execução com várias instâncias;
- não foi possível reprocessar os dados com a **aplicação oficial** em ambiente isolado sem reutilizar o `application.id` e os nomes de tópico originais (doc 14, §3.4). Essa reexecução fica como possibilidade futura, que exige autorização.

### 15.8 Evolução final das hipóteses

| Hipótese | 24h | 48h | Final (96h + excedente) |
|---|---|---|---|
| A popularidade muda ~1 vez por dia, em lotes | Levantada | Reforçada | **Refinada:** os lotes são **páginas do Discover**. É fato que os lotes estão alinhados às páginas (23/23). O mecanismo (cache) é hipótese |
| Os lotes caem em horários fixos | Levantada | Enfraquecida | **Refutada nesta amostra** |
| Os mesmos grupos de filmes mudam juntos | — | Nova | **Explicada** pela vizinhança na página |
| Predomínio de quedas | 88% | 77% | **Não se manteve** (63%, 48%, 47%) |
| As páginas refletem estados diferentes | Compatível | Mais detalhada (*Kalki*) | **Fortemente sustentada** (*flap* de 20 filmes). Mecanismo ainda hipotético |
| Avaliação e votos em lotes periódicos (30 min–2h30) | Levantada | Parcialmente enfraquecida | **Enfraquecida:** os lotes existem, mas há silêncios de até 3h30 a 4h30 por período (5h30 em P2) |
| Arredondamento da avaliação | — | Nova | **Fato persistente** (45% em 96h). A origem é hipótese |
| S01 e S05 limitadas por votos e avaliação | Levantada | Reforçada | **Reforçada e qualificada:** quedas de 0,5 ocorreram, mas +100 votos não cabem nos horizontes das regras |
| A S05-B exige lançamento com votação rápida | Levantada | Sem teste | **Sem teste possível.** Nenhum filme reuniu votação rápida e queda de nota |
| A S03 depende da recuperação do mesmo filme | — | Levantada | **Reforçada:** nenhuma recuperação. O caso inverso (*Recep*) ocorreu |

### 15.9 Respostas às questões de 72h (§14.11)

1. **Tumbling de 03/12:** confirmada às 04/12 01:03:02, com *Kalki* no lado A (−64,6%) e *Recep Ivedik 8* no lado B (+31,7%). Nenhuma S03.
2. **Recuperações exigidas:** não ocorreram. *Kalki* saiu da amostra. *Iron Man* foi a 70,06 em 04/12, contra ≥ 146,06 exigidos.
3. **Lotes:** os grupos continuaram juntos e os horários continuaram deslocando. Os dois fatos são explicados pela renovação por página (§15.5.2).
4. **Duplicatas e arredondamento:** persistiram em todos os períodos (§15.5.5 e §15.5.7). Nenhum resultado publicado mudou.
5. **Outros candidatos S02 com ≥ 50%:** sim. *In the Two Family* (+146,4%) e *Scene* (+138,3%) em P4, depois os segundos degraus. Quase-detecção: *In a Holidaze*.
6. **Saúde:** 48/48 em P3, 48/48 em P4 e 34/34 no excedente. Lag 0, nenhum reinício e nenhum erro nos brokers.
7. **Coleta até ~06/12 19:00:** a coleta **não foi interrompida** e continuava em 06/12 12:17. As janelas de 05/12 fecharam no excedente (Tumbling às 06/12 01:06, Hopping até 07:06) sem nenhuma intervenção.

### 15.10 Descobertas mais relevantes para o trabalho acadêmico

1. **A fonte determina o significado do event-time.** O instante registrado de uma "mudança" é o instante em que a **resposta consultada** passou a mostrá-la; nesta amostra, essas mudanças vieram alinhadas a blocos de páginas do Discover (fato observado), o que sugere — sem comprovar — renovação por página na TMDB. O CEP processa corretamente **o que é observado**, e a semântica temporal da fonte é parte do problema.
2. **Um fenômeno gera vários eventos compostos.** Janelas Hopping de 24h com avanço de 6h geram até 4 eventos por degrau. O `eventId` com o início da janela distingue essa multiplicidade projetada de uma duplicata técnica.
3. **Suppress e grace produzem resultados finais únicos,** à custa de latência estrutural (2h a 22h31) e de dependência do fluxo de dados. Sem coleta, as janelas não fecham.
4. **Deduplicação por instante é indispensável:** foram 379 repetições e 247 conflitantes. A escolha da cópia é uma decisão de projeto com efeito observável (*Kalki*, §14.5.4).
5. **Chave estável (`movieId`):** a mudança de título não afetou a correlação.
6. **Situações compostas com relações temporais** (S03 Before, S05 Overlaps) não dispararam nesta amostra. Nos cenários testados, a ausência de S03 acompanha os comportamentos observados (nenhuma recuperação), e a de S05 e S01 decorre sobretudo do critério de votos combinado com uma amostra de ~4,7 dias, de uma única fonte, com poucos lançamentos de votação rápida. Nada disso autoriza concluir que as situações sejam raras em geral, nem que limiares que produzam mais eventos seriam melhores.
7. **O ruído de representação (arredondamento) e as amostras pequenas** são os principais riscos de limiares menores de avaliação.

### 15.11 Limitações

1. **Duração e amostra:**
   - ~4,7 dias e uma única fonte (Discover ordenado por popularidade, 5 páginas);
   - 122 filmes, com seleção dependente da própria popularidade;
   - a S03 tem horizonte de 7 dias.
2. **Instante da mudança:** a TMDB não informa quando um valor muda. Os dados mostram o instante de **observação**, com resolução de 30 min e defasagem desconhecida.
3. **Sem página e posição:** a página e a posição de cada registro não foram gravadas. O alinhamento às páginas foi inferido da ordem de publicação por partição.
4. **Sem verdade de referência:** não há classificação independente para medir acerto das detecções.
5. **Logs do Streams sem SLF4J:** a ausência de avisos internos do Kafka Streams no log não prova a ausência de problemas.
6. **Tolerância a falhas não exercitada:** não houve reinício no experimento.
7. **Retenção de 7 dias nos tópicos reais:** o histórico em Kafka não é permanente sem uma alteração autorizada (doc 14). *(Atualização de 06/12: alteração autorizada e aplicada — ver §16.)*
8. **Restaurações:** a restauração foi validada só para a exportação lógica. O backup consistente dos volumes depende de uma parada autorizada. *(Atualização de 06/12: backup consistente feito e restauração completa testada em ambiente isolado, com as limitações descritas no §16.4.)*

### 15.12 Conclusões finais

1. **A arquitetura funcionou como especificada em dados reais:**
   - 226 coletas sem falha, lag 0 e 0 rejeições;
   - ambientes isolados;
   - 13 eventos S02 idênticos aos da reconstrução independente;
   - nenhuma detecção espúria.
2. **Resultado oficial de 96h:**
   - 9 eventos S02 (3 em P1, 1 em P2, 0 em P3, 5 em P4), de 3 filmes e 3 comportamentos;
   - nenhuma S01, S03 ou S05.
3. **Período excedente:** 4 eventos S02, dos quais 2 vêm de novos degraus, e 2 intervalos B de S03. Eles não alteram o resultado oficial.
4. **A TMDB entrega a popularidade em degraus diários por página,** o que condiciona tudo o que depende de variação de curto prazo (S01) e explica os lotes, as duplicatas e os *flaps*.
5. **Limiares:**
   - os de votos são os mais restritivos para S01 e S05;
   - o percentual da S02 é o mais influente;
   - a S03 não depende de limiar nesta amostra.
   - Nenhum parâmetro exploratório deve ser tratado como validado (doc 13).

### 15.13 Reprodução

```bash
# 1. Exportação lógica (ver doc 14, §3; um docker por chamada; nenhuma escrita de offsets)
docker exec kafka-broker1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker1:19092 --time -1
docker exec kafka-broker1 sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:19092 \
  --topic movie-events --partition 0 --offset 0 --max-messages 9030 --timeout-ms 30000 \
  --consumer-property enable.auto.commit=false --formatter-property print.timestamp=true \
  --formatter-property print.key=true --formatter-property print.partition=true \
  --formatter-property print.offset=true --formatter-property print.headers=true > /tmp/exp-me-0.tsv"
#    (idem partições 1 e 2 e movie-derived-events p1; docker cp para data/experiment-real/export-<TS>/raw-console/)
cd data/experiment-real
python3 -I tsv_to_jsonl.py movie-events 0 9030 export-<TS>/raw-console/exp-me-0.tsv export-<TS>/movie-events-p0.jsonl.gz
python3 -I make_manifest.py export-<TS> export-<TS>/manifest-notes.json

# 2. Análises por período (dump no formato antigo gerado a partir do JSONL: movie-events-2026-12-06T1217Z.dump)
A="movie-events-2026-12-06T1217Z.dump --derived movie-derived-events-2026-12-06T1217Z.dump --since 2026-12-01T19:29:34Z"
python3 -I analyze_period.py $A --until 2026-12-04T19:29:34Z --period-start 2026-12-03T19:29:34Z   # P3
python3 -I analyze_period.py $A --until 2026-12-05T19:29:34Z --period-start 2026-12-04T19:29:34Z   # P4
python3 -I analyze_period.py $A --until 2026-12-05T19:29:34Z                                       # oficial 96h
python3 -I analyze_period.py $A --until 2026-12-06T12:17:05Z --period-start 2026-12-05T19:29:34Z   # excedente
python3 -I analyze_compare.py movie-events-2026-12-06T1217Z.dump --derived movie-derived-events-2026-12-06T1217Z.dump \
  --since 2026-12-01T19:29:34Z --cuts 2026-12-02T19:29:34Z,2026-12-03T19:29:34Z,2026-12-04T19:29:34Z,2026-12-05T19:29:34Z,2026-12-06T12:17:05Z

# 3. Reconstrução de referência e sensibilidade (offline)
python3 -I sensitivity.py export-2026-12-06T1217Z --cut96 2026-12-05T19:29:34Z --cutall 2026-12-06T12:17:05Z \
  --out sensitivity-2026-12-06
```

No zsh, use um array (`A=(...)`) ou escreva os argumentos por extenso. Saídas preservadas em `data/experiment-real/`:

- `analysis-72h-{periodo,acumulado}.*`;
- `analysis-96h-{periodo,acumulado}.*`;
- `analysis-excedente.*`;
- `analysis-total-disponivel.*`;
- `analysis-final-comparacao.*`;
- `analysis-final-extras.txt`;
- `sensitivity-2026-12-06/`.

### 15.14 Correções registradas (sem alterar o texto anterior)

- **§14.5.4 e §14.8: arredondamento da avaliação em P2.**
  - O texto registra 77/167. Com arredondamento **decimal** "meio para cima", o valor correto é **78/167**.
  - A contagem de 48h usou o arredondamento binário de ponto flutuante, que leva 8,95 a 8,9. O caso divergente é *Avatar Aang: The Last Airbender*, 8,95 → 9,0, em 03/12 10:02.
  - As conclusões não mudam.
- **§14.5.2 e §14.9: "lotes de ~20 filmes".**
  - Continua válido e agora tem explicação: os lotes são páginas do Discover (§15.5.2).
  - As alterações isoladas de 1 a 4 filmes listadas em §14 e em `analysis-48h-comparacao` são pares que atravessam ausências do filme na amostra, não lotes próprios.

---

## 16. Adendo: encerramento definitivo da coleta e preservação (06/12/2026)

> Encerramento autorizado pelo grupo. **Os resultados oficiais de 96h (§15) não mudam**: reexecutar a análise oficial sobre a exportação definitiva produz saída idêntica a `analysis-96h-acumulado.txt` (exceto as linhas que contam registros posteriores ao corte). O período excedente passa a terminar na última coleta.

### 16.1 Encerramento

| Item | Valor |
|---|---|
| Retenção dos tópicos reais | `retention.ms=-1` aplicado ~12:45 em `movie-events` e `movie-derived-events` (antes: 7 dias); `retention.bytes=-1`; tópicos simulados inalterados |
| Encerramento do produtor real | **06/12/2026 12:45:25 UTC** (`docker compose --profile real stop producer`) |
| Última observação coletada | **06/12/2026 12:36:47.849 UTC** |
| Total definitivo de coletas | **227** (de 01/12 19:29:41 a 06/12 12:36:47), todas com 100 registros, intervalos de 1801,6 a 1804,8 s |
| Eventos primitivos | **22700** (9065/8772/4863 por partição); 22321 observações distintas, 379 repetidas (247 conflitantes) — a coleta de 12:36:47 acrescentou 100 registros, 0 repetidos e nenhuma alteração de popularidade, nota ou votos |
| Eventos compostos | **13** (todos S02; nenhum publicado depois de 06/12 07:06:27) |
| Lag no encerramento | 0 (`movie-monitor-v2-live` e `movie-dashboard-real`) |
| Parada dos demais serviços | Streams/dashboard reais 12:47:15 (encerramento limpo), simulados 12:47:19, brokers 12:47:36–41 (desligamento controlado) |
| Estado final | **todos os serviços parados**; coleta não reiniciada |

### 16.2 Resultados por recorte (definitivos)

| Recorte | Coletas | Registros | S02 publicados | S01/S03/S05 |
|---|---|---|---|---|
| **Oficial de 96h** (01/12 19:29:34 → 05/12 19:29:34) | 192 | 19200 | **9** | 0/0/0 |
| **Excedente** (05/12 19:29:34 → 06/12 12:45:25) | 35 | 3500 (3492 distintos, 8 repetidos, 5 conflitantes) | **4** (publicados 06/12 01:06:05 e 07:06:27) | 0/0/0 |
| Total | 227 | 22700 | 13 | 0/0/0 |

No excedente, as alterações foram: popularidade 100 (53 subidas, 47 quedas), avaliação 125, votos 212 (nenhuma redução); intervalos S03-B novos de *In the Two Family* e *Scene* (Tumbling de 05/12). Saídas: `analysis-encerramento-excedente.*` e `analysis-encerramento-total.*`.

### 16.3 Janelas que permaneceram abertas

Stream-time final = 06/12 12:36:47. **Nenhum fechamento foi forçado.**

| Janela | Fecharia em (fim + 1h) | Situação provisória com os dados existentes |
|---|---|---|
| Hopping [05/12 12:00, 06/12 12:00) | 06/12 13:00 | S02 de *Scene* (83,2786 → 179,1479) e *Between 2 Families* (90,7333 → 239,9785) |
| Hopping [05/12 18:00, 06/12 18:00) | 06/12 19:00 | idem |
| Hopping [06/12 00:00, 07/12 00:00) | 07/12 01:00 | idem |
| Hopping [06/12 06:00) e [06/12 12:00) | 07/12 07:00 e 13:00 | sem surge (a primeira observação já tem o valor novo) / insuficiente |
| Tumbling [06/12 00:00, 07/12 00:00) | 07/12 01:00 | intervalos B provisórios: *Clayface* (+43,3%), *Scene*, *Between 2 Families* |

Esses resultados **não existem** como eventos: só seriam publicados se a coleta fosse retomada **com o estado preservado** — e, nesse caso, seriam publicados com `detectedAt` na data da retomada (doc 14, §5.2).

### 16.4 Preservação e recuperação

- **Exportação lógica definitiva:** `data/experiment-real/export-2026-12-06T1245Z-final/` (22700 + 13 registros, JSONL gzip, metadados, manifesto, SHA-256 36/36 OK). Encadeamento: os 22613 registros da exportação de 12:17 são idênticos; só os 100 da coleta de 12:36 são novos.
- **Backup consistente dos volumes** (serviços parados, cópia `:ro`): `data/experiment-real/backup-volumes-2026-12-06T1248Z/` (3 brokers com KRaft e tópicos internos, estado do Streams real e simulado, imagem exata da aplicação, snapshot do Compose; 285 MB; SHA-256 15/15 OK). A cópia a quente anterior (`export-2026-12-06T1217Z/broker1-hot-*.tgz`) **não** é considerada backup consistente.
- **Restauração completa testada em ambiente isolado** (rede interna nova, volumes novos): quorum e `ClusterId` preservados; offsets *earliest* 140/140 e de grupos 40/40 idênticos; conteúdo dos eventos com SHA-256 idêntico ao da exportação; a aplicação Streams oficial retomou sem reprocessar e sem republicar. **Limitações:** execução curta e sem dados novos (fechamento de janelas e geração de eventos após a retomada não exercitados); dashboard e ambiente simulado não testados no cluster restaurado; 2 partições de `__consumer_offsets` com +4 registros em relação a uma referência capturada antes da parada das aplicações (explicado no doc 14, §4.4).
- **Segunda cópia externa:** a cargo do grupo; **não realizada** até a data deste adendo.
- Procedimentos, riscos de retomadas prolongadas e propostas: [doc 14](14-DATA-PRESERVATION-AND-OPERATIONS.md).

### 16.5 Revisão de redação (06/12)

Para a revisão acadêmica final, foram ajustadas — sem alterar números — as formulações do §15.1 (item 4), §15.6.3, §15.10 (itens 1 e 6) e §15.11 (itens 7 e 8), e as conclusões do doc 13: a ausência de S03 passa a ser atribuída aos comportamentos observados e aos cenários testados nesta amostra (sem generalização); a ausência de S01/S05 é contextualizada pelos critérios e pela amostra; o mecanismo de renovação por página permanece explicitamente como hipótese; e um maior número de eventos não é tratado como melhoria.

### 16.6 Alterações operacionais posteriores (registradas fora deste relatório)

Depois do encerramento foram aplicadas, com autorização, alterações **operacionais** de retenção (`offsets.retention.minutes=525600` nos brokers; `topics-init` criando os tópicos reais sem expiração). Elas **não** descrevem nem alteram as condições do experimento relatado nas seções 1–16 (durante a coleta valiam os padrões do Kafka, exceto a retenção infinita aplicada aos tópicos reais em 06/12 ~12:45, após a última coleta). O registro está no [doc 14, §9](14-DATA-PRESERVATION-AND-OPERATIONS.md) e no [doc 04 (ADR-18 a ADR-21)](04-ARCHITECTURAL-DECISIONS.md).
