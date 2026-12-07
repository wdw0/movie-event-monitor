# 14 — Preservação dos dados e operação segura do ambiente real

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos

> **Situação final em 06/12/2026 ~13:00 UTC (encerramento autorizado).**
> - Retenção dos tópicos reais alterada para `retention.ms=-1` (autorizado; §2).
> - Coleta real **encerrada** às 12:45:25 (última observação 12:36:47); lag 0; exportação lógica definitiva feita e verificada (§3).
> - Parada controlada de **todos** os serviços do projeto (real e simulado) e **backup consistente** dos 5 volumes, com manifesto e SHA-256 (§4).
> - **Restauração completa testada** em ambiente isolado, inclusive a retomada da aplicação Streams oficial sem reprocessamento (§4.4).
> - **Todos os serviços permanecem parados.** Nenhuma coleta foi reiniciada. Nenhum volume, tópico ou exportação foi removido.
> - **Segunda cópia externa: ainda não realizada** (depende do grupo; §7). Não há, até a confirmação do grupo, cópia fora desta máquina.
>
> **Alterações posteriores ao encerramento (06/12/2026 ~13:00–13:30, autorizadas; §9).** Não modificam as condições do experimento (§1–§4 descrevem o ambiente como estava durante a coleta e no encerramento):
> - `offsets.retention.minutes=525600` (1 ano) nos 3 brokers, validado em ambiente isolado e aplicado com recriação dos contêineres dos brokers (mesmos volumes, nomes, `CLUSTER_ID` e `node.id`).
> - `topics-init` passa a criar os tópicos reais com `retention.ms=-1` e `retention.bytes=-1`.
> - Volumes temporários `memrestore_*` removidos (somente eles).
> - Infraestrutura original **desligada** ao final; produtor real **não** iniciado. **Implementação e infraestrutura congeladas para a entrega.**

Convenções: horários em UTC. `data/` está no `.gitignore` (nada de dumps ou backups no Git). Os comandos supõem o diretório raiz do repositório (`movie-event-monitor/`).

---

## 1. Inventário

### 1.1 Serviços e políticas de reinício

| Contêiner | Papel | Ambiente | Estado final | Política | Efeito após reiniciar o Docker/Mac |
|---|---|---|---|---|---|
| `kafka-broker1/2/3` | Broker + controlador KRaft (Kafka 4.3.1) | **compartilhado** | parado 12:47:36–41 (desligamento controlado) | `no` | Não sobem sozinhos |
| `movie-producer` | Coleta TMDB a cada 30 min | real | parado 12:45:25 | `on-failure:5` (no encerramento); **`no` desde 06/12 (§9.4)** | *Correção:* com `on-failure` e saída 143 ele **voltou** num reinício do Docker (§9.4); com `no`, não volta |
| `movie-streams-real` | Kafka Streams `movie-monitor-v2-live` | real | parado 12:47:15 (`NOT_RUNNING`) | `unless-stopped` | Parado manualmente → não sobe sozinho |
| `movie-dashboard-real` | Dashboard (grupo `movie-dashboard-real`, porta 8081) | real | parado 12:47:15 | `unless-stopped` | idem |
| `movie-streams-sim`, `movie-dashboard-sim` | Ambiente simulado | simulado | parados 12:47:19 | `unless-stopped` | idem |

### 1.2 Volumes (nenhum foi removido, recriado ou alterado)

| Volume | Montado em | Conteúdo | Tamanho real |
|---|---|---|---|
| `movie-event-monitor_broker1-data` (2, 3) | `/var/lib/kafka/data` | Todos os tópicos (real e simulado), internos do Streams, `__consumer_offsets`, metadados KRaft (`__cluster_metadata`, `meta.properties` com `cluster.id` e `node.id`), **configurações dinâmicas de tópicos (ex.: `retention.ms=-1`)** | ~322 MB cada (o Docker mostra 3,3 GB por índices esparsos) |
| `movie-event-monitor_streams-real-state` | `/app/state` (streams-real) | RocksDB das janelas, S01 e Joins; `.checkpoint` por tarefa | 3,2 MB após o encerramento limpo (124 MB medidos em execução) |
| `movie-event-monitor_streams-sim-state` | `/app/state` (streams-sim) | Estado simulado | 1,4 MB |
| volumes anônimos dos brokers | `/etc/kafka/secrets`, `/mnt/shared/config` | Vazios | 0 B |
| `memrestore_*` (temporários) | — | **Somente dos testes** (§4.4, §9.2); cópias do backup | **removidos** em 06/12 com autorização (§9.5) |

### 1.3 Identidades necessárias à recuperação

- `CLUSTER_ID=4L6g3nShT-eMCtK--X86sw`; `node.id` 1/2/3; quorum `1@broker1:9093,2@broker2:9093,3@broker3:9093` (no `docker-compose.yml` e em `meta.properties` de cada volume).
- `application.id` real `movie-monitor-v2-live`; grupo do dashboard `movie-dashboard-real` (simulado: `-sim`, tópicos `sim.*`).
- Imagens: `apache/kafka:4.3.1` (sha256:77e3df90…, pública); `movie-monitor` (sha256:c141c4e4…, criada 01/12 18:23, **salva no backup**).
- Offsets confirmados no encerramento: `movie-monitor-v2-live` e `movie-dashboard-real` em `movie-events` 9065/8772/4863, lag 0.

---

## 2. Retenção e persistência (alteração autorizada, aplicada em 06/12 ~12:45)

| Tópico | Antes | Depois | Observação |
|---|---|---|---|
| `movie-events` | `retention.ms=604800000` (7 d), `retention.bytes=-1` | **`retention.ms=-1`**, `retention.bytes=-1` | `DYNAMIC_TOPIC_CONFIG` |
| `movie-derived-events` | idem | **`retention.ms=-1`**, `retention.bytes=-1` | idem |
| `sim.movie-events`, `sim.movie-derived-events` | `retention.ms=-1` (desde a criação) | **inalterados** | — |

Registros antes/depois: `data/experiment-real/export-2026-12-06T1245Z-final/metadata/01-config-before-*.txt` e `02-config-after-*.txt`.

**Outras configurações verificadas que poderiam remover registros:**
- `retention.bytes=-1` nos tópicos e `log.retention.bytes=-1` nos 3 brokers: **sem limite por tamanho**.
- `local.retention.*=-2` e `remote.storage.enable=false`: sem armazenamento em camadas.
- `cleanup.policy=delete` (não há compactação que descarte versões nos tópicos de negócio).
- `log.retention.hours=168` no broker é apenas o **padrão** para tópicos sem configuração própria; os dois tópicos reais agora têm configuração própria que tem precedência.

**Persistência da configuração.** A configuração de tópico fica nos metadados KRaft, dentro dos volumes dos brokers: sobrevive a `stop`/`start`, a reinícios do Docker e **foi confirmada no cluster restaurado a partir do backup** (§4.4). O `topics-init` do Compose usa `--create --if-not-exists` e **não altera** tópicos existentes.

**Quando a configuração seria perdida:** somente se os tópicos forem **recriados** (exclusão de tópico, perda dos volumes, `down -v`, cluster novo). No encerramento, o `topics-init` os recriaria com 7 dias. **Atualização pós-encerramento (§9):** o `topics-init` agora cria `movie-events` e `movie-derived-events` com `retention.ms=-1` e `retention.bytes=-1` (validado num cluster vazio isolado); nos tópicos existentes ele não altera nada (`--if-not-exists`, validado no cluster restaurado e no original). Nos tópicos originais, `retention.bytes=-1` vem do padrão do broker (`log.retention.bytes=-1`), não de configuração dinâmica do tópico — valor efetivo idêntico.

---

## 3. Exportações lógicas

| Pasta (`data/experiment-real/`) | Corte | Registros | Situação |
|---|---|---|---|
| `export-2026-12-06T1217Z/` | offsets de 12:17:05, coleta ainda ativa | 22600 + 13 | preservada; inclui a cópia **a quente** `broker1-hot-*.tgz`, que **não** é backup consistente |
| **`export-2026-12-06T1245Z-final/`** | **definitiva**: produtor parado, lag 0, offsets de 12:45:34 | **22700 + 13** | 36 arquivos, 8,9 MB, `SHA256SUMS` 36/36 OK |

Conteúdo da definitiva: `movie-events-p0/p1/p2.jsonl.gz` (9065/8772/4863), `movie-derived-events-p1.jsonl.gz` (13), `raw-console/` (saída bruta), `metadata/` (saúde, quorum, configurações antes/depois, offsets de todos os tópicos, describe e configurações de tópicos e dos 3 brokers, grupos, versão), `MANIFEST.json`, `SHA256SUMS`, ferramentas (`tsv_to_jsonl.py`, `make_manifest.py`, `RestoreTest.java`).

Verificações: offsets contíguos 0…N−1 sem lacunas; 22713 valores JSON válidos; os 22613 registros da exportação de 12:17 são idênticos na definitiva e os únicos novos são os 100 da coleta de 12:36:47; descompactação integral; o conteúdo lido do cluster restaurado tem SHA-256 idêntico (§4.4).

---

## 4. Backup consistente dos volumes (executado em 06/12)

### 4.1 Sequência executada

| Passo | Horário (UTC) | Resultado |
|---|---|---|
| Saúde: quorum 3 votantes, lag 0, sem sub-replicação | 12:44:58 | OK |
| Retenção aplicada e confirmada | ~12:45 | §2 |
| `docker compose --profile real stop producer` | 12:45:25 | exit 143 (SIGTERM), última coleta 12:36:47 |
| Lag 0 e offsets finais | 12:45:34 | `movie-events` 9065/8772/4863; derivados 0/13/0 |
| Exportação lógica definitiva + manifesto | 12:45–12:46 | §3; armazenada no disco do host, **fora** dos volumes Docker |
| `docker compose --profile real stop -t 60 streams-real dashboard-real` | 12:47:15 | Streams `PENDING_SHUTDOWN → NOT_RUNNING` |
| `docker compose --profile sim stop -t 60 streams-sim dashboard-sim` | 12:47:19 | OK |
| Offsets confirmados de todos os grupos | 12:47:27 | `metadata/05-groups-before-broker-stop.txt` |
| `docker compose stop -t 120 broker1 broker2 broker3` | 12:47:36–41 | desligamento controlado nos logs |
| Cópia de cada volume montado **`:ro`** em busybox descartável | 12:48 | 5 `.tgz` |

### 4.2 Arquivos — `data/experiment-real/backup-volumes-2026-12-06T1248Z/` (285 MB)

| Arquivo | Conteúdo | Tamanho |
|---|---|---|
| `broker1-data.tgz`, `broker2-data.tgz`, `broker3-data.tgz` | volumes dos brokers (1081 entradas cada) | 25,8 MB cada |
| `streams-real-state.tgz` | estado do Streams real (372 entradas, `.checkpoint` em todas as tarefas) | 0,3 MB |
| `streams-sim-state.tgz` | estado do Streams simulado | 0,05 MB |
| `image-movie-monitor-c141c4e4b208.tar.gz` | imagem exata da aplicação (`docker load`) | 205 MB |
| `compose-snapshot-docker-compose.yml` | Compose em uso (identidades) | 8 KB |
| `manifest-notes.json`, `MANIFEST.json`, `SHA256SUMS` | manifesto, checksums (15/15 OK) | — |
| `restore-test-isolated/` | saídas e `RESULT.md` do teste de restauração | — |

Não incluídos: volumes anônimos (vazios) e o `.env` (credencial TMDB — **nunca** copiar).

### 4.3 Verificação de integridade

```bash
cd data/experiment-real/backup-volumes-2026-12-06T1248Z && shasum -a 256 -c SHA256SUMS
for f in *.tgz; do tar -tzf "$f" > /dev/null && echo "$f OK"; done
gzip -t image-movie-monitor-c141c4e4b208.tar.gz && echo imagem OK
```

### 4.4 Teste de restauração completa (isolado) — executado

Detalhes em `restore-test-isolated/RESULT.md`. Resumo:

- **Isolamento:** rede Docker nova e **interna** (`--internal`, sem saída, sem portas publicadas), volumes **novos** `memrestore_*` preenchidos a partir dos `.tgz`, contêineres novos. A infraestrutura original estava parada e não foi usada.
- **Cluster:** quorum formado com o mesmo `ClusterId`, 31 tópicos, sem sub-replicação, `retention.ms=-1` preservado.
- **Offsets:** *earliest* 140/140 idênticos; *latest* 138/140 idênticos (as 2 diferenças são `__consumer_offsets`, +4 registros cada, gravados pelo encerramento dos grupos entre a captura de referência e a parada); offsets confirmados de grupos **40/40 idênticos**.
- **Conteúdo:** eventos reais lidos do cluster restaurado com SHA-256 **idêntico** à exportação definitiva.
- **Aplicação:** o Streams oficial (mesma imagem, sem produtor) retomou com o estado restaurado: `RUNNING`, grupo `Stable`, lag 0, **sem reprocessamento e sem republicação** (derivados permaneceram 13).
- **Limitações:** ~1 min de execução e **sem dados novos** (não exercitou o fechamento das janelas abertas nem a geração de eventos após a retomada; ver §5); dashboard e ambiente simulado não testados no cluster restaurado; o log do Streams não tem SLF4J (avisos internos não aparecem).

---

## 5. Retomada após períodos prolongados (análise; nenhuma alteração aplicada)

### 5.1 Histórico bruto × estado de processamento

- **Histórico bruto** (eventos primitivos e compostos): preservado nos tópicos com retenção infinita, nas exportações JSONL e no backup de volumes. Não depende do tempo de parada.
- **Estado de processamento** (offsets confirmados, stores, changelogs, janelas abertas): necessário para **continuar** sem reprocessar. É sensível ao tempo de parada, como abaixo.

### 5.2 Comportamento investigado

| Elemento | Configuração atual | O que acontece após uma parada longa |
|---|---|---|
| **Offsets dos grupos** (`movie-monitor-v2-live`, `movie-dashboard-real`) | No encerramento: `offsets.retention.minutes=10080` (7 d). **Desde 06/12 13:25: 525600 (1 ano)** (§9). Verificação a cada 10 min | **Comportamento medido em ambiente isolado (§9.2):** o prazo conta a partir de quando o grupo fica **vazio**, e o tempo com os brokers desligados **conta**. O grupo do dashboard (vazio desde 12:47 de 06/12) teve os offsets apagados logo na subida com retenção de 1 min. O grupo do Streams sobe `Stable` com um membro remanescente (o Kafka Streams não sai do grupo ao encerrar), fica vazio após o *session timeout* e só então começa a contar. Com 1 ano, os grupos ficam protegidos por **até ~1 ano** a partir desses instantes; pausas maiores voltam ao cenário de expiração |
| **Sem offsets** | `auto.offset.reset=earliest` (aplicação) | O Streams relê `movie-events` **desde o offset 0**. As janelas antigas são reagregadas e fechadas novamente → **republicação** dos 13 S02 (mesmos `eventId`, novos registros no tópico) e possível reemissão de intervalos dos Joins. O dashboard relê tudo desde o início de qualquer forma (estado em memória) |
| **Changelogs de janelas** (`hopping/tumbling-summary`) | `compact,delete`, 3 d | Ao religar após >3 d, a retenção apaga registros antigos. O estado local tem `.checkpoint`; se o *offset* do checkpoint ficar fora do intervalo do changelog, o Streams descarta o store local e restaura do changelog — sem impacto no histórico (janelas com >48 h já estariam expiradas) |
| **Buffers do Suppress** (`*-final-result-store`) e **S01** (`s01-previous-observation`) | `compact` | Preservados indefinidamente |
| **Stores dos Joins** | S03: `delete`, 16 d; S05: `delete`, ~4 d | Intervalos A/B mais antigos que a retenção somem; correlações S03/S05 com intervalos de antes da pausa deixam de ser possíveis (efeito também da própria janela do Join: 7 d e 24 h) |
| **Repartições** | `retention.ms=-1`, purgadas pelo Streams | Sem efeito |
| **Estado local (RocksDB)** | volume persistente, `.checkpoint` | Preservado; sobe sem restauração completa se os changelogs ainda cobrirem o checkpoint (confirmado no teste isolado) |
| **Janelas abertas no encerramento** | stream-time parado em 06/12 12:36:47 | Hopping [05/12 12:00) a [06/12 12:00) e Tumbling de 06/12 **continuam abertas**. Se a coleta voltar **com o estado preservado**, a **primeira observação nova** avança o stream-time e fecha todas de uma vez: até 6 S02 (*Scene*, *Between 2 Families*) e intervalos B (*Clayface*, *Scene*, *Between 2 Families*) seriam publicados **com `detectedAt` na data da retomada**, referentes a 05–06/12 |
| **S01 após a pausa** | comparação com a observação anterior, sem limite de intervalo | O primeiro par de cada filme compara valores separados por dias ou semanas. Ganhos de votos ≥ 100 e de popularidade ≥ 5 tornam-se plausíveis → **S01 que refletem a pausa, não uma tendência** |
| **Identidades** | `application.id`, grupos e `CLUSTER_ID` fixos no código/Compose | Preservadas enquanto os volumes existirem; recuperáveis do backup |

### 5.3 Medidas para retomadas (situação após §9)

1. **Offsets dos grupos:** **aplicado** `offsets.retention.minutes=525600` (§9). Não elimina o risco: pausas acima de ~1 ano, recriação do cluster sem os volumes ou um reset ainda apagam os offsets. Se, na verificação (§5.4), os offsets não existirem, **não** iniciar o Streams; a restauração dos offsets a partir de `05-groups-before-broker-stop.txt` (`kafka-consumer-groups.sh --reset-offsets --to-offset … --execute`, por partição) é uma operação de reset que **exige autorização**.
2. **Retenção na criação** dos tópicos reais no `topics-init`: **aplicado** (§9).
3. **Comportamentos que permanecem** (por projeto; topologias e regras **não** foram alteradas):
   - **fechamento de janelas antigas** quando o stream-time avança com a primeira observação nova;
   - **publicação tardia** de eventos referentes a observações anteriores à pausa (`detectedAt` na data da retomada; ex.: até 6 S02 de 05–06/12);
   - **S01 comparando observações distantes no tempo** (o primeiro par de cada filme atravessa a pausa);
   - **expiração** de offsets (acima do prazo) e de estados internos (changelogs de janelas em 3 d, stores dos Joins em ~4 d e 16 d);
   - **reprocessamento e republicação** se os offsets se perderem (`auto.offset.reset=earliest`).
4. **Rotina antes de cada pausa longa:** parar o produtor → lag 0 → exportação lógica → parada ordenada → backup de volumes (§6).

### 5.4 Verificação obrigatória antes de qualquer retomada prolongada

Executar com **somente os brokers** ligados (§6.1, sem Streams, dashboard ou produtor) e registrar as saídas:

```bash
# 1. Identidade do cluster e quorum
docker exec kafka-broker1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server broker1:19092 describe --status   # ClusterId 4L6g3nShT-eMCtK--X86sw, 3 votantes
# 2. Configuração efetiva de retenção dos offsets (esperado 525600 nos 3 brokers)
docker exec kafka-broker1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker1:19092 --entity-type brokers --entity-name 1 --describe --all | grep offsets.retention.minutes
# 3. Tópicos reais: existência, retenção e offsets (esperado earliest 0; latest 9065/8772/4863 e 0/13/0 se nada foi coletado depois)
docker exec kafka-broker1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker1:19092 --entity-type topics --entity-name movie-events --describe --all | grep -E ' retention\.(ms|bytes)='
docker exec kafka-broker1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker1:19092 --topic movie-events --time -2
docker exec kafka-broker1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker1:19092 --topic movie-events --time -1
# 4. Identidade da aplicação e offsets confirmados (grupo = application.id movie-monitor-v2-live)
docker exec kafka-broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:19092 --describe --group movie-monitor-v2-live --offsets
# 5. Estado local do Streams presente
docker run --rm -v movie-event-monitor_streams-real-state:/d:ro busybox find /d -name .checkpoint
```

Critérios para prosseguir: ClusterId e votantes corretos; `offsets.retention.minutes=525600`; `retention.ms=-1`; *earliest* 0; **offsets do grupo `movie-monitor-v2-live` presentes e iguais aos do registro** (ou com lag compatível com dados novos conhecidos); `.checkpoint` presentes. **Se qualquer critério falhar, ou se não for possível assegurar a continuidade, a retomada aguarda autorização do grupo.** Mesmo com todos os critérios atendidos, a retomada da coleta deve ser tratada como **novo período de análise**, separado do experimento (§5.3 item 3).

### 5.5 Possibilidades futuras (registradas, **não implementadas**)

- **Campanhas de monitoramento independentes**: cada campanha com seu próprio `application.id`, grupos e período, preservando intacto o estado da campanha anterior e evitando a publicação tardia de janelas antigas.
- **Critérios explícitos de continuidade temporal**: por exemplo, intervalo máximo entre observações consecutivas na S01 e marcação de lacunas de coleta, para que pares e janelas que atravessem pausas não sejam interpretados como comportamento do filme.

---

## 6. Procedimentos (comandos exatos para a configuração atual)

Use **`start`/`stop`** em contêineres existentes. `up` cria ou **recria** contêineres quando a configuração ou a imagem mudam; `down` remove contêineres e rede. Nenhum dos dois apaga volumes nomeados sem `-v`, mas ambos podem trocar a versão em execução.

### 6.1 Iniciar o ambiente real **sem** coletar (consulta e processamento)

Depois de qualquer pausa longa, executar antes a verificação de §5.4 (só com os brokers ligados).

```bash
docker compose start broker1 broker2 broker3
docker compose ps broker1 broker2 broker3           # aguardar "healthy" nos três
docker exec kafka-broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:19092 \
  --describe --group movie-monitor-v2-live          # conferir offsets ANTES de subir o Streams (§5.3)
docker compose --profile real start streams-real dashboard-real
```

### 6.2 Iniciar a coleta (somente por decisão do grupo)

```bash
docker compose --profile real start producer
docker logs -f movie-producer                       # "Published 100 observations at …" a cada 30 min
```

### 6.3 Interromper apenas a coleta

```bash
docker compose --profile real stop producer
docker exec kafka-broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:19092 \
  --describe --group movie-monitor-v2-live          # aguardar LAG 0
```

### 6.4 Encerrar todos os serviços com segurança

```bash
docker compose --profile real stop producer
# (aguardar LAG 0, §6.3)
docker compose --profile real stop -t 60 streams-real dashboard-real
docker compose --profile sim stop -t 60 streams-sim dashboard-sim
docker compose stop -t 120 broker1 broker2 broker3  # por último; parar os três juntos
```

### 6.5 Retomar a execução

Repetir §6.1 (e §6.2 se a coleta for retomada). Antes, ler §5.2–5.3 se a pausa passou de 3 dias (changelogs) ou de 7 dias (offsets).

### 6.6 Verificar volumes, offsets e estado

```bash
docker volume ls --filter name=movie-event-monitor
docker run --rm -v movie-event-monitor_broker1-data:/d:ro busybox sh -c "du -sh /d; cat /d/meta.properties"
docker run --rm -v movie-event-monitor_streams-real-state:/d:ro busybox find /d -name .checkpoint
# com os brokers ligados:
docker exec kafka-broker1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker1:19092 --time -2   # earliest (esperado 0)
docker exec kafka-broker1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker1:19092 --time -1   # latest (esperado 9065/8772/4863 e 0/13/0)
docker exec kafka-broker1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker1:19092 \
  --entity-type topics --entity-name movie-events --describe                                             # retention.ms=-1
```

### 6.7 Consultar dados históricos

Sem Docker e sem Kafka (preferível; não inicia nada):

```bash
cd data/experiment-real/export-2026-12-06T1245Z-final
python3 -c "import gzip,json; r=[json.loads(l) for l in gzip.open('movie-events-p0.jsonl.gz','rt')]; print(len(r), r[0]['timestampIso'])"
python3 -I ../analyze_period.py ../movie-events-2026-12-06T1245Z-final.dump --derived ../movie-derived-events-2026-12-06T1245Z-final.dump \
  --since 2026-12-01T19:29:34Z --until 2026-12-05T19:29:34Z        # resultado oficial de 96h
```

No Kafka, **sem iniciar coleta** (só os brokers ligados, §6.1 sem o produtor), com consumidor efêmero sem grupo e sem commit:

```bash
docker exec kafka-broker1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:19092 \
  --topic movie-derived-events --partition 1 --offset 0 --max-messages 13 \
  --consumer-property enable.auto.commit=false
```

O dashboard real (http://localhost:8081) pode ser iniciado sozinho com os brokers (`docker compose --profile real start dashboard-real`): ele relê os tópicos desde o início e **não** coleta.

### 6.8 Novos backups

- **Lógico (completo ou incremental):** com os brokers ligados e o produtor parado, capturar `--time -1`; exportar cada partição com `--partition p --offset <início> --max-messages <N>` (início 0 = completo; início = `endOffsetExclusive` do manifesto anterior = incremental) para uma pasta **nova** `export-<TS>/`; converter com `tsv_to_jsonl.py`; `make_manifest.py`. Nunca sobrescrever exportações.
- **Volumes:** sequência de §6.4 e depois, para cada volume:

```bash
mkdir -p data/experiment-real/backup-volumes-<TS>
for v in broker1-data broker2-data broker3-data streams-real-state streams-sim-state; do
  docker run --rm -v movie-event-monitor_$v:/data:ro -v "$PWD/data/experiment-real/backup-volumes-<TS>":/backup busybox \
    tar czf /backup/$v.tgz -C /data .
done
python3 -I data/experiment-real/make_manifest.py data/experiment-real/backup-volumes-<TS> <notas.json>
```

### 6.9 Recuperar a infraestrutura

- **Em ambiente isolado (validação):** procedimento de §4.4 / `restore-test-isolated/RESULT.md` — volumes novos `docker volume create <novo>`, `docker run --rm -v <novo>:/data -v <backup>:/backup:ro busybox tar xzf /backup/<vol>.tgz -C /data`, brokers com o mesmo `CLUSTER_ID`/`node.id` numa rede `--internal`.
- **No lugar do original (somente se os volumes originais forem perdidos):** `docker load -i image-movie-monitor-c141c4e4b208.tar.gz`; criar os volumes com os **nomes originais** (`movie-event-monitor_broker1-data` …) a partir dos `.tgz`; `docker compose --profile real up -d --no-build` (sem `--build`); conferir §6.6. **Nunca** extrair um backup sobre um volume existente.
- **Só a partir do lógico:** `RestoreTest.java` recarrega os eventos num Kafka qualquer, preservando partição, offset, chave, valor e timestamp.

### 6.10 Efeitos dos comandos Docker nesta infraestrutura

| Comando | Efeito aqui | Risco para os dados | Quando usar |
|---|---|---|---|
| `docker compose stop` / `start` | para/inicia contêineres existentes | nenhum (volumes intactos); `stop` sem nomear serviços para **também** o simulado e os brokers | operação normal |
| `docker compose up -d` | cria contêineres ausentes; **recria** os que mudaram de configuração/imagem; roda `topics-init` | nenhum para volumes; pode trocar a versão da aplicação | primeira criação ou recuperação |
| `docker compose up --build` | recompila a imagem `movie-monitor` | muda o código em execução dos dois ambientes | só com mudança de código aprovada |
| `docker compose down` | remove contêineres e a rede | volumes nomeados preservados; perde-se o registro dos contêineres (horários, logs) | evitar; preferir `stop` |
| `docker compose down -v` | remove contêineres, rede **e volumes nomeados** | **perda total** (tópicos, offsets, KRaft, estado) dos dois ambientes | nunca, salvo descarte deliberado |
| `docker volume rm <nome>` | apaga o volume indicado (o Docker recusa enquanto um contêiner, mesmo parado, o referenciar — proteção que deixa de existir se os contêineres forem removidos) | **perda total** do volume | nunca para `movie-event-monitor_*` |
| `docker volume prune` | apaga volumes **não referenciados** por contêiner: só anônimos por padrão; com `--all`, também nomeados | hoje os volumes do projeto estão referenciados pelos contêineres parados; **se os contêineres forem removidos** (`down`, `rm`, `system prune`), `prune --all` os apagaria | evitar `--all` |
| `docker system prune` | remove **todos os contêineres parados** (hoje: brokers, produtor, Streams, dashboards), redes sem uso e imagens pendentes | não apaga volumes nomeados, mas remove os contêineres (e seus logs), deixando os volumes sem referência (ver linha acima) | evitar enquanto os serviços estiverem parados |
| `docker logs` | lê logs do contêiner | nenhum (os logs somem se o contêiner for removido ou **recriado**) | diagnóstico |
| Reinício do Docker Desktop / do Mac | religa contêineres conforme a política de reinício | brokers, produtor e simulador (`no`) e serviços `unless-stopped` parados manualmente **não** voltam. Antes da correção de §9.4, o produtor (`on-failure:5`) voltou num reinício | conferir `docker ps -a` após reinícios, por precaução |
| `scripts/reset-sim.sh` | recria `sim.*`, reseta `movie-monitor-v2-sim`, apaga `streams-sim-state` | só o simulado (por projeto) | repetir a demonstração simulada |
| `kafka-streams-application-reset.sh --application-id movie-monitor-v2-live` | zera offsets e internos do real | reprocessamento e republicação | só com decisão explícita |
| `kafka-topics.sh --delete` | exclui tópico | perda do tópico e da configuração de retenção | nunca nos tópicos reais |
| `kafka-consumer-groups.sh --reset-offsets/--delete` | altera/apaga progresso | reprocessamento | só no procedimento de §5.3(b), com autorização |
| `kafka-configs.sh --alter … retention.ms=<pequeno>` | expira o histórico | **perda** em minutos | nunca nos tópicos reais |

---

## 7. Segunda cópia externa

**Copiar para fora desta máquina a pasta inteira:**

`movie-event-monitor/data/experiment-real/` (~352 MB; contém exportações, backup de volumes, manifestos, metadados, scripts, resultados e um instantâneo dos documentos) — índice em `data/experiment-real/PRESERVATION-INDEX.md`.

Se o espaço externo for limitado, o mínimo indispensável é:

1. `export-2026-12-06T1245Z-final/` (dados definitivos, 8,9 MB);
2. `backup-volumes-2026-12-06T1248Z/` (infraestrutura, 285 MB);
3. `SHA256SUMS-ALL.txt` e `PRESERVATION-INDEX.md`.

Verificação na cópia (macOS/Linux):

```bash
cd <destino>/experiment-real
shasum -a 256 -c SHA256SUMS-ALL.txt | grep -v ': OK$' ; echo "linhas acima = falhas (nenhuma esperada)"
(cd export-2026-12-06T1245Z-final && shasum -a 256 -c SHA256SUMS)
(cd backup-volumes-2026-12-06T1248Z && shasum -a 256 -c SHA256SUMS)
```

**Não copiar** `.env` (credencial TMDB). Até a confirmação do grupo, **não existe** cópia externa.

---

## 8. Riscos remanescentes

| Risco | Situação | Mitigação |
|---|---|---|
| Única cópia física dos dados nesta máquina | **aberto** até a cópia externa | §7 |
| Expiração dos offsets dos grupos | **mitigado** para pausas de até ~1 ano (§9); permanece acima disso, sem os volumes ou após reset | §5.3, §5.4 |
| Publicação atrasada das janelas abertas, S01 de fronteira, expiração de estados internos | aberto (comportamento projetado; topologias não alteradas) | §5.3 item 3, §5.4, §5.5 |
| Recriação dos tópicos reais com 7 dias | **mitigado** (`topics-init` com retenção infinita) | §2, §9 |
| Produtor religado por reinício do Docker | **resolvido** (`restart: "no"` no contêiner e no Compose, §9.4); no episódio de 06/12 nenhum dado foi coletado | — |
| Volumes de teste `memrestore_*` | **resolvido** (removidos, §9.5) | — |
| Documentos 09/13/14 sem versionamento | **resolvido** (versionados na `feature/projeto-2`, §9.6); instantâneos também em `data/experiment-real/docs-snapshot-*` | — |

---

## 9. Alterações posteriores ao encerramento experimental (06/12/2026, autorizadas)

Registro separado: nada abaixo altera as condições sob as quais os dados foram coletados (§1–§4, doc 09). Evidências em `data/experiment-real/pos-encerramento-2026-12-06/`.

### 9.1 Configurações alteradas

| Arquivo / alvo | Antes | Depois |
|---|---|---|
| `docker-compose.yml`, brokers 1–3 | `offsets.retention.minutes` padrão (10080 = 7 d) | `KAFKA_OFFSETS_RETENTION_MINUTES: 525600` (1 ano), `STATIC_BROKER_CONFIG` |
| `docker-compose.yml`, `topics-init` | `movie-events`/`movie-derived-events` criados com padrões (7 d) | criados com `--config retention.ms=-1 --config retention.bytes=-1` |
| Contêineres `kafka-broker1/2/3` | criados em 01/12 (IDs 738308f7…, 889f545b…, bda24af7…) | **recriados** em 06/12 13:25 (`docker compose up --no-start broker1 broker2 broker3`; IDs 643105b2…, 311055dd…, 60d6c30c…) com **os mesmos volumes** (nomeados e anônimos), nomes, `CLUSTER_ID` e `node.id` |
| Contêiner `movie-event-monitor-topics-init-1` | execução de 01/12 | recriado e executado uma vez em 06/12 13:25 (no-op: tópicos existentes) |
| Serviço/contêiner `movie-producer` | `restart: on-failure:5` | `restart: "no"` (Compose) e `docker update --restart=no` (contêiner existente, sem iniciá-lo) — §9.4 |

Antes da recriação foram salvos os logs completos e o `docker inspect` de todos os contêineres do projeto (`pos-encerramento-2026-12-06/container-evidence/`), porque logs de contêiner não sobrevivem à recriação. Como o `inspect` dos serviços da aplicação inclui as variáveis do `.env`, o valor de `TMDB_API_KEY` foi **substituído por `<REDACTED>`** nesses arquivos (6 ocorrências) antes de qualquer cópia; nenhum outro arquivo preservado contém a credencial. A versão anterior do Compose está em `pos-encerramento-2026-12-06/docker-compose.before.yml`.

### 9.2 Validação em ambiente isolado (antes de aplicar)

Rede Docker nova e interna, volumes novos `memrestore_val*` extraídos do backup consistente, contêineres descartáveis; nada do ambiente original foi usado (`isolated-validation.sh`, `isolated-validation-A2.sh`, saídas em `isolated-validation/`). Para observar a expiração em minutos, os testes usaram `offsets.retention.check.interval.ms=15000`.

| Teste | Configuração | Resultado |
|---|---|---|
| **A (controle)** | backup restaurado, `offsets.retention.minutes=1` | Grupos dos dashboards (vazios desde 12:47) perderam todos os offsets na primeira verificação após a subida → **o tempo desligado conta** |
| **A2 (controle, 6 min)** | idem, observado minuto a minuto | Grupos do Streams subiram `Stable` com 1 membro remanescente; após o *session timeout* ficaram `Empty` e, ~1 min depois, foram apagados (`GroupIdNotFound`) → o prazo começa quando o grupo fica vazio |
| **B (configuração nova)** | backup restaurado, `offsets.retention.minutes=525600` | Configuração efetiva `525600` (`STATIC_BROKER_CONFIG`); **todos os offsets confirmados preservados** após 75 s, inclusive depois de o grupo do Streams ficar vazio; `topics-init` novo executado sobre tópicos existentes sem alterar retenções nem offsets |
| **C (cluster vazio)** | `topics-init` novo | `movie-events` e `movie-derived-events` criados com `retention.ms=-1` e `retention.bytes=-1` (`DYNAMIC_TOPIC_CONFIG`) |

**Garantia efetivamente verificada:** com 525600 min, offsets de grupos existentes **não** expiram por inatividade de até ~1 ano, contada a partir do momento em que cada grupo fica vazio (incluindo tempo com brokers desligados). **Não verificado literalmente:** uma pausa real de meses (o mecanismo foi verificado com prazos reduzidos e a configuração efetiva confirmada).

### 9.3 Aplicação na infraestrutura original

1. Volumes originais conferidos (`movie-event-monitor_broker{1,2,3}-data`, `streams-{real,sim}-state`).
2. Recriação **sem iniciar** dos 3 brokers; montagem dos mesmos volumes conferida.
3. Início **somente** dos brokers (13:25); verificado: `offsets.retention.minutes=525600` nos 3 brokers; ClusterId e 3 votantes; 31 tópicos; nenhuma partição sub-replicada; offsets *earliest* 140/140 e *latest* idênticos ao encerramento (exceto as mesmas 2 partições de `__consumer_offsets` já explicadas no §4.4); **30/30 offsets confirmados de grupos presentes e iguais**; `retention.ms=-1` nos tópicos reais.
4. `topics-init` novo executado (exit 0); retenções **inalteradas** depois dele.
5. Brokers parados (`stop -t 120`). Streams, dashboards e produtor **não** foram iniciados. Saídas em `pos-encerramento-2026-12-06/apply-original/`.

### 9.4 Ocorrência: reinício do Docker e produtor religado automaticamente

Entre ~13:01 e ~13:07 o Docker Desktop reiniciou (a VM tinha ~19 min de uptime às 13:26, ou seja, subiu ~13:07; o produtor foi religado às 13:01:48, o que sugere um reinício do serviço antes do da VM ou mais de um reinício — a causa exata não foi determinada e não foi um comando desta sessão; o histórico de `docker events` não sobreviveu ao reinício). Com isso, o `movie-producer` — parado manualmente às 12:45 com código 143 e política `on-failure:5` — foi religado às 13:01:48 e falhou 6 vezes (1 + 5 tentativas) com `No resolvable bootstrap urls`, porque os brokers estavam parados. A falha ocorre na criação do cliente Kafka, **antes** de qualquer consulta à TMDB; os offsets conferidos às 13:25 são idênticos aos do encerramento: **nenhum dado foi coletado ou publicado**. Os demais contêineres não voltaram (`no`/`unless-stopped`). **Resolução (autorizada, aplicada em 06/12/2026):** `docker update --restart=no movie-producer` no contêiner existente e `restart: "no"` no serviço `producer` do `docker-compose.yml`. Verificado sem iniciar o produtor: política efetiva `no` no contêiner (estado `exited`) e `no` na configuração resolvida do Compose. As políticas dos demais serviços não foram alteradas (brokers `no`; Streams e dashboards `unless-stopped`; simulador e `topics-init` `no`). A partir daí a coleta real só começa por comando explícito (`docker compose --profile real start producer`).

### 9.5 Limpeza dos ambientes de teste

Removidos, por nome explícito e após verificação individual (identidade, ausência de vínculo com contêineres, conteúdo apenas derivado do backup), os 16 volumes `memrestore_*` (`pos-encerramento-2026-12-06/temp-volumes-removal.md`). Nenhum comando genérico de limpeza foi usado. Os 5 volumes originais permanecem.

### 9.6 Versionamento

Versionados na `feature/projeto-2`: `docs/projeto-2/09-REAL-DATA-EXPERIMENT.md`, `13-PARAMETER-SENSITIVITY-ANALYSIS.md`, `14-DATA-PRESERVATION-AND-OPERATIONS.md`, e as alterações em `04-ARCHITECTURAL-DECISIONS.md`, `README.md` e `docker-compose.yml`. Permanecem fora do Git: `data/` (dumps, exportações, backups, evidências), `.env*` e configurações locais de ferramentas.
