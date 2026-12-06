# 04 — Registro de decisões arquiteturais

Decisões aprovadas pelo grupo na conversa de planejamento, exceto itens marcados PROPOSTA TÉCNICA. Revisão reduzida substitui decisões anteriores conflitantes. Critérios: relevância, contribuição acadêmica, alternativa simples e capacidade de defesa.

| ID | Decisão e contexto | Alternativa descartada | Justificativa e consequência |
|---|---|---|---|
| ADR-01 | Manter filmes/TMDB e quatro situações | Expandir domínio ou oito situações | Continuidade e defesa em 15 min; sem inferir bilheteria |
| ADR-02 | Simulador determinístico de primitivas | Depender da atualização TMDB ou injetar compostos | Testes controlados; simulação não calibra mercado |
| ADR-03 | Observações periódicas, event-time UTC | Emitir apenas mudanças, processing-time | Preserva estabilidade e permite tempo acelerado; timestamp é observação |
| ADR-04 | Uma implementação Streams, três ramos | Aplicação por situação | Menos processos; compartilhar Hopping S02/S05; instâncias real/sim isoladas |
| ADR-05 | Dois tópicos de negócio por ambiente, chave movieId | Tópico por comportamento ou fonte misturada | Ordenação por partição, agrupamento, isolamento; internos do Streams continuam necessários |
| ADR-06 | State Stores nativos e changelog | HashMap volátil ou banco externo | Recuperação e aprendizado stateful; armazenamento local e interno |
| ADR-07 | S01 regra original 2/3 e sem janela | Aplicar híbrida ou janela arbitrária | Preserva etapa 1; comparação consecutiva depende da frequência de coleta |
| ADR-08 | S02 híbrida, Hopping 24h/1h | Só percentual, Tumbling | Reduz casos de bases pequenas e fronteiras; sobreposição gera múltiplas confirmações |
| ADR-09 | S03 Tumbling + Inner Join + Before | FSM ou comparação pontual | Composição de dois períodos; pares múltiplos aceitos, não prova trajetória contínua |
| ADR-10 | S05 Hopping compartilhada + Inner Join + Overlaps | Comparar mesma janela | Demonstra composição de intervalos distintos; exclui outras relações Allen intencionalmente |
| ADR-11 | Grace 1h nas agregações e resultados finais | Emitir atualizações preliminares | Semântica estável; maior latência e dependência de stream-time |
| ADR-12 | Emissão por confirmação/janela/par | Controle de episódios | Simples e explicável; contagens não são episódios independentes |
| ADR-13 | JSON versionado e evidências mínimas | Schema Registry ou contrato excessivo | Compatibilidade e explicação no dashboard; validação explícita |
| ADR-14 | Dashboard passivo, desativar consumidores antigos | Recalcular CEP em paralelo | Fonte única de verdade; preservar UI e HTTP existentes |
| ADR-15 | Exactly-once v2 opcional | Transações customizadas | At-least-once aceitável se declarado; IDs estáveis, não prometer entrega única |
| ADR-16 | Precisão decimal, dedup e rejeição antiga S01 | Double puro ou aceitar qualquer ordem | Limites inclusivos e transições corretas; não bloquear atrasos dos ramos temporais |
| ADR-17 | Preservar Java/Kafka/Compose/Jackson/JUnit | Novos frameworks e bancos | Menor risco e esforço; alinhar dependências com cliente existente |

## Propostas técnicas pendentes (não confundir com aprovação)
- 30min de coleta real e até 100 filmes: parâmetros iniciais configuráveis, não validados. O Projeto 1 tinha 30s e 5 páginas no .env.example; mudança altera sensibilidade da S01. Não alegar equivalência de frequência.
- Grace de Join 26h, retenção de agregação 48h, timestamp intermediário no fim observado e eventual Processor API mínima: validar com testes de fechamento e atrasos. Ajustes não podem mudar regras de negócio.
- Dedup de timestamps dentro da janela e reset isolado de simulação: escolhas operacionais simples para satisfazer requisitos já aprovados. Não usar filtro monotônico global.
- Contrato v2 com adaptação de rating/timestamp/genres legados: verificar compatibilidade real. Não apagar dados ou segredos.

## Riscos aceitos
Limiar não calibrado; variações líquidas não significam tendência contínua; janela diária pode ocultar oscilações; S05 Overlaps depende de intervalos de análise e não identifica início causal; sobreposições geram pares múltiplos; sem cobertura uniforme garantida; stream-time parado atrasa emissão; estado do dashboard pode ser volátil; garantia de entrega depende da configuração efetiva. Não adicionar funcionalidades para eliminar todos os riscos.

## Registro de validação
Claude deve registrar para cada desvio: decisão afetada, motivo, alternativa mínima, evidência de teste, impacto na apresentação. Mudanças de regra ou escopo exigem aprovação do grupo. Ajustes técnicos locais podem ser propostos com justificativa. Nenhuma topologia foi executada na fase de planejamento.

## Decisões de persistência e retenção posteriores ao encerramento experimental (06/12/2026)

Aprovadas pelo grupo depois do encerramento do experimento real (doc 09, §16). São decisões **operacionais**: não alteram regras de negócio, limiares, topologias nem o código Java, e **não fazem parte das condições** sob as quais o experimento foi executado (durante a coleta valiam a retenção de 7 dias e `offsets.retention.minutes` padrão). Detalhes, validação e evidências: doc 14, §2, §5 e §9.

| ID | Decisão e contexto | Alternativa descartada | Justificativa e consequência |
|---|---|---|---|
| ADR-18 | Tópicos reais (`movie-events`, `movie-derived-events`) com `retention.ms=-1` e `retention.bytes=-1`; aplicado aos tópicos existentes e ao `topics-init` | Manter 7 dias e depender só de exportações | O histórico experimental é o produto do trabalho; o Kafka deixa de expirá-lo. Crescimento ~5,5 MB/dia nas 3 réplicas com coleta ativa. Exportações lógicas e backup de volumes continuam sendo a preservação primária |
| ADR-19 | `offsets.retention.minutes=525600` (1 ano) nos brokers | Restaurar offsets manualmente após pausas; manter 7 dias | Evita reprocessamento e republicação ao retomar após pausas longas. Verificado: o prazo conta desde que o grupo fica vazio, inclusive com brokers desligados. Não protege pausas acima de ~1 ano, perda de volumes ou resets |
| ADR-20 | Operação por `start`/`stop` em contêineres existentes; preservação por exportação lógica (JSONL + SHA-256) e backup de volumes com serviços parados | `up`/`down` rotineiros; cópia a quente de volumes | `up` pode recriar contêineres e `down -v` apaga tudo; só a cópia com serviços parados é consistente. Restauração completa testada em ambiente isolado |
| ADR-21 | Retomadas após pausas longas exigem verificação prévia (offsets, identidade da aplicação, estado dos tópicos) e são tratadas como novo período de análise | Retomar automaticamente | Permanecem, por projeto: fechamento de janelas antigas e publicação tardia ao avançar o stream-time, S01 comparando observações distantes, expiração de estados internos. Sem garantia de continuidade, a retomada aguarda autorização |

**Possibilidades futuras (não implementadas):** campanhas de monitoramento independentes (um `application.id` por campanha) e critérios explícitos de continuidade temporal (intervalo máximo entre observações na S01, marcação de lacunas de coleta).
