# 05 — Plano de implementação para Claude Code

## Instrução inicial
Leia os seis documentos antes de alterar o repositório. Implemente somente S01, S02, S03 e S05. Preserve a stack e a estrutura existente. Não crie novos serviços, frameworks ou funcionalidades sem necessidade. O documento 02 é a referência de regras, 03 de arquitetura, 04 de decisões. Não modificar limiares ou relações Allen sem aprovação. Apresente divergências do repositório e propostas técnicas pendentes; prossiga com a alternativa mínima quando não alterar semântica. Nunca exponha .env real.

## Ordem de trabalho
| Etapa | Entrega | Verificação antes de avançar |
|---|---|---|
| 0 | Inspecionar pom, Compose, modelos, producer, dashboard e testes | Relatório curto de diferenças e plano de migração |
| 1 | Dependências kafka-streams e kafka-streams-test-utils compatíveis com kafka-clients 4.0.0; configuração, serdes, contratos, tópicos | Build e testes legados; confirmar compatibilidade com broker 4.3.1 |
| 2 | S01 persistente, precisão decimal, cache desligado | Testes de transições, rejeição, limites |
| 3 | Agregação Hopping compartilhada e S02 | Testes de fechamento, atraso, duplicatas, sobreposição |
| 4 | S03 Tumbling e Join Before | Testes de pares e timestamps |
| 5 | S05 reutilizando Hopping e Join Overlaps | Testes de relações estritas e ausência de agregação duplicada |
| 6 | Simulador e Compose real/sim | Execução sem credencial TMDB no modo sim; reset seguro |
| 7 | Adaptar dashboard e produtor real | Dashboard não recalcula; modo e evidências visíveis |
| 8 | Testes integrados, documentação e topologias reais | Relatório de evidências, limitações e comandos reproduzíveis |

## Orientações de implementação
- Manter regras puras testáveis separadas da construção das topologias; nomes claros, sem abstrações genéricas desnecessárias. Usar DSL como núcleo. Nomear stores, configurar serdes e application.id. Uma imagem reutilizada.
- Entrada inválida: descartar e registrar motivo de forma controlada, inclusive JSON inválido; não derrubar fluxo por poison pill. Não introduzir DLQ obrigatória. Não logar segredos. Validação antes da extração temporal quando possível; definir tratamento seguro de timestamp inválido.
- S01: atualizar anterior em toda observação aceita, resultado atual explícito; rejeição não reemite. Desabilitar cache específico da store ou global se necessário e justificar. Usar decimal exato nos limiares.
- Agregações: primeira/última por timestamp; contagem distinta, grace 1h, Suppress final. Atraso aceito não pode ser descartado pela regra S01. Retenção e timestamp conforme 03. Não usar relógio de parede para fechar janela.
- Joins: rekey movieId, co-particionamento, timestamp fim observado, grace separado. Testar com ambos os lados chegando em ordem inversa. Aplicar Filter Allen após Join. Reparticionamento interno permitido.
- At-least-once padrão aceitável; se escolher exactly_once_v2, demonstrar configuração e não prometer dedup de origem. Dashboard dedup por eventId. Não implementar transações customizadas.
- Adaptar API HTTP e UI existentes, sem recalcular InterestRules. Manter filtros por filme/tipo e mostrar valores/intervalos. Não contar pares como episódios. Desativar serviços legados no fluxo padrão.

## Cenários sintéticos
Passo de event-time 30min; publicar em ordem cronológica global salvo teste de atraso; ritmo configurável. Usar IDs fictícios positivos, fontes marcadas, votos coerentes (não decrescer nos cenários normais), notas válidas. Interpolar valores apenas na geração sintética, não no processamento. Cada janela positiva deve ter >=12 observações e >=6h de intervalo observado. Cenários isolados por filme; podem disparar outras regras. Não injetar eventos compostos.

| Cenário | Trajetória ilustrativa | Evidência esperada |
|---|---|---|
| S01 | P20→25, V100→200, R7,7→8,2 | 3 critérios, emissão |
| S02 | 24h P40→85 | +45, +112,5%, janela positiva |
| S03 | D1 P100→40; D2/D3 estável; D4 P41→85 | Before, recuperação 75% |
| S05 | A 00h–23h30 P40→85; B 12h–35h30 R8,1→7,0 e V1000→1250 | Overlaps estrito |
| Controle | P/R/V estáveis | Nenhum composto |

Gerar observações adicionais estáveis após fim dos cenários para avançar stream-time além de windowEnd+grace em todas as partições relevantes. Não usar timestamps futuros em produção real. Confirmar que registros de avanço não geram detecções inesperadas; não publicar resultados artificiais. Para repetir demo, reset apenas de tópicos/offsets/stores sim com serviços parados, comando explícito e seguro. Documentar duração medida, não estimativa como resultado.

## Matriz de testes mínimos
| ID | Caso | Esperado |
|---|---|---|
| T01 | S01 primeira, um, dois, três critérios | Só dois/três emitem |
| T02 | S01 igualdade decimal 7,7→8,2; duas confirmações | Limite inclusivo; duas saídas |
| T03 | S01 duplicata/antigo após positivo | Sem alteração do anterior ou reemissão |
| T04 | S01 observação negativa seguida de positiva | Comparar com anterior real, não último positivo |
| T05 | S02 limiares exatos, base zero, percentual insuficiente | Positivo somente quando todos válidos |
| T06 | S02 11 observações ou intervalo <6h; duplicata | Não confirmar; contagem distinta |
| T07 | S02 duas janelas sobrepostas positivas | Uma saída por janela final, nenhuma preliminar |
| T08 | Atraso dentro e fora do grace, primeira/última por event-time | Dentro atualiza; fora não altera janela fechada |
| T09 | S03 positivo, recuperação <50%, sem queda | Só positivo emite |
| T10 | S03 Before, Meets, ordem inversa, limite 7d e além | Só Before dentro do horizonte |
| T11 | S05 Overlaps, Equals, Meets, During, Overlapped-by, Before | Só Overlaps emite |
| T12 | S05 nota ou votos insuficientes | Não emite |
| T13 | Join lados invertidos na chegada; filmes diferentes | Mesmo par válido correlaciona; filmes diferentes não |
| T14 | Fechamento e timestamps após Suppress, repartition e grace | Pares válidos não perdidos; limites preservados |
| T15 | JSON inválido, chave divergente, fonte errada | Descarte controlado |
| T16 | Reinício Streams com estado e offsets preservados | Estado restaurado, próxima observação compara corretamente |
| T17 | Real/sim isolados e repetição de demo | Sem contaminação; reset sim reproduz resultados |
| T18 | Dashboard recebe composto antes/depois da observação | Evidência exibida, sem recalcular nem perder evento |

Usar JUnit para regras, TopologyTestDriver para DSL, Compose para integração real (T16/T17 não se provam apenas com driver). Registrar casos executados, resultados, falhas e limitações; não afirmar sucesso sem evidência. Testar build Docker se Maven local indisponível.

## Entrega do Claude
1. Lista de arquivos alterados e motivos.
2. Comandos reais de build, testes, iniciar sim/real, reset sim e acessar dashboard.
3. Saída de Topology.describe() com mapeamento dos nós para S01/S02/S03/S05, stores e tópicos internos.
4. Resultados de testes e exemplos JSON reais por situação, incluindo intervalos e timestamps.
5. Capturas ou descrição verificável do dashboard e duração da demo.
6. Decisões técnicas pendentes resolvidas, desvios, limitações e perguntas ao grupo.

Não produzir slides finais antes de validar implementação. Não fazer commit/push ou apagar dados reais sem autorização. Se houver bloqueio, reportar e propor alternativa mínima.
