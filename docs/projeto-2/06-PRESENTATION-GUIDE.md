# 06 — Guia de apresentação e defesa

## Objetivo
Apresentação de 15 minutos. Demonstrar o que foi implementado e por quê, não ler código ou enumerar tecnologias. Os diagramas do 03 são conceituais; substituir por versões didáticas fiéis ao Topology.describe() e aos testes reais antes de finalizar slides. Não inventar métricas ou resultados.

## Roteiro sugerido
| Tempo | Slide/tema | Mensagem |
|---|---|---|
| 0:00–1:00 | 1. Problema e objetivo | Monitorar indicadores TMDB, não prever bilheteria |
| 1:00–2:00 | 2. Evolução P1→P2 | HashMap e consumidores manuais → Kafka Streams CEP |
| 2:00–4:00 | 3. Arquitetura | Produtor/sim, tópicos, três ramos, stores, dashboard |
| 4:00–5:30 | 4. S01 | Regra 2/3, estado anterior, sem janela |
| 5:30–7:00 | 5. S02 | Hopping, híbrida, grace e emissão final |
| 7:00–8:30 | 6. S03 | Tumbling, dois comportamentos, Join e Before |
| 8:30–10:00 | 7. S05 | Reutilização Hopping, Join e Overlaps |
| 10:00–14:00 | 8. Demonstração | Simulador → Kafka → CEP → dashboard, quatro evidências |
| 14:00–15:00 | 9. Conclusão | Requisitos atendidos conforme evidência, limites e aprendizados |

Cada slide de situação: diagrama legível com setas e operadores, exemplo numérico pequeno, destaque de estado/janela/junção, uma justificativa principal. Evitar diagramas gigantes do describe bruto. Mostrar relações Allen em barras temporais com extremos reais. Usar no máximo 9 slides como proposta, ajustar após ensaio.

## Falas essenciais
S01: “Preservamos a regra original: dois de três indicadores crescem entre observações consecutivas. Aggregate mantém o estado anterior por filme; não precisamos de janela porque a regra não depende de duração.”

S02: “Uma Hopping Window de 24h com avanço de 1h reduz efeitos de fronteira. Aggregate guarda valores inicial/final por event-time e quantidade. Exigimos magnitude absoluta e percentual para evitar crescimentos relativos irrelevantes. Emitimos por janela fechada, não por episódio.”

S03: “Uma Tumbling Window diária identifica queda e crescimento em períodos distintos. Inner Join correlaciona pelo filme em até sete dias. Filter exige A.end < B.start e recuperação de pelo menos metade da perda. Join não é Allen.”

S05: “Reutilizamos a agregação Hopping da S02 e classificamos queda da avaliação com aumento líquido de votos. Join correlaciona os comportamentos e Filter exige A.start < B.start < A.end < B.end. Isso é Overlaps, não qualquer sobreposição e não causalidade.”

## Banco de perguntas para defesa
| Pergunta | Resposta essencial |
|---|---|
| Por que Kafka Streams? | DSL stateful/stateless integrada ao Kafka, adequada a CEP e exigida no trabalho. |
| KStream vs KTable? | KStream representa registros/eventos; KTable representa estado atualizado por chave. Agregação gera tabela, toStream propaga atualizações. |
| Stateless vs stateful? | Filter/MapValues/SelectKey não precisam de histórico; Aggregate/Join/Suppress mantêm estado. |
| Por que GroupByKey? | Agrupar observações pelo filme antes de agregar; não misturar métricas. |
| Por que chave movieId? | Consistência de partição e correlação por filme; offset não garante ordem temporal. |
| Por que State Store? | Manter estado local e recuperar por changelog, em vez de HashMap perdido no reinício. |
| Por que S01 sem janela? | A regra original depende da observação anterior, não de um intervalo fixo. |
| Por que Hopping? | Sobreposição reduz efeito de fronteira; custo de mais agregados e confirmações. |
| Por que Tumbling na S03? | Dias independentes e menos pares sobrepostos. Pode perder variação intradiária. |
| Por que não Sliding ou Session? | Não precisamos de distância variável entre registros nem sessões por inatividade; coleta periódica e horizontes fixos. |
| Por que Aggregate e não Count? | Precisamos de valores inicial/final, timestamps e contagem, não apenas quantidade. |
| Event-time, ingestion-time, processing-time? | Observação, entrada no Kafka, processamento; stream-time progride com timestamps processados. |
| Grace e Suppress? | Aceitar atrasos limitados e emitir resultado final. Aumenta latência; relógio de parede sozinho não fecha. |
| Por que SelectKey? | Agregação por janela gera chave Windowed; Join precisa movieId, mantendo intervalo no valor. |
| Por que Inner Join? | Ambos os comportamentos são necessários. Outer produziria combinações incompletas. |
| Join implementa Allen? | Não. Chave e distância temporal geram candidatos; Filter compara extremos observados. |
| Before vs Meets? | Before exige fim estritamente menor que início; Meets exige igualdade. |
| Overlaps vs Equals? | Overlaps exige quatro extremos estritamente ordenados; Equals tem início/fim iguais. |
| Por que 7d e 24h nos joins? | Horizontes de negócio: recuperação recente e sobreposição de períodos de até 24h. Não são calibração científica. |
| Por que compartilhar S02/S05? | Mesma janela e observações; evita duplicar agregação e estado. |
| Por que vários eventos para um filme? | Uma confirmação por janela ou par; não representa episódios independentes. |
| Por que dados sintéticos? | Reproduzir padrões que levam dias, testar limites e demonstrar sem depender de atualização TMDB. Só primitivas são simuladas. |
| Como separar real e sim? | Tópicos, application IDs, estados e dashboard separados. |
| Exactly-once? | Explicar configuração efetiva; não prometer unicidade se at-least-once. IDs determinísticos não impedem duplicatas físicas. |
| Por que não mais situações? | Quatro cobrem enunciado; priorizamos compreensão e entrega. |
| Limitações da TMDB? | Popularidade é indicador próprio, não receita; avaliação média e votos são snapshots; não inferir causalidade. |
| Limiares são científicos? | Não, são hipóteses configuráveis para demonstração; testes sintéticos validam lógica. |
| O que acontece após reinício? | Explicar recuperação efetivamente testada e limitações do dashboard. |

## Demonstração
Antes: build validado, Compose saudável, modo sim limpo, sem dependência de TMDB; ensaiar duração. Abrir dashboard e logs/topologia se necessário. Executar cenário determinístico; mostrar S01, S02, S03, S05 com valores e intervalos reais; destacar que janelas fecham pelo avanço de event-time. Mostrar controle estável sem detecção se houver tempo. Se demo ao vivo falhar, usar capturas e logs de execução anterior claramente identificados, sem simular sucesso. Não resetar ambiente real.

## Checklist de estudo do grupo
- Cada integrante desenha as quatro topologias sem consultar código e explica cada operador.
- Consegue calcular um exemplo de cada regra e distinguir janela de agregação, janela de Join e intervalo observado.
- Consegue explicar estado, grace, stream-time, timestamps e por que os pares podem se repetir.
- Confere topologias reais e resultados de testes; identifica diferenças em relação ao plano.
- Ensaia em 15 minutos com divisão de falas definida pelo grupo.

## Fontes para os slides
Enunciado Projeto2.pdf; Aula5CEP .pdf (Allen p.14–19); KafkaStreams_parte3 (1).pdf (tempo p.2, Hopping p.5, Tumbling p.8, joins p.22–25); KafkaStreams_parte2 (1).pdf (stateful e tabelas); Aula6(KafkaStreams)-parte1.pdf (DSL/topologia); documentação TMDB e Kafka Streams. Citar materiais da professora e creditar TMDB. A versão final depende da implementação e evidências, ainda não disponíveis.
