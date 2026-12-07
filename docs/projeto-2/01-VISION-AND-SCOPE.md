# 01 — Visão e escopo

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | 01/12/2026

## Objetivo
Sistema de inteligência de mercado cinematográfico orientado a eventos que monitora indicadores de filmes, identifica comportamentos relevantes por CEP e apresenta evidências para apoiar decisões. Público potencial: analistas e profissionais do setor. O objetivo acadêmico é demonstrar Kafka Streams, não construir uma plataforma comercial nem prever bilheteria.

## Requisitos e rastreabilidade
O enunciado Projeto2.pdf, p. 1–2, estabelece entrega em 07/12/2026, monitoramento em tempo real com Kafka, migração do evento composto anterior para Streams, três situações adicionais, Allen em pelo menos uma, operações stateless/stateful da DSL, filtros, maps, joins, agregações e janelas. Recomenda arquitetura web e visualização amigável. O grupo informou que dados sintéticos são permitidos e que a apresentação dura 15 minutos.

| Requisito | Entrega planejada |
|---|---|
| Evento original | S01 MOVIE_TRENDING |
| Três adicionais | S02 POPULARITY_SURGE; S03 MOVIE_RESURGENCE; S05 MOVIE_RECEPTION_DIVERGENCE |
| Stateless/stateful | Filter, MapValues, SelectKey, Aggregate, Suppress, Join |
| Janelas | Hopping S02/S05; Tumbling S03 |
| Allen | Before S03; Overlaps S05 |
| Web | Dashboard consumidor dos resultados |

## Escopo aprovado
- Preservar domínio, Java, Kafka, Compose e interface do Projeto 1; substituir EventAnalyzer por Kafka Streams.
- Uma implementação Streams com três ramificações; S02 e S05 compartilham agregação.
- TMDB e simulador determinístico isolados por tópicos, application IDs e estados. Simulador publica apenas observações primitivas.
- Dashboard exibe indicadores, eventos, intervalos e evidências; não recalcula CEP.
- Fora do escopo: S04 recepção após lançamento, S06 crescimento passageiro, S07 sustentado, S08 gênero; máquinas de estados de episódios, novos bancos, frameworks, autenticação, recomendações avançadas e replay histórico. Não implementar por iniciativa própria.

## Semântica do domínio
Uma observação é um snapshot periódico, inclusive sem mudança. Popularidade é um indicador próprio da TMDB, não quantidade de espectadores ou receita. Avaliação média e total de votos são snapshots; variação de votos é líquida, não contagem garantida de novos usuários. Não inferir causalidade ou significância estatística. Event-time representa quando o sistema observou o indicador, não quando um usuário votou.

Fonte externa: https://developer.themoviedb.org/docs/getting-started e https://developer.themoviedb.org/docs/popularity-and-trending. Manter crédito TMDB e credenciais fora de logs/repositório. Falha de consulta não vira observação zero. Não pressupor frequência de atualização da API nem fórmula de popularidade conhecida.

## Critério de decisão
1. Resolve problema relevante? 2. Demonstra conceito da disciplina? 3. Existe alternativa significativamente mais simples? 4. O grupo consegue defender?

## Conclusão e limites
Sucesso = quatro detecções corretas, demonstração reproduzível, topologias reais coerentes com a documentação e grupo capaz de explicá-las. Limiares são hipóteses configuráveis, não calibração empírica. Simulação valida lógica, não representatividade de mercado. Priorizar terminar antes do prazo oficial; não ampliar escopo. Os documentos são especificações, não evidência de implementação ou testes executados.

Leitura: 02 regras; 03 arquitetura; 04 decisões; 05 execução; 06 apresentação. Em conflito, não recuperar propostas antigas descartadas; consultar o grupo.
