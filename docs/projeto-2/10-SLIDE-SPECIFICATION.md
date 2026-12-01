# 10 — Especificação dos slides

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | Versão revisada, 01/12/2026 (revisão 2: simplificação visual)

## Diretrizes e fontes

Apresentação acadêmica de 18 slides principais e 6 de apoio à defesa, formato 16:9, com 15 minutos como referência de planejamento informada pela professora. Os tempos por slide são estimativas orientativas, não limites individuais. Priorizar correção conceitual e técnica, completude das informações relevantes, clareza e objetividade. Não omitir justificativas, operadores ou conceitos essenciais para cumprir uma estimativa. Buscar proximidade com os 15 minutos eliminando redundâncias e informações periféricas; não presumir autorização formal para exceder o tempo. Caso a duração necessária seja significativamente maior, consultar a professora. O objetivo é explicar a implementação, não vender um produto. Usar diagramas editáveis, tipografia grande e frases curtas e completas que guiem a fala (uma ideia central por slide; sem tabelas nem cartões quando uma frase basta), com cores consistentes: azul para eventos/fluxos, laranja para estado/janelas, verde para eventos confirmados. Diferenciar filtros de operadores com estado também por rótulos, não apenas por cor. Não inserir código extenso, imagens decorativas ou métricas inventadas. Os exemplos numéricos abaixo são sintéticos, extraídos do relatório 08, seção 7. O experimento real está em andamento; reservar o slide 15 e não antecipar resultados.

**Organização (revisão 2).** Cada situação de interesse foi dividida em um slide de comportamento (motivação, critérios e exemplo) e um de implementação (topologia e decisões técnicas); a S02 tem um terceiro slide dedicado à janela Hopping. Detalhes complementares ficam nos slides de apoio (19–24) e nas notas do apresentador; a fundamentação completa, no documento 12.

| Seções abaixo | Slides |
|---|---|
| 01 Contexto e objetivo | 01 título; 02 contexto |
| 02 Evolução | 03 |
| 03 Arquitetura | 04 |
| 04 S01 | 05 regra e exemplo; 06 topologia |
| 05 S02 | 07 regra e exemplo; 08 por que Hopping; 09 topologia |
| 06 S03 | 10 regra, linha do tempo Before e exemplo; 11 topologia |
| 07 S05 | 12 regra, linha do tempo Overlaps e exemplo; 13 topologia (com mapValues) |
| 08 Validação e resultados | 14 validação sintética; 15 dados reais (pendente) |
| 09 Demonstração | 16 (captura de contingência no slide 24) |
| 10 Conclusão | 17 |
| 11 Produção | 18 |
| Apoio à defesa | 19 operadores; 20 tempo e janelas; 21 Join × Allen; 22 topologia física; 23 por que 24 eventos; 24 plano B da demonstração |

Referências de preparação (páginas físicas dos PDFs): Projeto2.pdf, p.2 (requisitos); Aula5CEP .pdf, pp.15–18 (Allen); Aula6(KafkaStreams)-parte1.pdf, p.18 (stateless/stateful), pp.34–36 (conversão e estado); KafkaStreams_parte2 (1).pdf, pp.23,27,34–35 (stores, agrupamento, aggregate); KafkaStreams_parte3 (1).pdf, pp.2,4–9 (tempo e janelas), pp.22–25 (joins). Relatório 08, seções 3–7 e apêndice A, para implementação e evidências. Suppress, grace de join de 26h e detalhes operacionais são explicações da implementação, não atribuições específicas à professora. A tabela de tipos de janela da parte 3 contém uma descrição inconsistente de Tumbling; seguir o exemplo das pp.7–9, com janelas consecutivas sem sobreposição.

## 01 — Contexto e objetivo | Estimativa: 45s

**Objetivo acadêmico:** distinguir observação primitiva de situação de interesse composta.

**Na tela:** título Movie Event Monitor 2.0; subtítulo “Processamento de eventos complexos com Kafka Streams”; identificação da disciplina e integrantes (preencher). Fluxo curto: Observações TMDB → CEP → Situações de interesse. Indicadores: popularidade, avaliação média, votos.

**Explicar:** monitorar indicadores cinematográficos e identificar comportamentos relevantes. Popularidade é indicador da TMDB, não audiência nem bilheteria. Uma observação é um snapshot, não um voto individual. O timestamp representa o instante de observação.

## 02 — Evolução P1 → P2 | Estimativa: 45s

**Na tela:** dois fluxos comparativos: P1 produtor → Kafka → consumidor manual (HashMap) → Trending; P2 produtor → Kafka → Kafka Streams → quatro situações. Rodapé: evento original + três novos; DSL stateless/stateful; Allen.

**Explicar:** preservamos o domínio, Java, Kafka e a regra original. Substituímos o processamento manual por topologias com estado nativo, janelas e correlação. Não afirmar que P1 não era orientado a eventos. Referência: enunciado p.2.

## 03 — Arquitetura | Estimativa: 1min30

**Na tela:** diagrama lógico abaixo. Mostrar os modos como alternativas isoladas, não como produtores do mesmo tópico. Uma implementação Streams, uma instância por ambiente. Dashboard recebe observações e resultados; não recalcula CEP.

```mermaid
flowchart LR
 P[TMDB ou simulador] --> I[(Eventos primitivos)]
 I --> V[Validação]
 subgraph KS[Kafka Streams]
 V --> A[Aggregate sem janela]
 V --> H[Hopping 24h / 6h]
 V --> T[Tumbling 24h]
 A --> S1[S01]
 H --> S2[S02]
 H --> J5[Join + Overlaps]
 T --> J3[Join + Before]
 J5 --> S5[S05]
 J3 --> S3[S03]
 end
 S1 --> O[(Eventos compostos)]
 S2 --> O
 S5 --> O
 S3 --> O
 I --> D[Dashboard]
 O --> D
```

**Explicar:** chave movieId agrupa observações do mesmo filme; três brokers, três partições, RF3; dois tópicos de negócio por ambiente; stores locais e changelogs internos. Real: movie-events/movie-derived-events; sim: prefixo sim. IDs, grupos e volumes separados. Três ramificações lógicas não significam três aplicações; Topology.describe possui três subtopologias físicas por causa dos repartitions dos joins. Não confundir os dois conceitos. Não detalhar os 13 tópicos internos na tela.

## 04 — S01 Movie Trending | Estimativa: 1min30

**Na tela:** pelo menos 2 de 3: ΔP ≥5, ΔV ≥100, ΔR ≥0,5. Exemplo P20→25, V100→200, R7,7→8,2. Fluxo:

```mermaid
flowchart LR
 I[KStream validado] --> G[groupByKey] --> A[aggregate / KTable] --> T[toStream] --> F[filter] --> M[mapValues] --> O[MOVIE_TRENDING]
 A --- S[(TrendState)]
```

**Explicar:** aggregate mantém anterior, atual e confirmação; primeira observação inicializa; toda observação nova válida atualiza a base mesmo sem alerta; timestamp igual ou anterior não altera a base nem reemite. toStream expõe transições, filter seleciona confirmadas, mapValues constrói evidências. Aggregate em vez de reduce porque estado tem tipo diferente da entrada. Sem janela porque regra é entre observações consecutivas. Cache desativado para não fundir confirmações. BigDecimal evita erro no limite decimal. Uma emissão lógica por par positivo, não por episódio. peek/to omitidos no desenho por legibilidade; são log e publicação. Referências: parte 2 pp.23,27,34–35; relatório 08 §4.1.

## 05 — S02 Popularity Surge | Estimativa: 1min30

**Na tela:** ΔP ≥20 E crescimento ≥50% E P final ≥40; base positiva; ≥12 instantes distintos e cobertura ≥6h. Exemplo P40→85 (+45; +112,5%), 48 observações. Linha temporal com janelas de 24h iniciando 00h,06h,12h,18h UTC; avanço 6h, grace 1h. Uma observação pertence a quatro janelas.

```mermaid
flowchart LR
 I[KStream] --> G[groupByKey] --> W[windowedBy Hopping] --> A[aggregate] --> S[suppress] --> T[toStream] --> B[mapValues: limites] --> K[selectKey movieId] --> F[filter surge] --> M[mapValues] --> O[POPULARITY_SURGE]
 A --- ST[(WindowSummary)]
 F --> J[Entrada A da S05]
```

**Explicar:** aggregate guarda extremos por event-time e instantes distintos; count sozinho não basta. Hopping reduz o efeito das fronteiras temporais, mas não garante capturar integralmente qualquer crescimento (slide 08 não deve afirmar o contrário). Suppress espera resultado final; fechamento depende do stream-time alcançar fim+1h, não do relógio de parede. Janela nominal e intervalo observado são diferentes. mapValues preserva limites antes de selectKey retirar a chave Windowed. Filtro aplica critérios. Um resultado lógico por janela fechada positiva; janelas sobrepostas podem representar o mesmo fenômeno. 6h reduz multiplicidade frente a 1h, com menor resolução. Retenção 48h não é grace. Referências: parte 3 pp.2,4–6; relatório 08 §4.2.

## 06 — S03 Movie Resurgence | Estimativa: 1min30

**Na tela:** A queda ≥20 e ≥30%; B crescimento ≥20 e ≥30%; base positiva em ambos, ≥12 instantes e ≥6h em cada; B final ≥40; recuperação ≥50%; fim de B até 7 dias após fim de A. Exemplo A 100→40 (06/01), B 41→85 (09/01); recuperação (85−40)/(100−40)=75%. Linha temporal A separado de B, rotulada Before: A.fim < B.início.

```mermaid
flowchart LR
 I[KStream] --> W[groupByKey + Tumbling 24h] --> A[aggregate] --> S[suppress] --> T[toStream + mapValues + selectKey]
 T --> D[filter queda]
 T --> G[filter crescimento]
 D --> J[Inner Join ±7d]
 G --> J
 J --> F[filter Before + recuperação] --> M[mapValues] --> O[MOVIE_RESURGENCE]
```

**Explicar:** Tumbling separa dias sem sobreposição; grace 1h. Join exige mesmo movieId e proximidade entre fins observados; não garante ordem. Repartition dos dois lados após selectKey assegura co-particionamento. Allen Before estrito e filtros adicionais confirmam o par; Meets não serve. Join grace 26h acomoda atrasos dos resumos fechados, escolha de engenharia testada nos cenários, não garantia universal. Recuperação usa a perda original como denominador. Não exige que seja a primeira recuperação nem a última queda. Referências: CEP pp.15–16; parte 3 pp.7–9,22–25; relatório 08 §4.4.

## 07 — S05 Movie Reception Divergence | Estimativa: 1min30

**Na tela:** A = critérios S02; B = ΔR ≤−0,5 E ΔV ≥100, com ≥12 instantes distintos e ≥6h de cobertura (explícito no slide 12). Exemplo A 05/01 12h–06/01 11h30, P40→62,02; B 06/01 00h–23h30, R8,1→7,56 e V1000→1122. Linha temporal com sobreposição 06/01 00h–11h30; A.início < B.início < A.fim < B.fim.

```mermaid
flowchart LR
 H[Resumo Hopping compartilhado S02] --> A[filter surge]
 H --> B[filter queda de nota]
 A --> J[Inner Join ±24h]
 B --> J
 J --> F[filter Allen Overlaps] --> M[mapValues] --> O[MOVIE_RECEPTION_DIVERGENCE]
 A --> S2[Saída S02]
```

**Explicar:** reutiliza agregação, não consome eventos S02 publicados. Hopping permite intervalos sobrepostos; Tumbling não permitiria Overlaps entre janelas distintas do mesmo esquema. Join usa mesmo filme e distância entre fins; grace 26h; repartition em ambos os lados. Allen compara extremos observados, rejeita Equals, Meets, During e Overlapped-by. Um evento lógico por par; não prova causalidade, nem simultaneidade de cada mudança. Referências: CEP pp.16–18; parte 3 pp.4–6,22–25; relatório 08 §4.3.

## 08 — Validação e resultados | Estimativa: 1min

**Na tela (slide 14):** 35 testes JUnit, 12 de topologia (incluídos nos 35); 5 filmes, 1.225 observações, 24 eventos: S01=1, S02=11, S03=1, S05=11; controle=0. Reinício abrupto: 9 antes +15 depois, sem duplicatas observadas. **Slide 15:** início e cadência da coleta real e bloco “Resultados pendentes” para preencher a partir do documento 09.

**Explicar:** testes unitários e TopologyTestDriver validam regras e semântica temporal; Compose valida integração. Reinício demonstra continuidade no cenário testado, não prova restauração exclusiva por changelog nem exactly-once. Dados sintéticos não calibram limiares. Dados reais: coleta iniciada 01/12 19:29:34Z, 30min, cinco páginas; primeira coleta 100 registros, 93 filmes distintos, zero compostos. Não usar primeira coleta como resultado final. Não misturar números dos dois modos. Se experimento inconclusivo, declarar isso. Fonte: relatório 08 §6 e relato inicial do experimento.

## 09 — Demonstração | Estimativa: 3min

**Na tela:** instrução curta “Simulação determinística — mesmas topologias”; abrir dashboard sim :8080. Preparar reset e build antes da apresentação; iniciar simulador com ambiente pronto. Mostrar indicador SIMULADO, S01 e depois S02/S05, S03 no final, evidências e controle neutro. Reservar tempo para abrir um evento de cada tipo. Não executar build durante a demonstração. Se falhar, usar a captura previamente verificada (slide de apoio 24), identificada como registro de execução anterior. Não alegar execução ao vivo se usar fallback.

## 10 — Conclusão e limitações | Estimativa: 45s

**Na tela:** regra original + três situações; operações stateless/stateful; duas relações Allen; visualização web. Limites: multiplicidade de janelas/pares, at-least-once, cobertura variável do Discover, limiares não calibrados. Fechar com a distinção entre validação lógica e validação de mercado. Não afirmar que o experimento real demonstrou as quatro situações sem evidência.

## 11 — Do protótipo acadêmico ao produto em produção | Estimativa: 1min15

**Na tela:** quatro eixos, com pares problema → evolução:

- Confiabilidade: at-least-once → avaliar exactly-once v2 no Kafka e idempotência ponta a ponta; recuperação testada → testes de perda de estado, falhas de brokers e recuperação.
- Qualidade analítica: limiares hipotéticos → calibração histórica; múltiplas janelas/pares → consolidação de episódios; Discover variável → catálogo e política de cobertura.
- Operação: uma instância → dimensionamento por partições, testes de carga e observabilidade; logs básicos → métricas, alertas e tratamento de registros inválidos conforme requisitos.
- Produto e segurança: projeção em memória → armazenamento persistente se necessário; configuração local → gestão de segredos, autenticação e autorização.

**Explicar:** são propostas condicionais, não funcionalidades entregues. Exactly-once do Kafka não garante efeitos externos exatamente uma vez; consolidar episódios muda a semântica de negócio e exige especificação. Não sugerir banco externo como substituto obrigatório dos stores. Priorizar qualidade dos dados e requisitos antes de adicionar infraestrutura. Encerrar: o protótipo prioriza demonstrar CEP de forma defensável, com caminho de evolução explícito.

## Checklist de produção visual

- Referência total de planejamento: 15min. Estimativas da revisão 2: 10+35 (contexto), 40, 85, 40+50 (S01), 30+35+45 (S02), 40+50 (S03), 40+45 (S05), 45+20 (validação e dados reais), 180 (demo), 40, 60 segundos ≈ 14min50s. Redistribuir livremente as estimativas conforme a necessidade de explicação, sem suprimir conteúdo relevante.
- Diagramas devem preservar ordem e ramificações reais; setas legíveis; indicar operações agrupadas e detalhes omitidos (peek, to e repartition) na legenda ou notas.
- Slides 05–13: comportamento e exemplo em um slide, topologia e justificativas principais em outro; não colocar todo o roteiro oral na tela.
- Não inventar integrantes, resultados, screenshots ou referências. Inserir identificação real e dados finais do documento 09 quando disponíveis.
- Conferir com relatório 08 e código antes de exportar. Ensaiar para verificar clareza, fluidez e completude; medir a duração apenas como diagnóstico. Se necessário, eliminar redundâncias e informações periféricas, preservando todas as explicações técnicas relevantes, incluindo Allen, estado, janelas e joins.
- Este documento é especificação, não apresentação pronta. Roteiro detalhado e guia de estudo serão documentos 11 e 12.
