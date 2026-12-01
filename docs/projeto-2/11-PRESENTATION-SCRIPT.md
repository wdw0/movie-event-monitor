# 11 — Roteiro de apresentação

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos | Versão revisada, 01/12/2026 (revisão 2: slides simplificados, 18 principais + 6 de apoio)

## Como utilizar

Roteiro oral alinhado ao documento 10, com 15 minutos como referência de planejamento informada pela professora. Priorizar correção conceitual e técnica, completude das informações relevantes, clareza e objetividade. As estimativas não são limites individuais nem metas rígidas de ensaio. Não omitir conteúdo relevante nem acelerar artificialmente a fala para cumprir uma estimativa. Buscar proximidade com o tempo informado eliminando redundâncias; não presumir tolerância formal para excedê-lo. Se a duração necessária for significativamente maior, consultar a professora. As falas são sugestões, não texto obrigatório para memorização. Os blocos de domínio técnico são material de preparação: não precisam ser lidos literalmente, mas seus pontos relevantes devem ser incorporados à explicação oral sempre que necessários à compreensão e à defesa. As estimativas incluem transições e podem ser redistribuídas. A divisão entre integrantes fica a cargo do grupo; não presumimos nomes nem quantidade de apresentadores. Todos devem dominar as quatro situações.

Base: `10-SLIDE-SPECIFICATION.md`, `08-IMPLEMENTATION-REPORT.md` (§§3–7 e apêndice A), enunciado e referências de aula indicadas no documento 10. Os resultados de execução são os registrados no relatório 08, não novos testes realizados na elaboração deste roteiro. O documento 09 deverá atualizar somente o trecho experimental após a coleta real.

As seções abaixo mantêm a numeração do documento 10; a coluna "Slides" indica os slides correspondentes na apresentação revisada. Marcadores **[slide N]** dentro das falas indicam onde avançar.

| Seção | Slides | Estimativa orientativa |
|---|---|---:|
| 01 Contexto | 01–02 | 45s |
| 02 Evolução | 03 | 40s |
| 03 Arquitetura | 04 | 85s |
| 04 S01 | 05–06 | 90s |
| 05 S02 | 07–09 | 110s |
| 06 S03 | 10–11 | 90s |
| 07 S05 | 12–13 | 85s |
| 08 Validação | 14–15 | 65s |
| 09 Demonstração | 16 | 180s |
| 10 Conclusão | 17 | 40s |
| 11 Produção | 18 | 60s |
| **Total de referência** | | **≈15min** |

Slides 19–24 são de apoio à defesa e só entram se houver perguntas.

## 01 — Contexto e objetivo (slides 01–02; estimativa: 45s)

**Fala principal:**

“Nosso projeto é o Movie Event Monitor, um sistema orientado a eventos para monitorar indicadores de filmes. A fonte real é a TMDB, da qual coletamos periodicamente popularidade, avaliação média e quantidade de votos. Cada observação representa um retrato desses indicadores em determinado instante, e não uma ação individual de um usuário. A partir dessas observações, que são nossos eventos primitivos, queremos detectar situações de interesse mais complexas. Popularidade é um indicador da própria TMDB, não uma medida direta de audiência ou bilheteria.”

**Transição:** “Para isso, evoluímos o processamento que havíamos construído no Projeto 1.”

**Domínio técnico:** evento primitivo é a unidade de entrada do nosso modelo; composto é uma situação inferida de observações relacionadas. Timestamp representa a observação, não o momento em que o público votou. CEP não é previsão de mercado. Referência: Aula 5, CEP.

## 02 — Evolução do Projeto 1 para o Projeto 2 (slide 03; estimativa: 40s)

**Fala principal:**

“No primeiro projeto, já tínhamos um produtor, Kafka e um consumidor que comparava observações consecutivas usando um mapa em memória. Preservamos o domínio, a infraestrutura e a regra de Trending. A mudança principal foi substituir esse processamento manual por Kafka Streams. Além de implementar o evento original, criamos outras três situações de interesse. Usamos operações sem estado e com estado, janelas temporais e joins, e aplicamos duas relações da álgebra de Allen. Assim, atendemos ao núcleo do enunciado sem introduzir tecnologias desnecessárias.”

**Transição:** “Vamos observar como essas decisões aparecem na arquitetura.”

**Domínio técnico:** P1 já era orientado a eventos. Kafka Streams é uma biblioteca de processamento, não outro broker. Estado nativo evita manter manualmente um HashMap volátil. Requisitos: enunciado p.2; não afirmar que a API `map` foi usada se o código usa `mapValues` e `selectKey`.

## 03 — Arquitetura (slide 04; estimativa: 85s)

**Fala principal:**

“Começando pela esquerda, temos dois modos de execução: o produtor real, que consulta a TMDB, e o simulador, que gera observações determinísticas. Ambos usam o mesmo contrato de entrada e a mesma implementação de processamento, mas seus tópicos, identificadores de aplicação e estados são separados.

Cada observação tem o identificador do filme como chave. Isso permite agrupar e correlacionar informações do mesmo filme. Mantivemos os três brokers, com três partições e fator de replicação três nos tópicos de negócio.

Na aplicação Kafka Streams, primeiro validamos os registros. Depois temos três ramificações lógicas: uma agregação sem janela para Trending, uma Hopping compartilhada por S02 e S05 e uma Tumbling para S03. Os operadores que precisam de memória utilizam State Stores, com changelogs internos para recuperação. Os joins também utilizam tópicos internos de repartição.

Os eventos confirmados são publicados no tópico de saída. O dashboard consome tanto as observações quanto os resultados; ele não executa novamente as regras CEP. Essa separação centraliza a lógica de negócio.”

**Transição:** “A primeira ramificação preserva a regra original.”

**Domínio técnico:** KStream representa registros do fluxo; KTable representa atualizações de estado por chave. `movieId` favorece particionamento consistente, mas após mudar a chave os joins precisam garantir co-particionamento. Três ramificações lógicas não são três aplicações nem equivalem necessariamente às subtopologias físicas. Stores locais e changelogs são complementares. Referências: Aula 6 parte 1 pp.18,34–36; parte 2 pp.23,27,34–35.

## 04 — S01 Movie Trending (slides 05–06; estimativa: 90s)

**Fala principal:**

“A primeira situação compara duas observações consecutivas do mesmo filme. Confirmamos Trending quando pelo menos dois dos três indicadores crescem nos limites definidos: cinco pontos de popularidade, cem votos ou meio ponto de avaliação. Neste exemplo, os três critérios são atingidos.

**[slide 06]** Na topologia, `groupByKey` organiza o fluxo por filme. `aggregate` mantém a observação anterior, a atual e o resultado da comparação. Escolhemos aggregate porque o estado tem estrutura diferente da entrada. A primeira observação apenas inicializa o estado; as próximas observações válidas atualizam a base, mesmo quando não há confirmação. Observações repetidas ou mais antigas não alteram essa base.

O resultado agregado é uma KTable. Com `toStream`, obtemos suas atualizações; `filter` mantém as transições confirmadas e `mapValues` constrói o evento composto com as evidências. Não usamos janela porque a regra original depende de observações consecutivas, e não de uma duração fixa. O estado é persistente e o cache foi desativado para não fundir confirmações consecutivas.”

**Transição:** “Essa regra observa mudanças entre dois pontos. A segunda situação observa uma evolução mais longa.”

**Domínio técnico:** `aggregate` é stateful; `filter` e `mapValues` são stateless. `reduce` exigiria resultado do mesmo tipo dos valores de entrada. `toStream` não converte uma tabela inteira em snapshot: expõe atualizações. BigDecimal evita erro de ponto flutuante em limites como 7,7→8,2. Uma emissão lógica por par positivo; at-least-once pode repetir registros. Sem janela não significa sem estado. A frequência de coleta afeta a sensibilidade. Fonte: relatório 08 §4.1.

## 05 — S02 Popularity Surge (slides 07–09; estimativa: 110s)

**Fala principal:**

“Agora queremos identificar um crescimento intenso de popularidade. Exigimos aumento de pelo menos vinte pontos e cinquenta por cento, com popularidade final de pelo menos quarenta. A base deve ser positiva, e precisamos de doze observações distintas e cobertura mínima de seis horas. No exemplo, a popularidade passa de quarenta para oitenta e cinco, um crescimento de cento e doze vírgula cinco por cento.

**[slide 08]** Utilizamos Hopping Windows de vinte e quatro horas, com avanço de seis horas. Como as janelas se sobrepõem, reduzimos o efeito das fronteiras temporais: um crescimento que cruza a divisão entre dias pode ficar contido em outra janela. Isso não garante capturar integralmente qualquer crescimento. Uma observação pode participar de quatro janelas, e cada janela positiva gera um resultado.

**[slide 09]** Depois do agrupamento, `windowedBy` define as janelas e `aggregate` mantém a primeira e a última observação pelo tempo do evento, além dos instantes distintos. `suppress` evita emitir resultados preliminares. A janela fecha quando o stream-time alcança seu fim mais uma hora de grace; não basta esperar uma hora no relógio.

Após `toStream`, preservamos os limites da janela no valor e recuperamos a chave do filme com `selectKey`. O filtro aplica os critérios e `mapValues` gera a saída. O mesmo filtro também alimenta o lado A da S05.”

**Transição:** “Além de detectar crescimento, podemos correlacioná-lo com outro comportamento.”

**Domínio técnico:** event-time é o timestamp da observação; stream-time avança com os timestamps processados pela tarefa, não pelo relógio global. Grace permite atraso dentro do limite da janela; retenção 48h é outra configuração. Janela nominal [início,fim) não é o intervalo efetivamente observado. 12 observações a cada 30min cobrem 5h30, portanto normalmente são necessárias pelo menos 13 para alcançar 6h. `count` não guarda extremos. Avanço 6h reduz multiplicidade comparado a 1h no cenário avaliado, mas reduz resolução. Cada janela positiva produz um resultado lógico, não um episódio único. Fonte: parte 3 pp.2,4–6; relatório 08 §4.2.

## 06 — S03 Movie Resurgence (slides 10–11; estimativa: 90s)

**Fala principal:**

“A terceira situação identifica uma queda relevante seguida de recuperação. A queda precisa atingir vinte pontos e trinta por cento; o crescimento posterior também precisa atingir vinte pontos e trinta por cento. Cada intervalo precisa de dados suficientes e base positiva. Neste exemplo, o filme cai de cem para quarenta e depois cresce de quarenta e um para oitenta e cinco. Recuperou quarenta e cinco dos sessenta pontos perdidos, ou setenta e cinco por cento.

**[slide 11]** Usamos Tumbling Windows de vinte e quatro horas, sem sobreposição, porque queremos separar comportamentos em dias distintos. Agrupamos, agregamos e esperamos o fechamento das janelas. Dois filtros classificam os resumos em quedas e crescimentos.

O Stream-Stream Inner Join combina candidatos do mesmo filme cujos fins observados estão a até sete dias. O join sozinho não garante a ordem temporal. Por isso aplicamos Allen Before: o fim observado da queda deve ser estritamente anterior ao início observado do crescimento. O mesmo filtro confere a popularidade final de quarenta e a recuperação de pelo menos metade da perda original. Antes do join, os dois lados são reparticionados pela chave do filme. O par confirmado é convertido em evento composto por `mapValues`.”

**Transição:** “Na próxima situação, em vez de intervalos separados, queremos uma sobreposição específica.”

**Domínio técnico:** suficiência em A e B: ≥12 instantes e ≥6h. Before não aceita igualdade (Meets). O horizonte é entre fins observados, não entre início de A e fim de B. Join simétrico ±7d, grace 26h para acomodar atrasos dos resumos; filtro exige ordem e horizonte de negócio. Repartition nos dois lados após selectKey; join stores guardam candidatos. Não se exige recuperação integral, primeira recuperação ou queda mais recente. Tumbling pode perder comportamentos que cruzam fronteiras. Fonte: CEP pp.15–16; parte 3 pp.7–9,22–25; relatório 08 §4.4.

## 07 — S05 Movie Reception Divergence (slides 12–13; estimativa: 85s)

**Fala principal:**

“A quarta situação identifica divergência entre popularidade e avaliação. O comportamento A segue os critérios da S02. O comportamento B exige queda de pelo menos meio ponto na avaliação e aumento líquido de cem votos, também com pelo menos doze observações distintas e seis horas de cobertura. Os intervalos precisam satisfazer Allen Overlaps: A começa antes de B, termina depois do início de B e antes do fim de B, usando os instantes realmente observados, e não apenas as fronteiras das janelas.

No exemplo, a popularidade cresce de quarenta para sessenta e dois vírgula zero dois, enquanto o outro intervalo apresenta queda de oito vírgula um para sete vírgula cinquenta e seis e aumento de cento e vinte e dois votos. Detectamos uma divergência entre indicadores, mas não afirmamos que um comportamento causou o outro.

**[slide 13]** Reaproveitamos os resumos da mesma agregação Hopping. Não precisamos de outra agregação nem consumir novamente o evento S02 publicado. Dois filtros classificam os resumos e o Inner Join correlaciona candidatos do mesmo filme com fins a até vinte e quatro horas. Depois o filtro de Allen exige Overlaps estrito e `mapValues` monta o evento com as evidências dos dois intervalos. Um evento é gerado por par válido; janelas sobrepostas podem gerar vários pares para o mesmo fenômeno.”

**Transição:** “Com essas quatro situações implementadas, passamos à validação.”

**Domínio técnico:** Hopping permite sobreposição entre janelas distintas; Tumbling alinhada não permite essa relação entre seus intervalos observados. Join simétrico ±24h, grace 26h; mesmo filme, não apenas proximidade temporal. Allen estrito: A.início < B.início < A.fim < B.fim. Equals, Meets, During e Overlapped-by não satisfazem a regra. O join mantém estado nos dois lados. Um resultado por par, não por episódio; não prova que as mudanças individuais ocorreram simultaneamente. Popularidade não mede pessoas olhando. Fonte: CEP pp.16–18; parte 3 pp.4–6,22–25; relatório 08 §4.3.

## 08 — Validação e resultados (slides 14–15; estimativa: 65s)

**Fala principal — parte fixa:**

“Executamos trinta e cinco testes automatizados, incluindo doze testes da topologia com TopologyTestDriver. Verificamos limites, duplicatas, atrasos, fechamento de janelas e relações temporais. Na execução integrada com Kafka, cinco filmes sintéticos produziram mil duzentas e vinte e cinco observações e vinte e quatro eventos compostos, distribuídos entre as quatro situações. O filme de controle não gerou eventos. Também verificamos continuidade após reiniciar a aplicação. Esses testes validam o comportamento nos cenários exercitados.”

**Trecho reservado para resultados reais [slide 15]:** substituir pelo resultado efetivo do documento 09. Informar duração, quantidade de observações válidas/distintas, uma descoberta sobre variação dos indicadores e número de detecções. Se não houver resultado consolidado: “Também iniciamos um experimento com dados reais, coletados a cada trinta minutos. A análise ainda está em andamento; não usamos essa coleta para afirmar que os limiares estão calibrados.”

**Transição:** “Vamos demonstrar o processamento em execução.”

**Domínio técnico:** 35 inclui os 12, não somar. Distribuição 1/11/1/11 (S01/S02/S03/S05). 24 registros não significam 24 fenômenos independentes. Reinício 9+15 com volume persistente não isola a restauração por changelog; não comprova exactly-once. TestDriver não substitui teste de cluster. Uma janela positiva do simulador ficou aberta ao final por falta de avanço temporal; não afirmar que todas as janelas fecharam. Não confundir registros brutos e observações únicas. Fonte: relatório 08 §6 e documento 09 quando disponível.

## 09 — Demonstração prática (slide 16; estimativa: 180s)

**Preparação antes da apresentação:** conferir reset sim completo, imagens construídas, brokers saudáveis, dashboard :8080, tópicos isolados. Não resetar o ambiente real. Ensaiar a sequência com o mesmo computador e versão do código. Confirmar o comando exato de inicialização do simulador com o Compose efetivo. Deixar capturas de uma execução verificada disponíveis. Não depender da TMDB ou da internet durante a demonstração.

| Etapa | Ação | Fala sugerida |
|---|---|---|
| 1 | Abrir dashboard sim e iniciar simulador preparado | “Estamos no modo simulado. O produtor envia apenas observações primitivas; a mesma aplicação Streams calcula os resultados.” |
| 2 | Mostrar observações e primeiro Trending | “Aqui estão os indicadores recebidos. Nesta confirmação podemos conferir os valores anterior e atual e os critérios atingidos.” |
| 3 | Mostrar S02 e S05 | “Os resultados aparecem após o fechamento das janelas. Na divergência, temos evidências de dois intervalos e da sobreposição.” |
| 4 | Abrir S03 e conferir recuperação | “A queda e o crescimento pertencem ao mesmo filme, estão ordenados por Before e satisfazem a recuperação exigida.” |
| 5 | Mostrar totais e filme neutro | “Esperamos 24 eventos: um Trending, onze Surge, um Resurgence e onze Divergence. O controle não produz alertas. Janelas e pares podem representar um mesmo comportamento.” |
| 6 | Encerrar e voltar aos slides | “O dashboard apenas apresenta os resultados publicados pelo processamento CEP.” |

A simulação registrada levou aproximadamente um minuto; a sequência acima é um plano de interação, sem prazos obrigatórios por etapa e sem garantia de instante de chegada. Reservar o tempo necessário para explicar as evidências das quatro situações com clareza. Se eventos chegarem antes, abrir as evidências na ordem didática. Se atrasarem, não esperar indefinidamente: usar a captura verificada do slide de apoio 24, dizendo explicitamente que são de uma execução anterior. Se o total divergir, informar o observado e não inventar uma explicação. Não depurar ao vivo nem executar build. Priorizar um exemplo por tipo em vez de navegar por todos os eventos.

**Transição:** “A demonstração confirma o funcionamento no cenário controlado; precisamos distinguir isso das limitações do sistema.”

## 10 — Conclusão e limitações (slide 17; estimativa: 40s)

**Fala principal:**

“Concluímos a migração do evento original e implementamos outras três situações de interesse. Utilizamos operações stateless e stateful, janelas temporais, joins e duas relações de Allen, com visualização web dos resultados. A solução mantém limitações intencionais: janelas sobrepostas podem gerar múltiplas confirmações, a entrega é at-least-once e o conjunto de filmes do Discover pode variar. Além disso, nossos limiares são hipóteses de negócio, não valores calibrados para o mercado. A validação sintética demonstra a lógica implementada; a observação real complementa essa avaliação.”

**Transição:** “Se esse protótipo evoluísse para um produto, essas limitações orientariam as próximas decisões.”

**Domínio técnico:** não tratar ausência de detecções reais como falha automática. Não afirmar representatividade de mercado. S03 tem horizonte de até sete dias, maior que a coleta inicial de 48h. Fonte: relatório 08 §§4–6 e documento 09 quando disponível.

## 11 — Evolução para produção (slide 18; estimativa: 60s)

**Fala principal:**

“Em produção, começaríamos pelos requisitos de confiabilidade e qualidade dos dados. Avaliaríamos exactly-once no processamento Kafka e idempotência nos consumidores, porque a garantia do Kafka não resolve automaticamente efeitos externos. Também ampliaríamos os testes de falhas, inclusive perda do estado local.

Na parte analítica, utilizaríamos dados históricos para calibrar limiares e definiríamos uma política de cobertura do catálogo. Se o produto exigisse um alerta por comportamento, precisaríamos especificar como consolidar janelas e pares em episódios.

Na operação, dimensionaríamos partições e instâncias com testes de carga, métricas e alertas. Poderíamos persistir a projeção do dashboard conforme os requisitos de consulta e disponibilidade. A gestão de segredos e o controle de acesso também seriam necessários conforme o ambiente de implantação.

Essas são evoluções possíveis, não funcionalidades que implementamos. Neste trabalho priorizamos uma arquitetura simples, capaz de demonstrar os conceitos de processamento de eventos complexos com decisões que conseguimos justificar.”

**Domínio técnico:** exactly-once v2 cobre o escopo transacional Kafka, não uma API externa arbitrária. Aumentar instâncias não garante ganho linear: partições, distribuição de chaves e gargalos importam. Banco externo não substitui obrigatoriamente stores nativos. DLQ depende de política de tratamento, retenção e reprocessamento. Episódios alteram a semântica de negócio, não apenas a interface. Não prometer robustez sem testes. Essas propostas são condicionais e não alteram o escopo entregue.

## Ensaio e divisão de responsabilidades

- Cada integrante deve conseguir desenhar o fluxo geral e explicar uma topologia que não seja a sua. Distribuir falas por blocos coerentes, com transições ensaiadas.
- Em cada topologia, apontar primeiro a regra, depois seguir as setas na ordem real. Explicar por que há estado, qual a estratégia temporal e o que confirma a saída.
- Fazer um ensaio técnico focado na clareza, na completude e no domínio coletivo. Medir a duração, se útil, apenas para diagnóstico e planejamento de transições. Os 15min informados pela professora continuam sendo a referência; não há meta rígida de 14min–14min30s.
- Se a duração ficar elevada, eliminar repetições, informações periféricas e exemplos redundantes. Preservar as justificativas técnicas relevantes, inclusive de infraestrutura, cache e retenção quando necessárias à compreensão, além da distinção entre join e Allen, fechamento de janelas e estado. Não cortar fundamentos apenas para cumprir o cronômetro.
- Se houver pergunta durante a fala, responder objetivamente e retomar pelo próximo operador. Não improvisar resultados nem garantias. Se necessário, reconhecer que o cenário não foi testado.
- Conferir o documento 09 antes de fechar o slide 08 e ensaiar a fala atualizada. O documento 12 aprofundará teoria, alternativas e perguntas de defesa.

## Checklist final

- [ ] Identificação dos integrantes e divisão de falas preenchidas.
- [ ] Diagramas finais conferidos com `MovieStreamsTopology.java` e relatório 08.
- [ ] Todos explicam KStream/KTable, estado, janelas, grace, Suppress, joins e Allen.
- [ ] Resultados reais inseridos sem extrapolações, ou pendência declarada.
- [ ] Reset sim e demonstração ensaiados; capturas de contingência verificadas.
- [ ] Clareza, completude e duração avaliadas no ensaio, sem cortes de conteúdo relevante; nenhuma promessa de funcionalidade futura como entregue.
