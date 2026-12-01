# Relatório breve — produção dos slides

01/12/2026, revisão 2 (simplificação visual). Base: documentos 10 (especificação), 11 (roteiro) e 12 (guia de estudo), relatório 08 e o código em `src/main/java/br/ufes/moviemonitor/streams/`.

## O que mudou na revisão 2

A primeira versão funcionava como documentação técnica ilustrada: regra, exemplo, topologia, justificativas e linha do tempo na mesma tela. A revisão reorganiza o conteúdo para servir de guia à fala.

- **Uma ideia por slide.** Cada situação de interesse foi dividida em um slide de comportamento e um de implementação.
  - O de comportamento traz a motivação, os critérios e o exemplo.
  - O de implementação traz a topologia e as decisões técnicas.
  - A S02 ganhou um slide só para explicar a janela Hopping, que também é a base da S05.
  - Resultado: de 11 para **18 slides principais**, mais **6 de apoio**.
- **Frases curtas e completas** no lugar de rótulos, chips e cartões, para o apresentador lembrar o que explicar. Corpo de texto com 19–24 pt (antes 11–14 pt); diagramas com 14–17 pt (antes 9–12 pt).
- **Elementos removidos dos slides principais:**
  - Na S01, a tabela do exemplo virou três linhas de texto.
  - Nas S01, S02, S03 e S05, as fileiras de critérios em chips viraram frases.
  - Os cartões de justificativa viraram frases sob o diagrama.
  - Na validação, o gráfico de barras virou uma linha com a distribuição.
  - Os rótulos de tipo dentro de cada caixa de operador saíram, e a faixa decorativa da conclusão também.
- **Diagramas maiores e com menos elementos.** As topologias ocupam a largura do slide e são lidas da esquerda para a direita, com quebra de linha explícita no lugar da serpentina.
  - A diferença entre operadores sem estado e com estado é indicada pela cor e por uma **legenda em texto** em cada topologia.
  - Também estão na legenda as janelas, a verificação de Allen e o evento composto.
- **`mapValues` incorporado ao diagrama da S05**, entre o filter Allen e a saída.
- **Dados reais em slide próprio (15).** O bloco âmbar "RESULTADOS PENDENTES" ficou separado da validação sintética, para não competir com ela.
- **Captura do dashboard movida para o apoio (slide 24, "Plano B").** O slide da demonstração ficou só com os 5 passos.

## Ajustes pontuais após a aprovação (estrutura congelada)

A organização com 18 slides principais e 6 de apoio foi aprovada. Ela fica congelada até a incorporação dos resultados experimentais. Depois da aprovação foram feitos só dois ajustes:

- **Slide 8:** saiu a afirmação de que um crescimento que atravessa a meia-noite "cabe inteiro em alguma janela". O slide agora diz: "A sobreposição reduz o efeito das fronteiras, mas não garante capturar inteiro qualquer crescimento". A nota do slide e a fala do documento 11 foram alinhadas; o documento 10 já registrava essa ressalva e agora a reforça.
- **Slide 12:** ficou explícito que o comportamento B também exige 12 instantes distintos e 6h de cobertura, como em `CepRules.isRatingDecline`. A nota do slide e a fala do documento 11 dizem o mesmo, e o documento 10 aponta isso no slide 12.

## Decisões visuais mantidas

- **Formato e fonte:** 16:9 widescreen, fonte Calibri (Carlito no PDF gerado pelo container, com as mesmas métricas).
- **Cores com significado** (documento 10), usadas só nos diagramas:
  - azul: operadores sem estado;
  - laranja: janelas e operadores com estado;
  - violeta: verificação de Allen;
  - verde: eventos compostos;
  - âmbar: o que está pendente.
- **Diagramas fiéis a `MovieStreamsTopology.java`:**
  - os operadores seguem a ordem real;
  - o `filter surge` alimenta a saída S02 e o lado A da S05;
  - os repartitions dos joins são citados no slide da S03 e nas notas da S05;
  - `peek` (log) e `to` (publicação) ficam fora do desenho, como indicado nas notas.
- **Exemplos:** só os números sintéticos do relatório 08 §7, identificados como simulados.
- **Notas do apresentador:** a fala do documento 11, dividida pelos slides, com transições e pontos de domínio técnico.

## Três níveis de aprofundamento

1. **Slides principais (1–18):** o necessário para explicar o projeto. Mantêm as quatro situações, as regras aprovadas, as janelas, o estado, a distinção Join × Allen, o compartilhamento da Hopping, a validação, os dados reais pendentes, a demonstração, a conclusão e a evolução para produção.
2. **Slides de apoio (19–24):**
   - operadores;
   - tempo, grace e Suppress;
   - Join × relações de Allen;
   - topologia física e State Stores;
   - por que 24 eventos;
   - plano B da demonstração.
3. **Notas do apresentador e documento 12:** fundamentação completa.

O que saiu da tela foi para as notas. Exemplos: cache desativado, BigDecimal, grace de 26h do join, 12 × 13 observações, multiplicidade com avanço de 1h e itens adicionais da evolução para produção.

## Correções de precisão documental

| Onde | Antes | Agora |
|---|---|---|
| Relatório 08 §1 | "Recuperação de estado comprovada" | Continuidade verificada no cenário testado, com o volume local mantido; não isola a restauração por changelog nem comprova exactly-once. |
| Relatório 08 §3 (conceitos) | "Cada store fica em disco local (RocksDB)… foi o que aconteceu no teste com SIGKILL" | Stores do `aggregate` e dos joins persistentes (RocksDB, padrão); buffer do `suppress` em memória; todos com changelog. O teste não isola a restauração por changelog. |
| Relatório 08 §4.2 | "buffer do Suppress" | "buffer do Suppress, mantido em memória" |
| Relatório 08 §6 | "os stores foram restaurados pelo changelog" | "o estado sobreviveu ao reinício"; ressalva sobre o volume mantido |
| Documento 12 §3.3 e pergunta 38 | "Estado local persistente (RocksDB)" | Distingue os stores persistentes (RocksDB) do buffer do Suppress (memória), todos com changelog |
| Documento 07 (Estado) | "RocksDB + changelog" | Mesma distinção |
| Slides 19 e 22 (apoio) | "State Stores (com changelog)" | Indicam quais stores são persistentes e quais ficam em memória (Suppress) |

As configurações conferidas no código foram `Materialized.as(...)` sem tipo de store explícito (portanto RocksDB, o padrão) e `Suppressed.untilWindowCloses(unbounded())`, cujo buffer fica em memória com changelog. Nenhuma regra, limiar ou código da aplicação foi alterado.

## Sincronização dos documentos 10 e 11

- **Documento 10:** ganhou a tabela de correspondência entre as seções e os novos slides, as diretrizes da revisão 2 e as novas estimativas (≈14min50s, referência de 15 min).
- **Documento 11:**
  - a tabela de tempos inclui a coluna de slides;
  - as falas têm marcadores **[slide N]** onde se avança;
  - os exemplos da S02, S03 e S05 foram movidos para junto da regra, porque agora aparecem no primeiro slide de cada situação. O conteúdo da fala é o mesmo; só mudou a ordem.

## Divergências que permanecem

| # | Onde | Situação |
|---|---|---|
| 1 | Documento 11, slide 16 ("iniciar o simulador preparado") | Com o Compose atual, `docker compose --profile sim up -d` já inicia o simulador. Para iniciá-lo na hora da demo: `up -d streams-sim dashboard-sim` e depois `up -d simulator`. **Essa sequência ainda não foi executada**; precisa ser ensaiada. |
| 2 | Documento 10, diagrama da S03 | Omite os repartitions; os slides e as notas os citam. |

## Situação dos slides

| Slides | Situação |
|---|---|
| 1 Título | Concluído — falta inserir os nomes dos integrantes |
| 2–13 Contexto, arquitetura e situações | Concluídos |
| 14 Validação sintética | Concluído |
| 15 Dados reais | **Pendente** — bloco "Resultados pendentes" a preencher com o documento 09 |
| 16 Demonstração | Concluído — sequência de comandos a ensaiar |
| 17 Conclusão | Concluído — revisar a última frase após o experimento real |
| 18 Produção | Concluído |
| 19–24 Apoio | Concluídos |

## Verificação

- Build no container: 24 slides, 24 com notas.
- XML do pacote bem formado e cores válidas, conferidos com um script próprio. O `validate.py` do skill não pôde ser executado nesta revisão: o sandbox bloqueia a leitura do diretório do skill.
- Revisão visual de todos os slides no PDF. Foram corrigidos:
  - o alinhamento dos títulos;
  - a sobreposição de texto na S01;
  - a largura das legendas;
  - a ordem de desenho nas linhas do tempo da S02 e da S05;
  - a largura das caixas da S05.

## Pendências

1. **Obrigatória:** inserir os nomes dos integrantes (slide 1).
2. **Obrigatória:** preencher o slide 15 e revisar o 17 com o documento 09, após as análises de 24h e 48h.
3. **Obrigatória:** ensaiar a demonstração (slide 16) no computador da apresentação.
4. **Recomendada:** cronometrar um ensaio, só como diagnóstico.
5. **Recomendada:** abrir o `.pptx` no PowerPoint ou no Keynote para conferir a renderização com a Calibri original.
