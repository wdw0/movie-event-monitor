# 13 — Análise exploratória de sensibilidade dos parâmetros

Movie Event Monitor 2.0 | UFES — Sistemas Orientados a Eventos

> **Natureza deste documento.**
> - É uma análise **exclusivamente exploratória e offline**, feita sobre a exportação dos dados reais (`data/experiment-real/export-2026-12-06T1217Z/`).
> - Nada foi alterado na aplicação, nos parâmetros do ambiente real, nas topologias, nos dados ou nos resultados oficiais.
> - Nenhum resultado foi publicado nos tópicos oficiais.
> - Os parâmetros alternativos **não são parâmetros validados para produção**.
> - Não se calcula precisão, *recall* ou taxa de falsos positivos, porque não existe uma referência independente para classificar as detecções.

Script: `data/experiment-real/sensitivity.py`. Saídas: `data/experiment-real/sensitivity-2026-12-06/sensitivity.{txt,json}`.

---

## 1. Metodologia

### 1.1 Dados e recortes

- **Fonte:** 22600 eventos primitivos (22221 observações distintas por filme e instante), de 01/12 19:29:41 a 06/12 12:06:46 UTC.
- **Dois recortes:**
  - **Oficial de 96h** (principal), com stream-time igual à última observação antes de 05/12 19:29:34, ou seja, **05/12 19:05:41**. Só contam as janelas fechadas até esse stream-time;
  - **Total disponível** (complementar), com stream-time 06/12 12:06:46. Inclui o período excedente.
- As tabelas mostram os valores de 96h e, quando difere, o do total entre parênteses.

### 1.2 Reconstrução das regras (cenário de referência)

O `sensitivity.py` reimplementa a semântica de `CepRules` e de `MovieStreamsTopology` (commit 4957328):

- **Comparações:**
  - deduplicação por (filme, instante), com a primeira cópia na ordem da partição vencendo, como no `WindowSummary` e no `TrendState`;
  - `Decimal` construído da representação decimal, com limiares inclusivos;
  - percentuais sem divisão (`100 × Δ ≥ p × base`), e base zero nunca confirma regra percentual.
- **S01:** observações consecutivas de instantes distintos do mesmo filme, com pelo menos 2 dos 3 critérios.
- **Janelas:**
  - alinhadas à época: Hopping 24h com avanço de 6h, e Tumbling 24h;
  - grace de 1h, com fechamento quando stream-time ≥ fim + 1h;
  - suficiência: ≥ 12 instantes e ≥ 6h entre a primeira e a última observação.
- **S02:** surge numa janela Hopping fechada.
- **S05:**
  - lado A = surge (S02); lado B = queda de avaliação e ganho de votos numa janela Hopping;
  - o mesmo filme, com |t_A − t_B| ≤ 24h, onde t é a última observação da janela (o timestamp do registro no Join);
  - relação de Allen **Overlaps** estrita.
- **S03:**
  - lado A = queda numa janela Tumbling; lado B = crescimento numa janela Tumbling;
  - o mesmo filme, com |t_A − t_B| ≤ 7 dias e relação de Allen **Before**;
  - B final ≥ limiar, e recuperação: (B.final − A.final) × 100 ≥ r × (A.inicial − A.final).

**Validação do cenário de referência.** Com os parâmetros originais, a reconstrução produz exatamente os eventos publicados:

| Recorte | S02 reconstruídos | Publicados (`movie-derived-events`) | Só reconstruídos | Só publicados | S01 / S03 / S05 |
|---|---|---|---|---|---|
| 96h | 9 | 9 | 0 | 0 | 0 / 0 / 0 (publicados: 0 / 0 / 0) |
| Total | 13 | 13 | 0 | 0 | 0 / 0 / 0 (publicados: 0 / 0 / 0) |

**Limitações da reconstrução:**

- não reproduz a ordem física de processamento entre partições, o cache, os commits nem a expiração dos stores;
- usa o fechamento de janela pelo stream-time global (a última observação), que é o comportamento observado com uma única instância.

Nos dados deste experimento, esses aspectos não alteraram nenhum resultado (13/13 eventos idênticos).

### 1.3 Procedimento

1. Reproduzir o cenário original (acima).
2. Variar **um parâmetro por vez**, mantendo os demais.
3. Testar **combinações selecionadas**: moderada, permissiva e restritiva. Para a S05, combinar o lado B com um lado A mais permissivo, porque os lados são independentes.
4. Listar os valores observados mais próximos dos limiares.
5. Para cada detecção nova, verificar:
   - se o critério de avaliação depende de um valor com **1 casa decimal**, ou seja, de uma possível mistura entre o valor preciso e a sua forma arredondada (doc 09, §14.5.4 e §15.5);
   - se o filme tem **poucos votos** (< 50), caso em que poucos votos movem muito a média;
   - se o par atravessa uma **lacuna** de presença no Discover.

Foram mantidos: as estruturas temporais (Hopping 24h/6h, Tumbling 24h, grace de 1h), a suficiência (12 observações e 6h), a correlação pelo mesmo filme, os horizontes dos Joins (24h e 7 dias) e as relações de Allen.

---

## 2. Resultados

### 2.1 S01 — `MOVIE_TRENDING` (2 de 3 critérios entre observações consecutivas)

Foram avaliados 18707 pares no corte de 96h (22099 no total).

| Cenário (ΔP / ΔV / ΔR) | Eventos | Filmes | Critérios atingidos | ΔR com extremo de 1 casa | Observações |
|---|---|---|---|---|---|
| **Original 5 / 100 / 0,5** | **0** (0) | 0 | — | — | 28 pares (40 no total) atingem só ΔP ≥ 5 |
| ΔP 2,5 | 0 (0) | 0 | — | — | Afrouxar a popularidade não basta: falta o segundo critério |
| ΔP 10 | 0 (0) | 0 | — | — | — |
| ΔV 10 | **7** (10) | 3 | P+V | — | *Whalefall*, *The Man with the Bag*, *Clayface* |
| ΔV 25 | 0 (1) | 0 (1) | P+V | — | Total: *Clayface* 06/12 01:06, +27 votos e +59,06 de popularidade |
| ΔV 50 | 0 (0) | 0 | — | — | O maior ΔV num par foi **31** |
| ΔR 0,05 | **6** (8) | 5 (6) | P+R | 4 de 6 | — |
| ΔR 0,1 | 3 (5) | 3 (4) | P+R | 1 de 3 | — |
| ΔR 0,25 | 2 (2) | 2 | P+R | 1 de 2 | *In the Two Family* (+0,333 com 2 → 3 votos) e *The Man with the Bag* |
| Moderado 5 / 25 / 0,1 | 3 (6) | 3 (5) | P+R (P+V) | 1 | — |
| Permissivo 2,5 / 10 / 0,05 | **16** (23) | 7 (9) | P+V 6, P+V+R 4, V+R 4, P+R 2 | 6 | 1 par atravessa uma lacuna de presença (*The Dog Stars*) |
| Restritivo 10 / 100 / 0,5 | 0 (0) | 0 | — | — | — |

Exemplos (valores reais, horários UTC):

- ***Whalefall*, 02/12 02:00 → 02:30:** ΔP +63,2197 (71,2474 → 134,4671), ΔV +21, ΔR +0,144 (6,699 → 6,843). Satisfaz P+V+R no cenário permissivo e P+V com ΔV ≥ 10.
- ***The Man with the Bag*, 04/12 05:03 → 05:33:** ΔP +38,5188, ΔV +19, ΔR +0,279 (5,833 → 6,112).
- ***In the Two Family*, 05/12 04:34 → 05:04:** ΔP +53,909, ΔR +0,333 (7,0 → 7,333), com **votos de 2 → 3**. A alta da nota vem de um único voto.
- ***Clayface*, 05/12 11:05 (V+R):** ΔV +13, ΔR +0,05 (7,5 → 7,55), sem variação de popularidade.

```mermaid
xychart-beta
    title "S01 (96h): eventos × limiar de votos e de avaliação (demais critérios originais)"
    x-axis ["ΔV 10", "ΔV 25", "ΔV 50", "ΔV 100", "ΔR 0,05", "ΔR 0,1", "ΔR 0,25", "ΔR 0,5"]
    y-axis "eventos" 0 --> 8
    bar [7, 0, 0, 0, 6, 3, 2, 0]
```

**Interpretação:**

- **O critério de popularidade só é atingido nas coletas em que um bloco de páginas do Discover muda de valores** (fato observado; a causa — renovação por página — é hipótese). Todas as alterações de popularidade entre coletas adjacentes ocorreram em lotes de páginas (doc 09, §15.5.2). Assim, as detecções S01 com P medem o **degrau diário da página**, e não uma aceleração em 30 minutos.
- **Os critérios V e R mudam em lotes próprios**, por exemplo 04/12 23:34 e 05/12 11:05.
- **O ΔR é frágil:** 4 das 6 detecções com ΔR ≥ 0,05 envolvem um valor com 1 casa decimal. Um exemplo é 6,1 → 6,2 em *The Man with the Bag*, em que os dois extremos podem ser formas arredondadas e a variação real não pode ser recuperada. Além disso, os maiores ΔR vêm de filmes com poucos votos.

### 2.2 S02 — `POPULARITY_SURGE` (Hopping 24h/6h)

| Cenário (abs / % / final) | Eventos 96h (total) | Filmes | Comportamentos* | Filmes novos | Removidos |
|---|---|---|---|---|---|
| **Original 20 / 50 / 40** | **9** (13) | 3 | 3 (5) | — | — |
| abs 10 | 12 (16) | 4 | 4 (6) | *In a Holidaze* | — |
| abs 15 | 12 (16) | 4 | 4 (6) | *In a Holidaze* | — |
| abs 30 | 9 (13) | 3 | 3 (5) | — | — |
| % 25 | **17** (22) | 5 (6) | 5 (8) | *Recep Ivedik 8*, *The Man with the Bag* (total: + *Clayface*) | — |
| % 35 | 9 (14) | 3 (4) | 3 (6) | (total: *Clayface*) | — |
| % 75 | 9 (13) | 3 | 3 (5) | — | — |
| final 30 / 50 / 60 | 9 (13) | 3 | 3 (5) | — | — |
| Moderado 15 / 35 / 40 | 13 (18) | 4 (5) | 4 (7) | *In a Holidaze* (+ *Clayface*) | — |
| Permissivo 10 / 25 / 30 | **25** (32) | 8 (10) | 8 (12) | *Recep Ivedik 8*, *The Man with the Bag*, *In a Holidaze*, *The Green Mile*, *Dune: Part Three* (+ *Clayface*, *Cliff Booth*) | — |
| Restritivo 30 / 75 / 60 | 9 (13) | 3 | 3 (5) | — | **nenhum** |

\* Um comportamento é um par (filme, degrau dominante), em que o degrau dominante é a maior alta entre observações consecutivas da janela. Ele separa a **multiplicidade de janelas** do **fenômeno**: um degrau pode gerar até 4 eventos.

Valores mais próximos dos limiares (janelas fechadas e suficientes, fora do cenário original):

| Filme | Janela | Popularidade | Δ | % | Critério que falhou |
|---|---|---|---|---|---|
| *In a Holidaze* | 03/12 12:00 | 36,2944 → 55,6071 | +19,313 | +53,2% | ΔP < 20 (faltou **0,687**) |
| *In a Holidaze* | 04/12 06:00 | 36,2944 → 53,3716 | +17,077 | +47,1% | ΔP e % |
| *The Green Mile* | 04/12 06:00 | 32,7185 → 47,5692 | +14,851 | +45,4% | ΔP e % |
| *The Man with the Bag* | 03/12 06:00 | 111,6445 → 150,1633 | +38,519 | +34,5% | % < 50 |
| *Recep Ivedik 8* | 02/12 06:00 | 64,723 → 85,2269 | +20,504 | +31,7% | % < 50 |
| *Dune: Part Three* | 04/12 06:00 | 77,1687 → 96,9301 | +19,761 | +25,6% | ΔP e % |
| *Clayface* (excedente) | 05/12 06:00 | 136,3109 → 195,3696 | +59,059 | +43,3% | % < 50 |

```mermaid
xychart-beta
    title "S02 (96h): eventos e comportamentos × limiar percentual (abs 20, final 40)"
    x-axis ["25%", "35%", "50% (original)", "75%"]
    y-axis "quantidade" 0 --> 18
    bar [17, 9, 9, 9]
    line [5, 3, 3, 3]
```

**Interpretação:**

- **Os três filmes detectados são robustos:** continuam detectados no cenário restritivo (≥ 75% e final ≥ 60), com altas de 88,7%, 138,3% e 146,4%.
- **O limiar percentual é o mais influente:** de 50% para 25%, os eventos quase dobram (9 → 17). Os casos acrescentados são degraus diários de 25% a 35% em filmes já populares (*The Man with the Bag*, 111 → 150).
- **O limiar absoluto decide um único caso,** *In a Holidaze*, que ficou a 0,69 ponto de distância.
- **A popularidade final (30–60) não teve efeito:** todo surge observado terminou acima de 80.
- **Ordem de grandeza:** em todos os cenários, cada comportamento gera 1 a 4 eventos. O número de eventos não deve ser lido como número de fenômenos.

### 2.3 S05 — `MOVIE_RECEPTION_DIVERGENCE`

| Cenário | A (surges) | B (janelas) | B: filmes | B: extremo com 1 casa | B: < 50 votos | Pares Overlaps | Filmes |
|---|---|---|---|---|---|---|---|
| **Original (A 20/50/40; B 0,5 / 100)** | 9 (13) | **0** (0) | 0 | — | — | **0** | — |
| B queda 0,05, 0,1 ou 0,25 (votos 100) | 9 | 0 (0) | — | — | — | 0 | — |
| B votos 10, 25 ou 50 (queda 0,5) | 9 | 0 (total: 1 com votos 10) | 0 (1) | — (1) | — (1) | 0 | — |
| B moderado 0,1 / 25 | 9 | 0 | — | — | — | 0 | — |
| B permissivo 0,05 / 10 | 9 (13) | 10 (17) | 5 (7) | **8 de 10** (12 de 17) | 4 (7) | **0** | — |
| B 0,25/10 + A abs 15 | 12 (16) | 3 (7) | 1 (2) | 2 (4) | 3 (6) | 2 (2) | *In a Holidaze* |
| B 0,25/10 + A permissivo 10/25/30 | 25 (32) | 3 (7) | 1 (2) | 2 (4) | 3 (6) | 3 (4) | *In a Holidaze* |
| B 0,05/10 + A permissivo | 25 (32) | 10 (17) | 5 (7) | 8 (12) | 4 (7) | 6 (7) | *In a Holidaze* |
| B 0,1 / 0 votos + A permissivo | 25 (32) | 28 (34) | 12 | 20 (24) | 16 (20) | 6 (7) | *In a Holidaze* |

Exemplo do único filme com a divergência alternativa:

- **A:** *In a Holidaze*, janela [03/12 12:00, 04/12 12:00), popularidade 36,2944 → 55,6071 (+53,2%), observada de 03/12 16:02 a 04/12 11:33.
- **B:** janela [03/12 18:00, 04/12 18:00), **nota 7,5 → 7,089** e votos 15 → 28, observada de 03/12 18:02 a 04/12 17:34.
- **Overlaps:** A começa antes de B, B começa antes do fim de A e A termina antes do fim de B.
- **Série:** a nota caiu de 7,5 para 7,0 às 22:02 de 03/12, com +6 votos (15 → 21), e foi a 7,089 às 11:03 de 04/12, junto com o degrau de popularidade. Em 06/12 a nota é 6,614, com 57 votos.

Valores mais próximos do lado B original:

| Filme | Janela | Nota | Votos | Atingiu queda ≥ 0,5? | Atingiu +100 votos? |
|---|---|---|---|---|---|
| *In a Holidaze* | 03/12 00:00 e 06:00 | 7,5 → 7,0 (−0,500) | 15 → 21 (+6) | **sim** | não |
| *The Gallerist* (excedente) | 05/12 00:00 | 6,841 → 6,3 (−0,541) | 22 → 35 (+13) | **sim** | não |
| *The Gallerist* | 04/12 12:00 | 6,841 → 6,518 (−0,323) | 22 → 28 (+6) | não | não |
| maior ganho de votos (qualquer janela) | — | — | **+48** (*The Man with the Bag*, *Clayface*) | — | não |

**Interpretação:**

- **O lado B nunca reuniu os dois critérios.** Quedas ≥ 0,5 aconteceram só em filmes com 15 a 35 votos, e o maior ganho de votos foi +48, em filmes cuja nota não caiu.
- **Afrouxar só o lado B não produz nenhuma S05:** as quedas de nota não coincidem com surges.
- **Só a combinação com um lado A mais permissivo cria divergências,** e sempre de um único filme, com poucos votos.
- **Cuidado com a representação:** 8 de 10 janelas B do cenário permissivo comparam um extremo com 1 casa decimal contra valores com 3 casas.
  - Exemplo: *The Hunger Games: Sunrise on the Reaping*, 7,669 → 7,6. Parte da "queda" pode ser apenas a troca entre o valor preciso e o arredondado.
  - Essas detecções **não devem ser lidas como mudança de recepção do público**.

### 2.4 S03 — `MOVIE_RESURGENCE` (Tumbling 24h, Before, ≤ 7 dias)

Os limiares de variação foram aplicados igualmente aos lados A (queda) e B (crescimento).

| Cenário (abs / % / final / recuperação) | A (filmes) | B (filmes) | Filmes com A e B | Pares Before | Eventos |
|---|---|---|---|---|---|
| **Original 20 / 30 / 40 / 50** | 3 (2) | 3 (3); total 5 (5) | 0 | 0 | **0** |
| abs 10 / 15 / 30 | 3 / 3 / 3 | 4 / 4 / 2 | 0 | 0 | 0 |
| % 15 / 20 / 40 | 8 / 6 / 2 | 3 / 3 / 1 | 0 | 0 | 0 |
| final 30 / 50 / 60 | 3 | 3 | 0 | 0 | 0 |
| recuperação 25 / 75 | 3 | 3 | 0 | 0 | 0 |
| Permissivo 10 / 15 / 30 / 25 | 22 (14) | 4 (4); total 7 | **1** (*Recep Ivedik 8*) | **0** | **0** |
| Restritivo 30 / 40 / 60 / 75 | 2 (1) | 1 (1) | 0 | 0 | 0 |
| Diagnóstico estrutural (≈ 0 / 0 / 0 / 0) | 226 (103) | 72 (46) | 36 | 55 | 47 |

**O único filme com A e B no cenário permissivo tem a ordem invertida.** *Recep Ivedik 8* cresceu em 03/12 (64,72 → 85,23) e caiu em 04/12 (85,23 → 70,60). O padrão é B antes de A, sem relação Before.

**O que aconteceu com as quedas qualificadas:**

| Filme | Trajetória diária (1ª → última popularidade do dia) | Recuperação exigida (original) |
|---|---|---|
| *Kalki 2898-AD* | 01/12 171,27 → 02/12 77,94 (−54,5%) → 03/12 27,59 (−64,6%); **saiu da amostra** depois de 03/12 22:32 | ≥ 124,61 ou ≥ 52,76 (e ≥ 40). Não houve mais observações |
| *Iron Man* | 181,75 → 110,37 → 78,85 → 70,06 → 64,06 → 55,97 (06/12) | ≥ 146,06. **Queda contínua em todos os dias** |

O diagnóstico estrutural (limiares ≈ 0) mostra que os maiores pares "queda diária → crescimento diário" do mesmo filme são **oscilações pequenas**:

- *LA BOLA NEGRA*: −7,8% → +12,3%;
- *Pulp Fiction*: −5,0% → +8,2%;
- *Avengers: Endgame*: −7,1% → +7,3%.

Nenhum combina uma queda relevante com uma recuperação relevante.

```mermaid
xychart-beta
    title "S03 (96h): eventos × cenário"
    x-axis ["original", "abs 10", "% 15", "rec 25", "permissivo", "estrutural (≈0)"]
    y-axis "eventos" 0 --> 50
    bar [0, 0, 0, 0, 0, 47]
```

**Interpretação:**

- **Nesta amostra e nos cenários testados, a ausência de S03 acompanha os comportamentos observados, e não os limiares.** Em 96h (e em ~113h), nenhum filme com queda diária relevante voltou a crescer de forma relevante dentro do período observado. Isso não permite afirmar que a regra seja inatingível nem que recuperações sejam raras na TMDB em geral.
- **Foi preciso zerar os limiares para surgirem "eventos",** e eles correspondem a variações de 1% a 10%, sem significado de ressurgimento.
- **O horizonte de 7 dias excede a duração do experimento:** não se pode afirmar que essas recuperações nunca ocorreriam.

---

## 3. Avaliação crítica

1. **Quais situações são mais sensíveis aos parâmetros?**
   - **S02:** o número de eventos varia de 9 a 25 (96h) só com abs, % e final.
   - **S01:** de 0 a 16, e é a mais sensível ao limiar de votos.
   - **S05:** só reage a mudanças simultâneas nos dois lados.
   - **S03:** não reagiu a nenhuma das combinações testadas (até o cenário permissivo 10/15%/30/25%).
2. **Quais parâmetros são mais restritivos?**
   - **ΔV ≥ 100**, na S01 (por par) e na S05-B (por janela): o máximo observado foi 31 por par e 48 por janela.
   - **Queda de nota ≥ 0,5 combinada com +100 votos:** atingida só por filmes com poucos votos.
   - **O percentual da S02** (50%) define quais degraus diários contam como surge.
   - **Na S03,** o fator restritivo não é um limiar, mas a exigência de queda seguida de recuperação do **mesmo** filme.
3. **Existem comportamentos relevantes que os parâmetros originais deixaram de detectar?**
   - **Candidatos plausíveis:**
     - *In a Holidaze*: +53,2%, com ΔP 19,31, a 0,69 do limiar;
     - *The Man with the Bag*: +34,5% num filme com mais de 100 de popularidade;
     - *Clayface*: +43,3% no excedente.
   - **Por que não são conclusivos:** todos são degraus diários de página. Classificá-los como relevantes exige uma referência externa, que não existe.
   - **Sem candidatos plausíveis:** na S05 e na S03 não apareceu nenhum comportamento que se possa chamar de relevante.
4. **Reduzir os limiares aumenta a detecção de oscilações potencialmente irrelevantes?** **Sim:**
   - **S01 permissiva:** 4 detecções V+R não têm variação de popularidade, e 6 dependem de nota com 1 casa decimal.
   - **S05-B permissiva:** 8 de 10 janelas comparam representações diferentes da nota, e 4 são de filmes com menos de 50 votos.
   - **S03 estrutural:** produz 47 "ressurgimentos" de 1% a 10%.
5. **A ausência de eventos decorre dos parâmetros ou da estrutura temporal?**
   - **S03:** nos cenários testados, dos comportamentos observados nesta amostra — não houve recuperação do mesmo filme dentro do período coletado (mais curto que o horizonte de 7 dias da regra).
   - **S05:** dos dois. O lado B é limitado pela combinação queda + votos e, mesmo afrouxado, raramente se sobrepõe a um surge.
   - **S01:** dos limiares de votos e nota, agravados pela granularidade diária da popularidade.
   - **S02:** houve detecções (3 filmes e 5 comportamentos); os cenários mais permissivos acrescentam degraus diários menores, cuja relevância não pode ser avaliada sem referência externa.
6. **Quais parâmetros mereceriam investigação adicional em produção?**
   - o **ΔV absoluto** (talvez relativo ao total de votos do filme);
   - o **percentual da S02**, junto com a multiplicidade das janelas sobrepostas;
   - a **regra de suficiência**, diante de filmes que entram e saem do Discover;
   - o tratamento da **representação da nota** (normalização antes da comparação).
   - O ΔP da S01 só faz sentido depois de reconhecer que a popularidade chega em degraus diários por página.
7. **É necessário um histórico maior para uma calibração confiável?** **Sim:**
   - foram ~4,7 dias, com 122 filmes de uma única fonte (Discover ordenado por popularidade) e 5 comportamentos S02;
   - a S03 tem horizonte de 7 dias;
   - não há rótulos independentes;
   - uma calibração exigiria semanas de coleta, idealmente com a página e a posição de cada registro, e algum critério externo de relevância (por exemplo, lançamentos ou notícias).

**Conclusão:** nenhum parâmetro alternativo é "melhor" por produzir mais eventos — um aumento de detecções não é, por si, melhoria, porque não há referência independente que distinga comportamentos relevantes de oscilações. Os parâmetros oficiais **não foram alterados** e os cenários permanecem exploratórios. Restrita a esta amostra (~4,7 dias, Discover/popularidade, 122 filmes), a análise mostra:

- a **robustez das detecções S02 existentes** frente a limiares mais exigentes;
- que o **ΔV ≥ 100** não foi atingido dentro dos horizontes das regras (30 min e 24h) nesta amostra, embora tenha sido superado em horizontes de vários dias;
- que, nos cenários testados, a **ausência de S03 não dependeu dos limiares**, e sim da ausência de recuperação observada;
- que a ausência de **S01 e S05** depende dos critérios de votos e avaliação combinados com a composição da amostra (poucos filmes com votação rápida; quedas de nota só em filmes com poucos votos);
- que limiares menores de avaliação capturam sobretudo **ruído de representação** e **amostras pequenas**.

As interpretações sobre cache e renovação por página na TMDB, citadas neste documento, são **hipóteses** sustentadas por padrões observados (doc 09, §15.5.2), não fatos sobre o funcionamento interno da TMDB.
