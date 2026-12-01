// Gerador dos slides do Movie Event Monitor 2.0 (fonte única da apresentação).
// Executar pelo container descrito em ../README.md. Saída: dist/movie-event-monitor-2.pptx
//
// Diretriz (revisão 2): uma ideia por slide, frases curtas e completas que guiam a fala,
// fontes grandes e poucos elementos. Detalhes vão para os slides de apoio e para as notas.
//
// Cores com significado (documento 10), usadas só nos diagramas:
//   azul    = operador sem estado          laranja = janela e operador com estado (State Store)
//   violeta = verificação de Allen          verde   = evento composto confirmado
// A distinção sem estado × com estado também aparece em texto, na legenda de cada topologia.
const pptxgen = require("pptxgenjs");
const { applyTheme } = require("./apply_theme.js");

const OUT = "dist/movie-event-monitor-2.pptx";
const P = {
  navy: "0B2545", ink: "1E293B", muted: "64748B", line: "CBD5E1", soft: "F1F5F9", white: "FFFFFF", ice: "CADCFC",
  blue: "2563EB", blueDark: "1E40AF", blueTint: "DBEAFE",
  orange: "C2410C", orangeMid: "EA580C", orangeTint: "FFEDD5",
  green: "15803D", greenTint: "DCFCE7",
  violet: "6D28D9", violetTint: "EDE9FE",
  red: "B91C1C", redTint: "FEE2E2",
  amber: "B45309", amberTint: "FEF3C7",
};
const THEME = {
  name: "Movie Event Monitor", headFontFace: "Calibri", bodyFontFace: "Calibri",
  colors: { dk1: P.ink, lt1: P.white, dk2: P.navy, lt2: P.soft, accent1: P.blue, accent2: P.orangeMid, accent3: P.green,
    accent4: P.violet, accent5: P.muted, accent6: P.red, hlink: P.blue, folHlink: P.violet },
};

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13,333" × 7,5"
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Movie Event Monitor 2.0";
pres.subject = "Processamento de eventos complexos com Kafka Streams";
pres.author = "Grupo do Movie Event Monitor";
const S = pres.shapes;
const L = 0.7, CW = 11.93; // margem esquerda e largura útil

// ---------------------------------------------------------------- layouts
pres.defineSlideMaster({
  title: "ESCURO",
  background: { color: P.navy },
  objects: [{ placeholder: { options: { name: "title", type: "title", x: L, y: 2.15, w: CW, h: 1.2, fontSize: 48, bold: true, color: P.white, valign: "middle", align: "left", margin: 0 }, text: "" } }],
});
pres.defineSlideMaster({
  title: "CONTEUDO",
  background: { color: P.white },
  margin: [0.5, 0.5, 0.6, 0.5],
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: L, y: 0.35, w: CW, h: 0.9, fontSize: 30, bold: true, color: P.navy, valign: "middle", align: "left", margin: 0 }, text: "" } },
    { text: { text: "Movie Event Monitor 2.0", options: { x: L, y: 7.0, w: 6, h: 0.3, fontSize: 11, color: P.muted } } },
  ],
  slideNumber: { x: 12.0, y: 7.0, w: 0.63, h: 0.3, fontSize: 11, color: P.muted, align: "right" },
});
pres.defineSlideMaster({
  title: "APOIO",
  background: { color: P.white },
  margin: [0.5, 0.5, 0.6, 0.5],
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.5, y: 0.3, w: 10.6, h: 0.75, fontSize: 26, bold: true, color: P.navy, valign: "middle", align: "left" }, text: "" } },
    { text: { text: "APOIO À DEFESA", options: { shape: S.ROUNDED_RECTANGLE, x: 11.25, y: 0.45, w: 1.58, h: 0.42, rectRadius: 0.08, fill: { color: P.soft }, line: { color: P.line, width: 1 }, fontSize: 10, bold: true, color: P.muted, align: "center", valign: "middle" } } },
    { text: { text: "Movie Event Monitor 2.0 · slide de apoio (fora da narrativa principal)", options: { x: 0.5, y: 7.0, w: 10, h: 0.3, fontSize: 11, color: P.muted } } },
  ],
  slideNumber: { x: 12.0, y: 7.0, w: 0.63, h: 0.3, fontSize: 11, color: P.muted, align: "right" },
});

// ---------------------------------------------------------------- helpers
const STY = {
  op: { fill: P.white, line: P.blue, lw: 1.75, color: P.ink, sub: P.muted },
  win: { fill: P.white, line: P.orangeMid, lw: 1.75, color: P.ink, sub: P.muted, dash: "dash" },
  state: { fill: P.orangeTint, line: P.orangeMid, lw: 2.25, color: P.ink, sub: P.orange },
  allen: { fill: P.violetTint, line: P.violet, lw: 2.25, color: P.ink, sub: P.violet },
  out: { fill: P.green, line: P.green, lw: 1.5, color: P.white, sub: P.greenTint },
  src: { fill: P.soft, line: P.line, lw: 1.25, color: P.ink, sub: P.muted },
};

// Caixa de operador: 1ª linha em negrito (nome), demais em tamanho menor (papel).
function node(s, o) {
  const k = STY[o.kind || "op"];
  const size = o.size || 15;
  const lines = String(o.text).split("\n");
  const runs = lines.map((ln, i) => ({ text: ln, options: { fontSize: i === 0 ? size : size - 2, bold: i === 0, color: i === 0 ? k.color : k.sub, breakLine: i < lines.length - 1 } }));
  s.addText(runs, { shape: S.ROUNDED_RECTANGLE, x: o.x, y: o.y, w: o.w, h: o.h, rectRadius: 0.07, fill: { color: o.fill || k.fill },
    line: { color: k.line, width: k.lw, dashType: k.dash }, align: "center", valign: "middle", margin: 3 });
}

// Cilindro (tópico Kafka).
function can(s, o) {
  const runs = String(o.text).split("\n").map((ln, i, a) => ({ text: ln, options: { fontSize: i === 0 ? (o.size || 14) : (o.size || 14) - 2, bold: i === 0, color: P.ink, breakLine: i < a.length - 1 } }));
  s.addText(runs, { shape: S.CAN, x: o.x, y: o.y, w: o.w, h: o.h, fill: { color: o.fill || P.blueTint }, line: { color: o.line || P.blue, width: 1.25 }, align: "center", valign: "middle", margin: 2 });
}

function seg(s, x1, y1, x2, y2, o = {}) {
  s.addShape(S.LINE, { x: Math.min(x1, x2), y: Math.min(y1, y2), w: Math.abs(x2 - x1), h: Math.abs(y2 - y1),
    flipH: x2 < x1, flipV: y2 < y1, line: { color: o.color || P.muted, width: o.width || 1.75, dashType: o.dash, endArrowType: o.arrow === false ? undefined : "triangle" } });
}
function path(s, pts, o = {}) {
  for (let i = 0; i < pts.length - 1; i++) seg(s, pts[i][0], pts[i][1], pts[i + 1][0], pts[i + 1][1], { ...o, arrow: i === pts.length - 2 && o.arrow !== false });
}

function text(s, t, o) {
  s.addText(t, { isTextBox: true, margin: 0, fontSize: o.size || 18, color: o.color || P.ink, bold: o.bold, italic: o.italic, align: o.align || "left", valign: o.valign || "top",
    x: o.x, y: o.y, w: o.w, h: o.h, paraSpaceAfter: o.paraSpaceAfter, lineSpacingMultiple: o.lineSpacing });
}

// Frases-guia: uma por parágrafo, com marcador discreto.
function say(s, items, o) {
  const size = o.size || 20;
  const runs = [];
  items.forEach((it, i) => {
    const item = typeof it === "string" ? { text: it } : it;
    const last = i === items.length - 1;
    const parts = Array.isArray(item.runs) ? item.runs : [{ text: item.text, bold: item.bold, color: item.color }];
    parts.forEach((p, j) => runs.push({ text: p.text, options: { fontSize: size, bold: p.bold, color: p.color || o.color || P.ink,
      bullet: j === 0 && o.bullets !== false ? { indent: 22 } : undefined, breakLine: j === parts.length - 1 && !last, paraSpaceAfter: o.gap === undefined ? 12 : o.gap } }));
  });
  s.addText(runs, { isTextBox: true, x: o.x, y: o.y, w: o.w, h: o.h, margin: 0, valign: o.valign || "top" });
}

// Legenda das topologias (só os tipos presentes no slide).
const LEG = {
  op: ["sem estado", STY.op],
  win: ["janela", STY.win],
  state: ["com estado (State Store)", STY.state],
  allen: ["verificação de Allen (sem estado)", STY.allen],
  out: ["evento composto", STY.out],
};
function legend(s, kinds, y = 6.55) {
  let x = L;
  kinds.forEach((kd) => {
    const [label, k] = LEG[kd];
    s.addShape(S.ROUNDED_RECTANGLE, { x, y: y + 0.05, w: 0.38, h: 0.24, rectRadius: 0.04, fill: { color: k.fill }, line: { color: k.line, width: k.lw, dashType: k.dash } });
    const w = 0.085 * label.length + 0.15;
    text(s, label, { x: x + 0.48, y, w, h: 0.34, size: 13, color: P.muted, valign: "middle" });
    x += 0.48 + w + 0.35;
  });
}

// Linha de operadores encadeados da esquerda para a direita.
function row(s, ops, o) {
  const xs = [];
  ops.forEach((op, i) => {
    const x = o.x + i * (o.w + o.g);
    xs.push(x);
    node(s, { x, y: o.y, w: o.w, h: o.h, kind: op.kind, text: op.text, size: o.size });
    if (i) seg(s, x - o.g, o.y + o.h / 2, x, o.y + o.h / 2);
  });
  return xs;
}

// Eixo temporal: horas desde 05/01 00h UTC → polegadas.
function timeAxis(x0, x1, t0, t1) { return (t) => x0 + ((t - t0) / (t1 - t0)) * (x1 - x0); }
const hourLabel = (t) => `${String(Math.floor(t / 24) + 5).padStart(2, "0")}/01 ${String(t % 24).padStart(2, "0")}h`;
function ticks(s, X, y, list, size = 13) {
  seg(s, X(list[0].t) - 0.05, y, X(list[list.length - 1].t) + 0.1, y, { color: P.muted, width: 1, arrow: false });
  list.forEach(({ t, label }) => {
    seg(s, X(t), y - 0.06, X(t), y + 0.06, { color: P.muted, width: 1, arrow: false });
    text(s, label, { x: X(t) - 0.6, y: y + 0.1, w: 1.2, h: 0.32, size, color: P.muted, align: "center" });
  });
}
function bar(s, X, t0, t1, y, h, o) {
  s.addText(o.text || "", { shape: S.RECTANGLE, x: X(t0), y, w: X(t1) - X(t0), h, fill: { color: o.fill, transparency: o.transparency }, line: { color: o.line || o.fill, width: 1.25, dashType: o.dash },
    fontSize: o.size || 14, bold: o.bold, color: o.color || P.ink, align: o.align || "center", valign: "middle", margin: 2 });
}

// Antigos helpers, usados só nos slides de apoio (densidade aceitável para perguntas).
function chip(s, t, o) {
  s.addText(t, { shape: S.ROUNDED_RECTANGLE, x: o.x, y: o.y, w: o.w, h: o.h, rectRadius: 0.08, fill: { color: o.fill || P.soft }, line: { color: o.line || o.fill || P.line, width: 1 },
    fontSize: o.size || 13, bold: o.bold !== false, color: o.color || P.ink, align: o.align || "center", valign: "middle", margin: 4 });
}
function card(s, o) {
  s.addShape(S.ROUNDED_RECTANGLE, { x: o.x, y: o.y, w: o.w, h: o.h, rectRadius: 0.06, fill: { color: o.fill || P.soft }, line: { color: o.line || o.fill || P.soft, width: 1 } });
  const runs = [];
  if (o.title) runs.push({ text: o.title, options: { fontSize: o.titleSize || 15, bold: true, color: P.navy, breakLine: true, paraSpaceAfter: 4 } });
  (o.lines || []).forEach((ln, i, a) => {
    const item = typeof ln === "string" ? { text: ln } : ln;
    runs.push({ text: item.text, options: { fontSize: item.size || o.size || 14, bold: item.bold, color: item.color || P.ink, breakLine: i < a.length - 1, paraSpaceAfter: o.gap === undefined ? 3 : o.gap } });
  });
  s.addText(runs, { isTextBox: true, x: o.x + 0.18, y: o.y + 0.12, w: o.w - 0.36, h: o.h - 0.24, valign: "top", margin: 0 });
}

const slides = [];
function add(master, section, title, notes) {
  const s = pres.addSlide({ masterName: master, sectionTitle: section });
  if (title) s.addText(title, { placeholder: "title" });
  if (notes) s.addNotes(notes);
  slides.push(s);
  return s;
}

// =================================================================== 01 TÍTULO
pres.addSection({ title: "Contexto" });
{
  const s = add("ESCURO", "Contexto", "Movie Event Monitor 2.0",
    "Fala (≈10s): Apresentação do grupo e do tema. Somos o grupo do Movie Event Monitor e vamos mostrar como evoluímos o projeto para processamento de eventos complexos com Kafka Streams.\n\nTransição: Começamos pelo problema.");
  text(s, "SISTEMAS ORIENTADOS A EVENTOS · UFES", { x: L, y: 1.5, w: CW, h: 0.45, size: 16, bold: true, color: P.ice });
  text(s, "Processamento de eventos complexos (CEP) com Kafka Streams", { x: L, y: 3.45, w: CW, h: 0.6, size: 26, color: P.white });
  text(s, "Integrantes: [preencher com os nomes do grupo]", { x: L, y: 5.4, w: CW, h: 0.45, size: 20, color: P.ice, italic: true });
}

// =================================================================== 02 CONTEXTO
{
  const s = add("CONTEUDO", "Contexto", "Contexto: de observações a situações de interesse",
    "Fala (≈35s): Nosso projeto monitora indicadores de filmes. A fonte real é a TMDB, da qual coletamos periodicamente popularidade, avaliação média e quantidade de votos. Cada observação representa um retrato desses indicadores em determinado instante, e não uma ação individual de um usuário. A partir dessas observações, que são nossos eventos primitivos, queremos detectar situações de interesse mais complexas. Popularidade é um indicador da própria TMDB, não uma medida direta de audiência ou bilheteria.\n\nTransição: Para isso, evoluímos o processamento que havíamos construído no Projeto 1.\n\nDomínio: evento primitivo é a unidade de entrada; composto é uma situação inferida de observações relacionadas. O timestamp representa a coleta (event-time), não o momento em que o público votou. CEP não é previsão de mercado (Aula 5).");
  const y = 1.75, h = 1.35, w = 3.5;
  const steps = [
    { x: L, title: "Observações da TMDB", sub: "eventos primitivos", kind: "src" },
    { x: L + 4.21, title: "Kafka Streams (CEP)", sub: "estado, janelas e joins", kind: "state" },
    { x: L + 8.42, title: "Situações de interesse", sub: "eventos compostos", kind: "out" },
  ];
  steps.forEach((st) => node(s, { x: st.x, y, w, h, kind: st.kind, text: `${st.title}\n${st.sub}`, size: 22 }));
  seg(s, L + w + 0.1, y + h / 2, L + 4.11, y + h / 2, { width: 2.5 });
  seg(s, L + 4.21 + w + 0.1, y + h / 2, L + 8.32, y + h / 2, { width: 2.5 });
  say(s, [
    "Coletamos periodicamente a popularidade, a avaliação média e os votos de cada filme.",
    "Cada observação é um retrato dos indicadores no instante da coleta, não um voto individual.",
    "Popularidade é um índice da própria TMDB, não audiência nem bilheteria.",
    "Objetivo: detectar comportamentos relevantes a partir de várias observações relacionadas.",
  ], { x: L, y: 3.7, w: CW, h: 2.9, size: 22, gap: 14 });
}

// =================================================================== 03 EVOLUÇÃO
{
  const s = add("CONTEUDO", "Contexto", "Do Projeto 1 ao Projeto 2",
    "Fala (≈40s): No primeiro projeto, já tínhamos um produtor, Kafka e um consumidor que comparava observações consecutivas usando um mapa em memória. Preservamos o domínio, a infraestrutura e a regra de Trending. A mudança principal foi substituir esse processamento manual por Kafka Streams. Além de implementar o evento original, criamos outras três situações de interesse. Usamos operações sem estado e com estado, janelas temporais e joins, e aplicamos duas relações da álgebra de Allen.\n\nTransição: Vamos observar como essas decisões aparecem na arquitetura.\n\nDomínio: o P1 já era orientado a eventos. Kafka Streams é uma biblioteca de processamento, não outro broker. O código usa mapValues e selectKey (não a operação map). Requisitos: enunciado p.2.");
  const flow = (y, label, items) => {
    text(s, label, { x: L, y, w: 1.8, h: 1.05, size: 20, bold: true, color: P.navy, valign: "middle" });
    const xs = [2.6, 5.15, 7.7, 10.25], w = 2.38, h = 1.05;
    items.forEach((it, i) => {
      if (it.can) can(s, { x: xs[i] + 0.3, y, w: w - 0.6, h, text: it.text, size: 16 });
      else node(s, { x: xs[i], y, w, h, kind: it.kind, text: it.text, size: 17 });
      if (i) seg(s, xs[i - 1] + w + (items[i - 1].can ? -0.3 : 0) + 0.04, y + h / 2, xs[i] + (it.can ? 0.3 : 0) - 0.04, y + h / 2);
    });
  };
  flow(1.6, "Projeto 1", [
    { kind: "src", text: "Produtor\nTMDB" }, { can: true, text: "Kafka" },
    { kind: "src", text: "Consumidor manual\nHashMap em memória" }, { kind: "out", text: "MOVIE_TRENDING" },
  ]);
  flow(3.05, "Projeto 2", [
    { kind: "src", text: "Produtor\nTMDB ou simulador" }, { can: true, text: "Kafka" },
    { kind: "state", text: "Kafka Streams\nestado nativo" }, { kind: "out", text: "4 situações\nde interesse" },
  ]);
  say(s, [
    "Preservamos o domínio, o Java 17, os três brokers Kafka e a regra original de Trending.",
    "Substituímos o processamento manual por topologias Kafka Streams com estado nativo.",
    "Acrescentamos três situações novas, com janelas, joins e duas relações de Allen.",
  ], { x: L, y: 4.6, w: CW, h: 2.1, size: 22, gap: 14 });
}

// =================================================================== 04 ARQUITETURA
{
  const s = add("CONTEUDO", "Contexto", "Arquitetura: uma aplicação, três ramificações",
    "Fala (≈85s): Temos dois modos de execução: o produtor real, que consulta a TMDB, e o simulador, que gera observações determinísticas. Ambos usam o mesmo contrato e a mesma implementação de processamento, mas seus tópicos, identificadores de aplicação e estados são separados. Cada observação tem o identificador do filme como chave, o que permite agrupar e correlacionar informações do mesmo filme. Mantivemos três brokers, com três partições e fator de replicação três nos tópicos de negócio. Na aplicação Kafka Streams, primeiro validamos os registros. Depois temos três ramificações lógicas: uma agregação sem janela para o Trending, uma Hopping compartilhada por S02 e S05 e uma Tumbling para S03. Os operadores com memória usam State Stores, com changelogs internos; os joins usam tópicos internos de repartição. Os eventos confirmados são publicados no tópico de saída. O dashboard consome observações e resultados, mas não executa as regras CEP.\n\nTransição: A primeira ramificação preserva a regra original.\n\nDomínio: real = movie-events → movie-derived-events, app movie-monitor-v2-live, dashboard :8081; sim = sim.movie-events → sim.movie-derived-events, movie-monitor-v2-sim, :8080. Três ramificações lógicas não são três aplicações; o Topology.describe() tem três subtopologias físicas por causa dos repartitions dos joins (slide de apoio). Stores locais e changelogs são complementares.");
  node(s, { x: L, y: 2.75, w: 1.95, h: 1.15, kind: "src", text: "Produtor TMDB\nou simulador", size: 16 });
  can(s, { x: 2.95, y: 2.7, w: 1.45, h: 1.25, text: "Observações", size: 15 });
  seg(s, L + 1.95, 3.32, 2.95, 3.32);
  // moldura Kafka Streams
  s.addShape(S.ROUNDED_RECTANGLE, { x: 4.7, y: 1.45, w: 5.45, h: 3.85, rectRadius: 0.05, fill: { color: "FAFBFD" }, line: { color: P.navy, width: 1.5, dashType: "dash" } });
  text(s, "KAFKA STREAMS", { x: 4.85, y: 1.52, w: 3, h: 0.32, size: 13, bold: true, color: P.navy });
  node(s, { x: 4.9, y: 2.9, w: 1.15, h: 0.85, kind: "op", text: "filter\nvalidação", size: 15 });
  seg(s, 4.4, 3.32, 4.9, 3.32);
  const br = [{ y: 1.95, text: "Sem janela\naggregate" }, { y: 2.95, text: "Hopping\n24h / 6h" }, { y: 4.3, text: "Tumbling\n24h" }];
  br.forEach((b) => {
    node(s, { x: 6.35, y: b.y, w: 1.5, h: 0.75, kind: "state", text: b.text, size: 15 });
    path(s, [[6.05, 3.32], [6.2, 3.32], [6.2, b.y + 0.375], [6.35, b.y + 0.375]], { width: 1.5 });
  });
  const outs = [
    { y: 2.0, kind: "out", text: "S01 Trending", from: 2.325 },
    { y: 2.78, kind: "out", text: "S02 Surge", from: 3.325 },
    { y: 3.52, kind: "allen", text: "Join + Overlaps\n→ S05", from: 3.325 },
    { y: 4.3, kind: "allen", text: "Join + Before\n→ S03", from: 4.675 },
  ];
  outs.forEach((o) => {
    const h = o.kind === "out" ? 0.58 : 0.72;
    node(s, { x: 8.15, y: o.y, w: 1.8, h, kind: o.kind, text: o.text, size: 15 });
    path(s, [[7.85, o.from], [8.0, o.from], [8.0, o.y + h / 2], [8.15, o.y + h / 2]], { width: 1.5 });
    path(s, [[9.95, o.y + h / 2], [10.15, o.y + h / 2], [10.15, 3.32], [10.45, 3.32]], { width: 1.5 });
  });
  can(s, { x: 10.45, y: 2.7, w: 1.8, h: 1.25, text: "Eventos\ncompostos", size: 15 });
  node(s, { x: 10.45, y: 4.35, w: 1.8, h: 0.85, kind: "src", text: "Dashboard\nsó apresenta", size: 15 });
  seg(s, 11.35, 3.95, 11.35, 4.35);
  path(s, [[3.67, 3.95], [3.67, 5.55], [11.0, 5.55], [11.0, 5.2]], { width: 1.5, color: P.blue });
  text(s, "observações", { x: 6.5, y: 5.58, w: 2.5, h: 0.3, size: 13, color: P.blue, align: "center" });
  say(s, [
    "A chave movieId mantém as observações de cada filme na mesma partição e no mesmo estado.",
    "Real e simulado usam a mesma implementação, com tópicos, estado e dashboards separados.",
  ], { x: L, y: 6.0, w: CW, h: 0.95, size: 18, gap: 6 });
}

// =================================================================== S01
pres.addSection({ title: "Situações de interesse" });
{
  const s = add("CONTEUDO", "Situações de interesse", "S01 · MOVIE_TRENDING: a regra do Projeto 1",
    "Fala (≈40s): A primeira situação compara duas observações consecutivas do mesmo filme. Confirmamos Trending quando pelo menos dois dos três indicadores crescem nos limites definidos: cinco pontos de popularidade, cem votos ou meio ponto de avaliação. Neste exemplo, os três critérios são atingidos.\n\nTransição: Vamos ver como essa regra virou uma topologia.\n\nDomínio: limites inclusivos, comparados em BigDecimal (evita erro de ponto flutuante em 7,7 → 8,2). Uma emissão lógica por par positivo, não por episódio. A frequência de coleta afeta a sensibilidade. Relatório 08 §4.1.");
  text(s, "Comparamos duas observações consecutivas do mesmo filme.", { x: L, y: 1.6, w: 6.4, h: 0.9, size: 22 });
  text(s, "Confirmamos Trending quando pelo menos 2 de 3 indicadores crescem:", { x: L, y: 2.6, w: 6.4, h: 0.9, size: 22 });
  const crit = ["Popularidade: +5 ou mais", "Votos: +100 ou mais", "Avaliação: +0,5 ou mais"];
  crit.forEach((c, i) => text(s, c, { x: L + 0.4, y: 3.7 + i * 0.62, w: 6, h: 0.55, size: 24, bold: true, color: P.blueDark }));
  // exemplo
  s.addShape(S.LINE, { x: 7.55, y: 1.65, w: 0, h: 4.6, line: { color: P.line, width: 1.25 } });
  text(s, "Exemplo simulado (filme 900001)", { x: 7.95, y: 1.6, w: 4.7, h: 0.45, size: 18, color: P.muted });
  const ex = [["Popularidade", "20 → 25"], ["Votos", "100 → 200"], ["Avaliação", "7,7 → 8,2"]];
  ex.forEach(([a, b], i) => {
    text(s, a, { x: 7.95, y: 2.35 + i * 0.75, w: 2.4, h: 0.55, size: 22, color: P.ink, valign: "middle" });
    text(s, b, { x: 10.3, y: 2.35 + i * 0.75, w: 2.35, h: 0.55, size: 24, bold: true, color: P.ink, valign: "middle" });
  });
  text(s, "3 de 3 critérios atingidos: um evento MOVIE_TRENDING.", { x: 7.95, y: 4.85, w: 4.7, h: 0.9, size: 20, bold: true, color: P.green });
}
{
  const s = add("CONTEUDO", "Situações de interesse", "S01 · Topologia: estado por filme, sem janela",
    "Fala (≈50s): Na topologia, groupByKey organiza o fluxo por filme. aggregate mantém a observação anterior, a atual e o resultado da comparação; escolhemos aggregate porque o estado tem estrutura diferente da entrada. A primeira observação apenas inicializa o estado; as próximas observações válidas atualizam a base, mesmo sem confirmação. Observações repetidas ou mais antigas não alteram essa base. O resultado agregado é uma KTable; com toStream obtemos suas atualizações, filter mantém as transições confirmadas e mapValues constrói o evento com as evidências. Não usamos janela porque a regra depende de observações consecutivas, e não de uma duração. O cache do store foi desativado para não fundir confirmações consecutivas.\n\nTransição: Essa regra observa mudanças entre dois pontos. A segunda situação observa uma evolução mais longa.\n\nDomínio: reduce exigiria resultado do mesmo tipo da entrada. toStream expõe atualizações, não um snapshot. Store s01-previous-observation-store (persistente, com changelog). peek (log) e to (publicação) foram omitidos do desenho. Código: MovieStreamsTopology.addTrending, TrendState.next, CepRules.isTrending.");
  row(s, [
    { kind: "op", text: "KStream\nvalidado" },
    { kind: "op", text: "groupByKey\npor filme" },
    { kind: "state", text: "aggregate\nTrendState" },
    { kind: "op", text: "toStream\natualizações" },
    { kind: "op", text: "filter\nconfirmados" },
    { kind: "op", text: "mapValues\nevidências" },
    { kind: "out", text: "MOVIE_\nTRENDING" },
  ], { x: L, y: 1.75, w: 1.5, h: 1.1, g: 0.237, size: 16 });
  say(s, [
    "aggregate guarda, por filme, a observação anterior, a atual e o resultado da comparação.",
    "Usamos aggregate, e não reduce, porque o estado tem tipo diferente da entrada.",
    "Não há janela: a regra compara observações consecutivas, não um período.",
    "A primeira observação só inicializa o estado; observações repetidas ou antigas não mudam a base.",
  ], { x: L, y: 3.45, w: CW, h: 2.9, size: 20, gap: 14 });
  legend(s, ["op", "state", "out"]);
}

// =================================================================== S02
{
  const s = add("CONTEUDO", "Situações de interesse", "S02 · POPULARITY_SURGE: crescimento intenso",
    "Fala (≈30s): Agora queremos identificar um crescimento intenso de popularidade. Exigimos aumento de pelo menos vinte pontos e cinquenta por cento, com popularidade final de pelo menos quarenta. A base deve ser positiva, e precisamos de doze observações distintas e cobertura mínima de seis horas. No exemplo, a popularidade passa de quarenta para oitenta e cinco, um crescimento de cento e doze vírgula cinco por cento.\n\nTransição: O ponto central é a escolha da janela.\n\nDomínio: 12 observações a cada 30 min cobrem 5h30; na prática são necessárias 13 para chegar a 6h. Relatório 08 §4.2.");
  say(s, [
    "A popularidade sobe pelo menos 20 pontos e 50% dentro de uma janela de 24h.",
    "A popularidade final é de pelo menos 40.",
    "A janela tem dados suficientes: base positiva, 12 instantes distintos e 6h de cobertura.",
  ], { x: L, y: 1.65, w: 6.5, h: 4.5, size: 22, gap: 18 });
  s.addShape(S.LINE, { x: 7.55, y: 1.65, w: 0, h: 4.6, line: { color: P.line, width: 1.25 } });
  text(s, "Exemplo simulado (filme 900002)", { x: 7.95, y: 1.6, w: 4.7, h: 0.45, size: 18, color: P.muted });
  text(s, "40 → 85", { x: 7.95, y: 2.2, w: 4.7, h: 1.1, size: 60, bold: true, color: P.navy });
  text(s, "+45 pontos · +112,5%", { x: 7.95, y: 3.35, w: 4.7, h: 0.5, size: 24, bold: true, color: P.ink });
  text(s, "48 observações em 06/01 (UTC).", { x: 7.95, y: 4.05, w: 4.7, h: 0.8, size: 18, color: P.muted });
  text(s, "Todos os critérios atingidos: POPULARITY_SURGE.", { x: 7.95, y: 5.0, w: 4.7, h: 0.8, size: 20, bold: true, color: P.green });
}
{
  const s = add("CONTEUDO", "Situações de interesse", "S02 · Por que Hopping de 24h com avanço de 6h?",
    "Fala (≈35s): Utilizamos Hopping Windows de vinte e quatro horas, com avanço de seis horas. Como as janelas se sobrepõem, reduzimos o efeito das fronteiras temporais: um crescimento que cruza a divisão entre dias pode ficar contido em outra janela. Isso não garante capturar integralmente qualquer crescimento. Uma observação participa de quatro janelas. Cada janela positiva produz um resultado lógico, por isso o mesmo fenômeno pode gerar vários eventos.\n\nTransição: Vejamos os operadores que implementam essa janela.\n\nDomínio: janelas nominais são semiabertas [início, fim) e diferentes do intervalo efetivamente observado. Hopping reduz o efeito de fronteira, não garante capturar todo crescimento. Avanço de 6h reduz a multiplicidade frente a 1h, com menor resolução (com 1h, o cenário teria 22 eventos S02). Referência: parte 3 pp.4–6.");
  text(s, "Janelas que contêm uma observação de 06/01 às 03h (UTC)", { x: L, y: 1.5, w: CW, h: 0.4, size: 18, bold: true, color: P.navy });
  const X = timeAxis(1.0, 12.3, 6, 48);
  const wins = [[6, 30], [12, 36], [18, 42], [24, 48]];
  seg(s, X(27), 1.98, X(27), 4.05, { color: P.blue, width: 2.25, dash: "dash", arrow: false });
  wins.forEach(([a, b], i) => bar(s, X, a, b, 2.05 + i * 0.5, 0.4, { text: `${hourLabel(a)} → ${hourLabel(b)}`, fill: P.orangeTint, transparency: 20, line: P.orangeMid, color: P.ink, size: 14 }));
  s.addShape(S.OVAL, { x: X(27) - 0.09, y: 3.98, w: 0.18, h: 0.18, fill: { color: P.blue }, line: { color: P.blue } });
  ticks(s, X, 4.3, [6, 12, 18, 24, 30, 36, 42, 48].map((t) => ({ t, label: hourLabel(t) })));
  say(s, [
    "As janelas têm 24h e começam a cada 6h, portanto se sobrepõem.",
    "A sobreposição reduz o efeito das fronteiras, mas não garante capturar inteiro qualquer crescimento.",
    "Cada observação participa de 4 janelas; cada janela positiva gera um resultado.",
  ], { x: L, y: 5.05, w: CW, h: 1.85, size: 20, gap: 10 });
}
{
  const s = add("CONTEUDO", "Situações de interesse", "S02 · Topologia: janela, resumo e resultado final",
    "Fala (≈45s): Depois do agrupamento, windowedBy define as janelas e aggregate mantém a primeira e a última observação pelo tempo do evento, além dos instantes distintos. suppress evita emitir resultados preliminares. A janela fecha quando o stream-time alcança seu fim mais uma hora de grace; não basta esperar uma hora no relógio. Após toStream, preservamos os limites da janela no valor e recuperamos a chave do filme com selectKey. O filtro aplica os critérios e mapValues gera a saída. O mesmo filtro também alimenta o lado A da S05.\n\nTransição: Além de detectar crescimento, podemos correlacioná-lo com outro comportamento.\n\nDomínio: event-time é o timestamp da observação; stream-time avança com os timestamps processados pela tarefa. Grace (1h) ≠ retenção (48h). count não guarda extremos. State Stores: resumo da janela (persistente, RocksDB) e buffer do Suppress (em memória), ambos com changelog. peek e to omitidos do desenho. Código: summarize, addPopularitySurgeAndReceptionDivergence, WindowSummary.add, CepRules.isPopularitySurge.");
  const g = { x: L, w: 1.75, h: 0.95, g: 0.284, size: 16 };
  const y1 = 1.55, y2 = 3.05;
  const xs = row(s, [
    { kind: "op", text: "KStream\nvalidado" },
    { kind: "op", text: "groupByKey\npor filme" },
    { kind: "win", text: "windowedBy\nHopping 24h/6h" },
    { kind: "state", text: "aggregate\nresumo" },
    { kind: "state", text: "suppress\nresultado final" },
    { kind: "op", text: "toStream" },
  ], { ...g, y: y1 });
  const xs2 = row(s, [
    { kind: "op", text: "mapValues\nlimites da janela" },
    { kind: "op", text: "selectKey\nmovieId" },
    { kind: "op", text: "filter\nregra surge" },
    { kind: "op", text: "mapValues\nevidências" },
    { kind: "out", text: "POPULARITY_\nSURGE" },
  ], { ...g, y: y2 });
  path(s, [[xs[5] + g.w / 2, y1 + g.h], [xs[5] + g.w / 2, 2.775], [xs2[0] + g.w / 2, 2.775], [xs2[0] + g.w / 2, y2]], { width: 1.5 });
  seg(s, xs2[2] + g.w / 2, y2 + g.h, xs2[2] + g.w / 2, 4.32, { color: P.violet, width: 1.75 });
  text(s, "também alimenta o lado A da S05", { x: xs2[2] - 0.6, y: 4.34, w: g.w + 1.2, h: 0.32, size: 14, bold: true, color: P.violet, align: "center" });
  say(s, [
    "aggregate guarda a primeira e a última observação pelo event-time e os instantes distintos.",
    "suppress libera um único resultado quando o stream-time alcança o fim da janela + 1h de grace.",
    "mapValues copia os limites da janela antes de selectKey voltar a chave para movieId.",
  ], { x: L, y: 4.9, w: CW, h: 1.6, size: 19, gap: 8 });
  legend(s, ["op", "win", "state", "out"]);
}

// =================================================================== S03
{
  const s = add("CONTEUDO", "Situações de interesse", "S03 · MOVIE_RESURGENCE: queda seguida de recuperação",
    "Fala (≈40s): A terceira situação identifica uma queda relevante seguida de recuperação. A queda precisa atingir vinte pontos e trinta por cento; o crescimento posterior também precisa atingir vinte pontos e trinta por cento, terminar em pelo menos quarenta e recuperar pelo menos metade da perda original. Cada intervalo precisa de dados suficientes e base positiva. No exemplo, o filme cai de cem para quarenta e depois cresce de quarenta e um para oitenta e cinco: recuperou quarenta e cinco dos sessenta pontos perdidos, setenta e cinco por cento.\n\nTransição: Vejamos como a topologia encontra esse par.\n\nDomínio: o horizonte de 7 dias é medido entre os fins observados, não entre o início de A e o fim de B. Before não aceita igualdade (Meets). Não se exige recuperação integral, primeira recuperação ou queda mais recente. Recuperação usa a perda original como denominador. Referência: Aula 5 pp.15–16; relatório 08 §4.4.");
  say(s, [
    { runs: [{ text: "A: ", bold: true }, { text: "a popularidade cai pelo menos 20 pontos e 30% em um dia." }] },
    { runs: [{ text: "B: ", bold: true }, { text: "depois, sobe pelo menos 20 pontos e 30%, termina em 40 ou mais e recupera metade da perda." }] },
    { runs: [{ text: "Ordem: ", bold: true }, { text: "A termina antes de B começar (Allen Before), e B termina até 7 dias após A." }] },
  ], { x: L, y: 1.5, w: CW, h: 2.2, size: 20, gap: 8 });
  const X = timeAxis(1.0, 12.3, 0, 144);
  for (let d = 0; d < 6; d++) bar(s, X, d * 24, d * 24 + 24, 3.75, 0.36, { text: `${String(5 + d).padStart(2, "0")}/01`, fill: P.white, line: P.line, color: P.muted, size: 14 });
  bar(s, X, 24, 47.5, 4.25, 0.55, { text: "A: 100 → 40", fill: P.redTint, line: P.red, color: P.red, bold: true, size: 17 });
  bar(s, X, 96, 119.5, 4.25, 0.55, { text: "B: 41 → 85", fill: P.greenTint, line: P.green, color: P.green, bold: true, size: 17 });
  path(s, [[X(47.5) + 0.05, 4.52], [X(96) - 0.05, 4.52]], { color: P.violet, width: 2.25 });
  text(s, "Before: A termina antes de B começar", { x: X(47.5), y: 4.88, w: X(96) - X(47.5), h: 0.35, size: 15, bold: true, color: P.violet, align: "center" });
  text(s, "Recuperação = (85 − 40) ÷ (100 − 40) = 75%  →  MOVIE_RESURGENCE", { x: L, y: 5.65, w: CW, h: 0.5, size: 22, bold: true, color: P.green });
  text(s, "Cada dia precisa de base positiva, 12 instantes distintos e 6h de cobertura.", { x: L, y: 6.25, w: CW, h: 0.4, size: 16, color: P.muted });
}
{
  const s = add("CONTEUDO", "Situações de interesse", "S03 · Topologia: Tumbling, Join e Allen Before",
    "Fala (≈50s): Usamos Tumbling Windows de vinte e quatro horas, sem sobreposição, porque queremos separar comportamentos em dias distintos. Agrupamos, agregamos e esperamos o fechamento das janelas. Dois filtros classificam os resumos em quedas e crescimentos. O Stream-Stream Inner Join combina candidatos do mesmo filme cujos fins observados estão a até sete dias; o join sozinho não garante a ordem temporal. Por isso aplicamos Allen Before: o fim observado da queda deve ser estritamente anterior ao início observado do crescimento. O mesmo filtro confere a popularidade final e a recuperação. Por fim, mapValues monta o evento.\n\nTransição: Na próxima situação, em vez de intervalos separados, queremos uma sobreposição específica.\n\nDomínio: Join simétrico ±7 dias com grace de 26h para acomodar o atraso dos resumos fechados (escolha de engenharia testada, não garantia universal). Repartition nos dois lados após selectKey garante co-particionamento; os join stores guardam os candidatos. Tumbling pode perder comportamentos que cruzam fronteiras de dia. Código: addResurgence, CepRules.isResurgence, AllenIntervalAlgebra.before. Referência: parte 3 pp.7–9, 22–25.");
  const g = { x: L, w: 1.5, h: 0.95, g: 0.237, size: 15 };
  const y1 = 1.55, y2 = 3.05;
  const xs = row(s, [
    { kind: "op", text: "KStream\nvalidado" },
    { kind: "op", text: "groupByKey\npor filme" },
    { kind: "win", text: "windowedBy\nTumbling 24h" },
    { kind: "state", text: "aggregate\nresumo" },
    { kind: "state", text: "suppress\nresultado final" },
    { kind: "op", text: "toStream" },
    { kind: "op", text: "mapValues\nlimites" },
  ], { ...g, y: y1 });
  // linha 2: selectKey → (filtros A/B) → Join → Allen → mapValues → saída
  const h2 = 1.2, yc = y2 + h2 / 2;
  node(s, { x: L, y: y2, w: 1.5, h: h2, kind: "op", text: "selectKey\nmovieId", size: 15 });
  path(s, [[xs[6] + g.w / 2, y1 + g.h], [xs[6] + g.w / 2, 2.775], [L + 0.75, 2.775], [L + 0.75, y2]], { width: 1.5 });
  const fx = 2.6, fw = 1.75;
  node(s, { x: fx, y: y2 - 0.05, w: fw, h: 0.55, kind: "op", text: "filter queda (A)", size: 14 });
  node(s, { x: fx, y: y2 + 0.7, w: fw, h: 0.55, kind: "op", text: "filter alta (B)", size: 14 });
  path(s, [[L + 1.5, yc], [2.4, yc], [2.4, y2 + 0.225], [fx, y2 + 0.225]], { width: 1.5 });
  path(s, [[2.4, yc], [2.4, y2 + 0.975], [fx, y2 + 0.975]], { width: 1.5 });
  const jx = 4.75;
  node(s, { x: jx, y: y2, w: 1.9, h: h2, kind: "state", text: "Inner Join\n±7 dias, mesmo filme", size: 15 });
  path(s, [[fx + fw, y2 + 0.225], [4.55, y2 + 0.225], [4.55, yc - 0.15], [jx, yc - 0.15]], { width: 1.5 });
  path(s, [[fx + fw, y2 + 0.975], [4.55, y2 + 0.975], [4.55, yc + 0.15], [jx, yc + 0.15]], { width: 1.5 });
  node(s, { x: 7.0, y: y2, w: 2.0, h: h2, kind: "allen", text: "filter Allen Before\n+ final e recuperação", size: 15 });
  seg(s, jx + 1.9, yc, 7.0, yc);
  node(s, { x: 9.35, y: y2, w: 1.45, h: h2, kind: "op", text: "mapValues\nevidências", size: 15 });
  seg(s, 9.0, yc, 9.35, yc);
  node(s, { x: 11.15, y: y2, w: 1.48, h: h2, kind: "out", text: "MOVIE_\nRESURGENCE", size: 15 });
  seg(s, 10.8, yc, 11.15, yc);
  say(s, [
    "Tumbling de 24h separa os comportamentos em dias distintos, sem sobreposição.",
    "O Join seleciona candidatos: mesmo filme, fins observados a até 7 dias, em qualquer ordem.",
    "O filter Allen confirma a ordem: o fim de A é anterior ao início de B.",
    "Antes do Join, o Kafka Streams reparticiona os dois lados pela chave movieId.",
  ], { x: L, y: 4.6, w: CW, h: 1.9, size: 19, gap: 6 });
  legend(s, ["op", "win", "state", "allen", "out"]);
}

// =================================================================== S05
{
  const s = add("CONTEUDO", "Situações de interesse", "S05 · RECEPTION_DIVERGENCE: popularidade sobe, avaliação cai",
    "Fala (≈40s): A quarta situação identifica divergência entre popularidade e avaliação. O comportamento A segue os critérios da S02. O comportamento B exige queda de pelo menos meio ponto na avaliação e aumento líquido de cem votos, também com pelo menos doze observações distintas e seis horas de cobertura. Os intervalos precisam satisfazer Allen Overlaps: A começa antes de B, termina depois do início de B e antes do fim de B, usando os instantes realmente observados, e não as fronteiras das janelas. No exemplo, a popularidade cresce de quarenta para sessenta e dois vírgula zero dois, enquanto o outro intervalo mostra queda de oito vírgula um para sete vírgula cinquenta e seis e mais cento e vinte e dois votos. Detectamos uma divergência entre indicadores, mas não afirmamos que um causou o outro.\n\nTransição: Vejamos como a topologia reaproveita a agregação da S02.\n\nDomínio: Equals, Meets, During e Overlapped-by não satisfazem a regra. Os fins observados de A e B ficam a até 24h. Não prova que as mudanças individuais ocorreram simultaneamente. Referência: Aula 5 pp.16–18; relatório 08 §4.3.");
  say(s, [
    { runs: [{ text: "A: ", bold: true }, { text: "crescimento de popularidade com os mesmos critérios da S02." }] },
    { runs: [{ text: "B: ", bold: true }, { text: "a avaliação cai pelo menos 0,5 e o filme ganha pelo menos 100 votos." }] },
    { runs: [{ text: "B também exige ", bold: false }, { text: "12 instantes distintos e 6h de cobertura." }] },
    { runs: [{ text: "Relação: ", bold: true }, { text: "fins a até 24h, e A sobrepõe B (Allen Overlaps)." }] },
  ], { x: L, y: 1.45, w: CW, h: 1.7, size: 19, gap: 4 });
  const X = timeAxis(1.0, 12.3, 10, 50);
  s.addShape(S.RECTANGLE, { x: X(24), y: 3.4, w: X(35.5) - X(24), h: 1.55, fill: { color: P.violetTint }, line: { color: P.violet, width: 1.25, dashType: "dash" } });
  text(s, "sobreposição", { x: X(24), y: 3.08, w: X(35.5) - X(24), h: 0.3, size: 14, bold: true, color: P.violet, align: "center" });
  bar(s, X, 12, 35.5, 3.55, 0.55, { text: "A: popularidade 40 → 62,02", fill: P.blueTint, transparency: 30, line: P.blue, color: P.blueDark, bold: true, size: 16 });
  bar(s, X, 24, 47.5, 4.25, 0.55, { text: "B: avaliação 8,1 → 7,56 · +122 votos", fill: P.orangeTint, transparency: 30, line: P.orangeMid, color: P.orange, bold: true, size: 16 });
  ticks(s, X, 5.05, [12, 18, 24, 30, 36, 42, 48].map((t) => ({ t, label: hourLabel(t) })));
  text(s, "A.início < B.início < A.fim < B.fim", { x: L, y: 5.6, w: CW, h: 0.5, size: 22, bold: true, color: P.violet });
  text(s, "Comparamos os instantes observados, não as fronteiras das janelas. É associação entre indicadores, não causalidade.", { x: L, y: 6.15, w: CW, h: 0.5, size: 16, color: P.muted });
}
{
  const s = add("CONTEUDO", "Situações de interesse", "S05 · Topologia: Hopping compartilhada, Join e Overlaps",
    "Fala (≈45s): Reaproveitamos os resumos da mesma agregação Hopping. Não precisamos de outra agregação nem consumir novamente o evento S02 publicado. Dois filtros classificam os resumos e o Inner Join correlaciona candidatos do mesmo filme com fins a até vinte e quatro horas. Depois o filter Allen exige Overlaps estrito e mapValues monta o evento com as evidências dos dois intervalos. Hopping é necessária aqui: janelas distintas de um esquema Tumbling nunca se sobrepõem. Um evento é gerado por par válido; janelas sobrepostas podem gerar vários pares para o mesmo fenômeno.\n\nTransição: Com essas quatro situações implementadas, passamos à validação.\n\nDomínio: Join simétrico ±24h, grace 26h, repartition e join stores nos dois lados. Um resultado por par, não por episódio. peek e to omitidos do desenho. Código: addPopularitySurgeAndReceptionDivergence, CepRules.isRatingDecline / isReceptionDivergence, AllenIntervalAlgebra.overlaps. Referência: parte 3 pp.4–6, 22–25.");
  const yA = 1.75, yB = 3.25, h = 0.95;
  node(s, { x: L, y: 2.15, w: 2.3, h: 1.65, kind: "state", text: "Resumos Hopping\nmesma agregação da S02", size: 16 });
  node(s, { x: 3.4, y: yA, w: 1.85, h, kind: "op", text: "filter\nsurge (A)", size: 16 });
  node(s, { x: 3.4, y: yB, w: 1.85, h, kind: "op", text: "filter\nqueda de nota (B)", size: 16 });
  path(s, [[L + 2.3, 2.975], [3.15, 2.975], [3.15, yA + h / 2], [3.4, yA + h / 2]], { width: 1.5 });
  path(s, [[3.15, 2.975], [3.15, yB + h / 2], [3.4, yB + h / 2]], { width: 1.5 });
  const jy = 2.35, jh = 1.25, jc = jy + jh / 2;
  node(s, { x: 5.75, y: jy, w: 1.65, h: jh, kind: "state", text: "Inner Join\n±24h, mesmo filme", size: 16 });
  path(s, [[5.25, yA + h / 2], [5.5, yA + h / 2], [5.5, jc - 0.2], [5.75, jc - 0.2]], { width: 1.5 });
  path(s, [[5.25, yB + h / 2], [5.5, yB + h / 2], [5.5, jc + 0.2], [5.75, jc + 0.2]], { width: 1.5 });
  node(s, { x: 7.7, y: jy, w: 1.55, h: jh, kind: "allen", text: "filter Allen\nOverlaps", size: 16 });
  seg(s, 7.4, jc, 7.7, jc);
  node(s, { x: 9.55, y: jy, w: 1.35, h: jh, kind: "op", text: "mapValues\nevidências", size: 15 });
  seg(s, 9.25, jc, 9.55, jc);
  node(s, { x: 11.2, y: jy, w: 1.43, h: jh, kind: "out", text: "RECEPTION_\nDIVERGENCE", size: 14 });
  seg(s, 10.9, jc, 11.2, jc);
  // ramo do filter surge para a saída da S02
  node(s, { x: 5.75, y: 1.45, w: 1.65, h: 0.5, kind: "out", text: "saída S02", size: 14 });
  path(s, [[4.33, yA], [4.33, 1.7], [5.75, 1.7]], { width: 1.5 });
  say(s, [
    "Reaproveitamos a agregação Hopping da S02: não há segunda agregação nem leitura do evento S02.",
    "Hopping permite intervalos sobrepostos; janelas Tumbling distintas nunca se sobreporiam.",
    "O Join seleciona candidatos do mesmo filme; o filter Allen exige Overlaps estrito.",
    "Um evento por par válido: janelas sobrepostas podem gerar vários pares do mesmo fenômeno.",
  ], { x: L, y: 4.55, w: CW, h: 1.95, size: 19, gap: 6 });
  legend(s, ["op", "state", "allen", "out"]);
}

// =================================================================== VALIDAÇÃO
pres.addSection({ title: "Resultados" });
{
  const s = add("CONTEUDO", "Resultados", "Validação com dados simulados",
    "Fala (≈45s): Executamos trinta e cinco testes automatizados, incluindo doze testes da topologia com TopologyTestDriver. Verificamos limites, duplicatas, atrasos, fechamento de janelas e relações temporais. Na execução integrada com Kafka, cinco filmes sintéticos produziram mil duzentas e vinte e cinco observações e vinte e quatro eventos compostos, distribuídos entre as quatro situações. O filme de controle não gerou eventos. Também verificamos continuidade após matar a aplicação com SIGKILL no meio da simulação. Esses testes validam o comportamento nos cenários exercitados.\n\nTransição: Também iniciamos um experimento com dados reais.\n\nDomínio: 35 inclui os 12, não somar. 24 registros não são 24 fenômenos independentes (slide de apoio). O reinício manteve o volume local: demonstra continuidade, mas não isola a restauração exclusivamente pelo changelog nem comprova exactly-once. TestDriver não substitui teste de cluster. Uma janela positiva do simulador ficou aberta ao final por falta de avanço do stream-time. Fonte: relatório 08 §6.");
  const stat = (x, n, l1, l2) => {
    text(s, n, { x, y: 1.6, w: 3.8, h: 1.2, size: 66, bold: true, color: P.navy });
    text(s, l1, { x, y: 2.85, w: 3.8, h: 0.45, size: 22, bold: true, color: P.ink });
    text(s, l2, { x, y: 3.32, w: 3.6, h: 0.8, size: 17, color: P.muted });
  };
  stat(L, "35", "testes automatizados", "12 deles testam a topologia com TopologyTestDriver.");
  stat(L + 4.1, "24", "eventos compostos", "5 filmes simulados, 1.225 observações.");
  stat(L + 8.2, "9 + 15", "eventos antes e depois", "de um SIGKILL: mesmo total, sem duplicatas observadas.");
  text(s, "Por situação: S01 = 1 · S02 = 11 · S03 = 1 · S05 = 11 · filme de controle = 0", { x: L, y: 4.45, w: CW, h: 0.5, size: 22, bold: true, color: P.green });
  say(s, [
    "Os testes cobrem limites, duplicatas, atrasos, fechamento de janelas e relações de Allen.",
    "O reinício manteve o volume local: mostra continuidade, mas não prova exactly-once.",
  ], { x: L, y: 5.25, w: CW, h: 1.4, size: 20, gap: 12 });
}

// =================================================================== DADOS REAIS (pendente)
{
  const s = add("CONTEUDO", "Resultados", "Experimento com dados reais",
    "Fala (≈20s, enquanto não houver o documento 09): Também iniciamos um experimento com dados reais, coletados a cada trinta minutos. A análise ainda está em andamento; não usamos essa coleta para afirmar que os limiares estão calibrados.\n\nStatus de ingestão (não é resultado): a primeira coleta teve 100 registros, 93 filmes distintos e 0 eventos compostos.\n\nQuando o documento 09 existir: informar a duração, as observações válidas e distintas, uma descoberta sobre a variação dos indicadores e o número de detecções. Se o experimento for inconclusivo, dizer isso. Não misturar números reais e simulados. Não tratar ausência de detecções como falha automática.\n\nTransição: Vamos demonstrar o processamento em execução.");
  say(s, [
    "Coleta da TMDB iniciada em 01/12/2026, às 16:29 (Brasília): 5 páginas do Discover a cada 30 minutos.",
    "Análises previstas após 24h (02/12) e 48h (03/12).",
    "Dados reais e simulados são analisados separadamente.",
  ], { x: L, y: 1.55, w: CW, h: 1.9, size: 20, gap: 10 });
  // bloco reservado — RESULTADOS PENDENTES (preencher a partir do documento 09)
  s.addShape(S.ROUNDED_RECTANGLE, { x: L, y: 3.55, w: CW, h: 3.15, rectRadius: 0.05, fill: { color: P.amberTint }, line: { color: P.amber, width: 1.75, dashType: "dash" } });
  text(s, "RESULTADOS PENDENTES", { x: L + 0.35, y: 3.75, w: 6, h: 0.45, size: 20, bold: true, color: P.amber });
  const pend = [
    "Duração efetiva da coleta",
    "Observações válidas e distintas",
    "Filmes distintos acompanhados",
    "Eventos S01 · S02 · S03 · S05",
    "Principal achado sobre os indicadores",
  ];
  pend.forEach((p, i) => {
    text(s, p, { x: L + 0.35, y: 4.35 + i * 0.44, w: 6.5, h: 0.4, size: 18, color: P.ink });
    text(s, "pendente", { x: 7.6, y: 4.35 + i * 0.44, w: 2.5, h: 0.4, size: 18, bold: true, color: P.amber });
  });
  text(s, "Preencher com o documento 09.", { x: 10.0, y: 6.2, w: 2.45, h: 0.35, size: 13, italic: true, color: P.amber, align: "right" });
}

// =================================================================== DEMONSTRAÇÃO
{
  const s = add("CONTEUDO", "Resultados", "Demonstração: simulação com as mesmas topologias",
    "Preparação (antes da apresentação): reset do ambiente simulado (sh scripts/reset-sim.sh), imagem já construída, brokers saudáveis, subir só o processamento e o dashboard (docker compose --profile sim up -d streams-sim dashboard-sim) e abrir http://localhost:8080. Na hora da demo, iniciar o simulador: docker compose --profile sim up -d simulator. Ensaiar essa sequência antes: ela ainda não foi executada exatamente dessa forma. Não resetar o ambiente real. Não depender da TMDB nem da internet.\n\nRoteiro (≈3 min): (1) Estamos no modo simulado; o produtor envia apenas observações primitivas e a mesma aplicação Streams calcula os resultados. (2) Primeiro Trending: valores anterior e atual e critérios atingidos. (3) S02 e S05 aparecem após o fechamento das janelas; na divergência, dois intervalos e a sobreposição. (4) S03 no final: queda e crescimento do mesmo filme, ordenados por Before, recuperação de 75%. (5) Totais: 24 eventos — 1 Trending, 11 Surge, 1 Resurgence, 11 Divergence; o controle não gera alertas; janelas e pares podem representar o mesmo comportamento. O dashboard apenas apresenta os resultados publicados pelo processamento CEP.\n\nSe atrasar ou falhar: usar a captura do slide de apoio “Plano B” e dizer que é de uma execução anterior verificada (01/12/2026). Não executar build nem depurar ao vivo. Se o total divergir, informar o observado sem inventar explicação.\n\nTransição: A demonstração confirma o funcionamento no cenário controlado; precisamos distinguir isso das limitações do sistema.");
  const steps = [
    "O simulador envia só observações; o Kafka Streams calcula os eventos.",
    "S01: conferimos os valores anterior e atual e os critérios atingidos.",
    "S02 e S05 aparecem quando as janelas fecham; a S05 mostra os dois intervalos.",
    "S03 chega por último: queda, recuperação de 75% e relação Before.",
    "Total esperado: 24 eventos. O filme de controle não gera alertas.",
  ];
  steps.forEach((t, i) => {
    const y = 1.65 + i * 0.88;
    s.addText(String(i + 1), { shape: S.OVAL, x: L, y, w: 0.6, h: 0.6, fill: { color: P.navy }, line: { color: P.navy }, fontSize: 20, bold: true, color: P.white, align: "center", valign: "middle", margin: 0 });
    text(s, t, { x: L + 0.9, y, w: 11.0, h: 0.6, size: 22, valign: "middle" });
  });
  text(s, "Dashboard do ambiente simulado em localhost:8080. Plano B: captura de execução verificada (slide de apoio).", { x: L, y: 6.2, w: CW, h: 0.4, size: 16, color: P.muted });
}

// =================================================================== CONCLUSÃO
pres.addSection({ title: "Encerramento" });
{
  const s = add("ESCURO", "Encerramento", "",
    "Fala (≈40s): Concluímos a migração do evento original e implementamos outras três situações de interesse. Utilizamos operações stateless e stateful, janelas temporais, joins e duas relações de Allen, com visualização web dos resultados. A solução mantém limitações intencionais: janelas sobrepostas podem gerar múltiplas confirmações, a entrega é at-least-once e o conjunto de filmes do Discover pode variar. Além disso, nossos limiares são hipóteses de negócio, não valores calibrados para o mercado. A validação sintética demonstra a lógica implementada; a observação real complementa essa avaliação.\n\nTransição: Se esse protótipo evoluísse para um produto, essas limitações orientariam as próximas decisões.\n\nDomínio: não tratar ausência de detecções reais como falha automática. O horizonte da S03 (até 7 dias) é maior que 48h de coleta. eventId determinístico permite reconhecer repetições físicas do at-least-once. Revisar a última frase deste slide após o documento 09.");
  text(s, "Conclusão", { x: L, y: 0.55, w: CW, h: 0.9, size: 40, bold: true, color: P.white });
  const col = (x, title, color, items) => {
    text(s, title, { x, y: 1.75, w: 5.6, h: 0.5, size: 22, bold: true, color });
    say(s, items, { x, y: 2.4, w: 5.6, h: 3.4, size: 19, gap: 12, color: P.white });
  };
  col(L, "O que entregamos", "86EFAC", [
    "A regra do Projeto 1 e três situações novas, numa única aplicação Kafka Streams.",
    "Operações sem estado e com estado, janelas Hopping e Tumbling e joins.",
    "Duas relações de Allen: Before (S03) e Overlaps (S05).",
    "Um dashboard web que apenas apresenta os resultados.",
  ]);
  col(6.95, "Limitações conhecidas", "FDBA74", [
    "Janelas e pares sobrepostos podem gerar vários eventos para o mesmo fenômeno.",
    "A entrega é at-least-once: repetições físicas são possíveis.",
    "Os filmes retornados pelo Discover variam entre coletas.",
    "Os limiares são hipóteses de negócio, não valores calibrados.",
  ]);
  text(s, "Validação lógica com dados simulados não é validação de mercado. O experimento com dados reais está em andamento.", { x: L, y: 6.0, w: CW, h: 0.8, size: 19, bold: true, color: P.white });
}

// =================================================================== PRODUÇÃO
{
  const s = add("CONTEUDO", "Encerramento", "Do protótipo acadêmico ao produto",
    "Fala (≈60s): Em produção, começaríamos pelos requisitos de confiabilidade e qualidade dos dados. Avaliaríamos exactly-once no processamento Kafka e idempotência nos consumidores, porque a garantia do Kafka não resolve automaticamente efeitos externos. Também ampliaríamos os testes de falhas, inclusive perda do estado local. Na parte analítica, usaríamos dados históricos para calibrar limiares e definiríamos uma política de cobertura do catálogo. Se o produto exigisse um alerta por comportamento, precisaríamos especificar como consolidar janelas e pares em episódios. Na operação, dimensionaríamos partições e instâncias com testes de carga, métricas e alertas, e definiríamos uma política para registros inválidos. Poderíamos persistir a projeção do dashboard conforme os requisitos. Gestão de segredos e controle de acesso também seriam necessários. Essas são evoluções possíveis, não funcionalidades que implementamos. Priorizamos uma arquitetura simples, capaz de demonstrar os conceitos de CEP com decisões que conseguimos justificar.\n\nDomínio: exactly-once v2 cobre o escopo transacional do Kafka, não uma API externa. Mais instâncias não garantem ganho linear: partições e distribuição de chaves importam. Banco externo não substitui obrigatoriamente os State Stores. DLQ depende de política de tratamento e reprocessamento. Consolidar episódios muda a semântica de negócio. Nada aqui altera o escopo entregue.");
  text(s, "HOJE", { x: 3.55, y: 1.5, w: 3.6, h: 0.4, size: 15, bold: true, color: P.muted });
  text(s, "EVOLUÇÃO POSSÍVEL (não implementada)", { x: 7.85, y: 1.5, w: 4.8, h: 0.4, size: 15, bold: true, color: P.violet });
  const rows = [
    ["Confiabilidade", "Entrega at-least-once; recuperação testada em um cenário.", "Avaliar exactly-once v2 e idempotência; testar perda de estado."],
    ["Qualidade analítica", "Limiares hipotéticos; vários eventos por fenômeno.", "Calibrar com dados históricos; especificar episódios."],
    ["Operação", "Uma instância por ambiente e logs básicos.", "Dimensionar por partições; métricas e alertas."],
    ["Produto e segurança", "Projeção do dashboard em memória; configuração local.", "Persistência conforme requisitos; gestão de segredos e acesso."],
  ];
  rows.forEach(([axis, today, next], i) => {
    const y = 2.0 + i * 1.08;
    if (i) s.addShape(S.LINE, { x: L, y: y - 0.12, w: CW, h: 0, line: { color: P.line, width: 1 } });
    text(s, axis, { x: L, y, w: 2.7, h: 0.85, size: 20, bold: true, color: P.navy, valign: "middle" });
    text(s, today, { x: 3.55, y, w: 3.75, h: 0.85, size: 17, color: P.ink, valign: "middle" });
    seg(s, 7.35, y + 0.42, 7.7, y + 0.42, { color: P.violet, width: 2 });
    text(s, next, { x: 7.85, y, w: 4.78, h: 0.85, size: 17, color: P.violet, valign: "middle" });
  });
  text(s, "Propostas condicionadas aos requisitos do produto. Nada aqui faz parte do escopo entregue.", { x: L, y: 6.4, w: CW, h: 0.4, size: 16, italic: true, color: P.muted });
}

// =================================================================== APOIO A1 operadores
pres.addSection({ title: "Apoio à defesa" });
{
  const s = add("APOIO", "Apoio à defesa", "Operadores da DSL: stateless × stateful",
    "Use para responder: por que aggregate e não reduce/count; por que toStream; por que mapValues e selectKey; groupByKey sempre reparticiona? (não: a entrada já está chaveada por movieId; o repartition aparece antes dos joins, depois do selectKey). Referências: Aula 6 parte 1 p.18; parte 2 pp.23, 27, 34–35.");
  const H = (t) => ({ text: t, options: { bold: true, color: P.white, fill: { color: P.navy } } });
  const sf = (t) => ({ text: t, options: { bold: true, color: P.orange, fill: { color: P.orangeTint } } });
  const sl = (t) => ({ text: t, options: { bold: true, color: P.blue } });
  const ot = (t) => ({ text: t, options: { color: P.muted } });
  s.addTable([
    [H("Operador"), H("Papel no projeto"), H("Estado"), H("Onde")],
    ["stream", "lê o tópico de observações e desserializa (JSON estrito)", ot("fonte"), "entrada"],
    ["filter", "valida observações; seleciona comportamentos; aplica Allen", sl("stateless"), "todas"],
    ["groupByKey", "agrupa pela chave existente (movieId), sem reparticionar", ot("agrupamento"), "S01, S02/S05, S03"],
    ["windowedBy", "define as janelas Hopping 24h/6h ou Tumbling 24h, grace 1h", ot("configuração"), "S02/S05, S03"],
    ["aggregate", "TrendState (S01) ou resumo da janela por chave/janela", sf("stateful"), "S01, S02/S05, S03"],
    ["suppress", "segura atualizações até a janela fechar (buffer em memória com changelog)", sf("stateful"), "S02/S05, S03"],
    ["toStream", "transforma as atualizações da KTable em registros", ot("conversão"), "todas"],
    ["mapValues", "copia limites da janela; monta o evento com evidências", sl("stateless"), "todas"],
    ["selectKey", "troca Windowed<movieId> por movieId antes do Join", sl("stateless"), "S02/S05, S03"],
    ["join", "Inner Join stream-stream (±24h ou ±7 dias, grace 26h)", sf("stateful"), "S05, S03"],
    ["peek / to", "log da detecção / publicação no tópico de saída", ot("log / sink"), "todas"],
  ], { x: 0.5, y: 1.2, w: 12.33, colW: [1.7, 6.6, 1.7, 2.33], rowH: 0.45, fontSize: 14, color: P.ink, border: { type: "solid", pt: 0.75, color: P.line }, valign: "middle" });
}

// =================================================================== APOIO A2 tempo e janelas
{
  const s = add("APOIO", "Apoio à defesa", "Tempo, janelas, grace e Suppress",
    "Use para responder: o que fecha uma janela? (o stream-time alcançar fim + grace; não o relógio de parede). Grace e retenção são a mesma coisa? (não: aceitação tardia × conservação do estado). Por que não Sliding ou Session? (o domínio foi definido por períodos fixos). Exemplo de aula: eventos 10:00, 10:05, 10:02 chegam nessa ordem; stream-time 10:00, 10:05, 10:05. Referências: parte 3 pp.2–9; parte 2, stream-time.");
  card(s, { x: 0.5, y: 1.2, w: 5.6, h: 3.6, fill: P.soft, title: "Conceitos", size: 14, gap: 5, lines: [
    "Event-time: instante da observação (timestamp do registro).",
    "Stream-time: maior event-time já processado pela tarefa; só avança quando chegam registros.",
    "Grace (1h): tolerância a atraso enquanto a janela está aberta.",
    "Suppress: libera um único resultado por janela, quando o stream-time ≥ fim + grace.",
    "Retenção (48h): por quanto tempo o resumo fica guardado — não é grace.",
    "Janela nominal [início, fim) ≠ intervalo observado (1ª e última observação).",
  ] });
  text(s, "Exemplo: janela [06/01 00h, 07/01 00h)", { x: 6.45, y: 1.2, w: 6.3, h: 0.35, size: 15, bold: true, color: P.navy });
  const X = timeAxis(6.65, 12.6, 22, 50);
  bar(s, X, 24, 48, 1.75, 0.45, { text: "janela aberta: aceita registros", fill: P.orangeTint, line: P.orangeMid, color: P.orange, bold: true, size: 12 });
  bar(s, X, 48, 49, 1.75, 0.45, { fill: P.amberTint, line: P.amber, dash: "dash" });
  bar(s, X, 49, 50, 1.75, 0.45, { text: "", fill: P.soft, line: P.line });
  ticks(s, X, 2.35, [{ t: 24, label: "06/01 00h" }, { t: 36, label: "06/01 12h" }, { t: 48, label: "07/01 00h" }], 12);
  text(s, "grace", { x: X(48) - 0.2, y: 1.45, w: 0.6, h: 0.28, size: 11, bold: true, color: P.amber });
  card(s, { x: 6.45, y: 2.9, w: 6.38, h: 1.9, fill: P.white, line: P.line, size: 13, gap: 4, lines: [
    "Registro de 06/01 23h chegando com stream-time em 07/01 00h30: aceito (dentro do grace).",
    "Stream-time chega a 07/01 01h: a janela fecha e o Suppress emite o resultado final.",
    "Registro atrasado depois disso: descartado para essa janela.",
    { text: "Sem registros novos, a janela não fecha — por isso uma janela positiva do cenário S03 ficou aberta no fim da simulação.", color: P.muted },
  ] });
  const H = (t) => ({ text: t, options: { bold: true, color: P.white, fill: { color: P.navy } } });
  s.addTable([
    [H("Janela"), H("Semântica"), H("Uso no projeto")],
    ["Tumbling", "tamanho fixo, consecutivas, sem sobreposição", "S03 (dias UTC)"],
    ["Hopping", "tamanho fixo, avanço menor que o tamanho (sobrepostas)", "S02 e S05 (24h, avanço 6h)"],
    ["Sliding", "definida pela diferença entre timestamps", "não necessária: períodos fixos"],
    ["Session", "duração variável, separada por inatividade", "não corresponde ao comportamento"],
  ], { x: 0.5, y: 4.95, w: 12.33, colW: [1.8, 6.0, 4.53], rowH: 0.38, fontSize: 13, color: P.ink, border: { type: "solid", pt: 0.75, color: P.line }, valign: "middle" });
}

// =================================================================== APOIO A3 join × Allen
{
  const s = add("APOIO", "Apoio à defesa", "O Join seleciona candidatos; Allen verifica a relação",
    "Use para responder: o Join já implementa Allen? (não: chave + distância entre os fins geram candidatos; o filter Allen compara os quatro extremos observados). Por que Before não aceita igualdade? (igualdade é Meets). Qualquer sobreposição serve na S05? (não: Overlaps é direcional e estrito). Por que grace de 26h no join? (os resumos chegam ao join depois do fechamento, com timestamp antigo; margem de engenharia validada nos cenários, não garantia universal; o horizonte de negócio continua 24h/7 dias). Referências: Aula 5 pp.15–18; parte 3 pp.22–25.");
  card(s, { x: 0.5, y: 1.2, w: 5.1, h: 5.65, fill: P.soft, title: "Duas etapas diferentes", size: 14, gap: 6, lines: [
    { text: "1. Inner Join (stateful)", bold: true, color: P.orange },
    "Mesmo movieId e timestamps dos resumos (fins observados) a no máximo ±24h (S05) ou ±7 dias (S03).",
    "É simétrico: não sabe qual intervalo veio primeiro.",
    "Guarda os candidatos dos dois lados em join stores; grace 26h.",
    { text: "2. filter Allen (stateless)", bold: true, color: P.violet },
    "Compara os quatro extremos observados (1ª e última observação), não as fronteiras nominais das janelas.",
    "Before (S03): A.fim < B.início.",
    "Overlaps (S05): A.início < B.início < A.fim < B.fim.",
  ] });
  text(s, "Relações de Allen entre A (azul) e B (laranja)", { x: 5.95, y: 1.2, w: 6.9, h: 0.35, size: 15, bold: true, color: P.navy });
  const rel = [
    ["Before", [0, 3], [4, 7], "aceita na S03"],
    ["Meets", [0, 4], [4, 7], "rejeitada"],
    ["Overlaps", [0, 4], [3, 7], "aceita na S05"],
    ["Equals", [1, 5], [1, 5], "rejeitada (mesma janela)"],
    ["During", [2, 4], [0, 7], "rejeitada"],
    ["Overlapped-by", [3, 7], [0, 4], "rejeitada (B antes de A)"],
  ];
  const X = timeAxis(7.65, 10.65, 0, 7);
  rel.forEach(([name, a, b, verdict], i) => {
    const y = 1.7 + i * 0.85;
    text(s, name, { x: 5.95, y: y + 0.12, w: 1.6, h: 0.4, size: 14, bold: true, color: P.ink });
    bar(s, X, a[0], a[1], y + 0.05, 0.26, { fill: P.blueTint, line: P.blue, text: "A", size: 10, bold: true, color: P.blueDark });
    bar(s, X, b[0], b[1], y + 0.37, 0.26, { fill: P.orangeTint, line: P.orangeMid, text: "B", size: 10, bold: true, color: P.orange });
    const ok = verdict.startsWith("aceita");
    chip(s, verdict, { x: 10.85, y: y + 0.13, w: 1.98, h: 0.4, fill: ok ? P.greenTint : P.redTint, line: ok ? P.green : P.red, color: ok ? P.green : P.red, size: 11 });
  });
}

// =================================================================== APOIO A4 topologia física
{
  const s = add("APOIO", "Apoio à defesa", "Topologia física: subtopologias, State Stores e tópicos internos",
    "Use para responder: uma topologia ou quatro? (uma topologia lógica, três ramificações, quatro saídas; os repartitions criam três subtopologias físicas). Repartition × changelog: repartition redistribui registros por chave; changelog registra as mudanças de estado para reconstrução. Os stores do aggregate e dos joins são persistentes (RocksDB, padrão do Kafka Streams); os buffers do Suppress ficam em memória; todos têm changelog. Saída real do Topology.describe() no relatório 08, apêndice A.");
  const sub = (x, y, w, h, title, lines) => {
    s.addShape(S.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.05, fill: { color: "FAFBFD" }, line: { color: P.navy, width: 1.5, dashType: "dash" } });
    text(s, title, { x: x + 0.15, y: y + 0.1, w: w - 0.3, h: 0.32, size: 14, bold: true, color: P.navy });
    text(s, lines.map((l, i, a) => ({ text: l, options: { breakLine: i < a.length - 1 } })), { x: x + 0.15, y: y + 0.48, w: w - 0.3, h: h - 0.55, size: 12, color: P.ink, paraSpaceAfter: 3 });
  };
  sub(0.5, 1.2, 5.2, 3.6, "Subtopologia 0 · entrada e agregações", [
    "read-observations → validate-observation",
    "S01: s01-compare-with-previous → … → s01-write",
    "Hopping: hopping-aggregate → hopping-final-result → … → hopping-key-by-movie",
    "Tumbling: tumbling-aggregate → tumbling-final-result → … → tumbling-key-by-movie",
    "S02: s02-filter-popularity-surge → s02-write",
    "Sinks para 4 tópicos de repartition (lados dos joins)",
  ]);
  sub(6.75, 1.2, 6.08, 1.7, "Subtopologia 1 · Join da S05", [
    "s05-join (this/other) → s05-filter-allen-overlaps → s05-write",
  ]);
  sub(6.75, 3.1, 6.08, 1.7, "Subtopologia 2 · Join da S03", [
    "s03-join (this/other) → s03-filter-allen-before-and-recovery → s03-write",
  ]);
  path(s, [[5.7, 3.0], [6.45, 3.0], [6.45, 2.05], [6.75, 2.05]], { color: P.blue, width: 1.5 });
  path(s, [[6.45, 3.0], [6.45, 3.95], [6.75, 3.95]], { color: P.blue, width: 1.5 });
  text(s, "repartition", { x: 5.72, y: 3.05, w: 0.72, h: 0.26, size: 9, color: P.blue });
  card(s, { x: 0.5, y: 5.0, w: 6.0, h: 1.9, fill: P.orangeTint, title: "State Stores (todos com changelog)", titleSize: 14, size: 12, gap: 1, lines: [
    "s01-previous-observation-store (persistente)",
    "hopping-summary-store · tumbling-summary-store (persistentes)",
    "hopping-final-result-store · tumbling-final-result-store (Suppress, em memória)",
    "s05-join-store (this/other) · s03-join-store (this/other) (persistentes)",
  ] });
  card(s, { x: 6.75, y: 5.0, w: 6.08, h: 1.9, fill: P.blueTint, title: "Tópicos internos por ambiente", titleSize: 14, size: 13, gap: 2, lines: [
    "9 changelogs + 4 repartitions, prefixados pelo application.id",
    "(movie-monitor-v2-sim-… ou movie-monitor-v2-live-…)",
    "Nenhum tópico de negócio intermediário entre as etapas.",
  ] });
}

// =================================================================== APOIO A5 por que 24
{
  const s = add("APOIO", "Apoio à defesa", "Por que exatamente 24 eventos na simulação",
    "Use para responder: 24 eventos são 24 fenômenos? (não: são resultados por janela e por par; janelas sobrepostas e pares múltiplos podem representar o mesmo comportamento). Por que 11 S05? 4 janelas A × 5 janelas B = 20 combinações; passam 11. As outras caem por Equals (mesma janela), Overlapped-by (B começa antes de A), Before (B começa depois que A termina) ou fins a mais de 24h (barrados no próprio Join). Os números foram calculados antes da execução por uma ferramenta auxiliar e conferidos pelo teste simulatorScenariosProduceTheExpectedCompositeEvents.");
  const H = (t) => ({ text: t, options: { bold: true, color: P.white, fill: { color: P.navy } } });
  s.addTable([
    [H("Filme sintético"), H("Comportamento simulado"), H("Eventos"), H("Por quê")],
    ["900001 · S01", "salto único: P 20→25, V 100→200, R 7,7→8,2", "S01 = 1", "único par consecutivo com ≥ 2 critérios"],
    ["900002 · S02", "P 40 → 85 ao longo de 06/01", "S02 = 4", "4 janelas Hopping positivas e fechadas"],
    ["900003 · S05", "surto de popularidade + queda de nota com +250 votos", "S02 = 4 · S05 = 11", "4 janelas A × 5 janelas B = 20 pares; 11 em Overlaps estrito"],
    ["900004 · S03", "queda 100→40 (06/01); alta 41→85 (09/01)", "S03 = 1 · S02 = 3", "a 4ª janela positiva fecharia em 10/01 07h; a simulação termina em 10/01 02h"],
    ["900005 · controle", "P, R e V constantes", "0", "nenhuma variação"],
    [{ text: "Total", options: { bold: true } }, "", { text: "24", options: { bold: true, color: P.green } }, "1 + 11 + 1 + 11"],
  ], { x: 0.5, y: 1.2, w: 12.33, colW: [2.0, 4.1, 2.0, 4.23], rowH: 0.62, fontSize: 14, color: P.ink, border: { type: "solid", pt: 0.75, color: P.line }, valign: "middle" });
  card(s, { x: 0.5, y: 5.75, w: 12.33, h: 1.1, fill: P.soft, size: 14, gap: 2, lines: [
    { text: "24 registros não são 24 fenômenos independentes: há um resultado por janela fechada positiva ou por par válido.", bold: true },
    { text: "Com avanço de 1h, o mesmo cenário S05 geraria 22 eventos S02 e 400 pares — motivo da escolha do avanço de 6h.", color: P.muted },
  ] });
}

// =================================================================== APOIO A6 plano B da demonstração
{
  const s = add("APOIO", "Apoio à defesa", "Plano B da demonstração: execução verificada",
    "Usar somente se a demonstração ao vivo atrasar ou falhar. Dizer explicitamente: esta é uma captura de uma execução anterior verificada, em 01/12/2026, no ambiente simulado. Não alegar execução ao vivo.");
  const ih = 5.4, iw = ih * 1440 / 1250;
  s.addImage({ path: "assets/dashboard-sim-top.png", x: (13.333 - iw) / 2, y: 1.2, w: iw, h: ih, altText: "Dashboard do ambiente simulado com 5 filmes, 1.225 observações e 24 eventos compostos" });
  text(s, "Captura de execução anterior (01/12/2026), ambiente simulado: 5 filmes · 1.225 observações · 24 eventos compostos.", { x: 0.5, y: 6.65, w: 12.33, h: 0.3, size: 12, color: P.muted, align: "center" });
}

(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log(`Escrito ${OUT} (${slides.length} slides)`);
})();
