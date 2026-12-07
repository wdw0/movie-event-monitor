const $ = (selector) => document.querySelector(selector);
const number = new Intl.NumberFormat("pt-BR");
const safe = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
const typeClass = (type) => String(type || "").toLowerCase();
const typeLabels = {
  MOVIE_TRENDING: "S01 · Tendência",
  POPULARITY_SURGE: "S02 · Surto de popularidade",
  MOVIE_RESURGENCE: "S03 · Ressurgimento",
  MOVIE_RECEPTION_DIVERGENCE: "S05 · Recepção divergente"
};
const compositeEventTypes = new Set(Object.keys(typeLabels));
const decimal = (value, digits = 2) => Number(value ?? 0).toLocaleString("pt-BR", { maximumFractionDigits: digits });
// Instantes de negócio (event-time) em UTC: no modo simulado eles não coincidem com o relógio real.
const instant = (value) => value
  ? new Date(value).toLocaleString("pt-BR", { timeZone: "UTC", day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" }) + " UTC"
  : "—";
let latestMovies = [];

const savedTheme = localStorage.getItem("movie-monitor-theme");
if (savedTheme === "light") document.body.classList.add("light-theme");
function updateThemeButton() {
  const light = document.body.classList.contains("light-theme");
  $("#theme-toggle").textContent = light ? "☾ Modo noturno" : "☀ Modo claro";
  $("#theme-toggle").setAttribute("aria-pressed", String(!light));
}

function relativeTime(value) {
  if (!value) return "—";
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000));
  if (seconds < 60) return `há ${seconds}s`;
  if (seconds < 3600) return `há ${Math.floor(seconds / 60)} min`;
  if (seconds < 86400) return `há ${Math.floor(seconds / 3600)} h`;
  return new Date(value).toLocaleDateString("pt-BR");
}

function clockTime(value) {
  return value ? new Date(value).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit", second: "2-digit" }) : "—";
}

async function get(path) {
  const response = await fetch(path, { cache: "no-store" });
  if (!response.ok) throw new Error(`${path} retornou ${response.status}`);
  return response.json();
}

function renderStats(stats) {
  $("#stat-movies").textContent = number.format(stats.moviesTracked);
  $("#stat-events").textContent = number.format(stats.observations);
  $("#stat-trending").textContent = number.format(stats.trendingMovies);
  $("#stat-composite").textContent = number.format(stats.compositeEvents);
  const simulated = stats.mode === "sim";
  const pill = $("#mode-pill");
  pill.textContent = simulated ? "Ambiente SIMULADO" : "Ambiente REAL · TMDB";
  pill.classList.toggle("simulated", simulated);
  $("#footer-source").textContent = `Fonte: ${simulated ? "simulador determinístico (dados fictícios)" : "TMDB Discover (This product uses the TMDB API but is not endorsed or certified by TMDB)"} · ${stats.inputTopic} → ${stats.outputTopic}`
    + (stats.duplicatesIgnored ? ` · ${number.format(stats.duplicatesIgnored)} repetições ignoradas` : "");
  for (const [type, label] of Object.entries(typeLabels)) {
    const option = document.querySelector(`#event-filter option[value="${type}"]`);
    if (option) option.textContent = `${label} (${number.format(stats.eventsByType?.[type] || 0)})`;
  }
}

function movieSignals(movie) {
  const labels = [
    movie.trending && [typeLabels.MOVIE_TRENDING, "trending"],
    ...(movie.streamSignals || []).filter((type) => type !== "MOVIE_TRENDING").map((type) => [typeLabels[type] || type, typeClass(type)])
  ].filter(Boolean);
  return labels.map(([label, color]) => `<span class="signal-tag ${safe(color)}">${safe(label)}</span>`).join("") || '<span class="no-signal">Nenhum evento composto</span>';
}

function renderMovies(movies) {
  latestMovies = movies;
  const query = $("#movie-search").value.trim().toLocaleLowerCase("pt-BR");
  const mode = $("#movie-filter").value;
  const filtered = movies.filter((movie) => {
    const matchesQuery = movie.title.toLocaleLowerCase("pt-BR").includes(query);
    const matchesMode = mode === "all" || (mode === "trending" && movie.trending)
      || (mode === "composite" && (movie.streamSignals || []).some((type) => compositeEventTypes.has(type)));
    return matchesQuery && matchesMode;
  });
  const newestUpdate = movies.reduce((latest, movie) => Math.max(latest, new Date(movie.receivedAt || 0).getTime()), 0);
  const ageSeconds = newestUpdate ? Math.max(0, Math.floor((Date.now() - newestUpdate) / 1000)) : Infinity;
  const note = $("#update-note");
  note.classList.toggle("stale", ageSeconds > 15);
    note.textContent = !newestUpdate ? "Aguardando dados de filmes" : ageSeconds > 15
    ? `Sem atualização de filmes há ${relativeTime(new Date(newestUpdate).toISOString()).replace("há ", "")}`
    : `Dados recebidos há ${ageSeconds}s`;
  $("#movie-count-label").textContent = `${number.format(filtered.length)} ${filtered.length === 1 ? "filme" : "filmes"}`;
  if (!filtered.length) {
    $("#movie-grid").innerHTML = `<div class="empty-state">${query ? "Nenhum filme encontrado." : mode !== "all" ? "Nenhum filme corresponde a este filtro." : "Aguardando eventos de filmes…"}</div>`;
    return;
  }
  $("#movie-grid").innerHTML = filtered.map((movie) => {
    const rating = Math.max(0, Math.min(10, Number(movie.rating) || 0));
    const popularity = Math.max(0, Math.min(100, Number(movie.popularity) || 0));
    const year = movie.releaseDate ? String(movie.releaseDate).slice(0, 4) : "";
    const initials = safe(movie.title.replace(/^\[[^\]]*\]\s*/, "").split(/\s+/).filter(Boolean).slice(0, 2).map((part) => part[0]).join("").toUpperCase());
    return `<article class="movie-card">
      <div class="card-main"><div class="movie-poster" aria-hidden="true">${initials}</div><div class="movie-title-wrap"><h3 title="${safe(movie.title)}">${safe(movie.title)}</h3><span class="movie-year">${safe(year)}</span></div><span class="rating-pill">★ ${rating.toFixed(1)}</span></div>
      <div class="popularity-line"><span>Popularidade</span><strong>${Number(movie.popularity || 0).toFixed(1)}</strong></div>
      <div class="meter"><span style="width:${popularity}%"></span></div>
      <div class="movie-details"><span>${number.format(movie.voteCount || 0)} votos</span><span>Observado ${safe(instant(movie.lastUpdate))}</span></div>
      <div class="signals">${movieSignals(movie)}</div>
    </article>`;
  }).join("");
}

function observed(interval) {
  return interval ? `${instant(interval.firstObservedAt)} → ${instant(interval.lastObservedAt)}` : "—";
}

// Evidências enviadas pelo Kafka Streams em "details"; aqui apenas formatamos, sem reavaliar regras.
function evidence(event) {
  const d = event.details || {};
  switch (event.type) {
    case "MOVIE_TRENDING":
      return [`Popularidade ${decimal(d.previousPopularity)} → ${decimal(d.currentPopularity)} · votos ${number.format(d.previousVoteCount)} → ${number.format(d.currentVoteCount)} · nota ${decimal(d.previousRating)} → ${decimal(d.currentRating)}`,
        `Critérios atendidos: ${(d.matchedIndicators || []).join(", ")} · observações consecutivas ${instant(d.previousObservedAt)} → ${instant(d.observedAt)}`];
    case "POPULARITY_SURGE":
      return [`Popularidade ${decimal(d.initialPopularity)} → ${decimal(d.finalPopularity)} (+${decimal(d.absoluteGrowth)}; +${decimal(d.percentageGrowth)}%) · ${number.format(d.observationCount)} observações`,
        `Janela Hopping [${instant(d.windowStart)}, ${instant(d.windowEnd)}) · intervalo observado ${instant(d.firstObservedAt)} → ${instant(d.lastObservedAt)}`];
    case "MOVIE_RESURGENCE": {
      const a = d.popularityDecline || {}, b = d.popularityGrowth || {};
      return [`A: queda ${decimal(a.initialPopularity)} → ${decimal(a.finalPopularity)} BEFORE B: alta ${decimal(b.initialPopularity)} → ${decimal(b.finalPopularity)} · recuperação ${decimal(d.recoveryPercentage)}% da perda`,
        `A ${observed(a)} · B ${observed(b)}`];
    }
    case "MOVIE_RECEPTION_DIVERGENCE": {
      const a = d.popularitySurge || {}, b = d.ratingDecline || {};
      return [`A: popularidade ${decimal(a.initialPopularity)} → ${decimal(a.finalPopularity)} OVERLAPS B: nota ${decimal(b.initialRating)} → ${decimal(b.finalRating)}, votos ${number.format(b.initialVoteCount)} → ${number.format(b.finalVoteCount)}`,
        `A ${observed(a)} · B ${observed(b)} · sobreposição ${instant(d.overlapStart)} → ${instant(d.overlapEnd)}`];
    }
    default:
      return [JSON.stringify(d)];
  }
}

function renderEvents(events) {
  const mode = $("#event-filter").value;
  const signals = events.filter((event) => compositeEventTypes.has(event.type))
    .filter((event) => mode === "all" || event.type === mode)
    .slice(0, 30);
  if (!signals.length) {
    $("#recent-events").innerHTML = '<div class="empty-state">Aguardando eventos compostos do Kafka Streams…</div>';
    return;
  }
  $("#recent-events").innerHTML = signals.map((event) => `<article class="activity-row ${typeClass(event.type)}">
    <span class="activity-dot"></span><time title="Tempo de negócio (fim observado)">${safe(instant(event.timestamp))}</time>
    <div class="activity-copy"><strong>${safe(event.title)}</strong><span>${safe(typeLabels[event.type] || event.type)}</span></div>
    <div class="activity-description">${evidence(event).map((line) => `<span>${safe(line)}</span>`).join("")}</div>
  </article>`).join("");
}

function renderKafka(snapshot) {
  const pill = $("#health-pill");
  pill.classList.remove("pending", "online", "offline");
  pill.classList.add(snapshot.online ? "online" : "offline");
  $("#health-text").textContent = snapshot.online ? `${snapshot.connectedBrokers} brokers conectados` : "Kafka desconectado";
}

async function refresh() {
  try {
    const [health, stats, movies, events, kafka] = await Promise.all([
      get("/api/health"), get("/api/stats"), get("/api/movies"), get("/api/events"), get("/api/kafka")
    ]);
    renderStats(stats);
    renderMovies(movies);
    renderEvents(events);
    renderKafka(kafka);
    $("#last-refresh").textContent = `Atualizado às ${new Date().toLocaleTimeString("pt-BR")}`;
    if (!health.serviceOnline) $("#health-text").textContent = "Dashboard indisponível";
  } catch (error) {
    const pill = $("#health-pill");
    pill.classList.remove("pending", "online");
    pill.classList.add("offline");
    $("#health-text").textContent = "Dashboard indisponível";
    $("#last-refresh").textContent = error.message;
  }
}

$("#movie-search").addEventListener("input", () => renderMovies(latestMovies));
$("#movie-filter").addEventListener("change", () => renderMovies(latestMovies));
$("#event-filter").addEventListener("change", () => get("/api/events").then(renderEvents).catch(() => {}));
$("#theme-toggle").addEventListener("click", () => {
  document.body.classList.toggle("light-theme");
  localStorage.setItem("movie-monitor-theme", document.body.classList.contains("light-theme") ? "light" : "dark");
  updateThemeButton();
});
updateThemeButton();
document.addEventListener("keydown", (event) => {
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
    event.preventDefault();
    $("#movie-search").focus();
  }
});

refresh();
setInterval(refresh, 5000);
