const $ = (selector) => document.querySelector(selector);
const number = new Intl.NumberFormat("pt-BR");
const safe = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
const typeClass = (type) => String(type || "").toLowerCase();
const hiddenEventTypes = new Set(["MOVIE_UPDATE", "HIGH_RATING", "HIGH_POPULARITY"]);
const compositeEventTypes = new Set(["MOVIE_TRENDING", "POPULARITY_SURGE", "HIGH_RATING_STREAK", "POPULARITY_RATING_OVERLAP"]);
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
  $("#stat-events").textContent = number.format(stats.eventsObserved);
  $("#stat-trending").textContent = number.format(stats.trendingMovies);
  $("#stat-new").textContent = number.format(stats.newMovies);
}

function movieSignals(movie) {
  const labels = [
    movie.trending && ["Tendência", "trending"],
    movie.highRating && ["Nota alta", "high-rating"],
    movie.highPopularity && ["Popular", "high-popularity"],
    ...(movie.streamSignals || []).filter((type) => type !== "MOVIE_TRENDING").map((type) => [type.replaceAll("_", " "), typeClass(type)])
  ].filter(Boolean);
  return labels.slice(0, 3).map(([label, color]) => `<span class="signal-tag ${safe(color)}">${safe(label)}</span>`).join("") || '<span class="no-signal">Sem alertas no momento</span>';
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
  const newestUpdate = movies.reduce((latest, movie) => Math.max(latest, new Date(movie.lastUpdate || 0).getTime()), 0);
  const ageSeconds = newestUpdate ? Math.max(0, Math.floor((Date.now() - newestUpdate) / 1000)) : Infinity;
  const note = $("#update-note");
  note.classList.toggle("stale", ageSeconds > 15);
    note.textContent = !newestUpdate ? "Aguardando dados de filmes" : ageSeconds > 15
    ? `Sem atualização de filmes há ${relativeTime(new Date(newestUpdate).toISOString()).replace("há ", "")}`
    : `Dados recebidos há ${ageSeconds}s · lote a cada 5s`;
  $("#movie-count-label").textContent = `${number.format(filtered.length)} ${filtered.length === 1 ? "filme" : "filmes"}`;
  if (!filtered.length) {
    $("#movie-grid").innerHTML = `<div class="empty-state">${query ? "Nenhum filme encontrado." : mode !== "all" ? "Nenhum filme corresponde a este filtro." : "Aguardando eventos de filmes…"}</div>`;
    return;
  }
  $("#movie-grid").innerHTML = filtered.map((movie) => {
    const rating = Math.max(0, Math.min(10, Number(movie.rating) || 0));
    const popularity = Math.max(0, Math.min(100, Number(movie.popularity) || 0));
    const year = movie.releaseDate ? String(movie.releaseDate).slice(0, 4) : "";
    const initials = safe(movie.title.split(/\s+/).filter(Boolean).slice(0, 2).map((part) => part[0]).join("").toUpperCase());
    return `<article class="movie-card">
      <div class="card-main"><div class="movie-poster" aria-hidden="true">${initials}</div><div class="movie-title-wrap"><h3 title="${safe(movie.title)}">${safe(movie.title)}</h3><span class="movie-year">${safe(year)}</span></div><span class="rating-pill">★ ${rating.toFixed(1)}</span></div>
      <div class="popularity-line"><span>Popularidade</span><strong>${Number(movie.popularity || 0).toFixed(1)}</strong></div>
      <div class="meter"><span style="width:${popularity}%"></span></div>
      <div class="movie-details"><span>${number.format(movie.voteCount || 0)} votos</span><span>Atualizado ${safe(relativeTime(movie.lastUpdate))}</span></div>
      <div class="signals">${movieSignals(movie)}</div>
    </article>`;
  }).join("");
}

function renderEvents(events) {
  const mode = $("#event-filter").value;
  const signals = events.filter((event) => !hiddenEventTypes.has(event.type))
    .filter((event) => mode === "all" || (mode === "composite" ? compositeEventTypes.has(event.type) : event.type === mode))
    .slice(0, 8);
  if (!signals.length) {
    $("#recent-events").innerHTML = '<div class="empty-state">Aguardando alertas do Kafka Streams…</div>';
    return;
  }
  $("#recent-events").innerHTML = signals.map((event) => `<article class="activity-row ${typeClass(event.type)}">
    <span class="activity-dot"></span><time>${safe(clockTime(event.timestamp))}</time>
    <div class="activity-copy"><strong>${safe(event.title)}</strong><span>${safe(event.type.replaceAll("_", " "))}</span></div>
    <span class="activity-description">${safe(event.summary)}</span>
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
