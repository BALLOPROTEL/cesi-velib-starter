const statusLabels = {
  available: "Disponible",
  empty: "Vide",
  low_bikes: "Peu de vélos",
  full: "Plus de bornes",
  near_full: "Presque pleine",
  unknown: "Données indisponibles"
};
const numberFormat = new Intl.NumberFormat("fr-FR");
let stations = [];
let trendChart;
let fleetChart;
let map;
let mapMarkers;
let mapHasFitted = false;
let recommendationMarkers;

function showNumber(value) {
  return value == null ? "—" : numberFormat.format(value);
}

function stationIconColor(status) {
  return status === "available" ? "#5cddb0" : "#ff797e";
}

function stationInitial(name) {
  return (name || "V").trim().charAt(0).toUpperCase();
}

function initCharts() {
  if (typeof Chart === "undefined") return;
  Chart.defaults.color = "#8290a8";
  Chart.defaults.font.family = "'DM Sans', sans-serif";

  trendChart = new Chart(document.getElementById("trend-chart"), {
    type: "line",
    data: { labels: [], datasets: [
      { label: "Vélos disponibles", data: [], borderColor: "#48d8e8", backgroundColor: "rgba(72,216,232,.12)", fill: true, tension: .35, pointRadius: 2, pointHoverRadius: 5, borderWidth: 2 },
      { label: "Bornes libres", data: [], borderColor: "#9c8cff", backgroundColor: "rgba(156,140,255,.04)", fill: false, tension: .35, pointRadius: 2, pointHoverRadius: 5, borderWidth: 2 }
    ] },
    options: {
      responsive: true, maintainAspectRatio: false,
      interaction: { intersect: false, mode: "index" },
      plugins: { legend: { display: false }, tooltip: { backgroundColor: "#0c1524", borderColor: "#2a3950", borderWidth: 1, titleColor: "#dce7f6", bodyColor: "#a6b5c9", padding: 10 } },
      scales: {
        x: { grid: { display: false }, border: { display: false }, ticks: { maxTicksLimit: 7, color: "#70819a", font: { size: 8 } } },
        y: { beginAtZero: true, grid: { color: "rgba(160,180,210,.08)" }, border: { display: false }, ticks: { maxTicksLimit: 5, color: "#70819a", font: { size: 8 } } }
      }
    }
  });

  fleetChart = new Chart(document.getElementById("fleet-chart"), {
    type: "doughnut",
    data: { labels: ["Mécaniques", "Électriques"], datasets: [{ data: [0, 0], backgroundColor: ["#48d8e8", "#9c8cff"], borderColor: "#111b2c", borderWidth: 4, hoverOffset: 4 }] },
    options: { responsive: true, maintainAspectRatio: false, cutout: "76%", plugins: { legend: { display: false }, tooltip: { backgroundColor: "#0c1524", borderColor: "#2a3950", borderWidth: 1, padding: 9 } } }
  });
}

function initMap() {
  const element = document.getElementById("station-map");
  if (!element || typeof L === "undefined") return;
  map = L.map(element, { zoomControl: false }).setView([48.8566, 2.3522], 12);
  L.control.zoom({ position: "bottomright" }).addTo(map);
  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19, attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
  }).addTo(map);
  mapMarkers = L.layerGroup().addTo(map);
  recommendationMarkers = L.layerGroup().addTo(map);
}

function updateMap() {
  if (!map || !mapMarkers) return;
  mapMarkers.clearLayers();
  const coordinates = [];
  stations.forEach((station) => {
    if (typeof station.lat !== "number" || typeof station.lon !== "number") return;
    const color = stationIconColor(station.status);
    const marker = L.circleMarker([station.lat, station.lon], {
      radius: 5, color, fillColor: color, fillOpacity: .88, weight: 1, className: "station-pin"
    });
    marker.bindPopup(`<strong>${escapeHtml(station.name)}</strong><br>${showNumber(station.bikes)} vélo(s) · ${showNumber(station.docks)} borne(s) libre(s)<br>${statusLabels[station.status] || "Indisponible"}`);
    marker.addTo(mapMarkers);
    coordinates.push([station.lat, station.lon]);
  });
  if (!mapHasFitted && coordinates.length >= 1000) {
    map.fitBounds(coordinates, { padding: [14, 14], maxZoom: 12 });
    mapHasFitted = true;
  }
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (character) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  })[character]);
}

function updateWatchList() {
  const alerts = stations.filter((station) => station.status !== "available")
    .sort((a, b) => (a.bikes || 0) - (b.bikes || 0))
    .slice(0, 6);
  const list = document.getElementById("watch-list");
  if (!alerts.length) {
    list.innerHTML = '<div class="empty-state">Aucune station critique détectée.</div>';
    return;
  }
  list.innerHTML = alerts.map((station) => `
    <div class="watch-item">
      <span class="watch-icon" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="9"/><path d="M12 7v6M12 17h.01"/></svg></span>
      <div class="watch-copy"><strong>${escapeHtml(station.name)}</strong><small>${statusLabels[station.status] || "À surveiller"} · ${showNumber(station.docks)} borne(s) libre(s)</small></div>
      <span class="watch-value">${showNumber(station.bikes)} vélo${station.bikes === 1 ? "" : "s"}</span>
    </div>`).join("");
}

function updateStationTable() {
  const search = document.getElementById("station-search").value.trim().toLocaleLowerCase("fr");
  const filtered = stations.filter((station) =>
    `${station.name} ${station.station_id}`.toLocaleLowerCase("fr").includes(search)
  );
  const count = document.getElementById("table-count");
  const body = document.getElementById("station-rows");
  count.textContent = `${showNumber(filtered.length)} résultat(s)`;
  document.getElementById("table-summary").textContent = `${showNumber(filtered.length)} station(s) affichée(s)`;
  if (!filtered.length) {
    body.innerHTML = '<tr><td class="empty-state" colspan="7">Aucune station ne correspond à la recherche.</td></tr>';
    return;
  }
  body.innerHTML = filtered.slice(0, 100).map((station) => {
    const capacity = station.capacity || 0;
    const availability = capacity ? Math.min(100, Math.round(100 * (station.bikes || 0) / capacity)) : 0;
    return `<tr>
      <td><div class="station-name"><span class="station-avatar" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7"><circle cx="5" cy="17" r="3"/><circle cx="19" cy="17" r="3"/><path d="M5 17l4-7 4 7M9 10h5l5 7M13 6h3"/></svg></span><div><strong>${escapeHtml(station.name)}</strong><small>ID ${escapeHtml(station.station_id)}</small></div></div></td>
      <td><div class="availability-cell"><div class="availability-numbers"><span>${showNumber(station.bikes)} vélos</span><span>${capacity ? `${availability}%` : "—"}</span></div><div class="availability-track"><i style="width:${availability}%"></i></div></div></td>
      <td>${showNumber(station.bikes)}</td><td>${showNumber(station.mechanical)}</td><td>${showNumber(station.electric)}</td><td>${showNumber(station.docks)}</td>
      <td><span class="status-pill ${station.status}">${statusLabels[station.status] || "Inconnue"}</span></td>
    </tr>`;
  }).join("");
  if (filtered.length > 100) {
    document.getElementById("table-summary").textContent = `100 premières stations sur ${showNumber(filtered.length)} — affinez la recherche.`;
  }
}

function updateTrend(metrics) {
  const empty = document.getElementById("trend-empty");
  if (!trendChart) return;
  if (!metrics.length) {
    empty.classList.remove("hidden");
    trendChart.data.labels = [];
    trendChart.data.datasets.forEach((dataset) => { dataset.data = []; });
    trendChart.update();
    return;
  }
  empty.classList.add("hidden");
  trendChart.data.labels = metrics.map((item) => {
    const date = new Date(item.window_start);
    return date.toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });
  });
  trendChart.data.datasets[0].data = metrics.map((item) => item.total_bikes_available || 0);
  trendChart.data.datasets[1].data = metrics.map((item) => item.total_docks_available || 0);
  trendChart.update();
}

function setUnavailable(message) {
  document.getElementById("pipeline-notice").textContent = message;
  document.getElementById("pipeline-notice").classList.remove("hidden");
  document.getElementById("last-updated").textContent = "Flux en attente";
}

function renderDashboard(data) {
  const notice = document.getElementById("pipeline-notice");
  if (!data.ready) {
    setUnavailable(data.message || "En attente des premières données.");
    stations = [];
    updateStationTable();
    updateWatchList();
    updateTrend([]);
    return;
  }
  notice.classList.add("hidden");
  stations = data.stations || [];
  const totals = data.totals;
  document.getElementById("last-updated").textContent = `Mis à jour ${new Date(data.last_updated).toLocaleTimeString("fr-FR")}`;
  document.getElementById("current-date").textContent = new Date(data.last_updated).toLocaleDateString("fr-FR", {
    weekday: "long", day: "numeric", month: "long", year: "numeric"
  });
  document.getElementById("kpi-bikes").textContent = showNumber(totals.bikes);
  document.getElementById("kpi-bike-types").textContent = `Mécaniques ${showNumber(totals.mechanical)} · Électriques ${showNumber(totals.electric)}`;
  document.getElementById("kpi-docks").textContent = showNumber(totals.docks);
  document.getElementById("kpi-operational").textContent = showNumber(totals.operational);
  document.getElementById("kpi-total-stations").textContent = `/ ${showNumber(totals.stations)}`;
  const occupancy = totals.occupancy_percent;
  document.getElementById("kpi-occupancy").textContent = occupancy == null ? "—" : showNumber(occupancy);
  document.getElementById("occupancy-bar").style.width = `${Math.min(100, occupancy || 0)}%`;
  document.getElementById("occupancy-caption").textContent = occupancy == null
    ? "Capacité non renseignée" : `${showNumber(totals.empty)} vide(s) · ${showNumber(totals.near_full)} presque pleine(s)`;
  document.getElementById("fleet-total").textContent = showNumber(totals.mechanical + totals.electric);
  document.getElementById("fleet-mechanical").textContent = showNumber(totals.mechanical);
  document.getElementById("fleet-electric").textContent = showNumber(totals.electric);
  if (fleetChart) {
    fleetChart.data.datasets[0].data = [totals.mechanical, totals.electric];
    fleetChart.update();
  }
  updateTrend(data.metrics || []);
  updateMap();
  updateWatchList();
  updateStationTable();
}

async function loadDashboard() {
  try {
    const response = await fetch("/api/dashboard", { cache: "no-store" });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || "Erreur de chargement du tableau de bord.");
    renderDashboard(data);
  } catch (error) {
    setUnavailable(error.message || "Impossible de joindre le tableau de bord.");
  }
}

function recommendationPayload() {
  const payload = {
    address: document.getElementById("recommendation-address").value.trim() || undefined,
    lat: window.recommendationCoordinates?.lat,
    lon: window.recommendationCoordinates?.lon,
    radius_m: Number(document.getElementById("recommendation-radius").value),
    bike_type: document.getElementById("recommendation-type").value,
    profile: document.getElementById("recommendation-profile").value,
    limit: 10
  };
  if (payload.address && (payload.lat == null || payload.lon == null)) {
    delete payload.lat;
    delete payload.lon;
  }
  if (!payload.address && (payload.lat == null || payload.lon == null)) {
    throw new Error("Saisissez une adresse ou autorisez votre position.");
  }
  return payload;
}

function showRecommendationStatus(message, isError = false) {
  const status = document.getElementById("recommendation-status");
  status.textContent = message;
  status.classList.remove("hidden");
  status.classList.toggle("error", isError);
}

function updateRecommendationMap(recommendations) {
  if (!map || !recommendationMarkers) return;
  recommendationMarkers.clearLayers();
  const coordinates = [];
  recommendations.forEach((item) => {
    if (typeof item.lat !== "number" || typeof item.lon !== "number") return;
    const marker = L.circleMarker([item.lat, item.lon], {
      radius: 7,
      color: "#c5b6ff",
      fillColor: "#9c8cff",
      fillOpacity: 0.95,
      weight: 2
    });
    marker.bindPopup(
      `<strong>${escapeHtml(item.name)}</strong><br>` +
      `Score : ${item.score}/100 · ${showNumber(item.distance_meters)} m<br>` +
      `${escapeHtml(item.explanation)}`
    );
    marker.addTo(recommendationMarkers);
    coordinates.push([item.lat, item.lon]);
  });
  if (coordinates.length) {
    map.fitBounds(coordinates, { padding: [25, 25], maxZoom: 14 });
  }
}

function renderRecommendations(data) {
  const container = document.getElementById("recommendation-results");
  document.getElementById("recommendation-comparison").classList.add("hidden");
  const recommendations = data.recommendations || [];
  if (!recommendations.length) {
    container.innerHTML =
      '<div class="empty-state">Aucune station disponible dans ce rayon avec les critères sélectionnés.</div>';
    showRecommendationStatus("Aucun résultat pour cette recherche.");
    updateRecommendationMap([]);
    return;
  }

  container.innerHTML = recommendations.map((item) => `
    <article class="recommendation-card">
      <div class="recommendation-rank">#${item.rank}</div>
      <div class="recommendation-copy">
        <strong>${escapeHtml(item.name)}</strong>
        <small>${showNumber(item.distance_meters)} m · environ ${item.walking_minutes} min à pied · données âgées de ${showNumber(item.data_age_minutes)} min</small>
        <p>${escapeHtml(item.explanation)}</p>
      </div>
      <div class="recommendation-values">
        <strong>${item.score}<small>/100</small></strong>
        <span>${showNumber(item.bikes)} vélo(s)</span>
      </div>
    </article>
  `).join("");
  showRecommendationStatus(
    `${recommendations.length} recommandation(s) calculée(s) dans un rayon de ${showNumber(data.search.radius_m)} m.`,
    false
  );
  updateRecommendationMap(recommendations);
}

function renderComparison(comparison) {
  const methods = [
    {
      key: "proximity",
      title: "Proximité",
      description: "Classe les stations les plus proches en premier."
    },
    {
      key: "weighted",
      title: "Score pondéré",
      description: "Combine distance, vélos disponibles, type et fraîcheur avec des poids fixes."
    },
    {
      key: "fuzzy",
      title: "Logique floue",
      description: "Applique des règles graduelles et le profil sélectionné."
    }
  ];
  const panel = document.getElementById("recommendation-comparison");
  document.getElementById("comparison-methods").innerHTML = methods.map((method) => {
    const items = comparison[method.key] || [];
    return `
      <article class="comparison-method">
        <h4>${method.title}</h4>
        <p>${method.description}</p>
        ${items.length ? `<ol>${items.slice(0, 5).map((item) => `
          <li>
            <span class="comparison-rank">${item.rank}.</span>
            <span class="comparison-station">${escapeHtml(item.name)}<small>${showNumber(item.distance_meters)} m · ${showNumber(item.bikes)} vélos</small></span>
            <strong>${showNumber(item.score)}<small>/100</small></strong>
          </li>
        `).join("")}</ol>` : '<div class="empty-state">Aucune station candidate.</div>'}
      </article>
    `;
  }).join("");
  panel.classList.remove("hidden");
}

async function runRecommendations(compare = false) {
  let payload;
  try {
    payload = recommendationPayload();
  } catch (error) {
    showRecommendationStatus(error.message, true);
    return;
  }

  showRecommendationStatus("Calcul des recommandations…");
  try {
    const response = await fetch(compare ? "/api/recommendations/compare" : "/api/recommendations/stations", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      cache: "no-store"
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || "Erreur de recommandation.");
    renderRecommendations(data);
    if (compare) {
      renderComparison(data.comparison);
      showRecommendationStatus("Comparaison calculée pour les mêmes stations candidates.");
    }
  } catch (error) {
    showRecommendationStatus(error.message, true);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  initCharts();
  initMap();
  document.getElementById("station-search").addEventListener("input", updateStationTable);
  document.getElementById("refresh-button").addEventListener("click", loadDashboard);
  document.getElementById("recommendation-form").addEventListener("submit", (event) => {
    event.preventDefault();
    runRecommendations(false);
  });
  document.getElementById("compare-recommendations").addEventListener("click", () => {
    runRecommendations(true);
  });
  document.getElementById("recommendation-address").addEventListener("input", () => {
    window.recommendationCoordinates = null;
  });
  document.getElementById("geolocate-button").addEventListener("click", () => {
    if (!navigator.geolocation) {
      showRecommendationStatus("La géolocalisation n'est pas disponible dans ce navigateur.", true);
      return;
    }
    showRecommendationStatus("Demande de votre position…");
    navigator.geolocation.getCurrentPosition(
      (position) => {
        window.recommendationCoordinates = {
          lat: position.coords.latitude,
          lon: position.coords.longitude
        };
        document.getElementById("recommendation-address").value = "";
        runRecommendations(false);
      },
      (error) => {
        showRecommendationStatus(
          error.code === error.PERMISSION_DENIED
            ? "Accès à la position refusé. Saisissez une adresse ou autorisez la géolocalisation."
            : "Impossible d'obtenir la position actuelle.",
          true
        );
      },
      { enableHighAccuracy: false, timeout: 10000, maximumAge: 60000 }
    );
  });
  document.addEventListener("keydown", (event) => {
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
      event.preventDefault();
      document.getElementById("station-search").focus();
    }
  });
  loadDashboard();
});
