const API = "/api/v1";

const state = {
  statusFilter: "all",
  limit: 25,
  offset: 0,
  total: 0,
  matches: [],
  searchQuery: "",
  selectedMatchId: null,
  selectedMatch: null,
  timelineEvents: [],
  autoSyncTimer: null,
};

const el = (id) => document.getElementById(id);

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function showToast(message, kind = "success") {
  const container = el("toast-container");
  const node = document.createElement("div");
  node.className = `toast ${kind}`;
  node.textContent = message;
  container.appendChild(node);
  setTimeout(() => node.remove(), 3500);
}

async function apiFetch(path, options = {}) {
  const resp = await fetch(`${API}${path}`, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  let data = {};
  try {
    data = await resp.json();
  } catch {
    data = {};
  }
  if (!resp.ok) {
    const err = new Error(data.message || `HTTP ${resp.status}`);
    err.code = data.code || "ERROR";
    err.status = resp.status;
    throw err;
  }
  return data;
}

function formatTimeShort(iso) {
  if (!iso) return "-";
  const d = new Date(iso.endsWith("Z") ? iso : `${iso}Z`);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function eventIconAndLabel(ev) {
  switch (ev.type) {
    case "KICKOFF":
      return { icon: "&#9654;", label: "Kickoff" };
    case "GOAL":
      return { icon: "&#9917;", label: "Goal" };
    case "YELLOW_CARD":
      return { icon: "&#128993;", label: "Yellow Card" };
    case "RED_CARD":
      return {
        icon: "&#128997;",
        label: ev.reason === "SECOND_YELLOW" ? "Red Card (2nd Yellow)" : "Red Card",
      };
    case "HALF_TIME":
      return { icon: "&#9208;", label: "Half Time" };
    case "SECOND_HALF":
      return { icon: "&#9654;", label: "Second Half" };
    case "FULL_TIME":
      return { icon: "&#127937;", label: "Full Time" };
    default:
      return { icon: "&#8226;", label: ev.type };
  }
}

async function refreshHealth() {
  const pill = el("health-pill");
  const text = el("health-text");
  try {
    await apiFetch("/health");
    pill.className = "health-pill ok";
    text.textContent = "System Healthy";
  } catch (err) {
    pill.className = "health-pill down";
    text.textContent = err.code === "UNAVAILABLE" ? "Dependency Down" : "Offline";
  }
}

async function refreshStats() {
  try {
    const s = await apiFetch("/stats");
    el("stat-matches").textContent = s.matches.toLocaleString();
    el("stat-eps").textContent = s.events_per_sec.toLocaleString();
    el("stat-received").textContent = s.events_received.toLocaleString();
    el("stat-applied").textContent = s.events_applied.toLocaleString();
    el("stat-duplicate").textContent = s.events_duplicate.toLocaleString();
    el("stat-stale").textContent = s.events_stale.toLocaleString();
    el("stat-uptime").textContent = `${s.uptime_sec}s`;
  } catch {
    // Keep last visible stats if transient error
  }
}

function renderMatchesList() {
  const list = el("matches-list");
  const q = state.searchQuery.trim().toLowerCase();
  const filtered = q
    ? state.matches.filter(
        (m) =>
          String(m.match_id).includes(q) ||
          m.home_team.toLowerCase().includes(q) ||
          m.away_team.toLowerCase().includes(q)
      )
    : state.matches;

  if (filtered.length === 0) {
    list.innerHTML = `<div class="empty-state">${
      state.matches.length === 0
        ? "No matches found for this filter. Click '+ New Match' to create one."
        : "No matches match your search."
    }</div>`;
  } else {
    list.innerHTML = filtered
      .map((m) => {
        const selected = m.match_id === state.selectedMatchId ? "selected" : "";
        const minuteText =
          m.status === "LIVE" || m.status === "HALF_TIME" ? `${m.minute}'` : m.status;
        return `
          <div class="match-row ${selected}" data-match-id="${m.match_id}">
            <div class="match-row-top">
              <span class="mono-tag">#${m.match_id}</span>
              <span class="status-badge ${escapeHtml(m.status)}">${escapeHtml(minuteText)}</span>
            </div>
            <div class="match-row-teams">
              <span class="row-team home" title="${escapeHtml(m.home_team)}">${escapeHtml(m.home_team)}</span>
              <span class="row-score">${escapeHtml(m.score)}</span>
              <span class="row-team away" title="${escapeHtml(m.away_team)}">${escapeHtml(m.away_team)}</span>
            </div>
            <div class="match-row-cards">
              <span class="mini-cards">
                <span class="card-pill yellow">${m.cards.home.yellow}</span>
                <span class="card-pill red">${m.cards.home.red}</span>
              </span>
              <span>${escapeHtml(formatTimeShort(m.start_time))}</span>
              <span class="mini-cards">
                <span class="card-pill yellow">${m.cards.away.yellow}</span>
                <span class="card-pill red">${m.cards.away.red}</span>
              </span>
            </div>
          </div>
        `;
      })
      .join("");
  }

  const startNum = state.total === 0 ? 0 : state.offset + 1;
  const endNum = Math.min(state.offset + state.matches.length, state.total);
  el("pagination-info").textContent =
    state.total === 0 ? "0 matches" : `${startNum}-${endNum} of ${state.total}`;
  el("prev-page-btn").disabled = state.offset <= 0;
  el("next-page-btn").disabled = state.offset + state.limit >= state.total;
}

async function refreshMatches() {
  try {
    const data = await apiFetch(
      `/matches?status=${encodeURIComponent(state.statusFilter)}&limit=${state.limit}&offset=${state.offset}`
    );
    state.total = data.total;
    state.matches = data.matches;
    if (state.selectedMatchId === null && state.matches.length > 0) {
      await selectMatch(state.matches[0].match_id);
      return;
    }
    renderMatchesList();
  } catch (err) {
    showToast(`Failed to load matches: ${err.message}`, "error");
  }
}

function renderMatchDetail() {
  const m = state.selectedMatch;
  if (!m) {
    el("detail-empty").classList.remove("hidden");
    el("detail-content").classList.add("hidden");
    return;
  }
  el("detail-empty").classList.add("hidden");
  el("detail-content").classList.remove("hidden");

  el("detail-match-id").textContent = `#${m.match_id}`;
  const badge = el("detail-status-badge");
  badge.textContent = m.status;
  badge.className = `status-badge ${m.status}`;
  el("detail-start-time").textContent = `Kickoff: ${formatTimeShort(m.start_time)}`;

  el("detail-home-team").textContent = m.home_team;
  el("detail-away-team").textContent = m.away_team;
  el("detail-home-avatar").textContent = m.home_team.trim().charAt(0).toUpperCase() || "H";
  el("detail-away-avatar").textContent = m.away_team.trim().charAt(0).toUpperCase() || "A";

  el("detail-home-cards").innerHTML = `
    <span class="card-pill yellow" title="Home yellow cards">${m.cards.home.yellow}</span>
    <span class="card-pill red" title="Home red cards">${m.cards.home.red}</span>
  `;
  el("detail-away-cards").innerHTML = `
    <span class="card-pill yellow" title="Away yellow cards">${m.cards.away.yellow}</span>
    <span class="card-pill red" title="Away red cards">${m.cards.away.red}</span>
  `;

  el("detail-score").textContent = m.score.replace("-", " - ");
  el("detail-minute").textContent =
    m.status === "SCHEDULED" ? "Pre-match" : `${m.minute}'`;
  el("detail-updated-at").textContent = formatTimeShort(m.updated_at);

  const tlList = el("timeline-list");
  el("timeline-count").textContent = `${state.timelineEvents.length} event${
    state.timelineEvents.length === 1 ? "" : "s"
  }`;

  if (state.timelineEvents.length === 0) {
    tlList.innerHTML = `<div class="empty-state small">No timeline events yet. Push KICKOFF or GOAL above to start.</div>`;
  } else {
    tlList.innerHTML = state.timelineEvents
      .map((ev) => {
        const meta = eventIconAndLabel(ev);
        const side =
          ev.team === "home"
            ? m.home_team
            : ev.team === "away"
            ? m.away_team
            : "";
        const details = [side, ev.player].filter(Boolean).join(" • ");
        return `
          <div class="timeline-item">
            <div class="tl-minute">${ev.minute}'</div>
            <div class="tl-body">
              <div class="tl-title">
                <span>${meta.icon}</span>
                <span>${escapeHtml(meta.label)}</span>
                <span class="mono-tag">seq ${ev.seq}</span>
              </div>
              <div class="tl-sub">${escapeHtml(details || formatTimeShort(ev.ts))}</div>
            </div>
            <div class="tl-score">${escapeHtml(ev.score)}</div>
          </div>
        `;
      })
      .join("");
  }
}

async function refreshSelectedMatch() {
  if (state.selectedMatchId === null) return;
  try {
    const [fullMatch, liveScore, eventsResp] = await Promise.all([
      apiFetch(`/matches/${state.selectedMatchId}`),
      apiFetch(`/matches/${state.selectedMatchId}/score`),
      apiFetch(`/matches/${state.selectedMatchId}/events?after_seq=0&limit=500`),
    ]);
    state.selectedMatch = {
      ...fullMatch,
      score: liveScore.score,
      minute: liveScore.minute,
      status: liveScore.status,
    };
    state.timelineEvents = eventsResp.events || [];
    renderMatchDetail();

    // Keep suggested seq ahead of observed timeline events if seq input isn't focused
    const seqInput = el("ev-seq");
    if (document.activeElement !== seqInput && !seqInput.value) {
      const maxSeq = state.timelineEvents.reduce((acc, e) => Math.max(acc, e.seq), 0);
      seqInput.placeholder = `Auto (next: ${maxSeq + 1})`;
    }
  } catch (err) {
    if (err.status === 404) {
      state.selectedMatchId = null;
      state.selectedMatch = null;
      renderMatchDetail();
    }
  }
}

async function selectMatch(matchId) {
  state.selectedMatchId = matchId;
  el("ev-seq").value = "";
  renderMatchesList();
  await refreshSelectedMatch();
  if (state.selectedMatch) {
    el("ev-score").value = state.selectedMatch.score;
    el("ev-minute").value = state.selectedMatch.minute;
  }
}

function updateEventFormVisibility() {
  const type = el("ev-type").value;
  const needsTeam = type === "GOAL" || type === "YELLOW_CARD" || type === "RED_CARD";
  const isRed = type === "RED_CARD";

  el("ev-team-wrap").classList.toggle("hidden", !needsTeam);
  el("ev-player-wrap").classList.toggle("hidden", !needsTeam);
  el("ev-reason-wrap").classList.toggle("hidden", !isRed);

  if (state.selectedMatch) {
    if (type === "KICKOFF") {
      el("ev-minute").value = 0;
      el("ev-score").value = state.selectedMatch.score || "0-0";
    } else if (type === "HALF_TIME") {
      el("ev-minute").value = 45;
    } else if (type === "FULL_TIME") {
      el("ev-minute").value = 90;
    }
  }
}

let isRefreshing = false;

async function refreshAll() {
  if (isRefreshing) return;
  isRefreshing = true;
  try {
    await Promise.all([refreshHealth(), refreshStats(), refreshMatches(), refreshSelectedMatch()]);
  } finally {
    isRefreshing = false;
  }
}

function setupAutoSync() {
  if (state.autoSyncTimer) {
    clearInterval(state.autoSyncTimer);
    state.autoSyncTimer = null;
  }
  if (el("auto-refresh-checkbox").checked) {
    state.autoSyncTimer = setInterval(refreshAll, 1500);
  }
}

function openCreateModal() {
  el("cm-error").classList.add("hidden");
  const nextId = state.matches.reduce((maxId, m) => Math.max(maxId, m.match_id), 1000) + 1;
  el("cm-match-id").value = nextId;
  el("cm-home-team").value = "";
  el("cm-away-team").value = "";
  el("cm-start-time").value = new Date().toISOString().slice(0, 19);
  el("create-modal").classList.remove("hidden");
  el("cm-home-team").focus();
}

function closeCreateModal() {
  el("create-modal").classList.add("hidden");
}

function bindEvents() {
  // Filter tabs
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      document.querySelectorAll(".tab-btn").forEach((b) => {
        b.classList.remove("active");
        b.setAttribute("aria-selected", "false");
      });
      btn.classList.add("active");
      btn.setAttribute("aria-selected", "true");
      state.statusFilter = btn.dataset.status;
      state.offset = 0;
      await refreshMatches();
    });
  });

  // Search
  el("match-search-input").addEventListener("input", (e) => {
    state.searchQuery = e.target.value;
    renderMatchesList();
  });

  // Pagination
  el("prev-page-btn").addEventListener("click", async () => {
    state.offset = Math.max(0, state.offset - state.limit);
    await refreshMatches();
  });

  el("next-page-btn").addEventListener("click", async () => {
    state.offset += state.limit;
    await refreshMatches();
  });

  // Select match row via event delegation
  el("matches-list").addEventListener("click", async (e) => {
    const row = e.target.closest(".match-row");
    if (!row) return;
    const mid = Number(row.dataset.matchId);
    if (mid) await selectMatch(mid);
  });

  // Refresh & auto-sync
  el("refresh-now-btn").addEventListener("click", refreshAll);
  el("auto-refresh-checkbox").addEventListener("change", setupAutoSync);

  // Modal controls
  el("open-create-modal-btn").addEventListener("click", openCreateModal);
  el("close-create-modal-btn").addEventListener("click", closeCreateModal);
  el("cancel-create-modal-btn").addEventListener("click", closeCreateModal);
  el("create-modal").addEventListener("click", (e) => {
    if (e.target === el("create-modal")) closeCreateModal();
  });

  // Create Match submission
  el("create-match-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const errBox = el("cm-error");
    errBox.classList.add("hidden");
    const matchId = Number(el("cm-match-id").value);
    const homeTeam = el("cm-home-team").value.trim();
    const awayTeam = el("cm-away-team").value.trim();
    const startTime = el("cm-start-time").value.trim();

    try {
      await apiFetch("/matches", {
        method: "POST",
        body: JSON.stringify({
          match_id: matchId,
          home_team: homeTeam,
          away_team: awayTeam,
          start_time: startTime,
        }),
      });
      closeCreateModal();
      showToast(`Match #${matchId} (${homeTeam} vs ${awayTeam}) created`);
      state.selectedMatchId = matchId;
      await refreshAll();
    } catch (err) {
      errBox.textContent = `${err.code}: ${err.message}`;
      errBox.classList.remove("hidden");
    }
  });

  // Push Event form
  el("ev-type").addEventListener("change", updateEventFormVisibility);
  el("push-event-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (state.selectedMatchId === null) return;

    const type = el("ev-type").value;
    const score = el("ev-score").value.trim();
    const minute = Number(el("ev-minute").value);
    const seqVal = el("ev-seq").value.trim();

    const payload = {
      match_id: state.selectedMatchId,
      type,
      score,
      minute,
      event_id: `ui-${state.selectedMatchId}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`,
    };

    if (seqVal !== "") {
      payload.seq = Number(seqVal);
    }
    if (type === "GOAL" || type === "YELLOW_CARD" || type === "RED_CARD") {
      payload.team = el("ev-team").value;
      const player = el("ev-player").value.trim();
      if (player) payload.player = player;
    }
    if (type === "RED_CARD") {
      payload.reason = el("ev-reason").value;
    }

    try {
      await apiFetch("/events", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      showToast(`${type} accepted into Kafka`);
      if (seqVal !== "") {
        el("ev-seq").value = String(Number(seqVal) + 1);
      }
      // Slight delay lets consumer process Kafka message into Redis before re-fetching
      setTimeout(refreshAll, 150);
    } catch (err) {
      showToast(`${err.code}: ${err.message}`, "error");
    }
  });

  updateEventFormVisibility();
}

(async function init() {
  bindEvents();
  await refreshAll();
  setupAutoSync();
})();
