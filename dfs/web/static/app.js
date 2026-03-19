// ── DFS Web Dashboard v3 ──────────────────────────────────────

const REFRESH_INTERVAL = 5000;
let storageChart = null;
let currentPage  = "dashboard";
let allFiles     = [];
let prevStats    = {};

// ── Utilities ────────────────────────────────────────────────

function formatSize(bytes) {
    if (bytes == null || bytes === 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let i = 0, s = bytes;
    while (s >= 1024 && i < units.length - 1) { s /= 1024; i++; }
    return `${s.toFixed(1)} ${units[i]}`;
}

function formatDate(ts) {
    if (!ts) return "—";
    const d = new Date(ts * 1000);
    return d.toLocaleDateString() + " " + d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function timeAgo(ts) {
    if (!ts) return "never";
    const s = Math.floor(Date.now() / 1000 - ts);
    if (s < 5)     return "just now";
    if (s < 60)    return `${s}s ago`;
    if (s < 3600)  return `${Math.floor(s/60)}m ago`;
    if (s < 86400) return `${Math.floor(s/3600)}h ago`;
    return `${Math.floor(s/86400)}d ago`;
}

function escHtml(s) {
    if (!s) return "";
    const d = document.createElement("div");
    d.textContent = String(s);
    return d.innerHTML;
}

function escJs(s) {
    return String(s).replace(/\\/g, "\\\\").replace(/'/g, "\\'");
}

// Animate a number counter
function animateValue(el, from, to, duration = 600) {
    if (from === to) { el.textContent = to; return; }
    const start = performance.now();
    const update = (now) => {
        const elapsed = now - start;
        const progress = Math.min(elapsed / duration, 1);
        const eased = 1 - Math.pow(1 - progress, 3);
        const current = Math.round(from + (to - from) * eased);
        el.textContent = current;
        if (progress < 1) requestAnimationFrame(update);
    };
    requestAnimationFrame(update);
}

// ── Toast ─────────────────────────────────────────────────────

const TOAST_ICONS = {
    success: "✓",
    error:   "✕",
    info:    "ℹ",
};

function showToast(msg, type = "info") {
    const c = document.getElementById("toast-container");
    const t = document.createElement("div");
    t.className = `toast toast-${type}`;
    t.innerHTML = `<span class="toast-icon">${TOAST_ICONS[type] || "•"}</span><span class="toast-msg">${escHtml(msg)}</span>`;
    c.appendChild(t);
    const hide = () => {
        t.style.transition = "all 0.3s cubic-bezier(0.4,0,1,1)";
        t.style.opacity = "0";
        t.style.transform = "translateX(110%)";
        setTimeout(() => t.remove(), 300);
    };
    const timer = setTimeout(hide, 4000);
    t.addEventListener("click", () => { clearTimeout(timer); hide(); });
}

// ── Navigation ────────────────────────────────────────────────

function showPage(page) {
    currentPage = page;
    document.querySelectorAll(".page").forEach(p => p.classList.remove("active"));
    document.querySelectorAll(".nav-link").forEach(l => l.classList.remove("active"));
    document.getElementById(`page-${page}`)?.classList.add("active");
    document.querySelector(`[data-page="${page}"]`)?.classList.add("active");

    if (page === "files")   refreshFiles();
    if (page === "nodes")   refreshNodes();
    if (page === "events")  refreshEvents();
    if (page === "admin")   refreshAdmin();
    if (window.innerWidth < 960) closeSidebar();
}

function toggleSidebar() {
    document.getElementById("sidebar").classList.toggle("open");
}

function closeSidebar() {
    document.getElementById("sidebar").classList.remove("open");
}

// ── API ───────────────────────────────────────────────────────

async function api(path, opts = {}) {
    try {
        const r = await fetch(path, opts);
        if (!r.ok) return null;
        return await r.json();
    } catch { return null; }
}

// ── Connection Status ─────────────────────────────────────────

function setConnected(ok) {
    const dot  = document.getElementById("connection-dot");
    const text = document.getElementById("connection-text");
    const mob  = document.getElementById("mob-status");
    dot.className  = `dot dot-${ok ? "online" : "offline"}`;
    mob.className  = `dot dot-${ok ? "online" : "offline"}`;
    text.textContent = ok ? "Connected" : "Offline";
}

// ── Dashboard ─────────────────────────────────────────────────

async function refreshDashboard() {
    const [status, events] = await Promise.all([
        api("/api/status"),
        api("/api/events?limit=8"),
    ]);

    setConnected(!!status);

    if (status) {
        const sf = document.getElementById("stat-files");
        const sa = document.getElementById("stat-alive");
        const sd = document.getElementById("stat-dead");

        const prevFiles = prevStats.files ?? 0;
        const prevAlive = prevStats.alive ?? 0;
        const prevDead  = prevStats.dead  ?? 0;

        animateValue(sf, prevFiles, status.total_files ?? 0);
        animateValue(sa, prevAlive, status.alive_nodes ?? 0);
        animateValue(sd, prevDead,  status.dead_nodes  ?? 0);
        document.getElementById("stat-storage").textContent = formatSize(status.total_storage ?? 0);

        prevStats = {
            files: status.total_files ?? 0,
            alive: status.alive_nodes ?? 0,
            dead:  status.dead_nodes  ?? 0,
        };

        renderStorageChart(status.nodes || {});
    }

    if (events) renderMiniEvents(events);
}

function renderStorageChart(nodes) {
    const ids    = Object.keys(nodes);
    const labels = ids;
    const data   = ids.map(id => (nodes[id].alive ? nodes[id].available_space || 0 : 0));
    const palette = [
        "#6366f1","#10b981","#38bdf8","#f59e0b",
        "#f43f5e","#a855f7","#06b6d4","#84cc16",
    ];

    const ctx = document.getElementById("storage-chart");
    if (!ctx) return;

    const cfg = {
        type: "doughnut",
        data: {
            labels,
            datasets: [{
                data,
                backgroundColor: palette.slice(0, ids.length),
                borderWidth: 2,
                borderColor: "#0e1220",
                hoverBorderColor: "#0e1220",
                hoverOffset: 6,
            }],
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            cutout: "68%",
            plugins: {
                legend: {
                    position: "right",
                    labels: {
                        color: "#9ca3af",
                        font: { size: 12, family: "Inter" },
                        boxWidth: 10, boxHeight: 10,
                        borderRadius: 3,
                        padding: 14,
                    },
                },
                tooltip: {
                    backgroundColor: "#131826",
                    borderColor: "rgba(255,255,255,0.08)",
                    borderWidth: 1,
                    titleColor: "#e8ecf4",
                    bodyColor: "#9ca3af",
                    padding: 10,
                    callbacks: {
                        label: c => `  ${c.label}: ${formatSize(c.raw)}`,
                    },
                },
            },
            animation: { duration: 600 },
        },
    };

    if (storageChart) {
        storageChart.data.labels = labels;
        storageChart.data.datasets[0].data = data;
        storageChart.data.datasets[0].backgroundColor = palette.slice(0, ids.length);
        storageChart.update("active");
    } else {
        storageChart = new Chart(ctx, cfg);
    }
}

function renderMiniEvents(events) {
    const el = document.getElementById("dash-events");
    if (!events || events.length === 0) {
        el.innerHTML = '<div style="text-align:center;padding:24px;color:var(--text-dim);font-size:13px">No events yet</div>';
        return;
    }
    el.innerHTML = events.map(ev => `
        <div class="mini-event">
            <div class="ev-dot" style="background:${evColor(ev.event_type)}"></div>
            <div class="ev-body">
                <div class="ev-type" style="color:${evColor(ev.event_type)}">${ev.event_type.replace(/_/g," ")}</div>
                <div class="ev-details">${escHtml(ev.details)}</div>
            </div>
            <div class="ev-time">${timeAgo(ev.timestamp)}</div>
        </div>
    `).join("");
}

// ── Files ─────────────────────────────────────────────────────

async function refreshFiles() {
    const files = await api("/api/files");
    if (files !== null) allFiles = files;
    const sub = document.getElementById("files-subtitle");
    if (sub) sub.textContent = allFiles.length
        ? `${allFiles.length} file${allFiles.length !== 1 ? "s" : ""} stored`
        : "No files stored";
    renderFiles(allFiles);
}

function filterFiles() {
    const q = document.getElementById("file-search").value.toLowerCase().trim();
    renderFiles(q ? allFiles.filter(f => f.filename.toLowerCase().includes(q)) : allFiles);
}

function renderFiles(files) {
    const tbody = document.getElementById("files-tbody");
    const noEl  = document.getElementById("no-files");
    const table = document.getElementById("files-table");

    if (!files || files.length === 0) {
        tbody.innerHTML = "";
        table.style.display = "none";
        noEl.classList.remove("hidden");
        return;
    }

    table.style.display = "";
    noEl.classList.add("hidden");

    tbody.innerHTML = files.map(f => {
        const totalVers = (f.older_versions || 0) + 1;
        const hashStr   = f.hash ? f.hash.slice(0, 14) + "…" : "";
        return `<tr>
            <td>
                <div class="file-name">${escHtml(f.filename)}</div>
                ${hashStr ? `<div class="file-hash">${hashStr}</div>` : ""}
            </td>
            <td>${formatSize(f.size)}</td>
            <td>
                <span class="ver-badge" onclick="openVersions('${escJs(f.filename)}')">
                    v${f.version || 1}${totalVers > 1 ? ` <span style="opacity:.6">·${totalVers}</span>` : ""}
                </span>
            </td>
            <td>${f.chunks}</td>
            <td>${f.stored_chunks < f.chunks
                ? `<span style="color:var(--warning)">${f.stored_chunks}/${f.chunks}</span>`
                : `<span style="color:var(--success)">${f.stored_chunks}</span>`}
            </td>
            <td>${formatDate(f.created_at)}</td>
            <td class="actions">
                <button class="btn btn-xs btn-secondary" onclick="downloadFile('${escJs(f.filename)}')">
                    <svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
                    Download
                </button>
                <button class="btn btn-xs btn-danger" onclick="deleteFile('${escJs(f.filename)}')">
                    <svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polyline points="3 6 5 6 21 6"/><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2"/></svg>
                    Delete
                </button>
            </td>
        </tr>`;
    }).join("");
}

async function deleteFile(filename) {
    if (!confirm(`Delete "${filename}"?\nThis cannot be undone.`)) return;
    const r = await fetch(`/api/files/${encodeURIComponent(filename)}`, { method: "DELETE" });
    if (r.ok) {
        showToast(`Deleted "${filename}"`, "success");
        refreshFiles();
        refreshDashboard();
    } else {
        const d = await r.json().catch(() => ({}));
        showToast(d.error || "Delete failed", "error");
    }
}

function downloadFile(filename, versionId) {
    let url = `/api/download/${encodeURIComponent(filename)}`;
    if (versionId) url += `?version_id=${encodeURIComponent(versionId)}`;
    window.location.href = url;
}

// ── Upload ────────────────────────────────────────────────────

function openUpload() {
    document.getElementById("upload-area").classList.remove("hidden");
    document.getElementById("upload-area").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function closeUpload() {
    document.getElementById("upload-area").classList.add("hidden");
    document.getElementById("upload-progress-wrap").classList.add("hidden");
    document.getElementById("file-input").value = "";
}

async function uploadFiles(files) {
    const wrap   = document.getElementById("upload-progress-wrap");
    const fill   = document.getElementById("upload-fill");
    const status = document.getElementById("upload-status-text");
    wrap.classList.remove("hidden");

    for (let i = 0; i < files.length; i++) {
        const file = files[i];
        fill.style.width = "0%";
        status.textContent = `Uploading ${file.name} (${i + 1}/${files.length})…`;

        const formData = new FormData();
        formData.append("file", file);

        try {
            await new Promise((resolve, reject) => {
                const xhr = new XMLHttpRequest();
                xhr.upload.onprogress = e => {
                    if (e.lengthComputable) {
                        fill.style.width = Math.round(e.loaded / e.total * 100) + "%";
                        status.textContent = `Uploading ${file.name}… ${Math.round(e.loaded / e.total * 100)}%`;
                    }
                };
                xhr.onload  = () => xhr.status === 200
                    ? resolve(JSON.parse(xhr.responseText))
                    : reject(new Error(JSON.parse(xhr.responseText || "{}").error || "Upload failed"));
                xhr.onerror = () => reject(new Error("Network error"));
                xhr.open("POST", "/api/upload");
                xhr.send(formData);
            });
            showToast(`Uploaded "${file.name}"`, "success");
        } catch (e) {
            showToast(`Upload failed: ${e.message}`, "error");
        }
    }

    closeUpload();
    refreshFiles();
    refreshDashboard();
}

function setupDragDrop() {
    const zone  = document.getElementById("drop-zone");
    const input = document.getElementById("file-input");
    if (!zone) return;

    zone.addEventListener("dragover",  e => { e.preventDefault(); zone.classList.add("drag-over"); });
    zone.addEventListener("dragleave", ()=> zone.classList.remove("drag-over"));
    zone.addEventListener("drop", e => {
        e.preventDefault();
        zone.classList.remove("drag-over");
        if (e.dataTransfer.files.length) uploadFiles(e.dataTransfer.files);
    });
    zone.addEventListener("click", () => input.click());
    input.addEventListener("change", () => { if (input.files.length) uploadFiles(input.files); });
}

// ── Nodes ─────────────────────────────────────────────────────

async function refreshNodes() {
    const status = await api("/api/status");
    if (!status) {
        document.getElementById("nodes-grid").innerHTML =
            '<div class="loading">Could not reach master server</div>';
        return;
    }

    const nodes  = status.nodes || {};
    const ids    = Object.keys(nodes);
    const aliveN = ids.filter(id => nodes[id].alive).length;
    document.getElementById("nodes-summary").textContent =
        `${aliveN} alive · ${ids.length - aliveN} dead`;

    const grid = document.getElementById("nodes-grid");
    if (ids.length === 0) {
        grid.innerHTML = `<div class="empty-state">
            <div class="empty-icon">🔌</div>
            <p>No storage nodes registered yet.</p>
        </div>`;
        return;
    }

    grid.innerHTML = ids.map(id => {
        const n      = nodes[id];
        const chunks = n.stored_chunks ? n.stored_chunks.length : 0;
        const stats  = n.integrity_stats || {};
        const total  = (stats.verified_chunks || 0) + (stats.corrupt_chunks || 0);
        const pct    = total > 0 ? Math.round((stats.verified_chunks || 0) / total * 100) : 100;
        const isOk   = !stats.corrupt_chunks || stats.corrupt_chunks === 0;

        return `<div class="node-card${n.alive ? "" : " dead"}">
            <div class="node-head">
                <span class="node-name">
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="${n.alive ? "var(--success)" : "var(--danger)"}" stroke-width="2.5"><circle cx="12" cy="12" r="4"/></svg>
                    ${escHtml(id)}
                </span>
                <span class="badge ${n.alive ? "badge-alive" : "badge-dead"}">${n.alive ? "ALIVE" : "DEAD"}</span>
            </div>
            <div class="node-stats">
                <div class="node-row">
                    <span class="label">Address</span>
                    <span class="value" style="font-family:monospace;font-size:12px">${n.host}:${n.port}</span>
                </div>
                <div class="node-row">
                    <span class="label">Free Space</span>
                    <span class="value">${formatSize(n.available_space)}</span>
                </div>
                <div class="node-row">
                    <span class="label">Chunks Stored</span>
                    <span class="value">${chunks}</span>
                </div>
                <div class="node-row">
                    <span class="label">Last Heartbeat</span>
                    <span class="value">${timeAgo(n.last_heartbeat)}</span>
                </div>
                ${stats.last_checked ? `
                <div class="node-row">
                    <span class="label">Last Integrity Check</span>
                    <span class="value">${timeAgo(stats.last_checked)}</span>
                </div>
                <div class="node-row">
                    <span class="label">Integrity</span>
                    <span class="value">${isOk
                        ? `<span style="color:var(--success)">✓ ${stats.verified_chunks || 0} OK</span>`
                        : `<span style="color:var(--danger)">⚠ ${stats.corrupt_chunks} corrupt</span>`}
                    </span>
                </div>
                <div class="integrity-bar">
                    <div class="integrity-fill${isOk ? "" : " corrupt"}" style="width:${pct}%"></div>
                </div>` : `
                <div style="font-size:11.5px;color:var(--text-dim);margin-top:6px">Awaiting first integrity check…</div>`}
            </div>
        </div>`;
    }).join("");
}

// ── Events ────────────────────────────────────────────────────

async function refreshEvents() {
    const events = await api("/api/events?limit=100");
    const list   = document.getElementById("events-list");

    if (!events || events.length === 0) {
        list.innerHTML = `<div class="empty-state">
            <div class="empty-icon">📋</div>
            <p>No events recorded yet.</p>
        </div>`;
        return;
    }

    list.innerHTML = events.map(ev => `
        <div class="event-item">
            <div class="event-icon ${evClass(ev.event_type)}">${evIcon(ev.event_type)}</div>
            <div class="event-body">
                <div class="event-type">${ev.event_type.replace(/_/g, " ")}</div>
                <div class="event-detail">${escHtml(ev.details)}</div>
                <div class="event-meta">
                    ${ev.filename ? `<span>📁 ${escHtml(ev.filename)}</span>` : ""}
                    ${ev.node_id  ? `<span>🖥 ${escHtml(ev.node_id)}</span>` : ""}
                </div>
            </div>
            <div class="event-time">${timeAgo(ev.timestamp)}</div>
        </div>
    `).join("");
}

function evColor(type) {
    const m = {
        FILE_UPLOADED:"#818cf8",FILE_DOWNLOADED:"#38bdf8",
        FILE_DELETED:"#f43f5e",FILE_VERSIONED:"#f59e0b",
        NODE_JOINED:"#10b981",NODE_DIED:"#f43f5e",
        CHUNK_REPLICATED:"#a855f7",
        INTEGRITY_OK:"#10b981",INTEGRITY_FAIL:"#f59e0b",INTEGRITY_CORRUPT:"#f43f5e",
    };
    return m[type] || "#6b7280";
}

function evClass(type) {
    const m = {
        FILE_UPLOADED:"ev-upload",FILE_DOWNLOADED:"ev-download",
        FILE_DELETED:"ev-delete",FILE_VERSIONED:"ev-version",
        NODE_JOINED:"ev-node-join",NODE_DIED:"ev-node-die",
        CHUNK_REPLICATED:"ev-replicate",
        INTEGRITY_OK:"ev-integrity",INTEGRITY_FAIL:"ev-integrity",INTEGRITY_CORRUPT:"ev-corrupt",
    };
    return m[type] || "ev-default";
}

function evIcon(type) {
    const m = {
        FILE_UPLOADED:   `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polyline points="16 16 12 12 8 16"/><line x1="12" y1="12" x2="12" y2="21"/><path d="M20.39 18.39A5 5 0 0 0 18 9h-1.26A8 8 0 1 0 3 16.3"/></svg>`,
        FILE_DOWNLOADED: `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>`,
        FILE_DELETED:    `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polyline points="3 6 5 6 21 6"/><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6"/></svg>`,
        FILE_VERSIONED:  `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polyline points="17 1 21 5 17 9"/><path d="M3 11V9a4 4 0 0 1 4-4h14"/><polyline points="7 23 3 19 7 15"/><path d="M21 13v2a4 4 0 0 1-4 4H3"/></svg>`,
        NODE_JOINED:     `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><circle cx="12" cy="12" r="4"/><line x1="12" y1="2" x2="12" y2="6"/><line x1="12" y1="18" x2="12" y2="22"/><line x1="4.93" y1="4.93" x2="7.76" y2="7.76"/></svg>`,
        NODE_DIED:       `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>`,
        CHUNK_REPLICATED:`<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polyline points="17 1 21 5 17 9"/><path d="M3 11V9a4 4 0 0 1 4-4h14"/><polyline points="7 23 3 19 7 15"/><path d="M21 13v2a4 4 0 0 1-4 4H3"/></svg>`,
        INTEGRITY_OK:    `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/></svg>`,
        INTEGRITY_CORRUPT:`<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><polygon points="7.86 2 16.14 2 22 7.86 22 16.14 16.14 22 7.86 22 2 16.14 2 7.86 7.86 2"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>`,
    };
    return m[type] || `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><circle cx="12" cy="12" r="4"/></svg>`;
}

// ── Admin ─────────────────────────────────────────────────────

async function refreshAdmin() {
    const [repl, integrity] = await Promise.all([
        api("/api/admin/replication"),
        api("/api/admin/integrity"),
    ]);

    // Replication
    const wrap      = document.getElementById("replication-status");
    const tableWrap = document.getElementById("replication-table-wrap");
    if (repl !== null) {
        if (repl.length === 0) {
            wrap.innerHTML = '<span class="health-chip chip-ok">✓ All chunks fully replicated</span>';
            tableWrap.classList.add("hidden");
        } else {
            wrap.innerHTML = `<span class="health-chip chip-err">⚠ ${repl.length} under-replicated chunk${repl.length !== 1 ? "s" : ""}</span>`;
            document.getElementById("replication-tbody").innerHTML =
                repl.map(c => `<tr>
                    <td style="max-width:200px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${escHtml(c.filename)}</td>
                    <td>${c.chunk_index}</td>
                    <td>${c.current_nodes ? c.current_nodes.length : 0}</td>
                    <td><span style="color:var(--danger);font-weight:600">+${c.needed}</span></td>
                </tr>`).join("");
            tableWrap.classList.remove("hidden");
        }
    }

    // Integrity
    const igrid = document.getElementById("integrity-stats");
    if (integrity && Object.keys(integrity).length > 0) {
        igrid.innerHTML = Object.entries(integrity).map(([nid, s]) => {
            const ok = !s.corrupt_chunks || s.corrupt_chunks === 0;
            return `<div class="integrity-node">
                <div class="integrity-node-header">
                    <span>${escHtml(nid)}</span>
                    <span class="health-chip ${ok ? "chip-ok" : "chip-err"}">
                        ${ok ? "✓ Clean" : `⚠ ${s.corrupt_chunks} corrupt`}
                    </span>
                </div>
                <div class="integrity-sub">
                    ${s.verified_chunks || 0} verified · last check ${timeAgo(s.last_checked)}
                </div>
            </div>`;
        }).join("");
    } else {
        igrid.innerHTML = '<div class="integrity-sub" style="padding:4px 0">No integrity data yet — nodes check every 60 s.</div>';
    }

    // Vector clock placeholder
    document.getElementById("vector-clock-display").textContent =
        JSON.stringify({ web: "dashboard", note: "Clocks merge on each master call" }, null, 2);
}

async function triggerReplication() {
    const btn = event.currentTarget;
    btn.disabled = true;
    const r = await fetch("/api/admin/replication/trigger", { method: "POST" });
    btn.disabled = false;
    if (r.ok) {
        showToast("Re-replication triggered", "info");
        setTimeout(refreshAdmin, 2500);
    } else {
        showToast("Trigger failed", "error");
    }
}

async function removeDeadNodes() {
    if (!confirm("Remove all dead node records from master metadata?\nThis cannot be undone.")) return;
    const data = await api("/api/admin/dead-nodes", { method: "DELETE" });
    if (data) {
        const n = data.removed?.length || 0;
        showToast(n > 0 ? `Removed ${n} dead node${n !== 1 ? "s" : ""}` : "No dead nodes to remove",
            n > 0 ? "success" : "info");
        refreshAdmin();
        if (currentPage === "nodes") refreshNodes();
    } else {
        showToast("Operation failed", "error");
    }
}

// ── Versions Modal ────────────────────────────────────────────

async function openVersions(filename) {
    document.getElementById("versions-filename").textContent = filename;
    document.getElementById("versions-modal").classList.remove("hidden");
    document.getElementById("versions-tbody").innerHTML =
        '<tr><td colspan="6" class="loading">Loading versions…</td></tr>';

    const versions = await api(`/api/files/${encodeURIComponent(filename)}/versions`);
    const tbody    = document.getElementById("versions-tbody");

    if (!versions || versions.length === 0) {
        tbody.innerHTML = `<tr><td colspan="6" style="text-align:center;padding:32px;color:var(--text-muted)">No versions found</td></tr>`;
        return;
    }

    tbody.innerHTML = versions.map(v => `<tr>
        <td><strong>v${v.version}</strong></td>
        <td><span class="hash-text" title="${v.version_id}">${v.version_id.slice(0, 18)}…</span></td>
        <td>${formatSize(v.file_size)}</td>
        <td>${formatDate(v.created_at)}</td>
        <td>${v.is_current
            ? '<span class="badge badge-alive">current</span>'
            : '<span class="badge" style="background:var(--bg-elevated);color:var(--text-muted)">archived</span>'}
        </td>
        <td class="actions">
            <button class="btn btn-xs btn-secondary"
                onclick="downloadFile('${escJs(filename)}', '${escJs(v.version_id)}')">
                <svg width="10" height="10" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
                DL
            </button>
            ${!v.is_current ? `<button class="btn btn-xs btn-danger"
                onclick="deleteVersion('${escJs(filename)}','${escJs(v.version_id)}')">Del</button>` : ""}
        </td>
    </tr>`).join("");
}

function closeVersionsModal() {
    document.getElementById("versions-modal").classList.add("hidden");
}

async function deleteVersion(filename, versionId) {
    if (!confirm(`Delete version ${versionId.slice(0, 8)}…?`)) return;
    const r = await fetch(
        `/api/files/${encodeURIComponent(filename)}/versions/${encodeURIComponent(versionId)}`,
        { method: "DELETE" }
    );
    if (r.ok) {
        showToast("Version deleted", "success");
        openVersions(filename);
        refreshFiles();
    } else {
        const d = await r.json().catch(() => ({}));
        showToast(d.error || "Delete failed", "error");
    }
}

// ── Refresh loop ──────────────────────────────────────────────

async function refreshAll() {
    await Promise.all([
        refreshDashboard(),
        refreshFiles(),
    ]);
}

// ── Init ──────────────────────────────────────────────────────

document.addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll(".nav-link").forEach(link => {
        link.addEventListener("click", e => {
            e.preventDefault();
            showPage(link.dataset.page);
        });
    });

    document.getElementById("versions-modal").addEventListener("click", e => {
        if (e.target === e.currentTarget) closeVersionsModal();
    });

    document.addEventListener("keydown", e => {
        if (e.key === "Escape") closeVersionsModal();
    });

    setupDragDrop();
    refreshAll();

    setInterval(() => {
        refreshDashboard();
        if (currentPage === "files")  refreshFiles();
        if (currentPage === "nodes")  refreshNodes();
        if (currentPage === "events") refreshEvents();
    }, REFRESH_INTERVAL);
});
