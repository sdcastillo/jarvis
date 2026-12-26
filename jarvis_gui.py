from __future__ import annotations

import os
from typing import Final

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response

JARVIS_API_URL: Final[str] = os.getenv(
    "JARVIS_API_URL", "http://127.0.0.1:8000"
).rstrip("/")

ALLOWED_ENDPOINTS: Final[dict[str, set[str]]] = {
    "health": {"GET"},
    "pit": {"GET"},
    "fetch_log": {"GET"},
    "analyses": {"GET"},
    "ingest/rss": {"POST"},
    "ingest": {"POST"},
    "ingest/scrapeatlas": {"POST"},
    "ingest/scrapeatlas/search": {"POST"},
    "chat": {"POST"},
    "analyze": {"POST"},
}

app = FastAPI(title="JARVIS GUI", version="1.0.0")


@app.get("/", response_class=HTMLResponse)
async def gui() -> str:
    return HTML


@app.get("/health")
async def gui_health() -> dict:
    return {
        "status": "ok",
        "gui": "JARVIS GUI",
        "backend": JARVIS_API_URL,
    }


@app.api_route("/api/{path:path}", methods=["GET", "POST"])
async def api_proxy(path: str, request: Request) -> Response:
    path = path.strip("/")

    if path not in ALLOWED_ENDPOINTS:
        raise HTTPException(404, "Unknown JARVIS API endpoint")

    if request.method not in ALLOWED_ENDPOINTS[path]:
        raise HTTPException(405, "Method not allowed")

    target = f"{JARVIS_API_URL}/{path}"
    body = await request.body()

    headers = {}
    content_type = request.headers.get("content-type")
    if content_type:
        headers["content-type"] = content_type

    try:
        async with httpx.AsyncClient(timeout=310.0) as client:
            upstream = await client.request(
                method=request.method,
                url=target,
                params=request.query_params,
                content=body,
                headers=headers,
            )
    except httpx.RequestError as exc:
        return JSONResponse(
            status_code=503,
            content={
                "detail": f"JARVIS backend unavailable at {JARVIS_API_URL}",
                "error": str(exc),
            },
        )

    response_headers = {
        "content-type": upstream.headers.get("content-type", "application/json")
    }

    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        headers=response_headers,
    )


HTML = r"""
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>JARVIS — Historical News</title>
<style>
:root {
  --bg: #0b1020;
  --panel: #151d35;
  --panel2: #1b2645;
  --text: #edf2ff;
  --muted: #9eaccb;
  --line: #2b3a62;
  --accent: #6ea8fe;
  --green: #41d392;
  --yellow: #ffd166;
  --red: #ff6b6b;
  --shadow: 0 10px 30px rgba(0,0,0,.24);
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: linear-gradient(135deg, #090d19, #0d1730);
  color: var(--text);
  font: 15px/1.45 Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
}
header {
  position: sticky;
  top: 0;
  z-index: 20;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 16px max(20px, calc((100vw - 1300px)/2));
  background: rgba(11,16,32,.92);
  border-bottom: 1px solid var(--line);
  backdrop-filter: blur(14px);
}
.brand { display: flex; align-items: center; gap: 12px; }
.logo {
  display: grid;
  place-items: center;
  width: 38px;
  height: 38px;
  border-radius: 12px;
  color: #07101f;
  font-weight: 900;
  background: linear-gradient(135deg, var(--accent), var(--green));
}
h1 { margin: 0; font-size: 19px; }
.subtitle { color: var(--muted); font-size: 12px; }
.status { color: var(--muted); font-size: 13px; }
.status.ok { color: var(--green); }
.status.error { color: var(--red); }
main {
  max-width: 1300px;
  margin: 0 auto;
  padding: 24px 20px 50px;
}
.grid {
  display: grid;
  grid-template-columns: repeat(12, 1fr);
  gap: 16px;
}
.card {
  padding: 18px;
  background: rgba(21,29,53,.94);
  border: 1px solid var(--line);
  border-radius: 14px;
  box-shadow: var(--shadow);
}
.card h2 {
  margin: 0 0 14px;
  font-size: 16px;
}
.card h3 {
  margin: 0 0 6px;
  font-size: 15px;
}
.health { grid-column: span 12; }
.ingest { grid-column: span 6; }
.tools { grid-column: span 6; }
.chat { grid-column: span 7; }
.analysis { grid-column: span 5; }
.pit { grid-column: span 8; }
.log { grid-column: span 4; }

.stats {
  display: grid;
  grid-template-columns: repeat(4, minmax(100px, 1fr));
  gap: 12px;
}
.stat {
  padding: 12px;
  border: 1px solid var(--line);
  border-radius: 10px;
  background: var(--panel2);
}
.stat .label { color: var(--muted); font-size: 12px; }
.stat .value { margin-top: 5px; font-size: 20px; font-weight: 700; }
form { display: grid; gap: 10px; }
.row { display: flex; gap: 10px; flex-wrap: wrap; }
.row > * { flex: 1; min-width: 130px; }
input, select, textarea, button {
  border-radius: 9px;
  border: 1px solid var(--line);
  font: inherit;
}
input, select, textarea {
  width: 100%;
  padding: 10px 11px;
  color: var(--text);
  background: #0d152a;
}
textarea { min-height: 100px; resize: vertical; }
button {
  padding: 10px 13px;
  color: #08101f;
  font-weight: 700;
  cursor: pointer;
  background: var(--accent);
  border-color: var(--accent);
}
button:hover { filter: brightness(1.1); }
button.secondary {
  color: var(--text);
  background: transparent;
  border-color: var(--line);
}
button:disabled { opacity: .55; cursor: wait; }
.result {
  margin-top: 14px;
  padding: 12px;
  max-height: 380px;
  overflow: auto;
  border: 1px solid var(--line);
  border-radius: 10px;
  color: #d7e3ff;
  background: #091124;
  white-space: pre-wrap;
  word-break: break-word;
}
.article {
  padding: 12px 0;
  border-bottom: 1px solid var(--line);
}
.article:last-child { border-bottom: 0; }
.article-title { color: #dce8ff; font-weight: 700; text-decoration: none; }
.article-meta { margin: 4px 0; color: var(--muted); font-size: 12px; }
.article-body { color: #c4d0ea; }
.muted { color: var(--muted); }
.good { color: var(--green); }
.warn { color: var(--yellow); }
.bad { color: var(--red); }
.small { font-size: 12px; }
.hidden { display: none; }

@media (max-width: 850px) {
  .ingest, .tools, .chat, .analysis, .pit, .log { grid-column: span 12; }
  .stats { grid-template-columns: repeat(2, 1fr); }
}
</style>
</head>
<body>
<header>
  <div class="brand">
    <div class="logo">J</div>
    <div>
      <h1>JARVIS</h1>
      <div class="subtitle">Offline-first historical news platform</div>
    </div>
  </div>
  <div id="connection" class="status">Connecting to JARVIS…</div>
</header>

<main>
  <div class="grid">

    <section class="card health">
      <div class="row">
        <h2 style="margin-right:auto">System Status</h2>
        <button class="secondary" onclick="refreshHealth()">Refresh</button>
      </div>
      <div class="stats">
        <div class="stat">
          <div class="label">Stored Articles</div>
          <div id="articleCount" class="value">—</div>
        </div>
        <div class="stat">
          <div class="label">Ollama Model</div>
          <div id="modelName" class="value" style="font-size:14px">—</div>
        </div>
        <div class="stat">
          <div class="label">Ollama Status</div>
          <div id="ollamaStatus" class="value">—</div>
        </div>
        <div class="stat">
          <div class="label">Neon Archive</div>
          <div id="neonStatus" class="value">—</div>
        </div>
      </div>
      <div id="lastFetch" class="muted small" style="margin-top:12px">Loading collection status…</div>
    </section>

    <section class="card ingest">
      <h2>RSS Collection</h2>
      <form id="rssForm">
        <input id="rssUrl" type="url" required
          placeholder="https://feeds.bbci.co.uk/news/rss.xml">
        <button type="submit">Collect RSS Feed</button>
      </form>
      <div id="rssResult" class="result hidden"></div>
    </section>

    <section class="card ingest">
      <h2>ScrapeAtlas Social Search</h2>
      <form id="searchForm">
        <div class="row">
          <select id="searchPlatform">
            <option value="reddit">Reddit</option>
            <option value="x">X / Twitter</option>
            <option value="youtube">YouTube</option>
            <option value="tiktok">TikTok</option>
            <option value="instagram">Instagram</option>
            <option value="threads">Threads</option>
            <option value="linkedin">LinkedIn</option>
            <option value="mastodon">Mastodon</option>
          </select>
          <input id="searchLimit" type="number" value="10" min="1" max="30">
        </div>
        <input id="searchQuery" required placeholder="Search query">
        <button type="submit">Collect Search Results</button>
      </form>
      <div id="searchResult" class="result hidden"></div>
    </section>

    <section class="card tools">
      <h2>Point-in-Time Reconstruction</h2>
      <form id="pitForm">
        <div class="row">
          <input id="pitAsOf" type="datetime-local">
          <input id="pitLimit" type="number" value="20" min="1" max="1000">
        </div>
        <button type="submit">Load Known Articles</button>
      </form>
      <div class="small muted" style="margin-top:10px">
        Leave time blank to reconstruct the current local dataset.
      </div>
    </section>

    <section class="card tools">
      <h2>Historical Analysis</h2>
      <form id="analysisForm">
        <div class="row">
          <input id="analysisAsOf" type="datetime-local">
          <input id="analysisLimit" type="number" value="30" min="1" max="100">
        </div>
        <button type="submit">Analyze Articles with Ollama</button>
      </form>
      <div id="analysisResult" class="result hidden"></div>
    </section>

    <section class="card chat">
      <h2>JARVIS Chat</h2>
      <form id="chatForm">
        <div class="row">
          <input id="chatAsOf" type="datetime-local">
          <input id="chatLimit" type="number" value="20" min="0" max="100">
        </div>
        <textarea id="chatMessage" required
          placeholder="What are the main stories in the collected dataset?"></textarea>
        <button type="submit">Ask JARVIS</button>
      </form>
      <div id="chatResult" class="result hidden"></div>
    </section>

    <section class="card analysis">
      <h2>Collection Log</h2>
      <div class="row">
        <button class="secondary" onclick="loadFetchLog()">Refresh Log</button>
      </div>
      <div id="fetchLog" class="result">Loading…</div>
    </section>

    <section class="card pit">
      <h2>Articles at Selected Point in Time</h2>
      <div id="pitResult" class="result">
        Select “Load Known Articles” to view the historical reconstruction.
      </div>
    </section>

    <section class="card log">
      <h2>Stored Analyses</h2>
      <button class="secondary" onclick="loadAnalyses()">Refresh Analyses</button>
      <div id="savedAnalyses" class="result">No analyses loaded.</div>
    </section>

  </div>
</main>

<script>
const $ = (id) => document.getElementById(id);

function isoFromLocal(value) {
  if (!value) return null;
  return new Date(value).toISOString();
}

function showResult(id, data, isError = false) {
  const box = $(id);
  box.classList.remove("hidden");
  box.className = "result " + (isError ? "bad" : "");
  box.textContent = typeof data === "string" ? data : JSON.stringify(data, null, 2);
}

function buttonLoading(form, loading) {
  const button = form.querySelector("button[type=submit]");
  if (button) button.disabled = loading;
}

async function api(path, options = {}) {
  const response = await fetch("/api/" + path, {
    headers: options.body ? {"Content-Type": "application/json"} : {},
    ...options
  });

  const text = await response.text();
  let payload;

  try {
    payload = text ? JSON.parse(text) : {};
  } catch {
    payload = text;
  }

  if (!response.ok) {
    const detail = payload && payload.detail ? payload.detail : text;
    const message = typeof detail === "string" ? detail : JSON.stringify(detail);
    throw new Error(`HTTP ${response.status}: ${message}`);
  }

  return payload;
}

async function refreshHealth() {
  const status = $("connection");

  try {
    const health = await api("health");

    status.textContent = "Connected";
    status.className = "status ok";

    $("articleCount").textContent = health.articles ?? "0";
    $("modelName").textContent = health.ollama?.model ?? "—";

    const ollamaOk = health.ollama?.available;
    $("ollamaStatus").textContent = ollamaOk ? "Available" : "Unavailable";
    $("ollamaStatus").className = "value " + (ollamaOk ? "good" : "bad");

    const neonConfigured = health.neon?.configured;
    $("neonStatus").textContent = neonConfigured ? "Configured" : "Local Only";
    $("neonStatus").className = "value " + (neonConfigured ? "good" : "warn");

    if (health.last_fetch) {
      $("lastFetch").textContent =
        `Last fetch: ${health.last_fetch.source} — ${health.last_fetch.status} — ${health.last_fetch.finished_at}`;
    } else {
      $("lastFetch").textContent = "No collection attempts logged yet.";
    }
  } catch (error) {
    status.textContent = "Backend unavailable";
    status.className = "status error";
    $("lastFetch").textContent = error.message;
  }
}

function safeUrl(value) {
  try {
    const u = new URL(value, window.location.origin);
    return (u.protocol === "http:" || u.protocol === "https:") ? u.href : null;
  } catch {
    return null;
  }
}

function renderPit(data) {
  const box = $("pitResult");
  box.className = "result";
  box.innerHTML = "";

  const header = document.createElement("div");
  header.className = "muted small";
  header.textContent = `${data.count} article versions known at ${data.as_of}`;
  box.appendChild(header);

  if (!data.articles?.length) {
    const empty = document.createElement("p");
    empty.textContent = "No articles found for this point in time.";
    box.appendChild(empty);
    return;
  }

  for (const article of data.articles) {
    const item = document.createElement("article");
    item.className = "article";

    const href = safeUrl(article.url);
    const title = document.createElement(href ? "a" : "div");
    title.className = "article-title";
    title.textContent = article.title || "(untitled article)";

    if (href) {
      title.href = href;
      title.target = "_blank";
      title.rel = "noopener noreferrer";
    }

    const meta = document.createElement("div");
    meta.className = "article-meta";
    meta.textContent =
      `${article.source} · observed ${article.observed_at}` +
      (article.published_at ? ` · published ${article.published_at}` : "");

    const body = document.createElement("div");
    body.className = "article-body";
    body.textContent = (article.body || "").slice(0, 900);

    item.append(title, meta, body);
    box.appendChild(item);
  }
}

$("rssForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);

  try {
    const url = $("rssUrl").value.trim();
    const result = await api("ingest/rss?url=" + encodeURIComponent(url), {
      method: "POST"
    });
    showResult("rssResult", result);
    refreshHealth();
    loadFetchLog();
  } catch (error) {
    showResult("rssResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

$("searchForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);

  try {
    const result = await api("ingest/scrapeatlas/search", {
      method: "POST",
      body: JSON.stringify({
        platform: $("searchPlatform").value,
        query: $("searchQuery").value.trim(),
        limit: Number($("searchLimit").value)
      })
    });
    showResult("searchResult", result);
    refreshHealth();
    loadFetchLog();
  } catch (error) {
    showResult("searchResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

$("pitForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);

  try {
    const params = new URLSearchParams({
      limit: $("pitLimit").value
    });

    const asOf = isoFromLocal($("pitAsOf").value);
    if (asOf) params.set("as_of", asOf);

    const result = await api("pit?" + params.toString());
    renderPit(result);
  } catch (error) {
    showResult("pitResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

$("analysisForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);

  try {
    const body = {
      limit: Number($("analysisLimit").value)
    };

    const asOf = isoFromLocal($("analysisAsOf").value);
    if (asOf) body.as_of = asOf;

    const result = await api("analyze", {
      method: "POST",
      body: JSON.stringify(body)
    });

    showResult("analysisResult", result);
    loadAnalyses();
  } catch (error) {
    showResult("analysisResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

$("chatForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);

  try {
    const body = {
      message: $("chatMessage").value.trim(),
      context_limit: Number($("chatLimit").value),
      history: []
    };

    const asOf = isoFromLocal($("chatAsOf").value);
    if (asOf) body.as_of = asOf;

    const result = await api("chat", {
      method: "POST",
      body: JSON.stringify(body)
    });

    const output =
      `JARVIS RESPONSE\n\n${result.response}\n\n` +
      `Article IDs: ${result.article_ids.join(", ")}\n` +
      `As of: ${result.as_of}\n` +
      `Lookahead risk: ${result.lookahead_risk}`;

    showResult("chatResult", output);
  } catch (error) {
    showResult("chatResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

async function loadFetchLog() {
  try {
    const entries = await api("fetch_log?limit=30");
    const lines = entries.map((entry) =>
      `[${entry.status.toUpperCase()}] ${entry.finished_at}\n` +
      `${entry.kind} · ${entry.source}\n${entry.detail || ""}`
    );
    showResult("fetchLog", lines.length ? lines.join("\n\n") : "No fetch records.");
  } catch (error) {
    showResult("fetchLog", error.message, true);
  }
}

async function loadAnalyses() {
  try {
    const entries = await api("analyses?limit=20");
    const lines = entries.map((entry) =>
      `#${entry.id} · ${entry.as_of}\n` +
      `model=${entry.model}\n` +
      `${entry.analysis?.summary || entry.output}`
    );
    showResult("savedAnalyses", lines.length ? lines.join("\n\n---\n\n") : "No analyses stored.");
  } catch (error) {
    showResult("savedAnalyses", error.message, true);
  }
}

refreshHealth();
loadFetchLog();
</script>
</body>
</html>
"""
