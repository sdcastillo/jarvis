"""GUI with an MDM panel, layered on jarvis_gui.py without editing it.

Run:  uvicorn jarvis_gui_mdm:app --port 8080
Needs the backend started with jarvis_mdm_app:app (the /mdm routes).
"""

from __future__ import annotations

import jarvis_gui

jarvis_gui.ALLOWED_ENDPOINTS.update(
    {
        "mdm/classify": {"POST"},
        "mdm/assessments": {"GET"},
        "mdm/summary": {"GET"},
    }
)

MDM_CSS = """
.mdm { grid-column: span 12; }
.verdict { display: inline-block; padding: 1px 8px; border-radius: 99px; font-size: 12px; font-weight: 700; border: 1px solid var(--line); }
.v-credible { color: var(--green); }
.v-misinformation, .v-disinformation, .v-malinformation { color: var(--red); }
.v-unverified, .v-satire, .v-opinion { color: var(--yellow); }
</style>"""

MDM_SECTION = """
    <section class="card mdm">
      <div class="row">
        <h2 style="margin-right:auto">MDM Classification (Neon AI Gateway)</h2>
        <button class="secondary" onclick="loadMdm()">Refresh</button>
      </div>
      <form id="mdmForm">
        <div class="row">
          <input id="mdmAsOf" type="datetime-local">
          <input id="mdmLimit" type="number" value="5" min="1" max="25">
        </div>
        <button type="submit">Classify Latest Articles</button>
      </form>
      <div id="mdmSummary" class="muted small" style="margin-top:12px">No results loaded.</div>
      <div id="mdmResult" class="result">No assessments loaded.</div>
    </section>

  </div>
</main>"""

MDM_JS = """
function renderMdm(items) {
  const box = $("mdmResult");
  box.className = "result";
  box.innerHTML = "";
  if (!items.length) {
    box.textContent = "No assessments stored.";
    return;
  }
  for (const a of items) {
    const item = document.createElement("div");
    item.className = "article";

    const badge = document.createElement("span");
    badge.className = "verdict v-" + String(a.verdict).replace(/[^a-z]/g, "");
    badge.textContent = a.verdict;

    const head = document.createElement("span");
    head.className = "article-meta";
    head.textContent =
      ` article #${a.article_id} · confidence ${Number(a.confidence).toFixed(2)}` +
      ` · as of ${a.as_of} · ${a.model}` + (a.parsed_ok ? "" : " · unparsed output");

    const why = document.createElement("div");
    why.className = "article-body";
    why.textContent = a.rationale;

    const flags = Object.entries(a.signals || {}).filter(([, v]) => v).map(([k]) => k);
    const sig = document.createElement("div");
    sig.className = "article-meta";
    sig.textContent = flags.length ? "Signals: " + flags.join(", ") : "No signals raised";

    item.append(badge, head, why, sig);
    box.appendChild(item);
  }
}

async function loadMdm() {
  try {
    const [summary, items] = await Promise.all([
      api("mdm/summary"),
      api("mdm/assessments?limit=30")
    ]);
    const parts = Object.entries(summary).map(([k, v]) => `${k}: ${v}`);
    $("mdmSummary").textContent = parts.length ? parts.join(" · ") : "No assessments yet.";
    renderMdm(items);
  } catch (error) {
    showResult("mdmResult", error.message, true);
  }
}

$("mdmForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  buttonLoading(form, true);
  try {
    const params = new URLSearchParams({ limit: $("mdmLimit").value });
    const asOf = isoFromLocal($("mdmAsOf").value);
    if (asOf) params.set("as_of", asOf);
    await api("mdm/classify?" + params.toString(), { method: "POST" });
    await loadMdm();
  } catch (error) {
    showResult("mdmResult", error.message, true);
  } finally {
    buttonLoading(form, false);
  }
});

refreshHealth();
loadFetchLog();
loadMdm();
</script>"""

CSS_ANCHOR = "</style>"
SECTION_ANCHOR = "\n  </div>\n</main>"
JS_ANCHOR = "refreshHealth();\nloadFetchLog();\n</script>"


def build_html(html: str) -> str:
    for anchor in (CSS_ANCHOR, SECTION_ANCHOR, JS_ANCHOR):
        if html.count(anchor) != 1:
            raise RuntimeError(f"jarvis_gui.HTML layout changed; anchor not unique: {anchor!r}")
    html = html.replace(CSS_ANCHOR, MDM_CSS)
    html = html.replace(SECTION_ANCHOR, MDM_SECTION)
    return html.replace(JS_ANCHOR, MDM_JS)


jarvis_gui.HTML = build_html(jarvis_gui.HTML)
app = jarvis_gui.app
