use axum::response::Html;

/// Zero-CDN embedded dark-mode Web Console served at `GET /`.
pub async fn web_console() -> Html<&'static str> {
    Html(CONSOLE_HTML)
}

const CONSOLE_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>sqlhouse-local Console</title>
<style>
  :root {
    --bg: #0d1117;
    --panel: #161b22;
    --border: #30363d;
    --text: #e6edf3;
    --muted: #8b949e;
    --accent: #58a6ff;
    --ok: #3fb950;
    --err: #f85149;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
    line-height: 1.45;
  }
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    background: var(--panel);
  }
  header h1 { margin: 0; font-size: 17px; font-weight: 600; }
  .badge {
    font-size: 12px;
    font-family: var(--mono);
    padding: 2px 8px;
    border-radius: 999px;
    border: 1px solid var(--border);
    color: var(--muted);
    margin-left: 8px;
  }
  .badge.ok { color: var(--ok); border-color: var(--ok); }
  .badge.err { color: var(--err); border-color: var(--err); }
  main {
    display: grid;
    grid-template-columns: 280px 1fr;
    gap: 16px;
    padding: 16px 20px;
    max-width: 1400px;
    margin: 0 auto;
  }
  @media (max-width: 860px) { main { grid-template-columns: 1fr; } }
  section {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 14px;
  }
  h2 {
    margin: 0 0 10px 0;
    font-size: 13px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
  }
  label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 4px; }
  input, select, textarea {
    width: 100%;
    background: var(--bg);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 8px 10px;
    font-family: var(--mono);
    font-size: 13px;
  }
  textarea { min-height: 120px; resize: vertical; }
  .row { display: flex; gap: 10px; align-items: end; flex-wrap: wrap; margin: 10px 0; }
  .row > div { flex: 1; min-width: 140px; }
  button {
    background: var(--accent);
    color: #0d1117;
    border: none;
    border-radius: 6px;
    padding: 8px 14px;
    font-weight: 600;
    cursor: pointer;
    font-size: 13px;
  }
  button.secondary {
    background: transparent;
    color: var(--text);
    border: 1px solid var(--border);
  }
  .tree { font-family: var(--mono); font-size: 12px; list-style: none; padding-left: 0; margin: 0; }
  .tree li { padding: 3px 0; color: var(--text); }
  .tree .sub { padding-left: 14px; color: var(--muted); }
  .tree .obj { padding-left: 28px; color: var(--accent); cursor: pointer; }
  .tree .vol { padding-left: 28px; color: var(--ok); }
  .status { font-family: var(--mono); font-size: 12px; margin: 8px 0; color: var(--muted); }
  .status.ok { color: var(--ok); }
  .status.err { color: var(--err); }
  .table-wrap { overflow-x: auto; margin-top: 10px; }
  table { width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 12px; }
  th, td {
    border: 1px solid var(--border);
    padding: 6px 8px;
    text-align: left;
    white-space: nowrap;
  }
  th { background: var(--bg); color: var(--muted); }
  pre {
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 10px;
    overflow-x: auto;
    font-family: var(--mono);
    font-size: 12px;
    max-height: 280px;
  }
  footer {
    text-align: center;
    padding: 18px;
    font-size: 12px;
    color: var(--muted);
    border-top: 1px solid var(--border);
    margin-top: 16px;
  }
  footer a { color: var(--accent); text-decoration: none; }
</style>
</head>
<body>
<header>
  <div>
    <h1>sqlhouse-local Console<span class="badge">v0.1.0</span><span id="health" class="badge">checking...</span></h1>
  </div>
  <div>
    <button class="secondary" onclick="refreshCatalog()">Refresh Catalog</button>
  </div>
</header>
<main>
  <section>
    <h2>Credentials</h2>
    <label for="cid">Client ID (local dev)</label>
    <input id="cid" value="sqlhouse-admin" />
    <div style="height:8px"></div>
    <label for="csec">Client Secret (local dev)</label>
    <input id="csec" type="password" value="local-admin-dev-secret" />
    <div style="height:12px"></div>
    <h2>Unity Catalog</h2>
    <ul id="catalog-tree" class="tree"><li>Loading...</li></ul>
  </section>
  <section>
    <h2>SQL &amp; Pipe SQL Editor</h2>
    <textarea id="sql">SHOW TABLES</textarea>
    <div class="row">
      <div>
        <label for="wh">Warehouse ID</label>
        <input id="wh" value="local-wh-0001" />
      </div>
      <div>
        <label for="disp">Disposition</label>
        <select id="disp">
          <option value="INLINE">INLINE</option>
          <option value="EXTERNAL_LINKS">EXTERNAL_LINKS</option>
        </select>
      </div>
      <div>
        <label for="fmt">Format</label>
        <select id="fmt">
          <option value="JSON_ARRAY">JSON_ARRAY</option>
          <option value="CSV">CSV</option>
          <option value="ARROW_STREAM">ARROW_STREAM</option>
        </select>
      </div>
      <div style="flex:0 0 auto">
        <button onclick="runQuery()">Run Query</button>
      </div>
    </div>
    <div id="status" class="status">Ready.</div>
    <div id="results" class="table-wrap"></div>
    <details style="margin-top:10px">
      <summary style="cursor:pointer;color:var(--muted);font-size:12px">Raw JSON response</summary>
      <pre id="raw">{}</pre>
    </details>
  </section>
</main>
<footer>
  Not affiliated with or endorsed by Databricks. &middot; Part of <a href="https://localhouse.dev">localhouse.dev</a>
</footer>
<script>
let cachedToken = null;
async function getToken() {
  const cid = document.getElementById('cid').value.trim();
  const csec = document.getElementById('csec').value;
  const r = await fetch('/oidc/v1/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ grant_type: 'client_credentials', client_id: cid, client_secret: csec })
  });
  if (!r.ok) throw new Error('Token exchange failed (HTTP ' + r.status + ')');
  const d = await r.json();
  cachedToken = d.access_token;
  return cachedToken;
}
async function api(path, opts = {}) {
  const tok = cachedToken || await getToken();
  const headers = Object.assign({ 'Authorization': 'Bearer ' + tok }, opts.headers || {});
  return fetch(path, Object.assign({}, opts, { headers }));
}
async function checkHealth() {
  const el = document.getElementById('health');
  try {
    const r = await fetch('/readyz');
    if (r.ok) { el.textContent = 'ready'; el.className = 'badge ok'; }
    else { el.textContent = 'unhealthy'; el.className = 'badge err'; }
  } catch { el.textContent = 'offline'; el.className = 'badge err'; }
}
async function refreshCatalog() {
  const tree = document.getElementById('catalog-tree');
  tree.innerHTML = '<li>Loading...</li>';
  try {
    await getToken();
    const whr = await api('/api/2.0/sql/warehouses');
    if (whr.ok) {
      const wd = await whr.json();
      if (wd.warehouses && wd.warehouses.length > 0) {
        document.getElementById('wh').value = wd.warehouses[0].id;
      }
    }
    const cr = await api('/api/2.1/unity-catalog/catalogs');
    const cd = await cr.json();
    const out = [];
    for (const c of (cd.catalogs || [])) {
      out.push('<li>' + esc(c.name) + '</li>');
      const sr = await api('/api/2.1/unity-catalog/schemas?catalog_name=' + encodeURIComponent(c.name));
      const sd = await sr.json();
      for (const s of (sd.schemas || [])) {
        out.push('<li class="sub">' + esc(s.name) + '</li>');
        const tr = await api('/api/2.1/unity-catalog/tables?catalog_name=' + encodeURIComponent(c.name) + '&schema_name=' + encodeURIComponent(s.name));
        const td = await tr.json();
        for (const t of (td.tables || [])) {
          const fq = c.name + '.' + s.name + '.' + t.name;
          out.push('<li class="obj" onclick="selectTable(\'' + escAttr(fq) + '\')">table: ' + esc(t.name) + '</li>');
        }
        const vr = await api('/api/2.1/unity-catalog/volumes?catalog_name=' + encodeURIComponent(c.name) + '&schema_name=' + encodeURIComponent(s.name));
        const vd = await vr.json();
        for (const v of (vd.volumes || [])) {
          out.push('<li class="vol">volume: ' + esc(v.name) + '</li>');
        }
      }
    }
    tree.innerHTML = out.length ? out.join('') : '<li>No catalogs visible.</li>';
  } catch (e) {
    tree.innerHTML = '<li style="color:var(--err)">' + esc(String(e)) + '</li>';
  }
}
function selectTable(fq) {
  document.getElementById('sql').value = 'FROM ' + fq + ' |> LIMIT 25';
}
async function runQuery() {
  const statusEl = document.getElementById('status');
  const resultsEl = document.getElementById('results');
  const rawEl = document.getElementById('raw');
  statusEl.className = 'status';
  statusEl.textContent = 'Running...';
  resultsEl.innerHTML = '';
  try {
    await getToken();
    const r = await api('/api/2.0/sql/statements', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        statement: document.getElementById('sql').value,
        warehouse_id: document.getElementById('wh').value.trim(),
        disposition: document.getElementById('disp').value,
        format: document.getElementById('fmt').value,
        wait_timeout: '30s'
      })
    });
    const d = await r.json();
    rawEl.textContent = JSON.stringify(d, null, 2);
    const state = d.status && d.status.state ? d.status.state : ('HTTP ' + r.status);
    if (r.ok && state === 'SUCCEEDED') {
      statusEl.className = 'status ok';
      const rows = (d.manifest && d.manifest.total_row_count) || 0;
      statusEl.textContent = state + ' — ' + rows + ' row(s)';
      renderResult(d, resultsEl);
    } else {
      statusEl.className = 'status err';
      const msg = (d.status && d.status.error && d.status.error.message) || d.message || state;
      statusEl.textContent = state + ': ' + msg;
    }
  } catch (e) {
    statusEl.className = 'status err';
    statusEl.textContent = String(e);
  }
}
function renderResult(d, container) {
  if (d.result && Array.isArray(d.result.data_array) && d.manifest && d.manifest.schema) {
    const cols = d.manifest.schema.columns || [];
    let html = '<table><thead><tr>' + cols.map(c => '<th>' + esc(c.name) + ' <span style="font-weight:400">' + esc(c.type_name) + '</span></th>').join('') + '</tr></thead><tbody>';
    for (const row of d.result.data_array) {
      html += '<tr>' + row.map(v => '<td>' + (v === null ? '<em>NULL</em>' : esc(String(v))) + '</td>').join('') + '</tr>';
    }
    html += '</tbody></table>';
    container.innerHTML = html;
  } else if (d.result && Array.isArray(d.result.external_links)) {
    let html = '<ul class="tree">';
    for (const l of d.result.external_links) {
      html += '<li>chunk ' + l.chunk_index + ': <a style="color:var(--accent)" href="' + escAttr(l.external_link) + '">download (' + l.byte_count + ' bytes, ' + l.row_count + ' rows)</a></li>';
    }
    html += '</ul>';
    container.innerHTML = html;
  }
}
function esc(s) { return s.replace(/[&<>"']/g, c => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c])); }
function escAttr(s) { return esc(s).replace(/`/g, '&#96;'); }
checkHealth();
refreshCatalog();
</script>
</body>
</html>
"#;
