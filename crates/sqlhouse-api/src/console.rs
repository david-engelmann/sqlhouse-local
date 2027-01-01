use axum::response::Html;

/// Zero-CDN embedded obsidian/amber/emerald Web Console served at `GET /`.
pub async fn web_console() -> Html<&'static str> {
    Html(CONSOLE_HTML)
}

const CONSOLE_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>sqlhouse-local Console</title>
<style>
  :root {
    --bg: #09090b;
    --panel: #121318;
    --panel-alt: #181920;
    --code: #0b0c10;
    --border: rgba(255, 255, 255, 0.09);
    --text: #fafafa;
    --muted: #a1a1aa;
    --dim: #71717a;
    --accent: #f97316;
    --accent-soft: rgba(249, 115, 22, 0.14);
    --teal: #10b981;
    --teal-soft: rgba(16, 185, 129, 0.12);
    --ok: #34d399;
    --err: #f87171;
    --mono: "SF Mono", ui-monospace, Menlo, Monaco, Consolas, monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "Segoe UI", Inter, sans-serif;
    line-height: 1.45;
    min-height: 100vh;
    overflow-x: hidden;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 13px 22px;
    border-bottom: 1px solid var(--border);
    background: rgba(18, 19, 24, 0.92);
    backdrop-filter: blur(12px);
    position: sticky;
    top: 0;
    z-index: 20;
  }
  .brand { display: flex; align-items: center; gap: 10px; font-weight: 800; font-size: 16px; letter-spacing: -0.02em; }
  .brand-pill {
    background: var(--accent);
    color: #fff;
    font-family: var(--mono);
    font-size: 11px;
    padding: 2px 8px;
    border-radius: 6px;
    letter-spacing: 0.04em;
  }
  .badge {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 11px;
    font-family: var(--mono);
    font-weight: 600;
    padding: 3px 9px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--panel-alt);
    color: var(--muted);
  }
  .badge.ok { color: var(--ok); border-color: rgba(52, 211, 153, 0.35); background: var(--teal-soft); }
  .badge.err { color: var(--err); border-color: rgba(248, 113, 113, 0.35); }
  main {
    display: grid;
    grid-template-columns: 310px minmax(0, 1fr);
    gap: 16px;
    padding: 18px 22px 32px;
    max-width: 1440px;
    margin: 0 auto;
  }
  @media (max-width: 920px) { main { grid-template-columns: minmax(0, 1fr); } }
  .col { display: grid; gap: 16px; align-content: start; min-width: 0; }
  section {
    min-width: 0;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px;
  }
  h2 {
    margin: 0 0 10px 0;
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--muted);
  }
  label { display: block; font-size: 11px; color: var(--muted); margin-bottom: 4px; }
  input, select, textarea {
    width: 100%;
    background: var(--code);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 8px 10px;
    font-family: var(--mono);
    font-size: 12px;
  }
  textarea { min-height: 110px; resize: vertical; }
  .presets { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; }
  .preset {
    padding: 4px 10px;
    border-radius: 999px;
    border: 1px solid var(--border);
    background: var(--panel-alt);
    color: var(--muted);
    font-size: 11px;
    font-weight: 600;
    cursor: pointer;
  }
  .preset:hover { color: #fff; border-color: var(--accent); }
  .row { display: flex; gap: 10px; align-items: end; flex-wrap: wrap; margin: 10px 0; }
  .row > div { flex: 1; min-width: 130px; }
  button {
    background: linear-gradient(135deg, #ff5a36 0%, #f97316 100%);
    color: #fff;
    border: none;
    border-radius: 8px;
    padding: 8px 14px;
    font-weight: 700;
    cursor: pointer;
    font-size: 12px;
  }
  button:hover { filter: brightness(1.07); }
  button.secondary {
    background: var(--panel-alt);
    color: var(--text);
    border: 1px solid var(--border);
  }
  button.secondary:hover { border-color: var(--teal); filter: none; }
  .tree { font-family: var(--mono); font-size: 12px; list-style: none; display: grid; gap: 3px; }
  .tree .sub { padding-left: 14px; color: var(--muted); }
  .tree .obj { padding-left: 26px; color: #fdba74; cursor: pointer; }
  .tree .obj:hover { text-decoration: underline; }
  .tree .vol { padding-left: 26px; color: #6ee7b7; cursor: pointer; }
  .tree .vol:hover { text-decoration: underline; }
  .vol-files { list-style: none; display: grid; gap: 5px; margin-top: 8px; font-family: var(--mono); font-size: 11px; }
  .vol-files li {
    display: flex; align-items: center; justify-content: space-between; gap: 6px;
    padding: 6px 8px; background: var(--code); border: 1px solid var(--border); border-radius: 6px;
  }
  .status {
    font-family: var(--mono);
    font-size: 12px;
    margin: 8px 0;
    padding: 8px 11px;
    border-radius: 8px;
    background: var(--code);
    border: 1px solid var(--border);
    color: var(--muted);
  }
  .status.ok { color: var(--ok); border-color: rgba(52, 211, 153, 0.35); }
  .status.err { color: var(--err); border-color: rgba(248, 113, 113, 0.35); }
  .table-wrap { max-width: 100%; overflow-x: auto; margin-top: 10px; border: 1px solid var(--border); border-radius: 8px; }
  table { width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 12px; }
  th, td {
    border-bottom: 1px solid rgba(255, 255, 255, 0.06);
    padding: 7px 9px;
    text-align: left;
    white-space: nowrap;
  }
  th { background: var(--code); color: var(--muted); }
  tr:last-child td { border-bottom: none; }
  pre {
    background: var(--code);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px;
    overflow-x: auto;
    font-family: var(--mono);
    font-size: 11px;
    max-height: 260px;
    color: #e4e4e7;
  }
  footer {
    text-align: center;
    padding: 18px;
    font-size: 12px;
    color: var(--dim);
    border-top: 1px solid var(--border);
    margin-top: 12px;
  }
  footer a { color: #6ee7b7; text-decoration: none; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <svg width="24" height="24" viewBox="0 0 64 64" aria-hidden="true">
      <rect x="2" y="2" width="60" height="60" rx="14" fill="#181920" stroke="#30323d" stroke-width="3"/>
      <path d="M16 21 L29 32 L16 43" fill="none" stroke="#f97316" stroke-width="6" stroke-linecap="round" stroke-linejoin="round"/>
      <line x1="36" y1="18" x2="36" y2="46" stroke="#fafafa" stroke-width="5" stroke-linecap="round"/>
      <circle cx="46" cy="32" r="5.5" fill="#10b981"/>
    </svg>
    <span>sqlhouse-local Console</span>
    <span class="brand-pill">sqlhoused v0.1.0</span>
    <span id="health" class="badge">checking...</span>
    <span id="metrics-pill" class="badge">stmts: 0</span>
  </div>
  <div style="display:flex; gap:8px;">
    <button class="secondary" onclick="refreshAll()">Refresh</button>
  </div>
</header>
<main>
  <div class="col">
    <section>
      <h2>Principal (Local OAuth)</h2>
      <label for="preset-principal">Quick Switch</label>
      <select id="preset-principal" onchange="applyPrincipal()">
        <option value="admin">sqlhouse-admin (ALL_PRIVILEGES)</option>
        <option value="reader">sqlhouse-reader (SELECT, READ_VOLUME)</option>
        <option value="guest">sqlhouse-guest (no grants)</option>
      </select>
      <div style="height:8px"></div>
      <label for="cid">Client ID</label>
      <input id="cid" value="sqlhouse-admin" />
      <div style="height:8px"></div>
      <label for="csec">Client Secret</label>
      <input id="csec" type="password" value="local-admin-dev-secret" />
    </section>

    <section>
      <h2>Unity Catalog Explorer</h2>
      <ul id="catalog-tree" class="tree"><li>Loading...</li></ul>
    </section>

    <section>
      <h2>Volumes FS</h2>
      <label for="vol-target">Volume (catalog.schema.volume)</label>
      <input id="vol-target" value="workspace.default.sample_vol" />
      <div style="height:8px"></div>
      <label for="vol-file">Relative Path</label>
      <input id="vol-file" value="hello.txt" />
      <div style="height:8px"></div>
      <label for="vol-body">Content</label>
      <input id="vol-body" value="hello from console" />
      <div style="display:flex; gap:6px; flex-wrap:wrap; margin-top:10px;">
        <button onclick="volPut()">PUT</button>
        <button class="secondary" onclick="volList()">LIST</button>
      </div>
      <ul id="vol-files" class="vol-files"></ul>
    </section>
  </div>

  <div class="col">
    <section>
      <h2>SQL &amp; Pipe SQL Editor</h2>
      <div class="presets">
        <button class="preset" onclick="setSql('SHOW TABLES')">SHOW TABLES</button>
        <button class="preset" onclick="setSql('FROM workspace.default.sample_events |> WHERE id >= 2 |> SELECT id, name, score |> ORDER BY id')">Pipe SQL |&gt;</button>
        <button class="preset" onclick="setSql('DESCRIBE TABLE workspace.default.sample_events')">DESCRIBE</button>
        <button class="preset" onclick="setExt()">EXTERNAL_LINKS</button>
        <button class="preset" onclick="setSql('CREATE TABLE IF NOT EXISTS workspace.default.demo_notes (id BIGINT, body STRING) USING DELTA')">CREATE TABLE</button>
      </div>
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
        <div style="flex:0 0 auto; display:flex; gap:6px;">
          <button onclick="runQuery()">Run Query</button>
          <button class="secondary" onclick="copyCurl()">Copy curl</button>
        </div>
      </div>
      <div id="status" class="status">Ready.</div>
      <div id="results" class="table-wrap" style="display:none"></div>
      <details style="margin-top:12px" open>
        <summary style="cursor:pointer;color:var(--muted);font-size:12px;margin-bottom:6px;">Raw Databricks wire JSON</summary>
        <pre id="raw">{}</pre>
      </details>
    </section>
  </div>
</main>
<footer>
  Not affiliated with or endorsed by Databricks. &middot; Part of <a href="https://localhouse.dev">localhouse.dev</a>
</footer>
<script>
let cachedToken = null;
const creds = {
  admin: ["sqlhouse-admin", "local-admin-dev-secret"],
  reader: ["sqlhouse-reader", "local-reader-dev-secret"],
  guest: ["sqlhouse-guest", "local-guest-dev-secret"],
};
function applyPrincipal() {
  const pair = creds[document.getElementById('preset-principal').value];
  if (pair) {
    document.getElementById('cid').value = pair[0];
    document.getElementById('csec').value = pair[1];
    cachedToken = null;
    refreshCatalog();
  }
}
function setSql(q) {
  document.getElementById('sql').value = q;
  document.getElementById('disp').value = 'INLINE';
  document.getElementById('fmt').value = 'JSON_ARRAY';
}
function setExt() {
  document.getElementById('sql').value = 'SELECT id, name, score FROM workspace.default.sample_events ORDER BY id';
  document.getElementById('disp').value = 'EXTERNAL_LINKS';
  document.getElementById('fmt').value = 'ARROW_STREAM';
}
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
  try {
    const mr = await fetch('/metrics');
    if (mr.ok) {
      const txt = await mr.text();
      const m = txt.match(/sqlhouse_statements_total\s+(\d+)/);
      if (m) document.getElementById('metrics-pill').textContent = 'stmts: ' + m[1];
    }
  } catch {}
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
          const fq = c.name + '.' + s.name + '.' + v.name;
          out.push('<li class="vol" onclick="selectVol(\'' + escAttr(fq) + '\')">volume: ' + esc(v.name) + '</li>');
        }
      }
    }
    tree.innerHTML = out.length ? out.join('') : '<li>No catalogs visible.</li>';
  } catch (e) {
    tree.innerHTML = '<li style="color:var(--err)">' + esc(String(e)) + '</li>';
  }
}
function selectTable(fq) {
  setSql('FROM ' + fq + ' |> LIMIT 25');
}
function selectVol(fq) {
  document.getElementById('vol-target').value = fq;
  volList();
}
function parseVolParts() {
  const parts = document.getElementById('vol-target').value.trim().split('.');
  if (parts.length !== 3) throw new Error('Volume must be catalog.schema.volume');
  return parts;
}
async function volPut() {
  const statusEl = document.getElementById('status');
  try {
    await getToken();
    const [c, s, v] = parseVolParts();
    const path = document.getElementById('vol-file').value.trim();
    const body = document.getElementById('vol-body').value;
    const r = await api(`/api/2.0/fs/files/Volumes/${c}/${s}/${v}/${path}?overwrite=true`, { method: 'PUT', body });
    if (r.ok || r.status === 204) {
      statusEl.className = 'status ok';
      statusEl.textContent = `HTTP ${r.status} — PUT ${path}`;
      volList();
    } else {
      const txt = await r.text();
      document.getElementById('raw').textContent = txt;
      statusEl.className = 'status err';
      statusEl.textContent = `HTTP ${r.status} — PUT failed`;
    }
  } catch (e) {
    statusEl.className = 'status err';
    statusEl.textContent = String(e);
  }
}
async function volList() {
  const listEl = document.getElementById('vol-files');
  try {
    await getToken();
    const [c, s, v] = parseVolParts();
    const r = await api(`/api/2.0/fs/directories/Volumes/${c}/${s}/${v}/`);
    const d = await r.json();
    if (!r.ok) {
      listEl.innerHTML = `<li style="color:var(--err)">HTTP ${r.status}</li>`;
      return;
    }
    const items = d.contents || [];
    listEl.innerHTML = items.length ? items.map(it =>
      `<li><span>${esc(it.name)} (${it.file_size}B)</span><span style="display:flex;gap:4px;">` +
      `<button class="secondary" style="padding:2px 7px;font-size:10px" onclick="volRead('${escAttr(it.name)}')">GET</button>` +
      `<button class="secondary" style="padding:2px 7px;font-size:10px" onclick="volDel('${escAttr(it.name)}')">DEL</button>` +
      `</span></li>`
    ).join('') : '<li style="color:var(--muted)">Empty volume</li>';
  } catch (e) {
    listEl.innerHTML = `<li style="color:var(--err)">${esc(String(e))}</li>`;
  }
}
async function volRead(name) {
  const [c, s, v] = parseVolParts();
  const r = await api(`/api/2.0/fs/files/Volumes/${c}/${s}/${v}/${name}`);
  const txt = await r.text();
  document.getElementById('raw').textContent = txt;
  const statusEl = document.getElementById('status');
  statusEl.className = r.ok ? 'status ok' : 'status err';
  statusEl.textContent = `HTTP ${r.status} — GET ${name} (${txt.length}B)`;
}
async function volDel(name) {
  const [c, s, v] = parseVolParts();
  const r = await api(`/api/2.0/fs/files/Volumes/${c}/${s}/${v}/${name}`, { method: 'DELETE' });
  const statusEl = document.getElementById('status');
  statusEl.className = (r.ok || r.status === 204) ? 'status ok' : 'status err';
  statusEl.textContent = `HTTP ${r.status} — DELETE ${name}`;
  volList();
}
async function runQuery() {
  const statusEl = document.getElementById('status');
  const resultsEl = document.getElementById('results');
  const rawEl = document.getElementById('raw');
  statusEl.className = 'status';
  statusEl.textContent = 'Running...';
  resultsEl.style.display = 'none';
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
    checkHealth();
  } catch (e) {
    statusEl.className = 'status err';
    statusEl.textContent = String(e);
  }
}
function renderResult(d, container) {
  if (d.result && Array.isArray(d.result.data_array) && d.manifest && d.manifest.schema) {
    const cols = d.manifest.schema.columns || [];
    let html = '<table><thead><tr>' + cols.map(c => '<th>' + esc(c.name) + ' <span style="font-weight:400;color:#71717a">' + esc(c.type_name) + '</span></th>').join('') + '</tr></thead><tbody>';
    for (const row of d.result.data_array) {
      html += '<tr>' + row.map(v => '<td>' + (v === null ? '<em>NULL</em>' : esc(String(v))) + '</td>').join('') + '</tr>';
    }
    html += '</tbody></table>';
    container.innerHTML = html;
    container.style.display = 'block';
  } else if (d.result && Array.isArray(d.result.external_links)) {
    let html = '<ul class="tree" style="padding:10px">';
    for (const l of d.result.external_links) {
      html += '<li>chunk ' + l.chunk_index + ': <a style="color:#6ee7b7" href="' + escAttr(l.external_link) + '">download (' + l.byte_count + ' bytes, ' + l.row_count + ' rows)</a></li>';
    }
    html += '</ul>';
    container.innerHTML = html;
    container.style.display = 'block';
  }
}
function copyCurl() {
  const payload = JSON.stringify({
    warehouse_id: document.getElementById('wh').value.trim(),
    statement: document.getElementById('sql').value,
    disposition: document.getElementById('disp').value,
    format: document.getElementById('fmt').value,
    wait_timeout: '30s'
  });
  const cmd = `curl -sf -X POST ${location.origin}/api/2.0/sql/statements -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '${payload.replace(/'/g, "'\\''")}' | jq .`;
  navigator.clipboard?.writeText(cmd);
  const el = document.getElementById('status');
  el.className = 'status ok';
  el.textContent = 'Copied curl snippet to clipboard.';
}
function refreshAll() { checkHealth(); refreshCatalog(); }
function esc(s) { return s.replace(/[&<>"']/g, c => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c])); }
function escAttr(s) { return esc(s).replace(/`/g, '&#96;'); }
refreshAll();
</script>
</body>
</html>
"##;
