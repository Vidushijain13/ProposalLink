'use strict';

const http = require('http');
const crypto = require('crypto');

// ---------------------------------------------------------------------------
// Configuration & Storage (Upstash Redis / Vercel KV REST + in-memory fallback)
// ---------------------------------------------------------------------------

const PORT = Number(process.env.PORT) || 3000;
const EXPIRY_DAYS = 30;
const MAX_BODY_BYTES = 1024 * 1024; // 1 MB

const KV_URL = (process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, '');
const KV_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || '';
const USE_KV = Boolean(KV_URL && KV_TOKEN);

const memoryStore = new Map();

async function kvCommand(args) {
  const res = await fetch(KV_URL, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${KV_TOKEN}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(args),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => '');
    throw new Error(`KV request failed (${res.status}): ${text}`);
  }
  const data = await res.json();
  if (data && data.error) {
    throw new Error(`KV error: ${data.error}`);
  }
  return data ? data.result : null;
}

async function dbGet(key) {
  if (USE_KV) {
    const raw = await kvCommand(['GET', key]);
    return raw == null ? null : String(raw);
  }
  return memoryStore.has(key) ? memoryStore.get(key) : null;
}

async function dbSet(key, value) {
  const str = String(value);
  if (USE_KV) {
    await kvCommand(['SET', key, str]);
    return;
  }
  memoryStore.set(key, str);
}

async function getWorkspace(key) {
  if (!key || !/^[a-f0-9]{16,64}$/i.test(key)) return null;
  const raw = await dbGet(`ws:${key}`);
  if (!raw) return null;
  const ws = JSON.parse(raw);
  if (!Array.isArray(ws.quotes)) ws.quotes = [];
  if (typeof ws.upi !== 'string') ws.upi = '';
  if (typeof ws.name !== 'string') ws.name = '';
  return ws;
}

async function saveWorkspace(key, ws) {
  await dbSet(`ws:${key}`, JSON.stringify(ws));
}

async function findProposal(id) {
  if (!id || !/^[a-f0-9]{8,32}$/i.test(id)) return null;
  const key = await dbGet(`pidx:${id}`);
  if (!key) return null;
  const ws = await getWorkspace(key);
  if (!ws) return null;
  const index = ws.quotes.findIndex((q) => q.id === id);
  if (index === -1) return null;
  return { key, ws, proposal: ws.quotes[index], index };
}

async function saveProposalIndex(id, key) {
  await dbSet(`pidx:${id}`, key);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function esc(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function getBaseUrl(req) {
  const protoHeader = req.headers['x-forwarded-proto'];
  const proto = protoHeader ? String(protoHeader).split(',')[0].trim() : 'http';
  const hostHeader = req.headers['x-forwarded-host'] || req.headers.host || `localhost:${PORT}`;
  const host = String(hostHeader).split(',')[0].trim();
  return `${proto}://${host}`;
}

function futureIso(days) {
  return new Date(Date.now() + days * 24 * 60 * 60 * 1000).toISOString();
}

function isExpired(proposal) {
  if (!proposal || proposal.status === 'approved') return false;
  if (!proposal.expiresAt) return false;
  const ts = new Date(proposal.expiresAt).getTime();
  return Number.isFinite(ts) && Date.now() > ts;
}

function effectiveStatus(proposal) {
  if (proposal.status === 'approved') return 'approved';
  if (isExpired(proposal)) return 'expired';
  return proposal.status || 'sent';
}

function calcTotal(items) {
  if (!Array.isArray(items)) return 0;
  return items.reduce((sum, item) => sum + (Number(item && item.amount) || 0), 0);
}

function formatINR(amount) {
  const num = Number(amount) || 0;
  const hasDecimals = Math.abs(num % 1) > 1e-9;
  return new Intl.NumberFormat('en-IN', {
    style: 'currency',
    currency: 'INR',
    minimumFractionDigits: hasDecimals ? 2 : 0,
    maximumFractionDigits: 2,
  }).format(num);
}

function formatDate(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleDateString('en-IN', {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
  });
}

function buildUpiLink(upi, payeeName, amount, proposal) {
  const note = `Proposal ${proposal.id} - ${proposal.title || ''}`.slice(0, 60);
  const params = new URLSearchParams({
    pa: upi,
    pn: payeeName || 'ProposalLink',
    am: (Number(amount) || 0).toFixed(2),
    cu: 'INR',
    tn: note,
  });
  return `upi://pay?${params.toString()}`;
}

function parseAmount(raw) {
  const cleaned = String(raw ?? '')
    .replace(/₹/g, '')
    .replace(/,/g, '')
    .replace(/\bINR\b/gi, '')
    .trim();
  if (!cleaned) return NaN;
  const num = Number(cleaned);
  return Number.isFinite(num) ? num : NaN;
}

function normalizeItemsArray(rawItems) {
  if (!Array.isArray(rawItems)) return { items: [], error: null };
  const items = [];
  for (let i = 0; i < rawItems.length; i++) {
    const entry = rawItems[i];
    if (!entry || typeof entry !== 'object') {
      return { items: [], error: `Item ${i + 1} must be an object with description and amount.` };
    }
    const description = String(entry.description ?? '').trim();
    const amount = parseAmount(entry.amount);
    if (!description) {
      return { items: [], error: `Item ${i + 1} is missing a description.` };
    }
    if (!Number.isFinite(amount) || amount < 0) {
      return { items: [], error: `Item "${description}" has an invalid amount.` };
    }
    items.push({ description, amount });
  }
  return { items, error: null };
}

function normalizeMilestonesArray(rawMilestones) {
  if (!Array.isArray(rawMilestones)) return { milestones: [], error: null };
  const milestones = [];
  for (let i = 0; i < rawMilestones.length; i++) {
    const entry = rawMilestones[i];
    if (!entry || typeof entry !== 'object') {
      return { milestones: [], error: `Milestone ${i + 1} must be an object with name, due, and deliverable.` };
    }
    const name = String(entry.name ?? '').trim();
    const due = String(entry.due ?? '').trim();
    const deliverable = String(entry.deliverable ?? '').trim();
    if (!name) {
      return { milestones: [], error: `Milestone ${i + 1} is missing a name.` };
    }
    milestones.push({ name, due, deliverable });
  }
  return { milestones, error: null };
}

function parseItemsText(text) {
  const lines = String(text ?? '')
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);
  const items = [];
  for (let i = 0; i < lines.length; i++) {
    const parts = lines[i].split('|');
    if (parts.length < 2) {
      return { items: [], error: `Pricing line ${i + 1} must use the format: description | amount` };
    }
    const description = parts.slice(0, -1).join('|').trim();
    const amountRaw = parts[parts.length - 1].trim();
    const amount = parseAmount(amountRaw);
    if (!description) {
      return { items: [], error: `Pricing line ${i + 1} is missing a description.` };
    }
    if (!Number.isFinite(amount) || amount < 0) {
      return { items: [], error: `Pricing line ${i + 1} has an invalid amount: "${amountRaw}".` };
    }
    items.push({ description, amount });
  }
  return { items, error: null };
}

function parseMilestonesText(text) {
  const lines = String(text ?? '')
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);
  const milestones = [];
  for (let i = 0; i < lines.length; i++) {
    const parts = lines[i].split('|').map((p) => p.trim());
    const name = parts[0] || '';
    const due = parts[1] || '';
    const deliverable = parts.slice(2).join(' | ').trim();
    if (!name) {
      return { milestones: [], error: `Milestone line ${i + 1} is missing a name.` };
    }
    milestones.push({ name, due, deliverable });
  }
  return { milestones, error: null };
}

function formatItemsText(items) {
  if (!Array.isArray(items)) return '';
  return items.map((item) => `${item.description} | ${item.amount}`).join('\n');
}

function formatMilestonesText(milestones) {
  if (!Array.isArray(milestones)) return '';
  return milestones
    .map((m) => [m.name || '', m.due || '', m.deliverable || ''].join(' | '))
    .join('\n');
}

// ---------------------------------------------------------------------------
// HTTP Request / Response Helpers
// ---------------------------------------------------------------------------

async function readRawBody(req) {
  if (typeof req.body === 'string') return req.body;
  if (Buffer.isBuffer(req.body)) return req.body.toString('utf8');
  if (req.body && typeof req.body === 'object') return JSON.stringify(req.body);

  return new Promise((resolve, reject) => {
    let total = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > MAX_BODY_BYTES) {
        req.destroy();
        reject(new Error('Request body too large'));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

async function readFormBody(req) {
  const ct = String(req.headers['content-type'] || '').toLowerCase();
  if (req.body && typeof req.body === 'object' && !Buffer.isBuffer(req.body) && !ct.includes('json')) {
    return req.body;
  }
  const raw = await readRawBody(req);
  if (ct.includes('application/json')) {
    try {
      return JSON.parse(raw || '{}');
    } catch {
      return {};
    }
  }
  const params = new URLSearchParams(raw);
  const out = {};
  for (const [k, v] of params.entries()) {
    out[k] = v;
  }
  return out;
}

async function readJsonBody(req) {
  if (req.body && typeof req.body === 'object' && !Buffer.isBuffer(req.body)) {
    return { data: req.body, error: null };
  }
  const raw = await readRawBody(req);
  if (!raw.trim()) return { data: null, error: 'Empty body' };
  try {
    return { data: JSON.parse(raw), error: null };
  } catch {
    return { data: null, error: 'Invalid JSON' };
  }
}

function sendHtml(res, status, html, extraHeaders = {}) {
  const buf = Buffer.from(html, 'utf8');
  res.writeHead(status, {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Length': buf.length,
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    ...extraHeaders,
  });
  res.end(buf);
}

function sendJson(res, status, payload, extraHeaders = {}) {
  const buf = Buffer.from(JSON.stringify(payload), 'utf8');
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': buf.length,
    'X-Content-Type-Options': 'nosniff',
    ...extraHeaders,
  });
  res.end(buf);
}

function sendRedirect(res, location, extraHeaders = {}) {
  res.writeHead(303, {
    Location: location,
    ...extraHeaders,
  });
  res.end();
}

// ---------------------------------------------------------------------------
// HTML Templates & Styles
// ---------------------------------------------------------------------------

const CSS = `
  *, *::before, *::after { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 24px 16px 48px;
    background: #eef1f6;
    color: #17213a;
    font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
  }
  .card {
    max-width: 640px;
    margin: 0 auto;
    background: #ffffff;
    padding: 32px;
    border-top: 6px solid #2540c9;
    border-radius: 6px;
    box-shadow: 0 2px 10px rgba(23, 33, 58, 0.06);
  }
  .brand {
    display: inline-block;
    font-size: 13px;
    font-weight: 700;
    letter-spacing: 0.04em;
    text-transform: uppercase;
    color: #2540c9;
    text-decoration: none;
    margin-bottom: 16px;
  }
  h1 {
    margin: 0 0 12px;
    font-size: 26px;
    line-height: 1.25;
    color: #17213a;
  }
  h2 {
    margin: 28px 0 10px;
    font-size: 18px;
    color: #17213a;
  }
  h3 {
    margin: 20px 0 8px;
    font-size: 15px;
    color: #17213a;
  }
  p { margin: 0 0 14px; }
  .muted { color: #4e5d7a; font-size: 14px; }
  .small { font-size: 13px; color: #5b6882; }
  hr {
    border: 0;
    border-top: 1px solid #dde3ee;
    margin: 24px 0;
  }
  label {
    display: block;
    font-size: 14px;
    font-weight: 600;
    margin-bottom: 6px;
    color: #17213a;
  }
  input[type="text"],
  textarea {
    width: 100%;
    padding: 10px 12px;
    font-family: inherit;
    font-size: 15px;
    color: #17213a;
    background: #ffffff;
    border: 1px solid #9aa5bd;
    border-radius: 4px;
    margin-bottom: 16px;
  }
  input[type="text"]:focus,
  textarea:focus {
    outline: none;
    border-color: #2540c9;
    box-shadow: 0 0 0 3px rgba(37, 64, 201, 0.14);
  }
  input:disabled,
  textarea:disabled {
    background: #f4f6fa;
    color: #5b6882;
    cursor: not-allowed;
  }
  textarea {
    min-height: 96px;
    resize: vertical;
  }
  .btn, button {
    display: inline-block;
    padding: 11px 18px;
    font-family: inherit;
    font-size: 15px;
    font-weight: 600;
    color: #ffffff;
    background: #2540c9;
    border: 1px solid #2540c9;
    border-radius: 4px;
    cursor: pointer;
    text-decoration: none;
    text-align: center;
  }
  .btn:hover, button:hover {
    background: #1d33a6;
    border-color: #1d33a6;
  }
  .btn-secondary {
    background: #ffffff;
    color: #17213a;
    border: 1px solid #9aa5bd;
  }
  .btn-secondary:hover {
    background: #f4f6fa;
    border-color: #17213a;
  }
  .btn-success {
    background: #157347;
    border-color: #157347;
    color: #ffffff;
  }
  .btn-success:hover {
    background: #115c39;
    border-color: #115c39;
  }
  .btn-sm {
    padding: 6px 12px;
    font-size: 13px;
  }
  .btn-row {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    align-items: center;
    margin-top: 8px;
  }
  .banner {
    padding: 12px 14px;
    border-radius: 4px;
    font-size: 14px;
    margin-bottom: 18px;
    border: 1px solid transparent;
  }
  .banner-success {
    background: #e9f7ef;
    border-color: #a8dfc0;
    color: #115731;
    font-weight: 600;
  }
  .banner-error {
    background: #fdf0f0;
    border-color: #f1b8b8;
    color: #8c1d1d;
  }
  .banner-warn {
    background: #fff8e6;
    border-color: #f0d18a;
    color: #7a4f01;
  }
  .banner-info {
    background: #eef2fc;
    border-color: #c5d1f5;
    color: #1b319c;
  }
  .code-box {
    background: #f4f6fa;
    border: 1px solid #cdd5e3;
    border-radius: 4px;
    padding: 12px;
    margin: 10px 0 12px;
    display: flex;
    gap: 10px;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
  }
  .code-box code {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 13px;
    color: #17213a;
    word-break: break-all;
    flex: 1 1 220px;
  }
  .table-wrap {
    width: 100%;
    overflow-x: auto;
    margin: 12px 0 20px;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 14px;
  }
  th, td {
    text-align: left;
    padding: 10px 8px;
    border-bottom: 1px solid #dde3ee;
    vertical-align: top;
  }
  th {
    font-size: 12px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: #5b6882;
    font-weight: 700;
  }
  .num {
    text-align: right;
    white-space: nowrap;
  }
  .total-row td {
    font-weight: 700;
    font-size: 15px;
    border-bottom: 0;
    border-top: 2px solid #17213a;
    padding-top: 12px;
  }
  .badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    text-transform: capitalize;
    white-space: nowrap;
  }
  .badge-sent { background: #e8edfc; color: #1d33a6; }
  .badge-viewed { background: #e6f4f8; color: #0c5468; }
  .badge-changes { background: #fff3d6; color: #7a4f01; }
  .badge-approved { background: #e3f5eb; color: #115731; }
  .badge-expired { background: #eceff4; color: #4e5d7a; }
  .meta-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
    gap: 12px;
    background: #f6f8fb;
    border: 1px solid #dde3ee;
    border-radius: 4px;
    padding: 14px;
    margin: 16px 0 22px;
    font-size: 13px;
  }
  .meta-label {
    display: block;
    color: #5b6882;
    font-size: 11px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    margin-bottom: 2px;
  }
  .meta-value {
    font-weight: 600;
    color: #17213a;
  }
  .scope-box {
    white-space: pre-wrap;
    background: #fafbfd;
    border-left: 3px solid #2540c9;
    padding: 12px 14px;
    margin: 8px 0 20px;
    font-size: 15px;
  }
  .action-card {
    border: 1px solid #dde3ee;
    border-radius: 4px;
    padding: 18px;
    margin-top: 16px;
    background: #fafbfd;
  }
  .hint {
    font-size: 12px;
    color: #5b6882;
    margin: -10px 0 14px;
  }
  .footer {
    max-width: 640px;
    margin: 18px auto 0;
    text-align: center;
    font-size: 12px;
    color: #6b7892;
  }
  a { color: #2540c9; }
  @media (max-width: 480px) {
    body { padding: 14px 10px 36px; }
    .card { padding: 22px 18px; }
    h1 { font-size: 22px; }
  }
`;

function layout(title, bodyHtml, options = {}) {
  const showBrand = options.showBrand !== false;
  const brandHref = options.brandHref || '/';
  const brandText = options.brandText || 'ProposalLink';
  const footerText = options.footerText || 'ProposalLink — Client proposals & SOW tracker powered by your own Claude plan.';

  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>${esc(title)} — ProposalLink</title>
  <style>${CSS}</style>
</head>
<body>
  <main class="card">
    ${showBrand ? `<a class="brand" href="${esc(brandHref)}">${esc(brandText)}</a>` : ''}
    ${bodyHtml}
  </main>
  <footer class="footer">${esc(footerText)}</footer>
</body>
</html>`;
}

function statusBadge(status) {
  const cls =
    status === 'approved'
      ? 'badge-approved'
      : status === 'viewed'
        ? 'badge-viewed'
        : status === 'changes requested'
          ? 'badge-changes'
          : status === 'expired'
            ? 'badge-expired'
            : 'badge-sent';
  return `<span class="badge ${cls}">${esc(status)}</span>`;
}

function renderNotFound(message) {
  return layout(
    'Not found',
    `<h1>Not found</h1>
     <p class="muted">${esc(message)}</p>
     <p><a class="btn" href="/">Go to ProposalLink</a></p>`
  );
}

// ---------------------------------------------------------------------------
// Page Renderers
// ---------------------------------------------------------------------------

function renderLanding(errorMsg = '') {
  return layout(
    'Client proposals via Claude',
    `<h1>Tell Claude about the job. Send your client a link.</h1>
     <p class="muted">Claude writes the proposal. ProposalLink puts it online, shows when it&#39;s opened and records the yes.</p>
     ${errorMsg ? `<div class="banner banner-error">${esc(errorMsg)}</div>` : ''}
     <form method="POST" action="/new" style="margin-top: 24px;">
       <label for="name">Your name or business</label>
       <input id="name" name="name" type="text" required placeholder="e.g. Aarav Design Studio" autocomplete="organization">
       <button type="submit">Create my workspace</button>
     </form>
     <hr>
     <p class="small">No account or API key needed. Once created, you&#39;ll get a private MCP connector URL to paste into Claude.</p>`,
    { brandHref: '/' }
  );
}

function renderDashboard(key, ws, baseUrl, options = {}) {
  const mcpUrl = `${baseUrl}/mcp/${key}`;
  const savedBanner = options.saved
    ? `<div class="banner banner-success" role="status">Details saved!</div>`
    : '';
  const errorBanner = options.error
    ? `<div class="banner banner-error" role="alert">${esc(options.error)}</div>`
    : '';

  const rows = ws.quotes
    .slice()
    .reverse()
    .map((p) => {
      const status = effectiveStatus(p);
      const total = calcTotal(p.items);
      return `<tr>
        <td><a href="/d/${esc(key)}/${esc(p.id)}"><strong>${esc(p.title || 'Untitled proposal')}</strong></a></td>
        <td>${esc(p.client || '—')}</td>
        <td>${statusBadge(status)}</td>
        <td><a href="/proposal/${esc(p.id)}?preview=1">Preview</a></td>
        <td class="num">${esc(formatINR(total))}</td>
      </tr>`;
    })
    .join('');

  const proposalsSection = ws.quotes.length
    ? `<div class="table-wrap">
         <table>
           <thead>
             <tr>
               <th>Title</th>
               <th>Client</th>
               <th>Status</th>
               <th>Preview</th>
               <th class="num">Total</th>
             </tr>
           </thead>
           <tbody>${rows}</tbody>
         </table>
       </div>`
    : `<div class="banner banner-info">
         No proposals yet. Connect Claude using the URL above and ask: <em>&ldquo;Create a proposal for Acme Co for a website redesign with 3 milestones and pricing in INR.&rdquo;</em>
       </div>`;

  return layout(
    ws.name || 'Workspace',
    `${savedBanner}
     ${errorBanner}
     <h1>${esc(ws.name)}</h1>
     <p class="muted">Your private MCP connector URL for Claude:</p>
     <div class="code-box">
       <code id="mcp-url">${esc(mcpUrl)}</code>
       <button type="button" class="btn btn-secondary btn-sm" id="copy-btn">Copy URL</button>
     </div>
     <p class="small">To connect: open Claude &rarr; <strong>Settings</strong> &rarr; <strong>Connectors</strong> &rarr; <strong>Add custom connector</strong>, paste the URL above, and save. Keep this dashboard link private.</p>

     <hr>
     <h2>Proposals (${ws.quotes.length})</h2>
     ${proposalsSection}

     <hr>
     <h2>Business &amp; payment details</h2>
     <form method="POST" action="/d/${esc(key)}">
       <label for="ws-name">Business name</label>
       <input id="ws-name" name="name" type="text" required value="${esc(ws.name)}">
       <label for="ws-upi">UPI ID for payments (optional)</label>
       <input id="ws-upi" name="upi" type="text" value="${esc(ws.upi)}" placeholder="e.g. name@upi">
       <p class="hint">When set, approved proposals display a &ldquo;Pay with UPI (on phone)&rdquo; button for clients.</p>
       <button type="submit">Save details</button>
     </form>
     <script>
       (function () {
         var btn = document.getElementById('copy-btn');
         var code = document.getElementById('mcp-url');
         if (!btn || !code) return;
         btn.addEventListener('click', function () {
           var text = code.textContent || '';
           if (navigator.clipboard && navigator.clipboard.writeText) {
             navigator.clipboard.writeText(text).then(function () {
               btn.textContent = 'Copied!';
               setTimeout(function () { btn.textContent = 'Copy URL'; }, 1800);
             });
           } else {
             var range = document.createRange();
             range.selectNodeContents(code);
             var sel = window.getSelection();
             sel.removeAllRanges();
             sel.addRange(range);
             try { document.execCommand('copy'); btn.textContent = 'Copied!'; } catch (e) {}
             setTimeout(function () { btn.textContent = 'Copy URL'; }, 1800);
           }
         });
       })();
     </script>`,
    { brandHref: `/d/${key}` }
  );
}

function renderEditProposal(key, ws, proposal, baseUrl, options = {}) {
  const locked = proposal.status === 'approved';
  const status = effectiveStatus(proposal);
  const values = options.values || {
    client: proposal.client || '',
    title: proposal.title || '',
    scope: proposal.scope || '',
    milestones: formatMilestonesText(proposal.milestones),
    items: formatItemsText(proposal.items),
    version: proposal.version || 1,
  };

  const clientUrl = `${baseUrl}/proposal/${proposal.id}`;
  const feedbackBanner = proposal.feedback
    ? `<div class="banner banner-warn">
         <strong>${status === 'changes requested' ? 'Client feedback' : 'Previous client feedback'}${proposal.feedbackAt ? ` (${esc(formatDate(proposal.feedbackAt))})` : ''}:</strong><br>
         ${esc(proposal.feedback).replace(/\r?\n/g, '<br>')}
       </div>`
    : '';

  const approvedBanner = locked
    ? `<div class="banner banner-success">
         Approved by ${esc(proposal.approvedBy)} on ${esc(formatDate(proposal.approvedAt))}. This proposal is locked and cannot be edited.
       </div>`
    : '';

  const errorBanner = options.error
    ? `<div class="banner banner-error" role="alert">${esc(options.error)}</div>`
    : '';

  const disabledAttr = locked ? 'disabled' : '';

  return layout(
    `Edit: ${proposal.title || 'Proposal'}`,
    `<p class="small" style="margin-bottom: 12px;"><a href="/d/${esc(key)}">&larr; Back to ${esc(ws.name)}</a></p>
     <h1>${esc(proposal.title || 'Edit proposal')}</h1>
     <div class="meta-grid">
       <div><span class="meta-label">Status</span><span class="meta-value">${statusBadge(status)}</span></div>
       <div><span class="meta-label">Version</span><span class="meta-value">v${esc(proposal.version || 1)}</span></div>
       <div><span class="meta-label">${locked ? 'Approved' : 'Expires'}</span><span class="meta-value">${esc(formatDate(locked ? proposal.approvedAt : proposal.expiresAt))}</span></div>
       <div><span class="meta-label">Total</span><span class="meta-value">${esc(formatINR(calcTotal(proposal.items)))}</span></div>
     </div>
     ${approvedBanner}
     ${feedbackBanner}
     ${errorBanner}

     <p class="small" style="margin-bottom: 4px;"><strong>Share link for client:</strong></p>
     <div class="code-box">
       <code id="client-url">${esc(clientUrl)}</code>
       <a class="btn btn-secondary btn-sm" href="/proposal/${esc(proposal.id)}?preview=1">Preview</a>
     </div>

     <form method="POST" action="/d/${esc(key)}/${esc(proposal.id)}" style="margin-top: 20px;">
       <input type="hidden" name="version" value="${esc(values.version)}">

       <label for="client">Client name</label>
       <input id="client" name="client" type="text" required value="${esc(values.client)}" ${disabledAttr}>

       <label for="title">Proposal title</label>
       <input id="title" name="title" type="text" required value="${esc(values.title)}" ${disabledAttr}>

       <label for="scope">Scope of work</label>
       <textarea id="scope" name="scope" rows="5" ${disabledAttr}>${esc(values.scope)}</textarea>

       <label for="milestones">Milestones (one per line: name | due | deliverable)</label>
       <textarea id="milestones" name="milestones" rows="4" placeholder="Discovery | Week 1 | Audit and sitemap" ${disabledAttr}>${esc(values.milestones)}</textarea>

       <label for="items">Pricing items (one per line: description | amount in INR)</label>
       <textarea id="items" name="items" rows="4" placeholder="UI Design &amp; Prototyping | 45000" ${disabledAttr}>${esc(values.items)}</textarea>

       ${locked ? '' : `<div class="btn-row"><button type="submit">Save &amp; resend (extends 30 days)</button><a class="btn btn-secondary" href="/d/${esc(key)}">Cancel</a></div>`}
     </form>`,
    { brandHref: `/d/${key}` }
  );
}

function renderClientProposal(ws, proposal, options = {}) {
  const isPreview = Boolean(options.preview);
  const status = effectiveStatus(proposal);
  const approved = status === 'approved';
  const expired = status === 'expired';
  const total = calcTotal(proposal.items);

  const previewBanner = isPreview
    ? `<div class="banner banner-info">Preview mode &mdash; opening this link does not mark the proposal as viewed.</div>`
    : '';

  const errorBanner = options.error
    ? `<div class="banner banner-error" role="alert">${esc(options.error)}</div>`
    : '';

  const milestonesHtml =
    Array.isArray(proposal.milestones) && proposal.milestones.length
      ? `<h2>Milestones</h2>
         <div class="table-wrap">
           <table>
             <thead>
               <tr>
                 <th>Milestone</th>
                 <th>Due</th>
                 <th>Deliverable</th>
               </tr>
             </thead>
             <tbody>
               ${proposal.milestones
                 .map(
                   (m) => `<tr>
                     <td><strong>${esc(m.name)}</strong></td>
                     <td style="white-space: nowrap;">${esc(m.due || '—')}</td>
                     <td>${esc(m.deliverable || '—')}</td>
                   </tr>`
                 )
                 .join('')}
             </tbody>
           </table>
         </div>`
      : '';

  const itemsRows =
    Array.isArray(proposal.items) && proposal.items.length
      ? proposal.items
          .map(
            (item) => `<tr>
              <td>${esc(item.description)}</td>
              <td class="num">${esc(formatINR(item.amount))}</td>
            </tr>`
          )
          .join('')
      : `<tr><td colspan="2" class="muted">No line items listed.</td></tr>`;

  let actionHtml = '';
  if (approved) {
    const upiButton = ws.upi
      ? `<p style="margin-top: 14px; margin-bottom: 0;">
           <a class="btn btn-success" href="${esc(buildUpiLink(ws.upi, ws.name, total, proposal))}">Pay with UPI (on phone)</a>
         </p>
         <p class="small" style="margin-top: 8px; margin-bottom: 0;">UPI ID: <code>${esc(ws.upi)}</code></p>`
      : '';

    actionHtml = `<div class="banner banner-success" style="margin-top: 24px;">
        <strong>Approved by ${esc(proposal.approvedBy)} on ${esc(formatDate(proposal.approvedAt))}</strong>
        ${upiButton}
      </div>`;
  } else if (expired) {
    actionHtml = `<div class="banner banner-warn" style="margin-top: 24px;">
        <strong>This proposal has expired</strong> (expired on ${esc(formatDate(proposal.expiresAt))}). Please contact ${esc(ws.name)} to request an updated version.
      </div>`;
  } else {
    const requestedNotice =
      status === 'changes requested' && proposal.feedback
        ? `<div class="banner banner-warn">
             <strong>Changes requested${proposal.feedbackAt ? ` on ${esc(formatDate(proposal.feedbackAt))}` : ''}:</strong><br>
             ${esc(proposal.feedback).replace(/\r?\n/g, '<br>')}
           </div>`
        : '';

    actionHtml = `${requestedNotice}
      <div class="action-card">
        <h3 style="margin-top: 0;">Approve proposal</h3>
        <p class="small">Type your full name below to confirm and record your approval.</p>
        <form method="POST" action="/proposal/${esc(proposal.id)}/approve">
          <label for="approve-name">Your full name</label>
          <input id="approve-name" name="name" type="text" required placeholder="e.g. Priya Sharma">
          <button type="submit" class="btn-success">Approve proposal</button>
        </form>
      </div>
      <div class="action-card">
        <h3 style="margin-top: 0;">Request changes</h3>
        <form method="POST" action="/proposal/${esc(proposal.id)}/changes">
          <label for="feedback">What would you like updated?</label>
          <textarea id="feedback" name="feedback" rows="3" required placeholder="Share notes on scope, timeline, or pricing..."></textarea>
          <button type="submit" class="btn-secondary">Request changes</button>
        </form>
      </div>`;
  }

  return layout(
    proposal.title || 'Proposal',
    `${previewBanner}
     ${errorBanner}
     <p class="small" style="margin-bottom: 4px;">Proposal from <strong>${esc(ws.name)}</strong></p>
     <h1>${esc(proposal.title || 'Untitled proposal')}</h1>
     <div class="meta-grid">
       <div><span class="meta-label">Prepared for</span><span class="meta-value">${esc(proposal.client || '—')}</span></div>
       <div><span class="meta-label">Version</span><span class="meta-value">v${esc(proposal.version || 1)}</span></div>
       <div><span class="meta-label">${approved ? 'Approved on' : 'Valid until'}</span><span class="meta-value">${esc(formatDate(approved ? proposal.approvedAt : proposal.expiresAt))}</span></div>
       <div><span class="meta-label">Status</span><span class="meta-value">${statusBadge(status)}</span></div>
     </div>

     <h2>Scope of work</h2>
     <div class="scope-box">${esc(proposal.scope || 'No scope details provided.')}</div>

     ${milestonesHtml}

     <h2>Pricing</h2>
     <div class="table-wrap">
       <table>
         <thead>
           <tr>
             <th>Description</th>
             <th class="num">Amount</th>
           </tr>
         </thead>
         <tbody>
           ${itemsRows}
           <tr class="total-row">
             <td>Total</td>
             <td class="num">${esc(formatINR(total))}</td>
           </tr>
         </tbody>
       </table>
     </div>

     ${actionHtml}`,
    {
      showBrand: true,
      brandText: 'ProposalLink',
      brandHref: '/',
      footerText: `Sent by ${ws.name} via ProposalLink`,
    }
  );
}

// ---------------------------------------------------------------------------
// MCP Server (JSON-RPC 2.0)
// ---------------------------------------------------------------------------

const MCP_TOOLS = [
  {
    name: 'create_proposal',
    description: 'Create a new client proposal / SOW in the workspace and return shareable client and edit links.',
    inputSchema: {
      type: 'object',
      properties: {
        client: { type: 'string', description: 'Client name or company.' },
        title: { type: 'string', description: 'Short title for the proposal.' },
        scope: { type: 'string', description: 'Scope of work description (plain text, newlines supported).' },
        items: {
          type: 'array',
          description: 'Pricing line items in INR.',
          items: {
            type: 'object',
            properties: {
              description: { type: 'string', description: 'Line item description.' },
              amount: { type: 'number', description: 'Amount in INR (number).' },
            },
            required: ['description', 'amount'],
          },
        },
        milestones: {
          type: 'array',
          description: 'Project milestones / schedule.',
          items: {
            type: 'object',
            properties: {
              name: { type: 'string', description: 'Milestone name.' },
              due: { type: 'string', description: 'Due date or timeframe.' },
              deliverable: { type: 'string', description: 'Deliverable summary.' },
            },
            required: ['name'],
          },
        },
      },
      required: ['client', 'title'],
    },
  },
  {
    name: 'list_proposals',
    description: 'List all proposals in the workspace with total, status, and any client feedback.',
    inputSchema: {
      type: 'object',
      properties: {},
    },
  },
  {
    name: 'get_proposal',
    description: 'Read one proposal by ID with full scope, milestones, pricing items, status, and links.',
    inputSchema: {
      type: 'object',
      properties: {
        id: { type: 'string', description: 'Proposal ID.' },
      },
      required: ['id'],
    },
  },
  {
    name: 'update_proposal',
    description: 'Update an unapproved proposal by ID (partial fields allowed). Increments version, extends expiry by 30 days, and resets status to sent.',
    inputSchema: {
      type: 'object',
      properties: {
        id: { type: 'string', description: 'Proposal ID to update.' },
        client: { type: 'string', description: 'Updated client name.' },
        title: { type: 'string', description: 'Updated proposal title.' },
        scope: { type: 'string', description: 'Updated scope of work.' },
        items: {
          type: 'array',
          description: 'Replacement pricing line items in INR.',
          items: {
            type: 'object',
            properties: {
              description: { type: 'string' },
              amount: { type: 'number' },
            },
            required: ['description', 'amount'],
          },
        },
        milestones: {
          type: 'array',
          description: 'Replacement project milestones.',
          items: {
            type: 'object',
            properties: {
              name: { type: 'string' },
              due: { type: 'string' },
              deliverable: { type: 'string' },
            },
            required: ['name'],
          },
        },
      },
      required: ['id'],
    },
  },
];

function formatProposalSummary(key, proposal, baseUrl, includeBody = false) {
  const total = calcTotal(proposal.items);
  const status = effectiveStatus(proposal);
  const summary = {
    id: proposal.id,
    client: proposal.client,
    title: proposal.title,
    status,
    version: proposal.version || 1,
    total,
    total_formatted: formatINR(total),
    feedback: proposal.feedback || null,
    feedback_at: proposal.feedbackAt || null,
    approved_by: proposal.approvedBy || null,
    approved_at: proposal.approvedAt || null,
    expires_at: proposal.expiresAt || null,
    client_link: `${baseUrl}/proposal/${proposal.id}`,
    edit_link: `${baseUrl}/d/${key}/${proposal.id}`,
  };
  if (includeBody) {
    summary.scope = proposal.scope || '';
    summary.milestones = proposal.milestones || [];
    summary.items = proposal.items || [];
    summary.created_at = proposal.createdAt || null;
    summary.updated_at = proposal.updatedAt || null;
    summary.viewed_at = proposal.viewedAt || null;
  }
  return summary;
}

async function callMcpTool(key, ws, baseUrl, toolName, args) {
  const input = args && typeof args === 'object' ? args : {};

  if (toolName === 'create_proposal') {
    const client = String(input.client ?? '').trim();
    const title = String(input.title ?? '').trim();
    const scope = String(input.scope ?? '').trim();
    if (!client) return { isError: true, text: 'Field "client" is required.' };
    if (!title) return { isError: true, text: 'Field "title" is required.' };

    const { items, error: itemsErr } = normalizeItemsArray(input.items ?? []);
    if (itemsErr) return { isError: true, text: itemsErr };
    const { milestones, error: msErr } = normalizeMilestonesArray(input.milestones ?? []);
    if (msErr) return { isError: true, text: msErr };

    const id = crypto.randomBytes(6).toString('hex');
    const now = new Date().toISOString();
    const proposal = {
      id,
      client,
      title,
      scope,
      items,
      milestones,
      version: 1,
      status: 'sent',
      feedback: '',
      feedbackAt: null,
      approvedBy: null,
      approvedAt: null,
      viewedAt: null,
      createdAt: now,
      updatedAt: now,
      expiresAt: futureIso(EXPIRY_DAYS),
    };

    ws.quotes.push(proposal);
    await saveProposalIndex(id, key);
    await saveWorkspace(key, ws);

    return {
      isError: false,
      text: JSON.stringify(formatProposalSummary(key, proposal, baseUrl, true), null, 2),
    };
  }

  if (toolName === 'list_proposals') {
    const list = ws.quotes
      .slice()
      .reverse()
      .map((p) => formatProposalSummary(key, p, baseUrl, false));
    return {
      isError: false,
      text: JSON.stringify({ workspace: ws.name, count: list.length, proposals: list }, null, 2),
    };
  }

  if (toolName === 'get_proposal') {
    const id = String(input.id ?? '').trim();
    if (!id) return { isError: true, text: 'Field "id" is required.' };
    const proposal = ws.quotes.find((q) => q.id === id);
    if (!proposal) return { isError: true, text: `Proposal "${id}" not found.` };
    return {
      isError: false,
      text: JSON.stringify(formatProposalSummary(key, proposal, baseUrl, true), null, 2),
    };
  }

  if (toolName === 'update_proposal') {
    const id = String(input.id ?? '').trim();
    if (!id) return { isError: true, text: 'Field "id" is required.' };
    const proposal = ws.quotes.find((q) => q.id === id);
    if (!proposal) return { isError: true, text: `Proposal "${id}" not found.` };
    if (proposal.status === 'approved') {
      return {
        isError: true,
        text: `Proposal "${id}" was already approved by ${proposal.approvedBy} and cannot be modified.`,
      };
    }

    if (input.client !== undefined) {
      const client = String(input.client).trim();
      if (!client) return { isError: true, text: 'Field "client" cannot be empty.' };
      proposal.client = client;
    }
    if (input.title !== undefined) {
      const title = String(input.title).trim();
      if (!title) return { isError: true, text: 'Field "title" cannot be empty.' };
      proposal.title = title;
    }
    if (input.scope !== undefined) {
      proposal.scope = String(input.scope).trim();
    }
    if (input.items !== undefined) {
      const { items, error: itemsErr } = normalizeItemsArray(input.items);
      if (itemsErr) return { isError: true, text: itemsErr };
      proposal.items = items;
    }
    if (input.milestones !== undefined) {
      const { milestones, error: msErr } = normalizeMilestonesArray(input.milestones);
      if (msErr) return { isError: true, text: msErr };
      proposal.milestones = milestones;
    }

    proposal.version = (Number(proposal.version) || 1) + 1;
    proposal.status = 'sent';
    proposal.updatedAt = new Date().toISOString();
    proposal.expiresAt = futureIso(EXPIRY_DAYS);
    await saveWorkspace(key, ws);

    return {
      isError: false,
      text: JSON.stringify(formatProposalSummary(key, proposal, baseUrl, true), null, 2),
    };
  }

  return { isError: true, text: `Unknown tool: ${toolName}` };
}

async function handleJsonRpcMessage(key, ws, baseUrl, msg) {
  if (!msg || typeof msg !== 'object' || msg.jsonrpc !== '2.0' || typeof msg.method !== 'string') {
    return {
      jsonrpc: '2.0',
      id: msg && msg.id !== undefined ? msg.id : null,
      error: { code: -32600, message: 'Invalid Request' },
    };
  }

  const isNotification = msg.id === undefined || msg.id === null;
  const { id, method, params } = msg;

  if (method === 'initialize') {
    const requestedVersion = params && typeof params.protocolVersion === 'string'
      ? params.protocolVersion
      : '2025-03-26';
    const supported = ['2025-06-18', '2025-03-26', '2024-11-05'];
    const protocolVersion = supported.includes(requestedVersion) ? requestedVersion : '2025-03-26';
    return {
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion,
        capabilities: {
          tools: {},
        },
        serverInfo: {
          name: 'proposallink',
          version: '1.0.0',
        },
      },
    };
  }

  if (method === 'notifications/initialized' || method.startsWith('notifications/')) {
    return isNotification ? null : { jsonrpc: '2.0', id, result: {} };
  }

  if (method === 'ping') {
    return { jsonrpc: '2.0', id, result: {} };
  }

  if (method === 'tools/list') {
    return {
      jsonrpc: '2.0',
      id,
      result: {
        tools: MCP_TOOLS,
      },
    };
  }

  if (method === 'tools/call') {
    const name = params && typeof params.name === 'string' ? params.name : '';
    const args = params && params.arguments;
    if (!name) {
      return {
        jsonrpc: '2.0',
        id,
        error: { code: -32602, message: 'Missing tool name.' },
      };
    }
    const outcome = await callMcpTool(key, ws, baseUrl, name, args);
    return {
      jsonrpc: '2.0',
      id,
      result: {
        content: [{ type: 'text', text: outcome.text }],
        ...(outcome.isError ? { isError: true } : {}),
      },
    };
  }

  if (isNotification) return null;

  return {
    jsonrpc: '2.0',
    id,
    error: { code: -32601, message: `Method not found: ${method}` },
  };
}

// ---------------------------------------------------------------------------
// Main Request Handler
// ---------------------------------------------------------------------------

async function handler(req, res) {
  try {
    const baseUrl = getBaseUrl(req);
    const parsedUrl = new URL(req.url || '/', baseUrl);
    const pathname = parsedUrl.pathname.replace(/\/+$/, '') || '/';
    const method = (req.method || 'GET').toUpperCase();

    // 1. GET / — Landing Page
    if (pathname === '/' && method === 'GET') {
      return sendHtml(res, 200, renderLanding());
    }

    // 2. POST /new — Create Workspace
    if (pathname === '/new' && method === 'POST') {
      const form = await readFormBody(req);
      const name = String(form.name ?? '').trim();
      if (!name) {
        return sendHtml(res, 400, renderLanding('Please enter your name or business name.'));
      }
      const key = crypto.randomBytes(16).toString('hex');
      await saveWorkspace(key, { name, upi: '', quotes: [] });
      return sendRedirect(res, `/d/${key}`);
    }

    // 3. /mcp/:key — MCP Server Endpoint
    const mcpMatch = pathname.match(/^\/mcp\/([^/]+)$/);
    if (mcpMatch) {
      const corsHeaders = {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'POST, OPTIONS',
        'Access-Control-Allow-Headers': 'Content-Type, Accept, Mcp-Session-Id',
      };
      if (method === 'OPTIONS') {
        res.writeHead(204, corsHeaders);
        return res.end();
      }
      if (method !== 'POST') {
        return sendJson(
          res,
          405,
          { jsonrpc: '2.0', id: null, error: { code: -32000, message: 'Method Not Allowed. Use POST.' } },
          { ...corsHeaders, Allow: 'POST, OPTIONS' }
        );
      }

      const key = mcpMatch[1];
      const ws = await getWorkspace(key);
      if (!ws) {
        return sendJson(
          res,
          404,
          { jsonrpc: '2.0', id: null, error: { code: -32001, message: 'Workspace not found.' } },
          corsHeaders
        );
      }

      const { data, error } = await readJsonBody(req);
      if (error) {
        return sendJson(
          res,
          400,
          { jsonrpc: '2.0', id: null, error: { code: -32700, message: 'Parse error' } },
          corsHeaders
        );
      }

      if (Array.isArray(data)) {
        const responses = [];
        for (const item of data) {
          const reply = await handleJsonRpcMessage(key, ws, baseUrl, item);
          if (reply) responses.push(reply);
        }
        if (!responses.length) {
          res.writeHead(202, corsHeaders);
          return res.end();
        }
        return sendJson(res, 200, responses, corsHeaders);
      }

      const reply = await handleJsonRpcMessage(key, ws, baseUrl, data);
      if (!reply) {
        res.writeHead(202, corsHeaders);
        return res.end();
      }
      return sendJson(res, 200, reply, corsHeaders);
    }

    // 4. /d/:key/:id — Edit Proposal
    const editMatch = pathname.match(/^\/d\/([^/]+)\/([^/]+)$/);
    if (editMatch) {
      const [, key, id] = editMatch;
      const ws = await getWorkspace(key);
      if (!ws) return sendHtml(res, 404, renderNotFound('This workspace link is invalid.'));
      const proposal = ws.quotes.find((q) => q.id === id);
      if (!proposal) return sendHtml(res, 404, renderNotFound('Proposal not found in this workspace.'));
      const noRef = { 'Referrer-Policy': 'no-referrer' };

      if (method === 'GET') {
        return sendHtml(res, 200, renderEditProposal(key, ws, proposal, baseUrl), noRef);
      }

      if (method === 'POST') {
        if (proposal.status === 'approved') {
          return sendHtml(
            res,
            409,
            renderEditProposal(key, ws, proposal, baseUrl, {
              error: 'This proposal has already been approved and cannot be modified.',
            }),
            noRef
          );
        }

        const form = await readFormBody(req);
        const submittedValues = {
          client: String(form.client ?? '').trim(),
          title: String(form.title ?? '').trim(),
          scope: String(form.scope ?? '').trim(),
          milestones: String(form.milestones ?? ''),
          items: String(form.items ?? ''),
          version: String(form.version ?? ''),
        };

        const currentVersion = Number(proposal.version) || 1;
        const postedVersion = Number(form.version);
        if (!Number.isFinite(postedVersion) || postedVersion !== currentVersion) {
          return sendHtml(
            res,
            409,
            renderEditProposal(key, ws, proposal, baseUrl, {
              error: `This proposal was updated elsewhere (current version is v${currentVersion}). Reload the page to avoid overwriting newer changes.`,
            }),
            noRef
          );
        }

        if (!submittedValues.client || !submittedValues.title) {
          return sendHtml(
            res,
            400,
            renderEditProposal(key, ws, proposal, baseUrl, {
              error: 'Client name and proposal title are required.',
              values: submittedValues,
            }),
            noRef
          );
        }

        const { milestones, error: msErr } = parseMilestonesText(submittedValues.milestones);
        if (msErr) {
          return sendHtml(
            res,
            400,
            renderEditProposal(key, ws, proposal, baseUrl, {
              error: msErr,
              values: submittedValues,
            }),
            noRef
          );
        }

        const { items, error: itemsErr } = parseItemsText(submittedValues.items);
        if (itemsErr) {
          return sendHtml(
            res,
            400,
            renderEditProposal(key, ws, proposal, baseUrl, {
              error: itemsErr,
              values: submittedValues,
            }),
            noRef
          );
        }

        proposal.client = submittedValues.client;
        proposal.title = submittedValues.title;
        proposal.scope = submittedValues.scope;
        proposal.milestones = milestones;
        proposal.items = items;
        proposal.version = currentVersion + 1;
        proposal.status = 'sent';
        proposal.updatedAt = new Date().toISOString();
        proposal.expiresAt = futureIso(EXPIRY_DAYS);

        await saveWorkspace(key, ws);
        return sendRedirect(res, `/d/${key}?saved=1`, noRef);
      }
    }

    // 5. /d/:key — Workspace Dashboard
    const dashMatch = pathname.match(/^\/d\/([^/]+)$/);
    if (dashMatch) {
      const key = dashMatch[1];
      const ws = await getWorkspace(key);
      if (!ws) return sendHtml(res, 404, renderNotFound('This workspace link is invalid.'));
      const noRef = { 'Referrer-Policy': 'no-referrer' };

      if (method === 'GET') {
        const saved = parsedUrl.searchParams.get('saved') === '1';
        return sendHtml(res, 200, renderDashboard(key, ws, baseUrl, { saved }), noRef);
      }

      if (method === 'POST') {
        const form = await readFormBody(req);
        const name = String(form.name ?? '').trim();
        const upi = String(form.upi ?? '').trim();
        if (!name) {
          return sendHtml(
            res,
            400,
            renderDashboard(key, ws, baseUrl, { error: 'Business name cannot be empty.' }),
            noRef
          );
        }
        ws.name = name;
        ws.upi = upi;
        await saveWorkspace(key, ws);
        return sendRedirect(res, `/d/${key}?saved=1`, noRef);
      }
    }

    // 6. POST /proposal/:id/approve
    const approveMatch = pathname.match(/^\/proposal\/([^/]+)\/approve$/);
    if (approveMatch && method === 'POST') {
      const id = approveMatch[1];
      const found = await findProposal(id);
      if (!found) return sendHtml(res, 404, renderNotFound('This proposal link is invalid.'));
      const { key, ws, proposal } = found;

      if (proposal.status === 'approved') {
        return sendRedirect(res, `/proposal/${id}`);
      }
      if (isExpired(proposal)) {
        return sendHtml(
          res,
          409,
          renderClientProposal(ws, proposal, { error: 'This proposal has expired and can no longer be approved.' })
        );
      }

      const form = await readFormBody(req);
      const approverName = String(form.name ?? '').trim();
      if (!approverName) {
        return sendHtml(
          res,
          400,
          renderClientProposal(ws, proposal, { error: 'Please type your full name to approve this proposal.' })
        );
      }

      proposal.status = 'approved';
      proposal.approvedBy = approverName;
      proposal.approvedAt = new Date().toISOString();
      await saveWorkspace(key, ws);
      return sendRedirect(res, `/proposal/${id}`);
    }

    // 7. POST /proposal/:id/changes
    const changesMatch = pathname.match(/^\/proposal\/([^/]+)\/changes$/);
    if (changesMatch && method === 'POST') {
      const id = changesMatch[1];
      const found = await findProposal(id);
      if (!found) return sendHtml(res, 404, renderNotFound('This proposal link is invalid.'));
      const { key, ws, proposal } = found;

      if (proposal.status === 'approved') {
        return sendHtml(
          res,
          409,
          renderClientProposal(ws, proposal, { error: 'This proposal has already been approved.' })
        );
      }
      if (isExpired(proposal)) {
        return sendHtml(
          res,
          409,
          renderClientProposal(ws, proposal, { error: 'This proposal has expired.' })
        );
      }

      const form = await readFormBody(req);
      const feedback = String(form.feedback ?? '').trim();
      if (!feedback) {
        return sendHtml(
          res,
          400,
          renderClientProposal(ws, proposal, { error: 'Please describe the changes you would like.' })
        );
      }

      proposal.status = 'changes requested';
      proposal.feedback = feedback;
      proposal.feedbackAt = new Date().toISOString();
      await saveWorkspace(key, ws);
      return sendRedirect(res, `/proposal/${id}`);
    }

    // 8. GET /proposal/:id — Public Client View
    const proposalMatch = pathname.match(/^\/proposal\/([^/]+)$/);
    if (proposalMatch && method === 'GET') {
      const id = proposalMatch[1];
      const found = await findProposal(id);
      if (!found) return sendHtml(res, 404, renderNotFound('This proposal link is invalid.'));
      const { key, ws, proposal } = found;
      const preview = parsedUrl.searchParams.get('preview') === '1';

      if (!preview && proposal.status === 'sent' && !isExpired(proposal)) {
        proposal.status = 'viewed';
        proposal.viewedAt = new Date().toISOString();
        await saveWorkspace(key, ws);
      }

      return sendHtml(res, 200, renderClientProposal(ws, proposal, { preview }));
    }

    return sendHtml(res, 404, renderNotFound('The page you requested does not exist.'));
  } catch (err) {
    console.error('Unhandled error:', err);
    return sendHtml(
      res,
      500,
      layout(
        'Server error',
        `<h1>Something went wrong</h1>
         <p class="muted">Please try again in a moment.</p>
         <p><a class="btn" href="/">Back to home</a></p>`
      )
    );
  }
}

module.exports = handler;

if (require.main === module) {
  const server = http.createServer(handler);
  server.listen(PORT, () => {
    console.log(`ProposalLink running at http://localhost:${PORT}`);
    console.log(`Storage: ${USE_KV ? 'Upstash Redis / Vercel KV REST' : 'In-memory Map (local fallback)'}`);
  });
}
