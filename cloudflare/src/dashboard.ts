/**
 * Live status page for the deployed Worker. Server-rendered, no client
 * framework, no external assets -- queries the real Neon database on
 * every request and renders what's actually there. If HYPERDRIVE isn't
 * configured yet, renders a clear "not wired up" state instead of
 * pretending there's data.
 */

import { Client } from "pg";
import type { Env } from "./env";

interface EventRow {
  content_hash: string;
  source: string;
  url: string;
  title: string;
  resolved_isin: string | null;
  entity_confidence: number;
  entity_resolution_method: string;
  sentiment_label: string | null;
  sentiment_score: number | null;
  published_ts: Date;
  written_ts: Date;
}

interface Stats {
  total: number;
  resolved: number;
  positive: number;
  negative: number;
}

async function loadData(env: Env): Promise<{ stats: Stats; rows: EventRow[] } | null> {
  if (!env.HYPERDRIVE) return null;

  const client = new Client({ connectionString: env.HYPERDRIVE.connectionString });
  await client.connect();
  try {
    const statsResult = await client.query<{
      total: string;
      resolved: string;
      positive: string;
      negative: string;
    }>(
      `SELECT
         count(*) AS total,
         count(resolved_isin) AS resolved,
         count(*) FILTER (WHERE sentiment_label = 'POSITIVE') AS positive,
         count(*) FILTER (WHERE sentiment_label = 'NEGATIVE') AS negative
       FROM cascade.sentiment_pipeline_run`,
    );
    const rowsResult = await client.query<EventRow>(
      `SELECT content_hash, source, url, title, resolved_isin, entity_confidence,
              entity_resolution_method, sentiment_label, sentiment_score, published_ts, written_ts
       FROM cascade.sentiment_pipeline_run
       ORDER BY written_ts DESC
       LIMIT 25`,
    );

    const s = statsResult.rows[0];
    return {
      stats: {
        total: Number(s?.total ?? 0),
        resolved: Number(s?.resolved ?? 0),
        positive: Number(s?.positive ?? 0),
        negative: Number(s?.negative ?? 0),
      },
      rows: rowsResult.rows,
    };
  } finally {
    await client.end();
  }
}

function escapeHtml(input: string): string {
  return input
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function sentimentBadge(label: string | null, score: number | null): string {
  if (!label) return `<span class="badge badge-neutral">no score</span>`;
  const cls = label === "POSITIVE" ? "badge-positive" : label === "NEGATIVE" ? "badge-negative" : "badge-neutral";
  const pct = score !== null ? `${Math.round(score * 100)}%` : "";
  return `<span class="badge ${cls}">${escapeHtml(label.toLowerCase())} ${pct}</span>`;
}

function resolutionBadge(isin: string | null, method: string): string {
  if (isin) {
    return `<span class="badge badge-resolved">${escapeHtml(isin)}</span><span class="method">${escapeHtml(method)}</span>`;
  }
  return `<span class="badge badge-unresolved">unresolved</span>`;
}

function timeAgo(date: Date): string {
  const seconds = Math.round((Date.now() - date.getTime()) / 1000);
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.round(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  return `${Math.round(hours / 24)}d ago`;
}

const STYLES = `
  :root {
    color-scheme: dark light;
    --bg: #0b0e14;
    --surface: #12161f;
    --surface-2: #191f2b;
    --border: #232a38;
    --text: #e6e9f0;
    --text-dim: #8b93a7;
    --accent: #6ea8fe;
    --green: #3ddc97;
    --red: #ff6b6b;
    --amber: #ffb84d;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
  }
  @media (prefers-color-scheme: light) {
    :root {
      --bg: #f6f7fb;
      --surface: #ffffff;
      --surface-2: #f0f2f8;
      --border: #e1e4ec;
      --text: #171a21;
      --text-dim: #5c6479;
    }
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
  }
  .wrap {
    max-width: 960px;
    margin: 0 auto;
    padding: 40px 20px 80px;
  }
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 32px;
    flex-wrap: wrap;
    gap: 12px;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .brand h1 {
    font-size: 20px;
    margin: 0;
    letter-spacing: -0.01em;
  }
  .pulse {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--green);
    box-shadow: 0 0 0 0 rgba(61, 220, 151, 0.6);
    animation: pulse 2s infinite;
  }
  @keyframes pulse {
    0% { box-shadow: 0 0 0 0 rgba(61, 220, 151, 0.5); }
    70% { box-shadow: 0 0 0 8px rgba(61, 220, 151, 0); }
    100% { box-shadow: 0 0 0 0 rgba(61, 220, 151, 0); }
  }
  .subtitle {
    color: var(--text-dim);
    font-size: 13px;
    margin-top: 2px;
  }
  nav a {
    color: var(--text-dim);
    text-decoration: none;
    font-size: 13px;
    margin-left: 16px;
  }
  nav a:hover { color: var(--accent); }
  .stats {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
    gap: 12px;
    margin-bottom: 32px;
  }
  .stat {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px 18px;
  }
  .stat .value {
    font-size: 26px;
    font-weight: 600;
    letter-spacing: -0.02em;
  }
  .stat .label {
    color: var(--text-dim);
    font-size: 12px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    margin-top: 4px;
  }
  section h2 {
    font-size: 14px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text-dim);
    margin: 0 0 12px;
  }
  .card-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .item {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
    display: grid;
    gap: 6px;
  }
  .item-top {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    gap: 12px;
  }
  .item-title {
    font-size: 14px;
    font-weight: 500;
    color: var(--text);
    text-decoration: none;
  }
  .item-title:hover { color: var(--accent); }
  .item-meta {
    font-size: 12px;
    color: var(--text-dim);
    white-space: nowrap;
  }
  .item-row {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .source-tag {
    font-size: 11px;
    font-weight: 600;
    color: var(--text-dim);
    border: 1px solid var(--border);
    border-radius: 5px;
    padding: 1px 6px;
    letter-spacing: 0.03em;
  }
  .badge {
    font-size: 11px;
    font-weight: 600;
    border-radius: 999px;
    padding: 2px 9px;
    letter-spacing: 0.01em;
  }
  .badge-positive { background: rgba(61, 220, 151, 0.15); color: var(--green); }
  .badge-negative { background: rgba(255, 107, 107, 0.15); color: var(--red); }
  .badge-neutral { background: rgba(139, 147, 167, 0.15); color: var(--text-dim); }
  .badge-resolved { background: rgba(110, 168, 254, 0.15); color: var(--accent); }
  .badge-unresolved { background: rgba(139, 147, 167, 0.12); color: var(--text-dim); }
  .method {
    font-size: 11px;
    color: var(--text-dim);
  }
  .empty {
    color: var(--text-dim);
    font-size: 13px;
    padding: 24px 0;
  }
  .not-configured {
    background: var(--surface);
    border: 1px dashed var(--border);
    border-radius: 10px;
    padding: 20px;
    color: var(--text-dim);
    font-size: 13px;
  }
  .not-configured code {
    background: var(--surface-2);
    padding: 1px 5px;
    border-radius: 4px;
    font-size: 12px;
  }
  footer {
    margin-top: 48px;
    padding-top: 20px;
    border-top: 1px solid var(--border);
    color: var(--text-dim);
    font-size: 12px;
    display: flex;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
  }
  footer a { color: var(--text-dim); }
  footer a:hover { color: var(--accent); }
`;

export async function renderDashboard(env: Env): Promise<string> {
  let data: { stats: Stats; rows: EventRow[] } | null = null;
  let loadError: string | null = null;

  try {
    data = await loadData(env);
  } catch (error) {
    loadError = error instanceof Error ? error.message : String(error);
  }

  const statsHtml = data
    ? `
      <div class="stats">
        <div class="stat"><div class="value">${data.stats.total}</div><div class="label">Events processed</div></div>
        <div class="stat"><div class="value">${data.stats.resolved}</div><div class="label">Entity resolved</div></div>
        <div class="stat"><div class="value" style="color:var(--green)">${data.stats.positive}</div><div class="label">Positive</div></div>
        <div class="stat"><div class="value" style="color:var(--red)">${data.stats.negative}</div><div class="label">Negative</div></div>
      </div>`
    : "";

  const itemsHtml = data && data.rows.length > 0
    ? `<div class="card-list">${data.rows
        .map(
          (row) => `
        <div class="item">
          <div class="item-top">
            <a class="item-title" href="${escapeHtml(row.url)}" target="_blank" rel="noopener noreferrer">${escapeHtml(row.title)}</a>
            <span class="item-meta">${timeAgo(new Date(row.written_ts))}</span>
          </div>
          <div class="item-row">
            <span class="source-tag">${escapeHtml(row.source)}</span>
            ${resolutionBadge(row.resolved_isin, row.entity_resolution_method)}
            ${sentimentBadge(row.sentiment_label, row.sentiment_score)}
          </div>
        </div>`,
        )
        .join("")}</div>`
    : `<div class="empty">No events yet. The cron trigger runs every 30 minutes, or trigger it manually via <code>POST /__test/run-connector</code>.</div>`;

  const bodyHtml = data
    ? `${statsHtml}<section><h2>Recent activity</h2>${itemsHtml}</section>`
    : `<div class="not-configured">
        ${
          loadError
            ? `Database query failed: <code>${escapeHtml(loadError)}</code>`
            : `Postgres isn't wired up yet (<code>HYPERDRIVE</code> binding not configured). See <code>cloudflare/README.md</code>.`
        }
      </div>`;

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Cascade</title>
  <style>${STYLES}</style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="brand">
        <span class="pulse" aria-hidden="true"></span>
        <div>
          <h1>Cascade</h1>
          <div class="subtitle">Financial news intelligence, running live on Cloudflare Workers</div>
        </div>
      </div>
      <nav>
        <a href="https://github.com/Sharkyii/Cascade" target="_blank" rel="noopener noreferrer">GitHub</a>
        <a href="https://github.com/Sharkyii/Cascade/blob/main/docs/DEPLOYMENT.md" target="_blank" rel="noopener noreferrer">How this works</a>
      </nav>
    </header>
    ${bodyHtml}
    <footer>
      <span>Dedup + entity resolution + sentiment, real Redis/Neo4j/Postgres/Workers&nbsp;AI. No S2/S3 extraction or impact propagation yet.</span>
      <span>BSE notices, polled every 30 minutes</span>
    </footer>
  </div>
</body>
</html>`;
}
