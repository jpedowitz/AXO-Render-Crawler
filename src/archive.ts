/**
 * Archive fallback for sites that refuse our crawler. Reads copies of the site's pages that
 * public archives already collected (Common Crawl first, then the Wayback Machine) through their
 * public APIs, at a gentle pace. The pages are older than a live crawl, so the report labels the
 * source and the capture dates. Never throws: returns no pages when the archives have none.
 */
import { gunzipSync } from 'node:zlib';
import { pageFromHtml, priorityScore, type CrawledPage } from './crawler.js';
import { crawlBudgetMs } from './config.js';

export interface ArchiveResult {
  /** False when any archive did not answer (an outage), so "no pages" does not yet mean "no copies exist". */
  reachable: boolean;
  source: 'commoncrawl' | 'wayback' | null;
  pages: CrawledPage[];
  /** URLs the archive listed for the site before fetching. */
  listed: number;
  capturedFrom: string | null;
  capturedTo: string | null;
}

type Capture = { url: string; timestamp: string; filename?: string; offset?: number; length?: number };

/** The page's address without tracking or paging query strings, so one page is counted once. */
const cleanUrl = (u: string) => u.replace(/[?#].*$/, '');

const UA = 'AXO-archive-reader/1.0';
const bare = (d: string) => d.toLowerCase().replace(/^https?:\/\//, '').replace(/^www\./, '').replace(/\/.*$/, '');
const isoDay = (ts: string) => `${ts.slice(0, 4)}-${ts.slice(4, 6)}-${ts.slice(6, 8)}`;

async function getText(url: string, timeoutMs: number, headers: Record<string, string> = {}): Promise<{ status: number; body: string } | null> {
  try {
    const res = await fetch(url, { headers: { 'User-Agent': UA, ...headers }, signal: AbortSignal.timeout(timeoutMs) });
    return { status: res.status, body: await res.text() };
  } catch { return null; }
}

/** The archive indexes are busy public services: retry a timeout or 5xx twice, waiting longer each time. */
async function getWithRetry(url: string, timeoutMs: number, deadline: number) {
  for (let attempt = 0; attempt < 2 && Date.now() < deadline; attempt++) {
    const r = await getText(url, timeoutMs);
    if (r && r.status < 500) return r;
    await new Promise(res => setTimeout(res, 5000 * (attempt + 1)));
  }
  return null;
}

/** Keeps one capture per page (the newest), skips files, and puts the pages AI cares about first. */
function pick(captures: Capture[], limit: number): Capture[] {
  const newest = new Map<string, Capture>();
  for (const c of captures) {
    const key = c.url.replace(/^https?:\/\/(www\.)?/i, '').replace(/[?#].*$/, '').replace(/\/$/, '').toLowerCase();
    if (/\.(pdf|jpe?g|png|gif|svg|webp|css|js|xml|txt|zip|mp4|ico)$/i.test(key)) continue;
    const had = newest.get(key);
    // Prefer the newest capture; at the same date, the one without a query string.
    if (!had || c.timestamp > had.timestamp || (c.timestamp === had.timestamp && !c.url.includes('?') && had.url.includes('?'))) newest.set(key, c);
  }
  return [...newest.values()].sort((a, b) => priorityScore(b.url) - priorityScore(a.url)).slice(0, limit);
}

async function pool<T>(items: T[], limit: number, deadline: number, fn: (item: T) => Promise<void>) {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length && Date.now() < deadline) await fn(items[next++]);
  }));
}

/** Splits a WARC response record into its HTML body. */
function htmlFromWarc(buf: Buffer): string | null {
  const text = gunzipSync(buf).toString('utf8');
  const warcEnd = text.indexOf('\r\n\r\n');
  if (warcEnd < 0) return null;
  const httpEnd = text.indexOf('\r\n\r\n', warcEnd + 4);
  if (httpEnd < 0) return null;
  const httpHead = text.slice(warcEnd + 4, httpEnd);
  if (!/^HTTP\/\S+\s+200/i.test(httpHead) || !/content-type:\s*text\/html/i.test(httpHead)) return null;
  return text.slice(httpEnd + 4);
}

type Reach = { commoncrawl: boolean; wayback: boolean };

async function fromCommonCrawl(domain: string, limit: number, deadline: number, reach: Reach): Promise<ArchiveResult | null> {
  const info = await getWithRetry('https://index.commoncrawl.org/collinfo.json', 30000, deadline);
  if (!info || info.status !== 200) { console.log(`[archive] Common Crawl index list unavailable`); return null; }
  let indexes: { 'cdx-api': string }[] = [];
  try { indexes = JSON.parse(info.body); } catch { return null; }
  const captures: Capture[] = [];
  // Newest monthly crawl first, then older ones, until the archive has as many pages as the plan allows.
  // Each crawl holds a different sample of the site, so older crawls fill in pages the newer ones missed.
  // Searching gets at most 40% of the time, so there is always time left to read the pages found.
  const searchUntil = Date.now() + (deadline - Date.now()) * 0.4;
  for (const idx of indexes.slice(0, Number(process.env.AXO_ARCHIVE_INDEXES || 12))) {
    if (Date.now() > searchUntil || pick(captures, limit).length >= limit) break;
    // Searching a whole domain times out on big sites, so ask by prefix. The index treats
    // www.example.com and example.com as one site, so one search covers both.
    let body = '';
    for (const host of [domain]) {
      const q = `${idx['cdx-api']}?url=${encodeURIComponent(`${host}/*`)}&output=json&filter=status:200&filter=mime:text/html&limit=${limit * 4}`;
      const r = await getWithRetry(q, 45000, searchUntil);
      console.log(`[archive] ${idx['cdx-api'].split('/').pop()} ${host}: ${r ? `HTTP ${r.status}, ${r.status === 200 ? r.body.split('\n').filter(Boolean).length : 0} captures` : 'no answer'}`);
      if (r && (r.status === 200 || r.status === 404)) reach.commoncrawl = true;
      if (r && r.status === 200) body += r.body + '\n';
    }
    for (const line of body.split('\n')) {
      if (!line.trim()) continue;
      try {
        const j = JSON.parse(line);
        captures.push({ url: j.url, timestamp: j.timestamp, filename: j.filename, offset: Number(j.offset), length: Number(j.length) });
      } catch { /* skip a bad line */ }
    }
  }
  const chosen = pick(captures, limit);
  if (!chosen.length) return null;
  const pages: CrawledPage[] = [];
  const used: string[] = [];
  await pool(chosen, Number(process.env.AXO_ARCHIVE_CONCURRENCY || 8), deadline, async c => {
    try {
      const res = await fetch(`https://data.commoncrawl.org/${c.filename}`, {
        headers: { 'User-Agent': UA, Range: `bytes=${c.offset}-${c.offset! + c.length! - 1}` },
        signal: AbortSignal.timeout(30000),
      });
      if (res.status !== 206 && res.status !== 200) return;
      const html = htmlFromWarc(Buffer.from(await res.arrayBuffer()));
      const page = html ? pageFromHtml(cleanUrl(c.url), html, 200, 'text/html') : null;
      if (page) { pages.push(page); used.push(c.timestamp); }
    } catch { /* skip this page */ }
  });
  // Pages listed but none downloaded: the file server failed, which is an outage, not "no copies".
  if (!pages.length) reach.commoncrawl = false;
  return result('commoncrawl', pages, chosen.length, used, true);
}

async function fromWayback(domain: string, limit: number, deadline: number, reach: Reach): Promise<ArchiveResult | null> {
  const from = new Date(Date.now() - 2 * 365 * 86400000).toISOString().slice(0, 4);
  const q = `https://web.archive.org/cdx/search/cdx?url=${encodeURIComponent(domain)}&matchType=domain&output=json&fl=original,timestamp&filter=statuscode:200&filter=mimetype:text/html&filter=!original:.*[?].*&collapse=urlkey&from=${from}&limit=${limit * 6}`;
  const r = await getWithRetry(q, 120000, deadline);
  console.log(`[archive] Wayback ${domain}: ${r ? `HTTP ${r.status}` : 'no answer'}`);
  if (!r || r.status !== 200) return null;
  // The Internet Archive answers 200 with an "offline" HTML page during outages: only JSON counts.
  if (!r.body.trimStart().startsWith('[')) return null;
  reach.wayback = true;
  let rows: string[][] = [];
  try { rows = JSON.parse(r.body); } catch { return null; }
  const chosen = pick(rows.slice(1).map(([url, timestamp]) => ({ url, timestamp })), limit);
  if (!chosen.length) return null;
  const pages: CrawledPage[] = [];
  const used: string[] = [];
  // The Wayback Machine asks for a light touch: two requests at a time.
  await pool(chosen, 2, deadline, async c => {
    const res = await getText(`https://web.archive.org/web/${c.timestamp}id_/${c.url}`, 30000);
    if (!res || res.status !== 200) return;
    const page = pageFromHtml(cleanUrl(c.url), res.body, 200, 'text/html');
    if (page) { pages.push(page); used.push(c.timestamp); }
  });
  if (!pages.length) reach.wayback = false;
  return result('wayback', pages, chosen.length, used, true);
}

function result(source: 'commoncrawl' | 'wayback', pages: CrawledPage[], listed: number, used: string[], reachable: boolean): ArchiveResult {
  const sorted = [...used].sort();
  return { reachable, source, pages, listed, capturedFrom: sorted.length ? isoDay(sorted[0]) : null, capturedTo: sorted.length ? isoDay(sorted[sorted.length - 1]) : null };
}

export async function archivePages(domain: string, maxPages: number): Promise<ArchiveResult> {
  const d = bare(domain);
  // Read every archived page up to the plan's page limit, the same limit a live crawl has.
  // AXO_ARCHIVE_MAX_PAGES lowers it only if set. The time budget scales with the page count, as a live crawl's does.
  const cap = Number(process.env.AXO_ARCHIVE_MAX_PAGES || 0);
  const limit = Math.max(1, cap > 0 ? Math.min(maxPages, cap) : maxPages);
  const deadline = Date.now() + Number(process.env.AXO_ARCHIVE_BUDGET_MS || Math.max(crawlBudgetMs(limit), 10 * 60 * 1000));
  const reach: Reach = { commoncrawl: false, wayback: false };
  try {
    // Common Crawl gets half the time, so a slow index never leaves the Wayback Machine no time.
    const start = Date.now();
    const cc = await fromCommonCrawl(d, limit, start + (deadline - start) / 2, reach);
    if (cc && cc.pages.length) return cc;
    const wb = Date.now() < deadline ? await fromWayback(d, limit, deadline, reach) : null;
    if (wb && wb.pages.length) return wb;
  } catch (err: any) {
    console.warn(`[archive] ${d} failed: ${err?.message}`);
  }
  // Both archives must have answered before "no pages" counts as "no copies".
  return { reachable: reach.commoncrawl && reach.wayback, source: null, pages: [], listed: 0, capturedFrom: null, capturedTo: null };
}
