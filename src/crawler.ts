import fetch from 'node-fetch';
import * as cheerio from 'cheerio';
import { createHash } from 'crypto';
import { URL } from 'url';

// ── Types ────────────────────────────────────────────────────────────

export interface CrawledPage {
  /** Scoring version the page was scored with (see SCORING_VERSION). Missing = version 1. */
  scoring?: number;
  url: string;
  title: string;
  statusCode: number;
  contentType: string;
  wordCount: number;
  aeoSignal: number;
  signals: string[];
  excerpt: string;
  contentHash: string;
  changed?: boolean;
  type?: string;
  text?: string;
  classification?: {
    priority?: number;
    action?: string;
    type?: string;
    trustSignal?: number;
    commercialIntent?: number;
    aiRelevance?: number;
    reasons?: string[];
  };
}

export interface CrawlOptions {
  startUrl: string;
  domain: string;
  maxPages: number;
  depth: number;
  includeSubdomains: boolean;
  timeoutMs: number;
  concurrency: number;
  perHostConcurrency: number;
  batchSize?: number;
  maxBatches?: number;
  onProgress?: (pagesFetched: number, totalUrls: number) => void;
  /** Incremental crawl: pages saved by earlier crawls of these URLs, with when each was fetched. */
  reuse?: (urls: string[]) => Promise<Map<string, CachedPage>>;
  /** Filled in by the crawl: how many pages came from the cache and which ones. */
  stats?: CrawlStats;
}

export interface CachedPage { page: CrawledPage; fetchedAt: number }
export interface CrawlStats { reused: number; fetched: number; fallback: number; reusedUrls: Set<string> }

// ── Incremental crawl rules ───────────────────────────────────────────
// A page saved by an earlier crawl is used again instead of downloading it when the sitemap says it
// has not changed since, or (with no lastmod) when it was fetched recently. Every page is downloaded
// again at least every AXO_PAGE_MAX_AGE_DAYS so nothing goes stale for good.

const DAY = 86_400_000;
const envNum = (k: string, d: number) => { const n = Number(process.env[k]); return Number.isFinite(n) && n >= 0 ? n : d; };
export const incrementalEnabled = () => process.env.AXO_INCREMENTAL !== '0';

export function canReuse(lastmod: string | undefined, fetchedAt: number, now = Date.now(),
  opts = { reuseDays: envNum('AXO_PAGE_REUSE_DAYS', 7), maxAgeDays: envNum('AXO_PAGE_MAX_AGE_DAYS', 30) }): boolean {
  if (!Number.isFinite(fetchedAt) || now - fetchedAt > opts.maxAgeDays * DAY) return false;
  const lm = (lastmod || '').trim();
  const t = lm ? Date.parse(lm) : NaN;
  if (Number.isFinite(t)) {
    // A date with no time ("2026-05-05") could mean any moment that day, so it counts as the end of the day.
    const changedBy = /^\d{4}-\d{2}-\d{2}$/.test(lm) ? t + DAY : t;
    return changedBy <= fetchedAt;
  }
  return now - fetchedAt <= opts.reuseDays * DAY;
}

/** Pages not reached before the deadline fall back to a saved copy up to this old, so coverage only grows. */
export const fallbackDays = () => envNum('AXO_PAGE_FALLBACK_DAYS', 90);

// ── User-Agent ────────────────────────────────────────────────────────
// Chrome UA — Googlebot caused bot-challenge pages on pedowitzgroup.com etc.

const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';

// ── Bot-block detector ────────────────────────────────────────────────

function isBlockedPage(title: string, html: string, statusCode: number): boolean {
  if (statusCode === 403 || statusCode === 401 || statusCode === 429) return true;
  const t = title.toLowerCase();
  if (
    t.includes('access denied') ||
    t.includes('access to this page has been denied') ||
    t.includes('403 forbidden') ||
    t.includes('just a moment') ||
    t.includes('attention required') ||
    t.includes('checking your browser') ||
    t.includes('checking browser') ||
    t.includes('enable javascript') ||
    t.includes('please wait') ||
    t === 'error' ||
    t === ''
  ) return true;
  if (html.length < 500) return true;
  return false;
}

// ── Priority scorer ──────────────────────────────────────────────────

export function priorityScore(url: string): number {
  const u = url.toLowerCase().replace(/^https?:\/\/[^/]+/, '');
  if (/\/(solutions?|services?|products?|platform|features?|capabilities)/.test(u)) return 100;
  if (/\/(vs|compare|alternatives?|pricing|roi|calculator)/.test(u)) return 95;
  if (/\/(case-stud|customer|success|results?|testimonial|proof)/.test(u)) return 90;
  if (/\/(contact|demo|trial|get-started|request|free)/.test(u)) return 88;
  if (/\/(about|team|leadership|company|mission|why)/.test(u)) return 70;
  if (/\/(blog|resources?|insights?|guides?|whitepapers?)(\/?$|\?|#)/.test(u)) return 75;
  if (/\/(blog|resources?|insights?)\/[^/]+/.test(u)) return 50;
  if (/\/(legal|privacy|terms|careers?|jobs?|press|events?\/\d{4})/.test(u)) return 5;
  if (/\/(tag|category|author)\//.test(u)) return 3;
  if (/\/page\/\d+/.test(u)) return 2;
  return 40;
}

function classifyType(url: string): string {
  const u = url.toLowerCase().replace(/^https?:\/\/[^/]+/, '');
  if (/\/(contact|demo|trial|get-started|request|sign-?up|free)/.test(u)) return 'conversion';
  if (/\/(blog|resources?|insights?|guides?|news|articles?)\/[^/]+/.test(u)) return 'article';
  return 'page';
}

function commercialIntentScore(url: string): number {
  const u = url.toLowerCase();
  if (/\/(pricing|demo|contact|trial|buy|request|get-started)/.test(u)) return 3;
  if (/\/(solutions?|services?|products?|platform|compare|vs\.)/.test(u)) return 2;
  return 1;
}

// ── AEO signal scorer ────────────────────────────────────────────────
// Scores what a reader (or an AI assistant) gets from the page: visible text only. Until scoring version 2 the
// text included CSS and JavaScript, which inflated word counts (2,154 counted, 670 visible) and set off signal
// words ("top: 0" in CSS read as proof language). FAQ schema is still read from the raw page, since it lives in
// a script. Keep in step with the app's src/domain/page-score.ts.
export const SCORING_VERSION = 2;

/** Removes every <tag>...</tag> block (or <!-- ... -->) in one linear pass. An unclosed block runs to the end. */
function dropBlocks(html: string, tag: string): string {
  const lower = html.toLowerCase();
  const open = tag === '!--' ? '<!--' : `<${tag}`;
  const close = tag === '!--' ? '-->' : `</${tag}>`;
  let out = '', at = 0;
  for (;;) {
    let i = lower.indexOf(open, at);
    while (i >= 0 && tag !== '!--' && !/[\s>/]/.test(lower[i + open.length] ?? '>')) i = lower.indexOf(open, i + 1);
    if (i < 0) return out + html.slice(at);
    const end = lower.indexOf(close, i + open.length);
    out += html.slice(at, i) + ' ';
    at = end < 0 ? html.length : end + close.length;
  }
}

/** The page's visible text: scripts, styles, SVG, templates and comments removed, then tags. */
export function visibleText(html: string): string {
  let h = html;
  for (const t of ['script', 'style', 'noscript', 'svg', 'template', '!--']) h = dropBlocks(h, t);
  return h.replace(/<[^<>]*>/g, ' ').replace(/\s+/g, ' ').trim();
}

function scoreAeo(html: string, _url?: string): {
  score: number; signals: string[]; excerpt: string; wordCount: number; text: string;
} {
  const signals: string[] = [];
  const text = visibleText(html);
  const lower = text.toLowerCase();

  if (html.toLowerCase().includes('faqpage')) signals.push('faq_schema');
  if (/\b(best|top|leading|trusted|proven|certified|award|recognized)\b/.test(lower))
    signals.push('proof_language');
  if (/\b(vs\.|versus|compare|better than|alternative|difference between|compared to)\b/.test(lower))
    signals.push('comparison_language');
  if (/\b(how to|step.by.step|guide|tutorial|learn|understand|what is|why does)\b/.test(lower))
    signals.push('ai_language');
  if (/\b(contact|get started|demo|free trial|buy now|sign up|request|schedule)\b/.test(lower))
    signals.push('decision_language');
  if (/<h[1-6]/i.test(html)) signals.push('heading_structure');

  const wordCount = text.split(' ').filter(Boolean).length;
  const excerpt = text.substring(0, 300);
  const score = Math.min(
    10,
    signals.length * 1.5 +
    (wordCount > 500 ? 0.5 : 0) +
    (wordCount > 1000 ? 0.5 : 0) +
    (wordCount > 2000 ? 0.5 : 0)
  );

  return { score, signals, excerpt, wordCount, text: text.substring(0, 5000) };
}

// ── Sitemap discovery ─────────────────────────────────────────────────
// FIX: was 15% of crawlTimeoutMs (as low as 9s on 60s timeout).
// Now has its own fixed 45s budget, independent of crawlTimeoutMs.
// Also checks robots.txt for Sitemap: directive before trying candidate paths.

function collectLastmod(xml: string, into: Map<string, string>) {
  for (const m of xml.matchAll(/<url>([\s\S]*?)<\/url>/gi)) {
    const loc = m[1].match(/<loc>\s*([^<\s]+)\s*<\/loc>/i)?.[1];
    const lm = m[1].match(/<lastmod>\s*([^<\s]+)\s*<\/lastmod>/i)?.[1];
    if (loc && lm) into.set(loc.trim(), lm.trim());
  }
}

async function discoverSitemap(domain: string, lastmod: Map<string, string> = new Map()): Promise<string[]> {
  const SITEMAP_BUDGET_MS = 45000;
  const PER_REQ_MS = 10000;
  const startTime = Date.now();

  const candidates = [
    `https://${domain}/sitemap.xml`,
    `https://${domain}/sitemap_index.xml`,
    `https://${domain}/sitemap-index.xml`,
    `https://www.${domain}/sitemap.xml`,
    `https://www.${domain}/sitemap_index.xml`,
    `https://${domain}/wp-sitemap.xml`,
    `https://${domain}/sitemap/sitemap.xml`,
    `https://${domain}/sitemaps/sitemap.xml`,
    `https://${domain}/page-sitemap.xml`,
    `https://${domain}/post-sitemap.xml`,
  ];

  // robots.txt often has a Sitemap: directive pointing to the real path
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), PER_REQ_MS);
    const res = await fetch(`https://${domain}/robots.txt`, {
      signal: ctrl.signal as any,
      headers: { 'User-Agent': USER_AGENT },
    });
    clearTimeout(t);
    if (res.ok) {
      const txt = await res.text();
      const matches = [...txt.matchAll(/^Sitemap:\s*(https?:\/\/[^\s]+)/gim)];
      for (const m of matches) {
        const url = m[1].trim();
        if (!candidates.includes(url)) candidates.unshift(url);
      }
    }
  } catch { /* robots.txt optional */ }

  const found = new Set<string>();

  for (const sitemapUrl of candidates) {
    if (Date.now() - startTime > SITEMAP_BUDGET_MS) break;
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), PER_REQ_MS);
      const res = await fetch(sitemapUrl, {
        signal: controller.signal as any,
        headers: { 'User-Agent': USER_AGENT },
      });
      clearTimeout(timer);
      if (!res.ok) continue;

      const xml = await res.text();
      collectLastmod(xml, lastmod);

      // Recurse into child sitemaps (sitemap index files)
      const childMatches = [...xml.matchAll(/<loc>\s*(https?:\/\/[^<]+\.xml[^<]*)\s*<\/loc>/gi)];
      for (const m of childMatches.slice(0, 30)) {
        if (Date.now() - startTime > SITEMAP_BUDGET_MS) break;
        const childUrl = m[1].trim();
        try {
          const ctrl2 = new AbortController();
          const t2 = setTimeout(() => ctrl2.abort(), PER_REQ_MS);
          const childRes = await fetch(childUrl, {
            signal: ctrl2.signal as any,
            headers: { 'User-Agent': USER_AGENT },
          });
          clearTimeout(t2);
          if (!childRes.ok) continue;
          const childXml = await childRes.text();
          collectLastmod(childXml, lastmod);
          [...childXml.matchAll(/<loc>\s*(https?:\/\/[^<\s]+)\s*<\/loc>/gi)]
            .map(cm => cm[1].trim())
            .filter(u => !u.endsWith('.xml'))
            .forEach(u => found.add(u));
        } catch { /* continue */ }
      }

      [...xml.matchAll(/<loc>\s*(https?:\/\/[^<\s]+)\s*<\/loc>/gi)]
        .map(m => m[1].trim())
        .filter(u => !u.endsWith('.xml'))
        .forEach(u => found.add(u));

      if (found.size > 0) {
        console.log(`[crawler] Sitemap hit: ${sitemapUrl} → ${found.size} URLs`);
        break;
      }
    } catch { /* try next */ }
  }

  return [...found];
}

// ── BFS seed discovery (fallback when no sitemap) ───────────────────

async function bfsDiscover(
  startUrl: string,
  domain: string,
  maxUrls: number,
  timeoutMs: number
): Promise<string[]> {
  const visited = new Set<string>([startUrl]);
  const queue: string[] = [startUrl];
  const found: string[] = [startUrl];
  const deadline = Date.now() + timeoutMs;

  while (queue.length > 0 && found.length < maxUrls && Date.now() < deadline) {
    const url = queue.shift()!;
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 6000);
      const res = await fetch(url, {
        signal: controller.signal as any,
        headers: { 'User-Agent': USER_AGENT, Accept: 'text/html' },
        redirect: 'follow',
      });
      clearTimeout(timer);

      const ct = res.headers.get('content-type') || '';
      if (!ct.includes('html')) continue;

      const html = await res.text();
      const $ = cheerio.load(html);
      const base = new URL(url);

      $('a[href]').each((_, el) => {
        try {
          const href = $(el).attr('href') || '';
          const resolved = new URL(href, base);
          resolved.hash = '';
          const sp = new URLSearchParams(resolved.search);
          [...sp.keys()].filter(k => k.startsWith('utm')).forEach(k => sp.delete(k));
          resolved.search = sp.toString();

          const h = resolved.hostname.replace(/^www\./, '');
          const d = domain.replace(/^www\./, '');
          if (h !== d) return;

          const clean = resolved.toString();
          if (visited.has(clean)) return;
          if (/\.(pdf|jpg|jpeg|png|gif|svg|css|js|ico|xml|json|zip|mp4|mp3|woff|woff2|ttf)(\?|$)/i.test(clean)) return;

          visited.add(clean);
          queue.push(clean);
          found.push(clean);
        } catch { /* skip */ }
      });
    } catch { /* skip */ }
  }

  return found;
}

// ── Fetch a single page ──────────────────────────────────────────────
// retry is true for failures worth trying again later: a timeout, a dropped connection,
// 429 (slow down) or a 5xx. A bot wall, a 404 or a non-HTML file is final.

/**
 * Turns one page of HTML into a scored page, or null for a bot wall or block page.
 * Shared by the live crawl and the archive fallback, so both score pages the same way.
 */
/**
 * A standalone copy of a string. V8 keeps a whole source string alive behind any substring cut from it, so each kept
 * page's 300-character excerpt held its full HTML (about 270 KB a page): large crawls ran the worker out of memory.
 */
const own = (s: string) => JSON.parse(JSON.stringify(s)) as string;

export function pageFromHtml(url: string, html: string, statusCode: number, contentType: string): CrawledPage | null {
  const ct = contentType;
  const $ = cheerio.load(html);
  const title = ($('title').first().text() || $('h1').first().text() || url).trim().substring(0, 200);
  if (isBlockedPage(title, html, statusCode)) return null;
  const { score, signals, excerpt, wordCount, text } = scoreAeo(html, url);
  const contentHash = createHash('md5').update(html.substring(0, 50000)).digest('hex');
  const type = classifyType(url);
  const priority = priorityScore(url);
  const ci = commercialIntentScore(url);
  const aiRel = score >= 6 ? 3 : score >= 4 ? 2 : 1;
  return {
    scoring: SCORING_VERSION, url: own(url), title: own(title), statusCode,
    contentType: ct.split(';')[0].trim(),
    wordCount, aeoSignal: score, signals, excerpt: own(excerpt), contentHash, changed: true, type, text: own(text),
    classification: {
      priority, action: score >= 7 ? 'optimize' : 'build', type,
      trustSignal: score >= 7 ? 1 : 0, commercialIntent: ci, aiRelevance: aiRel,
      reasons: signals,
    },
  };
}

type FetchResult = { page: CrawledPage | null; retry: boolean; throttled?: boolean; waitMs?: number };

async function fetchOnce(url: string, timeoutMs: number): Promise<FetchResult> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: controller.signal as any,
      headers: {
        'User-Agent': USER_AGENT,
        'Accept': 'text/html,application/xhtml+xml',
        'Accept-Language': 'en-US,en;q=0.9',
      },
      redirect: 'follow',
    });

    // 429, or a Cloudflare challenge on any status: the site wants us to slow down.
    if (res.status === 429 || res.headers.get('cf-mitigated') === 'challenge') {
      const after = Number(res.headers.get('retry-after'));
      return { page: null, retry: true, throttled: true, waitMs: Number.isFinite(after) && after > 0 ? Math.min(after * 1000, 120000) : undefined };
    }
    if (res.status >= 500) return { page: null, retry: true };

    const ct = res.headers.get('content-type') || '';
    if (!ct.includes('html')) return { page: null, retry: false };

    const html = await res.text();
    return { retry: false, page: pageFromHtml(url, html, res.status, ct) };
  } catch {
    // Timeout or network error: the server may just be busy.
    return { page: null, retry: true };
  } finally {
    clearTimeout(timer);
  }
}

/** Runs fn over items with at most `limit` in flight, stopping new work at the deadline. */
async function runPool<T>(items: T[], limit: number, deadline: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  const worker = async () => {
    while (next < items.length && Date.now() < deadline) {
      const item = items[next++];
      await fn(item);
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, worker));
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * Shared pacing for one crawl. When the site throttles (429 or a bot challenge), every worker
 * pauses, then requests are spaced further apart; a long run of successes speeds back up.
 * Sites behind Cloudflare, HubSpot's included, block a crawler that keeps going at full speed.
 */
function createPacer() {
  let gapMs = 0;          // minimum time between request starts
  let pausedUntil = 0;
  let nextStart = 0;
  let okStreak = 0;
  let throttles = 0;
  return {
    async wait() {
      for (;;) {
        const now = Date.now();
        if (now < pausedUntil) { await sleep(pausedUntil - now); continue; }
        if (now < nextStart) { await sleep(nextStart - now); continue; }
        nextStart = now + gapMs;
        return;
      }
    },
    ok() {
      if (++okStreak >= 50 && gapMs > 0) { gapMs = Math.floor(gapMs * 0.8); okStreak = 0; }
    },
    throttled(waitMs?: number) {
      okStreak = 0;
      throttles++;
      const now = Date.now();
      // Only escalate once per pause, not once per worker that hit the same wall.
      if (now >= pausedUntil) {
        gapMs = Math.min(5000, Math.max(250, gapMs * 2));
        pausedUntil = now + (waitMs ?? 60000);
        console.log(`[crawler] Site is throttling; pausing ${Math.round((waitMs ?? 60000) / 1000)}s, then one request every ${gapMs} ms`);
      }
    },
    get throttles() { return throttles; },
  };
}

// ── MAIN: Parallel crawl ─────────────────────────────────────────────

export async function crawlSite(options: CrawlOptions): Promise<CrawledPage[]> {
  const { startUrl, domain, maxPages, timeoutMs, onProgress } = options;
  const normDomain = domain.replace(/^www\./, '');

  // Step 1: Sitemap discovery — owns its own 45s budget, does NOT eat into crawl time
  console.log(`[crawler] Discovering URLs for ${domain}…`);
  const lastmodRaw = new Map<string, string>();
  let allUrls = await discoverSitemap(normDomain, lastmodRaw);
  console.log(`[crawler] Sitemap: ${allUrls.length} URLs`);

  // FIX: threshold raised from <10 to <30. Sitemaps returning 5-25 URLs are valid small sites.
  if (allUrls.length < 30) {
    console.log(`[crawler] Sitemap thin (${allUrls.length}) — augmenting with BFS from ${startUrl}…`);
    const bfsUrls = await bfsDiscover(
      startUrl, domain,
      Math.min(maxPages * 2, 2000),
      Math.min(timeoutMs * 0.3, 45000)
    );
    console.log(`[crawler] BFS found ${bfsUrls.length} URLs`);
    const merged = new Set([...allUrls, ...bfsUrls]);
    allUrls = [...merged];
  }

  // Crawl deadline starts NOW — after sitemap discovery completes
  const deadline = Date.now() + timeoutMs;

  // Step 2: Filter + dedupe + priority sort
  const normalize = (u: string): string => {
    try {
      const p = new URL(u); p.hash = '';
      const sp = new URLSearchParams(p.search);
      [...sp.keys()].filter(k => k.startsWith('utm')).forEach(k => sp.delete(k));
      p.search = sp.toString();
      return p.toString();
    } catch { return u; }
  };

  const inDomain = (u: string): boolean => {
    try {
      const h = new URL(u).hostname.replace(/^www\./, '');
      return h === normDomain || h.endsWith('.' + normDomain);
    } catch { return false; }
  };

  const isContent = (u: string): boolean =>
    !/\.(pdf|jpg|jpeg|png|gif|svg|css|js|ico|xml|json|zip|mp4|mp3|woff|woff2|ttf)(\?|$)/i.test(u);

  const deduped = [...new Set(allUrls.map(normalize))].filter(u => inDomain(u) && isContent(u));
  deduped.sort((a, b) => priorityScore(b) - priorityScore(a));

  // radian.com and www.radian.com are the same home page: add the start URL only if neither form is listed.
  const bare = (u: string) => u.replace(/^(https?:\/\/)www\./, '$1').replace(/\/$/, '');
  if (!deduped.some((u) => bare(u) === bare(normalize(startUrl)))) deduped.unshift(normalize(startUrl));
  const wanted = deduped.slice(0, maxPages);

  // Incremental crawl: keep saved pages that have not changed, download only the rest.
  const stats = options.stats;
  let cached = new Map<string, CachedPage>();
  if (options.reuse && incrementalEnabled()) {
    try { cached = await options.reuse(wanted); } catch (e) { console.warn('[crawler] page cache unavailable; crawling everything:', (e as Error).message); }
  }
  const lastmod = new Map<string, string>();
  for (const [u, lm] of lastmodRaw) lastmod.set(normalize(u), lm);
  const now = Date.now();
  const reusedPages: CrawledPage[] = [];
  const urlsToFetch: string[] = [];
  for (const u of wanted) {
    const c = cached.get(u);
    if (c && canReuse(lastmod.get(u), c.fetchedAt, now)) { reusedPages.push({ ...c.page, url: u }); stats?.reusedUrls.add(u); }
    else urlsToFetch.push(u);
  }
  if (cached.size) console.log(`[crawler] Incremental: ${reusedPages.length} unchanged pages kept from earlier crawls, ${urlsToFetch.length} to download (${lastmod.size} sitemap dates)`);

  // One site is one host, so the per-host limit is the real cap. Firing every URL at once
  // (as this used to, up to 1,250 requests) makes slower servers time out and drops the pages.
  const limit = Math.max(1, Math.min(options.concurrency || 8, options.perHostConcurrency || 8));
  console.log(`[crawler] Fetching ${urlsToFetch.length}/${deduped.length} URLs, ${limit} at a time…`);

  const results: CrawledPage[] = [];
  const fetchedUrls = new Set<string>();
  const gone = new Set<string>(); // answered with no usable page (removed, error): never revived from the cache
  const retryLater: string[] = [];
  let done = 0;
  const report = () => {
    if (onProgress && (done % 25 === 0 || done === urlsToFetch.length)) {
      try { onProgress(reusedPages.length + results.length, wanted.length); } catch { /* heartbeat is best-effort */ }
    }
  };

  const pacer = createPacer();
  const attempt = async (url: string, timeoutMs: number) => {
    await pacer.wait();
    const r = await fetchOnce(url, timeoutMs);
    if (r.throttled) pacer.throttled(r.waitMs); else if (r.page) pacer.ok();
    return r;
  };

  // Pass 1: everything, 15 s per page.
  await runPool(urlsToFetch, limit, deadline, async (url) => {
    const r = await attempt(url, 15000);
    if (r.page) { results.push(r.page); fetchedUrls.add(url); }
    else if (r.retry) { retryLater.push(url); if (!r.throttled) await sleep(1000); }
    else gone.add(url);
    done++;
    report();
  });

  // Pass 2: retry the busy-server failures, slower and with more patience, while time remains.
  if (retryLater.length && Date.now() < deadline) {
    console.log(`[crawler] Retrying ${retryLater.length} pages that timed out or were throttled…`);
    await runPool(retryLater, Math.max(2, Math.floor(limit / 2)), deadline, async (url) => {
      const r = await attempt(url, 30000);
      if (r.page) { results.push(r.page); fetchedUrls.add(url); }
      else if (!r.retry) gone.add(url);
      report();
    });
  }

  if (Date.now() >= deadline) console.log(`[crawler] Deadline hit at ${results.length}/${urlsToFetch.length} pages`);
  if (pacer.throttles) console.log(`[crawler] The site throttled the crawl ${pacer.throttles} times`);

  // Pages not reached in time (deadline or throttling) use their last saved copy, if recent enough,
  // so a slow site's coverage builds up run after run instead of starting over.
  let fallback = 0;
  for (const u of urlsToFetch) {
    if (fetchedUrls.has(u) || gone.has(u)) continue;
    const c = cached.get(u);
    if (c && now - c.fetchedAt <= fallbackDays() * DAY) { reusedPages.push({ ...c.page, url: u }); stats?.reusedUrls.add(u); fallback++; }
  }
  if (fallback) console.log(`[crawler] ${fallback} pages not reached in time use their saved copy`);
  if (stats) { stats.reused = reusedPages.length - fallback; stats.fallback = fallback; stats.fetched = results.length; }
  results.push(...reusedPages);

  const confidence = results.length >= 75 ? 'high' : results.length >= 30 ? 'medium' : results.length >= 10 ? 'low' : 'insufficient';
  console.log(`[crawler] Done: ${results.length} pages — confidence: ${confidence}`);
  return results;
}
