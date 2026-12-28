/**
 * Saved copies of crawled pages, for incremental crawls. The crawler keeps a saved page instead of
 * downloading it again when the sitemap says it has not changed (see canReuse in crawler.ts), so
 * after the first full crawl of a large site, later runs download only new and changed pages.
 * Uses the existing axo_page_cache table (one row per domain and URL) with two added columns.
 */
import { query } from './db.js';
import { fallbackDays, SCORING_VERSION, type CachedPage, type CrawledPage } from './crawler.js';

let ensured = false;
export async function ensurePageCache() {
  if (ensured) return;
  await query(`alter table axo_page_cache add column if not exists page jsonb`);
  await query(`alter table axo_page_cache add column if not exists fetched_at timestamptz`);
  ensured = true;
}

/** Saved pages for these URLs, fetched within the fallback window (default 90 days). */
export async function loadSavedPages(domain: string, urls: string[]): Promise<Map<string, CachedPage>> {
  await ensurePageCache();
  const out = new Map<string, CachedPage>();
  const days = fallbackDays();
  for (let i = 0; i < urls.length; i += 1000) {
    const rows = await query<{ url: string; page: CrawledPage; fetched_at: Date }>(
      `select url, page, fetched_at from axo_page_cache
        where domain = $1 and url = any($2::text[]) and page is not null
          and fetched_at > now() - ($3::int * interval '1 day')
          and coalesce((page->>'scoring')::int, 1) >= $4`,
      // A page saved under older scoring is downloaded and scored again, so one report never mixes two scorings.
      [domain, urls.slice(i, i + 1000), days, SCORING_VERSION]
    );
    for (const r of rows) out.set(r.url, { page: r.page, fetchedAt: new Date(r.fetched_at).getTime() });
  }
  return out;
}
