/**
 * Archived pages saved per domain. A recheck that finds pages after an archive outage saves them
 * here, and the next run uses them instead of searching the archives again.
 */
import { one, query } from './db.js';
import type { ArchiveResult } from './archive.js';

let ensured = false;
async function ensure() {
  if (ensured) return;
  await query(`create table if not exists axo_archive_cache (
    domain text primary key, pages jsonb not null, meta jsonb not null, fetched_at timestamptz not null default now())`);
  ensured = true;
}

const bare = (d: string) => d.toLowerCase().replace(/^https?:\/\//, '').replace(/^www\./, '').replace(/\/.*$/, '');

export async function saveArchive(domain: string, r: ArchiveResult) {
  if (!r.pages.length) return;
  await ensure();
  const meta = { source: r.source, listed: r.listed, capturedFrom: r.capturedFrom, capturedTo: r.capturedTo };
  await query(
    `insert into axo_archive_cache (domain, pages, meta, fetched_at) values ($1,$2,$3,now())
     on conflict (domain) do update set pages = excluded.pages, meta = excluded.meta, fetched_at = now()`,
    [bare(domain), JSON.stringify(r.pages), JSON.stringify(meta)]
  );
}

/** Saved archive pages for a domain, if fetched within maxAgeDays. */
export async function loadArchive(domain: string, maxAgeDays = 7): Promise<ArchiveResult | null> {
  await ensure();
  const row = await one<{ pages: any[]; meta: any }>(
    `select pages, meta from axo_archive_cache where domain = $1 and fetched_at > now() - ($2::text || ' days')::interval`,
    [bare(domain), String(maxAgeDays)]
  );
  if (!row || !row.pages?.length) return null;
  return { reachable: true, source: row.meta.source ?? null, pages: row.pages, listed: row.meta.listed ?? row.pages.length, capturedFrom: row.meta.capturedFrom ?? null, capturedTo: row.meta.capturedTo ?? null };
}

/** What the app asks: are archived pages ready for this domain? Pages themselves are not sent. */
export async function archiveStatus(domain: string) {
  await ensure();
  const row = await one<{ n: number; meta: any; fetched_at: string }>(
    `select jsonb_array_length(pages)::int as n, meta, fetched_at::text from axo_archive_cache where domain = $1 and fetched_at > now() - interval '7 days'`,
    [bare(domain)]
  );
  return row ? { ready: true, pages: row.n, ...row.meta, fetchedAt: row.fetched_at } : { ready: false, pages: 0 };
}
