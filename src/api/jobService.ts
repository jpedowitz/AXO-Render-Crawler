import { nanoid } from 'nanoid';
import { one, query } from '../db.js';
import { diagnosticQueue } from '../queue.js';
import { config } from '../config.js';

export type CreateJobInput = {
  url: string;
  competitors?: unknown[];
  personas?: string[];
  maxPages?: number;
  depth?: number;
  includeSubdomains?: boolean;
  metadata?: Record<string, unknown>;
  forceRefresh?: boolean;
  /** A crawl made elsewhere (for a site whose firewall blocks the engine). The worker uses it instead of crawling. */
  pages?: unknown[];
};

/**
 * Crawl files uploaded with a job, used once by the worker and then deleted. Saved in parts of a few hundred pages:
 * one 65 MB jsonb value for an 11,763-page HubSpot upload made Postgres drop the connection. axo_job_uploads (one row
 * per job) is still read for jobs saved before parts existed.
 */
export async function ensureUploadTable() {
  await query(`create table if not exists axo_job_uploads (job_id text primary key, pages jsonb not null, created_at timestamptz not null default now())`);
  await query(`create table if not exists axo_job_upload_parts (job_id text not null, part int not null, pages jsonb not null, created_at timestamptz not null default now(), primary key (job_id, part))`);
}

const UPLOAD_PART = 400;

export async function saveUpload(jobId: string, pages: unknown[]) {
  for (let i = 0, part = 0; i < pages.length; i += UPLOAD_PART, part++) {
    await query(`insert into axo_job_upload_parts (job_id, part, pages) values ($1,$2,$3)`, [jobId, part, JSON.stringify(pages.slice(i, i + UPLOAD_PART))]);
  }
}

/** The pages uploaded with a job, in order, or null when it has none. */
export async function loadUpload<T>(jobId: string): Promise<T[] | null> {
  const parts = await query<{ pages: T[] }>(`select pages from axo_job_upload_parts where job_id = $1 order by part`, [jobId]);
  if (parts.length) return parts.flatMap((p) => p.pages);
  const old = await one<{ pages: T[] }>('select pages from axo_job_uploads where job_id = $1', [jobId]);
  return old ? old.pages : null;
}

/** Uploads are kept a week so a retried job still has its file, then removed. */
export async function pruneUploads() {
  await query(`delete from axo_job_uploads where created_at < now() - interval '7 days'`);
  await query(`delete from axo_job_upload_parts where created_at < now() - interval '7 days'`);
}

/** Keeps the fields the pipeline reads, for pages on the job's own domain. */
export function cleanUploadedPages(list: unknown[], domain: string): Record<string, unknown>[] {
  const out: Record<string, unknown>[] = [];
  const seen = new Set<string>();
  for (const raw of list) {
    const p = raw as Record<string, any>;
    if (!p || typeof p.url !== 'string') continue;
    let host = '';
    try { host = new URL(p.url).hostname.toLowerCase().replace(/^www\./, ''); } catch { continue; }
    if (host !== domain && !host.endsWith('.' + domain)) continue;
    if (seen.has(p.url)) continue;
    seen.add(p.url);
    const str = (v: unknown, n: number) => String(v ?? '').slice(0, n);
    out.push({
      url: p.url, title: str(p.title, 200), statusCode: Number(p.statusCode) || 200,
      contentType: str(p.contentType || 'text/html', 60), wordCount: Number(p.wordCount) || 0,
      aeoSignal: Number(p.aeoSignal) || 0, signals: Array.isArray(p.signals) ? p.signals.map(String).slice(0, 20) : [],
      excerpt: str(p.excerpt, 300), contentHash: str(p.contentHash, 64), changed: true,
      type: str(p.type || 'page', 30), text: str(p.text, 5000),
      classification: p.classification && typeof p.classification === 'object' ? p.classification : undefined,
    });
  }
  return out;
}

export function normalizeUrl(input: string): { startUrl: string; domain: string } {
  let url = String(input || '').trim();
  if (!url) throw new Error('url is required');
  if (!/^https?:\/\//i.test(url)) url = `https://${url}`;
  const parsed = new URL(url);
  const domain = parsed.hostname.toLowerCase().replace(/^www\./, '');
  return { startUrl: url, domain };
}

/**
 * Competitors arrive as a name ("Winning By Design"), a domain ("etumos.com") or both
 * ("Winning By Design (winningbydesign.com)"). Names are matched in AI answers; only entries
 * with a domain are crawled. A bad entry is skipped instead of failing the job.
 */
export type Competitor = { name: string; domain: string | null };
export function parseCompetitors(list: unknown[], max = 20): Competitor[] {
  const out: Competitor[] = [];
  for (const raw of list) {
    const text = String(raw ?? '').trim().slice(0, 120);
    if (!text) continue;
    const both = text.match(/^(.+?)\s*\(([^()\s]+\.[^()\s]+)\)$/);
    let name = text, domain: string | null = null;
    if (both) { name = both[1].trim(); domain = both[2]; }
    else if (/^[^\s]+\.[a-z]{2,}(\/.*)?$/i.test(text.replace(/^https?:\/\//i, ''))) { domain = text; name = ''; }
    if (domain) {
      try { domain = normalizeUrl(domain).domain; } catch { domain = null; }
    }
    if (!name) name = domain ? domain.split('.')[0] : '';
    if (!name || out.some(c => c.name.toLowerCase() === name.toLowerCase())) continue;
    out.push({ name, domain });
    if (out.length >= max) break;
  }
  return out;
}

/** Queue priority from the caller's metadata.trigger: on-demand runs 1, scheduled refreshes 10. */
export function jobPriority(metadata?: Record<string, unknown>): number {
  return String(metadata?.trigger ?? 'manual').toLowerCase() === 'scheduled' ? 10 : 1;
}

export async function createJob(input: CreateJobInput) {
  const { startUrl, domain } = normalizeUrl(input.url);
  const id = `axo_${Date.now()}_${nanoid(8)}`;
  const maxPages = Math.min(Math.max(Number(input.maxPages || config.defaultMaxPages), 25), 50000);
  const competitorLimit = config.defaultCompetitorPages;
  const depth = Math.min(Math.max(Number(input.depth || 4), 1), 10);
  const competitors = parseCompetitors(input.competitors || []);
  const personas = (input.personas || []).slice(0, 10).map(String);
  const uploaded = input.pages ? cleanUploadedPages(input.pages, domain) : null;
  if (input.pages && !uploaded?.length) throw new Error(`The crawl file has no pages on ${domain}`);

  // One active run per domain: a second request (a double click, two tabs, a retry, a refresh
  // while a crawl is going) joins the run already in flight instead of taking another worker slot.
  // Running jobs count only while they show progress; the watchdog fails stalled ones.
  const active = await one<{ id: string }>(
    `select id from axo_jobs
     where domain = $1
       and ((status = 'queued' and created_at > now() - interval '24 hours')
         or (status = 'running' and updated_at > now() - interval '3 hours'))
     order by created_at desc
     limit 1`,
    [domain]
  );
  if (active && !uploaded) {
    const status = await getJobStatus(active.id);
    await event(active.id, 'job.joined', { domain, forceRefresh: !!input.forceRefresh });
    return { ...status, joined: true };
  }

  if (!input.forceRefresh && !uploaded) {
    const cached = await one<any>(
      `select r.job_id, r.score, r.generated_at, j.domain, j.status, j.stage
       from axo_results r
       join axo_jobs j on j.id = r.job_id
       where j.domain = $1
         and r.generated_at > now() - ($2::text || ' days')::interval
         and j.max_pages >= $3
       order by r.generated_at desc
       limit 1`,
      [domain, config.resultCacheTtlDays, maxPages]
    );

    if (cached) {
      return {
        success: true,
        cached: true,
        jobId: cached.job_id,
        domain: cached.domain,
        status: cached.status || 'complete',
        stage: cached.stage || 'complete',
        score: cached.score ?? null,
        generatedAt: cached.generated_at,
        readyForResults: true
      };
    }
  }

  await query(
    `insert into axo_jobs (id, domain, start_url, max_pages, competitor_limit, depth, include_subdomains, personas, competitors, metadata)
     values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
    [id, domain, startUrl, maxPages, competitorLimit, depth, !!input.includeSubdomains, JSON.stringify(personas), JSON.stringify(competitors), JSON.stringify(input.metadata || {})]
  );

  if (uploaded) {
    await ensureUploadTable();
    try { await saveUpload(id, uploaded); }
    catch (e) {
      // Leave no half-saved upload or job with no work behind.
      await query(`delete from axo_job_upload_parts where job_id = $1`, [id]).catch(() => {});
      await query(`delete from axo_jobs where id = $1`, [id]).catch(() => {});
      throw new Error(`Could not save the ${uploaded.length} uploaded pages: ${e instanceof Error ? e.message : 'database error'}`);
    }
  }
  await event(id, 'job.created', { domain, startUrl, maxPages, competitors, personas, uploadedPages: uploaded?.length ?? 0 });
  // Runs someone is waiting on go ahead of scheduled refreshes (BullMQ: lower number runs first).
  // Every job gets a priority, because BullMQ runs unprioritized jobs before prioritized ones.
  await diagnosticQueue.add('run-diagnostic', { jobId: id }, { jobId: id, priority: jobPriority(input.metadata) });
  return getJobStatus(id);
}

export async function event(jobId: string, type: string, payload: Record<string, unknown> = {}) {
  await query(`insert into axo_events (job_id, type, payload) values ($1,$2,$3)`, [jobId, type, JSON.stringify(payload)]);
}

export async function updateJob(jobId: string, patch: Record<string, unknown>) {
  const keys = Object.keys(patch);
  if (!keys.length) return;
  const sets = keys.map((k, i) => `${camelToSnake(k)} = $${i + 2}`).join(', ');
  await query(`update axo_jobs set ${sets}, updated_at = now() where id = $1`, [jobId, ...keys.map(k => patch[k])]);
}
export async function updateProgress(jobId: string, pagesFetched: number, totalUrls?: number) {
  const patch: Record<string, unknown> = { pagesFetched };
  if (totalUrls != null) patch.totalUrls = totalUrls;
  await query(
    `update axo_jobs set metadata = metadata || $2::jsonb, updated_at = now() where id = $1`,
    [jobId, JSON.stringify(patch)]
  );
}

/**
 * Heartbeat: marks a running job as alive without changing its stage. The watchdog fails jobs with
 * no update for AXO_STALE_JOB_MS, so long stages (big crawls, 500 AI answers shared with other jobs)
 * must keep touching updated_at. Only touches jobs still running, never revives a failed one.
 */
export async function touchJob(jobId: string, patch: Record<string, unknown> = {}) {
  await query(
    `update axo_jobs set metadata = metadata || $2::jsonb, updated_at = now() where id = $1 and status = 'running'`,
    [jobId, JSON.stringify(patch)]
  );
}

function camelToSnake(s: string) {
  return s.replace(/[A-Z]/g, letter => `_${letter.toLowerCase()}`);
}

export async function getJobStatus(jobId: string) {
  const job = await one<any>(`select * from axo_jobs where id = $1`, [jobId]);
  if (!job) return null;
  const result = await one<any>(`select score, generated_at from axo_results where job_id = $1`, [jobId]);
  return {
    success: true,
    jobId: job.id,
    domain: job.domain,
    status: job.status,
    stage: job.stage,
    score: result?.score ?? null,
    createdAt: job.created_at,
    updatedAt: job.updated_at,
    completedAt: job.completed_at,
    error: job.status === 'failed' ? job.error ?? null : null,
    readyForResults: !!result
  };
}

export async function getJobResults(jobId: string) {
  const job = await one<any>(`select * from axo_jobs where id = $1`, [jobId]);
  const result = await one<any>(`select * from axo_results where job_id = $1`, [jobId]);
  if (!job) return null;
  return { success: true, job, result, readyForResults: !!result };
}
