import { Worker } from 'bullmq';
import { config, requireConfig, crawlBudgetMs } from '../config.js';
import { one, query } from '../db.js';
import { crawlSite, type CrawledPage } from '../crawler.js';
import { reducePages, buildCompactPrompt } from '../reducer.js';
import { runLLMPanel } from '../llm.js';
import { blendScores, deterministicScore } from '../scorer.js';
import { buildReport, deriveStageScores } from '../report.js';
import { simulateCitationReadiness } from '../citation.js';
import { maybeStorePageEmbeddings } from '../embeddings.js';
import { buildPageIndex, checkGaps, measureBreadth, siteTopics } from '../breadth.js';
import { event, updateJob, updateProgress, touchJob, ensureUploadTable, loadUpload, pruneUploads, jobPriority } from '../api/jobService.js';
import {
  buildQuerySpecs,
  customQuerySpecs,
  fixedQuerySpecs,
  stageQuestionCounts,
  measuredStageScores,
  measurePresence,
  buildPresenceReportFields,
  scoredObservations,
  computeVisibility,
  vocabularyHeadline,
  type PresenceObservation,
  type QuerySpec,
} from '../presence.js';
import { ensurePresenceSchema } from '../migrate.js';
import { checkAiAccess } from '../aiAccess.js';
import { archivePages } from '../archive.js';
import { loadArchive, saveArchive } from '../archiveCache.js';
import { ensurePageCache, loadSavedPages } from '../pageCache.js';
import { diagnosticQueue } from '../queue.js';
import { writeAxoResultToHubSpot } from '../hubspot.js';

requireConfig();

// ── Competitor discovery via Claude ───────────────────────────────────

async function findCompetitors(
  domain: string,
  personas: string[],
  siteSummary: string
): Promise<Array<{ name: string; domain: string }>> {
  try {
    const personaText = personas.slice(0, 3).join(', ');
    const summaryText = siteSummary.substring(0, 600);

    const prompt = `You are a competitive intelligence analyst. Identify the 4 most relevant direct competitors to this company.

Company domain: ${domain}
Buyer personas: ${personaText}
Site context: ${summaryText}

Rules:
- Competitors must be DIRECT competitors: same product category, same end customer, same purchase decision
- Do not include the company itself (${domain})
- NEVER include management consulting or IT services firms (Accenture, Deloitte, McKinsey, BCG, Capgemini, Infosys, Wipro, TCS, Cognizant, IBM Services) unless this company's PRIMARY business is management consulting or IT services
- NEVER include software testing tools (Testim, Tricentis, Selenium, Mabl) unless this company's PRIMARY business is software testing tools
- NEVER include general retailers (Amazon, Walmart) as competitors unless the company IS a general retailer
- Only include companies whose customers would genuinely compare them against ${domain} before making a purchase
- Return real companies with real public websites
- If you are not confident a company is a direct competitor, omit it rather than guessing

Return ONLY a valid JSON array with exactly this shape, nothing else:
[
  {"name": "CompanyName", "domain": "companydomain.com"},
  {"name": "CompanyName2", "domain": "companydomain2.com"}
]`;

    const response = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'x-api-key': config.anthropicApiKey,
        'anthropic-version': '2023-06-01',
        'content-type': 'application/json',
      },
      body: JSON.stringify({
        model: 'claude-opus-4-5',
        max_tokens: 512,
        temperature: 0,
        messages: [{ role: 'user', content: prompt }],
      }),
    });

    if (!response.ok) {
      console.warn(`[findCompetitors] Claude API ${response.status}`);
      return [];
    }

    const data = await response.json() as any;
    const text = (data.content?.[0]?.text || '[]').replace(/```json|```/g, '').trim();
    const match = text.match(/\[[\s\S]*\]/);
    if (!match) return [];

    const parsed = JSON.parse(match[0]);
    if (!Array.isArray(parsed)) return [];

    return parsed
      .filter((c: any) => c && typeof c.domain === 'string' && typeof c.name === 'string')
      .map((c: any) => ({
        name: String(c.name).trim(),
        domain: String(c.domain).trim().replace(/^https?:\/\//, '').replace(/^www\./, '').replace(/\/.*$/, '').toLowerCase(),
      }))
      .filter((c: any) => c.domain && c.domain !== domain && !c.domain.includes(' '))
      .slice(0, 4);

  } catch (err: any) {
    console.warn(`[findCompetitors] failed: ${err?.message}`);
    return [];
  }
}

// ── Crawl a single competitor site (scoring deferred) ─────────────────
// Crawls the competitor and returns its corpus signals (vocabulary coverage,
// corpus health). The FINAL score is computed later in the unified pass via the
// SAME computeVisibility() the subject uses, fed by that competitor's real
// live-citation rate from the shared presence observations. One ruler for all.
//
// FLOOR FIX: a crawl too thin to mean anything returns score=null instead of a
// confident-looking number. report.ts filters null scores out of the chart, so
// a 1-page crawl no longer surfaces as "45".

// Raised 5 → 10 (env-tunable). A 1-17 page crawl cannot support a score
// shown side by side with a 600-page subject crawl.
const COMPETITOR_MIN_PAGES = Number(process.env.AXO_COMPETITOR_MIN_PAGES || 10);

async function scoreCompetitorSite(
  compDomain: string,
  competitorLimit: number
): Promise<{ score: number | null; pagesFetched: number; avgAeoSignal: number; method: string; vocab: number; corpus: number }> {

  const compPages = await crawlSite({
    startUrl: `https://${compDomain}`,
    domain: compDomain,
    maxPages: competitorLimit,
    depth: 3,
    includeSubdomains: false,
    timeoutMs: config.crawlTimeoutMs,
    concurrency: Math.min(config.crawlConcurrency, 15),
    perHostConcurrency: config.crawlPerHostConcurrency,
  });

  const compSummary = reducePages(compPages);

  // FLOOR: do not emit a score for a crawl too thin to be meaningful.
  if (compSummary.pagesFetched < COMPETITOR_MIN_PAGES) {
    return {
      score: null,
      pagesFetched: compSummary.pagesFetched,
      avgAeoSignal: compSummary.avgAeoSignal,
      method: 'insufficient',
      // null, not 0: the unified scoring pass skips corpus == null. Returning
      // 0 here slipped past that check and produced scores like "Etumos 5"
      // from a 1-page crawl.
      vocab: null as unknown as number,
      corpus: null as unknown as number,
    };
  }

  // Return the crawl-based corpus signals only. The FINAL competitor score is
  // computed AFTER presence runs, via the SAME computeVisibility() the subject
  // uses, so every site sits on one ruler. No blendScores here — that was the
  // inflated path that let a 16-page site outrank a 250-page one.
  const vocab = vocabularyHeadline(compSummary);
  const corpus = deterministicScore(compSummary);

  return {
    score: null,             // provisional; set in the unified scoring pass
    pagesFetched: compSummary.pagesFetched,
    avgAeoSignal: compSummary.avgAeoSignal,
    method: 'pending_presence',
    vocab,
    corpus,
  };
}

// ── Page cache annotation ─────────────────────────────────────────────

/**
 * Marks changed pages and updates the page cache. `fresh` says which pages were just downloaded from
 * the live site: only those save their content and fetch time, so a page kept from an earlier crawl
 * still ages out, and archive copies never pass for a live crawl.
 */
async function annotatePageChangesAndUpdateCache(domain: string, pages: CrawledPage[], fresh: (p: CrawledPage) => boolean = () => false) {
  await ensurePageCache();
  const batchSize = 100;
  for (let offset = 0; offset < pages.length; offset += batchSize) {
    const batch = pages.slice(offset, offset + batchSize);
    const urls = batch.map(p => p.url);
    const existing = await query<{ url: string; content_hash: string }>(
      `select url, content_hash from axo_page_cache where domain = $1 and url = any($2::text[])`,
      [domain, urls]
    );
    const hashByUrl = new Map(existing.map(r => [r.url, r.content_hash]));
    for (const page of batch) {
      const previous = hashByUrl.get(page.url);
      page.changed = previous ? previous !== page.contentHash : true;
    }

    const values: unknown[] = [];
    const placeholders = batch.map((p, i) => {
      const base = i * 11;
      const isFresh = fresh(p);
      // The saved copy leaves out the page text (up to 5,000 characters) that nothing after the crawl reads.
      const { text: _text, ...saved } = p;
      values.push(domain, p.url, p.contentHash, p.title, p.contentType, p.wordCount, p.aeoSignal, JSON.stringify(p.classification || {}), p.excerpt,
        isFresh ? JSON.stringify(saved) : null, isFresh ? new Date() : null);
      return `($${base + 1},$${base + 2},$${base + 3},$${base + 4},$${base + 5},$${base + 6},$${base + 7},$${base + 8},$${base + 9},$${base + 10},$${base + 11})`;
    }).join(',');

    await query(
      `insert into axo_page_cache (domain, url, content_hash, title, content_type, word_count, aeo_signal, classification, excerpt, page, fetched_at)
       values ${placeholders}
       on conflict (domain, url) do update set
         content_hash = excluded.content_hash,
         title = excluded.title,
         content_type = excluded.content_type,
         word_count = excluded.word_count,
         aeo_signal = excluded.aeo_signal,
         classification = excluded.classification,
         excerpt = excluded.excerpt,
         page = coalesce(excluded.page, axo_page_cache.page),
         fetched_at = coalesce(excluded.fetched_at, axo_page_cache.fetched_at),
         last_seen_at = now()`,
      values
    );
  }
}

// ── Bulk page upsert ──────────────────────────────────────────────────

async function bulkUpsertPages(jobId: string, pages: CrawledPage[]) {
  const batchSize = 50;
  for (let offset = 0; offset < pages.length; offset += batchSize) {
    const batch = pages.slice(offset, offset + batchSize);
    const values: unknown[] = [];
    const placeholders = batch.map((p, i) => {
      const base = i * 13;
      values.push(
        jobId, p.url, p.title, p.statusCode, p.contentType, p.wordCount, p.aeoSignal,
        JSON.stringify(p.signals), p.excerpt,
        JSON.stringify({ priority: p.classification?.priority, action: p.classification?.action, changed: p.changed }),
        p.contentHash, p.changed ?? null, JSON.stringify(p.classification || {})
      );
      return `($${base + 1},$${base + 2},$${base + 3},$${base + 4},$${base + 5},$${base + 6},$${base + 7},$${base + 8},$${base + 9},$${base + 10},$${base + 11},$${base + 12},$${base + 13})`;
    }).join(',');

    await query(
      `insert into axo_pages (job_id, url, title, status_code, content_type, word_count, aeo_signal, signals, excerpt, raw, content_hash, changed, classification)
       values ${placeholders}
       on conflict (job_id, url) do update set
         title = excluded.title, status_code = excluded.status_code, content_type = excluded.content_type,
         word_count = excluded.word_count, aeo_signal = excluded.aeo_signal, signals = excluded.signals,
         excerpt = excluded.excerpt, raw = excluded.raw, content_hash = excluded.content_hash,
         changed = excluded.changed, classification = excluded.classification`,
      values
    );
  }
}

// ── Persist presence observations + rolled-up summary ──────────────────

async function persistPresence(
  jobId: string,
  observations: PresenceObservation[],
  specs: Array<{ id: string; stage: string; q: string }>,
  presence: ReturnType<typeof buildPresenceReportFields>
) {
  const batch = 100;
  for (let i = 0; i < observations.length; i += batch) {
    const chunk = observations.slice(i, i + batch);
    const vals: unknown[] = [];
    const ph = chunk.map((o, k) => {
      const b = k * 14;
      vals.push(
        jobId, o.queryId, o.stage, o.persona, o.engine, o.mode,
        specs.find(s => s.id === o.queryId && s.stage === o.stage)?.q || '',
        o.brandPresent, o.prominence, o.brandCited,
        JSON.stringify(o.citedUrls), JSON.stringify(o.competitorsNamed),
        o.answerExcerpt || null, o.ms
      );
      return `($${b+1},$${b+2},$${b+3},$${b+4},$${b+5},$${b+6},$${b+7},$${b+8},$${b+9},$${b+10},$${b+11},$${b+12},$${b+13},$${b+14})`;
    }).join(',');
    await query(
      `insert into axo_query_observations
       (job_id, query_id, stage, persona, engine, mode, question,
        brand_present, prominence, brand_cited, cited_urls, competitors_named,
        answer_excerpt, ms)
       values ${ph}`,
      vals
    );
  }

  await query(
    `insert into axo_presence_summaries
      (job_id, presence_score, by_engine, engine_modes, stage_presence,
       persona_scores, engine_by_persona, citation_counts, competitor_sov,
       total_observations, brand_cited_count, retrieval_coverage, measured_at)
     values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,now())
     on conflict (job_id) do update set
       presence_score=excluded.presence_score, by_engine=excluded.by_engine,
       engine_modes=excluded.engine_modes, stage_presence=excluded.stage_presence,
       persona_scores=excluded.persona_scores, engine_by_persona=excluded.engine_by_persona,
       citation_counts=excluded.citation_counts, competitor_sov=excluded.competitor_sov,
       total_observations=excluded.total_observations, brand_cited_count=excluded.brand_cited_count,
       retrieval_coverage=excluded.retrieval_coverage, measured_at=now()`,
    [jobId, presence.aeoPresenceScore, JSON.stringify(presence.byEngine),
     JSON.stringify(presence.engineModes), JSON.stringify(presence.stagePresence),
     JSON.stringify(presence.personaScores), JSON.stringify(presence.engineByPersona),
     JSON.stringify(presence.citationCounts), JSON.stringify(presence.competitorShareOfVoice),
     presence.totalObservations, presence.brandCitedCount, presence.retrievalCoverage]
  );
}

// ── Main diagnostic pipeline ──────────────────────────────────────────

async function runDiagnostic(jobId: string) {
  // Marked running first, so a job that stops during setup no longer reads "queued".
  await updateJob(jobId, { status: 'running', stage: 'starting' });
  await ensurePresenceSchema(); // create presence tables on first run (idempotent)

  const job = await one<any>('select * from axo_jobs where id = $1', [jobId]);
  if (!job) throw new Error(`Job not found: ${jobId}`);

  // ── Phase 1: Crawl ────────────────────────────────────────────────
  // The time budget grows with the page limit so a 20,000-page crawl is not cut off at 5 minutes.
  await updateJob(jobId, { status: 'running', stage: 'crawling' });
  await event(jobId, 'crawl.started', { domain: job.domain });

  // A crawl uploaded with the job (made outside a firewall that blocks the engine) replaces the crawl.
  await ensureUploadTable();
  const uploadPages = await loadUpload<CrawledPage>(jobId);
  const upload = uploadPages ? { pages: uploadPages } : null;
  if (upload) {
    console.log(`[worker] ${job.domain}: using an uploaded crawl of ${upload.pages.length} pages`);
    await event(jobId, 'crawl.uploaded', { pages: upload.pages.length });
  }
  // Kept a week so a retried job still has its file, then removed.
  await pruneUploads();

  // AI crawler access from robots.txt, read alongside the crawl.
  const aiAccessCheck = checkAiAccess(job.domain).catch(() => null);

  const crawlStats = { reused: 0, fetched: 0, fallback: 0, reusedUrls: new Set<string>() };
  let pages = upload ? upload.pages : await crawlSite({
    startUrl: job.start_url,
    domain: job.domain,
    maxPages: job.max_pages,
    depth: job.depth,
    includeSubdomains: job.include_subdomains,
    timeoutMs: crawlBudgetMs(job.max_pages),
    concurrency: config.crawlConcurrency,
    perHostConcurrency: config.crawlPerHostConcurrency,
    onProgress: (fetched, total) => { updateProgress(jobId, fetched, total).catch(() => undefined); },
    reuse: (urls) => loadSavedPages(job.domain, urls),
    stats: crawlStats,
  });
  const incremental = !upload && pages.length > 0 && crawlStats.reusedUrls.size > 0
    ? { reused: crawlStats.reused, fallback: crawlStats.fallback, downloaded: crawlStats.fetched } : null;

  // The site refused the live crawl: read the copies public archives already hold instead,
  // and label the report so nobody mistakes them for a live crawl.
  let crawlSource: Record<string, unknown> = { kind: upload ? 'upload' : 'live', ...(incremental ? { incremental } : {}) };
  if (!upload && pages.length === 0) {
    await updateJob(jobId, { stage: 'archive' });
    console.log(`[archive] ${job.domain}: live crawl returned 0 pages; trying public archives`);
    // Pages a recheck saved after an outage come first; otherwise search the archives now.
    const saved = await loadArchive(job.domain).catch(() => null);
    const arch = saved ?? await archivePages(job.domain, job.max_pages);
    if (!saved && arch.pages.length) await saveArchive(job.domain, arch).catch(() => undefined);
    console.log(`[archive] ${job.domain}: ${arch.pages.length} pages from ${arch.source ?? 'no archive'}${saved ? ' (saved)' : ''} (${arch.capturedFrom ?? '-'} to ${arch.capturedTo ?? '-'})`);
    if (arch.pages.length) {
      pages = arch.pages;
      crawlSource = { kind: 'archive', archive: arch.source, listed: arch.listed, capturedFrom: arch.capturedFrom, capturedTo: arch.capturedTo, liveBlocked: true };
    } else if (!arch.reachable) {
      // No archive answered: an outage, not proof that no copies exist. Check again later.
      const at = await scheduleArchiveRecheck(job.domain, job.max_pages, 1);
      crawlSource = { kind: 'live', liveBlocked: true, archiveUnavailable: true, recheckAt: at };
    } else {
      crawlSource = { kind: 'live', liveBlocked: true, archiveEmpty: true };
    }
  }

  const liveCrawl = !upload && crawlSource.kind === 'live';
  await annotatePageChangesAndUpdateCache(job.domain, pages, (p) => liveCrawl && !crawlStats.reusedUrls.has(p.url));
  await bulkUpsertPages(jobId, pages);

  const summary = reducePages(pages);
  const citationSimulation = simulateCitationReadiness(summary);

  await query(
    `insert into axo_citation_simulations (job_id, citation_probability, answerability_score, trust_score, semantic_completeness, simulation)
     values ($1,$2,$3,$4,$5,$6)
     on conflict (job_id) do update set
       citation_probability=excluded.citation_probability,
       answerability_score=excluded.answerability_score,
       trust_score=excluded.trust_score,
       semantic_completeness=excluded.semantic_completeness,
       simulation=excluded.simulation,
       created_at=now()`,
    [jobId, citationSimulation.citationProbability, citationSimulation.answerabilityScore,
     citationSimulation.trustScore, citationSimulation.semanticCompleteness, JSON.stringify(citationSimulation)]
  );

  const embeddingResult = await maybeStorePageEmbeddings(jobId, pages);

  await event(jobId, 'crawl.completed', {
    pagesFetched: summary.pagesFetched,
    avgAeoSignal: summary.avgAeoSignal,
    changedPages: summary.changedPages.length,
    citationProbability: citationSimulation.citationProbability,
    embeddings: embeddingResult,
  });

  // ── Phase 2: LLM scoring (crawl analysis) ─────────────────────────
  await updateJob(jobId, { stage: 'scoring' });
  // Every page read, indexed once. The summary gets a topic map of the whole site; its gaps are then checked
  // against every page (a gap a page already covers is reported as covered), and breadth is measured on them.
  const pageIndex = buildPageIndex(pages, String(job.metadata?.brand || ''), job.domain);
  const topics = siteTopics(pageIndex, 40, pageIndex.pages.length >= 1000 ? 5 : 3);
  const prompt = buildCompactPrompt(job.domain, summary, topics);
  const llmPanel = await runLLMPanel(prompt);
  const blended = blendScores(summary, llmPanel);

  const bestIntel =
    llmPanel.find(r => r.engine === 'claude' && r.ok && r.data)?.data ||
    llmPanel.find(r => r.ok && r.data)?.data || {};

  const coveredGaps: { gap: string; url: string; title: string }[] = [];
  for (const key of ['topContentGaps', 'missingFAQOpportunities'] as const) {
    if (!Array.isArray(bestIntel[key])) continue;
    const { open, covered } = checkGaps(pageIndex, bestIntel[key]);
    bestIntel[key] = open;
    coveredGaps.push(...covered);
  }
  if (coveredGaps.length) console.log(`[worker] ${job.domain}: ${coveredGaps.length} AI-written gaps are already covered by a page`);

  // A locked question set from the app: every run asks the same questions, so a score change means AI or the
  // site changed, not the test. Its audiences replace the summary's, so clusters line up with the questions.
  const fixedSpecs = fixedQuerySpecs(job.metadata?.fixedQuestions);
  if (fixedSpecs) {
    const audiences = [...new Set(fixedSpecs.map(s => s.persona).filter(Boolean))];
    if (audiences.length) bestIntel.buyerPersonas = audiences;
    console.log(`[worker] ${job.domain}: asking the workspace's ${fixedSpecs.length} locked questions`);
  }

  // ── Phase 3: Competitor discovery ────────────────────────────────
  // Older jobs stored domains as strings; newer ones store { name, domain } (domain may be null).
  const userSpecified: { name: string; domain: string | null }[] = (Array.isArray(job.competitors) ? job.competitors : [])
    .map((c: any) => typeof c === 'string' ? { name: c.split('.')[0], domain: c.includes('.') ? c : null } : { name: String(c?.name || ''), domain: c?.domain ? String(c.domain) : null })
    .filter((c: { name: string }) => c.name);
  let competitorDomains: string[] = userSpecified.filter(c => c.domain).map(c => c.domain as string);

  if (userSpecified.length === 0) {
    await updateJob(jobId, { stage: 'competitor_discovery' });
    const personas: string[] = Array.isArray(bestIntel.buyerPersonas) ? bestIntel.buyerPersonas : [];
    const siteSummary = [
      bestIntel.companySummary || '',
      (bestIntel.topContentGaps || []).slice(0, 3).join('. '),
      (bestIntel.quickWins || []).slice(0, 2).join('. '),
    ].filter(Boolean).join(' ');

    const discovered = await findCompetitors(job.domain, personas, siteSummary);
    competitorDomains = discovered.map(c => c.domain);
    console.log(`[worker] Found ${competitorDomains.length} competitors for ${job.domain}: ${competitorDomains.join(', ')}`);
  }

  // ── Phase 4: Competitor crawl + scoring ───────────────────────────
  const COMPETITOR_TIMEOUT_MS = 150000; // 2.5 min per competitor
  let competitorSummaries: any[] = [];

  if (competitorDomains.length > 0) {
    await updateJob(jobId, { stage: 'competitor_scoring' });
    console.log(`[worker] Scoring ${competitorDomains.length} competitors (${COMPETITOR_TIMEOUT_MS / 1000}s each)…`);

    for (let i = 0; i < Math.min(competitorDomains.length, 5); i += 2) {
      const pair = competitorDomains.slice(i, i + 2);
      const pairResults = await Promise.allSettled(
        pair.map(async (compDomain: string) => {
          await query(
            `insert into axo_competitors (job_id, domain, status) values ($1,$2,'running')
             on conflict (job_id, domain) do update set status='running'`,
            [jobId, compDomain]
          );

          try {
            const result = await Promise.race([
              scoreCompetitorSite(compDomain, job.competitor_limit),
              new Promise<never>((_, reject) =>
                setTimeout(() => reject(new Error(`Competitor timeout: ${compDomain}`)), COMPETITOR_TIMEOUT_MS)
              ),
            ]);

            const crawlConfidence = result.pagesFetched >= 75 ? 'high'
              : result.pagesFetched >= 30 ? 'medium'
              : result.pagesFetched >= 10 ? 'low'
              : 'insufficient';

            await query(
              `update axo_competitors set status=$5, pages_fetched=$3, score=$4, completed_at=now()
               where job_id=$1 and domain=$2`,
              [jobId, compDomain, result.pagesFetched, result.score,
               result.score == null ? 'insufficient' : 'complete']
            );

            console.log(`[competitor] ${compDomain}: crawled pages=${result.pagesFetched}, vocab=${result.vocab}, corpus=${result.corpus} (scoring deferred to presence)`);
            return {
              domain: compDomain,
              score: result.score,
              pagesFetched: result.pagesFetched,
              avgAeoSignal: result.avgAeoSignal,
              scoringMethod: result.method,
              crawlConfidence,
              vocab: result.vocab,
              corpus: result.corpus,
            };
          } catch (err: any) {
            console.warn(`[competitor] ${compDomain} failed: ${err?.message}`);
            await query(
              `update axo_competitors set status='failed', completed_at=now() where job_id=$1 and domain=$2`,
              [jobId, compDomain]
            );
            return { domain: compDomain, score: null, pagesFetched: 0, avgAeoSignal: 0, error: err?.message, crawlConfidence: 'failed' };
          }
        })
      );

      for (const r of pairResults) {
        if (r.status === 'fulfilled') competitorSummaries.push(r.value);
        else competitorSummaries.push({ domain: 'unknown', score: null, error: r.reason?.message });
      }
    }
  }

  // ── Phase 4.5: AI presence measurement ────────────────────────────
  // Execute the buyer-question set against the live engines and measure REAL
  // brand/competitor presence + citations. Every downstream report number is
  // derived from these observations. Nothing here is fabricated.
  await updateJob(jobId, { stage: 'presence' });

  const stageScoresForQueries = deriveStageScores(bestIntel.buyerJourneyGaps || {}, blended.score);

  // The brand the client set in the app wins; then the name the crawl analysis found; then the domain.
  const brandName =
    (job.metadata?.brand && String(job.metadata.brand).trim()) ||
    (bestIntel.companyName && String(bestIntel.companyName)) ||
    job.domain.split('.')[0];
  const customSpecs = customQuerySpecs(job.metadata?.customQuestions, brandName, job.domain);

  // Every named competitor is looked for in answers, crawled or not; discovered ones by their domain.
  const competitorsForDetection: { name: string; domain: string }[] = userSpecified.length
    ? userSpecified.map(c => ({ name: c.name, domain: c.domain || '' }))
    : competitorSummaries
        .filter(c => c.domain && c.domain !== 'unknown')
        .map(c => ({ name: String(c.domain).split('.')[0], domain: String(c.domain) }));

  const personasForQueries = Array.isArray(bestIntel.buyerPersonas) ? bestIntel.buyerPersonas : [];
  const competitorNames = competitorsForDetection.map(c => c.name);
  const measure = (list: QuerySpec[]) => measurePresence({
    brand: { name: brandName, domain: job.domain },
    competitors: competitorsForDetection,
    specs: list,
    concurrency: Number(process.env.AXO_PRESENCE_CONCURRENCY || 6),
    onProgress: (d, t) => {
      if (d % 25 === 0) console.log(`[presence] ${d}/${t}`);
      if (d % 10 === 0 || d === t) touchJob(jobId, { presenceDone: d, presenceTotal: t }).catch(() => undefined);
    },
  });

  // Questions go where the brand is weakest. A pilot of PILOT questions per stage measures real
  // presence first; the rest of the 100 are then split in proportion to each stage's weakness.
  // If the pilot fails, the split falls back to the heuristic stage scores.
  const PILOT = 5;
  const STAGE_LIST = ['unaware', 'aware', 'compare', 'consider', 'decide'];
  let specs: QuerySpec[] = [];
  let observations: PresenceObservation[] = [];
  let questionMethod: Record<string, unknown> | null = null;
  try {
    if (fixedSpecs) {
      const known = new Set(fixedSpecs.map(s => s.q.toLowerCase()));
      specs = [...fixedSpecs, ...customSpecs.filter(c => !known.has(c.q.toLowerCase()))];
      questionMethod = { source: 'fixed', fixed: fixedSpecs.length, customQuestions: customSpecs.length };
      await event(jobId, 'presence.allocation', { source: 'fixed', questions: specs.length });
      observations = await measure(specs);
    } else {
    const pilot = buildQuerySpecs(job.domain, personasForQueries, bestIntel, competitorNames, stageScoresForQueries,
      Object.fromEntries(STAGE_LIST.map(s => [s, PILOT])), brandName);
    const pilotObs = await measure(pilot);
    const measured = measuredStageScores(pilotObs);
    const usable = STAGE_LIST.every(s => Number.isFinite(measured[s]));
    const counts = stageQuestionCounts(usable ? measured : stageScoresForQueries, 100, Math.max(8, PILOT));
    await event(jobId, 'presence.allocation', { pilot: measured, counts, source: usable ? 'pilot' : 'heuristic' });
    console.log(`[presence] stage allocation ${JSON.stringify(counts)} from ${usable ? 'pilot' : 'heuristic'} ${JSON.stringify(measured)}`);
    const asked = new Set(pilot.map(p => p.q));
    const full = buildQuerySpecs(job.domain, personasForQueries, bestIntel, competitorNames, stageScoresForQueries, counts, brandName);
    questionMethod = { pilotPerStage: PILOT, pilot: measured, counts, source: usable ? 'pilot' : 'heuristic', customQuestions: customSpecs.length };
    const rest: QuerySpec[] = [];
    for (const st of STAGE_LIST) {
      const have = pilot.filter(p => p.stage === st).length;
      const prefix = (pilot.find(p => p.stage === st)?.id || full.find(p => p.stage === st)?.id || st[0].toUpperCase()).replace(/\d+$/, '');
      full.filter(p => p.stage === st && !asked.has(p.q)).slice(0, Math.max(0, counts[st] - have))
        .forEach((p, i) => rest.push({ ...p, id: prefix + String(have + i + 1).padStart(2, '0') }));
    }
    // Custom questions are asked alongside the generated set, on every engine.
    rest.push(...customSpecs);
    specs = [...pilot, ...rest];
    observations = [...pilotObs, ...(rest.length ? await measure(rest) : [])];
    }
  } catch (err: any) {
    console.warn(`[presence] measurement failed; report will mark presence unmeasured: ${err?.message}`);
    await event(jobId, 'presence.failed', { error: err?.message });
  }

  if (!specs.length && fixedSpecs) specs = [...fixedSpecs, ...customSpecs];
  if (!specs.length) specs = [...buildQuerySpecs(job.domain, personasForQueries, bestIntel, competitorNames, stageScoresForQueries, undefined, brandName), ...customSpecs];

  let presence: ReturnType<typeof buildPresenceReportFields> | null = null;
  if (observations.length) {
    presence = buildPresenceReportFields(observations, job.domain, summary);
    try {
      await persistPresence(jobId, observations, specs, presence);
    } catch (err: any) {
      console.warn(`[presence] persistence failed: ${err?.message}`);
    }
    await event(jobId, 'presence.completed', {
      presenceScore: presence.aeoPresenceScore,
      observations: presence.totalObservations,
      retrievalCoverage: presence.retrievalCoverage,
    });
  }

  // ── Phase 4.6: UNIFIED competitor scoring ─────────────────────────
  // Score every competitor with the SAME computeVisibility() the subject uses,
  // so the competitive map is one ruler. Each competitor's live citation rate
  // comes from the SAME presence observations we already ran (how often a
  // retrieval engine cited that competitor's domain) — zero extra engine calls.
  // Inputs per competitor: liveCitationRate (from observations) + vocabulary +
  // corpus health (from that competitor's own crawl). Identical formula, gates,
  // and weights as the subject. A thin competitor can no longer outrank a deep
  // one on inflated LLM averages.
  if (observations.length) {
    // Only engines that actually answered count (failed engines excluded).
    const retrievalObs = scoredObservations(observations).filter(o => o.mode === 'retrieval');
    const hostMatch = (domain: string) => {
      const root = domain.split('.')[0];
      return (o: PresenceObservation) => o.citedUrls.some(u => {
        let h = '';
        try { h = new URL(u).hostname.replace(/^www\./, '').toLowerCase(); }
        catch { h = String(u).toLowerCase(); }
        return h === domain || h.endsWith('.' + domain) || h.includes(root);
      });
    };
    for (const c of competitorSummaries) {
      if (!c.domain || c.domain === 'unknown') continue;
      if (c.corpus == null || c.method === 'insufficient') continue; // crawl too thin → leave score null
      const cited = retrievalObs.filter(hostMatch(c.domain)).length;
      const compCitationRate = retrievalObs.length ? Math.round((cited / retrievalObs.length) * 100) : 0;
      c.liveCitationRate = compCitationRate;
      c.score = computeVisibility({
        liveCitationRate: compCitationRate,
        vocabularyCoverage: c.vocab || 0,
        corpusHealth: c.corpus || 0,
        retrievalRan: retrievalObs.length > 0,
      });
      c.scoringMethod = 'visibility';
      try {
        await query(
          `update axo_competitors set score=$3, status='complete', completed_at=now()
           where job_id=$1 and domain=$2`,
          [jobId, c.domain, c.score]
        );
      } catch { /* best-effort persist */ }
      console.log(`[competitor] ${c.domain}: visibility=${c.score} (cite=${compCitationRate}, vocab=${c.vocab}, corpus=${c.corpus})`);
    }
  }

  // Breadth: how many of the buyer questions just measured the site's pages answer, and in how many pages.
  const contentBreadth = measureBreadth(pageIndex, specs);
  if (contentBreadth) console.log(`[worker] ${job.domain}: breadth ${contentBreadth.score} (${contentBreadth.answered}/${contentBreadth.questions} questions answered, ${contentBreadth.deep} in depth, ${contentBreadth.pagesIndexed} pages)`);

  // ── Phase 5: Build and store report ──────────────────────────────
  await updateJob(jobId, { stage: 'reporting' });
  const report = buildReport({
    job, summary, llmPanel, blended, competitorSummaries, citationSimulation, embeddingResult,
    crawlPageCount: pages.length,
    presence,
    observations,
    specs,
    questionMethod: questionMethod ? { ...questionMethod, brandName, unbrandedShare: Number(process.env.AXO_UNBRANDED_SHARE || 0.6) } : null,
  });

  (report as any).axoSnapshot.crawlSource = crawlSource;
  (report as any).contentBreadth = contentBreadth;
  // What the site already covers, from every page read: the topic plan reuses these pages instead of proposing new ones.
  // Up to 150 topics for the report (the summary prompt gets the largest 40), each with its weakest pages to optimize.
  (report as any).siteTopics = siteTopics(pageIndex, 150, pageIndex.pages.length >= 1000 ? 5 : 3).map(t => ({ topic: t.topic, pages: t.pages, top: t.top, weakest: t.weakest }));
  (report as any).coveredGaps = coveredGaps;
  (report as any).aiAccess = await aiAccessCheck;

  const headlineScore = presence ? presence.aeoPresenceScore : blended.score;

  await query(
    `insert into axo_results (job_id, score, scores_by_engine, engines_used, report)
     values ($1,$2,$3,$4,$5)
     on conflict (job_id) do update set
       score=excluded.score, scores_by_engine=excluded.scores_by_engine,
       engines_used=excluded.engines_used, report=excluded.report, generated_at=now()`,
    [jobId, headlineScore,
     JSON.stringify(presence ? presence.byEngine : blended.byEngine),
     JSON.stringify(presence ? presence.enginesUsed : blended.enginesUsed),
     JSON.stringify(report)]
  );

  await updateJob(jobId, { status: 'complete', stage: 'complete', completedAt: new Date() });

  // Write job id + score back to the HubSpot company record. Every run, no
  // matter which front end started it, so the dashboard and the AEO Collector
  // read the latest job instead of a stale one. Best-effort: never fails a job.
  await writeAxoResultToHubSpot({ domain: job.domain, jobId, score: headlineScore })
    .then(r => console.log(`[hubspot] ${r}`))
    .catch(err => console.warn(`[hubspot] writeback failed: ${err?.message || err}`));
  await event(jobId, 'report.completed', { score: headlineScore, enginesUsed: presence ? presence.enginesUsed : blended.enginesUsed });

  if (config.n8nWebhookUrl) {
    await fetch(config.n8nWebhookUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'axo.report.completed', jobId, domain: job.domain, score: headlineScore }),
    }).catch(() => undefined);
  }

  return report;
}

// ── BullMQ worker ─────────────────────────────────────────────────────
// Pass connection OPTIONS (not a constructed Redis instance) so BullMQ builds
// its own client from its bundled ioredis. This avoids the ioredis/bullmq
// duplicate-package type conflict.

// ── Archive rechecks ──────────────────────────────────────────────────
// When no archive answers during a run, check again after 2, 6 and 24 hours. A recheck only reads
// archived pages and saves them; it makes no AI calls. The app sees the saved pages and starts a run.
const RECHECK_DELAYS_MS = [2, 6, 24].map(h => h * 60 * 60 * 1000);

async function scheduleArchiveRecheck(domain: string, maxPages: number, attempt: number): Promise<string | null> {
  const delay = RECHECK_DELAYS_MS[attempt - 1];
  if (delay == null) return null;
  await diagnosticQueue.add('archive-recheck', { domain, maxPages, attempt }, { delay, jobId: `archive-${domain}-${attempt}-${Date.now()}`, attempts: 1 });
  return new Date(Date.now() + delay).toISOString();
}

async function archiveRecheck(data: { domain: string; maxPages: number; attempt: number }) {
  if (await loadArchive(data.domain).catch(() => null)) return; // already saved
  console.log(`[archive] recheck ${data.attempt} for ${data.domain}`);
  const arch = await archivePages(data.domain, data.maxPages);
  if (arch.pages.length) {
    await saveArchive(data.domain, arch);
    console.log(`[archive] recheck ${data.domain}: saved ${arch.pages.length} pages from ${arch.source}`);
  } else if (!arch.reachable) {
    const at = await scheduleArchiveRecheck(data.domain, data.maxPages, data.attempt + 1);
    console.log(`[archive] recheck ${data.domain}: archives still unavailable${at ? `; next check ${at}` : '; no more checks'}`);
  } else {
    console.log(`[archive] recheck ${data.domain}: archives answered but hold no copies`);
  }
}

// While this process is working on a job, touch it every 2 minutes. Only a worker that died
// (crash, deploy, out of memory) stops the heartbeat, so the watchdog fails only truly dead jobs,
// not live ones waiting their turn for a shared AI engine.
const HEARTBEAT_MS = Number(process.env.AXO_HEARTBEAT_MS || 2 * 60 * 1000);

new Worker('axo-diagnostic', async bullJob => {
  if (bullJob.name === 'archive-recheck') return archiveRecheck(bullJob.data);
  const { jobId } = bullJob.data as { jobId: string };
  const beat = setInterval(() => { touchJob(jobId).catch(() => undefined); }, HEARTBEAT_MS);
  try {
    return await runDiagnostic(jobId);
  } catch (err: any) {
    await updateJob(jobId, { status: 'failed', stage: 'failed', error: err?.message || String(err) });
    await event(jobId, 'job.failed', { error: err?.message || String(err) });
    throw err;
  } finally {
    clearInterval(beat);
  }
}, {
  connection: { url: config.redisUrl, maxRetriesPerRequest: null },
  concurrency: config.jobConcurrency,
  // A busy worker (big crawls parsing HTML) can block Node long enough to miss BullMQ's default
  // 30s lock renewal. BullMQ then treats the job as stalled and hands it out again while the first
  // copy still runs. A 5 minute lock stops that double run.
  lockDuration: Number(process.env.AXO_LOCK_MS || 5 * 60 * 1000),
  stalledInterval: Number(process.env.AXO_LOCK_MS || 5 * 60 * 1000),
  maxStalledCount: 2,
});

console.log(`[AXO worker] running with concurrency=${config.jobConcurrency}`);

// Memory in the log every minute, so an out-of-memory restart shows up in Render's logs.
setInterval(() => {
  const m = process.memoryUsage();
  const mb = (n: number) => Math.round(n / 1048576);
  console.log(`[memory] rss=${mb(m.rss)}MB heap=${mb(m.heapUsed)}/${mb(m.heapTotal)}MB`);
}, 60 * 1000).unref();
process.on('SIGTERM', () => { console.warn('[AXO worker] SIGTERM received (deploy or restart)'); });
const STALE_THRESHOLD_MS = Number(process.env.AXO_STALE_JOB_MS || 15 * 60 * 1000);
const STALE_CHECK_INTERVAL_MS = Number(process.env.AXO_STALE_CHECK_INTERVAL_MS || 2 * 60 * 1000);

async function sweepStaleJobs() {
  try {
    const stale = await query<{ id: string; domain: string }>(
      `update axo_jobs
         set status = 'failed', stage = 'failed',
             error = 'stalled: no progress for ' || $1 || 'ms — marked failed by watchdog',
             completed_at = now(), updated_at = now()
       where status = 'running'
         and updated_at < now() - ($1::text || ' milliseconds')::interval
       returning id, domain`,
      [STALE_THRESHOLD_MS]
    );
    for (const stalled of stale) {
      console.warn(`[watchdog] Marked stale job failed: ${stalled.id} (${stalled.domain})`);
      await event(stalled.id, 'job.stalled', { thresholdMs: STALE_THRESHOLD_MS }).catch(() => undefined);
    }
  } catch (err: any) {
    console.warn(`[watchdog] sweep failed: ${err?.message}`);
  }
}

setInterval(sweepStaleJobs, STALE_CHECK_INTERVAL_MS);
sweepStaleJobs();

// A job is saved in Postgres and then added to the Redis queue. Jobs can read "queued" in Postgres
// forever while the one-run-per-domain rule joins every retry to them:
// - the queue entry was lost (Redis restarted, or a deploy landed between the two steps): add it again;
// - the queue gave up on it before it started (the worker restarted twice as it picked the job up,
//   usually out of memory): record the failure, so the app shows why and retries once.
// Every check logs what the queue holds, so a stuck queue can be read from the worker log.
const REQUEUE_INTERVAL_MS = Number(process.env.AXO_REQUEUE_INTERVAL_MS || 5 * 60 * 1000);

async function requeueLostJobs() {
  try {
    const counts = await diagnosticQueue.getJobCounts('waiting', 'prioritized', 'active', 'delayed', 'paused', 'failed', 'completed');
    const paused = await diagnosticQueue.isPaused();
    const queued = await query<{ id: string; domain: string; metadata: Record<string, unknown> | null }>(
      `select id, domain, metadata from axo_jobs
        where status = 'queued' and created_at > now() - interval '24 hours'
        order by created_at`
    );
    const states: Record<string, number> = {};
    for (const job of queued) {
      const existing = await diagnosticQueue.getJob(job.id);
      const state = existing ? await existing.getState() : 'missing';
      states[state] = (states[state] ?? 0) + 1;
      if (state === 'missing' || state === 'unknown') {
        await diagnosticQueue.add('run-diagnostic', { jobId: job.id }, { jobId: job.id, priority: jobPriority(job.metadata ?? undefined) });
        console.warn(`[requeue] Put a lost job back in the queue: ${job.id} (${job.domain})`);
        await event(job.id, 'job.requeued', {}).catch(() => undefined);
      } else if (state === 'failed' || state === 'completed') {
        const reason = existing?.failedReason || `the queue marked it ${state}`;
        await updateJob(job.id, { status: 'failed', stage: 'failed', error: `Stopped before it started: ${reason}`, completedAt: new Date() });
        console.warn(`[requeue] Job the queue gave up on before it started, now failed: ${job.id} (${job.domain}): ${reason}`);
        await event(job.id, 'job.failed', { error: reason, beforeStart: true }).catch(() => undefined);
      }
    }
    console.log(`[queue] ${JSON.stringify(counts)}${paused ? ' PAUSED' : ''}; jobs reading queued: ${queued.length} ${JSON.stringify(states)}`);
  } catch (err: any) {
    console.warn(`[requeue] check failed: ${err?.message}`);
  }
}

setInterval(requeueLostJobs, REQUEUE_INTERVAL_MS);
requeueLostJobs();
