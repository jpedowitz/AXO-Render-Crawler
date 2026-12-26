import 'dotenv/config';
export const config = {
  nodeEnv: process.env.NODE_ENV || 'development',
  port: Number(process.env.PORT || 3000),
  databaseUrl: process.env.DATABASE_URL || '',
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  publicBaseUrl: process.env.PUBLIC_BASE_URL || 'http://localhost:3000',
  n8nWebhookUrl: process.env.N8N_WEBHOOK_URL || '',
  openaiApiKey: process.env.OPENAI_API_KEY || '',
  anthropicApiKey: process.env.ANTHROPIC_API_KEY || '',
  perplexityApiKey: process.env.PERPLEXITY_API_KEY || '',
  geminiApiKey: process.env.GEMINI_API_KEY || '',
  xaiApiKey: process.env.XAI_API_KEY || '',
  // ── Crawl depth ────────────────────────────────────────────────────
  // Raised from 250 → 2000 so large sites (10k+ pages) have their full
  // AEO-relevant corpus captured. The crawler prioritizes solutions,
  // comparisons, proof, and pricing pages first, so 2000 covers essentially
  // all citation-driving content on even very large sites. For true full-depth
  // (10k+) set DEFAULT_MAX_PAGES higher AND raise CRAWL_TIMEOUT_MS to match,
  // and expect a multi-minute crawl. Both are env-overridable with no redeploy.
  defaultMaxPages: Number(process.env.DEFAULT_MAX_PAGES || 2000),
  defaultCompetitorPages: Number(process.env.DEFAULT_COMPETITOR_PAGES || 300),
  // Diagnostics run side by side per worker instance; add instances (same Redis) to scale further.
  jobConcurrency: Number(process.env.JOB_CONCURRENCY || 6),
  llmTimeoutMs: Number(process.env.LLM_TIMEOUT_MS || 25000),
  // ── Crawl time budget ──────────────────────────────────────────────
  // Raised from 45s → 300s. crawlSite stops at this deadline regardless of
  // maxPages, so this MUST scale with defaultMaxPages or the page cap is moot.
  crawlTimeoutMs: Number(process.env.CRAWL_TIMEOUT_MS || 300000),
  // Raised concurrency for throughput on deep crawls.
  crawlConcurrency: Number(process.env.CRAWL_CONCURRENCY || 40),
  crawlPerHostConcurrency: Number(process.env.CRAWL_PER_HOST_CONCURRENCY || 8),
  resultCacheTtlDays: Number(process.env.RESULT_CACHE_TTL_DAYS || 7),
  enableEmbeddings: String(process.env.ENABLE_EMBEDDINGS || 'false').toLowerCase() === 'true',
  embeddingModel: process.env.EMBEDDING_MODEL || 'text-embedding-3-small',
  embeddingMaxPages: Number(process.env.EMBEDDING_MAX_PAGES || 50),
  changedPageBoost: String(process.env.CHANGED_PAGE_BOOST || 'true').toLowerCase() !== 'false'
};
/**
 * Crawl time budget for a job: CRAWL_TIMEOUT_MS at minimum, plus about 250 ms per page allowed
 * (5,000 pages ≈ 21 min, 10,000 ≈ 42 min, 20,000 ≈ 83 min), capped at CRAWL_TIMEOUT_MAX_MS (default 90 min).
 * It is a ceiling: a fast site finishes well inside it. Sites behind Cloudflare (HubSpot's included) throttle
 * a fast crawler, and the crawler then slows down, so big throttled sites need the room.
 */
export function crawlBudgetMs(maxPages: number): number {
  const perPage = Number(process.env.CRAWL_MS_PER_PAGE || 250);
  const cap = Number(process.env.CRAWL_TIMEOUT_MAX_MS || 90 * 60 * 1000);
  return Math.min(cap, Math.max(config.crawlTimeoutMs, Math.round(maxPages * perPage)));
}

export function requireConfig() {
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  if (!config.redisUrl) throw new Error('REDIS_URL is required');
}
