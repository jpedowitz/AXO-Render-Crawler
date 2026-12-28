import type { CrawledPage } from './crawler.js';
import type { SiteTopic } from './breadth.js';

export function reducePages(pages: CrawledPage[]) {
  const scorable = pages.filter(p => p.classification?.action !== 'ignore');
  const sorted = [...scorable].sort((a, b) => (b.classification?.priority || 0) - (a.classification?.priority || 0) || b.aeoSignal - a.aeoSignal || b.wordCount - a.wordCount);
  const recommendedPagesForLLM = sorted.slice(0, 100);
  const gapPages = [...scorable].sort((a, b) => a.aeoSignal - b.aeoSignal || (b.classification?.commercialIntent || 0) - (a.classification?.commercialIntent || 0)).slice(0, 50);
  const typeDistribution = countBy(pages, p => p.contentType);
  const topSignals = countSignals(pages);
  const avgAeoSignal = pages.length ? Number((pages.reduce((s, p) => s + p.aeoSignal, 0) / pages.length).toFixed(1)) : 0;
  const prioritizedPages = sorted.slice(0, 50);
  const changedPages = pages.filter(p => p.changed === true);
  const unchangedPages = pages.filter(p => p.changed === false);
  // Pages whose own HTML already carries FAQPage schema, so no one recommends adding it there.
  const faqSchemaPages = pages.filter(p => p.signals.includes('faq_schema')).map(p => ({ url: p.url, title: p.title }));
  return {
    pagesFetched: pages.length,
    pagesFailed: 0,
    totalDiscovered: pages.length,
    recommendedPagesForLLM,
    prioritizedPages,
    changedPages,
    unchangedPages,
    topPages: sorted.slice(0, 25),
    gapPages,
    typeDistribution,
    topSignals,
    faqSchemaPages,
    avgAeoSignal,
    highAeo: pages.filter(p => p.aeoSignal >= 7).length,
    midAeo: pages.filter(p => p.aeoSignal >= 4 && p.aeoSignal < 7).length,
    lowAeo: pages.filter(p => p.aeoSignal < 4).length
  };
}

function countBy<T>(items: T[], fn: (item: T) => string) {
  return items.reduce<Record<string, number>>((acc, item) => {
    const k = fn(item);
    acc[k] = (acc[k] || 0) + 1;
    return acc;
  }, {});
}

function countSignals(pages: CrawledPage[]) {
  const out: Record<string, number> = {};
  for (const p of pages) for (const s of p.signals) out[s] = (out[s] || 0) + 1;
  return out;
}

/**
 * The prompt for the crawl summary (personas, category, buyer problems, gaps). It carries a topic map built from
 * every page read, with each topic's best page, so the summary describes the whole site rather than the dozen
 * highest-priority pages, which on a large site are a narrow and shifting slice.
 */
export function buildCompactPrompt(domain: string, summary: ReturnType<typeof reducePages>, topics: SiteTopic[] = []) {
  const top = summary.recommendedPagesForLLM.slice(0, topics.length ? 8 : 12).map(p => ({
    title: p.title.slice(0, 90),
    url: p.url,
    type: p.contentType,
    aeo: p.aeoSignal,
    priority: p.classification?.priority || 0,
    action: p.classification?.action || 'score',
    signals: p.signals,
    excerpt: p.excerpt.slice(0, 260)
  }));

  const changed = summary.changedPages.slice(0, 10).map(p => ({
    title: p.title.slice(0, 90),
    url: p.url,
    type: p.contentType,
    aeo: p.aeoSignal,
    excerpt: p.excerpt.slice(0, 180)
  }));

  return `You are an AEO/AXO readiness scorer. Analyze this website crawl data and return ONLY a JSON object with no markdown, no explanation, no code fences, just raw JSON starting with { and ending with }.

Domain: ${domain}
${summary.faqSchemaPages.length ? `Pages that ALREADY have FAQPage schema (${summary.faqSchemaPages.length} of ${summary.pagesFetched} crawled). Never recommend adding FAQ schema to these; suggest better questions or answers instead:
${summary.faqSchemaPages.slice(0, 40).map(p => `- ${p.url}`).join('\n')}
` : ''}Pages fetched: ${summary.pagesFetched}
Avg AEO signal: ${summary.avgAeoSignal}
High AEO pages: ${summary.highAeo}
Mid AEO pages: ${summary.midAeo}
Low AEO pages: ${summary.lowAeo}
Top signals: ${JSON.stringify(summary.topSignals)}
Changed pages: ${summary.changedPages.length}

${topics.length ? `Whole-site topic map (built from all ${summary.pagesFetched} pages; pages per topic, then the topic's best page). Base personas, category, buyer problems and gaps on the whole map, not only the top pages:
${topics.map(t => `- ${t.topic}: ${t.pages} pages. Best: ${t.best.title.slice(0, 90)} (aeo:${t.best.aeo})\n  excerpt: ${t.best.excerpt.slice(0, 160)}`).join('\n')}

` : ''}Top pages:
${top.map(p => `- ${p.title} (aeo:${p.aeo}, signals:${p.signals.join(',')})\n  excerpt: ${p.excerpt}`).join('\n')}

${changed.length ? `Changed pages since last scan:\n${changed.map(p => `- ${p.title} (aeo:${p.aeo})`).join('\n')}` : ''}

Return this exact JSON structure with no other text:
{
  "companyName": "<the official organization name as a buyer would say it, e.g. 'Kimmeridge Energy' not the bare domain>",
  "aeoReadinessScore": <number 0-100>,
  "rationale": "<2 sentences explaining the score>",
  "quickWins": ["<win1>", "<win2>", "<win3>", "<win4>", "<win5>"],
  "topContentGaps": ["<gap1>", "<gap2>", "<gap3>", "<gap4>", "<gap5>"],
  "missingFAQOpportunities": ["<question1>", "<question2>", "<question3>"],
  "buyerPersonas": ["<persona1>", "<persona2>", "<persona3>", "<persona4>"],
  "category": "<the kind of provider a buyer would search for, without the company name: a singular noun phrase ending in a provider word such as agency, firm, consultancy, platform or vendor, 2-5 words, e.g. 'revenue marketing agency' or 'B2B marketing automation platform', never 'services' or 'solutions'>",
  "buyerProblems": ["<a short noun phrase for a problem buyers have before they know this company, no company name, no 'we', under 10 words, e.g. 'marketing that does not produce pipeline'>", "<problem2>", "<problem3>"],
  "schemaOpportunities": ["<opportunity1>", "<opportunity2>", "<opportunity3>"],
  "buyerJourneyGaps": {
    "awareness": "<gap>",
    "consideration": "<gap>",
    "decision": "<gap>"
  }
}`;
}

/**
 * Removes AI-written suggestions to add FAQ schema to a page that already has it.
 * The summary model sees only a sample of pages, so its advice is checked against every crawled page.
 */
export function dropFaqSchemaAdviceForPagesThatHaveIt(items: unknown, faqPages: { url: string; title: string }[]): string[] {
  const list = Array.isArray(items) ? items.map(i => String(i)) : [];
  if (!faqPages.length) return list;
  const paths = faqPages.map(p => { try { return new URL(p.url).pathname.replace(/\/+$/, '').toLowerCase(); } catch { return ''; } }).filter(p => p.length > 1);
  const titles = faqPages.map(p => p.title.split(/[|\-–]/)[0].trim().toLowerCase()).filter(t => t.length >= 8);
  return list.filter(item => {
    const t = item.toLowerCase();
    if (!/faq/.test(t) || !/schema|structured data|markup/.test(t)) return true;
    const namesPage = paths.some(p => t.includes(p)) || titles.some(x => t.includes(x));
    return !namesPage;
  });
}
