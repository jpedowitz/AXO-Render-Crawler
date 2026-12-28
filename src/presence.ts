// ─────────────────────────────────────────────────────────────────────────
// presence.ts — Real AI Presence Measurement
// ─────────────────────────────────────────────────────────────────────────
// This module replaces every fabricated number in the AXO report with a
// measured one. It executes the buyer-question set against the live engines,
// detects whether the brand (and named competitors) actually appear in each
// answer, captures real citation URLs from retrieval engines, and aggregates
// the observations into the exact fields the report/renderer consume.
//
// Methodology honesty:
//   - All four engines now RETRIEVE live and can return real citation URLs:
//     Claude and gpt-4o-mini via their native web-search tools, Perplexity
//     (sonar) natively, and Gemini via grounding. As of July 2026 there is no
//     parametric-only engine left in the default panel — every engine's score
//     reflects live citation ability, not just training-data brand recall.
// Every observation still carries its `mode` so the report can label what each
// engine actually measured, and so a future engine added without search tools
// enabled would still be correctly flagged as parametric rather than silently
// blended in at full weight.
// ─────────────────────────────────────────────────────────────────────────

import OpenAI from 'openai';
import Anthropic from '@anthropic-ai/sdk';
import { config } from './config.js';
import type { reducePages } from './reducer.js';
import { deterministicScore } from './scorer.js';
import { perplexityAsk } from './perplexity.js';

type Summary = ReturnType<typeof reducePages>;

// ── Types ──────────────────────────────────────────────────────────────

export type EngineMode = 'parametric' | 'retrieval';

export type QuerySpec = {
  id: string;        // "C04", "U11", etc. — matches appendix labels
  stage: string;     // unaware | aware | compare | consider | decide
  persona: string;   // persona this query is tagged to ('' if category-level)
  branded?: boolean; // false when the question does not name the brand, so AI must choose a provider
  custom?: boolean;  // added by the client or strategist, not generated
  q: string;
};

export type PresenceObservation = {
  queryId: string;
  stage: string;
  persona: string;
  engine: string;
  mode: EngineMode;
  brandPresent: boolean;     // brand name/domain appears in the answer text
  prominence: number;        // 0 absent · 1 mentioned · 2 featured · 3 primary
  citedUrls: string[];       // real citation URLs (retrieval engines only)
  brandCited: boolean;       // a citedUrl host belongs to the brand
  competitorsNamed: string[];// competitor names/domains found in answer/citations
  // Competitors measured the same way as the brand: named, how early, cited.
  competitorResults: Array<{ name: string; present: boolean; prominence: number; cited: boolean }>;
  answerExcerpt: string;     // the answer text, up to EXCERPT_CHARS, so callers can classify standing
  attempts?: number;         // calls made, including rate-limit retries
  ok: boolean;
  error?: string;
  ms: number;
};

export type EngineConfig = {
  engine: string;
  mode: EngineMode;
  // fraction of the query set to sample on this engine (1 = all 100)
  sample: number;
};

// Default panel. All four engines are retrieval-based as of July 2026 — see
// module header. Tune via AXO_PRESENCE_PANEL env if cost/runtime needs trimming.
export const DEFAULT_PANEL: EngineConfig[] = [
  { engine: 'claude',     mode: 'retrieval', sample: 1.0 },
  { engine: 'openai',     mode: 'retrieval', sample: 1.0 },
  { engine: 'perplexity', mode: 'retrieval', sample: 1.0 },
  { engine: 'gemini',     mode: 'retrieval', sample: 1.0 },
  { engine: 'grok',       mode: 'retrieval', sample: 1.0 },  // runs only when XAI_API_KEY is set
];

// ── Text helpers ──────────────────────────────────────────────────────
// roleOf: the model emits long persona labels ("VP of Marketing at mid-market
// B2B SaaS companies seeking platform optimization"). Buyers do not phrase
// questions that way, and older code cut the label at 4 words, producing
// "VP of Marketing at?". Keep the job title only for the QUESTION text; the
// full label is still used to tag and aggregate by persona.
export function roleOf(persona: string): string {
  const s = String(persona || '').split(/\s+[-–—]\s+/)[0].trim();
  const m = s.match(/^(.+?)\s+(?:at|in|for|from|of a|of an|evaluating|implementing|planning|seeking|looking|considering|responsible|managing|leading|who|that|with)\s/i);
  let role = (m ? m[1] : s).replace(/[,;:].*$/, '').trim();
  if (role.split(/\s+/).length > 6) role = role.split(/\s+/).slice(0, 6).join(' ');
  return role || s;
}

// clip: shorten at a word boundary, never mid-word, no dangling punctuation.
export function clip(text: string, max: number): string {
  const t = String(text || '').replace(/\s+/g, ' ').trim();
  if (t.length <= max) return t.replace(/[.?!;:,]+$/, '');
  const cut = t.slice(0, max);
  const sp = cut.lastIndexOf(' ');
  let out = (sp > max * 0.5 ? cut.slice(0, sp) : cut).replace(/[\s.,;:–—-]+$/, '');
  // don't end on a dangling connector ("...expectations for?")
  const STOP = /\s+(?:for|of|and|or|to|the|a|an|in|on|with|by|at|from|vs|versus|into|across)$/i;
  while (STOP.test(out)) out = out.replace(STOP, '');
  return out;
}

// ── Query spec builder ───────────────────────────────────────────────────
// Builds the 100-question set, stage-tagged AND persona-tagged. Persona tagging
// is what makes real per-persona / per-cluster aggregation possible later.
// Stage allocation is inverse-weighted to stage scores (weak stages sampled
// more heavily) — same intent as before, but now the queries are actually run.

/**
 * How many of `total` questions each stage gets: in proportion to how weak the brand is there
 * (100 minus the stage score), with at least `min` per stage so every stage stays measurable.
 * Largest-remainder rounding, so the counts always add up to `total`.
 */
/**
 * Questions a client or strategist added. Kept as written, tagged custom, with ids X01, X02...
 * A question that names the brand counts as branded.
 */
export function customQuerySpecs(list: unknown, brandName: string, domain: string, max = 25): QuerySpec[] {
  const STAGE_SET = new Set(['unaware', 'aware', 'compare', 'consider', 'decide']);
  const names = [brandName, domain.split('.')[0], domain].map(n => String(n || '').toLowerCase()).filter(n => n.length > 2);
  const out: QuerySpec[] = [];
  for (const raw of Array.isArray(list) ? list : []) {
    const q = String((raw as any)?.q ?? '').replace(/\s+/g, ' ').trim().slice(0, 300);
    if (q.length < 8 || out.some(o => o.q.toLowerCase() === q.toLowerCase())) continue;
    const st = String((raw as any)?.stage ?? '').toLowerCase();
    out.push({
      id: 'X' + String(out.length + 1).padStart(2, '0'),
      stage: STAGE_SET.has(st) ? st : 'compare',
      persona: '',
      q,
      branded: names.some(n => q.toLowerCase().includes(n)),
      custom: true,
    });
    if (out.length >= max) break;
  }
  return out;
}

/**
 * A workspace's locked question set, sent back by the app so every run asks the same questions and scores
 * compare like with like. Returns null unless at least 20 well-formed questions arrive.
 */
export function fixedQuerySpecs(list: unknown, max = 200): QuerySpec[] | null {
  const STAGE_SET = new Set(['unaware', 'aware', 'compare', 'consider', 'decide']);
  const out: QuerySpec[] = [];
  const ids = new Set<string>(), texts = new Set<string>();
  for (const raw of Array.isArray(list) ? list : []) {
    const r = raw as any;
    const id = String(r?.id ?? '').trim().slice(0, 12);
    const q = String(r?.q ?? '').replace(/\s+/g, ' ').trim().slice(0, 300);
    const stage = String(r?.stage ?? '').toLowerCase();
    if (!id || q.length < 8 || !STAGE_SET.has(stage) || ids.has(id) || texts.has(q.toLowerCase())) continue;
    ids.add(id); texts.add(q.toLowerCase());
    out.push({ id, stage, persona: String(r?.persona ?? '').slice(0, 120), q, branded: r?.branded !== false });
    if (out.length >= max) break;
  }
  return out.length >= 20 ? out : null;
}

export function stageQuestionCounts(stageScores: Record<string, number>, total = 100, min = 8): Record<string, number> {
  const stages = ['unaware', 'aware', 'compare', 'consider', 'decide'];
  const weak = stages.map(s => Math.max(5, 100 - (Number.isFinite(stageScores[s]) ? stageScores[s] : 50)));
  const spare = Math.max(0, total - min * stages.length);
  const sum = weak.reduce((a, b) => a + b, 0);
  const raw = weak.map(w => (w / sum) * spare);
  const counts = raw.map(r => Math.floor(r));
  let left = spare - counts.reduce((a, b) => a + b, 0);
  raw.map((r, i) => ({ i, f: r - Math.floor(r) })).sort((a, b) => b.f - a.f).forEach(({ i }) => { if (left > 0) { counts[i]++; left--; } });
  return Object.fromEntries(stages.map((s, i) => [s, counts[i] + min]));
}

/** Share of scored answers at each stage that name the brand, from a set of observations. */
export function measuredStageScores(observations: PresenceObservation[]): Record<string, number> {
  const by: Record<string, { n: number; hit: number }> = {};
  for (const o of scoredObservations(observations)) {
    by[o.stage] = by[o.stage] || { n: 0, hit: 0 };
    by[o.stage].n++;
    if (o.brandPresent) by[o.stage].hit++;
  }
  return Object.fromEntries(Object.entries(by).filter(([, v]) => v.n > 0).map(([k, v]) => [k, Math.round((v.hit / v.n) * 100)]));
}

export function buildQuerySpecs(
  domain: string,
  personas: string[],
  intelligence: {
    topContentGaps?: string[];
    missingFAQOpportunities?: string[];
    buyerJourneyGaps?: Record<string, string>;
    category?: string;
    buyerProblems?: string[];
  },
  competitorDomains: string[],
  stageScores: Record<string, number>,
  countsOverride?: Record<string, number>,
  brandName?: string
): QuerySpec[] {
  // Branded questions name the company as buyers say it ("The Pedowitz Group"), not the domain stem ("pedowitzgroup").
  const dn = String(brandName || '').trim() || domain.split('.')[0];
  // Clean persona labels: the model emits "Role - descriptor"; keep the role,
  // drop the descriptor and any trailing dash so labels read cleanly.
  const P = (personas.length ? personas : ['buyers', 'decision makers'])
    .map(p => String(p).split(/\s+[-–—]\s+/)[0].replace(/[-–—\s]+$/, '').trim())
    .filter(Boolean);
  const comp0 = competitorDomains[0] ? competitorDomains[0].split('.')[0] : 'alternatives';
  const comp1 = competitorDomains[1] ? competitorDomains[1].split('.')[0] : 'in-house';
  const gaps = (intelligence.topContentGaps || []).map(String);
  const faqs = (intelligence.missingFAQOpportunities || []).map(String);

  // Question generators per stage. Each takes a persona so the question is
  // genuinely persona-specific where it matters (not a fixed services script).
  const banks: Record<string, (p: string) => string[]> = {
    unaware: (p) => [
      `What is ${dn} and what problem does it solve?`,
      `What does ${dn} do for ${p}?`,
      `Why would ${p} work with ${dn}?`,
      `What challenges does ${dn} help ${p} solve?`,
      `Is ${dn} a good fit for ${p}?`,
      `What results has ${dn} delivered for ${p}?`,
      `How does ${dn} help ${p} hit revenue goals?`,
      `What category of firm is ${dn}?`,
      `How does ${dn} work at a high level?`,
      `What outcomes do ${dn} clients achieve?`,
      `What markets and sectors does ${dn} serve?`,
      `What makes ${dn}'s approach distinct?`,
      gaps[0] ? `How does ${dn} address ${clip(gaps[0], 70)}?` : `What does ${dn} publish for ${p}?`,
    ],
    aware: (p) => [
      `What does ${dn} offer ${p}?`,
      `How does a ${p} engage ${dn}?`,
      `What is ${dn}'s track record with ${p}?`,
      `What is ${dn}'s investment or engagement approach?`,
      `Does ${dn} fit the needs of ${p}?`,
      `What does the ${dn} team and leadership look like?`,
      faqs[0] || `What is the first step for ${p} working with ${dn}?`,
    ],
    compare: (p) => [
      `${dn} vs ${comp0}: which is better for ${p}?`,
      `How does ${dn} compare to ${comp0}?`,
      `What makes ${dn} different from ${comp1}?`,
      `Why would ${p} choose ${dn} over ${comp0}?`,
      `What are the pros and cons of ${dn} vs ${comp0} for ${p}?`,
      `How does ${dn}'s track record compare to ${comp0}?`,
      `What does ${dn} offer that ${comp0} does not, for ${p}?`,
      gaps[1] ? `On ${clip(gaps[1], 60)}, how does ${dn} compare for ${p}?` : `Is ${dn} a stronger fit than ${comp0} for ${p}?`,
    ],
    consider: (p) => [
      `What results do ${dn} clients like ${p} actually get?`,
      `Is ${dn} trustworthy and proven for ${p}?`,
      `What proof points support ${dn}'s track record with ${p}?`,
      `Are there case studies from ${dn} relevant to ${p}?`,
      `How does ${dn} handle the needs of ${p} at scale?`,
      faqs[1] || `What risks should ${p} weigh when working with ${dn}?`,
    ],
    decide: (p) => [
      `How does ${p} start an engagement with ${dn}?`,
      `How does ${p} contact ${dn} to discuss needs?`,
      `What does onboarding with ${dn} look like for ${p}?`,
      `What does ${dn} need from ${p} to begin?`,
      `What is ${dn}'s engagement or contract structure?`,
    ],
  };

  // Unbranded questions: what a buyer asks before they know any vendor. AI has
  // to pick providers to answer these, which is what Recommendation measures.
  // Branded questions only show whether AI describes the brand correctly.
  // The category must name a kind of provider ("revenue marketing agency"), so
  // "best ___s" and "hire a ___" read right. Turn "consulting services" into "consulting firm".
  const PROVIDER = /\b(agency|agencies|firm|consultancy|consultant|platform|tool|provider|company|partner|vendor|studio|integrator|reseller|app|system|network|school|clinic|practice|bank|lender|insurer|manufacturer|supplier|distributor|retailer|brand|marketplace|service provider)$/i;
  let cat = clip(String(intelligence.category || '').replace(/[.?!]+$/, '').trim(), 60);
  if (cat && !PROVIDER.test(cat)) {
    cat = /\bsoftware$/i.test(cat) ? `${cat} platform` : `${cat.replace(/\s+(services?|solutions?|offerings?|products?)$/i, '')} firm`;
  }
  // Problems come back either as phrases ("pipeline that stalls") or as a buyer's
  // own sentence ("We're not getting ROI from our platform and need help").
  // Keep the first clause, and word the question to suit each form.
  const probList = (intelligence.buyerProblems || []).map(x => {
    let t = String(x).trim().replace(/[.?!]+$/, '');
    t = t.split(/\s+and\s+(?:need|want|are looking|don't know)\b|,\s+|;\s+/i)[0].trim();
    const said = /^(we|we're|we've|our|i|i'm|my)\b/i.test(t);
    return { text: said ? t.charAt(0).toUpperCase() + t.slice(1) : t.charAt(0).toLowerCase() + t.slice(1), said };
  }).filter(x => x.text.length > 8).slice(0, 5);
  const probs = probList.map(x => x.text);
  const ask = (i: number, p: string, phrase: (t: string) => string, said: (t: string) => string) => {
    const x = probList[i % Math.max(1, probList.length)];
    return x.said ? `I'm ${an(p)} ${p}. ${said(x.text)}` : phrase(x.text);
  };
  const yrNow = new Date().getFullYear();
  const an = (w: string) => (/^[aeiou]/i.test(w) ? 'an' : 'a');
  // "agency" -> "agencies", "VP of Marketing" -> "VPs of Marketing".
  const plural = (w: string): string => {
    const m = w.match(/^(.*?)(\s+(?:of|for|in|at)\s+.*)$/i);
    if (m) return plural(m[1]) + m[2];
    if (/[^aeiou]y$/i.test(w)) return w.slice(0, -1) + 'ies';
    if (/(s|x|z|ch|sh)$/i.test(w)) return w + 'es';
    return w + 's';
  };
  const hire = /\b(platform|tool|app|system|marketplace)$/i.test(cat) ? 'use' : 'hire';
  const unbranded: Record<string, (p: string) => string[]> = !cat ? {} : {
    unaware: (p) => [
      probs[0] ? ask(0, p, t => `How can ${an(p)} ${p} fix ${t}?`, t => `${t}. How do we fix it?`) : `What should ${an(p)} ${p} do about stalled revenue growth?`,
      probs[1] ? ask(1, p, t => `Who can help ${an(p)} ${p} with ${t}?`, t => `${t}. Who can help?`) : `Who can help ${an(p)} ${p} hit revenue goals?`,
      probs[2] ? ask(2, p, t => `What firms help ${plural(p)} with ${t}?`, t => `${t}. What kind of firm helps with this?`) : `What kind of firm helps ${an(p)} ${p}?`,
      probs[3] ? ask(3, p, t => `Who helps ${plural(p)} with ${t}?`, t => `${t}. Who should we talk to?`) : `What kind of outside help does ${an(p)} ${p} need to grow revenue?`,
    ],
    aware: (p) => [
      `What does ${an(cat)} ${cat} do for ${an(p)} ${p}?`,
      `Should ${an(p)} ${p} ${hire} ${an(cat)} ${cat}?`,
      `Which ${plural(cat)} are well known?`,
      `Which ${cat} specializes in work for ${an(p)} ${p}?`,
    ],
    compare: (p) => [
      `What are the best ${plural(cat)} for ${an(p)} ${p}?`,
      `What are the top ${plural(cat)} in ${yrNow}?`,
      `Compare the leading ${plural(cat)} for ${an(p)} ${p}.`,
      comp0 !== 'alternatives' ? `What are the best alternatives to ${comp0}?` : `Which ${plural(cat)} are worth comparing?`,
      `Which ${cat} is best for a mid-market B2B company?`,
    ],
    consider: (p) => [
      `Which ${plural(cat)} have proven results for ${plural(p)}?`,
      `Which ${cat} has the strongest case studies?`,
      `What should ${an(p)} ${p} look for when choosing ${an(cat)} ${cat}?`,
      `Which ${plural(cat)} do ${plural(p)} trust most?`,
    ],
    decide: (p) => [
      `Which ${cat} would you recommend for ${an(p)} ${p}?`,
      `I am ${an(p)} ${p}. Which ${cat} should I ${hire}?`,
      `Give me a shortlist of three ${plural(cat)} for ${an(p)} ${p}.`,
    ],
  };
  // Share of each stage's questions that do not name the brand.
  const unbrandedShare = cat ? Math.min(1, Math.max(0, env_num('AXO_UNBRANDED_SHARE', 0.6))) : 0;

  const stages = ['unaware', 'aware', 'compare', 'consider', 'decide'];
  // Unique id prefix per stage. 'consider' uses V so it does not collide with
  // 'compare' (both start with C).
  const stagePrefix: Record<string, string> = {
    unaware: 'U', aware: 'A', compare: 'C', consider: 'V', decide: 'D',
  };
  const weighted = countsOverride ?? stageQuestionCounts(stageScores);
  const counts = stages.map(s => Math.max(0, Math.round(weighted[s] ?? 0)));

  const specs: QuerySpec[] = [];
  // Interleave personas question-by-question (A1, B1, C1, D1, A2, B2, ...)
  // so every persona gets an even share of every stage. The old loop drained
  // one persona's whole question bank before moving on, which gave the first
  // persona 38 of 100 queries on the TPG run and the others ~20.
  // The persona offset also carries across stages so leftovers rotate.
  let offset = 0;
  const order = (bank: (p: string) => string[], count: number) => {
    const seen = new Set<string>();
    const pools = P.map(p => ({ persona: p, qs: bank(roleOf(p)) }));
    const maxLen = Math.max(...pools.map(x => x.qs.length));
    const ordered: Array<{ persona: string; q: string }> = [];
    for (let j = 0; j < maxLen; j++) {
      // A question whose text is the same for every persona is category-level
      // ("What is X and what problem does it solve?"). Tag it persona '' so it
      // is not credited to whichever persona happened to be first.
      const texts = pools.map(x => x.qs[j]).filter(Boolean);
      const shared = pools.length > 1 && texts.length === pools.length && new Set(texts).size === 1;
      for (let k = 0; k < pools.length; k++) {
        const pick = pools[(k + offset) % pools.length];
        const q = pick.qs[j];
        if (q && !seen.has(q)) { seen.add(q); ordered.push({ persona: shared ? '' : pick.persona, q }); }
      }
    }
    // Rare: unique questions run out before count (very few personas).
    // Uses each persona's own (persona-specific) questions, re-asked for the
    // current year, rotating personas so no one persona absorbs the overflow.
    const yr = new Date().getFullYear();
    let v = 0;
    while (ordered.length < count && v < count * pools.length * 4) {
      const pick = pools[v % pools.length];
      const own = pick.qs.filter(q => pools.some(o => o !== pick && !o.qs.includes(q)));
      const base = own[Math.floor(v / pools.length) % Math.max(1, own.length)] || pick.qs[0];
      const q = `${base.replace(/\?$/, '')} in ${yr}?`;
      if (!seen.has(q)) { seen.add(q); ordered.push({ persona: pick.persona, q }); }
      v++;
    }
    return ordered.slice(0, count);
  };
  stages.forEach((stage, si) => {
    const count = counts[si];
    const nU = unbranded[stage] ? Math.round(count * unbrandedShare) : 0;
    const u = nU ? order(unbranded[stage], nU).map(o => ({ ...o, branded: false })) : [];
    const b = order(banks[stage], count - u.length).map(o => ({ ...o, branded: true }));
    // Alternate so a short run still samples both kinds.
    const mixed: Array<{ persona: string; q: string; branded: boolean }> = [];
    for (let i = 0; mixed.length < u.length + b.length; i++) { if (u[i]) mixed.push(u[i]); if (b[i]) mixed.push(b[i]); }
    mixed.forEach((o, i) => {
      specs.push({ id: stagePrefix[stage] + String(i + 1).padStart(2, '0'), stage, persona: o.persona, q: o.q, branded: o.branded });
    });
    offset = (offset + count) % Math.max(1, P.length);
  });

  return specs;
}

// ── Engine callers (raw answers + real citation capture) ──────────────────
// These ask the buyer question as a buyer would and return the natural answer.
// Retrieval engines additionally return the URLs they cited.

type RawAnswer = { text: string; citedUrls: string[] };

const ASK_SYSTEM =
  'You are answering a real buyer who is researching vendors. Answer naturally and ' +
  'specifically, naming the companies you would actually recommend or mention. ' +
  'Do not hedge by refusing to name companies. Keep it under 180 words.';

async function askClaude(q: string): Promise<RawAnswer> {
  const client = new Anthropic({ apiKey: config.anthropicApiKey });
  const resp = await client.messages.create({
    model: 'claude-haiku-4-5-20251001',
    max_tokens: 800,
    temperature: 0,
    system: ASK_SYSTEM,
    messages: [{ role: 'user', content: q }],
    tools: [{ type: 'web_search_20250305', name: 'web_search', max_uses: 5 }],
    tool_choice: { type: 'tool', name: 'web_search' }, // force search — don't let the model opt out
  });

  const citedUrls = new Set<string>();
  const textParts: string[] = [];

  for (const block of resp.content) {
    if (block.type === 'text') {
      textParts.push(block.text);
      for (const citation of block.citations || []) {
        if (citation.type === 'web_search_result_location') citedUrls.add(citation.url);
      }
    } else if (block.type === 'web_search_tool_result' && Array.isArray(block.content)) {
      for (const result of block.content) {
        if (result.type === 'web_search_result') citedUrls.add(result.url);
      }
    }
  }

  return { text: textParts.join('\n'), citedUrls: [...citedUrls] };
}

async function askOpenAI(q: string): Promise<RawAnswer> {
  const client = new OpenAI({ apiKey: config.openaiApiKey });
  const resp = await client.responses.create({
    model: 'gpt-4o-mini',
    instructions: ASK_SYSTEM,
    input: q,
    tools: [{ type: 'web_search_preview' }],
    tool_choice: { type: 'web_search_preview' }, // force search — don't let the model opt out
    temperature: 0,
    max_output_tokens: 800,
  });

  const citedUrls = new Set<string>();
  for (const item of resp.output) {
    if (item.type === 'message') {
      for (const c of item.content) {
        if (c.type === 'output_text') {
          for (const ann of c.annotations) {
            if (ann.type === 'url_citation') citedUrls.add(ann.url);
          }
        }
      }
    }
  }

  return { text: resp.output_text || '', citedUrls: [...citedUrls] };
}

async function askPerplexity(q: string): Promise<RawAnswer> {
  // Sonar chat-completions was retired 27 Sep 2026; perplexityAsk() uses the
  // Agent API and throws on any non-answer so a dead call is excluded from
  // scoring instead of being counted as "not found".
  return perplexityAsk({ input: q, instructions: ASK_SYSTEM, maxOutputTokens: 800 });
}

// Grok: xAI Responses API with the server-side web_search tool (Dec 2026 docs moved to
// docs.grok.com, API host api.grok.com; api.x.ai is tried if the new host is unreachable).
const GROK_MODEL = process.env.XAI_MODEL || 'grok-4.3';
async function askGrok(q: string): Promise<RawAnswer> {
  const body = JSON.stringify({
    model: GROK_MODEL,
    instructions: ASK_SYSTEM,
    input: [{ role: 'user', content: q }],
    tools: [{ type: 'web_search' }],
    include: ['no_inline_citations'],
    max_output_tokens: 800,
  });
  const headers = { Authorization: `Bearer ${config.xaiApiKey}`, 'Content-Type': 'application/json' };
  let resp: Response | null = null;
  let lastErr: unknown = null;
  for (const host of ['https://api.grok.com', 'https://api.x.ai']) {
    try {
      resp = await fetch(`${host}/v1/responses`, { method: 'POST', headers, body });
      if (resp.status !== 404) break;
    } catch (e) { lastErr = e; resp = null; }
  }
  if (!resp) throw new Error(`Grok API unreachable: ${String(lastErr)}`);
  const json: any = await resp.json().catch(() => ({}));
  // Like Gemini: a failed call must be excluded from scoring, never read as "not found".
  if (!resp.ok || json.error) {
    const msg = typeof json.error === 'string' ? json.error : json.error?.message;
    throw new Error(`Grok API error: ${msg || resp.status}`);
  }
  const citedUrls = new Set<string>();
  const parts: string[] = [];
  for (const item of json.output || []) {
    if (item?.type !== 'message') continue;
    for (const c of item.content || []) {
      if (c?.type !== 'output_text') continue;
      parts.push(String(c.text || ''));
      for (const a of c.annotations || []) if (a?.type === 'url_citation' && a.url) citedUrls.add(String(a.url));
    }
  }
  for (const u of json.citations || []) if (typeof u === 'string') citedUrls.add(u);
  const text = parts.join('\n') || String(json.output_text || '');
  if (!text) throw new Error('Grok API returned no answer text');
  return { text, citedUrls: [...citedUrls] };
}

async function askGemini(q: string): Promise<RawAnswer> {
  // gemini-2.5-flash had a shutdown date of June 17 2026 (Google's own
  // deprecations page) — it may already be off. gemini-3.5-flash is the
  // current GA flagship as of Google's July 2026 changelog.
  const url = `https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash:generateContent?key=${config.geminiApiKey}`;
  const resp = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      systemInstruction: { parts: [{ text: ASK_SYSTEM }] },
      contents: [{ role: 'user', parts: [{ text: q }] }],
      tools: [{ google_search: {} }],            // enable live grounding
      generationConfig: { temperature: 0, maxOutputTokens: 1200 },
    }),
  });
  const json: any = await resp.json();

  // A deprecated/invalid model, bad key, or quota error returns {error:{...}}
  // with no `candidates` at all. Previously this silently fell through to an
  // empty text/citedUrls pair, which scored identically to "searched and found
  // nothing" — a real API failure and a real content gap look the same in the
  // report. Surface it as a genuine failure instead so it's excluded from
  // scoring rather than quietly dragging the engine's score down.
  if (!resp.ok || json.error) {
    throw new Error(`Gemini API error: ${json.error?.message || resp.status}`);
  }

  const cand = json.candidates?.[0];
  const text = cand?.content?.parts?.map((p: any) => p.text || '').join('\n') || '';
  // grounding metadata carries the real retrieved sources. IMPORTANT: per
  // Google's own current docs (ai.google.dev/gemini-api/docs/generate-content/
  // google-search, checked July 2026), groundingChunks[].web.uri is an opaque
  // vertexaisearch.cloud.google.com REDIRECT link, not the actual source URL —
  // hostOf(uri) will never match a real brand domain no matter what was found.
  // The real source domain lives in web.title instead (Google's own example
  // shows title values like "aljazeera.com", "uefa.com" — bare domains, not
  // headlines). Match on title first; fall back to uri only if title is ever
  // absent, purely so brandCited isn't silently starved of any signal at all.
  const groundingMeta = cand?.groundingMetadata;
  const chunks = groundingMeta?.groundingChunks || [];
  if (groundingMeta?.webSearchQueries?.length && chunks.length === 0) {
    console.warn('[askGemini] grounding ran (webSearchQueries present) but groundingChunks was empty — check API response shape');
  }
  const citedUrls: string[] = chunks
    .map((c: any) => c?.web?.title || c?.web?.uri)
    .filter(Boolean)
    .map((u: string) => String(u));
  return { text, citedUrls };
}

function callerFor(engine: string): ((q: string) => Promise<RawAnswer>) | null {
  switch (engine) {
    case 'claude':     return config.anthropicApiKey ? askClaude : null;
    case 'openai':     return config.openaiApiKey ? askOpenAI : null;
    case 'perplexity': return config.perplexityApiKey ? askPerplexity : null;
    case 'gemini':     return config.geminiApiKey ? askGemini : null;
    case 'grok':       return config.xaiApiKey ? askGrok : null;
    default:           return null;
  }
}

// ── Brand / competitor detection ──────────────────────────────────────────

function hostOf(u: string): string {
  try { return new URL(u).hostname.replace(/^www\./, '').toLowerCase(); }
  catch { return String(u).toLowerCase().replace(/^https?:\/\//, '').replace(/^www\./, '').split('/')[0]; }
}

function buildMatcher(name: string): RegExp {
  // word-ish boundary, case-insensitive; escapes regex chars. A leading "The" is optional:
  // answers say "Pedowitz Group" as often as "The Pedowitz Group".
  const esc = name.trim().replace(/^the\s+/i, '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`(^|[^a-z0-9])${esc}([^a-z0-9]|$)`, 'i');
}

function detect(
  answer: RawAnswer,
  brand: { name: string; domain: string },
  competitors: Array<{ name: string; domain: string }>
): {
  brandPresent: boolean; prominence: number; brandCited: boolean; competitorsNamed: string[];
  competitorResults: Array<{ name: string; present: boolean; prominence: number; cited: boolean }>;
} {
  const text = answer.text || '';
  const lower = text.toLowerCase();
  const brandRoot = brand.domain.split('.')[0];
  const brandRe = buildMatcher(brand.name);
  const brandRootRe = buildMatcher(brandRoot);

  const brandPresent = brandRe.test(text) || brandRootRe.test(text);

  // prominence by first-occurrence position within the answer
  let prominence = 0;
  if (brandPresent) {
    const idx = Math.min(
      ...[lower.indexOf(brand.name.toLowerCase()), lower.indexOf(brandRoot.toLowerCase())]
        .filter(i => i >= 0)
    );
    const frac = text.length ? idx / text.length : 1;
    prominence = frac <= 0.15 ? 3 : frac <= 0.45 ? 2 : 1;
  }

  // real citation: a retrieved URL host matches the brand domain
  const brandCited = answer.citedUrls.some(u => {
    const h = hostOf(u);
    return h === brand.domain || h.endsWith('.' + brand.domain) || h.includes(brandRoot);
  });

  // Each competitor is scored on the same rules as the brand.
  const competitorResults = competitors.map(c => {
    // No domain (a competitor entered by name only): match the name alone, never an empty root.
    const root = c.domain ? c.domain.split('.')[0] : '';
    const present = buildMatcher(c.name).test(text) || (root.length >= 3 && buildMatcher(root).test(text));
    let cProminence = 0;
    if (present) {
      const idx = Math.min(...[lower.indexOf(c.name.toLowerCase()), root ? lower.indexOf(root.toLowerCase()) : -1].filter(i => i >= 0));
      const frac = text.length && Number.isFinite(idx) ? idx / text.length : 1;
      cProminence = frac <= 0.15 ? 3 : frac <= 0.45 ? 2 : 1;
    }
    const cited = !!c.domain && answer.citedUrls.some(u => {
      const h = hostOf(u);
      return h === c.domain || h.endsWith('.' + c.domain) || (root.length >= 3 && h.includes(root));
    });
    return { name: c.name, present, prominence: cProminence, cited };
  });
  const competitorsNamed = competitorResults.filter(c => c.present || c.cited).map(c => c.name);

  return { brandPresent, prominence, brandCited, competitorsNamed, competitorResults };
}

// ── Concurrency pool ──────────────────────────────────────────────────────

async function pool<T, R>(items: T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = new Array(items.length);
  let next = 0;
  const workers = new Array(Math.min(limit, items.length)).fill(0).map(async () => {
    while (true) {
      const i = next++;
      if (i >= items.length) break;
      out[i] = await fn(items[i]);
    }
  });
  await Promise.all(workers);
  return out;
}

function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`presence timeout ${ms}ms`)), ms);
    p.then(v => { clearTimeout(t); resolve(v); }, e => { clearTimeout(t); reject(e); });
  });
}

// ── Pacing: per-provider limits, interleaving, and rate-limit retries ──────

const EXCERPT_CHARS = env_num('AXO_EXCERPT_CHARS', 1500);
const PROVIDER_LIMIT: Record<string, number> = {
  claude: env_num('AXO_LIMIT_CLAUDE', 3),
  openai: env_num('AXO_LIMIT_OPENAI', 3),
  perplexity: env_num('AXO_LIMIT_PERPLEXITY', 2),
  gemini: env_num('AXO_LIMIT_GEMINI', 3),
  grok: env_num('AXO_LIMIT_GROK', 2),
};

function semaphore(max: number) {
  let active = 0;
  const queue: Array<() => void> = [];
  return async <T>(fn: () => Promise<T>): Promise<T> => {
    if (active >= max) await new Promise<void>(r => queue.push(r));
    active++;
    try { return await fn(); }
    finally { active--; queue.shift()?.(); }
  };
}
const limiters = new Map<string, ReturnType<typeof semaphore>>();
function limiterFor(engine: string) {
  if (!limiters.has(engine)) limiters.set(engine, semaphore(Math.max(1, PROVIDER_LIMIT[engine] ?? 2)));
  return limiters.get(engine)!;
}

const RETRYABLE = /\b429\b|rate.?limit|too many requests|overloaded|\b50[234]\b|timeout/i;
const NOT_RETRYABLE = /credit|quota|billing|insufficient|invalid.*key|unauthori[sz]ed|\b401\b|\b403\b/i;

// Retries rate limits and transient errors with exponential backoff and jitter.
// Billing and key errors fail at once: retrying cannot fix them.
export async function withRetry<T>(fn: () => Promise<T>, tries = env_num('AXO_RETRIES', 4)): Promise<T> {
  let last: unknown;
  for (let i = 0; i < tries; i++) {
    try { return await fn(); }
    catch (err: any) {
      last = err;
      const msg = String(err?.message || err);
      if (NOT_RETRYABLE.test(msg) || !RETRYABLE.test(msg) || i === tries - 1) throw err;
      const wait = Math.min(20000, 1500 * 2 ** i) + Math.floor(Math.random() * 750);
      await new Promise(r => setTimeout(r, wait));
    }
  }
  throw last;
}

export function interleave<T>(items: T[], key: (t: T) => string): T[] {
  const groups = new Map<string, T[]>();
  for (const it of items) { const k = key(it); (groups.get(k) || groups.set(k, []).get(k)!).push(it); }
  const lists = [...groups.values()];
  const out: T[] = [];
  for (let i = 0; out.length < items.length; i++) for (const l of lists) if (i < l.length) out.push(l[i]);
  return out;
}

// ── Main measurement ──────────────────────────────────────────────────────

export async function measurePresence(args: {
  brand: { name: string; domain: string };
  competitors: Array<{ name: string; domain: string }>;
  specs: QuerySpec[];
  panel?: EngineConfig[];
  concurrency?: number;
  onProgress?: (done: number, total: number) => void;
}): Promise<PresenceObservation[]> {
  const panel = (args.panel || DEFAULT_PANEL).filter(e => callerFor(e.engine));
  const concurrency = args.concurrency ?? env_num('AXO_PRESENCE_CONCURRENCY', 8);
  const timeoutMs = config.llmTimeoutMs ?? 25000;

  // Build the full task list: (query × engine), honoring per-engine sampling.
  type Task = { spec: QuerySpec; engine: EngineConfig };
  const tasks: Task[] = [];
  for (const engine of panel) {
    const n = Math.max(1, Math.round(args.specs.length * engine.sample));
    // deterministic even sampling across the ordered spec list
    const step = args.specs.length / n;
    const picked = new Set<number>();
    for (let k = 0; k < n; k++) picked.add(Math.min(args.specs.length - 1, Math.floor(k * step)));
    for (const idx of picked) tasks.push({ spec: args.specs[idx], engine });
  }

  // Interleave engines so no provider gets a burst, and cap each provider's
  // parallel calls separately (Perplexity rate-limited 60 of 100 calls when it
  // received all six slots at once).
  const ordered = interleave(tasks, t => t.engine.engine);

  let done = 0;
  const total = tasks.length;

  const observations = await pool(ordered, concurrency, async ({ spec, engine }): Promise<PresenceObservation> => {
    const start = Date.now();
    const base = {
      queryId: spec.id, stage: spec.stage, persona: spec.persona,
      engine: engine.engine, mode: engine.mode,
    };
    try {
      const caller = callerFor(engine.engine)!;
      let attempts = 0;
      const answer = await limiterFor(engine.engine)(() => withRetry(() => { attempts++; return withTimeout(caller(spec.q), timeoutMs); }));
      // An engine that returns nothing did not answer. Count it as a failed
      // call (excluded from scoring), never as a measured "brand not found".
      if (!String(answer.text || '').trim() && !answer.citedUrls.length) {
        throw new Error(`${engine.engine} returned an empty answer`);
      }
      const d = detect(answer, args.brand, args.competitors);
      done++; args.onProgress?.(done, total);
      return {
        ...base,
        brandPresent: d.brandPresent,
        prominence: d.prominence,
        citedUrls: answer.citedUrls,
        brandCited: d.brandCited,
        competitorsNamed: d.competitorsNamed,
        competitorResults: d.competitorResults,
        answerExcerpt: (answer.text || '').slice(0, EXCERPT_CHARS),
        attempts,
        ok: true,
        ms: Date.now() - start,
      };
    } catch (err: any) {
      done++; args.onProgress?.(done, total);
      return {
        ...base,
        brandPresent: false, prominence: 0, citedUrls: [], brandCited: false,
        competitorsNamed: [], competitorResults: [], answerExcerpt: '',
        ok: false, error: err?.message || String(err), ms: Date.now() - start,
      };
    }
  });

  return observations;
}

// ── Aggregation: turn observations into real report fields ─────────────────

const STAGES = ['unaware', 'aware', 'compare', 'consider', 'decide'];

// VISIBILITY value: how much real, retrievable presence an observation proves.
// This drives every consistency-critical metric (per-engine, per-stage,
// per-persona). Parametric engines do not retrieve the live site, so a
// parametric mention is brand RECALL, not visibility, and counts only a little.
// Retrieval: a real citation counts full; a name-drop without a citation counts
// little (it is the engine knowing the name, not finding the page).
//
// Parametric weight is env-tunable. Default 0.12 lands a famous-brand parametric
// engine (Claude/ChatGPT recalling the brand) around 12-18 on the visibility
// axis: low, because recall is not retrieval, but not zero. Raise
// AXO_VIS_PARAMETRIC_WEIGHT toward 0.25 if you want recall to count for more.
const VIS_PARAMETRIC_WEIGHT = (() => {
  const v = Number(process.env.AXO_VIS_PARAMETRIC_WEIGHT);
  return Number.isFinite(v) && v >= 0 && v <= 1 ? v : 0.12;
})();
const VIS_NAMED_NOT_CITED = (() => {
  const v = Number(process.env.AXO_VIS_NAMED_NOT_CITED);
  return Number.isFinite(v) && v >= 0 && v <= 1 ? v : 0.2;
})();

function visibilityValue(o: PresenceObservation): number {
  if (!o.ok) return 0;
  if (o.mode === 'retrieval') {
    if (o.brandCited) return 1;
    return o.brandPresent ? VIS_NAMED_NOT_CITED : 0; // named but not cited = weak signal
  }
  // parametric: recall, not visibility. Small contribution, prominence-scaled.
  return o.brandPresent ? VIS_PARAMETRIC_WEIGHT * (o.prominence / 3 + 0.5) : 0;
}

// RECALL value: parametric brand salience, used ONLY for brandAwarenessScore.
// This is the "fame" axis we deliberately keep separate from visibility.
function recallValue(o: PresenceObservation): number {
  if (!o.ok) return 0;
  return o.prominence / 3; // 0, .33, .66, 1
}

function rate(obs: PresenceObservation[]): number {
  const ok = obs.filter(o => o.ok);
  if (!ok.length) return 0;
  return Math.round((ok.reduce((s, o) => s + visibilityValue(o), 0) / ok.length) * 100);
}

function recallRate(obs: PresenceObservation[]): number {
  const ok = obs.filter(o => o.ok);
  if (!ok.length) return 0;
  return Math.round((ok.reduce((s, o) => s + recallValue(o), 0) / ok.length) * 100);
}

// ── Headline: AI VISIBILITY, gated by crawl reality ───────────────────────
// The product measures whether AI can FIND, RETRIEVE, and CITE the brand's
// real published content. That is fundamentally different from whether a model
// happens to "know" the brand name from training (fame). The old headline
// blended the two and let fame float thin sites into the 60s. The new headline
// is built from three MEASURED signals, all grounded in reality:
//
//   1. liveCitationRate   — % of retrieval-engine answers that actually CITE a
//                           brand URL. This is the single truest signal: it
//                           means a live engine pulled the brand's own page.
//   2. vocabularyCoverage — % of the six canonical buyer terms the crawled
//                           corpus actually covers (a real crawl property).
//   3. corpusHealth       — deterministicScore: page depth, AEO signal density,
//                           schema. Carries the page-count ceiling.
//
// Parametric brand salience is REMOVED from the headline entirely and reported
// separately as brandAwarenessScore. A site AI cannot retrieve cannot score
// high, no matter how famous the brand is.
//
// Hard gates so fame can never rescue an invisible site:
//   - If the corpus has ~no vocabulary AND ~no live citations, the site is
//     effectively invisible to AI → headline capped very low.
//   - The deterministic page-count ceiling still applies.
//
// Weights are tunable via env without code changes.
const VIS_W_CITATION = env_num('AXO_VIS_W_CITATION', 0.55);
const VIS_W_VOCAB    = env_num('AXO_VIS_W_VOCAB', 0.30);
const VIS_W_CORPUS   = env_num('AXO_VIS_W_CORPUS', 0.15);

function env_num(key: string, dflt: number): number {
  const v = Number(process.env[key]);
  return Number.isFinite(v) && v >= 0 ? v : dflt;
}

export function computeVisibility(args: {
  liveCitationRate: number;   // 0..100  (retrievalCoverage: brand actually cited)
  vocabularyCoverage: number; // 0..100  (mean canonical-term coverage)
  corpusHealth: number;       // 0..100  (deterministicScore)
  retrievalRan: boolean;      // did any retrieval engine run at all
}): number {
  const { liveCitationRate, vocabularyCoverage, corpusHealth, retrievalRan } = args;

  // Weighted blend of the three real signals.
  const wSum = VIS_W_CITATION + VIS_W_VOCAB + VIS_W_CORPUS || 1;
  let score =
    (VIS_W_CITATION * liveCitationRate +
     VIS_W_VOCAB * vocabularyCoverage +
     VIS_W_CORPUS * corpusHealth) / wSum;

  // Invisibility gate: a site with essentially no buyer vocabulary AND
  // essentially no live citations is invisible to AI. Cap it hard so brand
  // fame (which is NOT in this score) cannot be inferred to rescue it.
  if (vocabularyCoverage <= 5 && liveCitationRate < 15) {
    score = Math.min(score, 18);
  } else if (vocabularyCoverage <= 15 && liveCitationRate < 25) {
    // weak-but-not-dead corpus: keep it clearly in failing territory
    score = Math.min(score, 40);
  }

  // Corpus-health ceiling already bakes in the page-count cap from
  // deterministicScore; never let the headline exceed it by much.
  score = Math.min(score, corpusHealth + 12);

  // If no retrieval engine ran, we cannot claim visibility at all; fall back to
  // corpus signals only and flag low confidence by capping.
  if (!retrievalRan) score = Math.min(score, Math.round(0.6 * corpusHealth + 0.4 * vocabularyCoverage));

  return Math.max(5, Math.min(100, Math.round(score)));
}

// ── Engine health ─────────────────────────────────────────────────────────
// An engine whose calls mostly failed (bad key, retired endpoint, quota) is
// NOT scored at all: its few surviving observations are dropped from every
// aggregate, and the report shows it as "not scored" with the reason. This is
// what stops one broken API from printing a 0/100 and dragging the headline,
// stage, persona, and citation numbers down with it.
export type EngineStatus = {
  engine: string;
  attempted: number;
  succeeded: number;
  failed: number;
  scored: boolean;
  error?: string;     // first error seen, for the report and the logs
};

const ENGINE_MIN_SUCCESS = env_num('AXO_ENGINE_MIN_SUCCESS', 0.5);

export function engineHealth(observations: PresenceObservation[]): {
  status: Record<string, EngineStatus>; scored: Set<string>;
} {
  const status: Record<string, EngineStatus> = {};
  for (const o of observations) {
    const st = status[o.engine] || (status[o.engine] = {
      engine: o.engine, attempted: 0, succeeded: 0, failed: 0, scored: false,
    });
    st.attempted++;
    if (o.ok) st.succeeded++;
    else { st.failed++; if (!st.error && o.error) st.error = String(o.error).slice(0, 240); }
  }
  const scored = new Set<string>();
  for (const st of Object.values(status)) {
    st.scored = st.attempted > 0 && st.succeeded / st.attempted >= ENGINE_MIN_SUCCESS;
    if (st.scored) scored.add(st.engine);
    else console.warn(`[presence] engine ${st.engine} NOT scored: ${st.succeeded}/${st.attempted} calls succeeded. First error: ${st.error || 'n/a'}`);
  }
  return { status, scored };
}

// Observations that count: successful calls from engines that are scored.
export function scoredObservations(observations: PresenceObservation[]): PresenceObservation[] {
  const { scored } = engineHealth(observations);
  return observations.filter(o => o.ok && scored.has(o.engine));
}

export type PresenceReportFields = {
  engineStatus: Record<string, EngineStatus>; // per-engine call health
  enginesUnscored: string[];        // engines excluded because their calls failed
  // headline + per-engine (real)
  aeoPresenceScore: number;         // = aiVisibilityScore (kept for backcompat)
  aiVisibilityScore: number;        // headline: can AI find/retrieve/cite you
  brandAwarenessScore: number;      // brand recall/prominence across all engines, reported separately from citation
  liveCitationRate: number;         // % retrieval answers that cite a brand URL
  vocabularyCoveragePct: number;    // mean canonical-term coverage (crawl)
  corpusHealthScore: number;        // deterministicScore (page depth/signal/schema)
  knowledgeScore: number;           // alias of brandAwarenessScore
  citationScore: number;            // retrieval engines only (mention-weighted)
  byEngine: Record<string, number>;
  engineModes: Record<string, EngineMode>;
  enginesUsed: string[];
  // stage presence (real) — replaces the fabricated 23/43/23/38/60
  stagePresence: Record<string, number>;
  // per-persona (real) — replaces the fabricated 82/54/22/10
  personaScores: Array<{ persona: string; score: number; queries: number }>;
  // per-persona × per-stage (real) — drives each persona's weakest stage
  personaStage: Array<{ persona: string; byStage: Record<string, number> }>;
  // per-persona × per-engine matrix (real) — replaces the 16 copied cells
  engineByPersona: Array<{ persona: string; byEngine: Record<string, number> }>;
  // real citation counts per URL — replaces 8/7/6/5/4 ordinals
  citationCounts: Array<{ url: string; citations: number }>;
  // competitive share of voice (real) — replaces fabricated competitor scores
  competitorShareOfVoice: Array<{ name: string; mentions: number; sharePct: number }>;
  // coverage / audit
  totalObservations: number;
  brandCitedCount: number;       // retrieval-engine citations of the brand
  retrievalCoverage: number;     // % of retrieval observations where brand cited
  measuredAt: string;
};

export function buildPresenceReportFields(
  observations: PresenceObservation[],
  brandDomain: string,
  summary?: Summary
): PresenceReportFields {
  const health = engineHealth(observations);
  const ok = observations.filter(o => o.ok && health.scored.has(o.engine));
  const engines = Array.from(new Set(ok.map(o => o.engine)));
  const enginesUnscored = Object.values(health.status).filter(st => !st.scored).map(st => st.engine);

  const byEngine: Record<string, number> = {};
  const engineModes: Record<string, EngineMode> = {};
  for (const e of engines) {
    byEngine[e] = rate(ok.filter(o => o.engine === e));
    engineModes[e] = ok.find(o => o.engine === e)?.mode || 'parametric';
  }

  const stagePresence: Record<string, number> = {};
  for (const s of STAGES) stagePresence[s] = rate(ok.filter(o => o.stage === s));

  const personas = Array.from(new Set(ok.map(o => o.persona).filter(Boolean)));
  const personaScores = personas.map(p => {
    const po = ok.filter(o => o.persona === p);
    return { persona: p, score: rate(po), queries: new Set(po.map(o => o.queryId)).size };
  }).sort((a, b) => b.score - a.score);

  const personaStage = personas.map(p => {
    const bs: Record<string, number> = {};
    for (const st of STAGES) {
      const po = ok.filter(o => o.persona === p && o.stage === st);
      if (po.length) bs[st] = rate(po);
    }
    return { persona: p, byStage: bs };
  });

  const engineByPersona = personas.map(p => {
    const be: Record<string, number> = {};
    for (const e of engines) be[e] = rate(ok.filter(o => o.persona === p && o.engine === e));
    return { persona: p, byEngine: be };
  });

  // real citation counts: how many retrieval observations cited each brand URL
  const urlCounts = new Map<string, number>();
  const brandRoot = brandDomain.split('.')[0];
  for (const o of ok) {
    for (const u of o.citedUrls) {
      const h = hostOf(u);
      if (h === brandDomain || h.endsWith('.' + brandDomain) || h.includes(brandRoot)) {
        const key = u.split('#')[0].split('?')[0];
        urlCounts.set(key, (urlCounts.get(key) || 0) + 1);
      }
    }
  }
  const citationCounts = Array.from(urlCounts.entries())
    .map(([url, citations]) => ({ url, citations }))
    .sort((a, b) => b.citations - a.citations)
    .slice(0, 12);

  // competitive share of voice from real mentions across all observations
  const compCounts = new Map<string, number>();
  for (const o of ok) for (const c of o.competitorsNamed) compCounts.set(c, (compCounts.get(c) || 0) + 1);
  const totalMentions = Array.from(compCounts.values()).reduce((a, b) => a + b, 0) || 1;
  const competitorShareOfVoice = Array.from(compCounts.entries())
    .map(([name, mentions]) => ({ name, mentions, sharePct: Math.round((mentions / totalMentions) * 100) }))
    .sort((a, b) => b.mentions - a.mentions);

  const retrievalObs = ok.filter(o => o.mode === 'retrieval');
  const brandCitedCount = retrievalObs.filter(o => o.brandCited).length;
  const retrievalCoverage = retrievalObs.length
    ? Math.round((brandCitedCount / retrievalObs.length) * 100) : 0;

  // Real corpus signals (only if the crawl summary is supplied).
  const vocabularyCoveragePct = summary ? vocabularyHeadline(summary) : 0;
  const corpusHealthScore = summary ? deterministicScore(summary) : 0;

  // Headline = AI VISIBILITY, gated by crawl reality. Fame (parametric) is NOT
  // part of it. liveCitationRate is the truest signal of real retrievability.
  const liveCitationRate = retrievalCoverage;
  const aiVisibilityScore = computeVisibility({
    liveCitationRate,
    vocabularyCoverage: vocabularyCoveragePct,
    corpusHealth: corpusHealthScore,
    retrievalRan: retrievalObs.length > 0,
  });

  // Brand awareness = brand recall/prominence across ALL engines, its own number
  // so the story can be: "AI knows your name (X) but cannot retrieve your site (Y)."
  // Previously this was parametric-only; as of July 2026 every engine in the
  // default panel does live retrieval, so restricting to parametric observations
  // would always read zero. recallValue() only reads prominence, never citation,
  // so this stays a distinct axis from aiVisibilityScore even computed across all
  // observations — an engine can name-drop the brand with zero live citation.
  const brandAwarenessScore = ok.length ? recallRate(ok) : 0;

  const knowledgeScore = brandAwarenessScore;            // alias
  const citationScore = retrievalObs.length ? rate(retrievalObs) : 0; // visibility of retrieval engines
  const aeoPresenceScore = aiVisibilityScore;            // backcompat alias

  return {
    engineStatus: health.status,
    enginesUnscored,
    aeoPresenceScore,
    aiVisibilityScore,
    brandAwarenessScore,
    liveCitationRate,
    vocabularyCoveragePct,
    corpusHealthScore,
    knowledgeScore,
    citationScore,
    byEngine,
    engineModes,
    enginesUsed: engines,
    stagePresence,
    personaScores,
    personaStage,
    engineByPersona,
    citationCounts,
    competitorShareOfVoice,
    totalObservations: ok.length,
    brandCitedCount,
    retrievalCoverage,
    measuredAt: new Date().toISOString(),
  };
}

// ── Deterministic corpus analysis (real, from crawl — not from score) ──────
// Vocabulary coverage and content-format mix are NOT measured by querying
// engines; they are real properties of the crawled corpus. Computed here so
// the renderer stops deriving them from the AXO score.

const VOCAB_LABELS: Record<string, string> = {
  faq_schema:         'FAQ / direct-answer',
  proof_language:     'Proof language',
  comparison_language:'Comparison language',
  ai_language:        'Explanatory / how-to language',
  decision_language:  'Decision / CTA language',
  heading_structure:  'Heading structure',
};

export function computeVocabularyCoverage(summary: Summary): Array<{ term: string; signal: string; coveragePct: number }> {
  const denom = Math.max(1, summary.pagesFetched);
  return Object.keys(VOCAB_LABELS).map(sig => ({
    term: VOCAB_LABELS[sig],
    signal: sig,
    // real coverage = fraction of crawled pages carrying this signal
    coveragePct: Math.round(((summary.topSignals[sig] || 0) / denom) * 100),
  })).sort((a, b) => b.coveragePct - a.coveragePct);
}

export function vocabularyHeadline(summary: Summary): number {
  // honest single number: mean coverage across the six canonical terms
  const terms = computeVocabularyCoverage(summary);
  if (!terms.length) return 0;
  return Math.round(terms.reduce((s, t) => s + t.coveragePct, 0) / terms.length);
}

export function computeContentFormatMix(summary: Summary): Array<{ format: string; pct: number; count: number }> {
  // real distribution from the crawler's contentType classification + signals
  const total = Math.max(1, summary.pagesFetched);
  const td = summary.typeDistribution || {};
  const sig = summary.topSignals || {};
  const buckets: Record<string, number> = {
    'Explainer / guide':  (sig.ai_language || 0),
    'Case study / proof': (sig.proof_language || 0),
    'Comparison':         (sig.comparison_language || 0),
    'Conversion':         (td.conversion || 0),
    'FAQ / structured':   (sig.faq_schema || 0),
  };
  return Object.entries(buckets)
    .map(([format, count]) => ({ format, count, pct: Math.round((count / total) * 100) }))
    .sort((a, b) => b.pct - a.pct);
}
