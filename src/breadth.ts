/**
 * Content breadth, measured on every page a run read (not the sample the AI summary sees).
 *
 * Breadth answers "how much of what buyers ask does this site answer": for each buyer question the run
 * measured, is there a page that answers it, and are there several (depth)? It rises as a site publishes
 * pages that answer more buyer questions. The same page index checks AI-written content gaps, so a report
 * never recommends writing a page the site already has.
 */
import type { CrawledPage } from './crawler.js';

const STOP = new Set((
  'a an the and or but if of to in on at by for with from as into about over under than then that this these those ' +
  'is are was were be been being do does did doing have has had having can could should would will may might must ' +
  'what which who whom whose when where why how whats hows does do i we you they it its our your their my me us them ' +
  'not no nor so too very just more most less least much many some any each every all both few other such own same ' +
  'there here also only out up down off again further once get got make made use used using vs versus between ' +
  // Words gap and question phrasing adds that say nothing about the topic.
  'lack lacking missing limited little need needs content page pages article articles post posts blog guide guides ' +
  'information info detailed dedicated specific clear clearer better best top good great new way ways thing things ' +
  'company companies firm firms provider providers vendor vendors business businesses help helps someone looking ' +
  'should choose pick find recommend recommended know tell explain'
).split(/\s+/));

const KEEP = new Set(['sales', 'analytics', 'business', 'process', 'access', 'success', 'operations']);

function stem(w: string) {
  if (KEEP.has(w)) return w;
  if (w.length > 5 && w.endsWith('ies')) return w.slice(0, -3) + 'y';
  if (w.length > 5 && w.endsWith('sses')) return w.slice(0, -2);
  if (w.length > 4 && w.endsWith('s') && !w.endsWith('ss')) return w.slice(0, -1);
  return w;
}

/** The words of a phrase that carry its topic: lowercased, stemmed, without stop words or the brand's own words. */
export function topicTerms(s: string, brandWords: Set<string> = new Set()): string[] {
  const out: string[] = [];
  for (const raw of String(s).toLowerCase().split(/[^a-z0-9]+/)) {
    if (raw.length < 3 || STOP.has(raw) || brandWords.has(raw)) continue;
    const w = stem(raw);
    if (!STOP.has(w) && !brandWords.has(w) && !out.includes(w)) out.push(w);
  }
  return out;
}

export type PageIndex = {
  pages: { url: string; title: string; excerpt: string; aeo: number; words: number; signals: string[]; titleTerms: Set<string> }[];
  /** term -> indexes of pages whose title or text contains it */
  postings: Map<string, number[]>;
  brandWords: Set<string>;
};

/** Indexes every scorable page once (title and up to 5,000 characters of text). */
export function buildPageIndex(pages: CrawledPage[], brand: string, domain: string): PageIndex {
  // The brand's own words, its domain name and its initials ("TPG" for The Pedowitz Group) are not topics.
  const initials = brand.split(/\s+/).filter(Boolean).map((w) => w[0]).join('').toLowerCase();
  const brandWords = new Set([...topicTerms(`${brand} ${domain.split('.')[0]}`), ...(initials.length >= 2 ? [initials] : [])]);
  const out: PageIndex = { pages: [], postings: new Map(), brandWords };
  for (const p of pages) {
    if (p.classification?.action === 'ignore') continue;
    const i = out.pages.length;
    const titleTerms = new Set(topicTerms(p.title, brandWords));
    out.pages.push({ url: p.url, title: p.title, excerpt: String(p.excerpt || '').slice(0, 200), aeo: p.aeoSignal, words: p.wordCount, signals: p.signals, titleTerms });
    const terms = new Set([...titleTerms, ...topicTerms(`${p.excerpt || ''} ${p.text || ''}`, brandWords)]);
    for (const t of terms) {
      const list = out.postings.get(t);
      if (list) list.push(i); else out.postings.set(t, [i]);
    }
  }
  return out;
}

const MATCH_SHARE = 0.6;
const TITLE_SHARE = 0.35;
const MIN_AEO = 4;

/** How rare a word is across the site: words on nearly every page (menus, "marketing" on a marketing site) weigh almost nothing. */
function weight(index: PageIndex, t: string) {
  const df = index.postings.get(t)?.length ?? 0;
  return Math.log((index.pages.length + 1) / (df + 1));
}

/**
 * Pages that answer a phrase. Words are weighted by rarity. A page answers when it holds at least 60% of the
 * phrase's weight and its title holds at least 35% (the page is about the topic, not passing through it), and
 * it scores 4 or more. Best first: more weight in the title, then overall, then higher score.
 */
export function pagesAnswering(index: PageIndex, phrase: string, ignore: string[] = []): { url: string; title: string }[] {
  const skip = new Set(ignore);
  const terms = topicTerms(phrase, index.brandWords).filter((t) => !skip.has(t));
  const w = new Map(terms.map((t) => [t, weight(index, t)]));
  const total = [...w.values()].reduce((x, y) => x + y, 0);
  if (terms.length < 2 || total <= 0) return [];
  const got = new Map<number, number>();
  for (const t of terms) for (const i of index.postings.get(t) ?? []) got.set(i, (got.get(i) ?? 0) + w.get(t)!);
  const found: { i: number; all: number; title: number }[] = [];
  for (const [i, all] of got) {
    const p = index.pages[i];
    if (all < MATCH_SHARE * total || p.aeo < MIN_AEO) continue;
    const title = terms.reduce((x, t) => x + (p.titleTerms.has(t) ? w.get(t)! : 0), 0);
    if (title < TITLE_SHARE * total) continue;
    found.push({ i, all, title });
  }
  found.sort((a, b) => b.title - a.title || b.all - a.all || index.pages[b.i].aeo - index.pages[a.i].aeo);
  return found.map((f) => ({ url: index.pages[f.i].url, title: index.pages[f.i].title }));
}

/** A question counts as answered in depth when at least this many pages answer it. */
export const DEPTH_PAGES = 3;

export type ContentBreadth = {
  /** 0-100: 60% the share of buyer questions a page answers, 40% the share answered by 3 or more pages. */
  score: number;
  questions: number;
  answered: number;
  deep: number;
  pagesIndexed: number;
  topics: { topic: string; pages: number }[];
  byQuestion: { id: string; stage: string; q: string; pages: number; best: string | null; top: { url: string; title: string }[] }[];
};

/** Breadth over the run's buyer questions, plus the site's largest topic groups by page title. */
export function measureBreadth(index: PageIndex, specs: { id: string; stage: string; q: string; persona?: string; branded?: boolean }[]): ContentBreadth | null {
  // Questions that name the brand relate to every page the brand publishes, so breadth counts the open ones;
  // the audience a question is written for ("for a VP of Marketing") is not its topic.
  const open = specs.filter((s) => s.branded === false);
  const pool = (open.length ? open : specs).map((s) => ({ ...s, ignore: topicTerms(s.persona || '', index.brandWords) }));
  const usable = pool.filter((s) => topicTerms(s.q, index.brandWords).filter((t) => !s.ignore.includes(t)).length >= 2);
  if (!usable.length || !index.pages.length) return null;
  const byQuestion = usable.map((s) => {
    const found = pagesAnswering(index, s.q, s.ignore);
    return { id: s.id, stage: s.stage, q: s.q, pages: found.length, best: found[0]?.url ?? null, top: found.slice(0, 3) };
  });
  const answered = byQuestion.filter((q) => q.pages >= 1).length;
  const deep = byQuestion.filter((q) => q.pages >= DEPTH_PAGES).length;
  const score = Math.round(100 * (0.6 * answered / usable.length + 0.4 * deep / usable.length));
  return { score, questions: usable.length, answered, deep, pagesIndexed: index.pages.length, topics: topTopics(index), byQuestion };
}

/** What a page lacks among the signals the score counts, plus "short" under 500 visible words. */
export const SIGNALS = ['faq_schema', 'proof_language', 'comparison_language', 'ai_language', 'decision_language', 'heading_structure'] as const;
function lacks(p: { signals: string[]; words: number }): string[] {
  return [...SIGNALS.filter((s) => !p.signals.includes(s)), ...(p.words < 500 ? ['short'] : [])];
}

export type TopicPage = { url: string; title: string; aeo: number; lacks: string[] };
export type SiteTopic = { topic: string; pages: number; best: { url: string; title: string; excerpt: string; aeo: number }; top: { url: string; title: string }[]; weakest: TopicPage[] };

/**
 * The site's topics: two-word title phrases shared by at least minPages pages (a page counts once, under its
 * most common phrase), largest first. Each has its best pages and its weakest (score under 7, lowest first,
 * with what each lacks), so a plan can optimize the pages a topic already has. Built from every page read.
 */
export function siteTopics(index: PageIndex, limit = 40, minPages = 5): SiteTopic[] {
  const df = new Map<string, number>();
  const phrasesOf = (title: string) => {
    const w = topicTerms(title, index.brandWords);
    return [...new Set(w.slice(1).map((x, k) => `${w[k]} ${x}`))];
  };
  const all = index.pages;
  for (const p of all) for (const ph of phrasesOf(p.title)) df.set(ph, (df.get(ph) ?? 0) + 1);
  const ranked = [...df].filter(([, n]) => n >= minPages).sort((a, b) => b[1] - a[1]).map(([ph]) => ph);
  const rank = new Map(ranked.map((ph, k) => [ph, k]));
  const groups = new Map<string, typeof all>();
  for (const p of all) {
    const best = phrasesOf(p.title).filter((ph) => rank.has(ph)).sort((a, b) => rank.get(a)! - rank.get(b)!)[0];
    if (best) { const g = groups.get(best); if (g) g.push(p); else groups.set(best, [p]); }
  }
  return [...groups].filter(([, g]) => g.length >= minPages).sort((a, b) => b[1].length - a[1].length).slice(0, limit)
    .map(([topic, g]) => {
      const sorted = [...g].sort((x, y) => y.aeo - x.aeo || y.excerpt.length - x.excerpt.length);
      const top = sorted[0];
      const weakest = sorted.filter((p) => p.aeo < 7).reverse().slice(0, 10).map((p) => ({ url: p.url, title: p.title, aeo: p.aeo, lacks: lacks(p) }));
      return { topic, pages: g.length, best: { url: top.url, title: top.title, excerpt: top.excerpt, aeo: top.aeo }, top: sorted.slice(0, 8).map((p) => ({ url: p.url, title: p.title })), weakest };
    });
}

function topTopics(index: PageIndex, limit = 15): { topic: string; pages: number }[] {
  return siteTopics(index, limit).map(({ topic, pages }) => ({ topic, pages }));
}

/**
 * Splits AI-written gaps into those no page covers and those a page already covers. The summary model sees
 * a dozen pages, so its gaps are checked against every page before anyone is told to write one.
 */
export function checkGaps(index: PageIndex, gaps: unknown): { open: string[]; covered: { gap: string; url: string; title: string }[] } {
  const open: string[] = [], covered: { gap: string; url: string; title: string }[] = [];
  for (const g of Array.isArray(gaps) ? gaps : []) {
    const gap = String(g ?? '').trim();
    if (!gap) continue;
    const hit = pagesAnswering(index, gap)[0];
    if (hit) covered.push({ gap, url: hit.url, title: hit.title }); else open.push(gap);
  }
  return { open, covered };
}
