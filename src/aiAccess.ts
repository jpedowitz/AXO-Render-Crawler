/**
 * AI crawler access: what a site's robots.txt tells each AI company's crawlers.
 * Answer bots fetch pages when someone asks an AI a question; training bots collect pages
 * to train models. Blocking answer bots keeps a site out of AI answers; blocking only
 * training bots does not.
 */
export type BotVerdict = 'blocked' | 'allowed' | 'default';
export interface AiBot { bot: string; owner: string; purpose: 'answer' | 'training'; verdict: BotVerdict }
export interface AiAccess {
  checkedAt: string;
  robotsStatus: number | null;
  /** readable: robots.txt was read. unreadable: the site refused or had none. */
  robots: 'readable' | 'missing' | 'unreadable';
  blocksAllBots: boolean;
  bots: AiBot[];
  blockedAnswerBots: string[];
  blockedTrainingBots: string[];
  contentSignal: string | null;
}

const BOTS: Omit<AiBot, 'verdict'>[] = [
  { bot: 'OAI-SearchBot', owner: 'OpenAI', purpose: 'answer' },
  { bot: 'ChatGPT-User', owner: 'OpenAI', purpose: 'answer' },
  { bot: 'GPTBot', owner: 'OpenAI', purpose: 'training' },
  { bot: 'Claude-SearchBot', owner: 'Anthropic', purpose: 'answer' },
  { bot: 'Claude-User', owner: 'Anthropic', purpose: 'answer' },
  { bot: 'ClaudeBot', owner: 'Anthropic', purpose: 'training' },
  { bot: 'PerplexityBot', owner: 'Perplexity', purpose: 'answer' },
  { bot: 'Perplexity-User', owner: 'Perplexity', purpose: 'answer' },
  { bot: 'Google-Extended', owner: 'Google', purpose: 'training' },
  { bot: 'Applebot-Extended', owner: 'Apple', purpose: 'training' },
  { bot: 'CCBot', owner: 'Common Crawl', purpose: 'training' },
  { bot: 'meta-externalagent', owner: 'Meta', purpose: 'training' },
  { bot: 'Bytespider', owner: 'ByteDance', purpose: 'training' },
];

type Group = { agents: string[]; disallow: string[]; allow: string[] };

export function parseRobots(txt: string): Group[] {
  const groups: Group[] = [];
  let cur: Group | null = null;
  let lastWasAgent = false;
  for (const raw of txt.split(/\r?\n/)) {
    const line = raw.split('#', 1)[0].trim();
    const i = line.indexOf(':');
    if (i < 0) continue;
    const key = line.slice(0, i).trim().toLowerCase();
    const value = line.slice(i + 1).trim();
    if (key === 'user-agent') {
      if (!lastWasAgent || !cur) { cur = { agents: [], disallow: [], allow: [] }; groups.push(cur); }
      cur.agents.push(value.toLowerCase());
      lastWasAgent = true;
    } else {
      lastWasAgent = false;
      if (!cur) continue;
      if (key === 'disallow') cur.disallow.push(value);
      else if (key === 'allow') cur.allow.push(value);
    }
  }
  return groups;
}

/** Whether robots.txt shuts a bot out of the whole site. A bot with its own group follows only that group. */
export function verdictFor(groups: Group[], bot: string): { verdict: BotVerdict; named: boolean } {
  const own = groups.filter(g => g.agents.includes(bot.toLowerCase()));
  const use = own.length ? own : groups.filter(g => g.agents.includes('*'));
  const disallowRoot = use.some(g => g.disallow.includes('/'));
  const allowRoot = use.some(g => g.allow.some(a => a === '/' || a === '/*'));
  if (disallowRoot && !allowRoot) return { verdict: 'blocked', named: own.length > 0 };
  return { verdict: own.length ? 'allowed' : 'default', named: own.length > 0 };
}

export function aiAccessFromRobots(txt: string | null, status: number | null): AiAccess {
  const base = { checkedAt: new Date().toISOString(), robotsStatus: status, contentSignal: null as string | null };
  if (txt == null || !/user-agent/i.test(txt)) {
    const robots = status === 404 ? 'missing' : 'unreadable';
    // No robots.txt means no rules: every bot may crawl. An unreadable one tells us nothing.
    const verdict: BotVerdict = 'default';
    const bots = BOTS.map(b => ({ ...b, verdict }));
    return { ...base, robots, blocksAllBots: false, bots, blockedAnswerBots: [], blockedTrainingBots: [] };
  }
  const groups = parseRobots(txt);
  const bots = BOTS.map(b => ({ ...b, verdict: verdictFor(groups, b.bot).verdict }));
  const signal = txt.split(/\r?\n/).map(l => l.trim()).find(l => /^content-signal\s*:/i.test(l)) ?? null;
  return {
    ...base,
    robots: 'readable',
    blocksAllBots: verdictFor(groups, 'axo-any-bot').verdict === 'blocked',
    bots,
    blockedAnswerBots: bots.filter(b => b.purpose === 'answer' && b.verdict === 'blocked').map(b => b.bot),
    blockedTrainingBots: bots.filter(b => b.purpose === 'training' && b.verdict === 'blocked').map(b => b.bot),
    contentSignal: signal ? signal.replace(/^content-signal\s*:\s*/i, '') : null,
  };
}

/** Reads https://domain/robots.txt (then www.) and reports AI crawler access. Never throws. */
export async function checkAiAccess(domain: string): Promise<AiAccess> {
  let lastStatus: number | null = null;
  for (const host of [domain, `www.${domain.replace(/^www\./, '')}`]) {
    try {
      const res = await fetch(`https://${host}/robots.txt`, {
        headers: { 'User-Agent': 'AXO-robots-check/1.0', Accept: 'text/plain' },
        redirect: 'follow',
        signal: AbortSignal.timeout(15000),
      });
      lastStatus = res.status;
      if (res.ok) {
        const txt = (await res.text()).slice(0, 500_000);
        if (/user-agent/i.test(txt)) return aiAccessFromRobots(txt, res.status);
      }
    } catch { /* try the next host */ }
  }
  return aiAccessFromRobots(null, lastStatus);
}
