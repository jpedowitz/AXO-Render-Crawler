// ─────────────────────────────────────────────────────────────────────────
// perplexity.ts — single Perplexity caller for the whole engine.
// ─────────────────────────────────────────────────────────────────────────
// Perplexity retired the Sonar chat-completions API (POST /chat/completions)
// on 27 Sep 2026. Every AXO run after that date got an error body back, the
// old code read `choices[0].message.content` as '' and scored it as
// "searched and found nothing" → Perplexity 0/100 on every report.
//
// This module calls the successor Agent API (POST /v1/agent) and, critically,
// THROWS on any non-answer (HTTP error, error body, empty text). A thrown
// error marks the observation ok:false, which presence.ts excludes from
// scoring instead of counting it as a zero.
//
// Request/response shape per docs.perplexity.ai/docs/agent-api/migrate-from-sonar
//   request : { effort, instructions, input, max_output_tokens, tools }
//   response: output_text (answer) + output[] items; sources arrive in an
//             item of type "search_results" ({ results: [{ id, url, title }] })
// ─────────────────────────────────────────────────────────────────────────

import { config } from './config.js';

const ENDPOINT = process.env.PERPLEXITY_ENDPOINT || 'https://api.perplexity.ai/v1/agent';
// 'fast' is Perplexity's documented replacement for the old `sonar` model.
const EFFORT = process.env.PERPLEXITY_EFFORT || 'fast';

export type PerplexityAnswer = { text: string; citedUrls: string[] };

export async function perplexityAsk(args: {
  input: string;
  instructions?: string;
  maxOutputTokens?: number;
  webSearch?: boolean;   // default true: AXO measures live retrieval
}): Promise<PerplexityAnswer> {
  const body: Record<string, unknown> = {
    effort: EFFORT,
    input: args.input,
    max_output_tokens: args.maxOutputTokens ?? 800,
  };
  if (args.instructions) body.instructions = args.instructions;
  if (args.webSearch !== false) body.tools = [{ type: 'web_search' }];

  const resp = await fetch(ENDPOINT, {
    method: 'POST',
    headers: { Authorization: `Bearer ${config.perplexityApiKey}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  let json: any = null;
  try { json = await resp.json(); } catch { /* non-JSON error page */ }

  if (!resp.ok || !json || json.error) {
    const msg = json?.error?.message || json?.error || json?.detail || `HTTP ${resp.status}`;
    throw new Error(`Perplexity API error: ${typeof msg === 'string' ? msg : JSON.stringify(msg)}`.slice(0, 300));
  }
  if (json.status && ['failed', 'cancelled', 'incomplete'].includes(String(json.status))) {
    throw new Error(`Perplexity run ${json.status}: ${json.error?.message || json.incomplete_details?.reason || ''}`.trim());
  }

  const output: any[] = Array.isArray(json.output) ? json.output : [];

  // Answer text: convenience field first, else assemble from message items.
  let text: string = typeof json.output_text === 'string' ? json.output_text : '';
  if (!text) {
    text = output
      .filter(it => it?.type === 'message')
      .flatMap(it => Array.isArray(it.content) ? it.content : [])
      .map((c: any) => (c?.type === 'output_text' || c?.type === 'text') ? String(c.text || '') : '')
      .join('\n')
      .trim();
  }

  // Sources: search_results items, plus any url_citation annotations.
  const urls = new Set<string>();
  for (const it of output) {
    if (it?.type === 'search_results' && Array.isArray(it.results)) {
      for (const r of it.results) if (r?.url) urls.add(String(r.url));
    }
    if (it?.type === 'message' && Array.isArray(it.content)) {
      for (const c of it.content) {
        for (const a of (Array.isArray(c?.annotations) ? c.annotations : [])) {
          if (a?.url) urls.add(String(a.url));
        }
      }
    }
  }
  // Legacy top-level fields, in case a gateway in front of us still sends them.
  for (const u of (Array.isArray(json.citations) ? json.citations : [])) if (u) urls.add(String(u));
  for (const r of (Array.isArray(json.search_results) ? json.search_results : [])) if (r?.url) urls.add(String(r.url));

  if (!text.trim()) {
    // An empty answer is a failed call, never a measured zero.
    throw new Error('Perplexity returned an empty answer');
  }
  return { text, citedUrls: [...urls] };
}
