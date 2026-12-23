// API key check for axo-api. Callers send `x-axo-key: <key>` (or `Authorization: Bearer <key>`).
// AXO_API_KEYS holds one or more comma-separated keys, for example one for AXO Intelligence and
// one for the n8n bridge, so each can be rotated on its own. /health stays open for Render.
// While AXO_API_KEYS is unset the API stays open and logs a warning, so deploying this change
// does not break n8n before it sends a key.
import { timingSafeEqual } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';

const keys = () => String(process.env.AXO_API_KEYS || '').split(',').map(k => k.trim()).filter(Boolean);

function presented(req: FastifyRequest): string {
  const h = req.headers['x-axo-key'];
  if (typeof h === 'string' && h) return h;
  const auth = req.headers.authorization || '';
  return auth.toLowerCase().startsWith('bearer ') ? auth.slice(7).trim() : '';
}

function matches(given: string, allowed: string[]): boolean {
  const a = Buffer.from(given);
  return allowed.some(k => { const b = Buffer.from(k); return a.length === b.length && timingSafeEqual(a, b); });
}

export function requireApiKey(app: FastifyInstance) {
  if (!keys().length) app.log.warn('AXO_API_KEYS is not set: axo-api accepts unauthenticated requests');
  app.addHook('onRequest', async (req, reply) => {
    if (req.method === 'OPTIONS' || req.url === '/health' || req.url.startsWith('/health?')) return;
    const allowed = keys();
    if (!allowed.length) return;
    if (!matches(presented(req), allowed)) return reply.code(401).send({ success: false, error: 'Missing or invalid API key' });
  });
}
