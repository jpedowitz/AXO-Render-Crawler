// ─────────────────────────────────────────────────────────────────────────
// hubspot.ts — write each finished AXO job back to the HubSpot company.
// ─────────────────────────────────────────────────────────────────────────
// Before this, only the n8n WF03 path wrote tpg_axo_job_id / tpg_axo_score.
// Runs started from the report page (which calls axo-api directly) never
// reached HubSpot, so the TPG company record kept a May job id and the
// dashboard + AEO Collector re-read stale May scores every day.
//
// Requires env HUBSPOT_PRIVATE_APP_TOKEN on the axo-worker service
// (scopes: crm.objects.companies.read + crm.objects.companies.write).
// Updates an EXISTING company matched by domain; never creates one.
// ─────────────────────────────────────────────────────────────────────────

const TOKEN = process.env.HUBSPOT_PRIVATE_APP_TOKEN || '';
const API = 'https://api.hubapi.com';

function bareDomain(d: string): string {
  return String(d || '').toLowerCase().replace(/^https?:\/\//, '').replace(/^www\./, '').split('/')[0];
}

export async function writeAxoResultToHubSpot(args: {
  domain: string; jobId: string; score: number | null;
}): Promise<string> {
  if (!TOKEN) return 'skipped: HUBSPOT_PRIVATE_APP_TOKEN not set';
  const domain = bareDomain(args.domain);
  const headers = { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' };

  const search = await fetch(`${API}/crm/v3/objects/companies/search`, {
    method: 'POST', headers,
    body: JSON.stringify({
      filterGroups: [
        { filters: [{ propertyName: 'domain', operator: 'EQ', value: domain }] },
        { filters: [{ propertyName: 'domain', operator: 'EQ', value: `www.${domain}` }] },
      ],
      properties: ['domain', 'name'],
      sorts: [{ propertyName: 'hs_lastmodifieddate', direction: 'DESCENDING' }],
      limit: 5,
    }),
  });
  if (!search.ok) throw new Error(`company search HTTP ${search.status}: ${(await search.text()).slice(0, 200)}`);
  const found: any = await search.json();
  const company = (found.results || [])[0];
  if (!company) return `no HubSpot company with domain ${domain}; nothing updated`;

  const properties: Record<string, string> = {
    tpg_axo_job_id: args.jobId,
    tpg_axo_status: 'complete',
  };
  if (args.score != null && Number.isFinite(Number(args.score))) properties.tpg_axo_score = String(Math.round(Number(args.score)));

  const patch = await fetch(`${API}/crm/v3/objects/companies/${company.id}`, {
    method: 'PATCH', headers, body: JSON.stringify({ properties }),
  });
  if (!patch.ok) throw new Error(`company update HTTP ${patch.status}: ${(await patch.text()).slice(0, 200)}`);
  return `updated company ${company.id} (${domain}) → job ${args.jobId}, score ${properties.tpg_axo_score ?? 'n/a'}`;
}
