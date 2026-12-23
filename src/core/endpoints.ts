import { resetCircuit } from "./circuit.ts";
import { encryptSecret, generateSigningSecret } from "./crypto.ts";
import { getPool } from "./db.ts";
import { notFound } from "./errors.ts";
import type { CreateEndpointInput, UpdateEndpointInput } from "./schemas.ts";

export interface Endpoint {
  id: string;
  url: string;
  description: string | null;
  event_types: string[];
  status: "active" | "disabled";
  created_at: Date;
  updated_at: Date;
}

const COLUMNS = "id, url, description, event_types, status, created_at, updated_at";

export async function createEndpoint(
  appId: string,
  input: CreateEndpointInput,
): Promise<{ endpoint: Endpoint; secret: string }> {
  const secret = generateSigningSecret();
  const { rows } = await getPool().query<Endpoint>(
    `INSERT INTO endpoints (app_id, url, description, event_types, secret_enc)
     VALUES ($1, $2, $3, $4, $5) RETURNING ${COLUMNS}`,
    [appId, input.url, input.description ?? null, dedupe(input.event_types), encryptSecret(secret)],
  );
  return { endpoint: rows[0]!, secret };
}

export async function listEndpoints(appId: string): Promise<Endpoint[]> {
  const { rows } = await getPool().query<Endpoint>(
    `SELECT ${COLUMNS} FROM endpoints WHERE app_id = $1 ORDER BY created_at DESC`,
    [appId],
  );
  return rows;
}

export async function getEndpoint(appId: string, id: string): Promise<Endpoint> {
  const { rows } = await getPool().query<Endpoint>(
    `SELECT ${COLUMNS} FROM endpoints WHERE app_id = $1 AND id = $2`,
    [appId, id],
  );
  if (!rows[0]) throw notFound("Endpoint");
  return rows[0];
}

export async function updateEndpoint(
  appId: string,
  id: string,
  input: UpdateEndpointInput,
): Promise<Endpoint> {
  const { rows } = await getPool().query<Endpoint>(
    `UPDATE endpoints SET
       url         = COALESCE($3, url),
       event_types = COALESCE($4, event_types),
       description = CASE WHEN $5 THEN $6 ELSE description END,
       status      = COALESCE($7, status),
       updated_at  = now()
     WHERE app_id = $1 AND id = $2
     RETURNING ${COLUMNS}`,
    [
      appId,
      id,
      input.url ?? null,
      input.event_types ? dedupe(input.event_types) : null,
      input.description !== undefined,
      input.description ?? null,
      input.status ?? null,
    ],
  );
  if (!rows[0]) throw notFound("Endpoint");
  // A re-enabled endpoint or a new URL starts with a clean failure history (circuit closed).
  if (input.status === "active" || input.url) await resetCircuit(id);
  return rows[0];
}

export async function deleteEndpoint(appId: string, id: string): Promise<void> {
  const { rowCount } = await getPool().query(
    `DELETE FROM endpoints WHERE app_id = $1 AND id = $2`,
    [appId, id],
  );
  if (!rowCount) throw notFound("Endpoint");
}

export async function rotateSecret(appId: string, id: string): Promise<string> {
  const secret = generateSigningSecret();
  const { rowCount } = await getPool().query(
    `UPDATE endpoints SET secret_enc = $3, updated_at = now() WHERE app_id = $1 AND id = $2`,
    [appId, id, encryptSecret(secret)],
  );
  if (!rowCount) throw notFound("Endpoint");
  return secret;
}

function dedupe(types: string[]): string[] {
  return types.includes("*") ? ["*"] : [...new Set(types)];
}
