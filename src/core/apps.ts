import { generateApiKey, hashApiKey } from "./crypto.ts";
import { getPool } from "./db.ts";
import { ApiError } from "./errors.ts";

export interface AppRecord {
  id: string;
  name: string;
  created_at: Date;
}

/** Creates an app and returns its API key. The key is shown once; only its hash is stored. */
export async function createApp(name: string): Promise<{ app: AppRecord; apiKey: string }> {
  const apiKey = generateApiKey();
  const { rows } = await getPool().query<AppRecord>(
    `INSERT INTO apps (name, api_key_hash) VALUES ($1, $2) RETURNING id, name, created_at`,
    [name, hashApiKey(apiKey)],
  );
  return { app: rows[0]!, apiKey };
}

export async function authenticate(authorization: string | undefined): Promise<AppRecord> {
  const match = authorization?.match(/^Bearer\s+(\S+)$/i);
  if (!match) throw new ApiError(401, "unauthorized", "Missing or malformed Authorization header");
  const { rows } = await getPool().query<AppRecord>(
    `SELECT id, name, created_at FROM apps WHERE api_key_hash = $1`,
    [hashApiKey(match[1]!)],
  );
  if (!rows[0]) throw new ApiError(401, "unauthorized", "Invalid API key");
  return rows[0];
}
