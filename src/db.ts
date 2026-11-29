/// <reference types="node" />
// Adaptador com a mesma API do Cloudflare D1 (prepare/bind/first/all/run/batch) sobre o
// Postgres da Neon. As consultas do projeto foram escritas em SQLite; aqui elas são
// traduzidas para o dialeto do Postgres antes de executar, e os nomes das colunas do
// resultado voltam com a capitalização original (o Postgres devolve tudo em minúsculas).
import pg from "pg";
import { attachDatabasePool } from "@vercel/functions";

// int8 (COUNT, BIGINT) e numeric (SUM/AVG) chegam como string no driver; o código espera números.
pg.types.setTypeParser(20, (v: string) => {
  const n = Number(v);
  return Number.isSafeInteger(n) ? n : v;
});
pg.types.setTypeParser(1700, (v: string) => Number(v));

const NOW_TEXT = "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')";

const PRIMARY_KEYS: Record<string, string[]> = {
  users: ["Id"],
  libraries: ["Id"],
  items: ["Id"],
  backups: ["Id"],
  config: ["Key"],
  useritemdata: ["UserId", "ItemId"],
  playbackprogress: ["Id"],
  sessions: ["Token"],
  kvstore: ["Key"],
};

const KNOWN_COLUMNS =
  "Id Name Password Policy Configuration FolderId CollectionType PrimaryImageFileId BackdropImageFileId Uuid " +
  "ParentId LibraryId Type Overview IndexNumber ParentIndexNumber FileId EncryptedName Size TmdbId MediaInfo " +
  "DateCreated UserId ItemId PositionTicks IsPaused LastUpdated Data Key Value PlaybackPositionTicks Played " +
  "IsFavorite LastPlayedDate Timestamp Filename Token DeviceId DeviceName Client AppVersion Created LastActivity Ip At";

const caseMap = new Map<string, string>();

function registerIdentifiers(code: string) {
  const re = /[A-Za-z_][A-Za-z0-9_]*/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(code)) !== null) {
    const word = m[0];
    if (!/[A-Z]/.test(word) || !/[a-z]/.test(word)) continue;
    const lower = word.toLowerCase();
    if (!caseMap.has(lower)) caseMap.set(lower, word);
  }
}
registerIdentifiers(KNOWN_COLUMNS);

type Segment = { text: string; quoted: boolean };

function splitQuoted(sql: string): Segment[] {
  const out: Segment[] = [];
  let buf = "";
  let i = 0;
  while (i < sql.length) {
    const ch = sql[i];
    if (ch === "'") {
      if (buf) out.push({ text: buf, quoted: false });
      let j = i + 1;
      while (j < sql.length) {
        if (sql[j] === "'" && sql[j + 1] === "'") j += 2;
        else if (sql[j] === "'") break;
        else j++;
      }
      out.push({ text: sql.slice(i, j + 1), quoted: true });
      buf = "";
      i = j + 1;
    } else {
      buf += ch;
      i++;
    }
  }
  if (buf) out.push({ text: buf, quoted: false });
  return out;
}

function conflictClause(table: string, columns: string[], mode: "IGNORE" | "REPLACE"): string {
  const pk = PRIMARY_KEYS[table.toLowerCase()];
  if (mode === "IGNORE" || !pk) return " ON CONFLICT DO NOTHING";
  const pkLower = pk.map((c) => c.toLowerCase());
  const updates = columns.filter((c) => !pkLower.includes(c.toLowerCase()));
  if (!updates.length) return ` ON CONFLICT (${pk.join(", ")}) DO NOTHING`;
  return ` ON CONFLICT (${pk.join(", ")}) DO UPDATE SET ${updates.map((c) => `${c} = EXCLUDED.${c}`).join(", ")}`;
}

const translated = new Map<string, string>();

export function translateSql(input: string): string {
  const cached = translated.get(input);
  if (cached !== undefined) return cached;

  const isDdl = /^\s*(CREATE|ALTER)\b/i.test(input);
  let n = 0;
  const parts = splitQuoted(input.replace(/datetime\(\s*'now'\s*\)/gi, "__NOW_TEXT__")).map((seg) => {
    if (seg.quoted) return seg.text;
    registerIdentifiers(seg.text);
    let t = seg.text.replace(/\?/g, () => `$${++n}`).replace(/\bLIKE\b/gi, "ILIKE");
    if (isDdl) {
      t = t
        .replace(/\bINTEGER\b/gi, "BIGINT")
        .replace(/\bBOOLEAN\b/gi, "INTEGER")
        .replace(/\bDATETIME\b/gi, "TEXT")
        .replace(/\bDEFAULT\s+CURRENT_TIMESTAMP\b/gi, "DEFAULT (__NOW_TEXT__)")
        .replace(/\bADD\s+COLUMN\s+(?!IF\s+NOT\s+EXISTS\b)/gi, "ADD COLUMN IF NOT EXISTS ");
    }
    return t.replace(/__NOW_TEXT__/g, `(${NOW_TEXT})`);
  });
  let sql = parts.join("");

  const upsert = sql.match(/^\s*INSERT\s+OR\s+(IGNORE|REPLACE)\s+INTO\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)/i);
  if (upsert) {
    const mode = upsert[1].toUpperCase() as "IGNORE" | "REPLACE";
    const table = upsert[2];
    const columns = upsert[3].split(",").map((c) => c.trim()).filter(Boolean);
    sql = sql.replace(/^\s*INSERT\s+OR\s+(IGNORE|REPLACE)\s+INTO/i, "INSERT INTO").replace(/[\s;]+$/, "");
    sql += conflictClause(table, columns, mode);
  }

  translated.set(input, sql);
  return sql;
}

function toParam(v: unknown): unknown {
  if (v === undefined) return null;
  if (typeof v === "boolean") return v ? 1 : 0;
  return v;
}

type Queryable = { query: (cfg: pg.QueryArrayConfig) => Promise<pg.QueryArrayResult<unknown[]>> };

async function execute(target: Queryable, sql: string, params: unknown[]) {
  const res = await target.query({ text: translateSql(sql), values: params.map(toParam), rowMode: "array" as const });
  const names = (res.fields || []).map((f) => caseMap.get(f.name) || f.name);
  const rows = (res.rows || []).map((arr: unknown[]) => {
    const obj: Record<string, unknown> = {};
    names.forEach((name, i) => {
      obj[name] = arr[i];
    });
    return obj;
  });
  return { rows, changes: res.rowCount ?? 0 };
}

let pool: pg.Pool | null = null;

function getPool(): pg.Pool {
  if (pool) return pool;
  const connectionString = process.env.DATABASE_URL || process.env.POSTGRES_URL;
  if (!connectionString) throw new Error("DATABASE_URL is not set. Connect the Neon integration to this project.");
  pool = new pg.Pool({ connectionString, max: 5, idleTimeoutMillis: 5000 });
  pool.on("error", (e) => console.error("[db] pool error:", e?.message || e));
  attachDatabasePool(pool);
  return pool;
}

export type D1Result<T = any> = { results: T[]; success: true; meta: { changes: number } };

export class PreparedStatement {
  constructor(readonly sql: string, readonly params: unknown[] = []) {}

  bind(...params: unknown[]): PreparedStatement {
    return new PreparedStatement(this.sql, params);
  }

  async all<T = any>(): Promise<D1Result<T>> {
    const { rows, changes } = await execute(getPool(), this.sql, this.params);
    return { results: rows as T[], success: true, meta: { changes } };
  }

  async first<T = any>(column?: string): Promise<T | null> {
    const { rows } = await execute(getPool(), this.sql, this.params);
    const row = rows[0];
    if (!row) return null;
    return (column ? row[column] : row) as T;
  }

  async run(): Promise<D1Result> {
    return this.all();
  }
}

export class Database {
  prepare(sql: string): PreparedStatement {
    return new PreparedStatement(sql);
  }

  async batch(statements: PreparedStatement[]): Promise<D1Result[]> {
    if (!statements.length) return [];
    const client = await getPool().connect();
    try {
      await client.query("BEGIN");
      const out: D1Result[] = [];
      for (const s of statements) {
        const { rows, changes } = await execute(client, s.sql, s.params);
        out.push({ results: rows, success: true, meta: { changes } });
      }
      await client.query("COMMIT");
      return out;
    } catch (e) {
      await client.query("ROLLBACK").catch(() => {});
      throw e;
    } finally {
      client.release();
    }
  }
}

/** Substitui o Cloudflare KV: guarda pares chave/valor numa tabela do próprio Postgres. */
export class KeyValueStore {
  private ready: Promise<void> | null = null;

  constructor(private readonly db: Database) {}

  private ensure(): Promise<void> {
    if (!this.ready) {
      this.ready = this.db
        .prepare("CREATE TABLE IF NOT EXISTS KvStore (Key TEXT PRIMARY KEY, Value TEXT)")
        .run()
        .then(() => undefined)
        .catch((e) => {
          this.ready = null;
          throw e;
        });
    }
    return this.ready;
  }

  async get(key: string): Promise<string | null> {
    await this.ensure();
    const row = await this.db.prepare("SELECT Value FROM KvStore WHERE Key = ?").bind(key).first<{ Value: string }>();
    return row?.Value ?? null;
  }

  async put(key: string, value: string): Promise<void> {
    await this.ensure();
    await this.db.prepare("INSERT OR REPLACE INTO KvStore (Key, Value) VALUES (?, ?)").bind(key, value).run();
  }
}

declare global {
  type D1Database = Database;
  type D1PreparedStatement = PreparedStatement;
  type KVNamespace = KeyValueStore;
}
