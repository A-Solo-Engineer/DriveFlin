/// <reference types="node" />
import { waitUntil } from "@vercel/functions";
import { Database, KeyValueStore } from "./db.js";

const db = new Database();
const kv = new KeyValueStore(db);

/** Monta o mesmo objeto de bindings que o Worker recebia, a partir das variáveis do Vercel. */
export function platformEnv<T>(): T {
  return { ...process.env, DB: db, DRIVEFLIN_CONFIG: kv } as T;
}

/** Equivalente ao ExecutionContext do Worker: tarefas em segundo plano usam o waitUntil do Vercel. */
export const executionCtx = {
  waitUntil(promise: Promise<unknown>) {
    const guarded = Promise.resolve(promise).catch((e) => console.error("[waitUntil] background task failed:", e));
    try {
      waitUntil(guarded);
    } catch {
      // Fora de uma requisição do Vercel (ex.: dev local) a promessa continua rodando normalmente.
    }
  },
  passThroughOnException() {},
  props: {},
};
