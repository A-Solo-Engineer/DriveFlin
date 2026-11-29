// Servidor local: serve public/ como o CDN do Vercel faz e repassa o resto para o app.
import { serve } from "@hono/node-server";
import { serveStatic } from "@hono/node-server/serve-static";
import { Hono } from "hono";
import handler from "../src/index.js";

const dev = new Hono();
dev.use("*", serveStatic({ root: "./public" }));
dev.all("*", (c) => handler.fetch(c.req.raw));

const port = Number(process.env.PORT) || 3000;
serve({ fetch: dev.fetch, port }, () => console.log(`DriveFlin dev server on http://localhost:${port}`));
