import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { createTunnelFetch, startWorkerServer } from "./runner.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "..", "..");

async function extractSpecWorker(dir) {
  const specPath = path.join(repoRoot, "docs", "especificacion.md");
  const content = await fs.readFile(specPath, "utf8");
  const marker = "### 10.3 Worker";
  const idx = content.indexOf(marker);
  assert.ok(idx >= 0, "no se encontró la sección 10.3 Worker en docs/especificacion.md");
  const jsStart = content.indexOf("```js", idx);
  const jsEnd = content.indexOf("```", jsStart + 5);
  assert.ok(jsStart >= 0 && jsEnd > jsStart, "no se encontró bloque js del Worker");
  const code = content.slice(jsStart + 5, jsEnd).trim() + "\n";
  const workerPath = path.join(dir, "worker.mjs");
  await fs.writeFile(workerPath, code, "utf8");
  return workerPath;
}

function startMockNode(handler) {
  const server = http.createServer(handler);
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      resolve({
        url: `http://127.0.0.1:${port}`,
        close: () => new Promise((r) => server.close(() => r())),
      });
    });
  });
}

test("createTunnelFetch aplica la regla de rutas del Tunnel", async () => {
  const called = [];
  const tunnelFetch = createTunnelFetch(
    { n1: "http://127.0.0.1:9001", n2: "http://127.0.0.1:9002" },
    async (url) => {
      called.push(String(url));
      return new Response("ok", { status: 200 });
    },
  );

  for (const okPath of ["/notify", "/sync", "/health"]) {
    const res = await tunnelFetch(`https://n1.tudominio.com${okPath}`);
    assert.equal(res.status, 200, `esperaba 200 para ${okPath}`);
  }
  assert.deepEqual(called, [
    "http://127.0.0.1:9001/notify",
    "http://127.0.0.1:9001/sync",
    "http://127.0.0.1:9001/health",
  ]);

  for (const badPath of ["/", "/api", "/api/setup", "/index.html", "/notify/extra", "/NOTIFY", "/sync/", "/api/../notify", "//notify"]) {
    const res = await tunnelFetch(`https://n2.tudominio.com${badPath}`);
    assert.equal(res.status, 404, `esperaba 404 para ${badPath}`);
  }
  assert.equal(called.length, 3, "las rutas rechazadas no deben llegar al nodo");
});

test("startWorkerServer carga el Worker de la especificación y salta de nodo", async () => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "hm-worker-test-"));
  const workerPath = await extractSpecWorker(tmpDir);

  let n1Status = 503;
  const n1 = await startMockNode((req, res) => {
    res.writeHead(n1Status, { "content-type": "application/json" });
    res.end(JSON.stringify({ node: "n1", status: n1Status === 200 ? "sent" : "pending" }));
  });
  const n2 = await startMockNode((req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ node: "n2", status: "sent", key: req.headers["idempotency-key"] }));
  });

  const clientFetch = globalThis.fetch;
  const runner = await startWorkerServer({
    workerPath,
    nodeMap: { n1: n1.url, n2: n2.url },
    host: "127.0.0.1",
    port: 0,
  });

  try {
    // Cuando n1 responde 503, el Worker siempre debe terminar entregando por n2.
    const res = await clientFetch(`${runner.url}/notify`, {
      method: "POST",
      headers: { Authorization: "Bearer nt_test", "Content-Type": "application/json" },
      body: JSON.stringify({ message: "hola" }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.node, "n2");
    assert.ok(body.key, "el Worker debe generar Idempotency-Key si falta");

    // Rutas prohibidas devuelven 404 en el Worker.
    for (const p of ["/", "/api", "/api/setup", "/index.html"]) {
      const bad = await clientFetch(`${runner.url}${p}`);
      assert.equal(bad.status, 404, `esperaba 404 para ${p}`);
    }

    // fetch normaliza la ruta; con http.request llega tal cual.
    const rawStatus = (rawPath) =>
      new Promise((resolve, reject) => {
        const { hostname, port } = new URL(runner.url);
        const req = http.request({ hostname, port, path: rawPath, method: "POST" }, (r) => {
          r.resume();
          r.on("end", () => resolve(r.statusCode));
        });
        req.on("error", reject);
        req.end();
      });
    assert.equal(await rawStatus("//notify"), 404);
    assert.equal(await rawStatus("//x/notify"), 404, "la primera parte de la ruta no es un host");
    assert.equal(await rawStatus("/notify/../api"), 404);
    assert.equal(await rawStatus("/api/../notify"), 200);

    // Con n1 sano (200), ambos nodos sirven correctamente.
    n1Status = 200;
    const okRes = await clientFetch(`${runner.url}/notify`, {
      method: "POST",
      headers: { Authorization: "Bearer nt_test", "Content-Type": "application/json" },
      body: JSON.stringify({ message: "ok" }),
    });
    assert.equal(okRes.status, 200);
  } finally {
    await runner.close();
    await n1.close();
    await n2.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  }
});
