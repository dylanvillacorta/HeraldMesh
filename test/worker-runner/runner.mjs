import http from "node:http";
import path from "node:path";
import { pathToFileURL } from "node:url";

// Regla de ingreso del Tunnel definida en docs/especificacion.md 10.2.
export const TUNNEL_PATH_RE = /^\/(notify|sync|health)$/;

/**
 * Construye una función fetch que redirige https://nX.tudominio.com al nodo real
 * aplicando la regla de rutas del Tunnel.
 */
export function createTunnelFetch(nodeMap, baseFetch = globalThis.fetch) {
  const normalized = new Map();
  for (const [key, target] of Object.entries(nodeMap)) {
    normalized.set(key.toLowerCase(), target.replace(/\/+$/, ""));
  }

  return async function tunnelFetch(input, init) {
    const rawUrl = typeof input === "string" || input instanceof URL ? String(input) : input.url;
    const url = new URL(rawUrl);

    // Extrae el identificador de nodo (n1, n2, n3...) desde nX.tudominio.com o por origen exacto.
    const host = url.hostname.toLowerCase();
    const label = host.split(".")[0];
    const target = normalized.get(url.origin.toLowerCase()) ?? normalized.get(host) ?? normalized.get(label);

    if (!target) {
      return new Response(null, { status: 404 });
    }

    // Rechaza rutas con .. o // antes de la normalización de URL.
    const rawPathMatch = /^[a-z][a-z0-9+.-]*:\/\/[^/?#]+([^?#]*)/i.exec(rawUrl);
    const rawPath = rawPathMatch ? rawPathMatch[1] : url.pathname;
    if (rawPath !== url.pathname || !TUNNEL_PATH_RE.test(rawPath)) {
      return new Response(null, { status: 404 });
    }

    const dest = `${target}${url.pathname}${url.search}`;
    if (input instanceof Request) {
      const forwarded = new Request(dest, input);
      return baseFetch(forwarded, init);
    }
    return baseFetch(dest, init);
  };
}

/**
 * Crea un servidor HTTP que carga un Worker (módulo ES con export default { fetch })
 * sin modificarlo y sustituye globalThis.fetch durante su ejecución.
 */
export async function startWorkerServer({ workerPath, nodeMap, host = "127.0.0.1", port = 18080 }) {
  const resolved = path.resolve(workerPath);
  const mod = await import(pathToFileURL(resolved).href);
  const worker = mod.default;
  if (!worker || typeof worker.fetch !== "function") {
    throw new Error(`El Worker en ${resolved} no exporta default.fetch`);
  }

  const tunnelFetch = createTunnelFetch(nodeMap);
  const originalFetch = globalThis.fetch;
  globalThis.fetch = tunnelFetch;

  const server = http.createServer(async (req, res) => {
    try {
      // Como Cloudflare por defecto (RFC 3986): se resuelven los «..» y se conservan las barras dobles.
      // La ruta se concatena porque, como URL relativa, «//notify» sería el host «notify».
      const reqUrl = new URL(`http://${req.headers.host ?? `${host}:${port}`}${req.url ?? "/"}`);
      const headers = new Headers();
      for (const [k, v] of Object.entries(req.headers)) {
        if (v === undefined) continue;
        if (Array.isArray(v)) {
          for (const item of v) headers.append(k, item);
        } else {
          headers.set(k, v);
        }
      }

      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = chunks.length > 0 && req.method !== "GET" && req.method !== "HEAD" ? Buffer.concat(chunks) : undefined;

      const webReq = new Request(reqUrl, {
        method: req.method,
        headers,
        body,
      });

      const webRes = await worker.fetch(webReq, {}, {});
      const outHeaders = {};
      webRes.headers.forEach((value, key) => {
        outHeaders[key] = value;
      });
      res.writeHead(webRes.status, outHeaders);
      const resBuf = Buffer.from(await webRes.arrayBuffer());
      res.end(resBuf);
    } catch {
      if (!res.headersSent) {
        res.writeHead(502, { "content-type": "text/plain; charset=utf-8" });
      }
      res.end("error al ejecutar el Worker");
    }
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, resolve);
  });

  const addr = server.address();
  const actualPort = typeof addr === "object" && addr ? addr.port : port;
  const close = () =>
    new Promise((resolve) => {
      globalThis.fetch = originalFetch;
      server.closeAllConnections?.();
      server.close(() => resolve());
    });

  return { server, url: `http://${host === "0.0.0.0" ? "127.0.0.1" : host}:${actualPort}`, port: actualPort, close };
}

function parseArgs(argv) {
  const args = {
    worker: process.env.WORKER_PATH ?? "",
    host: process.env.WORKER_HOST ?? "0.0.0.0",
    port: Number(process.env.WORKER_PORT ?? 18080),
    nodes: process.env.WORKER_NODES ?? "",
  };
  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i];
    const next = argv[i + 1];
    switch (flag) {
      case "--worker":
      case "-worker":
        if (next === undefined) throw new Error(`Falta valor para ${flag}`);
        args.worker = next;
        i++;
        break;
      case "--host":
      case "-host":
        if (next === undefined) throw new Error(`Falta valor para ${flag}`);
        args.host = next;
        i++;
        break;
      case "--port":
      case "-port":
        if (next === undefined) throw new Error(`Falta valor para ${flag}`);
        args.port = Number(next);
        i++;
        break;
      case "--nodes":
      case "-nodes":
        if (next === undefined) throw new Error(`Falta valor para ${flag}`);
        args.nodes = next;
        i++;
        break;
      case "--help":
      case "-h":
        console.log("Uso: node runner.mjs --worker <ruta> --nodes <json> [--host 0.0.0.0] [--port 18080]");
        process.exit(0);
      default:
        throw new Error(`Opción desconocida: ${flag}`);
    }
  }
  return args;
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const opts = parseArgs(process.argv.slice(2));
  if (!opts.worker) {
    console.error("Falta --worker <ruta>");
    process.exit(1);
  }
  let nodeMap = {
    n1: "http://n1:8080",
    n2: "http://n2:8080",
  };
  if (opts.nodes) {
    nodeMap = JSON.parse(opts.nodes);
  }
  const instance = await startWorkerServer({
    workerPath: opts.worker,
    nodeMap,
    host: opts.host,
    port: opts.port,
  });
  console.log(JSON.stringify({ msg: "worker listo", url: instance.url, nodes: Object.keys(nodeMap) }));
  const shutdown = async () => {
    await instance.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}
