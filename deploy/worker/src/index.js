const NODES = ["https://n1.tudominio.com", "https://n2.tudominio.com"];

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (request.method !== "POST" || pathname !== "/notify") {
      return new Response(null, { status: 404 });
    }

    const body = await request.arrayBuffer();
    const headers = {
      "Authorization": request.headers.get("Authorization") ?? "",
      "Content-Type": "application/json",
      "Idempotency-Key":
        request.headers.get("Idempotency-Key") ?? crypto.randomUUID(),
    };

    const start = Math.floor(Math.random() * NODES.length);
    let unauthorized = false;

    for (let i = 0; i < NODES.length; i++) {
      const node = NODES[(start + i) % NODES.length];
      try {
        const res = await fetch(`${node}/notify`, {
          method: "POST", headers, body,
          signal: AbortSignal.timeout(6000),
        });
        if (res.status < 500 && res.status !== 401) return res;
        if (res.status === 401) unauthorized = true;
        await res.body?.cancel();
      } catch {
        // Nodo inaccesible: se prueba el siguiente.
      }
    }

    return new Response(null, { status: unauthorized ? 401 : 503 });
  },
};
