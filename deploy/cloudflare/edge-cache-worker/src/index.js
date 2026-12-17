function jsonResponse(payload, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(payload), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      ...extraHeaders,
    },
  });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const originBase = (env && env.ORIGIN_BASE_URL) || "";
    const expectedToken = (env && env.PURGE_TOKEN) || "";

    if (request.method === "POST" && (url.pathname === "/__purge" || url.pathname === "/__invalidate")) {
      if (!expectedToken) {
        return jsonResponse({ error: "PURGE_TOKEN is not configured" }, 503);
      }
      const providedToken = request.headers.get("x-purge-token") || "";
      if (providedToken !== expectedToken) {
        return jsonResponse({ error: "unauthorized" }, 401);
      }
      let body = {};
      try {
        body = await request.json();
      } catch {
        return jsonResponse({ error: "invalid JSON body" }, 400);
      }

      const target = {};
      if (body.purgeEverything === true) {
        target.purgeEverything = true;
      } else {
        if (Array.isArray(body.tags) && body.tags.length > 0) {
          target.tags = body.tags.map(String);
        }
        if (Array.isArray(body.pathPrefixes) && body.pathPrefixes.length > 0) {
          target.pathPrefixes = body.pathPrefixes.map(String);
        }
      }
      if (Object.keys(target).length === 0) {
        return jsonResponse({ error: "provide purgeEverything, tags, or pathPrefixes" }, 400);
      }

      const result =
        url.pathname === "/__invalidate"
          ? await ctx.cache.invalidate(target)
          : await ctx.cache.purge(target);
      return jsonResponse({
        ok: true,
        action: url.pathname === "/__invalidate" ? "invalidate" : "purge",
        target,
        result,
      });
    }

    if (url.pathname === "/healthz-edge") {
      return jsonResponse({
        healthy: true,
        worker: "argus-edge-cache",
        originBase,
      });
    }

    if (!url.pathname.startsWith("/catalog/")) {
      return jsonResponse({ error: "only /catalog/* routes are cached here" }, 404);
    }

    if (request.method !== "GET" && request.method !== "HEAD") {
      return jsonResponse({ error: "method not allowed on edge cache route" }, 405);
    }

    if (!originBase) {
      return jsonResponse({ error: "ORIGIN_BASE_URL is not configured" }, 503);
    }

    const upstreamUrl = `${originBase}${url.pathname}${url.search}`;
    const upstreamHeaders = new Headers();
    upstreamHeaders.set("Accept", "application/json");
    upstreamHeaders.set("User-Agent", "argus-edge-cache-worker/1.0");

    const upstreamResp = await fetch(upstreamUrl, {
      method: request.method,
      headers: upstreamHeaders,
    });

    const outHeaders = new Headers();
    for (const h of [
      "content-type",
      "cache-control",
      "cache-tag",
      "etag",
      "last-modified",
      "x-origin-version",
      "x-origin-sku",
      "x-origin-bytes",
      "x-origin-updated-at",
    ]) {
      const val = upstreamResp.headers.get(h);
      if (val !== null) {
        outHeaders.set(h, val);
      }
    }
    outHeaders.set("X-Edge-Fetched-At", new Date().toISOString());

    return new Response(upstreamResp.body, {
      status: upstreamResp.status,
      headers: outHeaders,
    });
  },
};
