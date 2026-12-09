const MAX_TIMELINE = 200;

function jsonResp(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "Access-Control-Allow-Origin": "*",
    },
  });
}

function safeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string") return false;
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) diff |= ab[i] ^ bb[i];
  return diff === 0;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (!url.pathname.startsWith("/api/tenancy/")) {
      return env.ASSETS.fetch(request);
    }

    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: {
          "Access-Control-Allow-Origin": "*",
          "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
          "Access-Control-Allow-Headers": "Content-Type, Authorization",
        },
      });
    }

    if (url.pathname === "/api/tenancy/summary" && request.method === "GET") {
      const latest = (await env.TENANCY_KV.get("tenancy:latest", "json")) || {
        status: "IDLE",
        updated_at: null,
        state: {},
        active: null,
        verdicts: {},
      };
      const timeline = (await env.TENANCY_KV.get("tenancy:timeline", "json")) || [];
      return jsonResp({ latest, timeline });
    }

    if (url.pathname === "/api/tenancy/final" && request.method === "GET") {
      const bundle = await env.TENANCY_KV.get("tenancy:final", "json");
      return jsonResp(bundle || { ready: false });
    }

    if (url.pathname === "/api/tenancy/ingest" && request.method === "POST") {
      const auth = request.headers.get("Authorization") || "";
      const token = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
      if (!env.INGEST_TOKEN || !safeEqual(token, env.INGEST_TOKEN)) {
        return jsonResp({ error: "unauthorized" }, 401);
      }

      let body;
      try {
        body = await request.json();
      } catch {
        return jsonResp({ error: "invalid json" }, 400);
      }
      const kind = body && body.kind;
      if (!["session", "checkpoint", "verdict", "teardown", "final_bundle", "reset"].includes(kind)) {
        return jsonResp({ error: "invalid kind" }, 400);
      }

      if (kind === "reset") {
        await Promise.all([
          env.TENANCY_KV.put("tenancy:latest", JSON.stringify({
            status: "IDLE", updated_at: body.ts_utc || new Date().toISOString(),
            state: {}, active: null, verdicts: {}, final_ready: false,
          })),
          env.TENANCY_KV.put("tenancy:timeline", JSON.stringify([])),
          env.TENANCY_KV.put("tenancy:final", JSON.stringify({ ready: false })),
        ]);
        return jsonResp({ ok: true, reset: true });
      }

      const now = body.ts_utc || new Date().toISOString();
      const latest = (await env.TENANCY_KV.get("tenancy:latest", "json")) || {
        status: "IDLE",
        updated_at: now,
        state: {},
        active: null,
        verdicts: {},
      };
      const timeline = (await env.TENANCY_KV.get("tenancy:timeline", "json")) || [];

      latest.updated_at = now;
      if (body.state) latest.state = body.state;
      if (body.failsafe_epoch) latest.failsafe_epoch = body.failsafe_epoch;

      if (kind === "session") {
        latest.status = "RUNNING";
        latest.active = { test_id: null, suite: body.suite || null, note: body.note || "Session started", started_at: now };
      } else if (kind === "teardown") {
        latest.status = latest.status === "COMPLETED" ? "COMPLETED" : "TORN_DOWN";
        latest.active = null;
      } else if (kind === "final_bundle") {
        latest.final_ready = true;
        if (latest.status !== "HARD_FAIL") latest.status = body.status || "COMPLETED";
        latest.active = null;
      } else if (kind === "checkpoint") {
        latest.status = "RUNNING";
        latest.active = body.active || latest.active;
        latest.live = body.metrics || {};
      } else if (kind === "verdict") {
        const v = body.verdict || {};
        if (v.id) latest.verdicts[v.id] = v;
        if (v.hard_fail) latest.status = "HARD_FAIL";
        latest.active = { test_id: v.id || null, suite: body.suite || null, last_verdict: v.verdict || null, updated_at: now };
        if (body.metrics) latest.live = body.metrics;
      }

      timeline.push({
        ts_utc: now,
        kind,
        test_id: body.test_id || (body.verdict && body.verdict.id) || null,
        suite: body.suite || null,
        verdict: body.verdict ? body.verdict.verdict : null,
        note: body.note || null,
        metrics: body.metrics || null,
      });
      const trimmed = timeline.length > MAX_TIMELINE ? timeline.slice(-MAX_TIMELINE) : timeline;

      const puts = [
        env.TENANCY_KV.put("tenancy:latest", JSON.stringify(latest)),
        env.TENANCY_KV.put("tenancy:timeline", JSON.stringify(trimmed)),
      ];
      if (kind === "final_bundle" && body.bundle) {
        puts.push(
          env.TENANCY_KV.put(
            "tenancy:final",
            JSON.stringify({ ready: true, ts_utc: now, ...body.bundle })
          )
        );
      }
      await Promise.all(puts);
      return jsonResp({ ok: true, timeline_len: trimmed.length });
    }

    return jsonResp({ error: "not found" }, 404);
  },
};
