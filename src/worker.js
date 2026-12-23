const UPSTREAM_URL = "http://tools.c17tools.com/?api_proxy=1&page=sexy_baccarat_prediction";
const KV_STATE_KEY = "upstream:sexy_baccarat:latest";
const POLL_INTERVAL_MS = 1000;
const POLL_WINDOW_MS = 58000;

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
  "Access-Control-Allow-Headers": "*",
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function fetchUpstreamRaw(signal) {
  const res = await fetch(UPSTREAM_URL, {
    method: "GET",
    signal,
    headers: {
      "User-Agent": "Mozilla/5.0",
      "Accept": "application/json, text/plain, */*",
    },
    cf: { cacheTtl: 0, cacheEverything: false },
  });
  const body = await res.text();
  return { ok: res.ok, status: res.status, body };
}

async function pollLoop(env, maxDurationMs = POLL_WINDOW_MS) {
  if (!env.POLL_KV) return null;

  const startedAt = Date.now();
  let lastSnapshot = null;

  const rawExisting = await env.POLL_KV.get(KV_STATE_KEY);
  if (rawExisting) {
    try {
      lastSnapshot = JSON.parse(rawExisting);
    } catch {
      lastSnapshot = null;
    }
  }

  while (Date.now() - startedAt < maxDurationMs) {
    const tickStart = Date.now();
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 900);
      const sample = await fetchUpstreamRaw(controller.signal);
      clearTimeout(timer);

      const changed = !lastSnapshot || lastSnapshot.body !== sample.body;
      if (changed || !lastSnapshot) {
        const snapshot = {
          status: sample.status,
          body: sample.body,
          updatedAt: new Date().toISOString(),
          checkedAt: Date.now(),
        };
        await env.POLL_KV.put(KV_STATE_KEY, JSON.stringify(snapshot));
        lastSnapshot = snapshot;
      } else {
        lastSnapshot.checkedAt = Date.now();
        await env.POLL_KV.put(KV_STATE_KEY, JSON.stringify(lastSnapshot));
      }
    } catch {
      // Bỏ qua lỗi từng nhịp để tiếp tục theo dõi liên tục
    }

    const elapsed = Date.now() - tickStart;
    const waitMs = Math.max(0, POLL_INTERVAL_MS - elapsed);
    if (Date.now() - startedAt + waitMs >= maxDurationMs) break;
    await sleep(waitMs);
  }

  return lastSnapshot;
}

export default {
  async fetch(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    if (request.method === "HEAD") {
      const upstream = await fetchUpstreamRaw();
      return new Response(null, {
        status: upstream.status,
        headers: {
          ...CORS_HEADERS,
          "Content-Type": "application/json; charset=utf-8",
          "Cache-Control": "no-store",
          "X-Upstream-Status": String(upstream.status),
        },
      });
    }

    let snapshot = null;
    if (env.POLL_KV) {
      const raw = await env.POLL_KV.get(KV_STATE_KEY);
      if (raw) {
        try {
          snapshot = JSON.parse(raw);
        } catch {
          snapshot = null;
        }
      }
    }

    // Nếu KV chưa có dữ liệu (lần đầu hoặc chưa cấu hình KV), gọi thẳng upstream để không trễ
    if (!snapshot) {
      const direct = await fetchUpstreamRaw();
      if (env.POLL_KV) {
        ctx.waitUntil(
          env.POLL_KV.put(
            KV_STATE_KEY,
            JSON.stringify({
              status: direct.status,
              body: direct.body,
              updatedAt: new Date().toISOString(),
              checkedAt: Date.now(),
            })
          )
        );
      }
      return new Response(direct.body, {
        status: direct.status,
        headers: {
          ...CORS_HEADERS,
          "Content-Type": "application/json; charset=utf-8",
          "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
          "X-Source": "upstream-direct",
          "X-Upstream-Status": String(direct.status),
        },
      });
    }

    // Làm mới nền ngay khi có request nếu dữ liệu đã cũ > 1.5s
    if (Date.now() - (snapshot.checkedAt || 0) > 1500) {
      ctx.waitUntil(
        (async () => {
          try {
            const fresh = await fetchUpstreamRaw();
            await env.POLL_KV.put(
              KV_STATE_KEY,
              JSON.stringify({
                status: fresh.status,
                body: fresh.body,
                updatedAt: new Date().toISOString(),
                checkedAt: Date.now(),
              })
            );
          } catch {}
        })()
      );
    }

    return new Response(snapshot.body, {
      status: snapshot.status || 200,
      headers: {
        ...CORS_HEADERS,
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
        "X-Source": "kv-tracked",
        "X-Upstream-Status": String(snapshot.status || 200),
        "X-Upstream-Updated-At": snapshot.updatedAt || "",
      },
    });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(pollLoop(env));
  },
};
