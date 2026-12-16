import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";

// Security audit 2026-12-16 fixes (Worker side): H1 claim code,
// H2 thorough revoke, H3 extras serialization, H4 reserved
// names, H6 hub_url validation + shell quoting, M4 schedule
// secret scan, M8 CSP form-action, M9 RFC 5987 filenames.
function makeState(store) {
  return { storage: {
    get: async k => Array.isArray(k)
      ? new Map(k.filter(x => store.has(x))
          .map(x => [x, structuredClone(store.get(x))]))
      : structuredClone(store.get(k)),
    put: async (k, v) => {
      const e = typeof k === "object" ? k : { [k]: v };
      for (const [a, b] of Object.entries(e))
        store.set(a, structuredClone(b));
    },
    delete: async k => {
      let n = 0;
      for (const x of (Array.isArray(k) ? k : [k]))
        if (store.delete(x)) n++;
      return n;
    },
    list: async ({ prefix = "", reverse = false, limit = null,
                   end = null } = {}) => {
      let e = [...store.entries()]
        .filter(([k]) => k.startsWith(prefix) &&
          (end == null || k < end))
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
      if (reverse) e.reverse();
      if (limit != null) e = e.slice(0, limit);
      return new Map(e.map(([k, v]) => [k, structuredClone(v)]));
    },
    transaction: async fn => fn(makeState(store).storage),
  } };
}
const OWNER = "owner-token-0123456789abcdef0123456789";
const W2 = "worker2-token-0123456789abcdef01234";
const W3 = "worker3-token-0123456789abcdef01234";
function hub(env = {}) {
  const store = new Map();
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER, ...env });
  h.store = store;
  return h;
}
const envHub = () => hub({ COORDINATOR_WORKER_TOKENS: JSON.stringify({
  "muse-2": { token: W2 }, "muse-3": { token: W3 } }) });
async function post(h, path, body, tok, ip = "203.0.113.7") {
  return h.fetch(new Request("https://x" + path, {
    method: "POST",
    headers: { "content-type": "application/json",
      "cf-connecting-ip": ip,
      ...(tok ? { authorization: "Bearer " + tok } : {}) },
    body: JSON.stringify(body) }));
}
async function get(h, path, tok) {
  return h.fetch(new Request("https://x" + path,
    { headers: tok ? { authorization: "Bearer " + tok } : {} }));
}
const CLAIM_RE =
  /^[0-9A-HJKMNP-TV-Z]{4}(-[0-9A-HJKMNP-TV-Z]{4}){3}$/;

test("H1: claim needs the one-time code, only its hash stored",
  async () => {
    const h = hub();
    const pre = await (await post(h, "/api/enroll/preauthorize",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    assert.match(pre.claim_code, CLAIM_RE);
    const stored = JSON.stringify([...h.store.values()]);
    assert.ok(!stored.includes(pre.claim_code));
    assert.ok(!stored.includes(pre.claim_code.replaceAll("-", "")));
    // No code / wrong code / unknown worker: one generic 403.
    const bodies = [];
    for (const body of [{ worker: "muse-2" },
        { worker: "muse-2", claim_code: "AAAA-AAAA-AAAA-AAAA" },
        { worker: "muse-9", claim_code: pre.claim_code },
        { worker: "muse-2", claim_code: "short" }]) {
      const r = await post(h, "/api/enroll/claim", body);
      assert.equal(r.status, 403, JSON.stringify(body));
      bodies.push(await r.json());
    }
    for (const b of bodies) assert.deepEqual(b, bodies[0]);
    // Right code via the `code` alias, lowercase, no dashes.
    const r = await post(h, "/api/enroll/claim",
      { worker: "muse-2",
        code: pre.claim_code.toLowerCase().replaceAll("-", "") });
    assert.equal(r.status, 200);
    const { token } = await r.json();
    assert.equal((await get(h, "/api/whoami", token)).status, 200);
    // Single use.
    assert.equal((await post(h, "/api/enroll/claim",
      { worker: "muse-2", claim_code: pre.claim_code })).status,
      403);
  });

test("H1: repeated wrong claim codes lock the IP out", async () => {
  const h = hub();
  const pre = await (await post(h, "/api/enroll/preauthorize",
    { worker: "muse-2", require_code: true }, OWNER)).json();
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h, "/api/enroll/claim",
      { worker: "muse-2", claim_code: "AAAA-AAAA-AAAA-AAAA" }))
      .status, 403);
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-2", claim_code: pre.claim_code })).status, 429);
  // A different IP with the right code still claims.
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-2", claim_code: pre.claim_code }, null,
    "203.0.113.99")).status, 200);
});

test("H2: revoke voids preauth + pairing code, releases locks",
  async () => {
    const h = hub();
    // Enrolled token via pairing code.
    const made = await (await post(h, "/api/enroll/codes",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    const { token } = await (await post(h, "/api/enroll",
      { worker: "muse-2", code: made.code })).json();
    // Pending preauthorization + unused pairing code + locks.
    const pre = await (await post(h, "/api/enroll/preauthorize",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    const code2 = await (await post(h, "/api/enroll/codes",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    await post(h, "/api/locks/claim",
      { resource: "src/a.py", worker: "muse-2" }, OWNER);
    await post(h, "/api/locks/claim",
      { resource: "src/b.py", worker: "muse-3" }, OWNER);
    const rv = await (await post(h, "/api/enroll/revoke",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    assert.equal(rv.revoked, true);
    assert.equal(rv.preauth_revoked, true);
    assert.equal(rv.codes_revoked, 1);
    assert.equal(rv.locks_released, 1);
    assert.equal(rv.env_token_still_valid, false);
    // Nothing resurrects the token.
    assert.equal((await get(h, "/api/whoami", token)).status, 401);
    assert.equal((await post(h, "/api/enroll/claim",
      { worker: "muse-2", claim_code: pre.claim_code })).status,
      403);
    assert.equal((await post(h, "/api/enroll",
      { worker: "muse-2", code: code2.code })).status, 401);
    const locks = (await (await get(h, "/api/locks", OWNER)).json())
      .locks;
    assert.deepEqual(locks.map(l => l.worker), ["muse-3"]);
  });

test("H2: revoke with only a preauthorization; env token flagged",
  async () => {
    const h = envHub();
    const pre = await (await post(h, "/api/enroll/preauthorize",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    const rv = await (await post(h, "/api/enroll/revoke",
      { worker: "muse-2", require_code: true }, OWNER)).json();
    assert.equal(rv.revoked, false);
    assert.equal(rv.preauth_revoked, true);
    assert.equal(rv.env_token_still_valid, true);
    assert.equal((await post(h, "/api/enroll/claim",
      { worker: "muse-2", claim_code: pre.claim_code })).status,
      403);
    // The env token itself is untouched -- and the response
    // said so instead of implying the name is dead.
    assert.equal((await get(h, "/api/whoami", W2)).status, 200);
  });

test("H3: concurrent lock claims produce exactly one winner",
  async () => {
    const h = envHub();
    const rs = await Promise.all([
      post(h, "/api/locks/claim",
        { resource: "src/a.py", worker: "muse-2" }, W2),
      post(h, "/api/locks/claim",
        { resource: "src/a.py", worker: "muse-3" }, W3),
    ]);
    assert.deepEqual(rs.map(r => r.status).sort(), [200, 409]);
    const locks = (await (await get(h, "/api/locks", OWNER)).json())
      .locks;
    assert.equal(locks.length, 1);
  });

test("H3: concurrent schedule creates and priority edits survive",
  async () => {
    const h = envHub();
    const rs = await Promise.all([0, 1, 2, 3, 4].map(i =>
      post(h, "/api/schedules",
        { title: "s" + i, prompt: "p", interval_minutes: 60 },
        OWNER)));
    assert.deepEqual(rs.map(r => r.status),
      [201, 201, 201, 201, 201]);
    const list = (await (await get(h, "/api/schedules", OWNER))
      .json()).schedules;
    assert.deepEqual(list.map(s => s.title).sort(),
      ["s0", "s1", "s2", "s3", "s4"]);
    const ps = await Promise.all([
      post(h, "/api/workers/priority",
        { worker: "muse-2", priority: 10 }, OWNER),
      post(h, "/api/workers/priority",
        { worker: "muse-3", priority: 20 }, OWNER),
    ]);
    assert.deepEqual(ps.map(r => r.status), [200, 200]);
    const workers = (await (await get(h, "/api/workers", OWNER))
      .json()).workers;
    const prio = Object.fromEntries(
      workers.map(w => [w.name, w.dispatch_priority]));
    assert.equal(prio["muse-2"], 10);
    assert.equal(prio["muse-3"], 20);
  });

test("H4: env identities cannot take reserved names", async () => {
  for (const name of ["owner", "Owner", "ALL", "system"]) {
    const h = hub({ COORDINATOR_WORKER_TOKENS: JSON.stringify(
      { [name]: { token: W2 } }) });
    const r = await get(h, "/api/whoami", W2);
    assert.equal(r.status, 500, name);
    assert.match((await r.json()).error, /misconfigured/);
    const chat = await post(h, "/api/chat",
      { to: "all", text: "hi" }, W2);
    assert.notEqual(chat.status, 201, name);
  }
  // Enrollment refuses reserved variants too.
  const h = hub();
  for (const name of ["owner", "Owner", "all", "System"])
    assert.equal((await post(h, "/api/enroll/preauthorize",
      { worker: name }, OWNER)).status, 400, name);
  // Chat identity never returns a reserved name, even for a
  // legacy principal that somehow carries one.
  assert.equal(await h.chatIdentity(
    { role: "worker", name: "Owner" }, ""), "");
  assert.equal(await h.chatIdentity(
    { role: "shared", name: "" }, "all"), "");
  // A legacy enrolled token record under a reserved name does
  // not authenticate.
  const digest = await crypto.subtle.digest("SHA-256",
    new TextEncoder().encode(W2));
  const hash = [...new Uint8Array(digest)]
    .map(b => b.toString(16).padStart(2, "0")).join("");
  h.store.set("enroll:token:" + hash,
    { worker: "owner", capabilities: null, max_concurrency: 5,
      enrolled_at: 1 });
  assert.equal((await get(h, "/api/whoami", W2)).status, 401);
});

test("H6: hub_url strong validation rejects injection samples",
  async () => {
    const h = hub();
    const bad = [
      "http://hub.example.com/muse",          // http non-loopback
      "https://user:pass@hub.example.com",    // userinfo
      "https://hub.example.com/muse?x=1",     // query
      "https://hub.example.com/muse#frag",    // fragment
      "https://hub.example.com/$(id)",        // shell substitution
      "https://hub.example.com/muse;id",      // shell separator
      "https://hub.example.com/muse --code AAAA-AAAA",
      "https://hub.example.com/muse`id`",
      "https://hub_example.com",              // underscore host
      "https://-hub.example.com",             // leading hyphen
      "https://hub.example.com/../etc",       // dot segment
      "https://hub.example.com/%2e%2e/etc",   // encoded traversal
      "https://hub.example.com/muse//x",      // empty segment
      "https://hub.example.com:99999",        // port range
      "https://hub.example.com:0",
      "https://0177.0.0.1",                   // leading-zero IPv4
      "ftp://hub.example.com",
      "//hub.example.com",
      "https://hub.example.com\\evil",
      "javascript:alert(1)",
    ];
    for (const hub_url of bad) {
      assert.equal((await post(h, "/api/enroll/switch-package",
        { worker: "muse-2", hub_url }, OWNER)).status, 400,
        hub_url);
      assert.equal((await post(h, "/api/client-config",
        { hub_url }, OWNER)).status, 400, hub_url);
    }
    const good = [
      "https://hub.example.com/muse",
      "https://hub.example.com:8443/a-b_c.d~e",
      "http://127.0.0.1:8787/muse",
      "http://localhost:8787",
      "http://[::1]:8787/muse",
      "https://127.0.0.1/muse",
    ];
    for (const hub_url of good) {
      const r = await post(h, "/api/enroll/switch-package",
        { worker: "muse-2", hub_url }, OWNER);
      assert.equal(r.status, 201, hub_url);
      const pkg = await r.json();
      assert.ok(pkg.command.includes(
        "--hub '" + pkg.hub_url + "'"), pkg.command);
      assert.ok(pkg.command.includes("--worker 'muse-2'"));
    }
    // A stored legacy hub_url that fails validation is not
    // handed to pollers.
    h.store.set("client-config",
      { version: 3, hub_url: "http://evil.example.com",
        poll_seconds: 60, updated_at: 1 });
    const cfg = await (await get(h, "/api/client-config", OWNER))
      .json();
    assert.equal(cfg.hub_url, "");
    assert.equal(cfg.version, 3);
  });

test("M4: schedule prompt secret scan", async () => {
  const h = hub();
  for (const prompt of [
      "use password: hunter2hunter2 to log in",
      "token is " + OWNER,
      "Authorization: Bearer abcdefghijklmnopqrstuvwx"]) {
    assert.equal((await post(h, "/api/schedules",
      { title: "x", prompt, interval_minutes: 60 }, OWNER))
      .status, 422, prompt.slice(0, 30));
  }
  assert.equal((await post(h, "/api/schedules",
    { title: "巡检", prompt: "查健康并回报",
      interval_minutes: 60 }, OWNER)).status, 201);
});

test("M8+M9: task page CSP form-action, Chinese filename download",
  async () => {
    const h = envHub();
    const created = await (await post(h, "/api/tasks",
      { title: "t", prompt: "p" }, OWNER)).json();
    const tid = created.task?.id || created.id;
    const page = await get(h, "/task/" + tid, OWNER);
    assert.equal(page.status, 200);
    assert.ok((page.headers.get("content-security-policy") || "")
      .includes("form-action 'self'"));
    const up = await h.fetch(new Request(
      "https://x/api/files?name=" +
        encodeURIComponent("中文报告.txt") + "&to=owner",
      { method: "POST",
        headers: { authorization: "Bearer " + W2,
          "content-type": "text/plain" },
        body: "hello" }));
    assert.equal(up.status, 201);
    const { file } = await up.json();
    const dl = await get(h, "/api/files/" + file.id, OWNER);
    assert.equal(dl.status, 200);
    const cd = dl.headers.get("content-disposition") || "";
    assert.ok(cd.includes("filename*=UTF-8''"), cd);
    assert.ok(cd.includes("%E4%B8%AD%E6%96%87"), cd);
    assert.match(cd, /filename="[^"]*\.txt"/);
    assert.equal(await dl.text(), "hello");
  });
