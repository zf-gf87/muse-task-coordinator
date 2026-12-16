import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";

// Pairing-code enrollment (v0.7.46), Worker hub.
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
const ENV_WORKER = "env-worker-token-0123456789abcdef0123";
function hub(env = {}) {
  const store = new Map();
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER, ...env });
  h.store = store;
  return h;
}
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
async function create(h, worker = "muse-2", extra = {}) {
  const r = await post(h, "/api/enroll/codes", { worker, ...extra },
                       OWNER);
  assert.equal(r.status, 201);
  return r.json();
}
const redeem = (h, code, worker = "muse-2", ip) =>
  post(h, "/api/enroll", { code, worker }, null, ip);

test("enroll: owner-only create, validation, code shape", async () => {
  const h = hub();
  assert.equal((await post(h, "/api/enroll/codes",
    { worker: "muse-2" })).status, 401);
  for (const body of [{ worker: "bad name!" }, { worker: "owner" },
      { worker: "muse-2", ttl_minutes: 0 },
      { worker: "muse-2", max_concurrency: 99 },
      { worker: "muse-2", capabilities: [42] }]) {
    assert.equal((await post(h, "/api/enroll/codes", body, OWNER))
      .status, 400, JSON.stringify(body));
  }
  const made = await create(h);
  assert.match(made.code, /^[0-9A-HJKMNP-TV-Z]{4}-[0-9A-HJKMNP-TV-Z]{4}$/);
  assert.equal(made.worker, "muse-2");
  assert.ok(Math.abs(made.expires_at - Date.now() / 1000 - 1800) < 60);
});

test("enroll: redeem, whoami, single use, generic refusals", async () => {
  const h = hub();
  const { code } = await create(h);
  for (const [c, w] of [["AAAA-AAAA", "muse-2"], [code, "muse-3"],
                        ["BBBB-BBBB", "no-such-worker"]]) {
    const r = await redeem(h, c, w);
    assert.equal(r.status, 401);
    assert.deepEqual(await r.json(),
      { error: "invalid or expired pairing code" });
  }
  const r = await redeem(h, code.toLowerCase().replace("-", ""));
  assert.equal(r.status, 200);
  const body = await r.json();
  assert.ok(body.token.length >= 32);
  assert.match(body.hint, /vault/);
  const me = await (await get(h, "/api/whoami", body.token)).json();
  assert.deepEqual([me.role, me.name], ["worker", "muse-2"]);
  assert.equal((await redeem(h, code)).status, 401);  // single use
  assert.equal((await post(h, "/api/enroll/codes",
    { worker: "muse-9" }, body.token)).status, 403);
  assert.equal((await get(h, "/api/enroll/status", body.token))
    .status, 403);
});

test("enroll: new code supersedes, re-enroll replaces token", async () => {
  const h = hub();
  const first = (await create(h)).code;
  const second = (await create(h)).code;
  assert.equal((await redeem(h, first)).status, 401);
  const oldToken = (await (await redeem(h, second)).json()).token;
  const newToken = (await (await redeem(h,
    (await create(h)).code)).json()).token;
  assert.notEqual(oldToken, newToken);
  assert.equal((await get(h, "/api/whoami", oldToken)).status, 401);
  assert.equal((await get(h, "/api/whoami", newToken)).status, 200);
});

test("enroll: expired code refused", async () => {
  const h = hub();
  const { code } = await create(h);
  for (const [k, v] of h.store)
    if (k.startsWith("enroll:code:"))
      h.store.set(k, { ...v, expires_at: 0 });
  assert.equal((await redeem(h, code)).status, 401);
  const status = await (await get(h, "/api/enroll/status", OWNER))
    .json();
  assert.equal(status.codes[0].state, "expired");
});

test("enroll: env token coexists and survives re-enrollment", async () => {
  const h = hub({ COORDINATOR_WORKER_TOKENS: JSON.stringify(
    { "muse-2": { token: ENV_WORKER } }) });
  const enrolled = (await (await redeem(h,
    (await create(h)).code)).json()).token;
  for (const tok of [ENV_WORKER, enrolled])
    assert.equal((await get(h, "/api/whoami", tok)).status, 200);
  const again = (await (await redeem(h,
    (await create(h)).code)).json()).token;
  assert.equal((await get(h, "/api/whoami", enrolled)).status, 401);
  assert.equal((await get(h, "/api/whoami", again)).status, 200);
  assert.equal((await get(h, "/api/whoami", ENV_WORKER)).status, 200);
});

test("enroll: caps ceiling and impersonation gate", async () => {
  const h = hub();
  const token = (await (await redeem(h,
    (await create(h, "muse-2", { capabilities: ["coding"] })).code))
    .json()).token;
  assert.equal((await post(h, "/api/claim", { worker: "muse-3" },
    token)).status, 403);
  const card = await (await post(h, "/api/workers",
    { worker: "muse-2", capabilities: ["coding", "research"] },
    token)).json();
  assert.ok(card.capabilities.includes("coding"));
  assert.ok(!card.capabilities.includes("research"));
});

test("enroll: five failures lock out even the right code", async () => {
  const h = hub();
  const { code } = await create(h);
  for (let i = 0; i < 5; i++)
    assert.equal((await redeem(h, "AAAA-AAAA")).status, 401);
  assert.equal((await redeem(h, code)).status, 429);
  // a different IP is not locked
  assert.equal((await redeem(h, code, "muse-2", "203.0.113.99"))
    .status, 200);
});

test("enroll: status, events and board hide secrets", async () => {
  const h = hub();
  const made = await create(h, "muse-2",
    { capabilities: ["coding"], max_concurrency: 8 });
  const token = (await (await redeem(h, made.code)).json()).token;
  const statusRes = await get(h, "/api/enroll/status", OWNER);
  const statusText = await statusRes.text();
  const status = JSON.parse(statusText);
  assert.equal(status.codes[0].state, "used");
  assert.equal(status.enrolled[0].worker, "muse-2");
  assert.deepEqual(status.enrolled[0].capabilities, ["coding"]);
  assert.equal(status.enrolled[0].max_concurrency, 8);
  assert.ok(!statusText.includes(token));
  assert.ok(!statusText.includes(made.code.replace("-", "")));
  const eventsText = await (await get(h, "/api/events", OWNER)).text();
  for (const want of ["enroll_code_created", "enroll_redeemed"])
    assert.ok(eventsText.includes(want), want);
  assert.ok(!eventsText.includes(token));
  assert.ok(!eventsText.includes(made.code));
  const board = await (await get(h, "/", OWNER)).text();
  for (const needle of ["id=enroll", "createSwitchPackage",
                        "loadEnrollStatus", "enroll-code"])
    assert.ok(board.includes(needle), needle);
  assert.ok(!board.includes(token));
});

test("switch-package: prompt, command, owner gate, redeemable", async () => {
  const h = hub();
  assert.equal((await post(h, "/api/enroll/switch-package",
    { worker: "muse-2", hub_url: "https://x" })).status, 401);
  assert.equal((await post(h, "/api/enroll/switch-package",
    { worker: "muse-2", hub_url: "ftp://x" }, OWNER)).status, 400);
  const r = await post(h, "/api/enroll/switch-package",
    { worker: "muse-2", hub_url: "https://hub.example.com/muse/" },
    OWNER);
  assert.equal(r.status, 201);
  const pkg = await r.json();
  assert.equal(pkg.hub_url, "https://hub.example.com/muse");
  // default host-only: no code, command carries no --code
  assert.equal(pkg.mode, "host");
  assert.equal(pkg.code, null);
  assert.ok(!pkg.command.includes("--code"));
  for (const needle of ["一键切换中枢", "只换 host", pkg.hub_url,
      "switch-hub.py", "--worker 'muse-2'", "不要贴进聊天"])
    assert.ok(pkg.prompt.includes(needle), needle);
  assert.ok(pkg.command.includes("--hub '" + pkg.hub_url + "'"));
  const r2 = await post(h, "/api/enroll/switch-package",
    { worker: "muse-2", hub_url: "https://hub.example.com/muse",
      mode: "pairing" }, OWNER);
  const pkg2 = await r2.json();
  assert.equal(pkg2.mode, "pairing");
  assert.ok(pkg2.command.includes("--code '" + pkg2.code + "'"));
  assert.equal((await redeem(h, pkg2.code)).status, 200);
  const board = await (await get(h, "/", OWNER)).text();
  for (const needle of ["一键切换包", "createSwitchPackage",
                        "enroll-prompt", "copyEnrollPrompt"])
    assert.ok(board.includes(needle), needle);
});

test("client-config: owner pushes, worker reads, version bumps", async () => {
  const h = hub();
  const r0 = await get(h, "/api/client-config", OWNER);
  assert.equal(r0.status, 200);
  assert.equal((await r0.json()).version, 0);
  assert.equal((await post(h, "/api/client-config",
    { hub_url: "https://hub.example.com/muse" })).status, 401);
  const r = await post(h, "/api/client-config",
    { hub_url: "https://hub.example.com/muse", poll_seconds: 60 },
    OWNER);
  assert.equal(r.status, 200);
  const cfg = await r.json();
  assert.equal(cfg.version, 1);
  assert.equal(cfg.hub_url, "https://hub.example.com/muse");
  const board = await (await get(h, "/", OWNER)).text();
  assert.ok(board.includes("pushClientConfig"));
});

test("preauth claim: window once, revoke, switch-package claim", async () => {
  const h = hub();
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-2" })).status, 403);
  assert.equal((await post(h, "/api/enroll/preauthorize",
    { worker: "muse-2" })).status, 401);
  const pre = await (await post(h, "/api/enroll/preauthorize",
    { worker: "muse-2", ttl_minutes: 1440, require_code: true }, OWNER)).json();
  assert.match(pre.claim_code,
    /^[0-9A-HJKMNP-TV-Z]{4}(-[0-9A-HJKMNP-TV-Z]{4}){3}$/);
  const st = await (await get(h, "/api/enroll/status", OWNER)).json();
  assert.equal(st.preauth[0].state, "pending");
  assert.ok(!JSON.stringify(st).includes(pre.claim_code));
  // worker name alone claims nothing (H1)
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-2" })).status, 403);
  const r = await post(h, "/api/enroll/claim",
    { worker: "muse-2", claim_code: pre.claim_code });
  assert.equal(r.status, 200);
  const { token } = await r.json();
  assert.ok(token.length >= 32);
  const me = await (await get(h, "/api/whoami", token)).json();
  assert.equal(me.name, "muse-2");
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-2", claim_code: pre.claim_code })).status, 403);
  const pre3 = await (await post(h, "/api/enroll/preauthorize",
    { worker: "muse-3", ttl_minutes: 60, require_code: true }, OWNER)).json();
  const rv = await (await post(h, "/api/enroll/preauthorize/revoke",
    { worker: "muse-3" }, OWNER)).json();
  assert.equal(rv.revoked, true);
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-3", claim_code: pre3.claim_code })).status, 403);
  const pkg = await (await post(h, "/api/enroll/switch-package",
    { worker: "muse-4", hub_url: "https://hub.example.com/muse",
      mode: "claim", ttl_minutes: 1440, require_code: true }, OWNER)).json();
  assert.equal(pkg.mode, "claim");
  assert.match(pkg.code,
    /^[0-9A-HJKMNP-TV-Z]{4}(-[0-9A-HJKMNP-TV-Z]{4}){3}$/);
  assert.equal(pkg.claim_code, pkg.code);
  assert.ok(pkg.command.includes("--claim"));
  assert.ok(pkg.command.includes(
    "--claim-code '" + pkg.code + "'"));
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-4" })).status, 403);
  assert.equal((await post(h, "/api/enroll/claim",
    { worker: "muse-4", claim_code: pkg.code })).status, 200);
});

test("revoke enrolled token: owner-only, token dies, board menus", async () => {
  const h = hub();
  const pre6 = await (await post(h, "/api/enroll/preauthorize",
    { worker: "muse-6" }, OWNER)).json();
  const r = await post(h, "/api/enroll/claim",
    { worker: "muse-6", code: pre6.claim_code });
  assert.equal(r.status, 200);
  const { token } = await r.json();
  assert.equal((await get(h, "/api/whoami", token)).status, 200);
  assert.equal((await post(h, "/api/enroll/revoke",
    { worker: "muse-6" }, token)).status, 403);
  const rv = await (await post(h, "/api/enroll/revoke",
    { worker: "muse-6" }, OWNER)).json();
  assert.equal(rv.revoked, true);
  assert.equal((await get(h, "/api/whoami", token)).status, 401);
  const st = await (await get(h, "/api/enroll/status", OWNER)).json();
  assert.deepEqual(st.enrolled, []);
  const rv2 = await (await post(h, "/api/enroll/revoke",
    { worker: "muse-6" }, OWNER)).json();
  assert.equal(rv2.revoked, false);
  assert.equal((await post(h, "/api/enroll/revoke",
    { worker: "bad name!" }, OWNER)).status, 400);
  const board = await (await get(h, "/", OWNER)).text();
  for (const needle of ["data-page=add-member", "data-page=members",
      "添加新 Muse", "管理 Muse", "id=add-member", "id=members",
      "enroll-claim checked", "生成添加命令", "loadMembers",
      "revokeMember", "/api/enroll/revoke"])
    assert.ok(board.includes(needle), needle);
});
