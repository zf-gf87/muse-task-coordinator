import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";

// Resource locks + schedules + board extras, Worker hub.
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
function hub() {
  const store = new Map();
  const h = new CoordinatorHub(makeState(store), {
    COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2 }, "muse-3": { token: W3 } }) });
  h.store = store;
  return h;
}
async function post(h, path, body, tok) {
  return h.fetch(new Request("https://x" + path, {
    method: "POST",
    headers: { "content-type": "application/json",
      "cf-connecting-ip": "203.0.113.7",
      ...(tok ? { authorization: "Bearer " + tok } : {}) },
    body: JSON.stringify(body) }));
}
async function get(h, path, tok) {
  return h.fetch(new Request("https://x" + path,
    { headers: tok ? { authorization: "Bearer " + tok } : {} }));
}

test("locks: claim, conflict holder, own-only, owner force", async () => {
  const h = hub();
  let r = await post(h, "/api/locks/claim",
    { resource: "src/a.py", worker: "muse-2", task_id: "t1",
      ttl: 120 }, W2);
  assert.equal(r.status, 200);
  r = await post(h, "/api/locks/claim",
    { resource: "src/a.py", worker: "muse-3" }, W3);
  assert.equal(r.status, 409);
  assert.equal((await r.json()).holder.worker, "muse-2");
  r = await post(h, "/api/locks/claim",
    { resource: "src/b.py", worker: "muse-2" }, W3);
  assert.equal(r.status, 403);
  r = await post(h, "/api/locks/release",
    { resource: "src/a.py", worker: "muse-3" }, W3);
  assert.equal(r.status, 403);
  r = await get(h, "/api/locks", W3);
  assert.equal(r.status, 200);
  assert.equal((await r.json()).locks.length, 1);
  r = await post(h, "/api/locks/release",
    { resource: "src/a.py", worker: "muse-2" }, OWNER);
  assert.equal(r.status, 200);
  assert.equal((await r.json()).released, true);
  r = await get(h, "/api/events?limit=100", OWNER);
  const types = (await r.json()).events.map(e => e.type);
  for (const t of ["lock_claimed", "lock_conflict", "lock_released"])
    assert.ok(types.includes(t), t);
});

test("schedules: owner CRUD, validation, due tick dispatches",
  async () => {
    const h = hub();
    let r = await post(h, "/api/schedules",
      { title: "巡检", prompt: "查健康", interval_minutes: 60 }, W2);
    assert.equal(r.status, 403);
    r = await post(h, "/api/schedules",
      { title: "巡检", prompt: "查健康", interval_minutes: 1,
        assigned_worker: "muse-2" }, OWNER);
    assert.equal(r.status, 201);
    const sid = (await r.json()).schedule.id;
    r = await post(h, "/api/schedules",
      { title: "x", prompt: "y", interval_minutes: 0 }, OWNER);
    assert.equal(r.status, 400);
    // backdate next_run_at, then any authenticated request ticks
    const list = h.store.get("extras:schedules");
    list[0].next_run_at = Date.now() / 1000 - 10;
    h.store.set("extras:schedules", list);
    h._schedTickAt = 0;
    r = await get(h, "/api/tasks", OWNER);
    assert.equal(r.status, 200);
    const tasks = (await r.json()).tasks;
    assert.equal(tasks.length, 1);
    assert.equal(tasks[0].title, "巡检");
    assert.equal(tasks[0].assigned_worker, "muse-2");
    r = await post(h, "/api/schedules/delete", { id: sid }, OWNER);
    assert.equal((await r.json()).deleted, true);
  });

test("board: dag, activity, locks, schedules sections", async () => {
  const h = hub();
  const r = await get(h, "/", OWNER);
  assert.equal(r.status, 200);
  const html = await r.text();
  for (const needle of ["id=dag", "id=activity", "id=locks-list",
      "id=schedules-list", "loadDag", "pollActivity", "loadLocks",
      "createSchedule", "data-page=dag", "data-page=activity",
      "Dependency graph", "Live activity"])
    assert.ok(html.includes(needle), needle);
});

test("board: inline JS parses and CSP allows fetch", async () => {
  const h = hub();
  const r = await get(h, "/", OWNER);
  assert.equal(r.status, 200);
  const csp = r.headers.get("content-security-policy") || "";
  assert.ok(csp.includes("connect-src 'self'"), csp);
  assert.ok(csp.includes("default-src 'none'"), csp);
  const html = await r.text();
  const scripts = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)]
    .map(m => m[1]).filter(x => x.trim());
  assert.ok(scripts.length >= 2);
  for (const js of scripts) new Function(js);  // syntax check only
  assert.ok(!html.includes("''+escHtml"), "broken quoting pattern");
  assert.ok(html.includes('data-act="prio"'));
  assert.ok(html.includes("weekly_free_quota_percent"));
  assert.ok(html.includes('data-en="Free quota"'));
  assert.ok(html.includes('data-en="New Muse name"'));
});
