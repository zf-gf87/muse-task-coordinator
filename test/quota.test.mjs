import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";
function hub() {
  const store = new Map();
  const storage = {
    get: async k => Array.isArray(k) ? new Map(k.filter(x => store.has(x)).map(x => [x, structuredClone(store.get(x))])) : structuredClone(store.get(k)),
    put: async (k, v) => { for (const [key, val] of Object.entries(
      typeof k === "object" ? k : { [k]: v })) store.set(key, structuredClone(val)); },
    delete: async k => { for (const key of [].concat(k)) store.delete(key); },
    list: async ({ prefix = "" } = {}) => new Map([...store.entries()]
      .filter(([k]) => k.startsWith(prefix)).map(([k, v]) => [k, structuredClone(v)])),
  };
  return new CoordinatorHub({ storage }, { ALLOW_NO_AUTH: "1" });
}
const post = (h, path, body) => h.fetch(new Request("https://localhost" + path, {
  method: "POST", headers: { "content-type": "application/json" },
  body: JSON.stringify(body) }));
test("weekly free quota: high first, low/zero yield, order reported", async () => {
  const h = hub();
  for (const [worker, pct] of [["low", 10], ["high", 90], ["zero", 0]])
    assert.equal((await post(h, "/api/workers", { worker,
      capabilities: ["coding"], weekly_free_quota_percent: pct })).status, 201);
  assert.equal((await post(h, "/api/workers", { worker: "bad",
    weekly_free_quota_percent: "80" })).status, 400);
  await post(h, "/api/tasks", { title: "A", prompt: "p",
    required_capabilities: ["coding"] });
  assert.equal((await post(h, "/api/claim", { worker: "low" })).status, 204);
  assert.equal((await post(h, "/api/claim", { worker: "zero" })).status, 204);
  const claim = await (await post(h, "/api/claim", { worker: "high" })).json();
  assert.equal(claim.task.title, "A"); assert.equal(claim.task.status, "running");
  const workers = (await (await h.fetch(
    new Request("https://localhost/api/workers"))).json()).workers;
  assert.deepEqual(workers.map(w => [w.name, w.quota_tier, w.dispatch_rank]),
    [["high", "high", 1], ["low", "low", 2], ["zero", "exhausted", 3]]);
  const summary = await (await h.fetch(
    new Request("https://localhost/api/summary"))).json();
  assert.equal(summary.workers.dispatch_order[0].name, "high");
});

test("new percent with expired old reset stays unknown (Python parity)", async () => {
  const h = hub();
  const nowSec = Date.now() / 1000;
  const tierOf = async (name) => (await (await h.fetch(
    new Request("https://localhost/api/workers"))).json())
    .workers.find(w => w.name === name);
  // 90% reported with a reset already in the past: unknown
  await post(h, "/api/workers", { worker: "w", capabilities: ["coding"],
    weekly_free_quota_percent: 90,
    weekly_free_quota_resets_at: nowSec - 10 });
  assert.equal((await tierOf("w")).quota_tier, "unknown");
  // a fresh percent-only report keeps the expired reset: the
  // tier stays unknown until a future reset is reported, and a
  // low-quota worker does not yield to it
  await post(h, "/api/workers", { worker: "w",
    weekly_free_quota_percent: 95 });
  const w = await tierOf("w");
  assert.equal(w.quota_tier, "unknown");
  assert.equal(w.weekly_free_quota_percent, 95);
  await post(h, "/api/workers", { worker: "low",
    capabilities: ["coding"], weekly_free_quota_percent: 10 });
  await post(h, "/api/tasks", { title: "A", prompt: "p",
    required_capabilities: ["coding"] });
  assert.equal((await post(h, "/api/claim", { worker: "low" })).status,
    200);
  // reporting a future reset (percent retained) restores high
  await post(h, "/api/workers", { worker: "w",
    weekly_free_quota_resets_at: nowSec + 86400 });
  assert.equal((await tierOf("w")).quota_tier, "high");
});

test("exhausted never starves: alone and directed claim at once", async () => {
  // Only worker left, at 0%: claims immediately.
  let h = hub();
  await post(h, "/api/workers", { worker: "zero",
    capabilities: ["coding"], weekly_free_quota_percent: 0 });
  await post(h, "/api/tasks", { title: "A", prompt: "p",
    required_capabilities: ["coding"] });
  let claim = await (await post(h, "/api/claim",
    { worker: "zero" })).json();
  assert.equal(claim.task.title, "A");
  // Directed to the exhausted worker: no yield to high.
  h = hub();
  for (const [worker, pct] of [["zero", 0], ["high", 90]])
    await post(h, "/api/workers", { worker,
      capabilities: ["coding"], weekly_free_quota_percent: pct });
  await post(h, "/api/tasks", { title: "D", prompt: "p",
    required_capabilities: ["coding"], assigned_worker: "zero" });
  claim = await (await post(h, "/api/claim",
    { worker: "zero" })).json();
  assert.equal(claim.task.title, "D");
});

test("owner priority beats quota, default zero is random", async () => {
  const h = hub();
  for (const [worker, pct] of [["boss", 0], ["hand", 90]])
    await post(h, "/api/workers", { worker,
      capabilities: ["coding"], weekly_free_quota_percent: pct });
  const set = await post(h, "/api/workers/priority",
    { worker: "boss", priority: 10 });
  assert.equal(set.status, 200);
  assert.equal((await set.json()).dispatch_priority, 10);
  // Self-register cannot raise own priority.
  const reg = await (await post(h, "/api/workers", { worker: "hand",
    capabilities: ["coding"], dispatch_priority: 99 })).json();
  assert.equal(reg.dispatch_priority, 0);
  await post(h, "/api/tasks", { title: "A", prompt: "p",
    required_capabilities: ["coding"] });
  assert.equal((await post(h, "/api/claim",
    { worker: "hand" })).status, 204);  // yields to priority
  const claim = await (await post(h, "/api/claim",
    { worker: "boss" })).json();
  assert.equal(claim.task.title, "A");
  // Equal members: dispatch order is not fixed by name.
  const h2 = hub();
  for (const worker of ["aaa", "bbb"])
    await post(h2, "/api/workers", { worker,
      capabilities: ["coding"], weekly_free_quota_percent: 90 });
  const firsts = new Set();
  for (let i = 0; i < 30; i++) {
    const workers = (await (await h2.fetch(
      new Request("https://localhost/api/workers"))).json()).workers;
    firsts.add(workers[0].name);
  }
  assert.equal(firsts.size, 2);
});
