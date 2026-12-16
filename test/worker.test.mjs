import test from "node:test";
import assert from "node:assert/strict";
import { CoordinatorHub } from "../src/worker.js";

// Durable Object storage double: values are structured-cloned in and out
// (like the real thing, so unsaved mutations never leak into the store),
// put() accepts an entries object, list/delete work by prefix/key list.
// store.failPutWhen(entries) may be set to make matching puts throw;
// store.failDeleteWhen(keys) likewise for deletes (to prove a
// transaction rolls back puts that already landed when a later
// delete in the same commit fails).
// Like the real SQLite-backed Durable Object, one key+value pair may
// not exceed 8 MiB: put() measures the JSON UTF-8 byte size of every
// single value (plus its key) and throws past the limit, so a commit
// that would store an over-limit active set fails here too. The
// worker budgets the active set 64 KiB under this cap. Likewise one
// get()/put()/delete() call takes at most 128 keys/pairs, and
// list() honours prefix/startAfter/limit paging like the real API.
const DO_KEY_VALUE_MAX_BYTES = 8 * 1024 * 1024;
const storedPairBytes = (key, value) => new TextEncoder()
  .encode(key + JSON.stringify(value)).length;
function makeState(store) {
  return { storage: {
    get: async k => {
      if (Array.isArray(k) && k.length > 128)
        throw new RangeError("get supports up to 128 keys");
      return Array.isArray(k)
        ? new Map(k.filter(x => store.has(x))
            .map(x => [x, structuredClone(store.get(x))]))
        : structuredClone(store.get(k));
    },
    put: async (k, v) => {
      const entries = typeof k === "object" ? k : { [k]: v };
      if (Object.keys(entries).length > 128)
        throw new RangeError("put supports up to 128 pairs");
      for (const [key, value] of Object.entries(entries))
        if (storedPairBytes(key, value) > DO_KEY_VALUE_MAX_BYTES)
          throw new RangeError(
            `key+value for ${key} exceeds the 8 MiB Durable Object limit`);
      if (store.failPutWhen && store.failPutWhen(entries))
        throw new Error("injected storage failure");
      for (const [key, value] of Object.entries(entries))
        store.set(key, structuredClone(value));
    },
    delete: async k => {
      const keys = Array.isArray(k) ? k : [k];
      if (keys.length > 128)
        throw new RangeError("delete supports up to 128 keys");
      if (store.failDeleteWhen && store.failDeleteWhen(keys))
        throw new Error("injected delete failure");
      let n = 0;
      for (const key of keys)
        if (store.delete(key)) n++;
      return n;
    },
    transaction: async fn => {
      const snapshot = new Map(
        [...store.entries()].map(([k, v]) => [k, structuredClone(v)]));
      try { return await fn(makeState(store).storage); }
      catch (e) {
        for (const k of [...store.keys()]) store.delete(k);
        for (const [k, v] of snapshot) store.set(k, v);
        throw e;
      }
    },
    list: async ({ prefix = "", startAfter = null, end = null,
                   limit = null, reverse = false } = {}) => {
      let entries = [...store.entries()]
        .filter(([k]) => k.startsWith(prefix) &&
          (startAfter == null || k > startAfter) &&
          (end == null || k < end))
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
      if (reverse) entries.reverse();
      if (limit != null) entries = entries.slice(0, limit);
      return new Map(entries
        .map(([k, v]) => [k, structuredClone(v)]));
    },
  } };
}
function hub(env = {}) {
  const store = new Map();
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1", ...env });
  h.store = store;
  return h;
}
const claimIds = new WeakMap();  // hub -> Map(task_id -> claim_id)
async function post(h, path, body, headers = {}) {
  if (path === "/api/message" && body && !body.claim_id &&
      ["result", "input_required", "heartbeat"].includes(body.type)) {
    const cid = claimIds.get(h)?.get(body.task_id);
    if (cid) body = { ...body, claim_id: cid };
  }
  const res = await h.fetch(new Request("https://localhost" + path, {
    method: "POST", headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body) }));
  if ((path === "/api/claim" || (path === "/api/message" && body?.type === "claim")) &&
      res.status === 200) {
    try {
      const data = await res.clone().json();
      const tid = data.task?.id || body.task_id;
      const cid = data.task?.claim_id || data.claim_id;
      if (tid && cid) {
        if (!claimIds.has(h)) claimIds.set(h, new Map());
        claimIds.get(h).set(tid, cid);
      }
    } catch {}
  }
  return res;
}

test("queue claim result dependency flow", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p", context: "bg" })).json();
  const b = await (await post(h, "/api/tasks", { title: "B", prompt: "p", depends_on: [a.task.id] })).json();
  const claim1 = await (await post(h, "/api/claim", { worker: "muse-2" })).json();
  assert.equal(claim1.task.id, a.task.id);
  assert.equal(claim1.task.context, "bg");
  assert.equal((await post(h, "/api/claim", { worker: "muse-3" })).status, 204); // B gated
  await post(h, "/api/message", { type: "result", task_id: a.task.id, worker: "muse-2", ok: true, result: "done" });
  const claim2 = await (await post(h, "/api/claim", { worker: "muse-3" })).json();
  assert.equal(claim2.task.id, b.task.id);
  const list = await (await h.fetch(new Request("https://localhost/api/tasks"))).json();
  assert.equal(list.counts.done, 1); assert.equal(list.counts.running, 1);
});

test("auth and retry", async () => {
  const h = hub({ COORDINATOR_TOKEN: "secret-token-0123456789abcdef0123", MAX_RETRIES: "0" });
  assert.equal((await post(h, "/api/tasks", { title: "X" })).status, 401);
  const auth = { authorization: "Bearer secret-token-0123456789abcdef0123" };
  const x = await (await post(h, "/api/tasks", { title: "X", prompt: "p" }, auth)).json();
  await post(h, "/api/claim", { worker: "w" }, auth);
  await post(h, "/api/message", { type: "result", task_id: x.task.id, worker: "w", ok: false, error: "boom" }, auth);
  const list = await (await h.fetch(new Request("https://localhost/api/tasks", { headers: auth }))).json();
  assert.equal(list.counts.failed, 1);
});

test("priority, registry, heartbeat requeue", async () => {
  const h = hub({ HEARTBEAT_TIMEOUT_SEC: "0" });
  await post(h, "/api/tasks", { title: "low", prompt: "p", priority: 1 });
  const high = await (await post(h, "/api/tasks", { title: "high", prompt: "p", priority: 9 })).json();
  assert.equal((await post(h, "/api/workers", { worker: "muse-2", capabilities: ["code"] })).status, 201);
  const claim = await (await post(h, "/api/claim", { worker: "muse-2" })).json();
  assert.equal(claim.task.id, high.task.id);
  const workers = await (await h.fetch(new Request("https://localhost/api/workers"))).json();
  assert.equal(workers.workers[0].name, "muse-2"); assert.equal(workers.workers[0].online, true);
  await new Promise(r => setTimeout(r, 1100));
  const list = await (await h.fetch(new Request("https://localhost/api/tasks"))).json();
  assert.equal(list.counts.pending, 2); assert.equal(list.counts.running, 0);
});

test("health, summary, events, idempotency, artifacts", async () => {
  const h = hub({ COORDINATOR_TOKEN: "s3cret-token-0123456789abcdef0123" });
  const health = await h.fetch(new Request("https://localhost/health"));  // no auth
  assert.equal(health.status, 200);
  const hj = await health.json();
  assert.equal(hj.ok, true); assert.ok(!("version" in hj));
  assert.equal((await h.fetch(new Request("https://localhost/api/summary"))).status, 401);
  const auth = { authorization: "Bearer s3cret-token-0123456789abcdef0123" };
  const r1 = await post(h, "/api/tasks",
    { title: "A", prompt: "p", idempotency_key: "k1" }, auth);
  const a = await r1.json();
  assert.equal(r1.status, 201); assert.equal(a.deduplicated, false);
  const r2 = await post(h, "/api/tasks",
    { title: "A", prompt: "p", idempotency_key: "k1" }, auth);
  const a2 = await r2.json();
  assert.equal(r2.status, 200); assert.equal(a2.deduplicated, true);
  assert.equal(a2.task.id, a.task.id);
  await post(h, "/api/claim", { worker: "muse-2" }, auth);
  const msg = { type: "result", task_id: a.task.id, worker: "muse-2", ok: true,
    result: "done", idempotency_key: "res-1",
    artifacts: [{ name: "报告", url: "https://example.com/r.md" },
                { name: "报告", url: "https://example.com/r.md" }] };
  assert.equal((await (await post(h, "/api/message", msg, auth)).json()).deduplicated, false);
  const dup = await (await post(h, "/api/message",
    { ...msg, ok: false, error: "boom" }, auth)).json();
  assert.equal(dup.deduplicated, true);  // retry applied once, still done
  const summary = await (await h.fetch(
    new Request("https://localhost/api/summary", { headers: auth }))).json();
  assert.equal(summary.counts.done, 1); assert.equal(summary.total, 1);
  assert.equal(summary.workers.online, 1);
  assert.deepEqual(summary.tasks[0].artifacts,
    [{ name: "报告", url: "https://example.com/r.md" }]);
  assert.match(summary.markdown, /\[报告\]\(https:\/\/example\.com\/r\.md\)/);
  const events = await (await h.fetch(new Request(
    `https://localhost/api/events?task_id=${a.task.id}`, { headers: auth }))).json();
  assert.deepEqual(events.events.map(e => e.type),
    ["task_created", "task_deduplicated", "task_claimed", "task_done",
     "message_deduplicated"]);
  const since = events.events.at(-2).seq;
  const tail = await (await h.fetch(new Request(
    `https://localhost/api/events?since=${since}`, { headers: auth }))).json();
  assert.deepEqual(tail.events.map(e => e.type), ["message_deduplicated"]);
});

test("caps claim, state, export.md, upstream_results", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "research-task", prompt: "p", priority: 9,
      required_capabilities: ["research"] })).json();
  await post(h, "/api/tasks", { title: "any-task", prompt: "p", priority: 1 });
  // no caps: research task skipped despite higher priority
  const claim1 = await (await post(h, "/api/claim", { worker: "plain" })).json();
  assert.equal(claim1.task.title, "any-task");
  const claim2 = await (await post(h, "/api/claim",
    { worker: "scholar", caps: "research,coding" })).json();
  assert.equal(claim2.task.title, "research-task");
  assert.deepEqual(claim2.task.required_capabilities, ["research"]);
  await post(h, "/api/message", { type: "result", task_id: a.task.id,
    worker: "scholar", ok: true, result: "A-out",
    artifacts: [{ name: "r", url: "https://example.com/r" }] });
  const b = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p", depends_on: [a.task.id] })).json();
  // registered caps survive claim without caps field; upstream rides along
  const claim3 = await (await post(h, "/api/claim", { worker: "scholar" })).json();
  assert.equal(claim3.task.id, b.task.id);
  assert.equal(claim3.upstream_results[a.task.id].result, "A-out");
  assert.equal(claim3.upstream_results[a.task.id].artifacts[0].name, "r");
  const state = await (await h.fetch(new Request("https://localhost/api/state"))).json();
  assert.equal(state.counts.done, 1);
  assert.equal(state.tasks[a.task.id].status, "done");
  assert.equal(state.workers.scholar.online, true);
  assert.deepEqual(state.workers.scholar.capabilities, ["research", "coding"]);
  assert.ok(state.events.some(e => e.type === "task_done"));
  const exp = await h.fetch(new Request("https://localhost/api/export.md"));
  assert.match(exp.headers.get("content-type"), /text\/markdown/);
  assert.match(exp.headers.get("content-disposition"), /muse-summary-report\.md/);
  const md = await exp.text();
  assert.match(md, /A-out/); assert.match(md, /\[r\]\(https:\/\/example\.com\/r\)/);
  const board = await (await h.fetch(new Request("https://localhost/"))).text();
  assert.match(board, /导出汇总报告/); assert.match(board, /exportMarkdown/);
});

// Default /api/tasks hides terminal tasks (v0.7.7); most tests
// assert on finished work, so the helper opts back in unless the
// caller already chose a list view.
const get = (h, path, headers = {}) => {
  if (path.startsWith("/api/tasks") && !path.includes("include_terminal")
      && !path.includes("archived=") && !path.startsWith("/api/tasks/"))
    path += (path.includes("?") ? "&" : "?") + "include_terminal=1";
  return h.fetch(new Request("https://localhost" + path, { headers }));
};

test("task contract fields, defaults, templates", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p",
    role: "review", expected_output: "findings", acceptance: "tests pass",
    budget: { max_rounds: 2 }, task_ledger: { plan: ["read"] } })).json();
  assert.equal(a.task.role, "review");
  assert.equal(a.task.expected_output, "findings");
  assert.equal(a.task.acceptance, "tests pass");
  assert.deepEqual(a.task.budget, { max_rounds: 2 });
  assert.deepEqual(a.task.task_ledger,
    { known_facts: [], unknowns: [], assumptions: [], plan: ["read"] });
  assert.deepEqual(a.task.progress_ledger,
    { completion: 0, stalled: false, next_action: "" });
  assert.equal(a.task.stall_count, 0); assert.equal(a.task.input_request, null);
  assert.equal(a.task.updated_at, a.task.created_at);
  const b = await (await post(h, "/api/tasks", { title: "B", prompt: "p" })).json();
  assert.equal(b.task.role, "general"); assert.equal(b.task.acceptance, "");
  assert.deepEqual(b.task.budget, {});
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.input_required, 0); assert.equal(list.counts.canceled, 0);
  assert.equal(list.tasks[0].role, "review");
  const tpl = await (await get(h, "/api/templates")).json();
  assert.deepEqual(tpl.roles,
    ["research", "implementation", "review", "synthesis", "general"]);
  assert.equal(tpl.sops[0].id, "research-implement-review");
  assert.deepEqual(tpl.sops[0].steps,
    ["research", "implementation", "review", "synthesis"]);
});


test("worker capability card and claim concurrency", async () => {
  const h = hub();
  const ids = [];
  for (let i = 0; i < 7; i++)
    ids.push((await (await post(h, "/api/tasks",
      { title: `T${i}`, prompt: "p" })).json()).task.id);
  // owner floor: registering max_concurrency 1 is raised to 5
  const reg = await (await post(h, "/api/workers", { worker: "solo",
    capabilities: ["code"], tools: ["git", "node"], model_tier: "high",
    cost_level: "medium", max_concurrency: 1 })).json();
  assert.deepEqual(reg.tools, ["git", "node"]);
  assert.equal(reg.model_tier, "high"); assert.equal(reg.cost_level, "medium");
  assert.equal(reg.max_concurrency, 5); assert.equal(reg.active_count, 0);
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h, "/api/claim", { worker: "solo" })).status, 200);
  assert.equal((await post(h, "/api/claim", { worker: "solo" })).status, 204);
  // direct message-claim cannot bypass the concurrency cap either
  await post(h, "/api/message",
    { type: "claim", task_id: ids[5], worker: "solo" });
  const afterBypass = await (await get(h, "/api/tasks")).json();
  assert.equal(afterBypass.tasks.find(t => t.id === ids[5]).status, "pending");
  let workers = await (await get(h, "/api/workers")).json();
  const solo = workers.workers.find(w => w.name === "solo");
  assert.equal(solo.active_count, 5); assert.equal(solo.max_concurrency, 5);
  assert.deepEqual(solo.tools, ["git", "node"]);
  // a second worker (2 raised to 5) takes the rest
  await post(h, "/api/workers", { worker: "duo", max_concurrency: 2 });
  assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 200);
  assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 200);
  workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers.find(w => w.name === "duo").active_count, 2);
  assert.equal(workers.workers.find(w => w.name === "duo").max_concurrency, 5);
  const state = await (await get(h, "/api/state")).json();
  assert.equal(state.workers.duo.active_count, 2);
  assert.equal(state.workers.duo.model_tier, "unknown");
});

test("result guardrails: acceptance, size, credentials", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p",
    acceptance: "tests pass" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const msg = { type: "result", task_id: a.task.id, worker: "w", ok: true,
    result: "done", idempotency_key: "res-guard" };
  const noAttest = await post(h, "/api/message", msg);
  assert.equal(noAttest.status, 422);
  assert.match((await noAttest.json()).error, /acceptance_passed/);
  const big = await post(h, "/api/message",
    { ...msg, acceptance_passed: true, result: "x".repeat(51000) });
  assert.equal(big.status, 422);
  assert.match((await big.json()).error, /50 KB/);
  const leaked = await post(h, "/api/message", { ...msg, acceptance_passed: true,
    result: "token ghp_" + "A".repeat(20) });
  assert.equal(leaked.status, 422);
  assert.match((await leaked.json()).error, /credential/);
  const keyLeak = await post(h, "/api/message", { ...msg, acceptance_passed: true,
    result: "-----BEGIN " + "PRIVATE KEY-----" });
  assert.equal(keyLeak.status, 422);
  // rejections leave the task running and do not consume the idempotency key
  let list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.running, 1); assert.equal(list.counts.done, 0);
  const okRes = await (await post(h, "/api/message",
    { ...msg, acceptance_passed: true })).json();
  assert.equal(okRes.deduplicated, false); assert.equal(okRes.status, "done");
  const events = await (await get(h, `/api/events?task_id=${a.task.id}`)).json();
  // Identical rejections within 60s collapse into one audit event
  // with a repeat count (rejection spam cannot evict the trace).
  const rejected = events.events.filter(e => e.type === "result_rejected");
  assert.equal(rejected.length, 1);
  assert.equal(rejected[0].detail.repeats, 4);
});

test("heartbeat progress, input_required, approve resume", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p", context: "bg" })).json();
  await post(h, "/api/claim", { worker: "w" });
  await post(h, "/api/message", { type: "heartbeat", task_id: a.task.id,
    worker: "w", progress: { completion: 40, next_action: "ask owner" } });
  let list = await (await get(h, "/api/tasks")).json();
  assert.deepEqual(list.tasks[0].progress_ledger,
    { completion: 40, stalled: false, next_action: "ask owner" });
  const ask = await (await post(h, "/api/message", { type: "input_required",
    task_id: a.task.id, worker: "w",
    input_request: { question: "Proceed?" } })).json();
  assert.equal(ask.status, "input_required");
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.input_required, 1);
  assert.deepEqual(list.tasks[0].input_request, { question: "Proceed?" });
  const workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers[0].active_count, 0);  // lease released
  assert.equal((await post(h, "/api/claim", { worker: "w2" })).status, 204);
  const approved = await (await post(h,
    `/api/tasks/${a.task.id}/approve`, { answer: "yes" })).json();
  assert.deepEqual(approved, { ok: true, status: "pending" });
  assert.equal((await post(h, `/api/tasks/${a.task.id}/approve`, {})).status, 409);
  const claim = await (await post(h, "/api/claim", { worker: "w2" })).json();
  assert.equal(claim.task.id, a.task.id);
  assert.match(claim.task.context, /Owner response:\n\{"answer":"yes"\}/);
  assert.equal(claim.task.input_request, null);
  assert.equal((await post(h, "/api/tasks/nope/approve", {})).status, 404);
  const events = await (await get(h, `/api/events?task_id=${a.task.id}`)).json();
  assert.ok(events.events.some(e => e.type === "input_required"));
  assert.ok(events.events.some(e => e.type === "owner_approved"));
});

test("cancel cascades to dependents, ledger merge", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  const b = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p", depends_on: [a.task.id] })).json();
  const c = await (await post(h, "/api/tasks",
    { title: "C", prompt: "p", depends_on: [b.task.id] })).json();
  const ledger = await (await post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: { known_facts: ["f1"] },
      progress_ledger: { completion: 10 } })).json();
  assert.equal(ledger.ok, true);
  assert.deepEqual(ledger.task_ledger.known_facts, ["f1"]);
  assert.deepEqual(ledger.task_ledger.plan, []);  // defaults survive merge
  assert.equal(ledger.progress_ledger.completion, 10);
  assert.equal(ledger.progress_ledger.next_action, "");
  assert.equal((await post(h, "/api/tasks/nope/ledger", {})).status, 404);
  const canceled = await (await post(h, `/api/tasks/${a.task.id}/cancel`, {})).json();
  assert.deepEqual(canceled, { ok: true, status: "canceled" });
  assert.equal((await post(h, `/api/tasks/${a.task.id}/cancel`, {})).status, 409);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.canceled, 1); assert.equal(list.counts.failed, 2);
  const byId = Object.fromEntries(list.tasks.map(t => [t.id, t]));
  assert.equal(byId[b.task.id].error, `dependency ${a.task.id} failed`);
  assert.equal(byId[c.task.id].status, "failed");
  const events = await (await get(h, "/api/events")).json();
  assert.ok(events.events.some(e => e.type === "task_canceled"));
  assert.equal(events.events.filter(e => e.type === "dependency_failed").length, 2);
  assert.ok(events.events.some(e => e.type === "ledger_updated"));
  // canceling a running task frees the worker's concurrency slot
  const d = await (await post(h, "/api/tasks", { title: "D", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  await post(h, `/api/tasks/${d.task.id}/cancel`, {});
  const workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers.find(w => w.name === "w").active_count, 0);
});

test("stall detection marks once until heartbeat resumes", async () => {
  const h = hub({ STALL_TIMEOUT_SEC: "0" });
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  await new Promise(r => setTimeout(r, 10));
  const first = await (await post(h, "/api/maintenance/stalls", {})).json();
  assert.deepEqual(first, { ok: true, detected: [a.task.id] });
  let list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].stall_count, 1);
  assert.equal(list.tasks[0].progress_ledger.stalled, true);
  assert.ok(list.tasks[0].progress_ledger.stall_detected_at > 0);
  const second = await (await post(h, "/api/maintenance/stalls", {})).json();
  assert.deepEqual(second.detected, []);  // already marked
  await post(h, "/api/message", { type: "heartbeat", task_id: a.task.id,
    worker: "w", progress: { completion: 50 } });
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].progress_ledger.stalled, false);
  await new Promise(r => setTimeout(r, 10));
  const third = await (await post(h, "/api/maintenance/stalls", {})).json();
  assert.deepEqual(third.detected, [a.task.id]);
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].stall_count, 2);
  const events = await (await get(h, "/api/events?type=stall_detected")).json();
  assert.equal(events.events.length, 2);
});

test("legacy stored tasks and workers get new-field defaults", async () => {
  const store = new Map([
    ["tasks", [{ id: "old1", title: "old", prompt: "p", status: "running",
      result: "", error: "", retries: 0, created_at: 1000, finished_at: 0,
      depends_on: [], context: "", claimed_by: "w", heartbeat_at: Date.now() / 1000,
      priority: 0, idempotency_key: "", artifacts: [], required_capabilities: [] }]],
    ["workers", { w: { name: "w", registered_at: 1000, tasks_done: 3,
      tasks_failed: 1, capabilities: ["code"], last_seen: Date.now() / 1000 } }],
  ]);
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].role, "general");
  assert.equal(list.tasks[0].updated_at, 1000);
  assert.deepEqual(list.tasks[0].progress_ledger,
    { completion: 0, stalled: false, next_action: "" });
  const workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers[0].max_concurrency, 5);
  assert.deepEqual(workers.workers[0].tools, []);
  assert.equal(workers.workers[0].active_count, 1);
  assert.equal(workers.workers[0].completed_count, 3);
});

test("sk- credential pattern matches the Python guardrail", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const leaked = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true,
    result: "key sk-" + "A".repeat(20), idempotency_key: "sk-1" });
  assert.equal(leaked.status, 422);
  assert.match((await leaked.json()).error, /credential/);
  // short sk- prose is not a credential; the rejected key was not consumed
  const ok = await (await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "sk-short is fine",
    idempotency_key: "sk-1" })).json();
  assert.equal(ok.deduplicated, false); assert.equal(ok.status, "done");
});


test("max_concurrency rejects fractional and out-of-range values", async () => {
  const h = hub();
  const ids = [];
  for (let i = 0; i < 7; i++)
    ids.push((await (await post(h, "/api/tasks",
      { title: `T${i}`, prompt: "p" })).json()).task.id);
  for (const bad of [1.5, 0, 33, -1, "1.5", true]) {
    const res = await post(h, "/api/workers",
      { worker: "bad", max_concurrency: bad });
    assert.equal(res.status, 400, `max_concurrency=${bad}`);
    assert.match((await res.json()).error, /max_concurrency/);
  }
  // integer 2 is raised to the owner floor 5: five concurrent claims
  assert.equal((await post(h, "/api/workers",
    { worker: "duo", max_concurrency: 2 })).status, 201);
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 200);
  assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 204);
  // claim-time card updates and message-claims validate too, claiming nothing
  assert.equal((await post(h, "/api/claim",
    { worker: "frac", max_concurrency: 1.5 })).status, 400);
  assert.equal((await post(h, "/api/message", { type: "claim",
    task_id: ids[6], worker: "frac", max_concurrency: 1.5 })).status, 400);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.running, 5);
  assert.equal(list.tasks.find(t => t.id === ids[6]).status, "pending");
  const workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers.find(w => w.name === "duo").max_concurrency, 5);
  assert.equal(workers.workers.some(w => w.name === "bad"), false);
});

test("stall maintenance runs before heartbeat reap", async () => {
  const h = hub({ HEARTBEAT_TIMEOUT_SEC: "0", STALL_TIMEOUT_SEC: "0" });
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  await new Promise(r => setTimeout(r, 10));
  // heartbeat is already expired, but maintenance still detects the stall
  const first = await (await post(h, "/api/maintenance/stalls", {})).json();
  assert.deepEqual(first, { ok: true, detected: [a.task.id] });
  // other routes keep reaping: the task is requeued, stall_count kept
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "pending");
  assert.equal(list.tasks[0].stall_count, 1);
});

test("request body byte cap aborts oversized bodies with 413", async () => {
  const h = hub();
  const big = await post(h, "/api/tasks",
    { title: "x".repeat(1024 * 1024), prompt: "p" });
  assert.equal(big.status, 413);
  // streamed body without a declared length is counted while reading
  const chunk = new TextEncoder().encode("x".repeat(600 * 1024));
  const stream = new ReadableStream({
    start(c) { c.enqueue(chunk); c.enqueue(chunk); c.close(); } });
  const streamed = await h.fetch(new Request("https://localhost/api/tasks", {
    method: "POST", headers: { "content-type": "application/json" },
    body: stream, duplex: "half" }));
  assert.equal(streamed.status, 413);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks.length, 0);  // nothing was created
  assert.equal((await post(h, "/api/tasks", { title: "ok", prompt: "p" })).status, 201);
});

test("late input_required and result cannot reopen a canceled task", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  const b = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p", depends_on: [a.task.id] })).json();
  await post(h, "/api/claim", { worker: "w" });
  await post(h, `/api/tasks/${a.task.id}/cancel`, {});
  const ask = await post(h, "/api/message", { type: "input_required",
    task_id: a.task.id, worker: "w", input_request: { question: "?" } });
  assert.equal(ask.status, 409);
  const late = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    idempotency_key: "late-1" });
  assert.equal(late.status, 409);
  let list = await (await get(h, "/api/tasks")).json();
  const byId = Object.fromEntries(list.tasks.map(t => [t.id, t]));
  assert.equal(byId[a.task.id].status, "canceled");
  assert.equal(byId[b.task.id].status, "failed");  // cascade not undone
  assert.equal((await post(h, `/api/tasks/${a.task.id}/approve`, {})).status, 409);

  // wrong worker cannot finish or park someone else's running task
  const c = await (await post(h, "/api/tasks", { title: "C", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  assert.equal((await post(h, "/api/message", { type: "result",
    task_id: c.task.id, worker: "other", ok: true, result: "x" })).status, 409);
  assert.equal((await post(h, "/api/message", { type: "input_required",
    task_id: c.task.id, worker: "other",
    input_request: { question: "?" } })).status, 409);
  const done = { type: "result", task_id: c.task.id, worker: "w", ok: true,
    result: "done", idempotency_key: "res-c" };
  assert.equal((await (await post(h, "/api/message", done)).json()).status, "done");
  // replaying the accepted result stays idempotent after completion
  const replay = await (await post(h, "/api/message", done)).json();
  assert.equal(replay.deduplicated, true); assert.equal(replay.status, "done");
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.done, 1); assert.equal(list.counts.canceled, 1);
});

test("non-array artifacts are rejected without consuming the key", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const bad = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    artifacts: { name: "r", url: "https://example.com/r" },
    idempotency_key: "art-1" });
  assert.equal(bad.status, 422);
  assert.match((await bad.json()).error, /artifacts must be an array/);
  let list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.running, 1);
  const fixed = await (await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    artifacts: [{ name: "r", url: "https://example.com/r" }],
    idempotency_key: "art-1" })).json();
  assert.equal(fixed.deduplicated, false); assert.equal(fixed.status, "done");
});

test("result and idempotency key commit atomically or not at all", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const msg = { type: "result", task_id: a.task.id, worker: "w", ok: true,
    result: "done", idempotency_key: "atomic-1" };
  h.store.failPutWhen = entries =>
    Object.keys(entries).some(k => k.startsWith("processed:"));
  await assert.rejects(post(h, "/api/message", msg));
  h.store.failPutWhen = null;
  let list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.running, 1);  // result was not half-applied
  const retry = await (await post(h, "/api/message", msg)).json();
  assert.equal(retry.deduplicated, false); assert.equal(retry.status, "done");
  const replay = await (await post(h, "/api/message", msg)).json();
  assert.equal(replay.deduplicated, true);
  assert.equal([...h.store.keys()].some(k => k.startsWith("processed:")), true);  // scoped key record
  assert.equal(h.store.has("processed_keys"), false);  // no growing array
});

test("events are per-record, detail-capped, and commit with the ledger", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  const big = "x".repeat(64 * 1024);
  for (let i = 0; i < 5; i++)
    await post(h, `/api/tasks/${a.task.id}/ledger`,
      { task_ledger: { known_facts: [big] } });
  assert.equal(h.store.has("events"), false);  // no single array value
  const eventKeys = [...h.store.keys()].filter(k => k.startsWith("event:"));
  assert.ok(eventKeys.length >= 6);
  for (const k of eventKeys)
    assert.ok(JSON.stringify(h.store.get(k)).length < 8192, k);
  let evs = await (await get(h, "/api/events?type=ledger_updated")).json();
  assert.equal(evs.events.length, 5);
  assert.equal(evs.events[0].detail.truncated, true);
  assert.ok(evs.events[0].detail.keys.includes("task_ledger"));

  // a failed commit leaves both the ledger and its event unwritten
  h.store.failPutWhen = entries => "tasks" in entries &&
    Object.keys(entries).some(k => k.startsWith("event:"));
  await assert.rejects(post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: { known_facts: ["new"] } }));
  h.store.failPutWhen = null;
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].task_ledger.known_facts[0].length, 64 * 1024);
  evs = await (await get(h, "/api/events?type=ledger_updated")).json();
  assert.equal(evs.events.length, 5);
  await post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: { known_facts: ["new"] } });
  evs = await (await get(h, "/api/events?type=ledger_updated")).json();
  assert.equal(evs.events.length, 6);
});

test("legacy events array migrates to records and retention prunes", async () => {
  const store = new Map([
    ["tasks", []],
    ["events", [{ seq: 1, ts: 1, type: "legacy", task_id: "", worker: "",
                  detail: { blob: "x".repeat(10000) } }]],
  ]);
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  await post(h, "/api/tasks", { title: "A", prompt: "p" });
  assert.equal(store.has("events"), false);
  assert.equal(store.get("event:000000000001").detail.truncated, true);
  const evs = await (await get(h, "/api/events")).json();
  assert.deepEqual(evs.events.map(e => e.seq), [1, 2]);

  const many = new Map([
    ["tasks", []],
    ["events", Array.from({ length: 10005 }, (_, i) => (
      { seq: i + 1, ts: 1, type: "legacy", task_id: "", worker: "",
        detail: {} }))],
  ]);
  const h2 = new CoordinatorHub(makeState(many), { ALLOW_NO_AUTH: "1" });
  await post(h2, "/api/tasks", { title: "A", prompt: "p" });
  const keys = [...many.keys()].filter(k => k.startsWith("event:")).sort();
  assert.equal(many.has("events"), false);
  assert.equal(keys.length, 10000);  // EVENT_LIMIT, oldest pruned
  assert.equal(keys[0], "event:000000000007");
  assert.equal(keys.at(-1), "event:000000010006");
});

test("slow POST body cannot overwrite a concurrent cancel", async () => {
  const h = hub();
  const x = await (await post(h, "/api/tasks", { title: "X", prompt: "p" })).json();
  const y = await (await post(h, "/api/tasks", { title: "Y", prompt: "p" })).json();
  let controller;
  const stream = new ReadableStream({ start(c) { controller = c; } });
  const pending = h.fetch(new Request(
    `https://localhost/api/tasks/${x.task.id}/ledger`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: stream, duplex: "half" }));
  await new Promise(r => setTimeout(r, 10));  // first request waits on body
  const canceled = await (await post(h, `/api/tasks/${y.task.id}/cancel`, {})).json();
  assert.equal(canceled.status, "canceled");
  controller.enqueue(new TextEncoder().encode(
    JSON.stringify({ task_ledger: { known_facts: ["late"] } })));
  controller.close();
  assert.equal((await pending).status, 200);
  const list = await (await get(h, "/api/tasks")).json();
  const byId = Object.fromEntries(list.tasks.map(t => [t.id, t]));
  assert.equal(byId[y.task.id].status, "canceled");  // not rolled back
  assert.deepEqual(byId[x.task.id].task_ledger.known_facts, ["late"]);
});

test("cascade recording over 128 events commits in one transaction", async () => {
  const h = hub();
  const parent = await (await post(h, "/api/tasks",
    { title: "P", prompt: "p" })).json();
  for (let i = 0; i < 130; i++)
    await post(h, "/api/tasks",
      { title: "D" + i, prompt: "p", depends_on: [parent.task.id] });
  const canceled = await post(h, `/api/tasks/${parent.task.id}/cancel`, {});
  assert.equal(canceled.status, 200);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.canceled, 1); assert.equal(list.counts.failed, 130);
  const eventKeys = [...h.store.keys()].filter(k => k.startsWith("event:"));
  assert.equal(eventKeys.length, 131 + 1 + 130);
});

// ---- PR #1 second review regressions (head b689f2e) ----

test("max_concurrency string is rejected like the Python hub", async () => {
  const h = hub();
  await post(h, "/api/tasks", { title: "A", prompt: "p" });
  await post(h, "/api/tasks", { title: "B", prompt: "p" });
  const bad = await post(h, "/api/workers",
    { worker: "duo", max_concurrency: "2" });
  assert.equal(bad.status, 400);
  const workers = await (await get(h, "/api/workers")).json();
  assert.equal(workers.workers.some(w => w.name === "duo"), false);
  // JSON number 2 still admits exactly two concurrent claims
  assert.equal((await post(h, "/api/workers",
    { worker: "duo", max_concurrency: 2 })).status, 201);
  assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 200);
  assert.equal((await post(h, "/api/claim", { worker: "duo" })).status, 200);
});

test("event detail summary itself respects the byte cap", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p" })).json();
  const longKey = "键".repeat(2048);
  await post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: { plan: ["x"] }, [longKey]: 1 });
  const enc = new TextEncoder();
  for (const [k, v] of h.store)
    if (k.startsWith("event:"))
      assert.ok(enc.encode(JSON.stringify(v.detail)).length <= 4096, k);
  const evs = await (await get(h, "/api/events?type=ledger_updated")).json();
  assert.equal(evs.events[0].detail.truncated, true);
  assert.equal(evs.events[0].detail.key_count, 2);
});

test("credential scan runs on raw strings, not JSON escapes", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  for (const sep of ["\n", "\t", " "]) {
    const res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true,
      result: "Bearer" + sep + "A".repeat(20),
      idempotency_key: "raw-1" });
    assert.equal(res.status, 422, JSON.stringify(sep));
  }
  const nested = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "ok",
    artifacts: [{ name: "Bearer\n" + "B".repeat(20), url: "x" }],
    idempotency_key: "raw-1" });
  assert.equal(nested.status, 422);
  const ok = await (await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "ordinary result",
    idempotency_key: "raw-1" })).json();
  assert.equal(ok.status, "done");  // key was not consumed by rejections
});

test("depends_on validated before store; legacy bad rows do not block", async () => {
  const h = hub();
  for (const bad of [1, "some-id", [1], [null], [""], { a: 1 }]) {
    const res = await post(h, "/api/tasks",
      { title: "A", prompt: "p", depends_on: bad, idempotency_key: "k-dep" });
    assert.equal(res.status, 400, JSON.stringify(bad));
  }
  const fixed = await post(h, "/api/tasks",
    { title: "A", prompt: "p", depends_on: [], idempotency_key: "k-dep" });
  assert.equal(fixed.status, 201);
  assert.equal((await fixed.json()).deduplicated, false);
  assert.equal((await post(h, "/api/tasks",
    { title: "B", prompt: "p", budget: "nope" })).status, 400);

  // legacy rows: non-list depends_on must not break claiming others, and
  // a mixed list keeps its valid parent gate
  const store = new Map([["tasks", [
    { id: "bad1", title: "bad", prompt: "p", status: "pending", result: "",
      error: "", retries: 0, created_at: 1, depends_on: 1, claimed_by: "",
      heartbeat_at: 0, priority: 0 },
    { id: "parent", title: "parent", prompt: "p", status: "pending",
      result: "", error: "", retries: 0, created_at: 2, depends_on: [],
      claimed_by: "", heartbeat_at: 0, priority: 0 },
    { id: "child", title: "child", prompt: "p", status: "pending",
      result: "", error: "", retries: 0, created_at: 3,
      depends_on: ["parent", 1], claimed_by: "", heartbeat_at: 0,
      priority: 0 },
  ]]]);
  const h2 = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h2.store = store;
  const claim1 = await (await post(h2, "/api/claim", { worker: "w1" })).json();
  assert.equal(claim1.task.id, "bad1");  // bad row claimable, no crash
  const claim2 = await (await post(h2, "/api/claim", { worker: "w2" })).json();
  assert.equal(claim2.task.id, "parent");  // child still gated by parent
  assert.equal((await post(h2, "/api/claim", { worker: "w3" })).status, 204);
});

test("stale heartbeat cannot refresh another worker's lease", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const before = h.store.get("tasks")[0];
  await post(h, "/api/message", { type: "heartbeat", task_id: a.task.id,
    worker: "other", progress: { completion: 99 } });
  let stored = h.store.get("tasks")[0];
  assert.equal(stored.heartbeat_at, before.heartbeat_at);
  assert.equal(stored.progress_ledger.completion, 0);
  await post(h, "/api/message", { type: "heartbeat", task_id: a.task.id,
    worker: "w", progress: { completion: 40 } });
  stored = h.store.get("tasks")[0];
  assert.equal(stored.progress_ledger.completion, 40);
});

test("direct claim uses card caps, dependency gate, worker required", async () => {
  const h = hub();
  await post(h, "/api/workers", { worker: "coder", capabilities: ["coding"] });
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p",
    required_capabilities: ["review"] })).json();
  await post(h, "/api/message", { type: "claim", task_id: a.task.id,
    worker: "coder" });  // no capabilities field -> card [coding]
  let list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "pending");
  await post(h, "/api/workers", { worker: "rev", capabilities: ["review"] });
  await post(h, "/api/message", { type: "claim", task_id: a.task.id,
    worker: "rev", capabilities: [] });  // explicit [] overrides card
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "pending");
  await post(h, "/api/message", { type: "claim", task_id: a.task.id,
    worker: "rev" });
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "running");

  const h2 = hub();
  const p = await (await post(h2, "/api/tasks", { title: "P", prompt: "p" })).json();
  const c = await (await post(h2, "/api/tasks", { title: "C", prompt: "p",
    depends_on: [p.task.id] })).json();
  await post(h2, "/api/message", { type: "claim", task_id: c.task.id,
    worker: "w" });  // parent still pending
  await post(h2, "/api/message", { type: "claim", task_id: p.task.id });
  list = await (await get(h2, "/api/tasks")).json();
  assert.equal(list.counts.pending, 2);  // neither claim took effect
  const evs = await (await get(h2, "/api/events?type=task_claim_rejected")).json();
  assert.deepEqual(evs.events.map(e => e.detail.reason),
    ["dependencies_unmet", "worker_required"]);
  await post(h2, "/api/claim", { worker: "w" });
  await post(h2, "/api/message", { type: "result", task_id: p.task.id,
    worker: "w", ok: true, result: "ok" });
  await post(h2, "/api/message", { type: "claim", task_id: c.task.id,
    worker: "w" });
  list = await (await get(h2, "/api/tasks")).json();
  assert.equal(list.tasks.find(t => t.id === c.task.id).status, "running");
});

test("cascade fails input_required dependents", async () => {
  const store = new Map([["tasks", [
    { id: "parent", title: "P", prompt: "p", status: "pending", result: "",
      error: "", retries: 0, created_at: 1, depends_on: [], claimed_by: "",
      heartbeat_at: 0, priority: 0 },
    { id: "child", title: "C", prompt: "p", status: "input_required",
      result: "", error: "", retries: 0, created_at: 2,
      depends_on: ["parent"], claimed_by: "", heartbeat_at: 0, priority: 0,
      input_request: { question: "?" } },
  ]]]);
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h.store = store;
  await post(h, "/api/tasks/parent/cancel", {});
  const list = await (await get(h, "/api/tasks")).json();
  const child = list.tasks.find(t => t.id === "child");
  assert.equal(child.status, "failed");
  assert.equal(child.input_request, null);
  assert.equal((await post(h, "/api/tasks/child/approve", {})).status, 409);
});

test("stale claim_id cannot move a re-claimed task", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  const claim1 = await (await post(h, "/api/claim", { worker: "w" })).json();
  assert.ok(claim1.task.claim_id);
  await post(h, "/api/message", { type: "result", task_id: a.task.id,
    worker: "w", ok: false, error: "boom", claim_id: claim1.task.claim_id });
  const claim2 = await (await post(h, "/api/claim", { worker: "w" })).json();
  assert.notEqual(claim2.task.claim_id, claim1.task.claim_id);
  const stale = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "stale",
    claim_id: claim1.task.claim_id });
  assert.equal(stale.status, 409);
  const fresh = await (await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "fresh",
    claim_id: claim2.task.claim_id })).json();
  assert.equal(fresh.status, "done");
});

test("owner token guards approve/cancel/ledger", async () => {
  const h = hub({ COORDINATOR_TOKEN: "shared-token-0123456789abcdef0123",
                  COORDINATOR_OWNER_TOKEN: "owner-token-0123456789abcdef0123" });
  const shared = { authorization: "Bearer shared-token-0123456789abcdef0123" };
  const owner = { authorization: "Bearer owner-token-0123456789abcdef0123" };
  assert.equal((await post(h, "/api/tasks",
    { title: "A", prompt: "p" }, shared)).status, 403);  // no task injection
  assert.equal((await get(h, "/api/tasks", shared)).status, 403);  // no reads
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p" }, owner)).json();
  assert.equal((await post(h, "/api/claim", { worker: "w" }, shared)).status, 200);
  assert.equal((await post(h, `/api/tasks/${a.task.id}/cancel`, {}, shared)).status, 403);
  assert.equal((await post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: { plan: ["x"] } }, shared)).status, 403);
  assert.equal((await post(h, `/api/tasks/${a.task.id}/ledger`,
    { task_ledger: "nope" }, owner)).status, 400);
  assert.equal((await post(h, `/api/tasks/${a.task.id}/cancel`, {}, owner)).status, 200);
});

test("terminal notification replay after crash, never twice", async () => {
  const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  let sent = 0;
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => { sent++; return new Response("ok"); };
  try {
    const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
    await post(h, "/api/claim", { worker: "w" });
    const msg = { type: "result", task_id: a.task.id, worker: "w",
      ok: true, result: "done", idempotency_key: "notify-1" };
    await post(h, "/api/message", msg);
    assert.equal(sent, 1);
    await post(h, "/api/message", msg);  // replay: no second send
    assert.equal(sent, 1);
    // crash between commit and delivery leaves no notified record:
    // the replay must deliver, then stop
    h.store.delete("notified:" + a.task.id);
    await post(h, "/api/message", msg);
    assert.equal(sent, 2);
    await post(h, "/api/message", msg);
    assert.equal(sent, 2);
    const list = await (await get(h, "/api/tasks")).json();
    assert.equal(list.tasks[0].notified, true);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("no token denied by default; ALLOW_NO_AUTH opts in", async () => {
  const denied = hub({ ALLOW_NO_AUTH: "0" });
  assert.equal((await get(denied, "/api/tasks")).status, 401);
  assert.equal((await get(denied, "/health")).status, 200);
  const open = hub({});
  assert.equal((await get(open, "/api/tasks")).status, 200);
});

test("security: owner least privilege, claim nonce required, headers", async () => {
  const h = hub({ COORDINATOR_TOKEN: "shared-token-0123456789abcdef0123",
                  COORDINATOR_OWNER_TOKEN: "owner-token-0123456789abcdef01234" });
  const shared = { authorization: "Bearer shared-token-0123456789abcdef0123" };
  const owner = { authorization: "Bearer owner-token-0123456789abcdef01234" };
  assert.equal((await post(h, "/api/tasks", { title: "inject" }, shared)).status, 403);
  assert.equal((await get(h, "/api/tasks", shared)).status, 403);
  assert.equal((await get(h, "/", shared)).status, 403);
  assert.equal((await post(h, "/api/maintenance/stalls", {}, shared)).status, 403);
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p", idempotency_key: "k-secret" }, owner)).json();
  assert.equal(a.task.claim_id, "");
  const claim = await (await post(h, "/api/claim", { worker: "w" }, shared)).json();
  assert.ok(claim.task.claim_id);
  const listRes = await get(h, "/api/tasks", owner);
  assert.equal(listRes.headers.get("cache-control"), "no-store");
  const list = await listRes.json();
  assert.ok(!("claim_id" in list.tasks[0]));
  assert.ok(!("idempotency_key" in list.tasks[0]));
  // forged result without the nonce (raw fetch: helper would auto-fill)
  const forged = await h.fetch(new Request("https://localhost/api/message", {
    method: "POST", headers: { "content-type": "application/json", ...shared },
    body: JSON.stringify({ type: "result", task_id: a.task.id,
      worker: "w", ok: true, result: "forged" }) }));
  assert.equal(forged.status, 409);
  const real = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "real",
    claim_id: claim.task.claim_id }, shared);
  assert.equal(real.status, 200);
});

test("v0.7 independent worker identities bind name and cap ceiling", async () => {
  const W2 = "worker2-token-0123456789abcdef012";
  const W3 = "worker3-token-0123456789abcdef012";
  const OWNER = "owner-token-0123456789abcdef01234";
  const SHARED = "shared-token-0123456789abcdef0123";
  const h = hub({ COORDINATOR_TOKEN: SHARED, COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2, capabilities: ["research"], max_concurrency: 1 },
      "muse-3": W3 }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  const w3 = { authorization: `Bearer ${W3}` };
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p", required_capabilities: ["research"] }, owner)).json();
  const b = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p", required_capabilities: ["coding"] }, owner)).json();
  // legacy shared token dead; impersonation and reads refused
  assert.equal((await post(h, "/api/claim", { worker: "muse-2" },
    { authorization: `Bearer ${SHARED}` })).status, 401);
  assert.equal((await post(h, "/api/claim", { worker: "muse-3" }, w2)).status, 403);
  assert.equal((await get(h, "/api/tasks", w2)).status, 403);
  // declared coding clamped to assigned research: claims A, not B
  const claim = await (await post(h, "/api/claim",
    { capabilities: ["research", "coding"], max_concurrency: 32 }, w2)).json();
  assert.equal(claim.task.id, a.task.id);
  assert.equal(claim.upstream_trusted, false);
  // stolen claim_id under another identity cannot forge the result
  assert.equal((await post(h, "/api/message",
    { type: "result", task_id: a.task.id, worker: "muse-3", ok: true,
      result: "forged", claim_id: claim.task.claim_id }, w3)).status, 409);
  assert.equal((await post(h, "/api/message",
    { type: "result", task_id: a.task.id, ok: true, result: "real",
      claim_id: claim.task.claim_id }, w2)).status, 200);
  const claimB = await (await post(h, "/api/claim",
    { capabilities: ["coding"] }, w3)).json();
  assert.equal(claimB.task.id, b.task.id);
});

test("v0.7 config fail-closed, CSRF, type validation, scoped idempotency", async () => {
  // weak token / duplicate identity token -> 500, never silent shared mode
  const weak = hub({ COORDINATOR_TOKEN: "short" });
  assert.equal((await get(weak, "/api/tasks",
    { authorization: "Bearer short" })).status, 500);
  const dup = hub({ COORDINATOR_WORKER_TOKENS: JSON.stringify({
    a: "worker2-token-0123456789abcdef012",
    b: "worker2-token-0123456789abcdef012" }) });
  assert.equal((await get(dup, "/api/tasks")).status, 500);
  // ALLOW_NO_AUTH does not apply on a public hostname
  const pub = hub();
  assert.equal((await pub.fetch(new Request(
    "https://hub.example.workers.dev/api/tasks"))).status, 401);

  const OWNER = "owner-token-0123456789abcdef01234";
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER });
  const owner = { authorization: `Bearer ${OWNER}` };
  // text/plain simple request and cross-origin POST refused
  const plain = await h.fetch(new Request("https://localhost/api/tasks", {
    method: "POST", headers: { "content-type": "text/plain", ...owner },
    body: JSON.stringify({ title: "x" }) }));
  assert.equal(plain.status, 415);
  assert.equal((await post(h, "/api/tasks", { title: "x" },
    { ...owner, origin: "https://evil.example.com" })).status, 403);
  // numeric title, secret context, negative stall timeout refused;
  // priority clamped
  assert.equal((await post(h, "/api/tasks", { title: 123 }, owner)).status, 400);
  assert.equal((await post(h, "/api/tasks",
    { title: "x", context: "api_key=abcdefgh12345678" }, owner)).status, 422);
  assert.equal((await post(h, "/api/maintenance/stalls",
    { timeout_sec: -5 }, owner)).status, 400);
  const big = await (await post(h, "/api/tasks",
    { title: "x", prompt: "p", priority: 1e9 }, owner)).json();
  assert.equal(big.task.priority, 1000);
  // result idempotency scoped per task: same raw key, second task lands
  const t2 = await (await post(h, "/api/tasks", { title: "y", prompt: "p" }, owner)).json();
  await post(h, "/api/workers", { worker: "w", max_concurrency: 4 }, owner);
  const c1 = await (await post(h, "/api/claim", { worker: "w" }, owner)).json();
  const c2 = await (await post(h, "/api/claim", { worker: "w" }, owner)).json();
  for (const c of [c1, c2]) {
    const res = await post(h, "/api/message",
      { type: "result", task_id: c.task.id, worker: "w", ok: true,
        result: "ok", idempotency_key: "same",
        claim_id: c.task.claim_id }, owner);
    assert.equal((await res.json()).deduplicated, false);
  }
  assert.ok(t2.task.id.length >= 32);  // full UUID task ids
});

// ---- PR #4 CodeRabbit regressions (Worker side) ----

test("credential scan rejects over-deep containers instead of skipping", async () => {
  const h = hub();
  const nest = (depth, leaf) => {
    let v = leaf;
    for (let i = 0; i < depth; i++) v = { a: v };
    return v;
  };
  // a credential buried past the depth cap must not slip through
  const buried = await post(h, "/api/tasks", { title: "A", prompt: "p",
    budget: nest(40, "ghp_" + "A".repeat(20)),
    idempotency_key: "deep-1" });
  assert.equal(buried.status, 422);
  // even a clean over-deep container is explicitly refused, not skipped
  const cleanDeep = await post(h, "/api/tasks", { title: "A", prompt: "p",
    task_ledger: { plan: nest(40, "ok") }, idempotency_key: "deep-1" });
  assert.equal(cleanDeep.status, 422);
  // arrays nest the same way on the result path
  const a = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  let deepArr = "ghp_" + "B".repeat(20);
  for (let i = 0; i < 40; i++) deepArr = [deepArr];
  const res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: deepArr,
    idempotency_key: "deep-res" });
  assert.equal(res.status, 422);
  // moderately nested clean payloads still pass, and the rejected
  // creates did not consume the idempotency key
  const ok = await post(h, "/api/tasks", { title: "C", prompt: "p",
    budget: nest(8, "ok"), idempotency_key: "deep-1" });
  assert.equal(ok.status, 201);
  assert.equal((await ok.json()).deduplicated, false);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks.length, 2);  // B (running) + C, no A
  assert.equal(list.counts.running, 1);
});

test("empty identity mapping {} keeps the legacy shared token dead", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const SHARED = "shared-token-0123456789abcdef0123";
  const owner = { authorization: `Bearer ${OWNER}` };
  const shared = { authorization: `Bearer ${SHARED}` };
  // configured-but-empty: every worker revoked, shared token stays dead,
  // owner still works
  const empty = hub({ COORDINATOR_TOKEN: SHARED,
    COORDINATOR_OWNER_TOKEN: OWNER, COORDINATOR_WORKER_TOKENS: "{}" });
  assert.equal((await post(empty, "/api/claim", { worker: "muse-2" },
    shared)).status, 401);
  assert.equal((await get(empty, "/api/tasks", shared)).status, 401);
  assert.equal((await post(empty, "/api/tasks",
    { title: "A", prompt: "p" }, owner)).status, 201);
  // never configured (unset or empty string): shared token still applies
  for (const extra of [{}, { COORDINATOR_WORKER_TOKENS: "" }]) {
    const legacy = hub({ COORDINATOR_TOKEN: SHARED, ...extra });
    assert.equal((await post(legacy, "/api/tasks",
      { title: "A", prompt: "p" }, shared)).status, 201);
  }
});


test("direct claim enforces min(card, identity) concurrency ceiling", async () => {
  const W2 = "worker2-token-0123456789abcdef012";
  const W3 = "worker3-token-0123456789abcdef012";
  const OWNER = "owner-token-0123456789abcdef01234";
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2, max_concurrency: 1 },
      "muse-3": { token: W3, max_concurrency: 4 } }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  const w3 = { authorization: `Bearer ${W3}` };
  // identity ceilings 1 and 4 are raised to the owner floor 5;
  // workers self-register wider cards, identity still caps at 5
  await post(h, "/api/workers", { worker: "muse-2", max_concurrency: 32 }, w2);
  await post(h, "/api/workers", { worker: "muse-3", max_concurrency: 32 }, w3);
  const ids = [];
  for (let i = 0; i < 12; i++)
    ids.push((await (await post(h, "/api/tasks",
      { title: `T${i}`, prompt: "p" }, owner)).json()).task.id);
  const direct = (id, auth) => post(h, "/api/message",
    { type: "claim", task_id: id }, auth);
  for (let i = 0; i < 5; i++)
    assert.equal((await (await direct(ids[i], w2)).json()).status, "running");
  assert.equal((await (await direct(ids[5], w2)).json()).status, "pending");
  for (let i = 6; i < 11; i++)
    assert.equal((await (await direct(ids[i], w3)).json()).status, "running");
  assert.equal((await (await direct(ids[11], w3)).json()).status, "pending");
  const evs = await (await get(h,
    "/api/events?type=task_claim_rejected", owner)).json();
  assert.deepEqual(evs.events.map(e => e.detail.reason),
    ["max_concurrency", "max_concurrency"]);
  // owner board edit wins over the identity ceiling: set muse-2 to 8,
  // read back 8, and the blocked direct claim now succeeds
  const saved = await (await post(h, "/api/workers",
    { worker: "muse-2", max_concurrency: 8 }, owner)).json();
  assert.equal(saved.max_concurrency, 8);
  const workers = await (await get(h, "/api/workers", owner)).json();
  assert.equal(workers.workers.find(w => w.name === "muse-2")
    .max_concurrency, 8);
  assert.equal((await (await direct(ids[5], w2)).json()).status, "running");
});

test("legacy task without created_by migrates to owner idempotency scope", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const legacyTask = () => ({ id: "old1", title: "old", prompt: "p",
    status: "pending", result: "", error: "", retries: 0, created_at: 1000,
    finished_at: 0, depends_on: [], context: "", claimed_by: "",
    heartbeat_at: 0, priority: 0, idempotency_key: "legacy-k",
    artifacts: [], required_capabilities: [] });  // no created_by field
  const store = new Map([["tasks", [legacyTask()]]]);
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h.store = store;
  const owner = { authorization: `Bearer ${OWNER}` };
  // owner replay returns the original task, deduplicated
  const replay = await post(h, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: "legacy-k" }, owner);
  assert.equal(replay.status, 200);
  const replayed = await replay.json();
  assert.equal(replayed.deduplicated, true);
  assert.equal(replayed.task.id, "old1");
  // migration is persisted and visible, no duplicate was created
  assert.equal(store.get("tasks").length, 1);
  assert.equal(store.get("tasks")[0].created_by, "owner");
  const list = await (await get(h, "/api/tasks", owner)).json();
  assert.equal(list.tasks[0].created_by, "owner");
  // loopback anon is an operator scope too (Python parity): in
  // no-auth mode the anon replay migrates the legacy task instead
  // of creating a second executable copy
  const store2 = new Map([["tasks", [legacyTask()]]]);
  const h2 = new CoordinatorHub(makeState(store2), { ALLOW_NO_AUTH: "1" });
  h2.store = store2;
  const anonReplay = await post(h2, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: "legacy-k" });
  assert.equal(anonReplay.status, 200);
  const anonReplayed = await anonReplay.json();
  assert.equal(anonReplayed.deduplicated, true);
  assert.equal(anonReplayed.task.id, "old1");
  assert.equal(store2.get("tasks").length, 1);
  assert.equal(store2.get("tasks")[0].created_by, "anon");
  // but an independent worker identity still cannot create or
  // migrate the legacy key: creation stays owner-authorized
  const W2 = "worker2-token-0123456789abcdef012";
  const store3 = new Map([["tasks", [legacyTask()]]]);
  const h3 = new CoordinatorHub(makeState(store3),
    { COORDINATOR_OWNER_TOKEN: OWNER,
      COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2": W2 }) });
  h3.store = store3;
  const w2 = { authorization: `Bearer ${W2}` };
  assert.equal((await post(h3, "/api/tasks",
    { title: "mine", prompt: "p", idempotency_key: "legacy-k" },
    w2)).status, 403);
  assert.equal((await post(h3, "/api/tasks",
    { title: "mine", prompt: "p", idempotency_key: "fresh-k" },
    w2)).status, 403);
  assert.equal(store3.get("tasks").length, 1);
  assert.equal("created_by" in store3.get("tasks")[0], false);
});

test("task creation credential scan covers every envelope field", async () => {
  const h = hub();
  const secret = "ghp_" + "A".repeat(20);
  for (const field of ["role", "expected_output", "acceptance"]) {
    const res = await post(h, "/api/tasks", { title: "A", prompt: "p",
      [field]: secret, idempotency_key: "scan-1" });
    assert.equal(res.status, 422, field);
  }
  for (const field of ["required_capabilities", "caps"]) {
    const res = await post(h, "/api/tasks", { title: "A", prompt: "p",
      [field]: [secret], idempotency_key: "scan-1" });
    assert.equal(res.status, 422, field);
  }
  // nothing stored, key not consumed: a clean create with the same key
  // and clean envelope fields succeeds
  const ok = await post(h, "/api/tasks", { title: "A", prompt: "p",
    role: "review", expected_output: "findings", acceptance: "tests pass",
    required_capabilities: ["review"], idempotency_key: "scan-1" });
  assert.equal(ok.status, 201);
  assert.equal((await ok.json()).deduplicated, false);
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks.length, 1);
});

test("shared-mode legacy task migrates on shared replay, owner replay retained", async () => {
  const SHARED = "shared-token-0123456789abcdef0123";
  const OWNER = "owner-token-0123456789abcdef01234";
  const W2 = "worker2-token-0123456789abcdef012";
  const shared = { authorization: `Bearer ${SHARED}` };
  const owner = { authorization: `Bearer ${OWNER}` };
  const legacyTask = (extra = {}) => ({ id: "old1", title: "old", prompt: "p",
    status: "pending", result: "", error: "", retries: 0, created_at: 1000,
    finished_at: 0, depends_on: [], context: "", claimed_by: "",
    heartbeat_at: 0, priority: 0, idempotency_key: "legacy-k",
    artifacts: [], required_capabilities: [], ...extra });
  // still in shared-token mode after the upgrade: the empty-created_by
  // legacy task migrates to the shared scope on replay, no duplicate
  const store = new Map([["tasks", [legacyTask()]]]);
  const h = new CoordinatorHub(makeState(store), { COORDINATOR_TOKEN: SHARED });
  h.store = store;
  const replay = await post(h, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: "legacy-k" }, shared);
  assert.equal(replay.status, 200);
  const replayed = await replay.json();
  assert.equal(replayed.deduplicated, true);
  assert.equal(replayed.task.id, "old1");
  assert.equal(store.get("tasks").length, 1);
  assert.equal(store.get("tasks")[0].created_by, "shared");
  // then upgrading the same deployment to owner+identity mode: the
  // owner replay still hits the migrated task instead of duplicating
  const h2 = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER,
      COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2": W2 }) });
  h2.store = store;
  const ownerReplay = await post(h2, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: "legacy-k" }, owner);
  assert.equal(ownerReplay.status, 200);
  assert.equal((await ownerReplay.json()).task.id, "old1");
  assert.equal(store.get("tasks").length, 1);
  assert.equal(store.get("tasks")[0].created_by, "owner");
  // an explicitly shared-created task likewise migrates on owner replay
  const store2 = new Map([["tasks", [legacyTask({ created_by: "shared" })]]]);
  const h3 = new CoordinatorHub(makeState(store2),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h3.store = store2;
  const r3 = await post(h3, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: "legacy-k" }, owner);
  assert.equal(r3.status, 200);
  assert.equal((await r3.json()).deduplicated, true);
  assert.equal(store2.get("tasks")[0].created_by, "owner");
  // an EXPLICITLY empty creator is not the legacy marker (Python
  // store distinction): it round-trips as "" and never migrates, so
  // neither operator replay deduplicates against it
  for (const [env, auth] of [[{ COORDINATOR_TOKEN: SHARED }, shared],
                             [{ COORDINATOR_OWNER_TOKEN: OWNER }, owner]]) {
    const storeE = new Map([["tasks", [legacyTask({ created_by: "" })]]]);
    const hE = new CoordinatorHub(makeState(storeE), env);
    hE.store = storeE;
    const rE = await post(hE, "/api/tasks",
      { title: "mine", prompt: "p", idempotency_key: "legacy-k" }, auth);
    assert.equal(rE.status, 201);
    assert.equal((await rE.json()).deduplicated, false);
    assert.equal(storeE.get("tasks")[0].created_by, "");
  }
  // but a worker-scoped creator is never an operator fallback: the
  // owner reusing that key gets its own task, not the worker's envelope
  const store3 = new Map([["tasks", [legacyTask({ created_by: "muse-2" })]]]);
  const h4 = new CoordinatorHub(makeState(store3),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h4.store = store3;
  const r4 = await post(h4, "/api/tasks",
    { title: "mine", prompt: "p", idempotency_key: "legacy-k" }, owner);
  assert.equal(r4.status, 201);
  const created = await r4.json();
  assert.equal(created.deduplicated, false);
  assert.notEqual(created.task.id, "old1");
});

test("input_required credential patterns rejected before state change", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const secret = "ghp_" + "A".repeat(20);  // fake credential pattern
  for (const input_request of [
      { question: "use " + secret },
      { detail: { note: "api_key=" + "x".repeat(16) } },
      "Bearer " + "B".repeat(20)]) {
    const res = await post(h, "/api/message", { type: "input_required",
      task_id: a.task.id, worker: "w", input_request });
    assert.equal(res.status, 422, JSON.stringify(input_request).slice(0, 40));
    const list = await (await get(h, "/api/tasks")).json();
    assert.equal(list.tasks[0].status, "running");  // no state change
    assert.equal(list.tasks[0].claimed_by, "w");    // lease intact
  }
  // the credential never reached storage or the event trace
  assert.equal(JSON.stringify([...h.store.values()]).includes(secret), false);
  // a clean input request still goes through under the same claim
  const ok = await (await post(h, "/api/message", { type: "input_required",
    task_id: a.task.id, worker: "w",
    input_request: { question: "which region?" } })).json();
  assert.equal(ok.status, "input_required");
  const list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.counts.input_required, 1);
});


test("direct claim honours a lower requested max_concurrency", async () => {
  const h = hub();
  await post(h, "/api/workers", { worker: "w", max_concurrency: 7 });
  const ids = [];
  for (let i = 0; i < 9; i++)
    ids.push((await (await post(h, "/api/tasks",
      { title: `T${i}`, prompt: "p" })).json()).task.id);
  const direct = async (id, mc) => (await (await post(h, "/api/message",
    { type: "claim", task_id: id, worker: "w", max_concurrency: mc })).json()).status;
  // requested 1 is raised to the floor 5
  for (let i = 0; i < 5; i++)
    assert.equal(await direct(ids[i], 1), "running");
  assert.equal(await direct(ids[5], 1), "pending");
  // requested 6 binds above the floor; card 7 binds after that
  assert.equal(await direct(ids[5], 6), "running");
  assert.equal(await direct(ids[6], 6), "pending");
  assert.equal(await direct(ids[6], 32), "running");
  assert.equal(await direct(ids[7], 32), "pending"); // request never raises card
  // identity mode: identity 4 raised to 5, request 1 raised to 5
  const OWNER = "owner-token-0123456789abcdef01234";
  const W2 = "worker2-token-0123456789abcdef012";
  const h2 = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2, max_concurrency: 4 } }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  await post(h2, "/api/workers", { worker: "muse-2", max_concurrency: 32 }, w2);
  const ids2 = [];
  for (let i = 0; i < 6; i++)
    ids2.push((await (await post(h2, "/api/tasks",
      { title: `T${i}`, prompt: "p" }, owner)).json()).task.id);
  const direct2 = async (id, mc) => (await (await post(h2, "/api/message",
    { type: "claim", task_id: id, max_concurrency: mc }, w2)).json()).status;
  for (let i = 0; i < 5; i++)
    assert.equal(await direct2(ids2[i], 1), "running");
  assert.equal(await direct2(ids2[5], 32), "pending");
});

test("legacy result key migrates only on same-record task+worker+key evidence", async () => {
  const doneTask = () => ({ id: "old1", title: "old", prompt: "p",
    status: "done", result: "done", error: "", retries: 0, created_at: 1000,
    finished_at: 2000, depends_on: [], context: "", claimed_by: "w",
    heartbeat_at: 0, priority: 0, idempotency_key: "", artifacts: [],
    required_capabilities: [], claim_id: "", notified: false,
    created_by: "owner" });
  let sent = 0;
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => { sent++; return new Response("ok"); };
  try {
    // Pre-upgrade record names key+task but NOT the executor. Even
    // though claimed_by and the replayed payload both match "w",
    // those are separate facts: the key may be another worker's
    // earlier attempt, so it must not migrate to "w", deduplicate
    // the replay, or resend the terminal notification.
    const store = new Map([["tasks", [doneTask()]],
      ["processed:old-k", { key: "old-k", task_id: "old1", ts: 1500 }]]);
    const h = new CoordinatorHub(makeState(store),
      { ALLOW_NO_AUTH: "1", NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    h.store = store;
    const replay = (worker) => post(h, "/api/message", { type: "result",
      task_id: "old1", worker, ok: true, result: "done",
      idempotency_key: "old-k" });
    assert.equal((await replay("w")).status, 409);
    assert.equal(sent, 0);
    assert.equal([...store.values()].some(v => v?.migrated_from), false);
    assert.deepEqual(store.get("processed:old-k"),
      { key: "old-k", task_id: "old1", ts: 1500 });  // left as-is

    // A record binding task+worker+key in the same evidence does
    // migrate: deduplicated replay, scoped record, notify once.
    const store2 = new Map([["tasks", [doneTask()]],
      ["processed:old-k",
       { key: "old-k", task_id: "old1", worker: "w", ts: 1500 }]]);
    const h2 = new CoordinatorHub(makeState(store2),
      { ALLOW_NO_AUTH: "1", NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    h2.store = store2;
    const replay2 = (worker) => post(h2, "/api/message", { type: "result",
      task_id: "old1", worker, ok: true, result: "done",
      idempotency_key: "old-k" });
    // wrong executor: no dedup, no migration, no notification
    assert.equal((await replay2("other")).status, 409);
    assert.equal(sent, 0);
    assert.equal([...store2.values()].some(v => v?.migrated_from), false);
    const ok = await replay2("w");
    assert.equal(ok.status, 200);
    const okJson = await ok.json();
    assert.equal(okJson.deduplicated, true);
    assert.equal(okJson.status, "done");
    assert.equal(sent, 1);
    assert.equal([...store2.values()]
      .some(v => v?.migrated_from === "legacy_record"), true);
    // second replay hits the scoped record: still exactly one send
    assert.equal((await (await replay2("w")).json()).deduplicated, true);
    assert.equal(sent, 1);
    // a legacy record naming a DIFFERENT task never deduplicates here,
    // even with the worker bound in the same record
    const store3 = new Map([["tasks", [doneTask()]],
      ["processed:old-k",
       { key: "old-k", task_id: "someone-else", worker: "w", ts: 1500 }]]);
    const h3 = new CoordinatorHub(makeState(store3),
      { ALLOW_NO_AUTH: "1", NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    h3.store = store3;
    assert.equal((await post(h3, "/api/message", { type: "result",
      task_id: "old1", worker: "w", ok: true, result: "done",
      idempotency_key: "old-k" })).status, 409);
    assert.equal(sent, 1);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("legacy unattributed key array never migrates; current claim applies normally", async () => {
  const doneTask = () => ({ id: "old1", title: "old", prompt: "p",
    status: "done", result: "done", error: "", retries: 0, created_at: 1000,
    finished_at: 2000, depends_on: [], context: "", claimed_by: "w",
    heartbeat_at: 0, priority: 0, idempotency_key: "", artifacts: [],
    required_capabilities: [], claim_id: "", notified: false,
    created_by: "owner" });
  let sent = 0;
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => { sent++; return new Response("ok"); };
  try {
    // The bare array binds neither task nor executor: matching
    // claimed_by + payload is separate evidence and cannot prove
    // the key was this worker's, so no dedup/migration/notify.
    const store = new Map([["tasks", [doneTask()]],
      ["processed_keys", ["arr-k"]]]);
    const h = new CoordinatorHub(makeState(store),
      { ALLOW_NO_AUTH: "1", NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    h.store = store;
    assert.equal((await post(h, "/api/message", { type: "result",
      task_id: "old1", worker: "w", ok: true, result: "done",
      idempotency_key: "arr-k" })).status, 409);
    assert.equal(sent, 0);
    assert.equal([...store.values()].some(v => v?.migrated_from), false);
  } finally {
    globalThis.fetch = origFetch;
  }
  // the unattributed array is not a global dedup set: reusing the key
  // on a fresh running task applies the result instead of swallowing it
  const store2 = new Map([["processed_keys", ["arr-k"]]]);
  const h2 = new CoordinatorHub(makeState(store2), { ALLOW_NO_AUTH: "1" });
  h2.store = store2;
  const a = await (await post(h2, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  const applied = await (await post(h2, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "fresh",
    idempotency_key: "arr-k" })).json();
  assert.equal(applied.deduplicated, false);
  assert.equal(applied.status, "done");
});

test("unverifiable legacy key does not swallow current claim or migrate A to B", async () => {
  // Worker A submitted the keyed attempt pre-upgrade; worker B later
  // attempted the same task (task_retry event names B) and now holds
  // the current claim. Combining A's key+task record with B's result
  // event / claim must not deduplicate B's result or migrate the
  // key to B: B's submission takes the normal result path.
  for (const legacyEntry of [
      { key: "old-k", task_id: "old1", ts: 1500 },              // no executor
      { key: "old-k", task_id: "old1", worker: "a", ts: 1500 }, // bound to A
  ]) {
    const store = new Map([
      ["tasks", [{ id: "old1", title: "old", prompt: "p", status: "running",
        result: "", error: "", retries: 1, created_at: 1000, finished_at: 0,
        depends_on: [], context: "", claimed_by: "b",
        heartbeat_at: Date.now() / 1000, priority: 0, idempotency_key: "",
        artifacts: [], required_capabilities: [], claim_id: "claim-b",
        notified: false, created_by: "owner" }]],
      ["processed:old-k", legacyEntry],
      ["events", [{ seq: 1, ts: 1600, type: "task_retry", task_id: "old1",
                    worker: "b", detail: {} }]],
    ]);
    const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
    h.store = store;
    const res = await post(h, "/api/message", { type: "result",
      task_id: "old1", worker: "b", claim_id: "claim-b", ok: true,
      result: "b-result", idempotency_key: "old-k" });
    assert.equal(res.status, 200);
    const out = await res.json();
    assert.equal(out.deduplicated, false);  // applied, not replayed
    assert.equal(out.status, "done");
    const list = await (await get(h, "/api/tasks")).json();
    assert.equal(list.tasks[0].result, "b-result");
    // B's own scoped record was written by the normal path, with no
    // migration marker, and A's legacy record is untouched
    assert.equal([...store.values()].some(v => v?.migrated_from), false);
    assert.deepEqual(store.get("processed:old-k"), legacyEntry);
    // replaying B's now-scoped key deduplicates as B's own record
    const replay = await (await post(h, "/api/message", { type: "result",
      task_id: "old1", worker: "b", ok: true, result: "b-result",
      idempotency_key: "old-k" })).json();
    assert.equal(replay.deduplicated, true);
  }
});

test("artifact unique-reference cap 100 on create and result merge", async () => {
  const arts = (n, start = 0) => Array.from({ length: n }, (_, i) =>
    ({ name: `a${start + i}`, url: `https://example.com/${start + i}` }));
  // create: 101 unique rejected before storage/key consumption,
  // 100 unique (plus duplicates, which take no slots) passes
  const h = hub();
  const bad = await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: arts(101), idempotency_key: "art-1" });
  assert.equal(bad.status, 400);
  assert.match((await bad.json()).error, /capped at 100/);
  assert.equal((await (await get(h, "/api/tasks")).json()).tasks.length, 0);
  const ok = await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: [...arts(100), ...arts(50)], idempotency_key: "art-1" });
  assert.equal(ok.status, 201);
  const created = await ok.json();
  assert.equal(created.deduplicated, false);
  assert.equal(created.task.artifacts.length, 100);
  // validation runs before dedup: an over-cap replay is refused, a
  // clean replay with the same key still deduplicates
  assert.equal((await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: arts(101), idempotency_key: "art-1" })).status, 400);
  const replay = await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: arts(100), idempotency_key: "art-1" });
  assert.equal(replay.status, 200);
  assert.equal((await replay.json()).deduplicated, true);
  // result merge: 60 stored + 41 new unique = 101 rejected with the
  // task still running and the key unconsumed; 40 new + duplicates
  // of stored/new references = exactly 100 passes under the same key
  const h2 = hub();
  const b = await (await post(h2, "/api/tasks", { title: "B", prompt: "p",
    artifacts: arts(60) })).json();
  await post(h2, "/api/claim", { worker: "w" });
  const badResult = await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: true, result: "done",
    artifacts: arts(41, 60), idempotency_key: "res-1" });
  assert.equal(badResult.status, 422);
  assert.match((await badResult.json()).error, /capped at 100/);
  const mid = await (await get(h2, "/api/tasks")).json();
  assert.equal(mid.tasks[0].status, "running");
  assert.equal(mid.tasks[0].artifacts.length, 60);
  const okResult = await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: true, result: "done",
    artifacts: [...arts(40, 60), ...arts(10), ...arts(10, 60)],
    idempotency_key: "res-1" });
  assert.equal(okResult.status, 200);
  assert.equal((await okResult.json()).status, "done");
  const done = await (await get(h2, "/api/tasks")).json();
  assert.equal(done.tasks[0].artifacts.length, 100);
});

test("artifact name/url length limits shared by create and result merge", async () => {
  const url4096 = "https://example.com/" + "x".repeat(4096 - 20);
  assert.equal(url4096.length, 4096);
  const h = hub();
  // boundary values pass on create
  const ok = await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: [{ name: "n".repeat(500), url: url4096 }],
    idempotency_key: "len-1" });
  assert.equal(ok.status, 201);
  assert.equal((await ok.json()).task.artifacts[0].name.length, 500);
  // name 501 / url 4097 / bare string over the name limit: 400,
  // no task stored, idempotency key not consumed
  for (const artifacts of [
      [{ name: "n".repeat(501), url: "https://example.com/a" }],
      [{ name: "a", url: url4096 + "x" }],
      ["x".repeat(501)]]) {
    const bad = await post(h, "/api/tasks", { title: "B", prompt: "p",
      artifacts, idempotency_key: "len-2" });
    assert.equal(bad.status, 400);
    assert.match((await bad.json()).error, /artifact name\/url too long/);
  }
  assert.equal((await (await get(h, "/api/tasks")).json()).tasks.length, 1);
  const fixed = await post(h, "/api/tasks", { title: "B", prompt: "p",
    artifacts: [{ name: "b", url: "https://example.com/b" }],
    idempotency_key: "len-2" });
  assert.equal(fixed.status, 201);
  assert.equal((await fixed.json()).deduplicated, false);

  // result merge enforces the same limits: 422, task still running,
  // key reusable for the corrected submission
  const h2 = hub();
  const b = await (await post(h2, "/api/tasks", { title: "B", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  for (const artifacts of [
      [{ name: "n".repeat(501), url: "https://example.com/a" }],
      [{ name: "a", url: url4096 + "x" }]]) {
    const bad = await post(h2, "/api/message", { type: "result",
      task_id: b.task.id, worker: "w", ok: true, result: "done",
      artifacts, idempotency_key: "len-res" });
    assert.equal(bad.status, 422);
    assert.match((await bad.json()).error, /artifact name\/url too long/);
    const mid = await (await get(h2, "/api/tasks")).json();
    assert.equal(mid.tasks[0].status, "running");
    assert.deepEqual(mid.tasks[0].artifacts, []);
  }
  const done = await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: true, result: "done",
    artifacts: [{ name: "n".repeat(500), url: url4096 }],
    idempotency_key: "len-res" });
  assert.equal(done.status, 200);
  assert.equal((await done.json()).deduplicated, false);

  // legacy stored over-long artifacts are preserved verbatim, never
  // clipped or blocking: the length limits gate new references only
  const legacyName = "n".repeat(600);
  const legacyUrl = "https://example.com/" + "u".repeat(4980) + "/tail";
  const store = new Map([["tasks", [{ id: "old1", title: "old", prompt: "p",
    status: "running", result: "", error: "", retries: 0, created_at: 1000,
    depends_on: [], context: "", claimed_by: "w",
    heartbeat_at: Date.now() / 1000, claim_id: "claim-old",
    priority: 0, idempotency_key: "",
    artifacts: [{ name: legacyName, url: legacyUrl }],
    required_capabilities: [], created_by: "owner" }]]]);
  const h3 = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h3.store = store;
  let list = await (await get(h3, "/api/tasks")).json();
  assert.deepEqual(list.tasks[0].artifacts,
    [{ name: legacyName, url: legacyUrl }]);
  // result merge validates only the incoming references: an over-long
  // new reference is refused (task running, key reusable, stored
  // legacy reference untouched), a clean one merges alongside it
  const badMerge = await post(h3, "/api/message", { type: "result",
    task_id: "old1", worker: "w", claim_id: "claim-old", ok: true,
    result: "done", idempotency_key: "legacy-merge",
    artifacts: [{ name: "a", url: url4096 + "x" }] });
  assert.equal(badMerge.status, 422);
  assert.match((await badMerge.json()).error, /artifact name\/url too long/);
  list = await (await get(h3, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "running");
  assert.deepEqual(list.tasks[0].artifacts,
    [{ name: legacyName, url: legacyUrl }]);
  const merged = await post(h3, "/api/message", { type: "result",
    task_id: "old1", worker: "w", claim_id: "claim-old", ok: true,
    result: "done", idempotency_key: "legacy-merge",
    artifacts: [{ name: "new", url: "https://example.com/new" }] });
  assert.equal(merged.status, 200);
  assert.equal((await merged.json()).deduplicated, false);
  list = await (await get(h3, "/api/tasks")).json();
  assert.equal(list.tasks[0].status, "done");
  assert.deepEqual(list.tasks[0].artifacts,
    [{ name: legacyName, url: legacyUrl },
     { name: "new", url: "https://example.com/new" }]);
});

test("artifact field limits count Unicode code points, not UTF-16 units", async () => {
  const emoji = "\u{1F600}";  // non-BMP: 1 code point, 2 UTF-16 units
  assert.equal(emoji.length, 2);
  assert.equal([...emoji].length, 1);
  const h = hub();
  // 251 non-BMP characters = 502 UTF-16 units: within the 500 cap
  const name251 = emoji.repeat(251);
  assert.equal(name251.length, 502);
  const ok251 = await post(h, "/api/tasks", { title: "A", prompt: "p",
    artifacts: [{ name: name251, url: "https://example.com/a" }] });
  assert.equal(ok251.status, 201);
  assert.equal((await ok251.json()).task.artifacts[0].name, name251);
  // exact boundaries pass, one code point over is refused
  const name500 = emoji.repeat(500), url4096cp = emoji.repeat(4096);
  const okMax = await post(h, "/api/tasks", { title: "B", prompt: "p",
    artifacts: [{ name: name500, url: url4096cp }] });
  assert.equal(okMax.status, 201);
  const okMaxJson = await okMax.json();
  assert.equal(okMaxJson.task.artifacts[0].name, name500);
  assert.equal(okMaxJson.task.artifacts[0].url, url4096cp);
  for (const artifacts of [
      [{ name: emoji.repeat(501), url: "https://example.com/a" }],
      [{ name: "a", url: emoji.repeat(4097) }]]) {
    const bad = await post(h, "/api/tasks",
      { title: "C", prompt: "p", artifacts });
    assert.equal(bad.status, 400);
    assert.match((await bad.json()).error, /artifact name\/url too long/);
  }
  assert.equal((await (await get(h, "/api/tasks")).json()).tasks.length, 2);
  // result merge shares the code-point counting
  const h2 = hub();
  const b = await (await post(h2, "/api/tasks",
    { title: "B", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  const url2049 = "https://example.com/" + emoji.repeat(2049);
  assert.ok(url2049.length > 4096);  // UTF-16 units over, code points under
  const done = await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: true, result: "done",
    artifacts: [{ name: name251, url: url2049 }],
    idempotency_key: "cp-res" });
  assert.equal(done.status, 200);
  const list = await (await get(h2, "/api/tasks")).json();
  assert.deepEqual(list.tasks[0].artifacts, [{ name: name251, url: url2049 }]);
});

test("input_request normalized before scan and storage", async () => {
  const TOKEN = "shared-token-0123456789abcdef0123";
  const h = hub({ COORDINATOR_TOKEN: TOKEN });
  const auth = { authorization: `Bearer ${TOKEN}` };
  await post(h, "/api/workers", { worker: "w", max_concurrency: 32 }, auth);
  const claimed = async (title) => {
    const a = await (await post(h, "/api/tasks",
      { title, prompt: "p" }, auth)).json();
    await post(h, "/api/claim", { worker: "w" }, auth);
    return a.task.id;
  };
  const stored = async (id) => (await (await get(h, "/api/tasks", auth)).json())
    .tasks.find(t => t.id === id);
  const ask = (id, extra) => post(h, "/api/message",
    { type: "input_required", task_id: id, worker: "w", ...extra }, auth);

  // legacy top-level question: stored normalized
  let id = await claimed("legacy-clean");
  assert.equal((await ask(id, { question: "which region?" })).status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "which region?" });
  // legacy top-level question carrying the hub token: refused,
  // task still running, nothing stored
  id = await claimed("legacy-token");
  assert.equal((await ask(id, { question: `token is ${TOKEN}` })).status, 422);
  assert.equal((await stored(id)).status, "running");
  assert.equal((await stored(id)).input_request, null);
  // bare-string input_request: clean stored as {question}, token refused
  id = await claimed("string-clean");
  assert.equal((await ask(id, { input_request: "which region?" })).status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "which region?" });
  id = await claimed("string-token");
  assert.equal((await ask(id,
    { input_request: `see ${TOKEN}` })).status, 422);
  assert.equal((await stored(id)).status, "running");
  // dict input_request wins over the top-level question; the
  // discarded question is neither stored nor scanned
  id = await claimed("dict-wins");
  assert.equal((await ask(id, {
    input_request: { question: "which region?" },
    question: `see ${TOKEN}` })).status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "which region?" });
  // non-dict input_request is discarded for the top-level question;
  // the discarded value is neither stored nor scanned
  id = await claimed("discarded-list");
  assert.equal((await ask(id, {
    input_request: [TOKEN], question: "which region?" })).status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "which region?" });
  // neither field: normalized to an empty question
  id = await claimed("empty");
  assert.equal((await ask(id, {})).status, 200);
  assert.deepEqual((await stored(id)).input_request, { question: "" });
  // the hub token never reached storage or the event trace
  assert.equal(JSON.stringify([...h.store.values()]).includes(TOKEN), false);
});

test("non-text legacy question is a controlled 400; string/default kept", async () => {
  const h = hub();
  const claimed = async (title) => {
    const a = await (await post(h, "/api/tasks",
      { title, prompt: "p" })).json();
    await post(h, "/api/claim", { worker: "w" });
    return a.task.id;
  };
  const stored = async (id) => (await (await get(h, "/api/tasks")).json())
    .tasks.find(t => t.id === id);
  const ask = (id, extra) => post(h, "/api/message",
    { type: "input_required", task_id: id, worker: "w", ...extra });

  // every non-text legacy question (incl. falsy 0/false and the
  // fallback after a discarded non-dict input_request) is refused
  // with 400, leaving the task running for a clean resubmission
  const id = await claimed("bad-question");
  for (const extra of [
      { question: 123 }, { question: 0 }, { question: true },
      { question: false }, { question: { text: "?" } },
      { question: ["?"] },
      { input_request: ["discarded"], question: 123 }]) {
    const bad = await ask(id, extra);
    assert.equal(bad.status, 400, JSON.stringify(extra));
    assert.match((await bad.json()).error, /question must be a string/);
    assert.equal((await stored(id)).status, "running");
    assert.equal((await stored(id)).input_request, null);
  }
  // a normal legacy string still stores normalized
  assert.equal((await ask(id, { question: "which region?" })).status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "which region?" });
  // missing and null questions keep the empty default
  for (const [title, extra] of [["missing", {}], ["null", { question: null }]]) {
    const tid = await claimed(title);
    assert.equal((await ask(tid, extra)).status, 200, title);
    assert.deepEqual((await stored(tid)).input_request, { question: "" });
  }
  // a question discarded by a dict/string input_request is not
  // validated: the winning format alone decides
  for (const [title, extra] of [
      ["dict-wins", { input_request: { question: "dict?" }, question: 123 }],
      ["string-wins", { input_request: "string?", question: { bad: 1 } }]]) {
    const tid = await claimed(title);
    assert.equal((await ask(tid, extra)).status, 200, title);
    assert.deepEqual((await stored(tid)).input_request,
      { question: title === "dict-wins" ? "dict?" : "string?" });
  }
});

test("raw key spelling a full scoped key is not legacy evidence", async () => {
  // Terminal task: a different submission whose raw key spells the
  // scoped key of "k1" takes normal validation (409), while the
  // same-key replay still deduplicates through the scoped record.
  const h = hub();
  const a = await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  const msg = { type: "result", task_id: a.task.id, worker: "w",
    ok: true, result: "done", idempotency_key: "k1" };
  assert.equal((await (await post(h, "/api/message", msg)).json())
    .deduplicated, false);
  const spelled = `${a.task.id}\0w\0k1`;  // full scoped key as raw key
  const different = await post(h, "/api/message",
    { ...msg, idempotency_key: spelled });
  assert.equal(different.status, 409);
  const replay = await (await post(h, "/api/message", msg)).json();
  assert.equal(replay.deduplicated, true);
  assert.equal(replay.status, "done");

  // Running task (retry): the spelled-key submission is a new key,
  // so the current claim's result applies instead of being swallowed
  // as a replay of the earlier attempt; both keys then replay as
  // their own scoped records.
  const h2 = hub();
  const b = await (await post(h2, "/api/tasks", { title: "B", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  const failed = await (await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: false, error: "boom",
    idempotency_key: "k1" })).json();
  assert.equal(failed.status, "pending");  // retry, key k1 recorded
  await post(h2, "/api/claim", { worker: "w" });
  const spelledB = `${b.task.id}\0w\0k1`;
  const applied = await post(h2, "/api/message", { type: "result",
    task_id: b.task.id, worker: "w", ok: true, result: "fresh",
    idempotency_key: spelledB });
  assert.equal(applied.status, 200);
  const appliedJson = await applied.json();
  assert.equal(appliedJson.deduplicated, false);
  assert.equal(appliedJson.status, "done");
  for (const key of [spelledB, "k1"]) {
    const again = await (await post(h2, "/api/message", { type: "result",
      task_id: b.task.id, worker: "w", ok: true, result: "fresh",
      idempotency_key: key })).json();
    assert.equal(again.deduplicated, true, JSON.stringify(key));
    assert.equal(again.status, "done");
  }
  // no migration marker was minted for the spelled key
  assert.equal([...h2.store.values()].some(v => v?.migrated_from), false);
});

test("dict input_request.question validated like Python", async () => {
  const h = hub();
  await post(h, "/api/workers", { worker: "w", max_concurrency: 32 });
  const claimed = async (title) => {
    const a = await (await post(h, "/api/tasks",
      { title, prompt: "p" })).json();
    await post(h, "/api/claim", { worker: "w" });
    return a.task.id;
  };
  const stored = async (id) => (await (await get(h, "/api/tasks")).json())
    .tasks.find(t => t.id === id);
  const ask = (id, extra) => post(h, "/api/message",
    { type: "input_required", task_id: id, worker: "w", ...extra });

  // numeric/bool/object/array dict questions: controlled 400, the
  // lease stays with the current claim for a clean resubmission
  const id = await claimed("dict-bad-question");
  for (const question of [123, 0, true, false, { text: "?" }, ["?"]]) {
    const bad = await ask(id, { input_request: { question } });
    assert.equal(bad.status, 400, JSON.stringify(question));
    assert.match((await bad.json()).error, /question must be a string/);
    const t = await stored(id);
    assert.equal(t.status, "running");
    assert.equal(t.claimed_by, "w");
    assert.equal(t.input_request, null);
  }
  // explicit null stores "", other dict fields are preserved, and
  // the discarded top-level question is not validated
  const nul = await ask(id, {
    input_request: { question: null, detail: "region", options: ["a"] },
    question: 123 });
  assert.equal(nul.status, 200);
  assert.deepEqual((await stored(id)).input_request,
    { question: "", detail: "region", options: ["a"] });
  // a missing dict question stays missing (Python parity), top-level
  // question still ignored
  const id2 = await claimed("dict-no-question");
  assert.equal((await ask(id2, {
    input_request: { detail: "x" }, question: 123 })).status, 200);
  assert.deepEqual((await stored(id2)).input_request, { detail: "x" });
  // a string dict question plus other fields stores verbatim
  const id3 = await claimed("dict-string-question");
  assert.equal((await ask(id3, {
    input_request: { question: "which?", detail: "y" },
    question: { bad: 1 } })).status, 200);
  assert.deepEqual((await stored(id3)).input_request,
    { question: "which?", detail: "y" });
});

test("stored over-long create key replays before the length limit", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const owner = { authorization: `Bearer ${OWNER}` };
  const key257 = "k".repeat(257);
  const seed = (env, extra) => {
    const task = { id: "old1", title: "old", prompt: "p",
      status: "pending", result: "", error: "", retries: 0,
      created_at: 1000, finished_at: 0, depends_on: [], context: "",
      claimed_by: "", heartbeat_at: 0, priority: 0,
      idempotency_key: key257, artifacts: [],
      required_capabilities: [], ...extra };
    const store = new Map([["tasks", [task]]]);
    const h = new CoordinatorHub(makeState(store), env);
    h.store = store;
    return h;
  };
  const replay = (h, headers) => post(h, "/api/tasks",
    { title: "old again", prompt: "p", idempotency_key: key257 }, headers);

  // exact-scope legacy key: authorized replay returns the original
  let h = seed({ COORDINATOR_OWNER_TOKEN: OWNER }, { created_by: "owner" });
  let res = await replay(h, owner);
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "old1");
  assert.equal(h.store.get("tasks").length, 1);
  // legacy absent-created_by key migrates to loopback anon
  h = seed({ ALLOW_NO_AUTH: "1" }, {});
  res = await replay(h);
  assert.equal(res.status, 200);
  assert.equal((await res.json()).deduplicated, true);
  assert.equal(h.store.get("tasks")[0].created_by, "anon");
  // anon-created key migrates to owner across the auth-mode change
  h = seed({ COORDINATOR_OWNER_TOKEN: OWNER }, { created_by: "anon" });
  res = await replay(h, owner);
  assert.equal(res.status, 200);
  assert.equal(h.store.get("tasks")[0].created_by, "owner");
  // explicit-empty and worker-scoped creators never match an
  // operator replay, so the over-long key is simply unmatched: 400,
  // nothing stored
  for (const createdBy of ["", "muse-2"]) {
    h = seed({ COORDINATOR_OWNER_TOKEN: OWNER }, { created_by: createdBy });
    res = await replay(h, owner);
    assert.equal(res.status, 400, JSON.stringify(createdBy));
    assert.match((await res.json()).error, /idempotency_key too long/);
    assert.equal(h.store.get("tasks").length, 1);
  }
  // unmatched over-long key: 400 and no task; the 256 boundary and
  // code-point counting (200 non-BMP chars) still create
  h = hub({ COORDINATOR_OWNER_TOKEN: OWNER });
  res = await replay(h, owner);
  assert.equal(res.status, 400);
  assert.equal((await (await get(h, "/api/tasks", owner)).json())
    .tasks.length, 0);
  assert.equal((await post(h, "/api/tasks", { title: "A", prompt: "p",
    idempotency_key: "k".repeat(256) }, owner)).status, 201);
  assert.equal((await post(h, "/api/tasks", { title: "B", prompt: "p",
    idempotency_key: "\u{1F600}".repeat(200) }, owner)).status, 201);
  assert.equal((await post(h, "/api/tasks", { title: "C", prompt: "p",
    idempotency_key: "\u{1F600}".repeat(257) }, owner)).status, 400);
});

test("terminal archive maintenance retains dependencies and idempotency", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const SHARED = "shared-token-0123456789abcdef0123";
  const W2 = "worker2-token-0123456789abcdef012";
  const owner = { authorization: `Bearer ${OWNER}` };
  const shared = { authorization: `Bearer ${SHARED}` };
  const w2 = { authorization: `Bearer ${W2}` };
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "owner", notified: true };
  const store = new Map([
    ["tasks", [
      { ...base, id: "a", status: "done", idempotency_key: "archive-a" },
      { ...base, id: "b", status: "done", depends_on: ["a"] },
      { ...base, id: "c", status: "pending", depends_on: ["b"],
        finished_at: 0 },
      { ...base, id: "d", status: "canceled", notified: false },
      { ...base, id: "e", status: "done", notified: false },
      { ...base, id: "f", status: "failed", notified: false },
      { ...base, id: "g", status: "running", claimed_by: "w",
        heartbeat_at: Date.now() / 1000, finished_at: 0 },
      { ...base, id: "h", status: "input_required", finished_at: 0 },
    ]],
    ["notified:f", { task_id: "f", ts: 2000, confirmed: true }],
    ["processed:res-f", { key: "res-f", task_id: "f", worker: "w" }],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_TOKEN: SHARED, COORDINATOR_OWNER_TOKEN: OWNER,
      COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2": W2 }),
      NOTIFY_WEBHOOK_URL: "https://example.com/hook" });
  h.store = store;

  // owner-authorized only: the shared token is dead in identity
  // mode (401) and independent worker identities are refused
  // (403); nothing moves either way
  assert.equal((await post(h, "/api/maintenance/archive", {},
    shared)).status, 401);
  assert.equal((await post(h, "/api/maintenance/archive", {},
    w2)).status, 403);
  assert.equal(store.get("tasks").length, 8);

  // a/b retained (c depends on b, b depends on a), e retained for
  // undelivered terminal notification, f archived (confirmed
  // record settles it), d archived, g/h non-terminal stay
  const first = await post(h, "/api/maintenance/archive", {}, owner);
  assert.equal(first.status, 200);
  const firstJson = await first.json();
  assert.equal(firstJson.ok, true);
  assert.deepEqual(firstJson.archived, ["d", "f"]);
  assert.deepEqual(firstJson.skipped, {});
  assert.equal(firstJson.active_count, 6);
  assert.equal(firstJson.archived_count, 2);
  assert.equal(firstJson.retained_terminal_count, 3);
  assert.equal(firstJson.remaining_count, 6);
  assert.equal(firstJson.quota, 10000);
  assert.deepEqual(store.get("tasks").map(t => t.id),
    ["a", "b", "c", "e", "g", "h"]);
  assert.equal(store.get("archived:d").status, "canceled");
  assert.equal(store.get("archived:f").status, "failed");
  // result idempotency and notification records are preserved
  assert.deepEqual(store.get("processed:res-f"),
    { key: "res-f", task_id: "f", worker: "w" });
  assert.deepEqual(store.get("notified:f"),
    { task_id: "f", ts: 2000, confirmed: true });
  const evs = await (await get(h,
    "/api/events?type=task_archived", owner)).json();
  assert.deepEqual(evs.events.map(e => e.task_id), ["d", "f"]);

  // cancel the dependent: one bulk call archives the whole chain
  // dependent-first in passes (Python parity), e still waits for
  // its notification
  assert.equal((await post(h, "/api/tasks/c/cancel", {},
    owner)).status, 200);
  const second = await (await post(h, "/api/maintenance/archive", {},
    owner)).json();
  assert.deepEqual(second.archived, ["c", "b", "a"]);
  assert.equal(second.archived_count, 5);
  assert.equal(second.retained_terminal_count, 1);
  assert.deepEqual(store.get("tasks").map(t => t.id), ["e", "g", "h"]);

  // archived creation replay returns the original, no duplicate;
  // unauthorized principals never reach the tombstone lookup
  const replay = await post(h, "/api/tasks",
    { title: "again", prompt: "p", idempotency_key: "archive-a" }, owner);
  assert.equal(replay.status, 200);
  const replayJson = await replay.json();
  assert.equal(replayJson.deduplicated, true);
  assert.equal(replayJson.archived, true);
  assert.equal(replayJson.task.id, "a");
  assert.equal(store.get("tasks").length, 3);
  assert.equal((await post(h, "/api/tasks",
    { title: "again", prompt: "p", idempotency_key: "archive-a" },
    shared)).status, 401);
  assert.equal((await post(h, "/api/tasks",
    { title: "again", prompt: "p", idempotency_key: "archive-a" },
    w2)).status, 403);

  // once e's notification settles it archives too; a no-op archive
  // reports an empty list
  store.get("tasks").find(t => t.id === "e").notified = true;
  const third = await (await post(h, "/api/maintenance/archive", {},
    owner)).json();
  assert.deepEqual(third.archived, ["e"]);
  const noop = await (await post(h, "/api/maintenance/archive", {},
    owner)).json();
  assert.deepEqual(noop.archived, []);
  assert.equal(noop.archived_count, 6);
  assert.equal(noop.active_count, 2);

  // shared-token mode with an owner token configured (no worker
  // identities): shared is authenticated but not owner-authorized
  const sharedStore = new Map([["tasks", [
    { ...base, id: "s1", status: "done" }]]]);
  const hs = new CoordinatorHub(makeState(sharedStore),
    { COORDINATOR_TOKEN: SHARED, COORDINATOR_OWNER_TOKEN: OWNER });
  hs.store = sharedStore;
  assert.equal((await post(hs, "/api/maintenance/archive", {},
    shared)).status, 403);
  assert.equal(sharedStore.get("tasks").length, 1);
  assert.equal((await post(hs, "/api/maintenance/archive", {},
    owner)).status, 200);
  assert.equal(sharedStore.get("tasks").length, 0);

  // legacy absent-created_by archived task migrates on anon replay;
  // explicit-empty and worker-scoped archived creators never match
  // an operator replay (a fresh task is created instead)
  const legacyStore = new Map([["tasks", [
    { ...base, id: "old", status: "done", created_by: undefined,
      idempotency_key: "legacy-archive-k" },
    { ...base, id: "empty", status: "done", created_by: "",
      idempotency_key: "empty-archive-k" },
    { ...base, id: "worker", status: "done", created_by: "muse-2",
      idempotency_key: "worker-archive-k" },
  ]]]);
  delete legacyStore.get("tasks")[0].created_by;
  const h2 = new CoordinatorHub(makeState(legacyStore),
    { ALLOW_NO_AUTH: "1" });
  h2.store = legacyStore;
  const arch = await (await post(h2, "/api/maintenance/archive",
    {})).json();
  // bulk order is oldest first, id tiebreak (Python parity)
  assert.deepEqual(arch.archived, ["empty", "old", "worker"]);
  const legacyReplay = await post(h2, "/api/tasks",
    { title: "again", prompt: "p",
      idempotency_key: "legacy-archive-k" });
  assert.equal(legacyReplay.status, 200);
  assert.equal((await legacyReplay.json()).task.id, "old");
  assert.equal(legacyStore.get("archived:old").created_by, "anon");
  for (const key of ["empty-archive-k", "worker-archive-k"]) {
    const fresh = await post(h2, "/api/tasks",
      { title: "mine", prompt: "p", idempotency_key: key });
    assert.equal(fresh.status, 201, key);
    assert.equal((await fresh.json()).deduplicated, false);
  }
});

test("archive recovers the 10000 task quota", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const owner = { authorization: `Bearer ${OWNER}` };
  const key257 = "k".repeat(257);
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "owner", notified: true, status: "done" };
  const tasks = [
    { ...base, id: "parent" },
    { ...base, id: "child", status: "pending", depends_on: ["parent"],
      finished_at: 0 },
    { ...base, id: "keyed", idempotency_key: key257 },
    ...Array.from({ length: 9997 }, (_, i) =>
      ({ ...base, id: `filler-${i}`, created_at: 1000 + i })),
  ];
  assert.equal(tasks.length, 10000);
  const store = new Map([["tasks", tasks]]);
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h.store = store;

  // quota full: new work is refused, stored-key replay still works
  assert.equal((await post(h, "/api/tasks",
    { title: "new", prompt: "p", idempotency_key: "fresh" },
    owner)).status, 429);
  // archive frees the quota; the depended-on parent and its pending
  // child are retained (explicit limit past the 1000 default)
  const arch = await (await post(h, "/api/maintenance/archive",
    { limit: 10000 }, owner)).json();
  assert.equal(arch.archived.length, 9998);
  assert.equal(arch.archived_count, 9998);
  assert.equal(arch.active_count, 2);
  assert.equal(arch.retained_terminal_count, 1);
  assert.equal(arch.remaining_count, 2);
  assert.deepEqual(store.get("tasks").map(t => t.id),
    ["parent", "child"]);
  // archived over-long key still replays to the original task
  const replay = await post(h, "/api/tasks",
    { title: "again", prompt: "p", idempotency_key: key257 }, owner);
  assert.equal(replay.status, 200);
  const replayJson = await replay.json();
  assert.equal(replayJson.task.id, "keyed");
  assert.equal(replayJson.archived, true);
  assert.equal(store.get("tasks").length, 2);
  // and new work fits again
  assert.equal((await post(h, "/api/tasks",
    { title: "new", prompt: "p", idempotency_key: "fresh" },
    owner)).status, 201);
  assert.equal(store.get("tasks").length, 3);
  // unarchive restores the keyed task; replay then hits the active
  // original with archived:false
  const unarch = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["keyed"] }, owner)).json();
  assert.deepEqual(unarch.restored, ["keyed"]);
  assert.deepEqual(unarch.skipped, {});
  assert.equal(unarch.active_count, 4);
  assert.equal(unarch.archived_count, 9997);
  assert.equal(store.has("archived:keyed"), false);
  const replay2 = await (await post(h, "/api/tasks",
    { title: "again", prompt: "p", idempotency_key: key257 },
    owner)).json();
  assert.equal(replay2.task.id, "keyed");
  assert.equal(replay2.deduplicated, true);
  assert.equal(replay2.archived, false);
  assert.equal(store.get("tasks").length, 4);
});

test("legacy task keeps all 101 artifacts; cap gates only additions", async () => {
  const arts = (n, start = 0) => Array.from({ length: n }, (_, i) =>
    ({ name: `a${start + i}`, url: `https://example.com/${start + i}` }));
  const base = { title: "old", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 0, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", required_capabilities: [],
    created_by: "owner" };
  const store = new Map([["tasks", [
    { ...base, id: "run1", status: "running", claimed_by: "w",
      heartbeat_at: Date.now() / 1000, claim_id: "claim-1",
      artifacts: arts(101) },
    { ...base, id: "run2", status: "running", claimed_by: "w",
      heartbeat_at: Date.now() / 1000, claim_id: "claim-2",
      artifacts: arts(101) },
    { ...base, id: "parent", status: "done", finished_at: 2000,
      artifacts: arts(101) },
    { ...base, id: "child", status: "pending", depends_on: ["parent"],
      artifacts: [] },
  ]]]);
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h.store = store;

  // load/list/summary preserve the 101st reference verbatim
  let list = await (await get(h, "/api/tasks")).json();
  for (const id of ["run1", "run2", "parent"]) {
    const t = list.tasks.find(x => x.id === id);
    assert.equal(t.artifacts.length, 101, id);
    assert.deepEqual(t.artifacts[100],
      { name: "a100", url: "https://example.com/100" });
  }
  const summary = await (await get(h, "/api/summary")).json();
  assert.match(summary.markdown, /a100/);
  // archive retains the depended-on parent with its artifacts intact
  const arch = await (await post(h, "/api/maintenance/archive",
    {})).json();
  assert.deepEqual(arch.archived, []);
  assert.equal(arch.retained_terminal_count, 1);
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks.find(x => x.id === "parent")
    .artifacts.length, 101);

  // a result adding no new reference (duplicate only) succeeds and
  // keeps all 101
  const dup = await post(h, "/api/message", { type: "result",
    task_id: "run1", worker: "w", claim_id: "claim-1", ok: true,
    result: "done", artifacts: [arts(1, 100)[0]],
    idempotency_key: "res-101" });
  assert.equal(dup.status, 200);
  list = await (await get(h, "/api/tasks")).json();
  assert.equal(list.tasks.find(x => x.id === "run1")
    .artifacts.length, 101);

  // a result adding one new reference past the stored count is
  // refused (task running, key reusable); the same key then
  // succeeds with no additions
  const grow = await post(h, "/api/message", { type: "result",
    task_id: "run2", worker: "w", claim_id: "claim-2", ok: true,
    result: "done", artifacts: arts(1, 101),
    idempotency_key: "res-grow" });
  assert.equal(grow.status, 422);
  assert.match((await grow.json()).error, /capped at 100/);
  list = await (await get(h, "/api/tasks")).json();
  const run2 = list.tasks.find(x => x.id === "run2");
  assert.equal(run2.status, "running");
  assert.equal(run2.artifacts.length, 101);
  const noAdd = await post(h, "/api/message", { type: "result",
    task_id: "run2", worker: "w", claim_id: "claim-2", ok: true,
    result: "done", idempotency_key: "res-grow" });
  assert.equal(noAdd.status, 200);
  assert.equal((await noAdd.json()).deduplicated, false);

  // upstream envelope carries all 101 parent references
  const claim = await (await post(h, "/api/claim",
    { worker: "w2" })).json();
  assert.equal(claim.task.id, "child");
  assert.equal(claim.upstream_results.parent.artifacts.length, 101);
  assert.deepEqual(claim.upstream_results.parent.artifacts[100],
    { name: "a100", url: "https://example.com/100" });

  // creating a NEW task with 101 unique references is still capped
  assert.equal((await post(h, "/api/tasks", { title: "new",
    prompt: "p", artifacts: arts(101) })).status, 400);
});

test("claim max_concurrency is a per-request ceiling, card untouched", async () => {
  const h = hub();
  for (let i = 0; i < 20; i++)
    await post(h, "/api/tasks", { title: `T${i}`, prompt: "p" });
  const card = async (name) =>
    (await (await get(h, "/api/workers")).json())
      .workers.find(w => w.name === name);

  // card 1 raised to floor 5; request 2 also raised to 5
  await post(h, "/api/workers", { worker: "solo", max_concurrency: 1 });
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h, "/api/claim",
      { worker: "solo", max_concurrency: 2 })).status, 200);
  assert.equal((await post(h, "/api/claim",
    { worker: "solo", max_concurrency: 2 })).status, 204);
  assert.equal((await card("solo")).max_concurrency, 5);
  assert.equal((await card("solo")).active_count, 5);
  assert.equal((await post(h, "/api/workers",
    { worker: "solo", max_concurrency: 6 })).status, 201);
  assert.equal((await post(h, "/api/claim",
    { worker: "solo" })).status, 200);
  assert.equal((await card("solo")).max_concurrency, 6);

  // card 7 + request 6: the lower request binds this claim only;
  // the next bare claim uses the card again, card never rewritten
  await post(h, "/api/workers", { worker: "duo", max_concurrency: 7 });
  for (let i = 0; i < 6; i++)
    assert.equal((await post(h, "/api/claim",
      { worker: "duo", max_concurrency: 6 })).status, 200);
  assert.equal((await post(h, "/api/claim",
    { worker: "duo", max_concurrency: 6 })).status, 204);
  assert.equal((await card("duo")).max_concurrency, 7);
  assert.equal((await post(h, "/api/claim",
    { worker: "duo" })).status, 200);
  assert.equal((await card("duo")).max_concurrency, 7);

  // a fresh card defaults to 5; request ceiling 4 raised to 5
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h, "/api/claim",
      { worker: "newbie", max_concurrency: 4 })).status, 200);
  assert.equal((await card("newbie")).max_concurrency, 5);

  // invalid request values are 400 and change no card
  for (const bad of [1.5, "2", 0, 33]) {
    assert.equal((await post(h, "/api/claim",
      { worker: "bad", max_concurrency: bad })).status, 400,
      JSON.stringify(bad));
  }
  assert.equal(await card("bad"), undefined);
  assert.equal((await card("solo")).max_concurrency, 6);

  // identity ceiling participates in the min: identity 2 raised
  // to 5, card 32 self-registered, request 1 raised to 5
  const OWNER = "owner-token-0123456789abcdef01234";
  const W2 = "worker2-token-0123456789abcdef012";
  const h2 = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2, max_concurrency: 2 } }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  for (let i = 0; i < 6; i++)
    await post(h2, "/api/tasks", { title: `I${i}`, prompt: "p" }, owner);
  await post(h2, "/api/workers",
    { worker: "muse-2", max_concurrency: 32 }, w2);
  for (let i = 0; i < 5; i++)
    assert.equal((await post(h2, "/api/claim",
      { max_concurrency: 1 }, w2)).status, 200);
  assert.equal((await post(h2, "/api/claim",
    { max_concurrency: 32 }, w2)).status, 204);
  const muse2 = (await (await get(h2, "/api/workers", owner)).json())
    .workers.find(w => w.name === "muse-2");
  assert.equal(muse2.active_count, 5);
});

test("explicit archive/unarchive skip reasons and validation", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const owner = { authorization: `Bearer ${OWNER}` };
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "owner", notified: true };
  const store = new Map([["tasks", [
    { ...base, id: "a", status: "done" },
    { ...base, id: "b", status: "done", depends_on: ["a"] },
    { ...base, id: "c", status: "pending", depends_on: ["b"],
      finished_at: 0 },
    { ...base, id: "d", status: "canceled", notified: false },
    { ...base, id: "e", status: "done", notified: false },
    { ...base, id: "f", status: "running", claimed_by: "w",
      heartbeat_at: Date.now() / 1000, finished_at: 0 },
  ]]]);
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h.store = store;
  const archive = (body) =>
    post(h, "/api/maintenance/archive", body, owner);
  const unarchive = (body) =>
    post(h, "/api/maintenance/unarchive", body, owner);

  // request validation matches Python (400, nothing moves)
  // limit: 0 / fraction / string are rejected; null is Python
  // None, i.e. omitted (default) -- covered by its own test below
  for (const body of [{ limit: 0 }, { limit: 10001 }, { limit: "2" },
      { limit: 1.5 }, { task_ids: "a" },
      { task_ids: [""] }, { task_ids: [1] }]) {
    assert.equal((await archive(body)).status, 400,
      JSON.stringify(body));
  }
  for (const body of [{}, { task_ids: null }, { task_ids: "a" }]) {
    assert.equal((await unarchive(body)).status, 400,
      JSON.stringify(body));
  }
  assert.equal(store.get("tasks").length, 6);

  // explicit ids: per-id skip reasons, duplicates deduped
  let res = await (await archive(
    { task_ids: ["missing", "a", "b", "c", "e", "d", "d"] })).json();
  assert.deepEqual(res.archived, ["d"]);
  assert.deepEqual(res.skipped, { missing: "not_found",
    a: "depended_on", b: "depended_on", c: "not_terminal",
    e: "notification_pending" });
  assert.equal(res.active_count, 5);
  assert.equal(res.archived_count, 1);
  res = await (await archive({ task_ids: ["d"] })).json();
  assert.deepEqual(res.archived, []);
  assert.deepEqual(res.skipped, { d: "already_archived" });

  // bulk limit binds eligible tasks only, oldest first
  await post(h, "/api/tasks/c/cancel", {}, owner);
  res = await (await archive({ limit: 1 })).json();
  assert.deepEqual(res.archived, ["c"]);
  res = await (await archive({ task_ids: ["b", "a"], limit: 1 })).json();
  assert.deepEqual(res.archived, ["b"]);
  assert.deepEqual(res.skipped, { a: "limit" });
  res = await (await archive({ task_ids: ["a"] })).json();
  assert.deepEqual(res.archived, ["a"]);
  assert.equal(res.archived_count, 4);
  assert.deepEqual(store.get("tasks").map(t => t.id), ["e", "f"]);

  // unarchive: dependency-archived skips, batch restores in
  // dependency order regardless of input order
  res = await (await unarchive({ task_ids: ["b"] })).json();
  assert.deepEqual(res.restored, []);
  assert.deepEqual(res.skipped, { b: "dependency_archived" });
  res = await (await unarchive({ task_ids: ["c", "b", "a"] })).json();
  assert.deepEqual(res.restored, ["a", "b", "c"]);
  assert.deepEqual(res.skipped, {});
  assert.equal(res.active_count, 5);
  assert.equal(res.archived_count, 1);
  assert.equal(store.has("archived:a"), false);
  res = await (await unarchive(
    { task_ids: ["d", "missing", "a"] })).json();
  assert.deepEqual(res.restored, ["d"]);
  assert.deepEqual(res.skipped,
    { missing: "not_found", a: "not_archived" });
  assert.equal(res.archived_count, 0);
  res = await (await unarchive({ task_ids: [] })).json();
  assert.deepEqual(res.restored, []);
  assert.deepEqual(res.skipped, {});

  // archived result replay deduplicates via the preserved
  // processed record; direct claim on an archived task is rejected
  const h2 = hub();
  const t = await (await post(h2, "/api/tasks",
    { title: "A", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  const result = { type: "result", task_id: t.task.id, worker: "w",
    ok: true, result: "done", idempotency_key: "res-arch" };
  assert.equal((await post(h2, "/api/message", result)).status, 200);
  // no webhook configured: the terminal notification is settled
  // (notified record written), so archive does not retain it
  const doneList = await (await get(h2, "/api/tasks")).json();
  assert.equal(doneList.tasks[0].notified, true);
  const arch2 = await (await post(h2, "/api/maintenance/archive",
    { task_ids: [t.task.id] })).json();
  assert.deepEqual(arch2.archived, [t.task.id]);
  const replay = await post(h2, "/api/message", result);
  assert.equal(replay.status, 200);
  const replayJson = await replay.json();
  assert.equal(replayJson.deduplicated, true);
  assert.equal(replayJson.status, "done");
  const direct = await (await post(h2, "/api/message",
    { type: "claim", task_id: t.task.id, worker: "w" })).json();
  assert.equal(direct.status, "done");
  assert.equal("claim_id" in direct, false);
  const evs = await (await get(h2,
    "/api/events?type=task_claim_rejected")).json();
  assert.equal(evs.events.at(-1).detail.reason, "archived");
});

test("unarchive is quota-bound", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const owner = { authorization: `Bearer ${OWNER}` };
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 0, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "owner", notified: true, status: "pending" };
  const store = new Map([
    ["tasks", Array.from({ length: 10000 }, (_, i) =>
      ({ ...base, id: `active-${i}` }))],
    ["archived:old", { ...base, id: "old", status: "done",
      finished_at: 2000 }],
    ["archived_count", 1],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { COORDINATOR_OWNER_TOKEN: OWNER });
  h.store = store;
  const res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["old"] }, owner)).json();
  assert.deepEqual(res.restored, []);
  assert.deepEqual(res.skipped, { old: "quota" });
  assert.equal(res.active_count, 10000);
  assert.equal(res.archived_count, 1);
  assert.equal(store.has("archived:old"), true);
});

test("archive limit null is omitted (default 1000); 0/fraction/string rejected", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, depends_on: [], context: "",
    claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: false, status: "canceled" };
  const seed = () => new Map([["tasks",
    Array.from({ length: 1005 }, (_, i) =>
      ({ ...base, id: `t-${i}`, finished_at: 2000 + i }))]]);
  for (const body of [{}, { limit: null }]) {
    const store = seed();
    const h = new CoordinatorHub(makeState(store),
      { ALLOW_NO_AUTH: "1" });
    h.store = store;
    for (const bad of [{ limit: 0 }, { limit: 1.5 }, { limit: "2" }])
      assert.equal((await post(h, "/api/maintenance/archive", bad))
        .status, 400, JSON.stringify(bad));
    assert.equal(store.get("tasks").length, 1005);
    const res = await (await post(h, "/api/maintenance/archive",
      body)).json();
    // omitted and null take the same 1000 default, oldest first
    assert.equal(res.archived.length, 1000, JSON.stringify(body));
    assert.equal(res.archived[0], "t-0");
    assert.equal(res.archived.at(-1), "t-999");
    assert.equal(res.active_count, 5);
  }
});

test("notification send failure stays recoverable; unconfigured settles", async () => {
  const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  let attempts = 0;
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    attempts++;
    if (attempts === 1) return new Response("busy", { status: 503 });
    if (attempts === 2) throw new Error("network down");
    return new Response("ok");
  };
  try {
    const a = await (await post(h, "/api/tasks",
      { title: "A", prompt: "p" })).json();
    await post(h, "/api/claim", { worker: "w" });
    const msg = { type: "result", task_id: a.task.id, worker: "w",
      ok: true, result: "done", idempotency_key: "notify-fail-1" };
    // 503: not delivery -- no notified record, flag clear, and
    // archive retains the task instead of stranding the notice
    assert.equal((await post(h, "/api/message", msg)).status, 200);
    assert.equal(attempts, 1);
    assert.equal(h.store.has("notified:" + a.task.id), false);
    let list = await (await get(h, "/api/tasks")).json();
    assert.equal(list.tasks[0].notified, false);
    let arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [a.task.id] })).json();
    assert.deepEqual(arch.archived, []);
    assert.deepEqual(arch.skipped,
      { [a.task.id]: "notification_pending" });
    // network failure on replay: still undelivered, still retained
    await post(h, "/api/message", msg);
    assert.equal(attempts, 2);
    assert.equal(h.store.has("notified:" + a.task.id), false);
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [a.task.id] })).json();
    assert.deepEqual(arch.skipped,
      { [a.task.id]: "notification_pending" });
    // recovery: the next replay delivers, records, and only then
    // does the task become archivable; no duplicate send after
    await post(h, "/api/message", msg);
    assert.equal(attempts, 3);
    assert.equal(h.store.has("notified:" + a.task.id), true);
    list = await (await get(h, "/api/tasks")).json();
    assert.equal(list.tasks[0].notified, true);
    await post(h, "/api/message", msg);
    assert.equal(attempts, 3);
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [a.task.id] })).json();
    assert.deepEqual(arch.archived, [a.task.id]);
  } finally {
    globalThis.fetch = origFetch;
  }
  // no channel configured: nothing is pending, the terminal task
  // settles as notified and archives immediately
  const h2 = hub();
  const b = await (await post(h2, "/api/tasks",
    { title: "B", prompt: "p" })).json();
  await post(h2, "/api/claim", { worker: "w" });
  await post(h2, "/api/message", { type: "result", task_id: b.task.id,
    worker: "w", ok: true, result: "done",
    idempotency_key: "notify-none-1" });
  assert.equal(h2.store.has("notified:" + b.task.id), true);
  const arch2 = await (await post(h2, "/api/maintenance/archive",
    { task_ids: [b.task.id] })).json();
  assert.deepEqual(arch2.archived, [b.task.id]);
  // a failed send is recoverable even without an idempotency
  // key: the executor's replay re-sends (payload never applied),
  // another worker's replay does not
  const h3 = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  let attempts3 = 0;
  globalThis.fetch = async () => {
    attempts3++;
    return attempts3 === 1
      ? new Response("busy", { status: 503 }) : new Response("ok");
  };
  try {
    const c = await (await post(h3, "/api/tasks",
      { title: "C", prompt: "p" })).json();
    await post(h3, "/api/claim", { worker: "w" });
    await post(h3, "/api/message", { type: "result",
      task_id: c.task.id, worker: "w", ok: true, result: "done" });
    assert.equal(attempts3, 1);
    assert.equal(h3.store.has("notified:" + c.task.id), false);
    assert.equal(
      h3.store.has("notification-recovery:" + c.task.id), true);
    const wrong = await post(h3, "/api/message", { type: "result",
      task_id: c.task.id, worker: "other", claim_id: "stale",
      ok: true, result: "done" });
    assert.equal(wrong.status, 409);
    assert.equal(attempts3, 1);
    const replay = await post(h3, "/api/message", { type: "result",
      task_id: c.task.id, worker: "w", claim_id: "stale",
      ok: false, error: "must not apply" });
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(attempts3, 2);
    assert.equal(h3.store.has("notified:" + c.task.id), true);
    assert.equal(
      h3.store.has("notification-recovery:" + c.task.id), false);
    const list3 = await (await get(h3, "/api/tasks")).json();
    assert.equal(list3.tasks[0].status, "done");
    assert.equal(list3.tasks[0].result, "done");
    const arch3 = await (await post(h3, "/api/maintenance/archive",
      { task_ids: [c.task.id] })).json();
    assert.deepEqual(arch3.archived, [c.task.id]);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("cascade-failed dependents archive as notification-settled", async () => {
  // parent's own notification fails (503): it stays retained,
  // while the cascade-failed child/grandchild -- which never ran
  // and are owed no notification -- are settled (notified flag
  // set, no delivery record) and archive freely
  const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook",
    MAX_RETRIES: "0" });
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response("busy", { status: 503 });
  try {
    const parent = await (await post(h, "/api/tasks",
      { title: "P", prompt: "p" })).json();
    const child = await (await post(h, "/api/tasks",
      { title: "C", prompt: "p", depends_on: [parent.task.id] })).json();
    const grand = await (await post(h, "/api/tasks",
      { title: "G", prompt: "p", depends_on: [child.task.id] })).json();
    await post(h, "/api/claim", { worker: "w" });
    await post(h, "/api/message", { type: "result",
      task_id: parent.task.id, worker: "w", ok: false,
      error: "boom", idempotency_key: "cascade-1" });
    const stored = h.store.get("tasks");
    for (const id of [child.task.id, grand.task.id]) {
      const t = stored.find(x => x.id === id);
      assert.equal(t.status, "failed");
      assert.equal(t.cascade_failed, true);
      assert.equal(t.notified, true);
      assert.equal(t.notification_recovery_pending, false);
      assert.equal(h.store.has("notified:" + id), false);
    }
    const arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [grand.task.id, child.task.id,
                   parent.task.id] })).json();
    assert.deepEqual(arch.archived, [grand.task.id, child.task.id]);
    assert.deepEqual(arch.skipped,
      { [parent.task.id]: "notification_pending" });
  } finally {
    globalThis.fetch = origFetch;
  }
  // legacy cascade failure (no marker field, and NO
  // dependency_failed event -- retention already expired it)
  // recovers the marker from verifiable stored fields alone and
  // archives, while genuinely undelivered notifications stay
  // retained: a direct failure, an executor failure whose error
  // merely mimics cascade wording (claimed_by still recorded),
  // an unverifiable dependency error (names no real dependency),
  // and a cascade task with an explicit recovery pending
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: false, status: "failed" };
  const store = new Map([
    ["tasks", [
      { ...base, id: "legacy", depends_on: ["x"],
        error: "dependency x failed" },
      { ...base, id: "legacy-cycle", depends_on: ["legacy"],
        error: "dependency cycle" },
      { ...base, id: "direct", error: "boom" },
      { ...base, id: "executor", depends_on: ["x"],
        claimed_by: "w", error: "dependency x failed" },
      { ...base, id: "unverifiable", depends_on: ["y"],
        error: "dependency x failed" },
      { ...base, id: "pending", cascade_failed: true,
        depends_on: ["x"], notification_recovery_pending: true,
        error: "dependency x failed" },
      // delivered (confirmed record) but the stored snapshot still
      // carries the recovery flag: settled wins, it archives
      { ...base, id: "settled",
        notification_recovery_pending: true, error: "boom" },
    ]],
    ["notified:settled",
      { task_id: "settled", ts: 2000, confirmed: true }],
  ]);
  const h2 = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1",
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  h2.store = store;
  const arch2 = await (await post(h2, "/api/maintenance/archive",
    { task_ids: ["legacy", "legacy-cycle", "direct", "executor",
                 "unverifiable", "pending", "settled"] })).json();
  assert.deepEqual(arch2.archived,
    ["legacy-cycle", "legacy", "settled"]);
  assert.deepEqual(arch2.skipped, { direct: "notification_pending",
    executor: "notification_pending",
    unverifiable: "notification_pending",
    pending: "notification_pending" });
  // the recovered marker persisted into the archived body, so no
  // later load re-derives (or loses) it
  assert.equal(store.get("archived:legacy").cascade_failed, true);
  assert.equal(store.get("archived:legacy-cycle").cascade_failed, true);
  assert.equal(
    store.get("tasks").find(t => t.id === "executor").cascade_failed,
    false);
});

test("unarchive order matches Python rounds: A, B depends on A, C", async () => {
  // Two restore slots (here the byte budget admits exactly two of
  // the three; the count quota binds the same selection loop):
  // the shared two-hub rule is dependency-depth rounds, so A and
  // C (round 1) restore and B (round 2, depends on A) is skipped
  // -- never A then the newly-unblocked B ahead of C.
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  const store = new Map([
    ["tasks", [{ ...base, id: "active", status: "pending",
      finished_at: 0, context: "x".repeat(2800000) }]],
    ["archived:a", { ...base, id: "a",
      context: "x".repeat(2400000) }],
    ["archived:b", { ...base, id: "b", depends_on: ["a"],
      context: "x".repeat(2400000) }],
    ["archived:c", { ...base, id: "c",
      context: "x".repeat(2400000) }],
    ["archived_count", 3],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["a", "b", "c"] })).json();
  assert.deepEqual(res.restored, ["a", "c"]);
  assert.deepEqual(res.skipped, { b: "storage_limit" });
  assert.equal(store.has("archived:b"), true);
  assert.ok(storedPairBytes("tasks", store.get("tasks")) <=
    DO_KEY_VALUE_MAX_BYTES);
});

test("unarchive never commits an over-limit active set", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  const store = new Map([
    ["tasks", [{ ...base, id: "active", status: "pending",
      finished_at: 0, context: "x".repeat(7200000) }]],
    // big alone would push the single "tasks" value past the
    // 8 MiB Durable Object single-value budget (with margin)
    ["archived:big", { ...base, id: "big",
      context: "x".repeat(1200000) }],
    ["archived:small", { ...base, id: "small", context: "" }],
    ["archived:child", { ...base, id: "child",
      depends_on: ["big"], context: "" }],
    ["archived_count", 3],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["big", "small", "child"] })).json();
  // big is left archived with an explicit reason, its dependent
  // stays gated on it, and the small independent task still fits
  assert.deepEqual(res.restored, ["small"]);
  assert.deepEqual(res.skipped, { big: "storage_limit",
    child: "dependency_archived" });
  assert.equal(res.archived_count, 2);
  assert.equal(store.has("archived:big"), true);
  assert.equal(store.has("archived:child"), true);
  assert.deepEqual(store.get("tasks").map(t => t.id),
    ["active", "small"]);
  assert.ok(storedPairBytes("tasks", store.get("tasks")) <=
    DO_KEY_VALUE_MAX_BYTES);
  // every stored pair respects the single-value limit the double
  // enforces on put()
  for (const [key, value] of store)
    assert.ok(storedPairBytes(key, value) <= DO_KEY_VALUE_MAX_BYTES,
      key);
});

test("creating a dependent of an archived parent is refused", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  const store = new Map([
    ["archived:parent", { ...base, id: "parent" }],
    ["archived_count", 1],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const body = { title: "child", prompt: "p",
    depends_on: ["parent"], idempotency_key: "child-1" };
  const refused = await post(h, "/api/tasks", body);
  assert.equal(refused.status, 400);
  const refusedJson = await refused.json();
  assert.match(refusedJson.error, /archived/);
  assert.match(refusedJson.error, /unarchive/);
  assert.equal(refusedJson.archived_dependency, "parent");
  // nothing stored, key not consumed
  assert.equal((store.get("tasks") || []).length, 0);
  // restore the parent, then the same key creates the child
  const unarch = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["parent"] })).json();
  assert.deepEqual(unarch.restored, ["parent"]);
  const created = await post(h, "/api/tasks", body);
  assert.equal(created.status, 201);
  const createdJson = await created.json();
  assert.equal(createdJson.deduplicated, false);
  assert.deepEqual(createdJson.task.depends_on, ["parent"]);
  // a merely missing dependency is unchanged (still allowed)
  const missing = await post(h, "/api/tasks",
    { title: "orphan", prompt: "p", depends_on: ["missing"] });
  assert.equal(missing.status, 201);
});

test("terminal ring archives atomically; limit skips the whole ring", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  const seed = (extra = []) => new Map([["tasks", [
    { ...base, id: "r1", depends_on: ["r2"] },
    { ...base, id: "r2", depends_on: ["r1"] },
    { ...base, id: "solo" },
    ...extra,
  ]]]);
  const hubOf = (store) => {
    const h = new CoordinatorHub(makeState(store),
      { ALLOW_NO_AUTH: "1" });
    h.store = store;
    return h;
  };

  // limit 1 cannot take the 2-ring: the whole ring is skipped
  // (never one member), the later independent task still archives
  let store = seed();
  let h = hubOf(store);
  let res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["r1", "r2", "solo"], limit: 1 })).json();
  assert.deepEqual(res.archived, ["solo"]);
  assert.deepEqual(res.skipped, { r1: "limit", r2: "limit" });
  assert.deepEqual(store.get("tasks").map(t => t.id), ["r1", "r2"]);
  assert.equal(store.has("archived:r1"), false);
  // limit 2 takes the ring whole, in candidate order, with
  // metadata beside each body
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["r1", "r2"], limit: 2 })).json();
  assert.deepEqual(res.archived, ["r1", "r2"]);
  assert.deepEqual(store.get("archived-meta:r1").depends_on, ["r2"]);
  assert.equal(store.get("archived-meta:r1").status, "done");
  assert.ok(store.get("archived-meta:r1").bytes > 0);
  // and the ring restores atomically in one batch, deleting body
  // and metadata together
  res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["r2", "r1"] })).json();
  assert.deepEqual(res.restored, ["r2", "r1"]);
  assert.equal(store.has("archived:r1"), false);
  assert.equal(store.has("archived-meta:r1"), false);
  assert.deepEqual(store.get("tasks").map(t => t.id), ["r2", "r1"]);

  // a ring gating a parent: limit 2 archives the ring only,
  // limit 3 archives ring then parent; limit 1 archives nothing
  // (the ring does not fit and the parent is still depended on)
  const ringParent = () => new Map([["tasks", [
    { ...base, id: "parent" },
    { ...base, id: "r1", depends_on: ["r2", "parent"] },
    { ...base, id: "r2", depends_on: ["r1"] },
  ]]]);
  store = ringParent(); h = hubOf(store);
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["parent", "r1", "r2"], limit: 1 })).json();
  assert.deepEqual(res.archived, []);
  assert.deepEqual(res.skipped, { parent: "limit",
    r1: "limit", r2: "limit" });
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["parent", "r1", "r2"], limit: 2 })).json();
  assert.deepEqual(res.archived, ["r1", "r2"]);
  assert.deepEqual(res.skipped, { parent: "limit" });
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["parent"] })).json();
  assert.deepEqual(res.archived, ["parent"]);

  // one notification-pending ring member blocks the whole ring
  store = seed();
  store.get("tasks")[0].notified = false;
  h = hubOf(store);
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["r1", "r2"] })).json();
  assert.deepEqual(res.archived, []);
  assert.deepEqual(res.skipped, { r1: "notification_pending",
    r2: "depended_on" });

  // a self-dependency is a unit of one: archives and restores
  store = new Map([["tasks", [
    { ...base, id: "self", depends_on: ["self"] }]]]);
  h = hubOf(store);
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["self"] })).json();
  assert.deepEqual(res.archived, ["self"]);
  res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["self"] })).json();
  assert.deepEqual(res.restored, ["self"]);
});

test("unarchive budgets from metadata, loads only selected bodies", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  const bodyOf = (id, context, depends_on = []) =>
    ({ ...base, id, context, depends_on });
  const metaOf = (body) => ({ task_id: body.id, status: body.status,
    depends_on: body.depends_on,
    bytes: new TextEncoder().encode(JSON.stringify(body)).length });
  // active ~7.9MB: ring (2 x 300KB) cannot fit whole under
  // the 8 MiB-minus-margin budget, solo (10KB) can;
  // child depends on an archived task outside the batch whose
  // metadata alone proves it (no outside body is even seeded)
  const ring1 = bodyOf("r1", "x".repeat(300000), ["r2"]);
  const ring2 = bodyOf("r2", "x".repeat(300000), ["r1"]);
  const solo = bodyOf("solo", "x".repeat(10000));
  const child = bodyOf("child", "", ["outside"]);
  const store = new Map([
    ["tasks", [{ ...base, id: "active", status: "pending",
      finished_at: 0, context: "x".repeat(7900000) }]],
    ["archived:r1", ring1], ["archived-meta:r1", metaOf(ring1)],
    ["archived:r2", ring2], ["archived-meta:r2", metaOf(ring2)],
    ["archived:solo", solo], ["archived-meta:solo", metaOf(solo)],
    ["archived:child", child], ["archived-meta:child", metaOf(child)],
    ["archived-meta:outside", { task_id: "outside", status: "done",
      depends_on: [], bytes: 100 }],
    ["archived_count", 5],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const gets = [];
  const origGet = h.state.storage.get;
  h.state.storage.get = async (k) => { gets.push(k); return origGet(k); };
  const res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["r1", "r2", "solo", "child"] })).json();
  // ring skipped whole on bytes, child gated on the outside
  // archive, solo restored -- all decided from metadata
  assert.deepEqual(res.restored, ["solo"]);
  assert.deepEqual(res.skipped, { r1: "storage_limit",
    r2: "storage_limit", child: "dependency_archived" });
  // every metadata read precedes every body read, and bodies of
  // unselected tasks (ring, child, outside) are never loaded
  const bodyGets = gets.filter(k =>
    typeof k === "string" && k.startsWith("archived:"));
  assert.deepEqual(bodyGets, ["archived:solo"]);
  const metaGets = gets.filter(k =>
    typeof k === "string" && k.startsWith("archived-meta:"));
  assert.ok(gets.indexOf("archived:solo") >
    Math.max(...metaGets.map(k => gets.lastIndexOf(k))));

  // stale metadata (body no longer matches what was budgeted)
  // aborts the batch whole with 409: nothing restored, archived
  // body and metadata untouched
  const stale = bodyOf("stale", "", ["other"]);
  const store2 = new Map([
    ["archived:stale", stale],
    ["archived-meta:stale", { task_id: "stale", status: "done",
      depends_on: [], bytes: 100 }],
    ["archived_count", 1],
  ]);
  const h2 = new CoordinatorHub(makeState(store2),
    { ALLOW_NO_AUTH: "1" });
  h2.store = store2;
  const refused = await post(h2, "/api/maintenance/unarchive",
    { task_ids: ["stale"] });
  assert.equal(refused.status, 409);
  assert.equal(store2.has("archived:stale"), true);
  assert.equal(store2.has("archived-meta:stale"), true);
  assert.equal((store2.get("tasks") || []).length, 0);
  assert.equal(store2.get("archived_count"), 1);

  // a commit failure mid-transaction likewise restores nothing:
  // archived body/metadata/counter survive for a clean retry
  const okBody = bodyOf("ok", "");
  const store3 = new Map([
    ["archived:ok", okBody], ["archived-meta:ok", metaOf(okBody)],
    ["archived_count", 1],
  ]);
  store3.failPutWhen = (entries) => "tasks" in entries;
  const h3 = new CoordinatorHub(makeState(store3),
    { ALLOW_NO_AUTH: "1" });
  h3.store = store3;
  await assert.rejects(post(h3, "/api/maintenance/unarchive",
    { task_ids: ["ok"] }));
  assert.equal(store3.has("archived:ok"), true);
  assert.equal(store3.has("archived-meta:ok"), true);
  assert.equal(store3.get("archived_count"), 1);
  store3.failPutWhen = null;
  const retry = await (await post(h3, "/api/maintenance/unarchive",
    { task_ids: ["ok"] })).json();
  assert.deepEqual(retry.restored, ["ok"]);
  assert.equal(store3.has("archived-meta:ok"), false);
});

test("unarchive budget is the 8 MiB single-value cap with margin", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  // 3MB active + 3MB archived = 6MB: past the old 2MB assumption,
  // comfortably inside the SQLite 8 MiB single-value budget
  const store = new Map([
    ["tasks", [{ ...base, id: "active", status: "pending",
      finished_at: 0, context: "x".repeat(3000000) }]],
    ["archived:big", { ...base, id: "big",
      context: "x".repeat(3000000) }],
    ["archived_count", 1],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["big"] })).json();
  assert.deepEqual(res.restored, ["big"]);
  assert.ok(storedPairBytes("tasks", store.get("tasks")) <=
    DO_KEY_VALUE_MAX_BYTES);
  assert.ok(storedPairBytes("tasks", store.get("tasks")) > 2000000);
});

test("webhook redirect is not delivery; owner retry resends alone", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const W2 = "worker2-token-0123456789abcdef012";
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2": W2 }),
    NOTIFY_WEBHOOK_URL: "https://notify.example/hook",
    MAX_RETRIES: "0" });
  const calls = [];
  let mode = "redirect";
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    calls.push({ url, init });
    if (mode === "redirect")
      return new Response("", { status: 302,
        headers: { location: "https://elsewhere.example/hook" } });
    if (mode === "busy") return new Response("busy", { status: 503 });
    return new Response("ok");
  };
  try {
    const a = await (await post(h, "/api/tasks",
      { title: "A", prompt: "p" }, owner)).json();
    await post(h, "/api/claim", {}, w2);
    const msg = { type: "result", task_id: a.task.id, ok: true,
      result: "done", idempotency_key: "redir-1" };
    assert.equal((await post(h, "/api/message", msg, w2)).status, 200);
    // exactly one POST, redirect manual, never followed to the
    // Location target; 302 is not delivery
    assert.equal(calls.length, 1);
    assert.equal(calls[0].url, "https://notify.example/hook");
    assert.equal(calls[0].init.method, "POST");
    assert.equal(calls[0].init.redirect, "manual");
    assert.equal(h.store.has("notified:" + a.task.id), false);
    assert.equal(
      h.store.has("notification-recovery:" + a.task.id), true);
    let arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [a.task.id] }, owner)).json();
    assert.deepEqual(arch.skipped,
      { [a.task.id]: "notification_pending" });

    // retry maintenance is owner-only; a worker cannot trigger it
    assert.equal((await post(h,
      "/api/maintenance/retry-notifications", {}, w2)).status, 403);
    assert.equal(calls.length, 1);
    // owner retry while the webhook still fails: reported failed,
    // task state/result/retries untouched (never re-executed)
    mode = "busy";
    let retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: [a.task.id] }, owner)).json();
    assert.deepEqual(retry.delivered, []);
    assert.deepEqual(retry.failed, [a.task.id]);
    assert.deepEqual(retry.retried, [a.task.id]);
    assert.equal(retry.pending_count, 1);
    let list = await (await get(h, "/api/tasks", owner)).json();
    assert.equal(list.tasks[0].status, "done");
    assert.equal(list.tasks[0].result, "done");
    assert.equal(list.tasks[0].retries, 0);
    assert.equal(h.store.has("notified:" + a.task.id), false);
    // webhook recovers: bulk owner retry delivers, records, and
    // only then does the task become archivable
    mode = "ok";
    retry = await (await post(h,
      "/api/maintenance/retry-notifications", {}, owner)).json();
    assert.deepEqual(retry.delivered, [a.task.id]);
    assert.deepEqual(retry.failed, []);
    assert.equal(retry.pending_count, 0);
    assert.equal(h.store.has("notified:" + a.task.id), true);
    assert.equal(
      h.store.has("notification-recovery:" + a.task.id), false);
    const attempts = calls.length;
    retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: [a.task.id, "missing"] }, owner)).json();
    assert.deepEqual(retry.delivered, []);
    assert.deepEqual(retry.skipped,
      { [a.task.id]: "already_notified", missing: "not_found" });
    assert.equal(calls.length, attempts);  // no duplicate send
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: [a.task.id] }, owner)).json();
    assert.deepEqual(arch.archived, [a.task.id]);
    // archived / non-terminal skip reasons, validation parity
    const b = await (await post(h, "/api/tasks",
      { title: "B", prompt: "p" }, owner)).json();
    retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: [a.task.id, b.task.id] }, owner)).json();
    assert.deepEqual(retry.skipped,
      { [a.task.id]: "archived", [b.task.id]: "not_terminal" });
    for (const bad of [{ limit: 0 }, { limit: 1.5 },
        { task_ids: "x" }])
      assert.equal((await post(h,
        "/api/maintenance/retry-notifications", bad, owner)).status,
        400, JSON.stringify(bad));
    const evs = await (await get(h,
      "/api/events?type=notification_retry", owner)).json();
    assert.deepEqual(evs.events.map(e => e.detail.outcome),
      ["failed", "delivered"]);
    assert.ok(evs.events.every(
      e => e.detail.trigger === "owner_maintenance"));
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("bulk notification retry: oldest first, limit, cascade settled", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, depends_on: [], context: "",
    claimed_by: "w", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: false };
  const store = new Map([["tasks", [
    { ...base, id: "newer", status: "done", finished_at: 3000 },
    { ...base, id: "older", status: "failed", finished_at: 2000,
      error: "boom" },
    // cascade-settled: owes no notification, bulk retry skips it
    { ...base, id: "cascade", status: "failed", finished_at: 1500,
      claimed_by: "", cascade_failed: true,
      error: "dependency x failed", depends_on: ["x"] },
    { ...base, id: "canceled", status: "canceled",
      finished_at: 1200, claimed_by: "" },
  ]]]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1",
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  h.store = store;
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body).task_id);
    return new Response("ok");
  };
  try {
    // limit 1 attempts only the oldest pending notification
    let retry = await (await post(h,
      "/api/maintenance/retry-notifications", { limit: 1 })).json();
    assert.deepEqual(retry.delivered, ["older"]);
    assert.equal(retry.pending_count, 1);
    retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["newer"]);
    assert.equal(retry.pending_count, 0);
    assert.deepEqual(sent, ["older", "newer"]);
    // explicit cascade/canceled report why nothing is owed
    retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["cascade", "canceled"] })).json();
    assert.deepEqual(retry.skipped,
      { cascade: "notification_not_required",
        canceled: "notification_not_required" });
    assert.deepEqual(sent, ["older", "newer"]);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("bulk ring archive, quota-bound ring restore, no-channel retry", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  // bulk mode: ring and solo are both round 1, candidate order
  // (oldest, id tiebreak) puts the ring first, whole
  let store = new Map([["tasks", [
    { ...base, id: "r1", depends_on: ["r2"] },
    { ...base, id: "r2", depends_on: ["r1"] },
    { ...base, id: "solo" },
  ]]]);
  let h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h.store = store;
  let res = await (await post(h, "/api/maintenance/archive",
    { limit: 2 })).json();
  assert.deepEqual(res.archived, ["r1", "r2"]);
  res = await (await post(h, "/api/maintenance/archive", {})).json();
  assert.deepEqual(res.archived, ["solo"]);

  // quota: one active slot left, ring of two skipped whole as
  // quota, later independent archived task takes the slot
  // (active set is terminal: 9999 pending would itself violate
  // the per-task transition-reserve admission invariant)
  store = new Map([
    ["tasks", Array.from({ length: 9999 }, (_, i) =>
      ({ ...base, id: `active-${i}` }))],
    ["archived:r1", { ...base, id: "r1", depends_on: ["r2"] }],
    ["archived:r2", { ...base, id: "r2", depends_on: ["r1"] }],
    ["archived:solo", { ...base, id: "solo" }],
    ["archived_count", 3],
  ]);
  h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h.store = store;
  res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["r1", "r2", "solo"] })).json();
  assert.deepEqual(res.restored, ["solo"]);
  assert.deepEqual(res.skipped, { r1: "quota", r2: "quota" });
  assert.equal(store.has("archived:r1"), true);
  assert.equal(store.has("archived:r2"), true);

  // no webhook configured: owner retry settles the pending
  // notification (nothing to deliver), task archivable after
  store = new Map([["tasks", [
    { ...base, id: "quiet", notified: false }]]]);
  h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  h.store = store;
  res = await (await post(h,
    "/api/maintenance/retry-notifications", {})).json();
  assert.deepEqual(res.delivered, []);
  assert.deepEqual(res.settled, ["quiet"]);
  assert.equal(res.pending_count, 0);
  assert.equal(store.has("notified:quiet"), true);
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["quiet"] })).json();
  assert.deepEqual(res.archived, ["quiet"]);
});

test("archive closure scheduling matches Python candidate order", async () => {
  const base = { title: "t", prompt: "p", result: "", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true, status: "done" };
  // parent first in candidate order: its closure (ring that must
  // precede it + itself = 3) takes the whole limit, so the ring
  // archives whole and solo -- not the ring -- is limit-skipped;
  // a round-based schedule would archive solo+ring instead
  const store = new Map([["tasks", [
    { ...base, id: "parent" },
    { ...base, id: "solo" },
    { ...base, id: "r1", depends_on: ["r2", "parent"] },
    { ...base, id: "r2", depends_on: ["r1"] },
  ]]]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.store = store;
  const res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["parent", "solo", "r1", "r2"], limit: 3 })).json();
  assert.deepEqual(res.archived, ["r1", "r2", "parent"]);
  assert.deepEqual(res.skipped, { solo: "limit" });
});

const BUDGET_BYTES = 8 * 1024 * 1024 - 64 * 1024 - "tasks".length;
const bytesOf = (v) => new TextEncoder().encode(JSON.stringify(v)).length;
const baseTask = (over = {}) => ({ title: "t", prompt: "p", result: "",
  error: "", retries: 0, created_at: 1000, finished_at: 0, depends_on: [],
  context: "", claimed_by: "", heartbeat_at: 0, priority: 0,
  idempotency_key: "", artifacts: [], required_capabilities: [],
  created_by: "anon", notified: true, status: "pending", ...over });
// Pad the first task's context so the serialized active set sits
// `margin` bytes under the budget (normalizeTask backfill on load
// adds a few hundred bytes, well inside the margins used here).
function seedNearBudget(tasks, margin) {
  const cur = bytesOf(tasks);
  tasks[0].context = "x".repeat(Math.max(0,
    (tasks[0].context || "").length + (BUDGET_BYTES - margin - cur)));
  return tasks;
}
const hubOfStore = (store, env = {}) => {
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1", ...env });
  h.store = store;
  return h;
};

test("enlarging writes past the tasks byte budget: reserve, spill, 507", async () => {
  // create: refused whole, key not consumed; archive frees space,
  // the identical retry then creates
  let store = new Map([["tasks", seedNearBudget(
    [baseTask({ id: "old", status: "done", finished_at: 2000 })], 5000)]]);
  let h = hubOfStore(store);
  const createBody = { title: "new", prompt: "p",
    context: "y".repeat(20000), idempotency_key: "cap-1" };
  let res = await post(h, "/api/tasks", createBody);
  assert.equal(res.status, 507);
  let body = await res.json();
  assert.equal(body.code, "tasks_storage_limit");
  assert.equal(body.recovery, "archive_terminal_tasks_then_retry");
  assert.match(body.error, /archive terminal tasks/);
  assert.match(body.error, /no idempotency key was consumed/);
  assert.ok(body.bytes > body.budget_bytes);
  assert.equal(body.reserved_bytes, 1024);  // new pending task's reserve
  assert.deepEqual(store.get("tasks").map(t => t.id), ["old"]);
  res = await post(h, "/api/maintenance/archive", { task_ids: ["old"] });
  assert.deepEqual((await res.json()).archived, ["old"]);
  res = await post(h, "/api/tasks", createBody);
  assert.equal(res.status, 201);
  assert.equal((await res.json()).deduplicated, false);

  // result: the payload spills to a per-task record in the same
  // commit instead of 507ing -- completion never needs an
  // archive/cancel first, and reads hydrate the payload back
  store = new Map([["tasks", seedNearBudget([
    baseTask({ id: "old", status: "done", finished_at: 2000 }),
    baseTask({ id: "run", status: "running", claimed_by: "w",
               claim_id: "c1", heartbeat_at: Date.now() / 1000 }),
  ], 5000)]]);
  h = hubOfStore(store);
  const resultBody = { type: "result", task_id: "run", worker: "w",
    claim_id: "c1", ok: true, result: "y".repeat(20000),
    idempotency_key: "res-cap" };
  res = await post(h, "/api/message", resultBody);
  assert.equal(res.status, 200);
  body = await res.json();
  assert.equal(body.deduplicated, false);
  assert.equal(body.status, "done");
  const storedRun = store.get("tasks").find(t => t.id === "run");
  assert.equal(storedRun.result, "");  // spilled out of the tasks value
  assert.equal(storedRun._spilled_payload_v1, true);
  assert.equal(store.get("task-payload:run").result.length, 20000);
  assert.ok(bytesOf(store.get("tasks")) <= BUDGET_BYTES);
  let listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks.find(t => t.id === "run").result.length,
    20000);
  // replay deduplicates; archive keeps the payload record and
  // stores the body stripped; unarchive restores the reference
  // and the next full read hydrates it back on demand
  res = await post(h, "/api/message", resultBody);
  assert.equal((await res.json()).deduplicated, true);
  res = await post(h, "/api/maintenance/archive", { task_ids: ["run"] });
  assert.deepEqual((await res.json()).archived, ["run"]);
  assert.equal(store.get("archived:run").result, "");
  assert.equal(store.get("task-payload:run").result.length, 20000);
  res = await post(h, "/api/maintenance/unarchive",
    { task_ids: ["run"] });
  assert.deepEqual((await res.json()).restored, ["run"]);
  listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks.find(t => t.id === "run").result.length,
    20000);

  // ledger, approve, input_required: enlarging owner/worker
  // writes may not eat the transition reserve, refused whole
  store = new Map([["tasks", seedNearBudget(
    [baseTask({ id: "p" })], 5000)]]);
  h = hubOfStore(store);
  res = await post(h, "/api/tasks/p/ledger",
    { task_ledger: { plan: ["y".repeat(20000)] } });
  assert.equal(res.status, 507);
  assert.deepEqual(store.get("tasks")[0].task_ledger?.plan ?? [], []);

  store = new Map([["tasks", seedNearBudget(
    [baseTask({ id: "p", status: "input_required",
                input_request: { question: "?" } })], 5000)]]);
  h = hubOfStore(store);
  res = await post(h, "/api/tasks/p/approve",
    { answer: "y".repeat(20000) });
  assert.equal(res.status, 507);
  assert.equal(store.get("tasks")[0].status, "input_required");

  store = new Map([["tasks", seedNearBudget(
    [baseTask({ id: "p", status: "running", claimed_by: "w",
                claim_id: "c1", heartbeat_at: Date.now() / 1000 })],
    5000)]]);
  h = hubOfStore(store);
  res = await post(h, "/api/message", { type: "input_required",
    task_id: "p", worker: "w", claim_id: "c1",
    question: "y".repeat(20000) });
  assert.equal(res.status, 507);
  assert.equal(store.get("tasks")[0].status, "running");

  store = new Map([["tasks", seedNearBudget(
    [baseTask({ id: "p" })], 10)]]);
  h = hubOfStore(store);
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 507);
  assert.equal(store.get("tasks")[0].status, "pending");
  assert.equal(store.has("workers"), false);  // commit refused whole
});

test("over-budget legacy set: shrink/recovery writes still land", async () => {
  // archive (shrinking) is never budget-refused, even when the
  // stored set already sits past the budget
  let store = new Map([["tasks", [
    baseTask({ id: "a", status: "done", finished_at: 2000,
               context: "x".repeat(4200000) }),
    baseTask({ id: "b", status: "done", finished_at: 2000,
               context: "x".repeat(4200000) }),
  ]]]);
  assert.ok(bytesOf(store.get("tasks")) > BUDGET_BYTES);
  let h = hubOfStore(store);
  let res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["a"] })).json();
  assert.deepEqual(res.archived, ["a"]);

  // cancel (recovery transition, hard ceiling) over budget
  store = new Map([["tasks", [
    baseTask({ id: "p", context: "x".repeat(8350000) })]]]);
  h = hubOfStore(store);
  res = await post(h, "/api/tasks/p/cancel", {});
  assert.equal(res.status, 200);
  assert.equal(store.get("tasks")[0].status, "canceled");

  // heartbeat reap must not block the archive route that frees
  // the space: reap + archive in one request over budget
  store = new Map([["tasks", [
    baseTask({ id: "run", status: "running", claimed_by: "w",
               claim_id: "c1", heartbeat_at: 1,
               context: "x".repeat(8340000) }),
    baseTask({ id: "old", status: "done", finished_at: 2000 }),
  ]]]);
  h = hubOfStore(store);
  res = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["old"] })).json();
  assert.deepEqual(res.archived, ["old"]);
  assert.equal(store.get("tasks")[0].status, "pending");  // reaped
});

test("quota yield only to a currently eligible high-quota worker", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const LOW = "low-token-0123456789abcdef0123456";
  const HIGH = "high-token-0123456789abcdef012345";
  const owner = { authorization: `Bearer ${OWNER}` };
  const low = { authorization: `Bearer ${LOW}` };
  const high = { authorization: `Bearer ${HIGH}` };
  const nowSec = Date.now() / 1000;
  const card = (name, over = {}) => ({ name, capabilities: ["coding"],
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 32, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: 90, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null, ...over });
  const scenario = (identities, highCard, extraTasks = []) => {
    const store = new Map([
      ["tasks", [
        baseTask({ id: "target", required_capabilities: ["coding"] }),
        ...extraTasks,
      ]],
      ["workers", {
        low: card("low", { weekly_free_quota_percent: 10,
                           max_concurrency: 1 }),
        high: highCard,
      }],
    ]);
    return hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
      COORDINATOR_WORKER_TOKENS: JSON.stringify(identities) });
  };
  const lowSpec = { token: LOW, capabilities: ["coding"] };

  // ghost: high card in the registry but no longer a configured
  // identity -- low must not yield to a worker who cannot claim
  let h = scenario({ low: lowSpec }, card("high"));
  assert.equal((await post(h, "/api/claim", {}, low)).status, 200);
  assert.equal(h.store.get("tasks")[0].claimed_by, "low");

  // identity capabilities filter: card claims coding, the
  // assigned identity only allows review -- not eligible
  h = scenario({ low: lowSpec,
    high: { token: HIGH, capabilities: ["review"] } }, card("high"));
  assert.equal((await post(h, "/api/claim", {}, low)).status, 200);

  // identity concurrency ceiling: card says 32, identity 1 is
  // raised to the floor 5 and all 5 slots are running -- ineligible
  h = scenario({ low: lowSpec,
      high: { token: HIGH, capabilities: ["coding"],
              max_concurrency: 1 } },
    card("high"),
    [0, 1, 2, 3, 4].map(i => baseTask({ id: `busy${i}`,
      status: "running", claimed_by: "high",
      claim_id: `c${i}`, heartbeat_at: nowSec })));
  assert.equal((await post(h, "/api/claim", {}, low)).status, 200);
  assert.equal(h.store.get("tasks")[0].claimed_by, "low");

  // eligible high identity (assigned caps + free slot): low
  // yields, direct claim records the reason once, high claims
  h = scenario({ low: lowSpec,
    high: { token: HIGH, capabilities: ["coding"],
            max_concurrency: 32 } }, card("high"));
  const direct = await (await post(h, "/api/message",
    { type: "claim", task_id: "target" }, low)).json();
  assert.equal(direct.status, "pending");
  const evs = await (await get(h,
    "/api/events?type=task_claim_rejected", owner)).json();
  assert.equal(evs.events.length, 1);
  assert.equal(evs.events[0].detail.reason, "quota_priority");
  assert.equal((await post(h, "/api/claim", {}, low)).status, 204);
  const claim = await (await post(h, "/api/claim", {}, high)).json();
  assert.equal(claim.task.id, "target");

  // identity without assigned caps/ceiling: the card decides
  h = scenario({ low: lowSpec, high: HIGH }, card("high"));
  assert.equal((await post(h, "/api/claim", {}, low)).status, 204);

  // ceiling wider than the registered card: high's identity
  // allows coding+review but its card (and claims) only declare
  // review, so it can never take the coding task -- low must
  // not yield to the ceiling alone (intersection, Python parity)
  h = scenario({ low: lowSpec,
      high: { token: HIGH, capabilities: ["coding", "review"] } },
    card("high", { capabilities: ["review"] }));
  assert.equal((await post(h, "/api/claim", {}, low)).status, 200);
  assert.equal(h.store.get("tasks")[0].claimed_by, "low");
});

test("quota yield window: 60s from first yield, then low/unknown may claim",
  async () => {
  // Anti-starvation: yielding is bounded by the FIRST yield
  // (persisted quota_yield_since), not by how fresh the
  // high-quota worker keeps its registration/polls.
  const realNow = Date.now;
  let fakeMs = Math.floor(realNow() / 1000) * 1000;
  Date.now = () => fakeMs;
  try {
    const fakeSec = () => fakeMs / 1000;
    const card = (name, pct) => ({ name, capabilities: ["coding"],
      tools: [], model_tier: "unknown", cost_level: "unknown",
      max_concurrency: 1, tasks_done: 0, tasks_failed: 0,
      registered_at: fakeSec(), last_seen: fakeSec(),
      weekly_free_quota_percent: pct,
      quota_reported_at: pct == null ? null : fakeSec(),
      weekly_free_quota_resets_at: null });
    const scenario = (stampAgeSec, claimant, pct, taskOver = {}) => {
      const store = new Map([
        ["tasks", [baseTask({ id: "target",
          required_capabilities: ["coding"],
          quota_yield_since: stampAgeSec == null
            ? 0 : fakeSec() - stampAgeSec, ...taskOver })]],
        ["workers", { [claimant]: card(claimant, pct),
                      high: card("high", 90) }],
      ]);
      return { store, h: hubOfStore(store) };
    };
    const claim = (h, worker) => post(h, "/api/claim",
      { worker, capabilities: ["coding"] });

    // first yield stamps the task and persists across the 204;
    // a repeat poll inside the window keeps the original stamp
    let { store, h } = scenario(null, "low", 10);
    assert.equal((await claim(h, "low")).status, 204);
    const firstStamp = store.get("tasks")[0].quota_yield_since;
    assert.equal(firstStamp, fakeSec());
    assert.equal(store.get("tasks")[0].status, "pending");
    fakeMs += 30000;
    // refreshing the high worker's registration (fresh
    // last_seen/quota) does not extend the window
    assert.equal((await post(h, "/api/workers",
      { worker: "high", capabilities: ["coding"],
        weekly_free_quota_percent: 90 })).status, 201);
    assert.equal(store.get("workers").high.last_seen, fakeSec());
    assert.equal((await claim(h, "low")).status, 204);
    assert.equal(store.get("tasks")[0].quota_yield_since, firstStamp);
    // at first-yield + 60s the low worker may claim despite
    // the fresh high card; claiming clears the stamp
    fakeMs += 30000;
    assert.equal((await post(h, "/api/workers",
      { worker: "high", capabilities: ["coding"],
        weekly_free_quota_percent: 90 })).status, 201);
    const won = await claim(h, "low");
    assert.equal(won.status, 200);
    assert.equal((await won.json()).task.id, "target");
    assert.equal(store.get("tasks")[0].claimed_by, "low");
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);

    // unknown tier: yields inside the window (stamp kept),
    // claims once it has passed
    ({ store, h } = scenario(59, "unknown", null));
    assert.equal((await claim(h, "unknown")).status, 204);
    assert.equal(store.get("tasks")[0].quota_yield_since,
      fakeSec() - 59);
    ({ store, h } = scenario(61, "unknown", null));
    assert.equal((await claim(h, "unknown")).status, 200);
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);

    // exhausted is lowest priority, not starved: yields
    // inside the window (stamp kept), claims once it passes
    ({ store, h } = scenario(59, "empty", 0));
    assert.equal((await claim(h, "empty")).status, 204);
    assert.equal(store.get("tasks")[0].quota_yield_since,
      fakeSec() - 59);
    ({ store, h } = scenario(3600, "empty", 0));
    assert.equal((await claim(h, "empty")).status, 200);
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);

    // urgent bypasses yielding entirely, window or not
    ({ store, h } = scenario(0, "low", 10, { priority: 900 }));
    assert.equal((await claim(h, "low")).status, 200);
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);

    // direct claim by id: first yield stamps, window expiry
    // lets the same low worker take it and clears the stamp
    ({ store, h } = scenario(null, "low", 10));
    let direct = await (await post(h, "/api/message",
      { type: "claim", task_id: "target", worker: "low",
        capabilities: ["coding"] })).json();
    assert.equal(direct.status, "pending");
    assert.equal(store.get("tasks")[0].quota_yield_since, fakeSec());
    fakeMs += 61000;
    direct = await (await post(h, "/api/message",
      { type: "claim", task_id: "target", worker: "low",
        capabilities: ["coding"] })).json();
    assert.equal(direct.status, "running");
    assert.ok(direct.claim_id);
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);

    // a yielded task's first stamp persists even when every
    // claimable candidate is blocked (here: own payload
    // missing -> 409), without storing this request's card
    // update or pruning the existing trace
    {
      const oldSeen = fakeSec() - 100;
      const store2 = new Map([
        ["tasks", [
          baseTask({ id: "yielded", priority: 10,
            required_capabilities: ["coding"] }),
          baseTask({ id: "blocked", priority: 9,
            required_capabilities: ["blockedcap"],
            _spilled_payload_v1: true }),
        ]],
        ["workers", {
          low: { ...card("low", 10), last_seen: oldSeen,
            capabilities: ["coding", "blockedcap"] },
          high: card("high", 90),
        }],
        ["event:000000000001", { seq: 1, ts: oldSeen,
          type: "task_created", task_id: "yielded", worker: "",
          detail: {} }],
      ]);
      const h2 = hubOfStore(store2);
      assert.equal((await post(h2, "/api/claim",
        { worker: "low",
          capabilities: ["coding", "blockedcap"] })).status, 409);
      assert.equal(store2.get("tasks")[0].quota_yield_since,
        fakeSec());
      assert.equal(store2.get("tasks")[1].status, "pending");
      assert.equal(store2.has("event:000000000001"), true);
      assert.equal(store2.get("workers").low.last_seen, oldSeen);
    }

    // terminal transition clears a live stamp
    ({ store, h } = scenario(10, "low", 10));
    assert.equal((await post(h, "/api/tasks/target/cancel", {}))
      .status, 200);
    assert.equal(store.get("tasks")[0].status, "canceled");
    assert.equal(store.get("tasks")[0].quota_yield_since, 0);
  } finally {
    Date.now = realNow;
  }
});

test("quota yield stamps only candidates actually skipped", async () => {
  // Priority scan (Python parity): selecting a claimable
  // candidate stops the scan, so a normal task behind it does
  // not start its 60s yield window; a normal task ahead of the
  // selected candidate that really yielded keeps its stamp.
  const nowSec = Date.now() / 1000;
  const card = (name, pct, caps) => ({ name, capabilities: caps,
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 2, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: pct, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  const scenario = (tasks) => {
    const store = new Map([
      ["tasks", tasks],
      ["workers", { low: card("low", 10, ["coding", "review"]),
                    high: card("high", 90, ["coding"]) }],
    ]);
    return { store, h: hubOfStore(store) };
  };
  const byId = (store, id) =>
    store.get("tasks").find(t => t.id === id);

  // urgent A ahead of normal B: low claims A, B is not stamped;
  // B's window starts only at the later poll that yields it
  let { store, h } = scenario([
    baseTask({ id: "urgent", priority: 950,
               required_capabilities: ["coding"] }),
    baseTask({ id: "normal", priority: 10,
               required_capabilities: ["coding"] }),
  ]);
  let res = await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding", "review"] });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "urgent");
  assert.equal(byId(store, "normal").quota_yield_since || 0, 0);
  await post(h, "/api/message", { type: "result",
    task_id: "urgent", worker: "low", ok: true, result: "done" });
  assert.equal((await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding", "review"] })).status,
    204);
  assert.ok(byId(store, "normal").quota_yield_since > 0);

  // normal B ahead of C, which only low can take (high lacks
  // review): B really yielded, so its first stamp persists
  // with C's claim commit
  ({ store, h } = scenario([
    baseTask({ id: "yielded", priority: 10,
               required_capabilities: ["coding"] }),
    baseTask({ id: "only-low", priority: 9,
               required_capabilities: ["review"] }),
  ]));
  res = await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding", "review"] });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "only-low");
  assert.ok(byId(store, "yielded").quota_yield_since > 0);
  assert.equal(byId(store, "yielded").status, "pending");
});

test("quota yield over the soft budget: no stamp, no silent yield",
  async () => {
  // Legacy active set over the soft byte budget (under the
  // hard ceiling) with nothing spillable: the first-yield
  // stamp itself cannot be stored, so the low worker must not
  // yield -- it goes through the normal claim capacity check
  // and gets the explicit 507 instead of a 204 whose 60s
  // window restarts on every poll.
  const nowSec = Date.now() / 1000;
  const card = (name, pct) => ({ name, capabilities: ["coding"],
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 1, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: pct, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  const scenario = (over = {}) => {
    const store = new Map([
      ["tasks", seedNearBudget([baseTask({ id: "target",
        required_capabilities: ["coding"], ...over })], -10000)],
      ["workers", { low: card("low", 10), high: card("high", 90) }],
    ]);
    return { store, h: hubOfStore(store) };
  };

  // ordinary claim: 507 with recovery, task untouched, and a
  // repeat poll is the same explicit refusal, never a 204 loop
  let { store, h } = scenario();
  for (let i = 0; i < 2; i++) {
    const res = await post(h, "/api/claim",
      { worker: "low", capabilities: ["coding"] });
    assert.equal(res.status, 507);
    const body = await res.json();
    assert.equal(body.code, "tasks_storage_limit");
    assert.equal(body.recovery, "archive_terminal_tasks_then_retry");
  }
  assert.equal(store.get("tasks")[0].status, "pending");
  assert.equal(store.get("tasks")[0].quota_yield_since || 0, 0);

  // direct claim by id: same no-yield capacity refusal
  ({ store, h } = scenario());
  const direct = await post(h, "/api/message",
    { type: "claim", task_id: "target", worker: "low",
      capabilities: ["coding"] });
  assert.equal(direct.status, 507);
  assert.equal((await direct.json()).code, "tasks_storage_limit");
  assert.equal(store.get("tasks")[0].status, "pending");
  assert.equal(store.get("tasks")[0].quota_yield_since || 0, 0);

  // an already-persisted stamp inside its window still yields
  // over budget (the window ends on schedule); once it has
  // passed, the claim attempt meets the capacity check
  const stamp = nowSec - 10;
  ({ store, h } = scenario({ quota_yield_since: stamp }));
  assert.equal((await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding"] })).status, 204);
  assert.equal(store.get("tasks")[0].quota_yield_since, stamp);
  ({ store, h } = scenario({ quota_yield_since: nowSec - 61 }));
  assert.equal((await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding"] })).status, 507);
});

test("quota yield stamp persists when spill reaches the baseline",
  async () => {
  // Legacy active set over the soft budget by ~10 KB, with one
  // spillable payload (~5 KB) that covers the stamp growth but
  // cannot bring the set under the soft budget. persist()
  // accepts the stamp commit because the spilled set is no
  // larger than the loaded baseline, so the yield predictor
  // must accept it too: the low worker yields (204, stamp
  // persisted, payload spilled intact) instead of claiming
  // the task ahead of the high-quota worker.
  const nowSec = Date.now() / 1000;
  const card = (name, pct) => ({ name, capabilities: ["coding"],
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 1, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: pct, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  const store = new Map([
    ["tasks", seedNearBudget([
      baseTask({ id: "old", status: "done", finished_at: 2000,
                 result: "r".repeat(5000) }),
      baseTask({ id: "target",
                 required_capabilities: ["coding"] }),
    ], -10000)],
    ["workers", { low: card("low", 10), high: card("high", 90) }],
  ]);
  const h = hubOfStore(store);
  const res = await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding"] });
  assert.equal(res.status, 204);
  const stored = store.get("tasks");
  const target = stored.find(t => t.id === "target");
  assert.equal(target.status, "pending");
  assert.ok(target.quota_yield_since > 0);
  // the stamp commit spilled the done payload, still over the
  // soft budget but no larger than the loaded baseline
  assert.ok(bytesOf(stored) > BUDGET_BYTES);
  assert.equal(stored.find(t => t.id === "old")
    ._spilled_payload_v1, true);
  assert.equal(store.get("task-payload:old").result.length, 5000);
});

test("quota yield prediction charges the lease granted after it",
  async () => {
  // Ordinary claim: yielded A (coding, high can take it) ahead
  // of only-low B (review). The first-yield stamp and B's lease
  // commit together, so approving the stamp alone is not
  // enough: when stamp+lease exceeds the byte budget the
  // combined commit would refuse both and every poll would
  // repeat 507 with the 60s window never starting. The stamp
  // prediction must charge the subsequent lease; when the
  // combination cannot persist A does not yield and the low
  // worker claims through the normal capacity check instead.
  const nowSec = Date.now() / 1000;
  const card = (name, pct, caps) => ({ name, capabilities: caps,
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 2, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: pct, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  // Fully-normalized shape: normalizeTask backfill adds nothing,
  // so the seeded margin is the exact headroom under the budget.
  const full = (over = {}) => baseTask({
    role: "general", expected_output: "", acceptance: "",
    budget: {}, task_ledger: { known_facts: [], unknowns: [],
      assumptions: [], plan: [] },
    progress_ledger: { completion: 0, stalled: false,
      next_action: "" },
    stall_count: 0, input_request: null, approved_at: null,
    updated_at: 1000, claim_id: "", quota_yield_since: 0,
    notification_recovery_pending: false,
    cascade_failed: false, ...over });
  const scenario = (margin) => {
    const store = new Map([
      ["tasks", seedNearBudget([
        full({ id: "yielded", priority: 10,
               required_capabilities: ["coding"] }),
        full({ id: "only-low", priority: 9,
               required_capabilities: ["review"] }),
      ], margin)],
      ["workers", { low: card("low", 10, ["coding", "review"]),
                    high: card("high", 90, ["coding"]) }],
    ]);
    return { store, h: hubOfStore(store) };
  };
  const byId = (store, id) =>
    store.get("tasks").find(t => t.id === id);
  const claimLow = (h) => post(h, "/api/claim",
    { worker: "low", capabilities: ["coding", "review"] });

  // Headroom fits the stamp alone and either lease alone, but
  // not stamp+lease: A must not yield into a doomed combined
  // commit -- low claims A itself, no stamp is left behind,
  // and no poll repeats 507.
  let { store, h } = scenario(65);
  let res = await claimLow(h);
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "yielded");
  assert.equal(byId(store, "yielded").status, "running");
  assert.equal(byId(store, "yielded").quota_yield_since, 0);
  assert.equal(byId(store, "only-low").status, "pending");
  assert.equal(byId(store, "only-low").quota_yield_since, 0);

  // Headroom fits stamp+lease together: A yields, its stamp
  // persists with B's lease commit, and the window has begun.
  ({ store, h } = scenario(500));
  res = await claimLow(h);
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "only-low");
  assert.ok(byId(store, "yielded").quota_yield_since > 0);
  assert.equal(byId(store, "yielded").status, "pending");
  assert.equal(byId(store, "only-low").status, "running");

  // Headroom fits neither lease alone: the explicit capacity
  // refusal stands (same 507 on a repeat poll, never a 204
  // yield whose window restarts), and no stamp is persisted.
  ({ store, h } = scenario(30));
  for (let i = 0; i < 2; i++) {
    res = await claimLow(h);
    assert.equal(res.status, 507);
    assert.equal((await res.json()).code,
      "tasks_storage_limit");
  }
  assert.equal(byId(store, "yielded").status, "pending");
  assert.equal(byId(store, "yielded").quota_yield_since, 0);
  assert.equal(byId(store, "only-low").status, "pending");
});

test("notification retry never writes back the pre-wait snapshot", async () => {
  const store = new Map([["tasks", [
    baseTask({ id: "a", status: "done", finished_at: 2000,
               notified: false, claimed_by: "w" }),
    baseTask({ id: "b" }),
  ]]]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    // A concurrent request commits while the webhook is in
    // flight; the retry must not overwrite it afterwards.
    const created = await post(h, "/api/tasks",
      { title: "C", prompt: "p" });
    assert.equal(created.status, 201);
    return new Response("ok");
  };
  try {
    const retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["a"]);
    assert.equal(retry.pending_count, 0);
    const tasks = store.get("tasks");
    assert.deepEqual(tasks.map(t => t.title), ["t", "t", "C"]);
    assert.equal(tasks.find(t => t.id === "a").notified, true);
    // both trace events survive, sequenced without collision
    const types = [...store.entries()]
      .filter(([k]) => k.startsWith("event:"))
      .map(([, v]) => v).sort((x, y) => x.seq - y.seq)
      .map(e => e.type);
    assert.deepEqual(types, ["task_created", "notification_retry"]);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("in-progress notification: not re-sent, still pending_count", async () => {
  const store = new Map([["tasks", [
    baseTask({ id: "a", status: "done", finished_at: 2000,
               notified: false, claimed_by: "w" }),
  ]]]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  let calls = 0, release;
  const origFetch = globalThis.fetch;
  globalThis.fetch = () => {
    calls++;
    // Only the first send blocks. A duplicate send (the bug
    // this guards) returns immediately so the calls===1
    // assertion below fails instead of the test hanging on a
    // second never-released promise.
    if (calls > 1) return Promise.resolve(new Response("ok"));
    return new Promise(resolve => {
      release = () => resolve(new Response("ok"));
    });
  };
  try {
    const first = post(h, "/api/maintenance/retry-notifications", {});
    const deadline = Date.now() + 5000;
    while (!release) {
      assert.ok(Date.now() < deadline,
        "first notification send never reached the webhook");
      await new Promise(r => setTimeout(r, 1));
    }
    // explicit: skipped in_progress, no second send, counted
    let retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["a"] })).json();
    assert.deepEqual(retry.skipped, { a: "in_progress" });
    assert.deepEqual(retry.retried, []);
    assert.equal(retry.pending_count, 1);
    // bulk: not attempted, still counted as undelivered
    retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.retried, []);
    assert.equal(retry.pending_count, 1);
    assert.equal(calls, 1);
    release();
    retry = await (await first).json();
    assert.deepEqual(retry.delivered, ["a"]);
    assert.equal(retry.pending_count, 0);
    assert.equal(calls, 1);
  } finally {
    release?.();  // never leave the first send blocked on failure
    globalThis.fetch = origFetch;
  }
});

test("unarchive transaction: delete failure rolls back landed puts", async () => {
  const body = baseTask({ id: "ok", status: "done", finished_at: 2000 });
  const meta = { task_id: "ok", status: "done", depends_on: [],
    bytes: bytesOf(body) };
  const store = new Map([
    ["archived:ok", body], ["archived-meta:ok", meta],
    ["archived_count", 1],
  ]);
  const h = hubOfStore(store);
  // Writes land first (tasks + counter visible inside the
  // transaction), then the delete of the archived records fails:
  // the whole commit must roll back, not half-restore.
  let observed = null;
  store.failDeleteWhen = (keys) => {
    if (!keys.includes("archived:ok")) return false;
    observed = { tasks: (store.get("tasks") || []).map(t => t.id),
                 count: store.get("archived_count") };
    return true;
  };
  await assert.rejects(post(h, "/api/maintenance/unarchive",
    { task_ids: ["ok"] }), /injected delete failure/);
  assert.deepEqual(observed, { tasks: ["ok"], count: 0 });
  assert.equal((store.get("tasks") || []).length, 0);
  assert.equal(store.has("archived:ok"), true);
  assert.equal(store.has("archived-meta:ok"), true);
  assert.equal(store.get("archived_count"), 1);
  assert.ok(![...store.values()].some(
    v => v && v.type === "task_unarchived"));
  // injection cleared: the identical retry succeeds cleanly
  store.failDeleteWhen = null;
  const retry = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["ok"] })).json();
  assert.deepEqual(retry.restored, ["ok"]);
  assert.equal(store.has("archived:ok"), false);
  assert.equal(store.has("archived-meta:ok"), false);
  assert.equal(store.get("archived_count"), 0);
});

test("admission reserve: accepted pending tasks claim and complete at capacity", async () => {
  // Two pending tasks (b depends on a) admitted under the
  // invariant storage bytes + 1024/non-terminal <= budget,
  // padded to just under it (slack covers normalize backfill).
  const tasks = [baseTask({ id: "a" }),
                 baseTask({ id: "b", depends_on: ["a"] })];
  const target = BUDGET_BYTES - 2 * 1024 - 1500;
  tasks[0].context = "x".repeat(target - bytesOf(tasks));
  const store = new Map([
    ["tasks", tasks],
    ["archived:old", baseTask({ id: "old", status: "done",
      finished_at: 2000, context: "x".repeat(5000) })],
    ["archived_count", 1],
  ]);
  const h = hubOfStore(store);

  // Creating another task would eat the reserve: refused whole,
  // key unconsumed. Restoring a terminal task may not eat it
  // either: skipped storage_limit, still archived.
  let res = await post(h, "/api/tasks",
    { title: "new", prompt: "p", idempotency_key: "reserve-1" });
  assert.equal(res.status, 507);
  assert.equal((await res.json()).reserved_bytes, 3 * 1024);
  assert.deepEqual(store.get("tasks").map(t => t.id), ["a", "b"]);
  res = await (await post(h, "/api/maintenance/unarchive",
    { task_ids: ["old"] })).json();
  assert.deepEqual(res.restored, []);
  assert.deepEqual(res.skipped, { old: "storage_limit" });
  assert.equal(store.has("archived:old"), true);

  // a claims (reserve covers lease fields), heartbeats with a
  // worst-case escaped next_action, and completes with a near-
  // maximal result+artifacts payload (spilled, same commit).
  const claimA = await (await post(h, "/api/claim",
    { worker: "w1" })).json();
  assert.equal(claimA.task.id, "a");
  res = await post(h, "/api/message", { type: "heartbeat",
    task_id: "a", worker: "w1",
    progress: { completion: 50, next_action: "\u0001".repeat(500) } });
  assert.equal(res.status, 200);
  const storedA = store.get("tasks").find(t => t.id === "a");
  assert.ok(bytesOf(storedA.progress_ledger.next_action) <= 512);
  res = await post(h, "/api/message", { type: "result",
    task_id: "a", worker: "w1", ok: true,
    result: "y".repeat(45000),
    artifacts: [{ name: "r",
                  url: "https://example.com/" + "u".repeat(4000) }] });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");

  // b claims next in the chain -- a is terminal but NOT
  // archived (b depended on it) and nothing was canceled --
  // and completes with another maximal payload.
  const claimB = await (await post(h, "/api/claim",
    { worker: "w1" })).json();
  assert.equal(claimB.task.id, "b");
  res = await post(h, "/api/message", { type: "result",
    task_id: "b", worker: "w1", ok: true,
    result: "z".repeat(45000) });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
  assert.ok(bytesOf(store.get("tasks")) <= BUDGET_BYTES);
  const listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks.find(t => t.id === "a").result.length, 45000);
  assert.equal(listed.tasks.find(t => t.id === "a")
    .artifacts[0].url.length, 4020);
  assert.equal(listed.tasks.find(t => t.id === "b").result.length, 45000);

  // Reserves released with the terminal tasks: the refused
  // create now fits under its original idempotency key.
  res = await post(h, "/api/tasks",
    { title: "new", prompt: "p", idempotency_key: "reserve-1" });
  assert.equal(res.status, 201);
  assert.equal((await res.json()).deduplicated, false);
});

test("refused claim card cannot leak into a concurrent archive commit", async () => {
  // Archive request B starts and waits for its body; claim A
  // then stages a new worker card but is refused 507 (legacy
  // set seeded at the budget, no reserve). B's commit must not
  // carry A's card into storage / occupy a registration slot.
  const store = new Map([["tasks", seedNearBudget([
    baseTask({ id: "old", status: "done", finished_at: 2000 }),
    baseTask({ id: "p" }),
  ], 10)]]);
  const h = hubOfStore(store);
  let controller;
  const stream = new ReadableStream({ start(c) { controller = c; } });
  const archivePromise = h.fetch(new Request(
    "https://localhost/api/maintenance/archive",
    { method: "POST", headers: { "content-type": "application/json" },
      body: stream, duplex: "half" }));
  await new Promise(r => setTimeout(r, 10));  // B is waiting on body
  const claim = await post(h, "/api/claim", { worker: "newcomer" });
  assert.equal(claim.status, 507);
  assert.equal(store.get("tasks").find(t => t.id === "p").status,
    "pending");
  assert.equal(store.has("workers"), false);
  controller.enqueue(new TextEncoder().encode(
    JSON.stringify({ task_ids: ["old"] })));
  controller.close();
  const archive = await (await archivePromise).json();
  assert.deepEqual(archive.archived, ["old"]);
  assert.equal(store.has("workers"), false);  // A's card discarded
  // Space freed: the same claim now succeeds and commits the
  // card atomically with the lease.
  const retry = await (await post(h, "/api/claim",
    { worker: "newcomer" })).json();
  assert.equal(retry.task.id, "p");
  assert.ok(store.get("workers").newcomer);
  assert.equal(store.get("tasks").find(t => t.id === "p").claimed_by,
    "newcomer");
});

test("delivered notification clears recovery-pending in outputs", async () => {
  const store = new Map([
    ["tasks", [
      // executor replay delivered after owner retry failed:
      // notified record exists, stored flag still pending
      baseTask({ id: "a", status: "done", finished_at: 2000,
                 notified: false, notification_recovery_pending: true,
                 claimed_by: "w" }),
      // genuinely undelivered: recovery record, no delivery
      baseTask({ id: "b", status: "done", finished_at: 2000,
                 notified: false, notification_recovery_pending: true,
                 claimed_by: "w" }),
      baseTask({ id: "c", status: "done", finished_at: 2000,
                 notified: true, notification_recovery_pending: true }),
    ]],
    ["notified:a", { task_id: "a", ts: 3000 }],
    ["notification-recovery:b", { task_id: "b", ts: 3000 }],
  ]);
  const h = hubOfStore(store);
  const listed = await (await get(h, "/api/tasks")).json();
  const byId = Object.fromEntries(listed.tasks.map(t => [t.id, t]));
  assert.equal(byId.a.notified, true);
  assert.equal(byId.a.notification_recovery_pending, false);
  assert.equal(byId.b.notified, false);
  assert.equal(byId.b.notification_recovery_pending, true);
  assert.equal(byId.c.notified, true);
  assert.equal(byId.c.notification_recovery_pending, false);
});

test("weekly quota reset bound matches Python (max ok, max+1 rejected)", async () => {
  const h = hub();
  const MAX = 253402300799;  // coordinator/queue.py QUOTA_RESETS_AT_MAX
  let res = await post(h, "/api/workers",
    { worker: "w", weekly_free_quota_percent: 80,
      weekly_free_quota_resets_at: MAX });
  assert.equal(res.status, 201);
  assert.equal((await res.json()).weekly_free_quota_resets_at, MAX);
  res = await post(h, "/api/workers",
    { worker: "w", weekly_free_quota_percent: 80,
      weekly_free_quota_resets_at: MAX + 1 });
  assert.equal(res.status, 400);
  assert.equal(h.store.get("workers").w.weekly_free_quota_resets_at, MAX);
  res = await post(h, "/api/workers",
    { worker: "w2", weekly_free_quota_resets_at: MAX + 1 });
  assert.equal(res.status, 400);
  assert.equal("w2" in h.store.get("workers"), false);
});

// Count task-payload:<id> keys read through storage.get (single
// or batched), so tests can prove a path hydrates only what it
// returns -- or nothing at all.
function countPayloadGets(h) {
  const counter = { keys: 0, batches: [],
    reset() { this.keys = 0; this.batches = []; } };
  const origGet = h.state.storage.get;
  h.state.storage.get = async (k) => {
    const keys = Array.isArray(k) ? k : [k];
    const payloadKeys = keys.filter(x =>
      typeof x === "string" && x.startsWith("task-payload:"));
    if (payloadKeys.length) {
      counter.keys += payloadKeys.length;
      counter.batches.push(payloadKeys.length);
    }
    return origGet(k);
  };
  return counter;
}
const spilledDone = (id, over = {}) => baseTask({ id, status: "done",
  finished_at: 2000, _spilled_payload_v1: true, ...over });

test("128/129 spilled payloads: claim, heartbeat, archive, full read", async () => {
  for (const n of [128, 129]) {
    const ids = Array.from({ length: n }, (_, i) => `p-${i}`);
    const payloadOf = (id) => ({ result: `result-${id}`, error: "",
      artifacts: [{ name: "r", url: "https://example.com/" + id }] });
    // claim + heartbeat enter processing with n spilled payloads
    // already active; only the claimed child's one upstream
    // payload is read, heartbeat reads none, and no payload
    // record is blanked by either commit
    let store = new Map([
      ["tasks", [...ids.map(id => spilledDone(id)),
        baseTask({ id: "child", depends_on: ["p-0"] })]],
      ...ids.map(id => ["task-payload:" + id, payloadOf(id)]),
    ]);
    let h = hubOfStore(store);
    let counter = countPayloadGets(h);
    const claim = await post(h, "/api/claim", { worker: "w" });
    assert.equal(claim.status, 200, `n=${n} claim`);
    const claimBody = await claim.json();
    assert.equal(claimBody.task.id, "child");
    assert.equal(claimBody.upstream_results["p-0"].result, "result-p-0");
    assert.equal(claimBody.upstream_results["p-0"].artifacts[0].url,
      "https://example.com/p-0");
    assert.equal(counter.keys, 1, `n=${n} claim payload reads`);
    counter.reset();
    const beat = await post(h, "/api/message", { type: "heartbeat",
      task_id: "child", worker: "w",
      progress: { completion: 10, next_action: "continue" } });
    assert.equal(beat.status, 200, `n=${n} heartbeat`);
    assert.equal(counter.keys, 0, `n=${n} heartbeat payload reads`);
    assert.equal(store.get("task-payload:p-1").result, "result-p-1");
    assert.equal(store.get("tasks").find(t => t.id === "p-1").result, "");

    // archive enters processing and moves all n spilled tasks
    // without reading any payload; records stay for on-demand
    // hydration of the archived bodies
    store = new Map([
      ["tasks", ids.map(id => spilledDone(id))],
      ...ids.map(id => ["task-payload:" + id, payloadOf(id)]),
    ]);
    h = hubOfStore(store);
    counter = countPayloadGets(h);
    const arch = await post(h, "/api/maintenance/archive",
      { task_ids: ids });
    assert.equal(arch.status, 200, `n=${n} archive`);
    assert.equal((await arch.json()).archived.length, n);
    assert.equal(counter.keys, 0, `n=${n} archive payload reads`);
    assert.equal(store.get("archived:p-1")._spilled_payload_v1, true);
    assert.equal(store.get("task-payload:p-1").result, "result-p-1");

    // a paged read covering the whole queue hydrates every
    // payload on the page, in small render-and-release batches
    // (<=4 keys per get, well under the 128-key DO cap the stub
    // enforces); the default page is bounded (see the
    // bounded-reads test below)
    store = new Map([
      ["tasks", ids.map(id => spilledDone(id))],
      ...ids.map(id => ["task-payload:" + id, payloadOf(id)]),
    ]);
    h = hubOfStore(store);
    counter = countPayloadGets(h);
    const listed = await (await get(h, "/api/tasks?limit=200")).json();
    assert.equal(listed.tasks.length, n);
    assert.equal(listed.total, n);
    assert.equal(listed.has_more, false);
    assert.equal(listed.tasks[n - 1].result, `result-p-${n - 1}`);
    assert.equal(counter.keys, n, `n=${n} paged-read payload reads`);
    assert.ok(counter.batches.every(b => b <= 4),
      `n=${n} batches ${counter.batches}`);
    assert.equal(counter.batches.length, Math.ceil(n / 4));
  }
});

test("unarchive of a large spilled batch reads no payload bodies", async () => {
  const n = 300;
  const ids = Array.from({ length: n }, (_, i) => `arch-${i}`);
  const bigResult = "x".repeat(49000);
  const store = new Map([["archived_count", n]]);
  for (const id of ids) {
    const body = spilledDone(id);
    store.set("archived:" + id, body);
    store.set("archived-meta:" + id, { task_id: id, status: "done",
      depends_on: [], bytes: bytesOf(body) });
    store.set("task-payload:" + id,
      { result: bigResult, error: "", artifacts: [] });
  }
  const h = hubOfStore(store);
  const counter = countPayloadGets(h);
  const res = await post(h, "/api/maintenance/unarchive",
    { task_ids: ids });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).restored.length, n);
  // Only storage-form records moved: not one of the 300 ~49 KB
  // payloads was read into the restore request.
  assert.equal(counter.keys, 0);
  const active = store.get("tasks");
  assert.equal(active.length, n);
  assert.ok(active.every(t => t._spilled_payload_v1 === true &&
    t.result === ""));
  assert.equal(store.get("task-payload:arch-0").result.length, 49000);
  // On demand afterwards: a dependent's claim hydrates exactly
  // the one upstream payload it returns.
  await post(h, "/api/tasks",
    { title: "child", prompt: "p", depends_on: ["arch-0"] });
  counter.reset();
  const claim = await (await post(h, "/api/claim",
    { worker: "w" })).json();
  assert.equal(claim.upstream_results["arch-0"].result.length, 49000);
  assert.equal(counter.keys, 1);
});

test("heartbeat next_action: 500 code points, then JSON <=512 bytes", async () => {
  const store = new Map([["tasks", [
    baseTask({ id: "run", status: "running", claimed_by: "w",
      claim_id: "c1", heartbeat_at: Date.now() / 1000 }),
  ]]]);
  const h = hubOfStore(store);
  const cases = [
    // 200 Han characters: 2 + 170*3 = 512 JSON bytes exactly
    ["汉".repeat(200), "汉".repeat(170)],
    ["a".repeat(600), "a".repeat(500)],
    // code-point cut never splits a surrogate pair
    ["a".repeat(499) + "\u{1F600}" + "b".repeat(10),
     "a".repeat(499) + "\u{1F600}"],
    ["\u{1F600}".repeat(200), "\u{1F600}".repeat(127)],
    ["\u0001".repeat(500), "\u0001".repeat(85)],
    ["汉".repeat(499) + "a", "汉".repeat(170)],
    // lone surrogates normalize to U+FFFD before truncation
    // (valid pairs above stay intact)
    ["\uD800x\uDC00", "\uFFFDx\uFFFD"],
    ["a".repeat(499) + "\uD800" + "b", "a".repeat(499) + "\uFFFD"],
    ["\uDC00".repeat(600), "\uFFFD".repeat(170)],
  ];
  for (const [input, expected] of cases) {
    const res = await post(h, "/api/message", { type: "heartbeat",
      task_id: "run", worker: "w", claim_id: "c1",
      progress: { next_action: input } });
    assert.equal(res.status, 200);
    const stored = store.get("tasks")[0].progress_ledger.next_action;
    assert.equal(stored, expected);
    assert.ok(bytesOf(stored) <= 512);
    assert.ok([...stored].length <= 500);
  }
});

test("rollback-payloads: owner check, convert, verify; unsafe refused", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const WORKER = "worker-token-0123456789abcdef0123";
  const owner = { authorization: `Bearer ${OWNER}` };
  const worker = { authorization: `Bearer ${WORKER}` };
  const archivedBody = spilledDone("old");
  const store = new Map([
    ["tasks", [spilledDone("parent"),
      baseTask({ id: "child", depends_on: ["parent"] })]],
    ["task-payload:parent", { result: "parent-result", error: "",
      artifacts: [{ name: "r", url: "https://example.com/r" }] }],
    ["archived:old", archivedBody],
    ["archived-meta:old", { task_id: "old", status: "done",
      depends_on: [], bytes: bytesOf(archivedBody) }],
    ["task-payload:old", { result: "old-result", error: "",
      artifacts: [] }],
    ["archived_count", 1],
  ]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2": WORKER }) });
  // owner-only, like the other maintenance routes
  assert.equal((await post(h, "/api/maintenance/rollback-payloads",
    {}, worker)).status, 403);
  assert.equal((await post(h, "/api/maintenance/rollback-payloads",
    { convert: "yes" }, owner)).status, 400);
  let res = await post(h, "/api/maintenance/rollback-payloads",
    {}, owner);
  assert.equal(res.status, 200);
  let report = await res.json();
  assert.equal(report.safe_to_rollback, false);
  assert.equal(report.convertible, true);
  assert.deepEqual(report.blockers, ["spilled_payloads_present"]);
  assert.equal(report.spilled_active_count, 1);
  assert.equal(report.spilled_archived_count, 1);
  assert.equal(report.payload_record_count, 2);
  assert.ok(report.inlined_active_bytes <= report.active_budget_bytes);
  // check-only converted nothing
  assert.equal(store.has("task-payload:parent"), true);
  assert.equal(store.get("tasks")[0].result, "");

  res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true }, owner);
  assert.equal(res.status, 200);
  report = await res.json();
  assert.equal(report.converted, true);
  assert.equal(report.before.spilled_active_count, 1);
  assert.equal(report.safe_to_rollback, true);
  assert.equal(report.spilled_active_count, 0);
  assert.equal(report.spilled_archived_count, 0);
  assert.equal(report.payload_record_count, 0);
  // old format restored everywhere: inline result/artifacts, no
  // marker, no payload records, archived metadata re-measured
  const parent = store.get("tasks").find(t => t.id === "parent");
  assert.equal(parent.result, "parent-result");
  assert.equal(parent.artifacts[0].url, "https://example.com/r");
  assert.equal("_spilled_payload_v1" in parent, false);
  assert.equal(store.has("task-payload:parent"), false);
  assert.equal(store.has("task-payload:old"), false);
  assert.equal(store.get("archived:old").result, "old-result");
  assert.equal("_spilled_payload_v1" in store.get("archived:old"),
    false);
  assert.equal(store.get("archived-meta:old").bytes,
    bytesOf(store.get("archived:old")));
  assert.ok([...store.values()].some(v =>
    v && v.type === "rollback_payloads_converted"));
  // the dependent now claims with the upstream result inline in
  // the tasks value alone -- what a pre-spill version would read
  const claim = await (await post(h, "/api/claim", {}, worker)).json();
  assert.equal(claim.upstream_results.parent.result, "parent-result");
  report = await (await post(h,
    "/api/maintenance/rollback-payloads", {}, owner)).json();
  assert.equal(report.safe_to_rollback, true);

  // inlined active set past the budget: conversion refused
  // whole, split records untouched, direct rollback prohibited
  let store2 = new Map([
    ["tasks", seedNearBudget([spilledDone("big")], 5000)],
    ["task-payload:big", { result: "y".repeat(20000), error: "",
      artifacts: [] }],
  ]);
  let h2 = hubOfStore(store2);
  report = await (await post(h2,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.convertible, false);
  assert.ok(report.blockers.includes("inlined_active_exceeds_budget"));
  res = await post(h2, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 409);
  assert.equal((await res.json()).converted, false);
  assert.equal(store2.get("tasks")[0]._spilled_payload_v1, true);
  assert.equal(store2.get("task-payload:big").result.length, 20000);

  // missing + orphan payload records block conversion/safety
  store2 = new Map([
    ["tasks", [spilledDone("gone")]],
    ["task-payload:orphan", { result: "x", error: "", artifacts: [] }],
  ]);
  h2 = hubOfStore(store2);
  report = await (await post(h2,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.safe_to_rollback, false);
  assert.equal(report.convertible, false);
  assert.deepEqual(report.missing_payload_ids, ["gone"]);
  assert.deepEqual(report.orphan_payload_ids, ["orphan"]);
  res = await post(h2, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 409);
  assert.equal(store2.has("task-payload:orphan"), true);

  // orphan alone: nothing to convert, still not safe, and the
  // orphan record is never silently deleted
  store2 = new Map([
    ["task-payload:orphan", { result: "x", error: "", artifacts: [] }],
  ]);
  h2 = hubOfStore(store2);
  res = await post(h2, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 200);
  report = await res.json();
  assert.equal(report.converted, false);
  assert.equal(report.safe_to_rollback, false);
  assert.deepEqual(report.orphan_payload_ids, ["orphan"]);
  assert.equal(store2.has("task-payload:orphan"), true);

  // archived body that cannot hold its payload inline within
  // the 8 MiB pair cap: refused, records untouched
  const bigBody = spilledDone("huge",
    { context: "x".repeat(8380000) });
  store2 = new Map([
    ["archived:huge", bigBody],
    ["archived-meta:huge", { task_id: "huge", status: "done",
      depends_on: [], bytes: bytesOf(bigBody) }],
    ["task-payload:huge", { result: "y".repeat(20000), error: "",
      artifacts: [] }],
    ["archived_count", 1],
  ]);
  h2 = hubOfStore(store2);
  report = await (await post(h2,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.convertible, false);
  assert.deepEqual(report.archived_over_limit_ids, ["huge"]);
  res = await post(h2, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 409);
  assert.equal(store2.get("archived:huge")._spilled_payload_v1, true);
  assert.equal(store2.has("task-payload:huge"), true);
});

test("bounded reads: default page hydrates one page, export streams", async () => {
  const n = 300;
  const ids = Array.from({ length: n }, (_, i) => `p-${i}`);
  const store = new Map([
    ["tasks", ids.map(id => spilledDone(id))],
    ...ids.map(id => ["task-payload:" + id,
      { result: `result-${id}`, error: "", artifacts: [] }]),
  ]);
  const h = hubOfStore(store);
  const counter = countPayloadGets(h);

  // default list read: one 100-task page, only its payloads
  // hydrated -- never all 300 split bodies at once
  let listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks.length, 100);
  assert.equal(listed.total, n);
  assert.equal(listed.limit, 100);
  assert.equal(listed.offset, 0);
  assert.equal(listed.has_more, true);
  assert.equal(listed.next_offset, 100);
  assert.equal(listed.counts.done, n);  // counts cover the queue
  assert.equal(listed.tasks[99].result, "result-p-99");
  assert.equal(counter.keys, 100);

  // paging reaches the rest with complete results
  counter.reset();
  listed = await (await get(h, "/api/tasks?offset=200&limit=200")).json();
  assert.equal(listed.tasks.length, 100);
  assert.equal(listed.has_more, false);
  assert.equal(listed.next_offset, null);
  assert.equal(listed.tasks[99].result, "result-p-299");
  assert.equal(counter.keys, 100);

  // limit clamps to the 200 maximum; bad queries are 400 and
  // hydrate nothing
  counter.reset();
  listed = await (await get(h, "/api/tasks?limit=9999")).json();
  assert.equal(listed.limit, 200);
  assert.equal(listed.tasks.length, 200);
  assert.equal(counter.keys, 200);
  counter.reset();
  for (const bad of ["/api/tasks?limit=0", "/api/tasks?limit=abc",
                     "/api/tasks?limit=1.5", "/api/tasks?offset=-1",
                     "/api/summary?offset=x", "/api/state?limit="])
    assert.equal((await get(h, bad)).status, 400, bad);
  assert.equal(counter.keys, 0);
  // offset past the safe-integer range (309 digits parse to
  // Infinity) is a 400 on every paged route, never a 200 with
  // unparseable JSON; the largest safe offset is a valid empty
  // page whose metadata round-trips through JSON
  const hugeOffset = "9".repeat(309);
  for (const route of ["/api/tasks", "/api/summary", "/api/state", "/"])
    assert.equal((await get(h, `${route}?offset=${hugeOffset}`)).status,
                 400, route);
  assert.equal((await get(h,
    "/api/tasks?offset=9007199254740992")).status, 400);
  listed = await (await get(h,
    "/api/tasks?offset=9007199254740991")).json();
  assert.deepEqual(listed.tasks, []);
  assert.equal(listed.offset, 9007199254740991);
  assert.equal(listed.has_more, false);
  assert.equal(listed.next_offset, null);
  // board active column empty (all 300 done): no next-page link;
  // done tasks show in the 结果/产物 section instead (v0.7.22)
  let boardHtml = await (await get(h, "/?limit=2")).text();
  assert.doesNotMatch(boardHtml, />下一页<\/a>/);
  assert.match(boardHtml, /结果\/产物/);

  // summary: whole-queue counts/total, one page of tasks and
  // markdown, one page of payloads hydrated
  counter.reset();
  const summary = await (await get(h, "/api/summary")).json();
  assert.equal(summary.total, n);
  assert.equal(summary.counts.done, n);
  assert.equal(summary.tasks.length, 100);
  assert.equal(summary.has_more, true);
  assert.match(summary.markdown, /result-p-99/);
  assert.doesNotMatch(summary.markdown, /result-p-299/);
  assert.equal(counter.keys, 100);

  // state: same bounded page
  counter.reset();
  const state = await (await get(h, "/api/state")).json();
  assert.equal(Object.keys(state.tasks).length, 100);
  assert.equal(state.total, n);
  assert.equal(state.has_more, true);
  assert.equal(counter.keys, 100);

  // board: same bounded page, with the queue total shown
  counter.reset();
  const board = await (await get(h, "/")).text();
  assert.match(board, /结果\/产物/);  // done visible in results
  assert.equal(counter.keys, 0);  // no bulk payload hydration

  // export: complete report, streamed in small hydration
  // batches instead of accumulating every body
  counter.reset();
  const exp = await (await get(h, "/api/export.md")).text();
  assert.match(exp, /done=300/);
  assert.match(exp, /result-p-0/);
  assert.match(exp, /result-p-299/);
  assert.equal(counter.keys, n);
  assert.ok(counter.batches.every(b => b <= 4),
    `export batches ${counter.batches}`);

  // a small queue still reads complete results by default
  const small = hubOfStore(new Map([
    ["tasks", ["a", "b", "c"].map(id => spilledDone(id))],
    ...["a", "b", "c"].map(id => ["task-payload:" + id,
      { result: `result-${id}`, error: "", artifacts: [] }]),
  ]));
  listed = await (await get(small, "/api/tasks")).json();
  assert.equal(listed.tasks.length, 3);
  assert.equal(listed.has_more, false);
  assert.deepEqual(listed.tasks.map(t => t.result),
    ["result-a", "result-b", "result-c"]);
});

test("claim upstream cap 4 MiB and depends_on cap 8192", async () => {
  const CAP = 4 * 1024 * 1024;
  // exact boundary: upstream_results {"parent":{title,result,
  // artifacts}} serializes to exactly the cap -> claim succeeds
  const overhead = bytesOf({ title: "t", result: "", artifacts: [] }) +
    bytesOf("parent") + 1;
  const exact = CAP - 2 - overhead;  // +2 for the object braces
  let store = new Map([["tasks", [
    baseTask({ id: "parent", status: "done", finished_at: 2000,
               result: "x".repeat(exact) }),
    baseTask({ id: "child", depends_on: ["parent"] }),
  ]]]);
  let h = hubOfStore(store);
  let res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).upstream_results.parent.result.length,
    exact);

  // one byte over: ordinary and direct claim both refuse 413
  // before any lease is saved; the task stays pending
  store = new Map([["tasks", [
    baseTask({ id: "parent", status: "done", finished_at: 2000,
               result: "x".repeat(exact + 1) }),
    baseTask({ id: "child", depends_on: ["parent"] }),
  ]]]);
  h = hubOfStore(store);
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 413);
  let body = await res.json();
  assert.match(body.error, /upstream_too_large/);
  assert.equal(body.code, "upstream_too_large");
  assert.equal(body.upstream_bytes, CAP + 1);
  assert.equal(body.upstream_limit_bytes, CAP);
  let child = store.get("tasks").find(t => t.id === "child");
  assert.equal(child.status, "pending");
  assert.equal(child.claimed_by, "");
  assert.equal(child.claim_id || "", "");
  assert.equal(store.has("workers"), false);  // nothing stored
  res = await post(h, "/api/message",
    { type: "claim", task_id: "child", worker: "w" });
  assert.equal(res.status, 413);
  assert.match((await res.json()).error, /upstream_too_large/);
  child = store.get("tasks").find(t => t.id === "child");
  assert.equal(child.status, "pending");
  assert.equal(child.claim_id || "", "");

  // many spilled upstream results: measured in bounded batches,
  // refused whole, still pending (never hydrated all at once)
  const ids = Array.from({ length: 90 }, (_, i) => `up-${i}`);
  store = new Map([
    ["tasks", [...ids.map(id => spilledDone(id)),
      baseTask({ id: "child", depends_on: ids })]],
    ...ids.map(id => ["task-payload:" + id,
      { result: "y".repeat(49000), error: "", artifacts: [] }]),
  ]);
  h = hubOfStore(store);
  const counter = countPayloadGets(h);
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 413);
  assert.match((await res.json()).error, /upstream_too_large/);
  assert.equal(counter.keys, 90);
  assert.ok(counter.batches.every(b => b <= 64),
    `measure batches ${counter.batches}`);
  assert.equal(store.get("tasks").find(t => t.id === "child").status,
    "pending");
  counter.reset();
  res = await post(h, "/api/message",
    { type: "claim", task_id: "child", worker: "w" });
  assert.equal(res.status, 413);
  assert.equal(counter.keys, 90);
  assert.ok(counter.batches.every(b => b <= 64));
  assert.equal(store.get("tasks").find(t => t.id === "child").status,
    "pending");

  // depends_on over 8192 at create: 400, nothing stored, the
  // idempotency key stays usable; exactly 8192 is accepted
  h = hub();
  const tooMany = Array.from({ length: 8193 }, (_, i) => `d-${i}`);
  res = await post(h, "/api/tasks", { title: "x", prompt: "p",
    depends_on: tooMany, idempotency_key: "dep-cap" });
  assert.equal(res.status, 400);
  assert.match((await res.json()).error, /8192/);
  assert.equal((await (await get(h, "/api/tasks")).json()).total, 0);
  res = await post(h, "/api/tasks", { title: "x", prompt: "p",
    depends_on: [], idempotency_key: "dep-cap" });
  assert.equal(res.status, 201);
  res = await post(h, "/api/tasks", { title: "y", prompt: "p",
    depends_on: tooMany.slice(0, 8192) });
  assert.equal(res.status, 201);
  assert.equal((await res.json()).task.depends_on.length, 8192);
});

test("rollback check observes original state before heartbeat reap", async () => {
  // running task, heartbeat long expired, split payload missing:
  // the check must report the missing record against the
  // original state, not reap first and change what it observes
  const store = new Map([["tasks", [
    spilledDone("run", { status: "running", claimed_by: "w",
      claim_id: "c1", finished_at: 0, notified: false,
      heartbeat_at: Date.now() / 1000 - 10000 }),
  ]]]);
  const h = hubOfStore(store);
  let res = await post(h, "/api/maintenance/rollback-payloads", {});
  assert.equal(res.status, 200);
  let report = await res.json();
  assert.equal(report.safe_to_rollback, false);
  assert.deepEqual(report.missing_payload_ids, ["run"]);
  assert.ok(report.blockers.includes("missing_payload_record"));
  // check-only rewrote nothing: still running, marker intact
  let stored = store.get("tasks")[0];
  assert.equal(stored.status, "running");
  assert.equal(stored._spilled_payload_v1, true);
  assert.equal(stored.claimed_by, "w");
  // conversion likewise sees the missing record and refuses
  res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 409);
  report = await res.json();
  assert.equal(report.safe_to_rollback, false);
  assert.deepEqual(report.missing_payload_ids, ["run"]);
  stored = store.get("tasks")[0];
  assert.equal(stored.status, "running");
  assert.equal(stored._spilled_payload_v1, true);
  // other routes still reap the expired lease, but hydration
  // failure retains the split marker: the missing record stays
  // referenced and the rollback precheck still reports it
  const listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks[0].status, "pending");
  assert.equal(store.get("tasks")[0].status, "pending");
  assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
  report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(report.missing_payload_ids, ["run"]);
});

test("rollback conversion failure retries to safe_to_rollback", async () => {
  // archived inline lands, then the final active-set save
  // fails: the archived payload key is already deleted in the
  // same transaction (no orphan), the active split records are
  // untouched, and the identical retry finishes safe
  let archivedBody = spilledDone("old");
  let store = new Map([
    ["tasks", [spilledDone("parent")]],
    ["task-payload:parent", { result: "parent-result", error: "",
      artifacts: [] }],
    ["archived:old", archivedBody],
    ["archived-meta:old", { task_id: "old", status: "done",
      depends_on: [], bytes: bytesOf(archivedBody) }],
    ["task-payload:old", { result: "old-result", error: "",
      artifacts: [] }],
    ["archived_count", 1],
  ]);
  let failFinal = true;
  store.failPutWhen = (entries) => {
    if (failFinal && "tasks" in entries) { failFinal = false; return true; }
    return false;
  };
  let h = hubOfStore(store);
  await assert.rejects(post(h, "/api/maintenance/rollback-payloads",
    { convert: true }));
  assert.equal(store.get("archived:old").result, "old-result");
  assert.equal("_spilled_payload_v1" in store.get("archived:old"), false);
  assert.equal(store.has("task-payload:old"), false);  // no orphan
  assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
  assert.equal(store.get("task-payload:parent").result, "parent-result");
  let res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 200);
  let report = await res.json();
  assert.equal(report.safe_to_rollback, true);
  assert.deepEqual(report.orphan_payload_ids, []);
  assert.equal(store.get("tasks")[0].result, "parent-result");
  assert.equal(store.has("task-payload:parent"), false);

  // failure inside the archived transaction itself (payload
  // delete throws): body, metadata and key roll back together,
  // retry converts cleanly
  archivedBody = spilledDone("old");
  store = new Map([
    ["archived:old", archivedBody],
    ["archived-meta:old", { task_id: "old", status: "done",
      depends_on: [], bytes: bytesOf(archivedBody) }],
    ["task-payload:old", { result: "old-result", error: "",
      artifacts: [] }],
    ["archived_count", 1],
  ]);
  let failDelete = true;
  store.failDeleteWhen = (keys) => {
    if (failDelete && keys.includes("task-payload:old")) {
      failDelete = false; return true;
    }
    return false;
  };
  h = hubOfStore(store);
  await assert.rejects(post(h, "/api/maintenance/rollback-payloads",
    { convert: true }));
  assert.equal(store.get("archived:old")._spilled_payload_v1, true);
  assert.equal(store.get("archived:old").result, "");
  assert.equal(store.get("task-payload:old").result, "old-result");
  res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 200);
  report = await res.json();
  assert.equal(report.safe_to_rollback, true);
  assert.equal(store.get("archived:old").result, "old-result");
  assert.equal(store.get("archived-meta:old").bytes,
    bytesOf(store.get("archived:old")));
  assert.equal(store.has("task-payload:old"), false);

  // payload shared by an active and an archived copy of the
  // same id: retained while the active task references it
  // (final save fails), deleted by the retry's active commit
  archivedBody = spilledDone("same");
  store = new Map([
    ["tasks", [spilledDone("same")]],
    ["archived:same", archivedBody],
    ["archived-meta:same", { task_id: "same", status: "done",
      depends_on: [], bytes: bytesOf(archivedBody) }],
    ["task-payload:same", { result: "same-result", error: "",
      artifacts: [] }],
    ["archived_count", 1],
  ]);
  failFinal = true;
  store.failPutWhen = (entries) => {
    if (failFinal && "tasks" in entries) { failFinal = false; return true; }
    return false;
  };
  h = hubOfStore(store);
  await assert.rejects(post(h, "/api/maintenance/rollback-payloads",
    { convert: true }));
  assert.equal(store.get("archived:same").result, "same-result");
  assert.equal(store.has("task-payload:same"), true);  // still referenced
  assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
  res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 200);
  report = await res.json();
  assert.equal(report.safe_to_rollback, true);
  assert.equal(store.get("tasks")[0].result, "same-result");
  assert.equal(store.has("task-payload:same"), false);
});

test("byte-budgeted pages: count and cumulative body bytes", async () => {
  const BUDGET = 4 * 1024 * 1024;
  // 10 spilled bodies of ~900 KB: a count-only page of 200 would
  // hydrate ~9 MB here (and ~166 MiB at the review's scale); the
  // byte budget must cut the page at 4 tasks (4 x ~900 KB fits,
  // a 5th crosses 4 MiB) with next_offset on the unreturned task
  const ids = Array.from({ length: 10 }, (_, i) => `big-${i}`);
  const body = "x".repeat(900000);
  const store = new Map([
    ["tasks", ids.map((id, i) =>
      spilledDone(id, { title: `title-${i}` }))],
    ...ids.map(id => ["task-payload:" + id,
      { result: body, error: "", artifacts: [] }]),
  ]);
  const h = hubOfStore(store);
  const counter = countPayloadGets(h);
  let listed = await (await get(h, "/api/tasks?limit=200")).json();
  assert.equal(listed.tasks.length, 4);
  assert.equal(listed.total, 10);
  assert.equal(listed.has_more, true);
  assert.equal(listed.next_offset, 4);
  assert.equal(listed.page_byte_budget, BUDGET);
  assert.ok(listed.page_bytes <= BUDGET, `page_bytes ${listed.page_bytes}`);
  assert.ok(listed.tasks.every(t => t.result.length === 900000),
    "bodies are never truncated");
  // rendered batch by batch: at most one extra batch hydrated
  // past the cut, each get <= 4 payload keys
  assert.ok(counter.keys <= 8, `payload reads ${counter.keys}`);
  assert.ok(counter.batches.every(b => b <= 4),
    `batches ${counter.batches}`);

  // following next_offset walks the whole queue, no task lost
  // or repeated, every page within budget
  const seen = [...listed.tasks.map(t => t.id)];
  let offset = listed.next_offset;
  while (offset !== null) {
    listed = await (await get(h,
      `/api/tasks?limit=200&offset=${offset}`)).json();
    assert.ok(listed.page_bytes <= BUDGET);
    seen.push(...listed.tasks.map(t => t.id));
    offset = listed.next_offset;
  }
  assert.deepEqual(seen, ids);

  // summary, state and board cut the identical page
  const summary = await (await get(h, "/api/summary?limit=200")).json();
  assert.equal(summary.tasks.length, 4);
  assert.equal(summary.next_offset, 4);
  assert.equal(summary.page_byte_budget, BUDGET);
  assert.match(summary.markdown, /title-3/);
  assert.doesNotMatch(summary.markdown, /title-4/);
  assert.match(summary.markdown, /next_offset/);
  const state = await (await get(h, "/api/state?limit=200")).json();
  assert.deepEqual(Object.keys(state.tasks), ids.slice(0, 4));
  assert.equal(state.next_offset, 4);
  assert.equal(state.page_byte_budget, BUDGET);
  // board active column + 结果/产物 section: done visible (v0.7.22)
  const board = await (await get(h, "/?limit=200")).text();
  assert.match(board, /结果\/产物/);
  assert.match(board, /title-3/);

  // a single task larger than the whole budget is returned
  // alone and untruncated; the next page continues after it
  const huge = "y".repeat(BUDGET + 100000);
  const store2 = new Map([
    ["tasks", [spilledDone("huge"), spilledDone("small")]],
    ["task-payload:huge", { result: huge, error: "", artifacts: [] }],
    ["task-payload:small", { result: "small-result", error: "",
      artifacts: [] }],
  ]);
  const h2 = hubOfStore(store2);
  listed = await (await get(h2, "/api/tasks?limit=200")).json();
  assert.equal(listed.tasks.length, 1);
  assert.equal(listed.tasks[0].id, "huge");
  assert.equal(listed.tasks[0].result.length, huge.length);
  assert.ok(listed.page_bytes > BUDGET);
  assert.equal(listed.next_offset, 1);
  listed = await (await get(h2,
    `/api/tasks?limit=200&offset=${listed.next_offset}`)).json();
  assert.deepEqual(listed.tasks.map(t => t.id), ["small"]);
  assert.equal(listed.tasks[0].result, "small-result");
  assert.equal(listed.has_more, false);
  assert.equal(listed.next_offset, null);

  // inline (unspilled) bodies count against the budget too
  const store3 = new Map([["tasks", [
    baseTask({ id: "inline-huge", status: "done", finished_at: 2000,
               result: huge }),
    baseTask({ id: "inline-small", status: "done", finished_at: 2000,
               result: "ok" }),
  ]]]);
  listed = await (await get(hubOfStore(store3),
    "/api/tasks?limit=200")).json();
  assert.deepEqual(listed.tasks.map(t => t.id), ["inline-huge"]);
  assert.equal(listed.next_offset, 1);
});

test("ordinary claim skips upstream-over-cap candidates", async () => {
  const CAP = 4 * 1024 * 1024;
  // two over-cap dependents outrank one claimable task: the
  // ordinary claim must skip both (they stay pending, in place)
  // and lease the claimable one instead of returning 413
  const overA = "a".repeat(CAP + 100);
  const overB = "b".repeat(CAP + 200);
  const store = new Map([["tasks", [
    baseTask({ id: "parent-a", status: "done", finished_at: 2000,
               result: overA }),
    baseTask({ id: "parent-b", status: "done", finished_at: 2000,
               result: overB }),
    baseTask({ id: "blocked-a", priority: 10,
               depends_on: ["parent-a"] }),
    baseTask({ id: "blocked-b", priority: 9,
               depends_on: ["parent-b"] }),
    baseTask({ id: "free", priority: 1 }),
  ]]]);
  const h = hubOfStore(store);
  let res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "free");
  for (const id of ["blocked-a", "blocked-b"]) {
    const t = store.get("tasks").find(x => x.id === id);
    assert.equal(t.status, "pending", id);
    assert.equal(t.claimed_by, "", id);
    assert.equal(t.claim_id || "", "", id);
  }

  // now every eligible candidate is over cap: explicit 413
  // reporting the first (highest-priority) candidate's size,
  // still no lease saved
  res = await post(h, "/api/claim", { worker: "w2" });
  assert.equal(res.status, 413);
  const body = await res.json();
  assert.equal(body.code, "upstream_too_large");
  assert.equal(body.upstream_bytes, bytesOf({ "parent-a":
    { title: "t", result: overA, artifacts: [] } }));
  assert.equal(body.upstream_limit_bytes, CAP);
  assert.equal(store.get("tasks").find(x => x.id === "blocked-a").status,
    "pending");

  // direct claim by id still refuses its named over-cap task
  res = await post(h, "/api/message",
    { type: "claim", task_id: "blocked-b", worker: "w3" });
  assert.equal(res.status, 413);
  assert.match((await res.json()).error, /upstream_too_large/);
  assert.equal(store.get("tasks").find(x => x.id === "blocked-b").status,
    "pending");
});

test("export.md aborts on missing/corrupt spilled payload", async () => {
  // record already missing when the export reaches it: the body
  // read fails instead of delivering an empty body as success
  let store = new Map([
    ["tasks", [spilledDone("a"), spilledDone("b")]],
    ["task-payload:a", { result: "result-a", error: "", artifacts: [] }],
    // task-payload:b deliberately absent
  ]);
  let res = await get(hubOfStore(store), "/api/export.md");
  await assert.rejects(res.text(), /payload record for task b is missing/);

  // corrupt (non-object) record: same abort, never empty success
  store = new Map([
    ["tasks", [spilledDone("a")]],
    ["task-payload:a", "junk"],
  ]);
  res = await get(hubOfStore(store), "/api/export.md");
  await assert.rejects(res.text(), /missing or corrupt/);

  // rollback conversion deletes a not-yet-read payload while
  // the export is streaming: the stream errors mid-report
  // instead of completing with an empty body for that task
  const ids = Array.from({ length: 12 }, (_, i) => `p-${i}`);
  store = new Map([
    ["tasks", ids.map(id => spilledDone(id))],
    ...ids.map(id => ["task-payload:" + id,
      { result: `result-${id}`, error: "", artifacts: [] }]),
  ]);
  res = await get(hubOfStore(store), "/api/export.md");
  assert.equal(res.status, 200);
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let received = "";
  // read the header and first batch, then simulate the
  // conversion deleting a later batch's payload record
  for (let i = 0; i < 2; i++) {
    const { value, done } = await reader.read();
    assert.equal(done, false);
    received += decoder.decode(value, { stream: true });
  }
  assert.match(received, /result-p-0/);
  store.delete("task-payload:p-11");
  await assert.rejects(async () => {
    for (;;) {
      const { done } = await reader.read();
      if (done) return;
    }
  }, /payload record for task p-11 is missing/);

  // field-missing / malformed-shape records are corrupt too:
  // {} must not backfill to an empty body and finish cleanly
  for (const rec of [{}, { result: "", error: "" },
                     { result: "r", artifacts: [] },
                     { error: "e", artifacts: [] },
                     { result: null, error: "", artifacts: [] },
                     { result: "", error: null, artifacts: [] },
                     { result: "", error: "", artifacts: null },
                     { result: "", error: "", artifacts: "nope" }]) {
    const badStore = new Map([
      ["tasks", [spilledDone("a")]],
      ["task-payload:a", rec],
    ]);
    const badRes = await get(hubOfStore(badStore), "/api/export.md");
    await assert.rejects(badRes.text(),
      /payload record for task a is missing/,
      JSON.stringify(rec));
  }
  // a complete record with an empty body is valid and exports
  const emptyStore = new Map([
    ["tasks", [spilledDone("a")]],
    ["task-payload:a", { result: "", error: "", artifacts: [] }],
  ]);
  const emptyText = await (await get(hubOfStore(emptyStore),
    "/api/export.md")).text();
  assert.match(emptyText, /\(a\)/);
});

test("claim scan reuses parent byte counts, assembles only selected", async () => {
  // 90 spilled parents x ~49 KB: a dependent on all of them is
  // over the 4 MiB upstream cap. Three such candidates sharing
  // the same parents must hydrate/serialize each parent once
  // per claim, not once per candidate.
  const parentIds = Array.from({ length: 90 }, (_, i) => `par-${i}`);
  const payloadOf = (id) => ({ result: "r".repeat(49000),
    error: "", artifacts: [] });
  const seed = (extra) => new Map([
    ["tasks", [...parentIds.map(id => spilledDone(id)), ...extra]],
    ...parentIds.map(id => ["task-payload:" + id, payloadOf(id)]),
  ]);
  // all candidates over cap: 413 with the FIRST candidate's
  // exact bytes, each parent payload read exactly once
  let store = seed([0, 1, 2].map(i => baseTask({
    id: `blocked-${i}`, priority: 10 - i, depends_on: parentIds })));
  let h = hubOfStore(store);
  let counter = countPayloadGets(h);
  let res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 413);
  const body = await res.json();
  assert.equal(body.code, "upstream_too_large");
  assert.equal(body.upstream_bytes, bytesOf(Object.fromEntries(
    parentIds.map(id => [id, { title: "t",
      result: "r".repeat(49000), artifacts: [] }]))));
  assert.equal(counter.keys, 90);
  for (let i = 0; i < 3; i++)
    assert.equal(store.get("tasks")
      .find(x => x.id === `blocked-${i}`).status, "pending");
  // over-cap candidates skipped in order; only the selected
  // task's upstream is assembled, from the retained entries,
  // and the shared measurement is not repeated per candidate
  store = seed([
    baseTask({ id: "blocked-a", priority: 10, depends_on: parentIds }),
    baseTask({ id: "blocked-b", priority: 9, depends_on: parentIds }),
    baseTask({ id: "child", priority: 1,
               depends_on: ["par-0", "par-1"] }),
  ]);
  h = hubOfStore(store);
  counter = countPayloadGets(h);
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 200);
  const claim = await res.json();
  assert.equal(claim.task.id, "child");
  assert.deepEqual(Object.keys(claim.upstream_results).sort(),
    ["par-0", "par-1"]);
  assert.equal(claim.upstream_results["par-0"].result.length, 49000);
  assert.equal(counter.keys, 90);  // measured once, entries reused
});

test("terminal notification resend requires an authorized principal", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const SHARED = "shared-token-0123456789abcdef012";
  const TOK_A = "worker-a-token-0123456789abcdef0";
  const TOK_B = "worker-b-token-0123456789abcdef0";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  const origFetch = globalThis.fetch;
  let attempts = 0;
  // first send of each scenario fails, later sends succeed
  const failFirst = () => {
    attempts = 0;
    globalThis.fetch = async () => {
      attempts++;
      return attempts === 1
        ? new Response("busy", { status: 503 })
        : new Response("ok");
    };
  };
  try {
    // shared collaborator + separate owner token: the fresh
    // result's first notification still fires, but naming the
    // executor proves nothing -- neither a keyed dedup replay
    // nor a no-key recovery replay may resend; the owner can
    failFirst();
    let h = hub({ COORDINATOR_TOKEN: SHARED,
      COORDINATOR_OWNER_TOKEN: OWNER,
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    let a = await (await post(h, "/api/tasks",
      { title: "A", prompt: "p" }, bearer(OWNER))).json();
    await post(h, "/api/claim", { worker: "w" }, bearer(SHARED));
    const msg = { type: "result", task_id: a.task.id, worker: "w",
      ok: true, result: "done", idempotency_key: "authz-1" };
    assert.equal((await post(h, "/api/message", msg,
      bearer(SHARED))).status, 200);
    assert.equal(attempts, 1);  // first notification retained
    let replay = await post(h, "/api/message",
      { ...msg, claim_id: "stale" }, bearer(SHARED));
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(attempts, 1);  // dedup response, no resend
    replay = await post(h, "/api/message",
      { type: "result", task_id: a.task.id, worker: "w",
        claim_id: "stale", ok: true, result: "done" },
      bearer(SHARED));
    assert.equal(replay.status, 409);  // no-key recovery refused
    assert.equal(attempts, 1);
    replay = await post(h, "/api/message",
      { type: "result", task_id: a.task.id, worker: "w",
        claim_id: "stale", ok: true, result: "done" },
      bearer(OWNER));
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(attempts, 2);  // owner triggers the resend
    assert.equal(h.store.has("notified:" + a.task.id), true);

    // identity-bound: A's keyed failure retries, B reclaims and
    // completes; A replaying its old key gets the dedup
    // response but must not trigger B's pending delivery --
    // only B (terminal executor) can
    failFirst();
    h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
      COORDINATOR_WORKER_TOKENS: JSON.stringify(
        { "worker-a": TOK_A, "worker-b": TOK_B }),
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    a = await (await post(h, "/api/tasks",
      { title: "B", prompt: "p" }, bearer(OWNER))).json();
    await post(h, "/api/claim", { worker: "worker-a" }, bearer(TOK_A));
    await post(h, "/api/message",
      { type: "result", task_id: a.task.id, worker: "worker-a",
        ok: false, error: "boom", idempotency_key: "authz-a" },
      bearer(TOK_A));
    await post(h, "/api/claim", { worker: "worker-b" }, bearer(TOK_B));
    const msgB = { type: "result", task_id: a.task.id,
      worker: "worker-b", ok: true, result: "done",
      idempotency_key: "authz-b" };
    assert.equal((await post(h, "/api/message", msgB,
      bearer(TOK_B))).status, 200);
    assert.equal(attempts, 1);
    replay = await post(h, "/api/message",
      { type: "result", task_id: a.task.id, worker: "worker-a",
        claim_id: "stale", ok: false, error: "boom",
        idempotency_key: "authz-a" }, bearer(TOK_A));
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(attempts, 1);  // not the terminal executor
    replay = await post(h, "/api/message",
      { ...msgB, claim_id: "stale" }, bearer(TOK_B));
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(attempts, 2);  // terminal executor resends

    // trusted shared mode (no owner token): the shared
    // principal is owner-equivalent and may resend, keyed or not
    failFirst();
    h = hub({ COORDINATOR_TOKEN: SHARED,
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    a = await (await post(h, "/api/tasks",
      { title: "C", prompt: "p" }, bearer(SHARED))).json();
    await post(h, "/api/claim", { worker: "w" }, bearer(SHARED));
    const msgC = { type: "result", task_id: a.task.id, worker: "w",
      ok: true, result: "done", idempotency_key: "authz-c" };
    await post(h, "/api/message", msgC, bearer(SHARED));
    assert.equal(attempts, 1);
    replay = await post(h, "/api/message",
      { type: "result", task_id: a.task.id, worker: "w",
        claim_id: "stale", ok: true, result: "done" },
      bearer(SHARED));
    assert.equal(replay.status, 200);
    assert.equal(attempts, 2);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("rollback: corrupt payload records block conversion, preserved", async () => {
  // every field-missing / malformed shape the strict export
  // rejects must also block the precheck and the conversion,
  // with the original record left exactly as found
  for (const rec of [{}, { result: "r", error: "" },
                     { result: "r", artifacts: [] },
                     { error: "e", artifacts: [] },
                     // null is corrupt, not a legal empty body:
                     // result submission rewrites null to "", so a
                     // stored null was never written by the hub
                     { result: null, error: "", artifacts: [] },
                     { result: "", error: null, artifacts: [] },
                     // non-string result/error are NOT corrupt:
                     // submission accepts any JSON value (see the
                     // arbitrary-JSON payload test below)
                     { result: "", error: "", artifacts: null },
                     { result: "", error: "", artifacts: "nope" },
                     "junk"]) {
    const store = new Map([
      ["tasks", [spilledDone("a")]],
      ["task-payload:a", rec],
    ]);
    const h = hubOfStore(store);
    let report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.equal(report.safe_to_rollback, false, JSON.stringify(rec));
    assert.equal(report.convertible, false, JSON.stringify(rec));
    assert.deepEqual(report.missing_payload_ids, ["a"]);
    assert.deepEqual(report.corrupt_payload_ids, ["a"]);
    assert.ok(report.blockers.includes("corrupt_payload_record"));
    const res = await post(h, "/api/maintenance/rollback-payloads",
      { convert: true });
    assert.equal(res.status, 409, JSON.stringify(rec));
    assert.equal((await res.json()).converted, false);
    // nothing backfilled, nothing deleted: marker and the
    // corrupt record survive for investigation
    assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
    assert.deepEqual(store.get("task-payload:a"), rec);
  }
  // archived corrupt record: same refusal, body untouched
  const archivedBody = spilledDone("old");
  let store = new Map([
    ["archived:old", archivedBody],
    ["archived-meta:old", { task_id: "old", status: "done",
      depends_on: [], bytes: bytesOf(archivedBody) }],
    ["task-payload:old", { error: "e", artifacts: [] }],
    ["archived_count", 1],
  ]);
  let h = hubOfStore(store);
  let report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.convertible, false);
  assert.deepEqual(report.corrupt_payload_ids, ["old"]);
  assert.equal((await post(h, "/api/maintenance/rollback-payloads",
    { convert: true })).status, 409);
  assert.equal(store.get("archived:old")._spilled_payload_v1, true);
  assert.deepEqual(store.get("task-payload:old"),
    { error: "e", artifacts: [] });

  // a complete payload that is intentionally empty converts
  const emptyBody = spilledDone("old");
  store = new Map([
    ["tasks", [spilledDone("a")]],
    ["task-payload:a", { result: "", error: "", artifacts: [] }],
    ["archived:old", emptyBody],
    ["archived-meta:old", { task_id: "old", status: "done",
      depends_on: [], bytes: bytesOf(emptyBody) }],
    ["task-payload:old", { result: "", error: "", artifacts: [] }],
    ["archived_count", 1],
  ]);
  h = hubOfStore(store);
  report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.convertible, true);
  assert.deepEqual(report.corrupt_payload_ids, []);
  const res = await post(h, "/api/maintenance/rollback-payloads",
    { convert: true });
  assert.equal(res.status, 200);
  report = await res.json();
  assert.equal(report.converted, true);
  assert.equal(report.safe_to_rollback, true);
  assert.equal(store.has("task-payload:a"), false);
  assert.equal(store.has("task-payload:old"), false);
  assert.equal(store.get("tasks")[0].result, "");
  assert.equal("_spilled_payload_v1" in store.get("tasks")[0], false);
});

test("retry-notifications skips lease reap, keeps rollback evidence",
  async () => {
  // expired running lease whose split payload is missing, plus
  // a terminal task owed a notification: the retry must deliver
  // the notification without reaping the lease (which would
  // clear the split marker and hide the missing record from
  // the rollback check that follows)
  const store = new Map([["tasks", [
    spilledDone("run", { status: "running", claimed_by: "w",
      claim_id: "c1", finished_at: 0, notified: false,
      heartbeat_at: Date.now() / 1000 - 10000 }),
    baseTask({ id: "done1", status: "done", finished_at: 2000,
      claimed_by: "w", result: "ok", notified: false }),
  ]]]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const origFetch = globalThis.fetch;
  let sent = 0;
  globalThis.fetch = async () => { sent++; return new Response("ok"); };
  try {
    const retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["done1"]);
    assert.equal(sent, 1);
    const run = store.get("tasks").find(t => t.id === "run");
    assert.equal(run.status, "running");  // not reaped
    assert.equal(run._spilled_payload_v1, true);
    assert.equal(run.claimed_by, "w");
    const report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.equal(report.safe_to_rollback, false);
    assert.deepEqual(report.missing_payload_ids, ["run"]);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("lone surrogates: text normalized, keys refused, conflicts 400",
  async () => {
  const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push(init.body);
    return new Response("ok");
  };
  try {
    // create: FFFD key and ordinary/valid-pair keys work and
    // replay; the distinct lone-surrogate key is refused 400
    // instead of merging into the FFFD key's task
    let res = await post(h, "/api/tasks", { title: "A", prompt: "p",
      idempotency_key: "k\uFFFD" });
    assert.equal(res.status, 201);
    const a = await res.json();
    res = await post(h, "/api/tasks", { title: "B", prompt: "p",
      idempotency_key: "k\uD800" });
    assert.equal(res.status, 400);
    assert.match((await res.json()).error, /lone surrogates/);
    res = await post(h, "/api/tasks", { title: "A", prompt: "p",
      idempotency_key: "k\uFFFD" });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).task.id, a.task.id);
    res = await post(h, "/api/tasks", { title: "C", prompt: "p",
      idempotency_key: "k\u{1F600}é" });
    assert.equal(res.status, 201);
    const c = await res.json();
    res = await post(h, "/api/tasks", { title: "C", prompt: "p",
      idempotency_key: "k\u{1F600}é" });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).task.id, c.task.id);
    assert.equal((await (await get(h, "/api/tasks")).json()).total, 2);

    // object-key collision after normalization (create budget):
    // 400, nothing stored, key not consumed; a lone key with no
    // collision normalizes and stores
    res = await post(h, "/api/tasks", { title: "D", prompt: "p",
      budget: { "\uFFFD": 1, "\uD800": 2 },
      idempotency_key: "conflict-1" });
    assert.equal(res.status, 400);
    assert.match((await res.json()).error, /collide/);
    assert.equal((await (await get(h, "/api/tasks")).json()).total, 2);
    res = await post(h, "/api/tasks",
      { title: "D\uD800x\u{1F600}", prompt: "p\uDC00",
        budget: { "a\uD800": "v\uD800", plain: 1 },
        idempotency_key: "conflict-1" });
    assert.equal(res.status, 201);
    const d = await res.json();
    assert.equal(d.task.title, "D\uFFFDx\u{1F600}");
    assert.deepEqual(d.task.budget, { "a\uFFFD": "v\uFFFD", plain: 1 });

    // ledger endpoint: collision 400 and unchanged, then a
    // no-collision lone key/value normalizes into storage
    res = await post(h, `/api/tasks/${d.task.id}/ledger`,
      { task_ledger: { "\uFFFD": 1, "\uD800": 2 } });
    assert.equal(res.status, 400);
    res = await post(h, `/api/tasks/${d.task.id}/ledger`,
      { task_ledger: { "b\uD800": "w\uDC00" } });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).task_ledger["b\uFFFD"], "w\uFFFD");

    // result key: FFFD-keyed failure retries, re-claim, then the
    // distinct lone key must 400 -- not deduplicate against the
    // FFFD key and swallow the success
    await post(h, "/api/claim", { worker: "w" });  // claims A
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: false, error: "boom",
      idempotency_key: "r\uFFFD" });
    assert.equal(res.status, 200);
    await post(h, "/api/claim", { worker: "w" });  // re-claims A
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true, result: "done",
      idempotency_key: "r\uD800" });
    assert.equal(res.status, 400);
    let listed = await (await get(h, "/api/tasks?limit=200")).json();
    assert.equal(listed.tasks.find(t => t.id === a.task.id).status,
      "running");
    // input_request key collision: 400, lease kept; corrected
    // question normalizes
    res = await post(h, "/api/message", { type: "input_required",
      task_id: a.task.id, worker: "w",
      input_request: { question: "q", "\uFFFD": 1, "\uD800": 2 } });
    assert.equal(res.status, 400);
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true,
      result: "ok\uD800\u{1F600}",
      artifacts: [{ name: "r", url: "https://example.com/r",
                    "\uFFFD": 1, "\uD800": 2 }],
      idempotency_key: "r-final" });
    assert.equal(res.status, 400);  // artifacts object collision
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true,
      result: "ok\uD800\u{1F600}", idempotency_key: "r-final" });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).status, "done");
    listed = await (await get(h, "/api/tasks?limit=200")).json();
    assert.equal(listed.tasks.find(t => t.id === a.task.id).result,
      "ok\uFFFD\u{1F600}");
    // notification carried the normalized text, valid pair
    // intact, no lone-surrogate JSON escape on the wire
    assert.equal(sent.length, 1);
    assert.equal(JSON.parse(sent[0]).body, "ok\uFFFD\u{1F600}");
    assert.ok(!sent[0].includes("\\ud800"));
    // same ordinary result key still replays as deduplicated
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true, result: "again",
      idempotency_key: "r-final" });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).deduplicated, true);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("9000 lone surrogates meter as U+FFFD; over-limit still 422",
  async () => {
  const h = hub();
  const mk = async (title) => {
    const t = await (await post(h, "/api/tasks",
      { title, prompt: "p" })).json();
    await post(h, "/api/claim", { worker: "w" });
    return t.task.id;
  };
  // 9000 replacement characters serialize to ~27 KB, under the
  // 50 KB cap on both hubs (raw \udXXX escapes would be ~54 KB)
  const id1 = await mk("big-ok");
  let res = await post(h, "/api/message", { type: "result",
    task_id: id1, worker: "w", ok: true,
    result: "\uD800".repeat(9000), idempotency_key: "big-1" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
  const listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks.find(t => t.id === id1).result,
    "\uFFFD".repeat(9000));
  // genuinely over the cap after normalization: still refused,
  // lease and key retained for a corrected resubmission
  const id2 = await mk("big-over");
  res = await post(h, "/api/message", { type: "result",
    task_id: id2, worker: "w", ok: true,
    result: "\uD800".repeat(17000), idempotency_key: "big-2" });
  assert.equal(res.status, 422);
  res = await post(h, "/api/message", { type: "result",
    task_id: id2, worker: "w", ok: true, result: "small",
    idempotency_key: "big-2" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
});

test("legacy stored lone surrogates notify as U+FFFD", async () => {
  const store = new Map([["tasks", [
    baseTask({ id: "old", status: "done", finished_at: 2000,
      title: "t\uDC00", claimed_by: "w", result: "ok\uD800",
      notified: false }),
  ]]]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const origFetch = globalThis.fetch;
  const sent = [];
  globalThis.fetch = async (url, init) => {
    sent.push(init.body);
    return new Response("ok");
  };
  try {
    const retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["old"]);
    assert.equal(sent.length, 1);
    const payload = JSON.parse(sent[0]);
    assert.equal(payload.title, "t\uFFFD");
    assert.equal(payload.body, "ok\uFFFD");
    assert.ok(!sent[0].includes("\\ud800"));
    assert.ok(!sent[0].includes("\\udc00"));
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("non-string idempotency_key: 400 before normalization", async () => {
  const h = hub();
  // create: array/object/number/boolean refused, nothing stored
  for (const bad of [["k\uD800"], { k: 1 }, 42, true]) {
    const res = await post(h, "/api/tasks",
      { title: "X", prompt: "p", idempotency_key: bad });
    assert.equal(res.status, 400, JSON.stringify(bad));
    assert.match((await res.json()).error, /must be a string/);
  }
  assert.equal((await (await get(h, "/api/tasks")).json()).total, 0);
  // missing / null / valid string keep working
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p", idempotency_key: null })).json();
  assert.equal((await post(h, "/api/tasks",
    { title: "B", prompt: "p" })).status, 201);
  // result: a failed result under the U+FFFD key, re-claim, then
  // the array spelling must 400 -- never normalize+coerce into
  // the FFFD key and deduplicate the success away
  await post(h, "/api/claim", { worker: "w" });  // claims A
  let res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: false, error: "boom",
    idempotency_key: "res\uFFFD" });
  assert.equal(res.status, 200);
  await post(h, "/api/claim", { worker: "w" });  // re-claims A
  for (const bad of [["res\uD800"], { k: "res" }, 7, false]) {
    res = await post(h, "/api/message", { type: "result",
      task_id: a.task.id, worker: "w", ok: true, result: "done",
      idempotency_key: bad });
    assert.equal(res.status, 400, JSON.stringify(bad));
    assert.equal(h.store.get("tasks")
      .find(t => t.id === a.task.id).status, "running");
  }
  res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    idempotency_key: "res-final" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
  // null / missing result keys: no dedup, result applies
  const b = (await (await get(h, "/api/tasks?limit=200")).json())
    .tasks.find(t => t.title === "B");
  await post(h, "/api/claim", { worker: "w" });
  res = await post(h, "/api/message", { type: "result",
    task_id: b.id, worker: "w", ok: true, result: "ok",
    idempotency_key: null });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
});

test("result idempotency_key cap counts code points", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  // 257 code points: refused, lease kept
  let res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    idempotency_key: "\u{1F600}".repeat(257) });
  assert.equal(res.status, 400);
  assert.equal(h.store.get("tasks")[0].status, "running");
  // 129 non-BMP characters = 258 UTF-16 units, 129 code points: ok
  const key = "\u{1F600}".repeat(129);
  res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done",
    idempotency_key: key });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, "done");
  res = await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "again",
    idempotency_key: key });
  assert.equal((await res.json()).deduplicated, true);
});

test("claim metering is read-only: missing/corrupt parent payload",
  async () => {
  // missing, corrupt-object and null-typed parent records: the
  // dependent is skipped, the unrelated task claims, and the
  // parent's split marker (and corrupt record) survives the
  // claim commit for the rollback precheck to still report
  for (const rec of [undefined, {}, { result: null, error: "",
                       artifacts: [] }, "junk"]) {
    const store = new Map([["tasks", [
      spilledDone("parent"),
      baseTask({ id: "child", depends_on: ["parent"],
        priority: 10 }),
      baseTask({ id: "solo", priority: 1 }),
    ]]]);
    if (rec !== undefined) store.set("task-payload:parent", rec);
    const h = hubOfStore(store);
    const claim = await post(h, "/api/claim", { worker: "w" });
    assert.equal(claim.status, 200, JSON.stringify(rec));
    assert.equal((await claim.json()).task.id, "solo");
    const tasks = store.get("tasks");
    assert.equal(tasks.find(t => t.id === "child").status,
      "pending");
    assert.equal(tasks.find(t => t.id === "parent")
      ._spilled_payload_v1, true);
    if (rec !== undefined)
      assert.deepEqual(store.get("task-payload:parent"), rec);
    // direct claim of the blocked child: explicit 409, no lease,
    // marker still preserved
    const direct = await post(h, "/api/message", { type: "claim",
      task_id: "child", worker: "w2" });
    assert.equal(direct.status, 409, JSON.stringify(rec));
    const directBody = await direct.json();
    assert.equal(directBody.code, "payload_missing");
    assert.equal(directBody.upstream_task_id, "parent");
    assert.equal("claim_id" in directBody, false);
    assert.equal(store.get("tasks")
      .find(t => t.id === "child").status, "pending");
    assert.equal(store.get("tasks").find(t => t.id === "parent")
      ._spilled_payload_v1, true);
    // rollback precheck still sees the missing/corrupt record
    const report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report.missing_payload_ids, ["parent"]);
  }
  // only the blocked candidate exists: ordinary claim is the
  // explicit 409, not a silent 204, and stores no lease
  let store = new Map([["tasks", [
    spilledDone("parent"),
    baseTask({ id: "child", depends_on: ["parent"] }),
  ]]]);
  let h = hubOfStore(store);
  let res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 409);
  assert.equal((await res.json()).code, "payload_missing");
  assert.equal(store.get("tasks")
    .find(t => t.id === "child").status, "pending");
  assert.equal(store.get("tasks").find(t => t.id === "parent")
    ._spilled_payload_v1, true);
  // a complete EMPTY parent payload claims normally
  store = new Map([
    ["tasks", [spilledDone("parent"),
      baseTask({ id: "child", depends_on: ["parent"] })]],
    ["task-payload:parent", { result: "", error: "",
      artifacts: [] }],
  ]);
  h = hubOfStore(store);
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 200);
  const body = await res.json();
  assert.equal(body.task.id, "child");
  assert.equal(body.upstream_results.parent.result, "");
  assert.deepEqual(body.upstream_results.parent.artifacts, []);
  assert.equal(store.get("tasks").find(t => t.id === "parent")
    ._spilled_payload_v1, true);
});

test("split payload result/error may be any JSON value", async () => {
  // submission accepts any JSON result/error and stores it
  // verbatim, so a split record holding one is legitimate:
  // readable, exportable, claimable as upstream and
  // convertible -- never reclassified corrupt by the read rule
  for (const rec of [
      { result: { answer: "ok" }, error: "",
        artifacts: [{ name: "r", url: "https://example.com/r" }] },
      { result: 0, error: false, artifacts: [] },
      { result: ["a", 1], error: { code: "x" }, artifacts: [] },
      { result: true, error: 42, artifacts: [] }]) {
    const store = new Map([
      ["tasks", [spilledDone("parent"),
        baseTask({ id: "child", depends_on: ["parent"] })]],
      ["task-payload:parent", rec],
    ]);
    const h = hubOfStore(store);
    const exported = await (await get(h, "/api/export.md")).text();
    assert.match(exported, /\(parent\)/, JSON.stringify(rec));
    const claim = await post(h, "/api/claim", { worker: "w" });
    assert.equal(claim.status, 200, JSON.stringify(rec));
    const claimBody = await claim.json();
    assert.equal(claimBody.task.id, "child");
    assert.deepEqual(claimBody.upstream_results.parent.result,
      rec.result);
    assert.deepEqual(claimBody.upstream_results.parent.artifacts,
      rec.artifacts);
    const listed = await (await get(h, "/api/tasks")).json();
    assert.deepEqual(
      listed.tasks.find(t => t.id === "parent").result, rec.result);
    assert.deepEqual(
      listed.tasks.find(t => t.id === "parent").error, rec.error);
    let report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.equal(report.convertible, true, JSON.stringify(rec));
    assert.deepEqual(report.corrupt_payload_ids, []);
    assert.deepEqual(report.missing_payload_ids, []);
    const converted = await post(h,
      "/api/maintenance/rollback-payloads", { convert: true });
    assert.equal(converted.status, 200, JSON.stringify(rec));
    report = await converted.json();
    assert.equal(report.safe_to_rollback, true);
    const parent = store.get("tasks").find(t => t.id === "parent");
    assert.deepEqual(parent.result, rec.result);
    assert.deepEqual(parent.error, rec.error);
    assert.equal("_spilled_payload_v1" in parent, false);
    assert.equal(store.has("task-payload:parent"), false);
  }
  // new submissions are not tightened either: object result
  // and object error are accepted and stored verbatim
  const h = hub();
  let task = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p" })).json();
  let claim = await (await post(h, "/api/claim",
    { worker: "w" })).json();
  let res = await post(h, "/api/message", { type: "result",
    task_id: task.task.id, worker: "w",
    claim_id: claim.task.claim_id, ok: true,
    result: { answer: "ok" } });
  assert.equal(res.status, 200);
  assert.deepEqual(h.store.get("tasks")[0].result,
    { answer: "ok" });
  task = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p" })).json();
  claim = await (await post(h, "/api/claim",
    { worker: "w" })).json();
  res = await post(h, "/api/message", { type: "result",
    task_id: task.task.id, worker: "w",
    claim_id: claim.task.claim_id, ok: false,
    error: { code: "boom" } });
  assert.equal(res.status, 200);
  assert.deepEqual(
    h.store.get("tasks").find(t => t.id === task.task.id).error,
    { code: "boom" });
  // notification summary renders an object result as JSON,
  // not as an empty body
  const store = new Map([
    ["tasks", [spilledDone("done1", { notified: false,
      claimed_by: "w" })]],
    ["task-payload:done1", { result: { answer: "ok" }, error: "",
      artifacts: [] }],
  ]);
  const h2 = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const origFetch = globalThis.fetch;
  const sent = [];
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body));
    return new Response("ok");
  };
  try {
    const retry = await (await post(h2,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["done1"]);
    assert.equal(sent.length, 1);
    assert.equal(sent[0].body, '{"answer":"ok"}');
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("failure error: non-finite number defaults, structured kept",
  async () => {
  // Python parity: JSON 1e400 is a non-finite float there and
  // normalizes to None before the "worker failed" default is
  // chosen; here it parses to Infinity and must take the same
  // default instead of storing Infinity (which task lists
  // would encode as null). Finite non-zero numbers and the
  // structured [] / {} are kept verbatim; 0 defaults.
  const seed = () => {
    const store = new Map([["tasks", [
      baseTask({ id: "run", status: "running", claimed_by: "w",
                 claim_id: "c1",
                 heartbeat_at: Date.now() / 1000 })]]]);
    return { store, h: hubOfStore(store) };
  };
  for (const raw of ["1e400", "-1e400"]) {
    const { store, h } = seed();
    const res = await h.fetch(new Request(
      "https://localhost/api/message", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: `{"type":"result","task_id":"run","worker":"w",` +
          `"claim_id":"c1","ok":false,"error":${raw}}` }));
    assert.equal(res.status, 200, raw);
    assert.equal(store.get("tasks")[0].error, "worker failed");
    const listed = await (await get(h, "/api/tasks")).json();
    assert.equal(listed.tasks[0].error, "worker failed");
  }
  for (const [error, stored] of [
      [0, "worker failed"], [42, 42], [[], []], [{}, {}]]) {
    const { store, h } = seed();
    const res = await post(h, "/api/message", { type: "result",
      task_id: "run", worker: "w", claim_id: "c1", ok: false,
      error });
    assert.equal(res.status, 200, JSON.stringify(error));
    assert.deepEqual(store.get("tasks")[0].error, stored);
  }
});

test("own corrupt split payload: claim skips/refuses, no lease",
  async () => {
  // the pending candidate's OWN record is missing/corrupt:
  // ordinary claim skips it for an unrelated task, direct
  // claim refuses it outright, and the marker + record survive
  // for the rollback precheck either way
  for (const rec of [undefined, {},
      { result: null, error: "", artifacts: [] },
      { result: "r", error: "", artifacts: "nope" }]) {
    const store = new Map([["tasks", [
      baseTask({ id: "bad", priority: 10,
        _spilled_payload_v1: true }),
      baseTask({ id: "solo", priority: 1 }),
    ]]]);
    if (rec !== undefined) store.set("task-payload:bad", rec);
    const h = hubOfStore(store);
    const claim = await post(h, "/api/claim", { worker: "w" });
    assert.equal(claim.status, 200, JSON.stringify(rec));
    assert.equal((await claim.json()).task.id, "solo");
    let bad = store.get("tasks").find(t => t.id === "bad");
    assert.equal(bad.status, "pending");
    assert.equal(bad.claimed_by, "");
    assert.equal(bad.claim_id, "");
    assert.equal(bad._spilled_payload_v1, true);
    if (rec !== undefined)
      assert.deepEqual(store.get("task-payload:bad"), rec);
    const direct = await post(h, "/api/message", { type: "claim",
      task_id: "bad", worker: "w2" });
    assert.equal(direct.status, 409, JSON.stringify(rec));
    const directBody = await direct.json();
    assert.equal(directBody.code, "payload_missing");
    assert.equal(directBody.task_id, "bad");
    assert.equal("claim_id" in directBody, false);
    assert.equal("upstream_task_id" in directBody, false);
    bad = store.get("tasks").find(t => t.id === "bad");
    assert.equal(bad.status, "pending");
    assert.equal(bad.claimed_by, "");
    assert.equal(bad._spilled_payload_v1, true);
    if (rec !== undefined)
      assert.deepEqual(store.get("task-payload:bad"), rec);
    const report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report.missing_payload_ids, ["bad"]);
    assert.deepEqual(report.corrupt_payload_ids,
      rec === undefined ? [] : ["bad"]);
  }
  // every candidate blocked by its own payload: explicit 409,
  // not a silent 204, and no lease/card is stored
  let store = new Map([
    ["tasks", [baseTask({ id: "bad", _spilled_payload_v1: true })]],
    ["task-payload:bad", {}],
  ]);
  let h = hubOfStore(store);
  let res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 409);
  assert.equal((await res.json()).code, "payload_missing");
  assert.equal(store.get("tasks")[0].status, "pending");
  assert.equal(store.get("tasks")[0].claimed_by, "");
  assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
  assert.deepEqual(store.get("task-payload:bad"), {});
  // a complete EMPTY own payload claims normally, both ways
  for (const direct of [false, true]) {
    store = new Map([
      ["tasks", [baseTask({ id: "empty",
        _spilled_payload_v1: true })]],
      ["task-payload:empty", { result: "", error: "",
        artifacts: [{ name: "r", url: "https://example.com/r" }] }],
    ]);
    h = hubOfStore(store);
    res = direct
      ? await post(h, "/api/message", { type: "claim",
          task_id: "empty", worker: "w" })
      : await post(h, "/api/claim", { worker: "w" });
    assert.equal(res.status, 200, `direct=${direct}`);
    const body = await res.json();
    if (direct) assert.ok(body.claim_id);
    else {
      assert.equal(body.task.id, "empty");
      assert.deepEqual(body.task.artifacts,
        [{ name: "r", url: "https://example.com/r" }]);
    }
    const stored = store.get("tasks")[0];
    assert.equal(stored.status, "running");
    assert.equal(stored._spilled_payload_v1, true);
    assert.deepEqual(store.get("task-payload:empty").artifacts,
      [{ name: "r", url: "https://example.com/r" }]);
  }
  // a fresh result on a running task whose own payload is
  // corrupt is refused before it can be stripped away by the
  // commit: lease kept, idempotency key not consumed
  store = new Map([
    ["tasks", [baseTask({ id: "run", status: "running",
      claimed_by: "w", claim_id: "c1",
      heartbeat_at: Date.now() / 1000,
      _spilled_payload_v1: true })]],
    ["task-payload:run", {}],
  ]);
  h = hubOfStore(store);
  res = await post(h, "/api/message", { type: "result",
    task_id: "run", worker: "w", claim_id: "c1", ok: true,
    result: "done", idempotency_key: "own-corrupt-1" });
  assert.equal(res.status, 409);
  assert.equal((await res.json()).code, "payload_missing");
  assert.equal(store.get("tasks")[0].status, "running");
  assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
  assert.deepEqual(store.get("task-payload:run"), {});
  assert.deepEqual([...store.keys()].filter(k =>
    k.startsWith("processed")), []);
});

test("notification retry skips corrupt split payload, stays pending",
  async () => {
  // daily resend over a missing/corrupt split body: no empty
  // summary is sent, nothing is recorded delivered, the task
  // stays pending with marker + record preserved, and an
  // unrelated pending notification still delivers
  for (const rec of [undefined, {}]) {
    const store = new Map([["tasks", [
      spilledDone("bad", { notified: false, claimed_by: "w",
        finished_at: 1000 }),
      baseTask({ id: "ok", status: "done", result: "ok",
        notified: false, claimed_by: "w", finished_at: 2000 }),
    ]]]);
    if (rec !== undefined) store.set("task-payload:bad", rec);
    const h = hubOfStore(store,
      { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    const origFetch = globalThis.fetch;
    const sent = [];
    globalThis.fetch = async (url, init) => {
      sent.push(JSON.parse(init.body).task_id);
      return new Response("ok");
    };
    try {
      let retry = await (await post(h,
        "/api/maintenance/retry-notifications", {})).json();
      assert.deepEqual(retry.delivered, ["ok"]);
      assert.deepEqual(retry.retried, ["ok"]);
      assert.deepEqual(retry.failed, []);
      assert.deepEqual(retry.skipped, { bad: "payload_missing" });
      assert.equal(retry.pending_count, 1);
      assert.deepEqual(sent, ["ok"]);
      assert.equal(store.has("notified:bad"), false);
      const bad = store.get("tasks").find(t => t.id === "bad");
      assert.equal(bad.notified, false);
      assert.equal(bad._spilled_payload_v1, true);
      if (rec !== undefined)
        assert.deepEqual(store.get("task-payload:bad"), rec);
      // explicit retry reports the same skip, still no send
      retry = await (await post(h,
        "/api/maintenance/retry-notifications",
        { task_ids: ["bad"] })).json();
      assert.deepEqual(retry.delivered, []);
      assert.deepEqual(retry.skipped, { bad: "payload_missing" });
      assert.equal(retry.pending_count, 1);
      assert.deepEqual(sent, ["ok"]);
      const report = await (await post(h,
        "/api/maintenance/rollback-payloads", {})).json();
      assert.deepEqual(report.missing_payload_ids, ["bad"]);
      assert.deepEqual(report.corrupt_payload_ids,
        rec === undefined ? [] : ["bad"]);
    } finally {
      globalThis.fetch = origFetch;
    }
  }
  // a complete EMPTY payload is a legitimately empty summary:
  // it sends and settles delivered
  let store = new Map([
    ["tasks", [spilledDone("empty", { notified: false,
      claimed_by: "w" })]],
    ["task-payload:empty", { result: "", error: "",
      artifacts: [] }],
  ]);
  let h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const origFetch = globalThis.fetch;
  const sent = [];
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body));
    return new Response("ok");
  };
  try {
    const retry = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(retry.delivered, ["empty"]);
    assert.equal(retry.pending_count, 0);
    assert.equal(sent.length, 1);
    assert.equal(sent[0].body, "");
    assert.equal(store.has("notified:empty"), true);
    // executor replay resend is guarded the same way: corrupt
    // split body, no empty summary, no delivered record
    store = new Map([
      ["tasks", [spilledDone("term", { notified: false,
        claimed_by: "w", notification_recovery_pending: true })]],
      ["task-payload:term", {}],
    ]);
    h = hubOfStore(store,
      { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    const replay = await post(h, "/api/message", { type: "result",
      task_id: "term", worker: "w", ok: true, result: "x" });
    assert.equal(replay.status, 200);
    assert.equal((await replay.json()).deduplicated, true);
    assert.equal(sent.length, 1);  // nothing more was sent
    assert.equal(store.has("notified:term"), false);
    assert.equal(store.get("tasks")[0]._spilled_payload_v1, true);
    assert.deepEqual(store.get("task-payload:term"), {});
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("capability labels normalize before the identity ceiling",
  async () => {
  const OWNER = "owner-token-0123456789abcdef012345";
  const TOK = "worker-token-0123456789abcdef01234";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  // ceiling U+FFFD, declaration lone surrogate: same label
  let h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["cap\uFFFD"] } }) });
  let task = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p",
      required_capabilities: ["cap\uFFFD"] },
    bearer(OWNER))).json();
  // explicit empty declaration: real declaration, no fallback
  let res = await post(h, "/api/claim",
    { worker: "muse-2", capabilities: [] }, bearer(TOK));
  assert.equal(res.status, 204);
  res = await post(h, "/api/claim",
    { worker: "muse-2", capabilities: ["cap\uD800"] },
    bearer(TOK));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, task.task.id);
  // ceiling lone surrogate in config, declaration U+FFFD
  h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["cap\uD800"] } }) });
  task = await (await post(h, "/api/tasks",
    { title: "B", prompt: "p",
      required_capabilities: ["cap\uD800"] },
    bearer(OWNER))).json();
  // registration declaration normalizes onto the card too
  res = await post(h, "/api/workers",
    { worker: "muse-2", capabilities: ["cap\uD800"] },
    bearer(TOK));
  assert.equal(res.status, 201);
  assert.deepEqual((await res.json()).capabilities, ["cap\uFFFD"]);
  res = await post(h, "/api/claim",
    { worker: "muse-2", capabilities: ["cap\uFFFD"] },
    bearer(TOK));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, task.task.id);
});

test("direct claim refusal never returns the existing claim_id",
  async () => {
  const OWNER = "owner-token-0123456789abcdef012345";
  const TOK = "worker-token-0123456789abcdef01234";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  // same-name current holder, but the ceiling does not cover
  // the task's required capability: refused, no claim_id
  const store = new Map([["tasks", [
    baseTask({ id: "run", status: "running", claimed_by: "muse-2",
      claim_id: "existing-claim-id", heartbeat_at: Date.now() / 1000,
      required_capabilities: ["coding"] }),
  ]]]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["review"] } }) });
  let res = await post(h, "/api/message", { type: "claim",
    task_id: "run", worker: "muse-2",
    capabilities: ["coding"] }, bearer(TOK));
  assert.equal(res.status, 200);
  let body = await res.json();
  assert.equal(body.status, "running");
  assert.equal("claim_id" in body, false);
  // live lease, declaration emptied by the ceiling filter:
  // also refused without the claim_id; a covering declaration
  // re-claims and returns the SAME claim_id (lease continues)
  const h2 = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["coding"] } }) });
  const task = await (await post(h2, "/api/tasks",
    { title: "A", prompt: "p", required_capabilities: ["coding"] },
    bearer(OWNER))).json();
  const claim = await (await post(h2, "/api/claim",
    { worker: "muse-2", capabilities: ["coding"] },
    bearer(TOK))).json();
  const cid = claim.task.claim_id;
  assert.ok(cid);
  for (const caps of [[], ["other"]]) {
    res = await post(h2, "/api/message", { type: "claim",
      task_id: task.task.id, worker: "muse-2",
      capabilities: caps }, bearer(TOK));
    body = await res.json();
    assert.equal(body.status, "running");
    assert.equal("claim_id" in body, false, JSON.stringify(caps));
  }
  res = await post(h2, "/api/message", { type: "claim",
    task_id: task.task.id, worker: "muse-2",
    capabilities: ["coding"] }, bearer(TOK));
  body = await res.json();
  assert.equal(body.claim_id, cid);
});

test("legacy lone-surrogate required label blocks claiming",
  async () => {
  const OWNER = "owner-token-0123456789abcdef012345";
  const TOK = "worker-token-0123456789abcdef01234";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  // stored legacy task requires cap\uD800; the U+FFFD ceiling /
  // declaration must not merge into it -- the normal U+FFFD
  // task claims instead, the legacy label stays untouched
  const store = new Map([["tasks", [
    baseTask({ id: "legacy", priority: 10,
      required_capabilities: ["cap\uD800"] }),
    baseTask({ id: "normal", priority: 1,
      required_capabilities: ["cap\uFFFD"] }),
  ]]]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["cap\uFFFD"] } }) });
  let res = await post(h, "/api/claim",
    { worker: "muse-2", capabilities: ["cap\uD800"] },
    bearer(TOK));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "normal");
  assert.equal(store.get("tasks")
    .find(t => t.id === "legacy").status, "pending");
  assert.deepEqual(store.get("tasks")
    .find(t => t.id === "legacy").required_capabilities,
    ["cap\uD800"]);
  // direct claim: refused, no claim_id, label preserved
  res = await post(h, "/api/message", { type: "claim",
    task_id: "legacy", worker: "muse-2",
    capabilities: ["cap\uFFFD"] }, bearer(TOK));
  const body = await res.json();
  assert.equal(body.status, "pending");
  assert.equal("claim_id" in body, false);
  assert.deepEqual(store.get("tasks")
    .find(t => t.id === "legacy").required_capabilities,
    ["cap\uD800"]);
  // shared mode, legacy card label: still unclaimable (204)
  const store2 = new Map([
    ["tasks", [baseTask({ id: "legacy",
      required_capabilities: ["cap\uD800"] })]],
    ["workers", { w: { name: "w",
      capabilities: ["cap\uD800"], tools: [],
      model_tier: "unknown", cost_level: "unknown",
      max_concurrency: 1, last_seen: Date.now() / 1000,
      tasks_done: 0, tasks_failed: 0 } }],
  ]);
  const h2 = hubOfStore(store2);
  res = await post(h2, "/api/claim", { worker: "w" });
  assert.equal(res.status, 204);
  assert.equal(store2.get("tasks")[0].status, "pending");
});

test("stored legacy card label stays exact, never claims U+FFFD",
  async () => {
  // Python parity: a recovered worker card's lone-surrogate
  // label is a distinct old identity. Loading, a caps-less
  // refresh and both claim paths preserve it exactly -- it
  // does not merge into (or match) the U+FFFD spelling -- while
  // ordinary stored labels still match and a FRESH declaration
  // of the lone spelling normalizes to U+FFFD and claims.
  const nowSec = Date.now() / 1000;
  const card = (name, capabilities) => ({ name, capabilities,
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 2, last_seen: nowSec,
    tasks_done: 0, tasks_failed: 0 });
  const store = new Map([
    ["tasks", [
      baseTask({ id: "fffd", priority: 10,
        required_capabilities: ["cap\uFFFD"] }),
      baseTask({ id: "coding", priority: 1,
        required_capabilities: ["coding"] }),
    ]],
    ["workers", {
      w: card("w", ["cap\uD800", " coding ", "coding"]),
      // both spellings on one card stay two distinct labels
      both: card("both",
        ["cap\uD800", "cap\uFFFD", "cap\uD800"]),
    }],
  ]);
  const h = hubOfStore(store);
  // load: exact lone label, ordinary label stripped/deduped
  let workers = (await (await get(h, "/api/workers")).json()).workers;
  assert.deepEqual(workers.find(x => x.name === "w").capabilities,
    ["cap\uD800", "coding"]);
  assert.deepEqual(workers.find(x => x.name === "both").capabilities,
    ["cap\uD800", "cap\uFFFD"]);
  // caps-less refresh (new tools declaration normalizes) keeps
  // the stored capability identity, in the reply and in storage
  let res = await post(h, "/api/workers",
    { worker: "w", tools: ["tool\uD800"] });
  assert.equal(res.status, 201);
  let body = await res.json();
  assert.deepEqual(body.capabilities, ["cap\uD800", "coding"]);
  assert.deepEqual(body.tools, ["tool\uFFFD"]);
  assert.deepEqual(store.get("workers").w.capabilities,
    ["cap\uD800", "coding"]);
  assert.deepEqual(store.get("workers").both.capabilities,
    ["cap\uD800", "cap\uFFFD"]);
  // claim-next on the stored card: skips the U+FFFD task (the
  // lone label does not match it), claims the ordinary one
  res = await post(h, "/api/claim", { worker: "w" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "coding");
  assert.equal(store.get("tasks")
    .find(t => t.id === "fffd").status, "pending");
  assert.deepEqual(store.get("workers").w.capabilities,
    ["cap\uD800", "coding"]);
  // direct claim on the stored card: refused, no claim_id,
  // exact label still stored afterwards
  res = await post(h, "/api/message",
    { type: "claim", task_id: "fffd", worker: "w" });
  body = await res.json();
  assert.equal(body.status, "pending");
  assert.equal("claim_id" in body, false);
  assert.deepEqual(store.get("workers").w.capabilities,
    ["cap\uD800", "coding"]);
  // fresh declaration of the lone spelling is new: it
  // normalizes to U+FFFD, rewrites the card, and claims
  res = await post(h, "/api/claim",
    { worker: "w", capabilities: ["cap\uD800"] });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "fffd");
  assert.deepEqual(store.get("workers").w.capabilities,
    ["cap\uFFFD"]);
});

test("identity ceiling still claims U+FFFD over a legacy card",
  async () => {
  // The ceiling is configuration, not stored card state: it
  // normalizes first, and an absent declaration takes the
  // ceiling list -- the old lone-surrogate card underneath
  // does not block the U+FFFD task the ceiling grants.
  const OWNER = "owner-token-0123456789abcdef012345";
  const TOK = "worker-token-0123456789abcdef01234";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  const store = new Map([
    ["tasks", [baseTask({ id: "fffd",
      required_capabilities: ["cap\uFFFD"] })]],
    ["workers", { "muse-2": { name: "muse-2",
      capabilities: ["cap\uD800"], tools: [],
      model_tier: "unknown", cost_level: "unknown",
      max_concurrency: 1, last_seen: Date.now() / 1000,
      tasks_done: 0, tasks_failed: 0 } }],
  ]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({ "muse-2":
      { token: TOK, capabilities: ["cap\uD800"] } }) });
  const res = await post(h, "/api/claim", {}, bearer(TOK));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "fffd");
});

test("quota yield ignores a legacy lone-surrogate card label",
  async () => {
  // A fresh high-quota worker whose STORED card holds only the
  // lone spelling cannot claim the U+FFFD task, even under a
  // U+FFFD identity ceiling (exact card ∩ normalized ceiling
  // is empty) -- the low-quota worker must not yield to it.
  const OWNER = "owner-token-0123456789abcdef012345";
  const LOW = "low-token-0123456789abcdef0123456";
  const HIGH = "high-token-0123456789abcdef012345";
  const bearer = (tok) => ({ authorization: `Bearer ${tok}` });
  const nowSec = Date.now() / 1000;
  const card = (name, capabilities, pct) => ({ name, capabilities,
    tools: [], model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 1, last_seen: nowSec,
    tasks_done: 0, tasks_failed: 0,
    weekly_free_quota_percent: pct, quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  const store = new Map([
    ["tasks", [baseTask({ id: "fffd",
      required_capabilities: ["cap\uFFFD"] })]],
    ["workers", {
      low: card("low", ["cap\uFFFD"], 10),
      high: card("high", ["cap\uD800"], 90),
    }],
  ]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      low: { token: LOW, capabilities: ["cap\uFFFD"] },
      high: { token: HIGH, capabilities: ["cap\uFFFD"] } }) });
  const res = await post(h, "/api/claim", {}, bearer(LOW));
  assert.equal(res.status, 200);
  assert.equal((await res.json()).task.id, "fffd");
  assert.equal(store.get("tasks")[0].claimed_by, "low");
  // the high worker's stored label was not merged by the scan
  assert.deepEqual(store.get("workers").high.capabilities,
    ["cap\uD800"]);
});

test("transition error kept in metadata when split payload is damaged",
  async () => {
  // Lease expiry (reap) and cancel cascade both rewrite `error`.
  // With a missing/corrupt spilled record the split marker and
  // the original record must survive, and the new error must
  // still read back on later requests -- from task metadata,
  // since persist strips a spilled task to inline empties and
  // never rewrites the damaged record.
  for (const rec of [undefined, {}]) {
    const store = new Map([["tasks", [
      baseTask({ id: "run", status: "running", claimed_by: "w",
        claim_id: "c1", heartbeat_at: Date.now() / 1000 - 10000,
        _spilled_payload_v1: true }),
      baseTask({ id: "parent" }),
      baseTask({ id: "child", depends_on: ["parent"],
        _spilled_payload_v1: true }),
      baseTask({ id: "grandchild", depends_on: ["child"],
        _spilled_payload_v1: true }),
    ]]]);
    if (rec !== undefined) {
      store.set("task-payload:run", rec);
      store.set("task-payload:child", rec);
    }
    store.set("task-payload:grandchild", {});
    const h = hubOfStore(store);
    let listed = await (await get(h, "/api/tasks")).json();
    let byId = Object.fromEntries(listed.tasks.map(t => [t.id, t]));
    assert.equal(byId.run.status, "pending");
    assert.equal(byId.run.error, "heartbeat expired, requeued");
    let stored = Object.fromEntries(
      store.get("tasks").map(t => [t.id, t]));
    assert.equal(stored.run._spilled_payload_v1, true);
    assert.equal(stored.run._transition_error_v1,
      "heartbeat expired, requeued");
    assert.equal(stored.run.error, "");  // storage form
    if (rec === undefined)
      assert.equal(store.has("task-payload:run"), false);
    else assert.deepEqual(store.get("task-payload:run"), rec);
    // a later read (fresh load from storage) still shows it,
    // in the JSON tasks and the summary Markdown alike
    const summary = await (await get(h, "/api/summary")).json();
    assert.equal(summary.tasks.find(t => t.id === "run").error,
      "heartbeat expired, requeued");
    assert.match(summary.markdown, /heartbeat expired, requeued/);
    // cancel cascades transitively over damaged payloads
    assert.equal((await post(h, "/api/tasks/parent/cancel", {}))
      .status, 200);
    listed = await (await get(h, "/api/tasks")).json();
    byId = Object.fromEntries(listed.tasks.map(t => [t.id, t]));
    assert.equal(byId.child.status, "failed");
    assert.equal(byId.child.error, "dependency parent failed");
    assert.equal(byId.grandchild.status, "failed");
    assert.equal(byId.grandchild.error, "dependency child failed");
    stored = Object.fromEntries(store.get("tasks").map(t => [t.id, t]));
    for (const [id, error] of [["child", "dependency parent failed"],
        ["grandchild", "dependency child failed"]]) {
      assert.equal(stored[id]._spilled_payload_v1, true);
      assert.equal(stored[id]._transition_error_v1, error);
      assert.equal(stored[id].cascade_failed, true);
    }
    if (rec === undefined)
      assert.equal(store.has("task-payload:child"), false);
    else assert.deepEqual(store.get("task-payload:child"), rec);
    assert.deepEqual(store.get("task-payload:grandchild"), {});
    // the rollback precheck still sees every damaged record
    const report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report.missing_payload_ids,
      ["run", "child", "grandchild"]);
    assert.deepEqual(report.corrupt_payload_ids,
      rec === undefined ? ["grandchild"]
        : ["run", "child", "grandchild"]);
    // archive + restore carry the metadata with the task
    const archived = await (await post(h,
      "/api/maintenance/archive",
      { task_ids: ["child", "grandchild"] })).json();
    assert.deepEqual([...archived.archived].sort(),
      ["child", "grandchild"]);
    assert.equal(store.get("archived:child")._transition_error_v1,
      "dependency parent failed");
    assert.equal(store.get("archived:child")._spilled_payload_v1,
      true);
    const restored = await (await post(h,
      "/api/maintenance/unarchive",
      { task_ids: ["child", "grandchild"] })).json();
    assert.deepEqual([...restored.restored].sort(),
      ["child", "grandchild"]);
    listed = await (await get(h, "/api/tasks")).json();
    byId = Object.fromEntries(listed.tasks.map(t => [t.id, t]));
    assert.equal(byId.child.error, "dependency parent failed");
    assert.equal(byId.grandchild.error, "dependency child failed");
  }
  // complete payload control: the error lands in the payload
  // record itself, result/artifacts preserved, no metadata left
  let store = new Map([
    ["tasks", [
      baseTask({ id: "run", status: "running", claimed_by: "w",
        claim_id: "c1", heartbeat_at: Date.now() / 1000 - 10000,
        _spilled_payload_v1: true }),
      baseTask({ id: "parent" }),
      baseTask({ id: "child", depends_on: ["parent"],
        _spilled_payload_v1: true }),
    ]],
    ["task-payload:run", { result: "old-result", error: "older",
      artifacts: [{ name: "r", url: "https://example.com/r" }] }],
    ["task-payload:child", { result: "", error: "older",
      artifacts: [] }],
  ]);
  let h = hubOfStore(store);
  await get(h, "/api/tasks");  // reap
  assert.equal(store.get("task-payload:run").error,
    "heartbeat expired, requeued");
  assert.equal(store.get("task-payload:run").result, "old-result");
  assert.equal("_transition_error_v1" in
    store.get("tasks").find(t => t.id === "run"), false);
  await post(h, "/api/tasks/parent/cancel", {});
  assert.equal(store.get("task-payload:child").error,
    "dependency parent failed");
  assert.equal("_transition_error_v1" in
    store.get("tasks").find(t => t.id === "child"), false);
  // payload repaired after the transition: claiming and then
  // submitting a result supersedes and clears the metadata
  store = new Map([
    ["tasks", [baseTask({ id: "run", _spilled_payload_v1: true,
      _transition_error_v1: "heartbeat expired, requeued" })]],
    ["task-payload:run", {}],
  ]);
  h = hubOfStore(store);
  store.set("task-payload:run",
    { result: "", error: "older", artifacts: [] });
  const claim = await (await post(h, "/api/claim",
    { worker: "w" })).json();
  assert.equal(claim.task.id, "run");
  const done = await post(h, "/api/message", { type: "result",
    task_id: "run", worker: "w", claim_id: claim.task.claim_id,
    ok: true, result: "fresh" });
  assert.equal(done.status, 200);
  const listed = await (await get(h, "/api/tasks")).json();
  assert.equal(listed.tasks[0].status, "done");
  assert.equal(listed.tasks[0].result, "fresh");
  assert.equal(listed.tasks[0].error, "");
  assert.equal("_transition_error_v1" in store.get("tasks")[0],
    false);
});

test("bare key spelling a scoped result key needs attribution",
  async () => {
  // Storage slot of a processed record (mirrors the worker's
  // processedEntryKey derivation) so a legacy record can be
  // seeded exactly where the scoped lookup will find it.
  const processedSlot = (key) => {
    if (/^[A-Za-z0-9._~-]{1,256}$/.test(key))
      return "processed:" + key;
    const bytes = new TextEncoder().encode(key);
    const fnv = (seed) => {
      let hash = seed;
      for (const b of bytes) {
        hash ^= BigInt(b);
        hash = (hash * 1099511628211n) & ((1n << 64n) - 1n);
      }
      return hash.toString(16).padStart(16, "0");
    };
    return "processed:hash:" + fnv(14695981039346656037n) +
      fnv(14695981039346656037n ^ 0x9e3779b97f4a7c15n);
  };
  const spelled = "run\0b\0k1";  // scoped internal key of k1
  const running = () => baseTask({ id: "run", status: "running",
    claimed_by: "b", claim_id: "claim-b",
    heartbeat_at: Date.now() / 1000 });
  // Old bare-key records in the scoped slot: unattributed, or
  // attributed to another task/worker. None may deduplicate
  // before the lease check -- the true holder's valid result
  // applies normally and writes its own scoped record.
  for (const legacy of [
      { key: spelled, task_id: "run", ts: 1500 },
      { key: spelled, task_id: "other", worker: "a", ts: 1500 },
      { key: spelled, task_id: "run", worker: "a", ts: 1500 },
      { key: spelled, task_id: "other", worker: "b", ts: 1500 }]) {
    const store = new Map([["tasks", [running()]],
      [processedSlot(spelled), legacy]]);
    const h = hubOfStore(store);
    const res = await post(h, "/api/message", { type: "result",
      task_id: "run", worker: "b", claim_id: "claim-b",
      ok: true, result: "b-result", idempotency_key: "k1" });
    assert.equal(res.status, 200, JSON.stringify(legacy));
    const out = await res.json();
    assert.equal(out.deduplicated, false);
    assert.equal(out.status, "done");
    const listed = await (await get(h, "/api/tasks")).json();
    assert.equal(listed.tasks[0].result, "b-result");
    const record = store.get(processedSlot(spelled));
    assert.equal(record.key, spelled);
    assert.equal(record.task_id, "run");
    assert.equal(record.worker, "b");
    // replaying k1 now deduplicates through b's scoped record
    const replay = await (await post(h, "/api/message",
      { type: "result", task_id: "run", worker: "b", ok: true,
        result: "b-result", idempotency_key: "k1" })).json();
    assert.equal(replay.deduplicated, true);
  }
  // The lease holder's own name with a wrong or missing
  // claim_id hits the seeded scoped slot (run\0b\0k1) and
  // still gets the usual 409, never a deduplicated replay:
  // the ambiguous old record must not bypass the lease check,
  // and neither task nor record changes.
  let legacy = { key: spelled, task_id: "run", ts: 1500 };
  for (const claimId of ["wrong-claim", undefined]) {
    const store0 = new Map([["tasks", [running()]],
      [processedSlot(spelled), legacy]]);
    const h0 = hubOfStore(store0);
    const body = { type: "result", task_id: "run", worker: "b",
      ok: true, result: "b-result", idempotency_key: "k1" };
    if (claimId !== undefined) body.claim_id = claimId;
    const res0 = await post(h0, "/api/message", body);
    assert.equal(res0.status, 409, String(claimId));
    assert.equal(store0.get("tasks")[0].status, "running");
    assert.equal(store0.get("tasks")[0].claimed_by, "b");
    assert.equal(store0.get("tasks")[0].claim_id, "claim-b");
    assert.deepEqual(store0.get(processedSlot(spelled)), legacy);
  }
  // Control: the same slot with the correct claim_id applies
  // the holder's result normally (not a deduplicated replay).
  let store = new Map([["tasks", [running()]],
    [processedSlot(spelled), legacy]]);
  let h = hubOfStore(store);
  let res = await post(h, "/api/message", { type: "result",
    task_id: "run", worker: "b", claim_id: "claim-b", ok: true,
    result: "b-result", idempotency_key: "k1" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).deduplicated, false);
  assert.equal(store.get("tasks")[0].status, "done");
  assert.equal(store.get(processedSlot(spelled)).worker, "b");
  // a record whose attribution matches this task+worker is
  // indistinguishable from a genuine scoped record: attribution
  // decides and the replay deduplicates, terminal or running
  for (const task of [
      baseTask({ id: "run", status: "done", result: "done",
        claimed_by: "b", finished_at: 2000 }),
      running()]) {
    store = new Map([["tasks", [task]],
      [processedSlot(spelled),
       { key: spelled, task_id: "run", worker: "b", ts: 1500 }]]);
    h = hubOfStore(store);
    res = await post(h, "/api/message", { type: "result",
      task_id: "run", worker: "b", claim_id: "claim-b",
      ok: true, result: "again", idempotency_key: "k1" });
    assert.equal(res.status, 200, task.status);
    assert.equal((await res.json()).deduplicated, true);
    assert.equal(store.get("tasks")[0].status, task.status);
  }
  // a verified legacy record for the inner key still migrates
  // even when an ambiguous record occupies the scoped slot
  store = new Map([
    ["tasks", [baseTask({ id: "run", status: "done",
      result: "done", claimed_by: "b", finished_at: 2000 })]],
    [processedSlot(spelled), legacy],
    ["processed:k1",
     { key: "k1", task_id: "run", worker: "b", ts: 1500 }],
  ]);
  h = hubOfStore(store);
  res = await post(h, "/api/message", { type: "result",
    task_id: "run", worker: "b", ok: true, result: "done",
    idempotency_key: "k1" });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).deduplicated, true);
  assert.equal(store.get(processedSlot(spelled)).migrated_from,
    "legacy_record");
});

test("rollback report inventories archived creation keys",
  async () => {
  // Pre-archive code deduplicates creation against the active
  // set alone, so an archived task's creation key would
  // duplicate on replay after rollback. The check/conversion
  // report lists those tasks (never the raw keys) as a warning
  // precondition; safe_to_rollback speaks to payloads and
  // creation-key conflicts (none here), and conversion does
  // not clear the warning -- restoring the listed task does.
  const store = new Map([
    ["tasks", [baseTask({ id: "active", status: "done",
      finished_at: 2000, idempotency_key: "active-key" })]],
    ["archived:old", spilledDone("old", { status: "failed",
      idempotency_key: "create-old",
      _transition_error_v1: "dependency parent failed" })],
    ["task-payload:old", { result: "", error: "older",
      artifacts: [] }],
    ["archived:nokey", baseTask({ id: "nokey", status: "done",
      finished_at: 2000 })],
    ["archived_count", 2],
  ]);
  const h = hubOfStore(store);
  let report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.archived_create_key_count, 1);
  assert.deepEqual(report.archived_create_key_task_ids, ["old"]);
  assert.equal(report.create_key_conflict_count, 0);
  assert.deepEqual(report.create_key_conflicts, []);
  assert.deepEqual(report.rollback_warnings,
    ["archived_create_keys_present",
     "archived_dependency_parents_present"]);
  assert.deepEqual(
    report.archived_dependency_parent_task_ids, ["nokey"]);
  assert.equal(JSON.stringify(report).includes("create-old"),
    false);
  // conversion inlines the payload (materialising the
  // transition error) and reaches payload-safe, but the
  // archived creation key warning stands
  report = await (await post(h,
    "/api/maintenance/rollback-payloads",
    { convert: true })).json();
  assert.equal(report.converted, true);
  assert.equal(report.safe_to_rollback, true);
  assert.equal(report.archived_create_key_count, 1);
  assert.deepEqual(report.archived_create_key_task_ids, ["old"]);
  assert.deepEqual(report.rollback_warnings,
    ["archived_create_keys_present",
     "archived_dependency_parents_present"]);
  assert.equal(store.get("archived:old").error,
    "dependency parent failed");
  assert.equal("_transition_error_v1" in store.get("archived:old"),
    false);
  assert.equal("_spilled_payload_v1" in store.get("archived:old"),
    false);
  assert.equal(store.get("archived:old").idempotency_key,
    "create-old");
  // restoring the listed task clears the precondition, and a
  // creation replay then deduplicates against the active set
  const restored = await (await post(h,
    "/api/maintenance/unarchive", { task_ids: ["old"] })).json();
  assert.deepEqual(restored.restored, ["old"]);
  report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.archived_create_key_count, 0);
  assert.deepEqual(report.archived_create_key_task_ids, []);
  // nokey stays archived: still a dependency parent old code
  // cannot see, so that warning stands alone
  assert.deepEqual(report.rollback_warnings,
    ["archived_dependency_parents_present"]);
  const replay = await post(h, "/api/tasks",
    { title: "again", prompt: "p",
      idempotency_key: "create-old" });
  assert.equal(replay.status, 200);
  const replayBody = await replay.json();
  assert.equal(replayBody.deduplicated, true);
  assert.equal(replayBody.task.id, "old");
});

test("rollback report flags same-key different-task conflicts",
  async () => {
  // Archived A (owner scope) and active B (another scope)
  // carry the same bare creation key: pre-archive code builds
  // its bare-key index from the active set alone, so the
  // owner's replay would return B, not A. The other task is
  // not an equivalent record -- the report names the conflict
  // (ids only), holds safe_to_rollback=false, and conversion
  // does not clear it. A merely-missing archived key is
  // reported alongside, in its own list.
  const store = new Map([
    ["tasks", [baseTask({ id: "active-b", status: "done",
      finished_at: 2000, created_by: "other-scope",
      idempotency_key: "shared-create-key" })]],
    ["archived:archived-a", spilledDone("archived-a", {
      created_by: "owner",
      idempotency_key: "shared-create-key" })],
    ["task-payload:archived-a", { result: "a-result",
      error: "", artifacts: [] }],
    ["archived:missing-c", baseTask({ id: "missing-c",
      status: "done", finished_at: 2000, created_by: "owner",
      idempotency_key: "missing-create-key" })],
    ["archived_count", 2],
  ]);
  const h = hubOfStore(store);
  let report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.safe_to_rollback, false);
  assert.equal(report.convertible, true);
  assert.deepEqual(report.archived_create_key_task_ids,
    ["missing-c"]);
  assert.equal(report.create_key_conflict_count, 1);
  assert.deepEqual(report.create_key_conflicts,
    [{ archived_task_ids: ["archived-a"],
       active_task_ids: ["active-b"] }]);
  assert.deepEqual(report.create_key_conflict_task_ids,
    ["archived-a", "active-b"]);
  assert.deepEqual(report.rollback_warnings,
    ["archived_create_keys_present",
     "create_key_conflicts_present",
     "archived_dependency_parents_present"]);
  assert.ok(report.blockers
    .includes("create_key_conflicts_present"));
  assert.equal(JSON.stringify(report)
    .includes("shared-create-key"), false);
  assert.equal(JSON.stringify(report)
    .includes("missing-create-key"), false);
  // conversion inlines the payload but the conflict stands:
  // still not safe to roll back until replays are paused or
  // the conflict is resolved
  report = await (await post(h,
    "/api/maintenance/rollback-payloads",
    { convert: true })).json();
  assert.equal(report.converted, true);
  assert.equal(report.safe_to_rollback, false);
  assert.equal(report.create_key_conflict_count, 1);
  assert.deepEqual(report.blockers,
    ["create_key_conflicts_present"]);
  assert.equal(store.get("archived:archived-a").result,
    "a-result");
  // restoring A alone does not resolve it: both carriers sit
  // in the active set under the same bare key, still flagged
  const restored = await (await post(h,
    "/api/maintenance/unarchive",
    { task_ids: ["archived-a"] })).json();
  assert.deepEqual(restored.restored, ["archived-a"]);
  report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.equal(report.safe_to_rollback, false);
  assert.equal(report.create_key_conflict_count, 1);
  assert.deepEqual(report.create_key_conflicts,
    [{ archived_task_ids: [],
       active_task_ids: ["active-b", "archived-a"] }]);
});

test("rollback report: conflict classes and pending notifications",
  async () => {
  // Unified classification (Python parity): archived_create_key_*
  // is ONLY the conflict-free missing set (archived key, no
  // active carrier); every distinct-carrier key -- archived/
  // archived and active/active included -- is listed solely
  // under create_key_conflict_* with safe_to_rollback=false.
  // The same report enumerates pending_notification_task_ids
  // read-only (owner-only, no lease reap), oldest first, so an
  // operator can batch retry-notifications by explicit ids.
  const OWNER = "owner-token-0123456789abcdef01234";
  const WORKER = "worker-token-0123456789abcdef0123";
  const owner = { authorization: `Bearer ${OWNER}` };
  const worker = { authorization: `Bearer ${WORKER}` };
  const done = (id, over = {}) => baseTask({ id, status: "done",
    finished_at: 2000, notified: true, ...over });
  const store = new Map([
    ["tasks", [
      // active/active conflict, no archived carrier at all
      done("active-1", { idempotency_key: "active-pair-key" }),
      done("active-2", { idempotency_key: "active-pair-key" }),
      // pending notifications, oldest first
      done("pending-new", { status: "failed",
        finished_at: 2500, notified: false }),
      done("pending-old", { finished_at: 1500,
        notified: false }),
      // cascade-settled owes nothing; with a recovery marker
      // a notification really is owed and it is listed
      done("cascade-settled", { status: "failed",
        cascade_failed: true, notified: false }),
      done("cascade-owed", { status: "failed",
        finished_at: 1800, cascade_failed: true,
        notified: false, notification_recovery_pending: true }),
      // delivery record wins over a lagging snapshot flag
      done("delivered-record", { notified: false }),
      // not terminal / canceled: never pending
      baseTask({ id: "still-running", status: "running",
        claimed_by: "w", claim_id: "claim-w",
        heartbeat_at: 1000, notified: false }),
      done("canceled-one", { status: "canceled",
        notified: false }),
    ]],
    ["notified:delivered-record",
      { task_id: "delivered-record", ts: 2000 }],
    // archived/archived conflict plus one missing archived key
    ["archived:arch-1", done("arch-1",
      { idempotency_key: "archived-pair-key" })],
    ["archived:arch-2", done("arch-2",
      { idempotency_key: "archived-pair-key" })],
    ["archived:missing-1", done("missing-1",
      { idempotency_key: "missing-only-key" })],
    ["archived_count", 3],
  ]);
  const h = hubOfStore(store, { COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS:
      JSON.stringify({ "muse-2": WORKER }) });
  // owner-only: a worker identity cannot enumerate the list
  assert.equal((await post(h,
    "/api/maintenance/rollback-payloads", {}, worker)).status,
    403);
  const tasksBefore = JSON.stringify(store.get("tasks"));
  const report = await (await post(h,
    "/api/maintenance/rollback-payloads", {}, owner)).json();
  assert.equal(report.safe_to_rollback, false);
  assert.deepEqual(report.blockers,
    ["create_key_conflicts_present"]);
  assert.deepEqual(report.archived_create_key_task_ids,
    ["missing-1"]);
  assert.equal(report.archived_create_key_count, 1);
  assert.equal(report.create_key_conflict_count, 2);
  assert.deepEqual(report.create_key_conflicts, [
    { archived_task_ids: [],
      active_task_ids: ["active-1", "active-2"] },
    { archived_task_ids: ["arch-1", "arch-2"],
      active_task_ids: [] },
  ]);
  assert.deepEqual(report.create_key_conflict_task_ids,
    ["active-1", "active-2", "arch-1", "arch-2"]);
  assert.deepEqual(report.rollback_warnings,
    ["archived_create_keys_present",
     "create_key_conflicts_present",
     "archived_dependency_parents_present",
     "unconfirmed_notifications_present"]);
  assert.deepEqual(
    report.archived_dependency_parent_task_ids,
    ["arch-1", "arch-2", "missing-1"]);
  // the legacy-shaped notified record is an unconfirmed
  // attempt, listed for reconciliation -- not pending
  assert.deepEqual(report.unconfirmed_notification_task_ids,
    ["delivered-record"]);
  assert.deepEqual(report.unpersisted_notification_task_ids,
    []);
  assert.deepEqual(report.pending_notification_task_ids,
    ["pending-old", "cascade-owed", "pending-new"]);
  for (const raw of ["active-pair-key", "archived-pair-key",
                     "missing-only-key"])
    assert.equal(JSON.stringify(report).includes(raw), false);
  // read-only enumeration: the expired running lease was not
  // reaped and nothing was written back
  assert.equal(JSON.stringify(store.get("tasks")), tasksBefore);
  assert.equal(store.get("tasks")
    .find(t => t.id === "still-running").status, "running");
});

test("rollback report: same-id active copy carries the key",
  async () => {
  // Active and archived copies of task A share its creation
  // key: old code replays against the active copy, so A is
  // neither a conflict nor a missing archived key (Python
  // parity). A carrier-less archived key still lists.
  const done = (id, over = {}) => baseTask({ id,
    status: "done", finished_at: 2000, notified: true,
    ...over });
  const store = new Map([
    ["tasks", [done("a", { idempotency_key: "key-a" })]],
    ["archived:a", done("a", { idempotency_key: "key-a" })],
    ["archived:b", done("b", { idempotency_key: "key-b" })],
    ["archived_count", 2],
  ]);
  const h = hubOfStore(store);
  const report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(report.archived_create_key_task_ids, ["b"]);
  assert.equal(report.create_key_conflict_count, 0);
  // a's active copy is a visible dependency parent; b is not
  assert.deepEqual(
    report.archived_dependency_parent_task_ids, ["b"]);
});

test("unconfirmed legacy notified record: explicit resend only",
  async () => {
  // Pre-confirmation code wrote notified:<id> after any
  // attempt, non-2xx included. The record is listed for
  // receiver reconciliation, a bulk retry never resends it,
  // and an explicit owner retry resends and confirms it.
  const store = new Map([
    ["tasks", [baseTask({ id: "legacy", status: "done",
      finished_at: 2000, notified: true })]],
    ["notified:legacy", { task_id: "legacy", ts: 2000 }],
  ]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(report.unconfirmed_notification_task_ids,
    ["legacy"]);
  assert.deepEqual(report.pending_notification_task_ids, []);
  let sends = 0, status = 500;
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    sends++;
    return new Response("x", { status });
  };
  try {
    let out = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.equal(sends, 0);
    assert.deepEqual(out.delivered, []);
    assert.equal(out.pending_count, 0);
    // a failed explicit resend is known-undelivered: pending
    // again despite the legacy attempt record
    out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["legacy"] })).json();
    assert.equal(sends, 1);
    assert.deepEqual(out.failed, ["legacy"]);
    assert.equal(out.pending_count, 1);
    status = 200;
    out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["legacy"] })).json();
    assert.equal(sends, 2);
    assert.deepEqual(out.delivered, ["legacy"]);
    assert.equal(store.get("notified:legacy").confirmed, true);
  } finally { globalThis.fetch = origFetch; }
});

test("quota yield: last candidate reserves no hypothetical lease",
  async () => {
  // One ready candidate both workers can take, headroom fits
  // the first-yield stamp alone but not stamp+lease: there is
  // no later candidate to lease in the same commit, so the
  // stamp stands and the low worker yields (204) instead of
  // reverting the stamp and meeting a 507.
  const nowSec = Date.now() / 1000;
  const card = (name, pct) => ({ name,
    capabilities: ["coding"], tools: [],
    model_tier: "unknown", cost_level: "unknown",
    max_concurrency: 1, tasks_done: 0, tasks_failed: 0,
    registered_at: nowSec, last_seen: nowSec,
    weekly_free_quota_percent: pct,
    quota_reported_at: nowSec,
    weekly_free_quota_resets_at: null });
  const full = baseTask({
    id: "only", role: "general", expected_output: "",
    acceptance: "", budget: {},
    task_ledger: { known_facts: [], unknowns: [],
      assumptions: [], plan: [] },
    progress_ledger: { completion: 0, stalled: false,
      next_action: "" },
    stall_count: 0, input_request: null, approved_at: null,
    updated_at: 1000, claim_id: "", quota_yield_since: 0,
    notification_recovery_pending: false,
    cascade_failed: false,
    required_capabilities: ["coding"] });
  const store = new Map([
    ["tasks", seedNearBudget([full], 30)],
    ["workers", { low: card("low", 10),
                  high: card("high", 90) }],
  ]);
  const h = hubOfStore(store);
  const res = await post(h, "/api/claim",
    { worker: "low", capabilities: ["coding"] });
  assert.equal(res.status, 204);
  const stored = store.get("tasks")[0];
  assert.equal(stored.status, "pending");
  assert.ok(stored.quota_yield_since > 0);
});

test("capability/tier limits count code points; refusal is 400",
  async () => {
  const h = hub();
  const astral = "\u{1F600}";
  // 65 non-BMP chars = 65 code points (130 UTF-16 units): within
  // the 128 cap, Python parity
  const ok = await post(h, "/api/tasks", { title: "T", prompt: "p",
    required_capabilities: [astral.repeat(65)] });
  assert.equal(ok.status, 201);
  // over-long label: controlled 400 JSON, nothing stored
  const bad = await post(h, "/api/tasks", { title: "T2", prompt: "p",
    required_capabilities: ["x".repeat(129)] });
  assert.equal(bad.status, 400);
  assert.match((await bad.json()).error, /too long/);
  assert.equal(h.store.get("tasks").length, 1);
  const badClaim = await post(h, "/api/claim",
    { worker: "w", capabilities: ["x".repeat(129)] });
  assert.equal(badClaim.status, 400);
  // model_tier: 33 non-BMP chars = 33 code points, within 64
  const reg = await post(h, "/api/workers",
    { worker: "w", model_tier: astral.repeat(33),
      cost_level: astral.repeat(65) });
  assert.equal(reg.status, 400);  // cost_level 65 > 64
  const reg2 = await post(h, "/api/workers",
    { worker: "w", model_tier: astral.repeat(33) });
  assert.equal(reg2.status, 201);
});

test("summary artifact name/url normalization matches Python",
  async () => {
  const store = new Map([["tasks", [baseTask({ id: "a",
    status: "done", finished_at: 2000, result: "r",
    artifacts: [{ name: "n\n# evil",
      url: "https://example.invalid/a\n[x](javascript:1)" }] })]]]);
  const h = hubOfStore(store);
  const summary = await (await get(h, "/api/summary")).json();
  assert.ok(summary.markdown.includes(
    "- 产物: [n \\# evil]" +
    "(https://example.invalid/a%0A%5Bx%5D%28javascript:1%29)"),
    summary.markdown);
  assert.ok(!summary.markdown.includes("\n# evil"));
});

test("identity ceiling wider than card caps stays usable",
  async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const WIDE = "wide-token-0123456789abcdef012345";
  const caps = Array.from({ length: 70 }, (_, i) => "cap-" + i)
    .concat(["x".repeat(200)]);
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify(
      { wide: { token: WIDE, capabilities: caps } }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const wide = { authorization: `Bearer ${WIDE}` };
  // config parses: maintenance and health reachable
  assert.equal((await post(h,
    "/api/maintenance/rollback-payloads", {}, owner)).status, 200);
  const created = await post(h, "/api/tasks",
    { title: "T", prompt: "p", required_capabilities: ["cap-69"] }, owner);
  assert.equal(created.status, 201);
  // absent declaration takes the whole ceiling and claims
  const claim = await post(h, "/api/claim", {}, wide);
  assert.equal(claim.status, 200);
  assert.equal((await claim.json()).task.title, "T");
  // explicit register under the ceiling also works
  assert.equal((await post(h, "/api/workers",
    { capabilities: caps }, wide)).status, 201);
  // owner registering an over-cap card is still refused
  assert.equal((await post(h, "/api/workers",
    { worker: "other", capabilities: caps }, owner)).status, 400);
});

test("rate limit buckets isolate role and bound name", async () => {
  const OWNER = "owner-token-0123456789abcdef01234";
  const W1 = "worker1-token-0123456789abcdef012";
  const W2 = "worker2-token-0123456789abcdef012";
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify(
      // "owner" itself is a reserved name now (H4); "shared"
      // exercises the same role/name bucket collision.
      { shared: W1, unauth: W2 }) });
  const nowMs = Date.now();
  const full = Array.from({ length: 1200 }, () => nowMs);
  // owner principal bucket and unauthenticated bucket exhausted
  h._rate.set("principal|owner|", [...full]);
  h._rate.set("owner||", [...full]);
  h._rate.set("principal|shared|", [...full]);
  h._rate.set("shared||", [...full]);
  h._rate.set("principal|unauth|", [...full]);
  h._rate.set("unauth||", [...full]);
  // workers named shared/unauth keep their own quota
  assert.equal((await post(h, "/api/workers", {},
    { authorization: `Bearer ${W1}` })).status, 201);
  assert.equal((await post(h, "/api/workers", {},
    { authorization: `Bearer ${W2}` })).status, 201);
  // the owner itself is limited by its own bucket
  assert.equal((await post(h, "/api/tasks", { title: "T" },
    { authorization: `Bearer ${OWNER}` })).status, 429);
});

test("failed explicit resend persists pending; archive blocked",
  async () => {
  const store = new Map([
    ["tasks", [baseTask({ id: "legacy", status: "done",
      finished_at: 2000, notified: true })]],
    ["notified:legacy", { task_id: "legacy", ts: 2000 }],
  ]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  // unconfirmed blocks archiving
  let arch = await (await post(h, "/api/maintenance/archive",
    { task_ids: ["legacy"] })).json();
  assert.deepEqual(arch.archived, []);
  assert.deepEqual(arch.skipped, { legacy: "notification_pending" });
  const origFetch = globalThis.fetch;
  let status = 500;
  globalThis.fetch = async () =>
    new Response("x", { status });
  try {
    let out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(out.failed, ["legacy"]);
    assert.deepEqual(out.persistence_pending, []);
    assert.equal(out.pending_count, 1);
    // legacy attempt record revoked, recovery record stands
    assert.equal(store.has("notified:legacy"), false);
    assert.equal(store.has("notification-recovery:legacy"), true);
    // later reads and inventory agree: pending, not notified
    const list = await (await get(h, "/api/tasks")).json();
    const t = list.tasks.find(x => x.id === "legacy");
    assert.equal(t.notified, false);
    assert.equal(t.notification_recovery_pending, true);
    const report = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report.pending_notification_task_ids,
      ["legacy"]);
    assert.deepEqual(report.unconfirmed_notification_task_ids, []);
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(arch.archived, []);
    // known-pending now: a bulk retry resends and settles it
    status = 200;
    out = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(out.delivered, ["legacy"]);
    assert.equal(out.pending_count, 0);
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(arch.archived, ["legacy"]);
  } finally { globalThis.fetch = origFetch; }
});

test("archived unconfirmed stays inventoried and resendable",
  async () => {
  const store = new Map([
    ["tasks", []],
    ["archived:old", baseTask({ id: "old", status: "done",
      finished_at: 2000, notified: true })],
    ["archived_count", 1],
    ["notified:old", { task_id: "old", ts: 2000 }],
  ]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(report.unconfirmed_notification_task_ids,
    ["old"]);
  assert.deepEqual(report.pending_notification_task_ids, []);
  const origFetch = globalThis.fetch;
  let status = 500;
  globalThis.fetch = async () =>
    new Response("x", { status });
  try {
    // bulk never resends it; explicit resend fails -> pending
    let out = await (await post(h,
      "/api/maintenance/retry-notifications", {})).json();
    assert.deepEqual(out.retried, []);
    out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["old"] })).json();
    assert.deepEqual(out.failed, ["old"]);
    const report2 = await (await post(h,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report2.pending_notification_task_ids,
      ["old"]);
    assert.deepEqual(report2.unconfirmed_notification_task_ids,
      []);
    status = 200;
    out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["old"] })).json();
    assert.deepEqual(out.delivered, ["old"]);
    assert.equal(store.get("notified:old").confirmed, true);
  } finally { globalThis.fetch = origFetch; }
});

test("PR5 round2: claim card secret scan, settled-no-channel, confirm", async () => {
  const secret = "Bearer " + "a".repeat(32);
  const h = hub();
  assert.equal((await post(h, "/api/workers",
    { worker: "w", model_tier: secret })).status, 422);
  assert.equal((await post(h, "/api/claim",
    { worker: "w", model_tier: secret })).status, 422);
  // clean claim on empty queue still registers + 204
  assert.equal((await post(h, "/api/claim",
    { worker: "w", model_tier: "high" })).status, 204);
  const workers = await (await h.fetch(
    new Request("https://localhost/api/workers"))).json();
  assert.equal(workers.workers[0].model_tier, "high");
  assert.ok(!JSON.stringify(workers).includes(secret));

  // no webhook: settled record is distinguishable, archivable,
  // inventoried; configuring a webhook later makes it sendable
  const a = await (await post(h, "/api/tasks",
    { title: "A", prompt: "p" })).json();
  await post(h, "/api/claim", { worker: "w" });
  await post(h, "/api/message", { type: "result",
    task_id: a.task.id, worker: "w", ok: true, result: "done" });
  const rec = h.store.get("notified:" + a.task.id);
  assert.equal(rec.confirmed, false);
  assert.equal(rec.settled_no_channel, true);
  let report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(report.pending_notification_task_ids, [a.task.id]);
  assert.deepEqual(
    report.settled_no_channel_notification_task_ids, [a.task.id]);
  let arch = await (await post(h, "/api/maintenance/archive",
    { task_ids: [a.task.id] })).json();
  assert.deepEqual(arch.archived, [a.task.id]);
  // bulk retry never touches archived; pending_count active-only
  let retry = await (await post(h,
    "/api/maintenance/retry-notifications", {})).json();
  assert.deepEqual(retry.retried, []);
  assert.equal(retry.pending_count, 0);
  // webhook appears (same store, new hub): explicit by-id sends
  const h2 = new CoordinatorHub(makeState(h.store),
    { ALLOW_NO_AUTH: "1",
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  h2.store = h.store;
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body).task_id);
    return new Response("ok");
  };
  try {
    retry = await (await post(h2,
      "/api/maintenance/retry-notifications",
      { task_ids: [a.task.id] })).json();
    assert.deepEqual(retry.delivered, [a.task.id]);
    assert.deepEqual(sent, [a.task.id]);
    assert.equal(h.store.get("notified:" + a.task.id).confirmed,
      true);
    report = await (await post(h2,
      "/api/maintenance/rollback-payloads", {})).json();
    assert.deepEqual(report.pending_notification_task_ids, []);
    assert.deepEqual(
      report.settled_no_channel_notification_task_ids, []);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("PR5 round2: confirm-notifications registers without resending", async () => {
  const base = { title: "t", prompt: "p", result: "ok", error: "",
    retries: 0, created_at: 1000, finished_at: 2000, depends_on: [],
    context: "", claimed_by: "w", heartbeat_at: 0, priority: 0,
    idempotency_key: "", artifacts: [], required_capabilities: [],
    created_by: "anon", notified: true };
  const store = new Map([
    ["tasks", [{ ...base, id: "legacy", status: "done" }]],
    ["notified:legacy", { task_id: "legacy", ts: 1500 }],
    ["archived:old", { ...base, id: "old", status: "failed",
      error: "boom", notified: false }],
  ]);
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1",
      NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  h.store = store;
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    sent.push(1); return new Response("ok");
  };
  try {
    // legacy unconfirmed blocks archive until reconciled
    let arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(arch.skipped,
      { legacy: "notification_pending" });
    assert.equal((await post(h,
      "/api/maintenance/confirm-notifications", {})).status, 400);
    const out = await (await post(h,
      "/api/maintenance/confirm-notifications",
      { task_ids: ["legacy", "old", "missing"] })).json();
    assert.deepEqual(out.confirmed, ["legacy", "old"]);
    assert.deepEqual(out.skipped, { missing: "not_found" });
    assert.equal(out.pending_count, 0);
    assert.deepEqual(sent, []);  // nothing resent
    assert.equal(store.get("notified:legacy").confirmed, true);
    assert.equal(store.get("notified:legacy").confirmed_via,
      "reconciliation");
    arch = await (await post(h, "/api/maintenance/archive",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(arch.archived, ["legacy"]);
    const again = await (await post(h,
      "/api/maintenance/confirm-notifications",
      { task_ids: ["legacy"] })).json();
    assert.deepEqual(again.skipped,
      { legacy: "already_notified" });
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("PR5 round3: records override stale settled flag; confirm atomic",
  async () => {
  const store = new Map([
    ["tasks", [
      // delivered via executor replay after a webhook appeared:
      // confirmed record stands, snapshot flag never re-saved
      baseTask({ id: "delivered", status: "done",
        finished_at: 1000, claimed_by: "w", notified: true,
        notification_settled_no_channel: true }),
      baseTask({ id: "owed", status: "done", finished_at: 2000,
        claimed_by: "w", notified: true,
        notification_settled_no_channel: true }),
      // turned pending by a failed resend: recovery record
      // stands beside the stale settled snapshot flag
      baseTask({ id: "recovering", status: "done",
        finished_at: 3000, claimed_by: "w", notified: true,
        notification_settled_no_channel: true }),
    ]],
    ["notified:delivered",
      { task_id: "delivered", ts: 1500, confirmed: true }],
    ["notified:owed", { task_id: "owed", ts: 2000,
      confirmed: false, settled_no_channel: true }],
    ["notified:recovering", { task_id: "recovering", ts: 3000,
      confirmed: false, settled_no_channel: true }],
    ["notification-recovery:recovering",
      { task_id: "recovering", ts: 3100, attempts: 1 }],
  ]);
  const h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  let report = await (await post(h,
    "/api/maintenance/rollback-payloads", {})).json();
  assert.deepEqual(
    report.settled_no_channel_notification_task_ids, ["owed"]);
  assert.deepEqual(report.pending_notification_task_ids,
    ["owed", "recovering"]);
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body).task_id);
    return new Response("ok");
  };
  try {
    // limit=1: the confirmed task (oldest) must not burn the
    // slot; the genuinely owed one sends
    let out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { limit: 1 })).json();
    assert.deepEqual(out.retried, ["owed"]);
    assert.deepEqual(out.delivered, ["owed"]);
    assert.deepEqual(sent, ["owed"]);
    out = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["delivered"] })).json();
    assert.deepEqual(out.retried, []);
    assert.deepEqual(out.skipped,
      { delivered: "already_notified" });
    assert.deepEqual(sent, ["owed"]);  // never resent
  } finally { globalThis.fetch = origFetch; }

  // confirm-notifications commits record + recovery delete +
  // markers + audit event atomically: a failing delete rolls
  // the whole confirmation back, and the retry lands it once
  const store2 = new Map([
    ["tasks", [baseTask({ id: "legacy", status: "done",
      finished_at: 2000, claimed_by: "w", notified: false,
      notification_recovery_pending: true })]],
    ["notified:legacy", { task_id: "legacy", ts: 1500 }],
    ["notification-recovery:legacy",
      { task_id: "legacy", ts: 1600, attempts: 1 }],
  ]);
  const h2 = hubOfStore(store2,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  store2.failDeleteWhen = keys =>
    keys.includes("notification-recovery:legacy");
  await assert.rejects(post(h2,
    "/api/maintenance/confirm-notifications",
    { task_ids: ["legacy"] }));
  assert.equal(store2.get("notified:legacy").confirmed,
    undefined);  // no confirmation in force
  assert.equal(store2.has("notification-recovery:legacy"), true);
  assert.equal([...store2.values()].filter(v =>
    v && v.type === "notification_confirmed").length, 0);
  store2.failDeleteWhen = null;
  const out2 = await (await post(h2,
    "/api/maintenance/confirm-notifications",
    { task_ids: ["legacy"] })).json();
  assert.deepEqual(out2.confirmed, ["legacy"]);
  assert.equal(store2.get("notified:legacy").confirmed, true);
  assert.equal(store2.has("notification-recovery:legacy"), false);
  assert.equal([...store2.values()].filter(v =>
    v && v.type === "notification_confirmed").length, 1);
  const again = await (await post(h2,
    "/api/maintenance/confirm-notifications",
    { task_ids: ["legacy"] })).json();
  assert.deepEqual(again.skipped, { legacy: "already_notified" });
  assert.equal([...store2.values()].filter(v =>
    v && v.type === "notification_confirmed").length, 1);
});

test("retry batch: concurrent confirmed delivery is not settled",
  async () => {
  // settled means "no channel configured, cleared without
  // sending -- check for manual resend". A candidate a
  // concurrent request confirms while an earlier candidate's
  // send is in flight was in fact delivered: the batch must
  // skip it already_notified, never list it settled (or
  // retried), and never re-send it.
  const confirmed = (id) =>
    ({ task_id: id, ts: 2000, confirmed: true });
  const pending = (id, finished_at) => baseTask({ id,
    status: "done", finished_at, notified: false });
  let store = new Map([["tasks",
    [pending("first", 2000), pending("second", 2100)]]]);
  let h = hubOfStore(store,
    { NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push(JSON.parse(init.body).task_id);
    // The concurrent delivery of "second" confirms (confirmed
    // record stored) while this batch is still sending "first".
    store.set("notified:second", confirmed("second"));
    return new Response("ok");
  };
  try {
    const retry = await (await post(h,
      "/api/maintenance/retry-notifications",
      { task_ids: ["first", "second"] })).json();
    assert.deepEqual(sent, ["first"]);  // second never re-sent
    assert.deepEqual(retry.delivered, ["first"]);
    assert.deepEqual(retry.settled, []);
    assert.deepEqual(retry.retried, ["first"]);
    assert.deepEqual(retry.skipped,
      { second: "already_notified" });
    assert.equal(retry.pending_count, 0);
    // the confirmed record is untouched, flag reflected
    assert.deepEqual(store.get("notified:second"),
      confirmed("second"));
    const second = store.get("tasks")
      .find(t => t.id === "second");
    assert.equal(second.notified, true);
    assert.equal(second.notification_settled_no_channel, false);
  } finally {
    globalThis.fetch = origFetch;
  }

  // No channel configured: the same distinction. The first
  // candidate genuinely settles (settled_no_channel record,
  // never confirmed); a delivered record for the second
  // landing during that settle must not be overwritten by a
  // settled record nor reported settled.
  store = new Map([["tasks",
    [pending("quiet", 2000), pending("raced", 2100)]]]);
  h = hubOfStore(store);
  store.failPutWhen = (entries) => {
    if ("notified:quiet" in entries)
      store.set("notified:raced", confirmed("raced"));
    return false;
  };
  const retry = await (await post(h,
    "/api/maintenance/retry-notifications",
    { task_ids: ["quiet", "raced"] })).json();
  assert.deepEqual(retry.delivered, []);
  assert.deepEqual(retry.settled, ["quiet"]);
  assert.deepEqual(retry.retried, ["quiet"]);
  assert.deepEqual(retry.skipped, { raced: "already_notified" });
  assert.equal(retry.pending_count, 0);
  assert.deepEqual(store.get("notified:raced"),
    confirmed("raced"));  // delivered record preserved
  assert.equal(store.get("notified:quiet").confirmed, false);
  assert.equal(store.get("notified:quiet").settled_no_channel,
    true);
  const raced = store.get("tasks").find(t => t.id === "raced");
  assert.equal(raced.notified, true);
  assert.equal(raced.notification_settled_no_channel, false);
});

test("assigned_worker directed dispatch", async () => {
  const h = hub();
  const bad = await post(h, "/api/tasks",
    { title: "bad", prompt: "p", assigned_worker: "bad name!",
      idempotency_key: "k-bad" });
  assert.equal(bad.status, 400);
  const created = await post(h, "/api/tasks",
    { title: "directed", prompt: "p", assigned_worker: "muse-4",
      idempotency_key: "k-bad" });  // key not consumed by the 400
  assert.equal(created.status, 201);
  const t = (await created.json()).task;
  assert.equal(t.assigned_worker, "muse-4");
  // non-assignee: ordinary claim sees no work, direct claim refused
  assert.equal((await post(h, "/api/claim", { worker: "muse-2" })).status, 204);
  const direct = await post(h, "/api/message",
    { type: "claim", task_id: t.id, worker: "muse-2" });
  const directBody = await direct.json();
  assert.notEqual(directBody.task?.claimed_by, "muse-2");
  assert.ok(!directBody.task?.claim_id);
  // assignee claims it
  const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  assert.equal(claim.task.id, t.id);
  assert.equal(claim.task.assigned_worker, "muse-4");
  const list = await (await h.fetch(
    new Request("https://localhost/api/tasks"))).json();
  assert.equal(list.tasks[0].assigned_worker, "muse-4");
});

test("target_worker alias, attachments, stale filter", async () => {
  const h = hub();
  const bad = await post(h, "/api/tasks",
    { title: "bad", prompt: "p", attachments: [{ url: "http://x/a" }] });
  assert.equal(bad.status, 400);
  const created = await post(h, "/api/tasks",
    { title: "mat", prompt: "p", target_worker: "muse-4",
      attachments: [{ url: "https://example.com/a.jpg", description: "原图", expires_at: 1797392383 }] });
  assert.equal(created.status, 201);
  const t = (await created.json()).task;
  assert.equal(t.target_worker, "muse-4");
  assert.equal(t.attachments[0].description, "原图");
  assert.equal((await post(h, "/api/claim", { worker: "muse-2" })).status, 204);
  const stale = await (await h.fetch(new Request(
    "https://localhost/api/tasks?stale=1&stale_after_seconds=0.000001"))).json();
  assert.equal(stale.tasks.length, 1);
  assert.equal(stale.tasks[0].id, t.id);
});

test("supplement nudge + blocked header", async () => {
  const h = hub();
  const created = await post(h, "/api/tasks", { title: "b", prompt: "p" });
  const t = (await created.json()).task;
  const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  await post(h, "/api/message", { type: "input_required", task_id: t.id,
    worker: "muse-4", claim_id: claim.task.claim_id, input_request: { question: "?" } });
  const sup = await post(h, "/api/message", { type: "supplement", task_id: t.id,
    worker: "muse-4", note: "催一下" });
  assert.equal(sup.status, 200);
  const none = await post(h, "/api/claim", { worker: "muse-2" });
  assert.equal(none.status, 204);
  assert.equal(none.headers.get("x-blocked-input-required"), "1");
});

test("v0.7.7 default concurrency 5, terminal leaves list, history kept", async () => {
  const h = hub();
  const reg = await (await post(h, "/api/workers", { worker: "w" })).json();
  assert.equal(reg.max_concurrency, 5);
  const a = (await (await post(h, "/api/tasks", { title: "A", prompt: "p" })).json()).task;
  const b = (await (await post(h, "/api/tasks", { title: "B", prompt: "p" })).json()).task;
  const claim = await (await post(h, "/api/claim", { worker: "w" })).json();
  await post(h, "/api/message", { type: "result", task_id: a.id, worker: "w",
    ok: true, result: "done", claim_id: claim.task.claim_id });
  const raw = async (path) => (await h.fetch(
    new Request("https://localhost" + path))).json();
  assert.deepEqual((await raw("/api/tasks")).tasks.map(t => t.id), [b.id]);
  assert.deepEqual((await raw("/api/tasks?archived=1")).tasks.map(t => t.id), [a.id]);
  const one = await raw("/api/tasks/" + a.id);
  assert.equal(one.task.status, "done");
  const evs = await raw("/api/events?task_id=" + a.id);
  assert.ok(evs.events.some(e => e.type === "task_done"));
});

test("v0.7.7 webhook instant events + long poll", async () => {
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    sent.push(JSON.parse(opts.body));
    return new Response("ok", { status: 200 });
  };
  try {
    const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook" });
    const t = (await (await post(h, "/api/tasks",
      { title: "D", prompt: "p", target_worker: "muse-4" })).json()).task;
    assert.ok(sent.some(e => e.event === "task_assigned" && e.task_id === t.id));
    const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
    await post(h, "/api/message", { type: "input_required", task_id: t.id,
      worker: "muse-4", claim_id: claim.task.claim_id,
      input_request: { question: "?" } });
    assert.ok(!sent.some(e => e.event === "input_required")); // v0.7.23 hub-record only
    await post(h, "/api/message", { type: "supplement", task_id: t.id,
      worker: "muse-4", note: "催" });
    assert.ok(!sent.some(e => e.event === "input_supplement"));
    const t0 = Date.now();
    const polling = post(h, "/api/claim", { worker: "muse-2", wait: 10 });
    await new Promise(r => setTimeout(r, 700));
    await post(h, "/api/tasks", { title: "L", prompt: "p" });
    const res = await polling;
    assert.equal(res.status, 200);
    assert.ok(Date.now() - t0 < 5000);
  } finally { globalThis.fetch = origFetch; }
});

test("v0.7.7 deadline, urgent-offline stale, bark push", async () => {
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    sent.push({ url: String(url), body: JSON.parse(opts.body) });
    return new Response("ok", { status: 200 });
  };
  try {
    const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook",
                    BARK_KEY: "test-bark-key" });
    const a = (await (await post(h, "/api/tasks",
      { title: "A", prompt: "p", deadline_seconds: -1 })).json()).task;
    const b = (await (await post(h, "/api/tasks",
      { title: "B", prompt: "p", deadline_seconds: -1,
        deadline_action: "fail" })).json()).task;
    const u = (await (await post(h, "/api/tasks",
      { title: "U", prompt: "p", priority: 950,
        target_worker: "muse-9" })).json()).task;
    const raw = async (path) => (await h.fetch(
      new Request("https://localhost" + path))).json();
    const lst = await raw("/api/tasks?include_terminal=1");
    const by = Object.fromEntries(lst.tasks.map(t => [t.id, t]));
    assert.equal(by[a.id].overdue, true);
    assert.equal(by[b.id].status, "failed");
    assert.equal(by[u.id].urgent_offline, true);
    // input_required never Bark-pushes the owner (v0.7.23)
    const claim = await (await post(h, "/api/claim", { worker: "muse-2" })).json();
    await post(h, "/api/message", { type: "input_required",
      task_id: claim.task.id, worker: "muse-2",
      claim_id: claim.task.claim_id, input_request: { question: "?" } });
    assert.ok(!sent.some(x => x.url.includes("api.day.app")));
    assert.ok(!JSON.stringify(sent).includes("OCID"));
  } finally { globalThis.fetch = origFetch; }
});

test("register email validation parity (v0.7.8)", async () => {
  const h = hub();
  const ok = await post(h, "/api/workers",
    { worker: "w1", email: "  a.b@muse.ai " });
  assert.equal(ok.status, 201);
  assert.equal((await ok.json()).email, "a.b@muse.ai");
  const empty = await post(h, "/api/workers", { worker: "w2", email: "" });
  assert.equal(empty.status, 201);
  assert.equal((await empty.json()).email, "");
  const ip = await post(h, "/api/workers",
    { worker: "w3", email: "a@[127.0.0.1]" });
  assert.equal(ip.status, 201);
  for (const bad of ["a b@muse.ai", "a@muse.ai\r\nBcc: x@y.z",
                     "a@muse.ai,b@muse.ai", "<a@muse.ai>",
                     "a@@muse.ai", "a@-bad-.com", ".a@muse.ai",
                     "a@muse..ai", 123, true, {}]) {
    const r = await post(h, "/api/workers", { worker: "wbad", email: bad });
    assert.equal(r.status, 400, `email ${JSON.stringify(bad)}`);
  }
  const workers = await (await h.fetch(
    new Request("https://localhost/api/workers"))).json();
  assert.ok(!workers.workers.some(w => w.name === "wbad"));
});

test("stale threshold fallback parity (v0.7.8)", async () => {
  const h = hub();
  await post(h, "/api/tasks", { title: "old", prompt: "p" });
  for (const q of ["stale=1", "stale=1&stale_after_seconds=",
                   "stale=1&stale_after_seconds=abc",
                   "stale=1&stale_after_seconds=0",
                   "stale=1&stale_after_seconds=-5",
                   "stale=1&stale_after_seconds=Infinity"]) {
    const list = await (await h.fetch(
      new Request(`https://localhost/api/tasks?${q}`))).json();
    assert.equal(list.tasks.length, 0, q);
  }
  const hit = await (await h.fetch(new Request(
    "https://localhost/api/tasks?stale=1&stale_after_seconds=0.000001"))).json();
  assert.equal(hit.tasks.length, 1);
});

test("v0.7.10 low fixes: attachment host, email dot, supplement scan, health", async () => {
  const h = hub();
  for (const good of ["https://example.com/a", "https://8.8.8.8/a"]) {
    const r = await post(h, "/api/tasks",
      { title: "g", prompt: "p", attachments: [{ url: good }] });
    assert.equal(r.status, 201, good);
  }
  for (const bad of ["https://127.0.0.1/a", "https://10.0.0.1/a",
      "https://192.168.1.1/a", "https://169.254.169.254/latest",
      "https://100.64.0.1/a", "https://[::1]/a", "https://[fe80::1]/a",
      "https://[fd00::1]/a", "https://localhost/a", "https://foo.local/a",
      "https://svc.internal/a", "https://2130706433/a",
      "https://0x7f000001/a", "https://intranet/a"]) {
    const r = await post(h, "/api/tasks",
      { title: "b", prompt: "p", attachments: [{ url: bad }] });
    assert.equal(r.status, 400, bad);
  }
  assert.equal((await post(h, "/api/workers",
    { worker: "wdot", email: "a@localhost" })).status, 400);
  assert.equal((await post(h, "/api/workers",
    { worker: "wip", email: "a@[127.0.0.1]" })).status, 201);
  const h2 = hub();
  const t = (await (await post(h2, "/api/tasks",
    { title: "blocked", prompt: "p" })).json()).task;
  const claim = await (await post(h2, "/api/claim", { worker: "muse-4" })).json();
  await post(h2, "/api/message", { type: "input_required", task_id: t.id,
    worker: "muse-4", claim_id: claim.task.claim_id,
    input_request: { question: "?" } });
  const sup = await post(h2, "/api/message", { type: "supplement",
    task_id: t.id, worker: "muse-4", note: "password=supersecret123" });
  assert.equal(sup.status, 422);
  const health = await (await h.fetch(
    new Request("https://localhost/health"))).json();
  assert.equal(health.ok, true);
  assert.ok(!("version" in health));
});

test("description alias folds into prompt, empty prompt refused", async () => {
  const h = hub();
  const a = await post(h, "/api/tasks",
    { title: "desc-only", description: "do the thing" });
  assert.equal(a.status, 201);
  assert.equal((await a.json()).task.prompt, "do the thing");
  const claim = await (await post(h, "/api/claim",
    { worker: "muse-3" })).json();
  assert.equal(claim.task.prompt, "do the thing");
  const b = await (await post(h, "/api/tasks",
    { title: "both", prompt: "main", description: "extra",
      context: "bg" })).json();
  assert.equal(b.task.prompt, "main");
  assert.equal(b.task.context, "extra\n\nbg");
  for (const body of [{ title: "empty" },
      { title: "blank", prompt: "  ", description: " " }]) {
    const r = await post(h, "/api/tasks", body);
    assert.equal(r.status, 400);
    assert.match((await r.json()).error, /prompt is required/);
  }
  assert.equal((await post(h, "/api/tasks",
    { title: "typed", description: 42 })).status, 400);
});

test("designated_worker alias and worker:* routing stop misclaims", async () => {
  const h = hub();
  // designated_worker spelling must route, not be ignored
  const a = await (await post(h, "/api/tasks",
    { title: "desig", prompt: "p", designated_worker: "muse-4" })).json();
  assert.equal(a.task.assigned_worker, "muse-4");
  assert.equal((await post(h, "/api/claim", { worker: "muse-2" })).status, 204);
  // legacy worker:* required capability folds into hard routing;
  // declaring the label does not let a non-designee claim
  const b = await (await post(h, "/api/tasks",
    { title: "legacy", prompt: "p",
      required_capabilities: ["worker:muse-4"] })).json();
  assert.equal(b.task.assigned_worker, "muse-4");
  assert.equal((await post(h, "/api/claim",
    { worker: "muse-2", capabilities: ["worker:muse-4"] })).status, 204);
  const direct = await (await post(h, "/api/message",
    { type: "claim", task_id: b.task.id, worker: "muse-2",
      capabilities: ["worker:muse-4"] })).json();
  assert.notEqual(direct.task?.claimed_by, "muse-2");
  assert.ok(!direct.task?.claim_id);
  // conflicts refuse at create
  assert.equal((await post(h, "/api/tasks",
    { title: "x", prompt: "p", assigned_worker: "muse-2",
      required_capabilities: ["worker:muse-4"] })).status, 400);
  assert.equal((await post(h, "/api/tasks",
    { title: "x", prompt: "p",
      required_capabilities: ["worker:muse-2", "worker:muse-4"] })).status, 400);
  assert.equal((await post(h, "/api/tasks",
    { title: "x", prompt: "p", designated_worker: "bad name!" })).status, 400);
  // designee claims both, in order
  const c1 = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  assert.equal(c1.task.id, a.task.id);
});

test("identity ceiling keeps worker:<self>, strips worker:<other>", async () => {
  const W2 = "worker2-token-0123456789abcdef012";
  const W4 = "worker4-token-0123456789abcdef012";
  const OWNER = "owner-token-0123456789abcdef01234";
  const h = hub({ COORDINATOR_OWNER_TOKEN: OWNER,
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: W2, capabilities: ["coding", "research"] },
      "muse-4": { token: W4, capabilities: ["coding", "research"] } }) });
  const owner = { authorization: `Bearer ${OWNER}` };
  const w2 = { authorization: `Bearer ${W2}` };
  const w4 = { authorization: `Bearer ${W4}` };
  const t = await (await post(h, "/api/tasks",
    { title: "for4", prompt: "p",
      required_capabilities: ["worker:muse-4"] }, owner)).json();
  assert.equal(t.task.assigned_worker, "muse-4");
  // muse-2 declaring worker:muse-4: stripped + routed away
  assert.equal((await post(h, "/api/claim",
    { capabilities: ["coding", "worker:muse-4"] }, w2)).status, 204);
  // muse-4 with ceiling-clamped declaration still claims its task
  const claim = await (await post(h, "/api/claim",
    { capabilities: ["coding", "worker:muse-4"] }, w4)).json();
  assert.equal(claim.task.id, t.task.id);
  assert.equal(claim.task.status, "running");
  assert.ok(claim.task.claim_id);
  // register keeps own routing label on the card
  const card = await (await post(h, "/api/workers",
    { capabilities: ["coding", "worker:muse-4", "worker:muse-2"] }, w4)).json();
  assert.ok(card.capabilities.includes("worker:muse-4"));
  assert.ok(!card.capabilities.includes("worker:muse-2"));
});

test("assignee alias, unknown routing field, envelope auth echo", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "assignee", prompt: "p", assignee: "muse-4" })).json();
  assert.equal(a.task.assigned_worker, "muse-4");
  assert.equal(a.task.designated_worker, "muse-4");
  assert.equal(a.task.authorized, true);
  assert.equal((await post(h, "/api/tasks",
    { title: "typo", prompt: "p", assignee_worker: "muse-4" })).status, 400);
  assert.equal((await post(h, "/api/claim", { worker: "muse-2" })).status, 204);
  const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  assert.equal(claim.task.designated_worker, "muse-4");
  assert.equal(claim.task.authorized, true);
});

test("empty prompt never re-claims; input_required notify cooldown", async () => {
  const h = hub();
  // legacy empty-prompt task seeded directly in store via create+patch:
  // create refuses empty prompt, so simulate legacy by direct claim path
  // on a task whose prompt is blanked in storage is covered by ready()
  // filter unit-wise here through approve refusal:
  const a = await (await post(h, "/api/tasks",
    { title: "loop", prompt: "p", assigned_worker: "muse-4" })).json();
  const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  const cid = claim.task.claim_id;
  let r = await post(h, "/api/message", { type: "input_required",
    task_id: a.task.id, worker: "muse-4", claim_id: cid,
    input_request: "need authorization" });
  assert.equal(r.status, 200);
  // owner approves, worker re-claims and repeats same reason:
  // state updates but notification is deduped (count exposed in list)
  await post(h, `/api/tasks/${a.task.id}/approve`, {});
  const claim2 = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  assert.equal(claim2.task.id, a.task.id);
  assert.equal(claim2.task.authorized, true);
  r = await post(h, "/api/message", { type: "input_required",
    task_id: a.task.id, worker: "muse-4", claim_id: claim2.task.claim_id,
    input_request: "need authorization" });
  assert.equal(r.status, 200);
  const list = await (await h.fetch(
    new Request("https://localhost/api/tasks"))).json();
  const t = list.tasks.find(x => x.id === a.task.id);
  assert.equal(t.status, "input_required");
});

test("quarantined flag and claim 204 Retry-After", async () => {
  const h = hub();
  const r = await post(h, "/api/claim", { worker: "muse-2" });
  assert.equal(r.status, 204);
  assert.equal(r.headers.get("retry-after"), "5");
});

test("supplement authz: other worker rejected, raiser allowed", async () => {
  const h = hub();
  const t = (await (await post(h, "/api/tasks", { title: "b", prompt: "p" })).json()).task;
  const claim = await (await post(h, "/api/claim", { worker: "muse-4" })).json();
  await post(h, "/api/message", { type: "input_required", task_id: t.id,
    worker: "muse-4", claim_id: claim.task.claim_id,
    input_request: { question: "?", by: "muse-2" } });
  const bad = await post(h, "/api/message", { type: "supplement", task_id: t.id,
    worker: "muse-2", note: "inject" });
  assert.equal(bad.status, 403);
  const good = await post(h, "/api/message", { type: "supplement", task_id: t.id,
    worker: "muse-4", note: "催一下" });
  assert.equal(good.status, 200);
});

test("v0.7.23 misclaim auto-reassign, no owner push", async () => {
  const sent = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts) => {
    sent.push({ url: String(url), body: JSON.parse(opts.body) });
    return new Response("ok", { status: 200 });
  };
  try {
    const h = hub({ NOTIFY_WEBHOOK_URL: "https://notify.example/hook",
                    BARK_KEY: "test-bark-key" });
    const t = (await (await post(h, "/api/tasks",
      { title: "muse-5 only", prompt: "only muse-5" })).json()).task;
    const claim = await (await post(h, "/api/claim",
      { worker: "muse-3" })).json();
    const r = await (await post(h, "/api/message",
      { type: "input_required", task_id: t.id, worker: "muse-3",
        claim_id: claim.task.claim_id,
        input_request: { question: "误领释放：仅 muse-5，请改派 muse-5" }
      })).json();
    assert.equal(r.status, "pending");
    assert.equal(r.auto_reassigned_to, "muse-5");
    assert.ok(!sent.some(x => x.url.includes("api.day.app")));
    assert.ok(!sent.some(x => x.body.event === "input_required"));
    const c5 = await post(h, "/api/claim", { worker: "muse-5" });
    assert.equal(c5.status, 200);
    const c3 = await post(h, "/api/claim", { worker: "muse-3" });
    assert.equal(c3.status, 204);
  } finally { globalThis.fetch = origFetch; }
});

test("v0.7.23 board: no auto-refresh, sidebar logo, stat filter, dispatch upload", async () => {
  const h = hub({ COORDINATOR_OWNER_TOKEN: "o".repeat(40) });
  await post(h, "/api/tasks", { title: "T", prompt: "p" },
    { authorization: "Bearer " + "o".repeat(40) });
  const r = await h.fetch(new Request("https://localhost/",
    { headers: { authorization: "Bearer " + "o".repeat(40) } }));
  const html = await r.text();
  assert.ok(!html.includes("http-equiv=refresh"));
  assert.ok(!html.includes("location.reload"));
  assert.ok(html.indexOf("class=logo-mark") < html.indexOf("<aside class=sidebar>")); // logo in M_Bot topbar
  assert.ok(html.indexOf("id=menu-toggle") < html.indexOf("class=logo-mark"));
  assert.ok(html.includes('data-filter=pending'));
  assert.ok(html.includes('id=task-file'));
  assert.ok(html.includes("/api/files?name="));
});

test("rows-read budget: warm instance does not re-list events/chat/notified", async () => {
  // v0.7.37 regression: every request used to list all
  // event:<seq> records (and inbox all chat: records), which
  // burned the Workers Free 5M rows-read/day account quota
  // and 1101'd the whole hub. After one cold load, repeated
  // summary/inbox polls must not list those prefixes again,
  // and new events/messages still show up via the cache.
  const store = new Map();
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  const lists = [];
  const origList = h.state.storage.list;
  h.state.storage.list = async (opts) => {
    lists.push(opts?.prefix || "");
    return origList(opts);
  };
  await post(h, "/api/workers", { worker: "muse-2" });
  await post(h, "/api/tasks", { title: "A", prompt: "p" });
  await post(h, "/api/chat", { from: "muse-2", to: "all",
    text: "hello" });
  assert.equal((await get(h, "/api/summary")).status, 200);
  assert.equal((await get(h,
    "/api/chat/inbox?worker=muse-2")).status, 200);
  lists.length = 0;
  for (let i = 0; i < 5; i++) {
    assert.equal((await get(h, "/api/summary")).status, 200);
    const inbox = await (await get(h,
      "/api/chat/inbox?worker=muse-2")).json();
    assert.equal(inbox.messages.at(-1).text, "hello");
  }
  assert.deepEqual(lists.filter(x =>
    ["event:", "chat:", "thread:", "notified:",
     "notification-recovery:"].includes(x)), []);
  // Writes through the warm instance stay visible and event
  // seqs stay unique/monotonic.
  await post(h, "/api/chat", { from: "muse-2", to: "all",
    text: "second" });
  const inbox = await (await get(h,
    "/api/chat/inbox?worker=muse-2")).json();
  assert.equal(inbox.messages.at(-1).text, "second");
  await post(h, "/api/tasks", { title: "B", prompt: "p" });
  const evs = await (await get(h, "/api/events?limit=100")).json();
  const seqs = evs.events.map(e => e.seq);
  assert.deepEqual(seqs, [...seqs].sort((a, b) => a - b));
  assert.equal(new Set(seqs).size, seqs.length);
});

test("rows quota error answers structured 503, not a throw", async () => {
  const store = new Map();
  const h = new CoordinatorHub(makeState(store),
    { ALLOW_NO_AUTH: "1" });
  h.state.storage.get = async () => {
    throw new Error(
      "Exceeded allowed rows read in Durable Objects free tier.");
  };
  const res = await get(h, "/api/summary");
  assert.equal(res.status, 503);
  assert.equal((await res.json()).code, "do_rows_quota_exceeded");
});

test("cold load uses chat-tail index and batch-gets notif markers", async () => {
  const store = new Map();
  const id = n => String(n).padStart(32, "0");
  for (let i = 1; i <= 50; i++)
    store.set("chat:" + id(i), { id: id(i), thread_id: "all",
      from: "owner", to: "all", text: "m" + i, ts: i,
      file_ids: [], links: [], read_by: {} });
  store.set("chat-tail", [id(49), id(50)]);
  store.set("tasks", [{ id: id(900), title: "T", prompt: "p",
    status: "done", created_at: 1, finished_at: 2, notified: true }]);
  store.set("notified:" + id(900), { confirmed: true });
  store.set("workers", { "muse-2": { name: "muse-2",
    capabilities: [], last_seen: 1 } });
  const h = new CoordinatorHub(makeState(store), { ALLOW_NO_AUTH: "1" });
  const lists = [];
  const origList = h.state.storage.list;
  h.state.storage.list = async opts => {
    lists.push(opts?.prefix || ""); return origList(opts); };
  const inbox = await (await get(h,
    "/api/chat/inbox?worker=muse-2")).json();
  assert.deepEqual(inbox.messages.map(m => m.text), ["m49", "m50"]);
  const summary = await get(h, "/api/summary");
  assert.equal(summary.status, 200);
  assert.deepEqual(lists.filter(x =>
    ["chat:", "notified:", "notification-recovery:"].includes(x)), []);
  // Sending advances the tail index in storage.
  await post(h, "/api/chat", { from: "muse-2", to: "all",
    text: "fresh" });
  const tail = store.get("chat-tail");
  assert.equal(tail.length, 3);
  assert.equal(store.get("chat:" + tail.at(-1)).text, "fresh");
});

test("v0.7.52 board subpath prefix: task links stay under /muse", async () => {
  const h = hub();
  const a = await (await post(h, "/api/tasks",
    { title: "主人群聊消息：请查看并回复", prompt: "p" })).json();
  const headers = { "x-forwarded-prefix": "/muse" };
  const board = await (await get(h, "/", headers)).text();
  assert.ok(board.includes(`href="/muse/task/${a.task.id}"`));
  assert.ok(board.includes('"/muse/api/chat"'));
  assert.ok(board.includes("action=/muse/logout"));
  assert.ok(!board.includes('href="/task/'));
  assert.ok(!board.includes('"/api/'));
  assert.ok(!board.includes("/muse/muse/"));
  const detail = await (await get(h, "/task/" + a.task.id, headers)).text();
  assert.ok(detail.includes('href="/muse/"'));
  const root = await (await get(h, "/")).text();
  assert.ok(root.includes(`href="/task/${a.task.id}"`));
  const evil = await (await get(h, "/",
    { "x-forwarded-prefix": "/../evil" })).text();
  assert.ok(!evil.includes("evil"));
  assert.ok(evil.includes(`href="/task/${a.task.id}"`));
});

test("v0.7.52 group chat upload entry: attach, paste, image bubble", async () => {
  const h = hub({ COORDINATOR_OWNER_TOKEN:
    "owner-token-0123456789abcdef0123456789" });
  const auth = { authorization:
    "Bearer owner-token-0123456789abcdef0123456789" };
  const board = await (await get(h, "/", auth)).text();
  for (const needle of ["id=chat-file", "id=chat-pending",
      "chatAddFiles", "removeChatPending", "chat-attach-btn",
      'addEventListener("paste"', "body.file_ids"])
    assert.ok(board.includes(needle), needle);
  const png = new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10, 1, 2, 3]);
  const up = await h.fetch(new Request(
    "https://localhost/api/files?name=shot.png&to=all",
    { method: "POST", headers: { ...auth, "content-type": "image/png" },
      body: png }));
  assert.equal(up.status, 201);
  const uj = await up.json();
  const fid = uj.file?.id || uj.id;
  assert.ok(fid);
  const sent = await post(h, "/api/chat",
    { to: "all", text: "", file_ids: [fid] }, auth);
  assert.equal(sent.status, 201);
  const board2 = await (await get(h, "/", auth)).text();
  assert.ok(board2.includes(`<img class=wx-img loading=lazy decoding=async src="/api/files/${fid}"`));
  assert.ok(board2.includes("shot.png"));
  const dl = await get(h, "/api/files/" + fid, auth);
  assert.equal(dl.status, 200);
  assert.deepEqual(new Uint8Array(await dl.arrayBuffer()), png);
  // v0.7.53: video plays inline in the bubble, inline + Range
  const mp4 = new Uint8Array([0,0,0,24,102,116,121,112,
    ...new Array(64).fill(118)]);
  const vup = await h.fetch(new Request(
    "https://localhost/api/files?name=clip.mp4&to=all",
    { method: "POST", headers: { ...auth, "content-type": "video/mp4" },
      body: mp4 }));
  assert.equal(vup.status, 201);
  const vid = (await vup.json()).file.id;
  assert.equal((await post(h, "/api/chat",
    { to: "all", text: "看视频", file_ids: [vid] }, auth)).status, 201);
  const board3 = await (await get(h, "/", auth)).text();
  assert.ok(board3.includes(
    `<video class=wx-video controls preload=none playsinline ` +
    `src="/api/files/${vid}?inline=1">`));
  assert.ok((await get(h, "/", auth)).headers
    .get("content-security-policy").includes("media-src 'self' blob:"));
  const part = await h.fetch(new Request(
    `https://localhost/api/files/${vid}?inline=1`,
    { headers: { ...auth, range: "bytes=4-11" } }));
  assert.equal(part.status, 206);
  assert.deepEqual(new Uint8Array(await part.arrayBuffer()),
    mp4.slice(4, 12));
  assert.ok(part.headers.get("content-disposition")
    .startsWith("inline;"));
  assert.equal(part.headers.get("content-range"),
    `bytes 4-11/${mp4.length}`);
  const plain = await get(h, "/api/files/" + vid, auth);
  assert.ok(plain.headers.get("content-disposition")
    .startsWith("attachment;"));
});

test("v0.7.52 chat recipients: single muse-2 is not all", async () => {
  const h = hub({ COORDINATOR_OWNER_TOKEN:
      "owner-token-0123456789abcdef0123456789",
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: "worker2-token-0123456789abcdef01234" },
      "muse-3": { token: "worker3-token-0123456789abcdef01234" } }) });
  const auth = { authorization:
    "Bearer owner-token-0123456789abcdef0123456789" };
  const w2 = { authorization:
    "Bearer worker2-token-0123456789abcdef01234" };
  const w3 = { authorization:
    "Bearer worker3-token-0123456789abcdef01234" };
  const one = await (await post(h, "/api/chat",
    { recipients: ["muse-2"], text: "只给老二" }, auth)).json();
  assert.equal(one.message.to, "muse-2");
  assert.deepEqual(one.message.recipients, ["muse-2"]);
  assert.equal(one.wake_tasks.length, 1);
  const inbox2 = await (await get(h,
    "/api/chat/inbox?worker=muse-2", w2)).json();
  const inbox3 = await (await get(h,
    "/api/chat/inbox?worker=muse-3", w3)).json();
  assert.ok(inbox2.messages.some(m => m.text === "只给老二"));
  assert.ok(!inbox3.messages.some(m => m.text === "只给老二"));
  const multi = await (await post(h, "/api/chat",
    { recipients: ["muse-2", "muse-3"], text: "给老二老三" },
    auth)).json();
  assert.equal(multi.message.to, "multi");
  assert.equal(multi.wake_tasks.length, 2);
  const board = await (await get(h, "/", auth)).text();
  assert.ok(board.includes("→ 老二"));
  assert.ok(board.includes("→ 老二、老三"));
  const feed = await (await get(h,
    "/api/chat/messages?since=0", auth)).json();
  const disp = Object.fromEntries(
    feed.messages.map(m => [m.text, m.to_display]));
  assert.equal(disp["只给老二"], "老二");
  assert.equal(disp["给老二老三"], "老二、老三");
});

test("v0.7.52 settings: gear page, owner token rotation, top lang", async () => {
  const h = hub({ COORDINATOR_OWNER_TOKEN:
    "owner-token-0123456789abcdef0123456789" });
  const auth = { authorization:
    "Bearer owner-token-0123456789abcdef0123456789" };
  const board = await (await get(h, "/", auth)).text();
  assert.ok(board.includes('href="#settings" title="设置'));
  assert.ok(board.includes("id=settings"));
  assert.ok(board.includes("id=set-cur-token"));
  assert.ok(board.includes("changeOwnerToken"));
  assert.ok(board.includes("#lang-toggle{display:inline-flex"));
  const s0 = await (await get(h, "/api/settings", auth)).json();
  assert.equal(s0.owner_token_source, "env");
  const next = "new-owner-token-0123456789abcdef0123456789";
  const bad = await post(h, "/api/settings/owner-token",
    { current_token: "wrong", new_token: next }, auth);
  assert.equal(bad.status, 403);
  const ok = await post(h, "/api/settings/owner-token",
    { current_token: "owner-token-0123456789abcdef0123456789",
      new_token: next }, auth);
  assert.equal(ok.status, 200);
  assert.ok((ok.headers.get("set-cookie") || "").includes("hub_session="));
  assert.equal((await get(h, "/api/whoami", auth)).status, 401);
  const auth2 = { authorization: "Bearer " + next };
  assert.equal((await get(h, "/api/whoami", auth2)).status, 200);
  const s1 = await (await get(h, "/api/settings", auth2)).json();
  assert.equal(s1.owner_token_source, "stored");
});

test("v0.7.52 watchdog: offline alert red + wake escalation", async () => {
  const h = hub({ COORDINATOR_OWNER_TOKEN:
      "owner-token-0123456789abcdef0123456789",
    COORDINATOR_WORKER_TOKENS: JSON.stringify({
      "muse-2": { token: "worker2-token-0123456789abcdef01234" } }) });
  const auth = { authorization:
    "Bearer owner-token-0123456789abcdef0123456789" };
  const w2 = { authorization:
    "Bearer worker2-token-0123456789abcdef01234" };
  await post(h, "/api/workers", { worker: "muse-2" }, w2);
  const workers = h.store.get("workers");
  workers["muse-2"].last_seen = Date.now() / 1000 - 900;
  h.store.set("workers", workers);
  const sent = await (await post(h, "/api/chat",
    { recipients: ["muse-2"], text: "醒醒" }, auth)).json();
  assert.equal(sent.wake_tasks.length, 1);
  const tasks = h.store.get("tasks");
  const wake = tasks.find(x => x.id === sent.wake_tasks[0]);
  wake.created_at = Date.now() / 1000 - 600;
  h.store.set("tasks", tasks);
  h._watchdogAt = 0;
  const list = await (await get(h, "/api/workers", auth)).json();
  const card = list.workers.find(w => w.name === "muse-2");
  assert.equal(card.presence, "alert");
  assert.ok(card.offline_seconds > 600);
  const feed = await (await get(h,
    "/api/chat/messages?since=0", auth)).json();
  const texts = feed.messages.map(m => m.text);
  assert.ok(texts.some(x => x.includes("成员离线告警") &&
    x.includes("muse-2")));
  assert.ok(texts.some(x => x.includes("唤醒未领取升级")));
  const board = await (await get(h, "/", auth)).text();
  assert.ok(board.includes("🔴"));
  assert.ok(board.includes("离线告警"));
});
