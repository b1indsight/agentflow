import assert from "node:assert/strict";
import { after, test } from "node:test";
import {
  ApiError,
  createFailure,
  getActivity,
  getContent,
  getDiff,
  getFlow,
  getFlowTargets,
  getThread,
  roundFailureMessage,
  subscribeFlowEvents,
} from "./api";
import type { ActivityPage, ContentPage } from "./types";

test("quota refuses creation and resume with a recovery action", () => {
  const error = new ApiError("flow_quota_exceeded", 409);
  const message = "全局未归档 Flow 已达上限，请等待任务归档后重试。";
  assert.deepEqual(createFailure(error), { unknown: false, message });
  assert.equal(roundFailureMessage("resume", error), message);

  const isolation = new ApiError("flow_quota_requires_read_committed", 409);
  assert.equal(createFailure(isolation).unknown, false);
  assert.match(createFailure(isolation).message, /READ COMMITTED/);
  assert.equal(
    roundFailureMessage("resume", isolation),
    createFailure(isolation).message,
  );
});

Object.defineProperty(globalThis, "location", {
  configurable: true,
  value: new URL("https://console.test"),
});
after(() => Reflect.deleteProperty(globalThis, "location"));

test("Flow events revalidate only the open detail and ready restores snapshots", async (t) => {
  // Users navigate between Flows on the same stream, including across a lost replay cursor.
  const previous = Object.getOwnPropertyDescriptor(globalThis, "EventSource");
  Object.defineProperty(globalThis, "EventSource", {
    configurable: true,
    value: class extends EventTarget {},
  });
  t.after(() => {
    if (previous) Object.defineProperty(globalThis, "EventSource", previous);
    else Reflect.deleteProperty(globalThis, "EventSource");
  });
  let open: number | null = 42;
  let snapshots = 0;
  const invalidations: (number | undefined)[] = [];
  const statuses: number[] = [];
  const finished: number[] = [];
  const usage: (number | undefined)[] = [];
  const totals: (number | undefined)[] = [];
  const reads: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: URL) => {
    reads.push(url.pathname + url.search);
    return Response.json({});
  });
  const events = subscribeFlowEvents({
    openFlowId: () => open,
    isWaitingFor: (id) => open === 7 && id === 8,
    refreshList: () => snapshots++,
    invalidateList: (id) => invalidations.push(id),
    onUsage: (snapshot) => {
      usage.push(snapshot.windows.get("codex:w")?.[0].used_percent);
      totals.push(snapshot.attempts[7]?.tokens?.total_tokens);
    },
    refreshDetail: () => {
      void getFlow(open!, undefined, false);
    },
    applyStatus: (id) => statuses.push(id),
    onJobFinished: (id) => finished.push(id),
  });
  const send = (type: string, id: number, payload: object) =>
    events.dispatchEvent(
      new MessageEvent(type, {
        data: JSON.stringify({ flow_id: id, payload }),
      }),
    );
  send("flow.status.v1", 7, { status: { lifecycle: "blocked" } });
  assert.deepEqual(statuses, [7]);
  assert.deepEqual(reads, []);
  send("flow.job.finished.v2", 42, { status: null });
  open = 7;
  send("flow.detail.v1", 42, {});
  send("flow.detail.v1", 7, {});
  send("flow.detail.v1", 8, {});
  assert.deepEqual(invalidations, [7, 42, undefined, undefined, undefined]);
  const window = {
    used_percent: 5,
    window_minutes: 300,
    resets_at: 2100000000,
  };
  events.dispatchEvent(
    new MessageEvent("ready", {
      data: JSON.stringify({
        agent_usage: { "codex:w": [window] },
        attempt_usage: {
          7: { quota_key: "codex:w", tokens: { total_tokens: 10 } },
        },
      }),
    }),
  );
  open = null;
  events.dispatchEvent(
    new MessageEvent("agent.usage.v1", {
      data: JSON.stringify({
        quota_key: "agy-gemini:w",
        attempt_id: 9,
        windows: [{ ...window, used_percent: 78 }],
      }),
    }),
  );
  for (const attempt_id of [8, 7]) {
    events.dispatchEvent(
      new MessageEvent("agent.usage.v1", {
        data: JSON.stringify({
          quota_key: "codex:w",
          attempt_id,
          tokens: { total_tokens: 20 },
        }),
      }),
    );
  }
  // A restarted controller has no snapshots. Forget readings from the old stream.
  events.dispatchEvent(new MessageEvent("ready", { data: "{}" }));
  assert.deepEqual(finished, [42]);
  assert.deepEqual(usage, [5, 5, 5, 5, undefined]);
  assert.deepEqual(totals, [10, 10, 10, 20, undefined]);
  assert.deepEqual(reads, [
    "/api/flows/7?sync=false",
    "/api/flows/7?sync=false",
    "/api/flows/7?sync=false",
  ]);
  assert.equal(snapshots, 2);
});

test("project pickers share their first page until explicitly refreshed", async (t) => {
  // Settings and the create dialog read the same directory, but later cursors are distinct pages.
  let reads = 0;
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({
      items: [{ repo: `repo-${++reads}`, installation_id: 1 }],
      next_cursor: "p2",
      has_more: true,
    }),
  );
  const signal = new AbortController().signal;
  const firstRepo = async (cursor: string | null, refresh = false) =>
    (await getFlowTargets(cursor, signal, refresh)).items[0].repo;
  assert.equal(await firstRepo(null), "repo-1");
  assert.equal(await firstRepo("p2"), "repo-2");
  assert.equal(await firstRepo(null), "repo-1");
  assert.equal(await firstRepo(null, true), "repo-3");
  assert.equal(await firstRepo(null), "repo-3");
});

const content: ContentPage = {
  key: "entry",
  version: 2,
  text: "正文",
  total: 2,
  next_offset: null,
  previous_version: 1,
};
const replies: ActivityPage = {
  items: [],
  snapshot: 2,
  total: 0,
  next_cursor: null,
  has_more: false,
  sources: [],
  changes: {},
};

test("session reads reuse complete identities, while refresh always reaches the server", async (t) => {
  // The same entry can occur in another Flow, version, segment or pinned reply snapshot.
  const fetch = t.mock.method(globalThis, "fetch", async (url: URL) =>
    Response.json(url.pathname.endsWith("/content") ? content : replies),
  );
  const reads = [
    () => getContent(1, "entry", 2, 0, 20),
    () => getContent(2, "entry", 2, 0, 20),
    () => getContent(1, "other", 2, 0, 20),
    () => getContent(1, "entry", 3, 0, 20),
    () => getContent(1, "entry", 2, 1, 20),
    () => getContent(1, "entry", 2, 0, 10),
    () => getDiff(1, "entry", 2),
    () => getDiff(1, "entry", 3),
    () => getThread(1, "entry", null, 2),
    () => getThread(2, "entry", null, 2),
    () => getThread(1, "other", null, 2),
    () => getThread(1, "entry", "next", 2),
    () => getThread(1, "entry", null, 3),
  ];
  for (const [i, read] of reads.entries()) {
    const first = await read();
    assert.deepEqual(await read(), first);
    assert.equal(fetch.mock.callCount(), i + 1);
  }
  await getActivity(1, { refresh: true, since: 2 });
  await getActivity(1, { refresh: true, since: 2 });
  assert.equal(fetch.mock.callCount(), reads.length + 2);
});

test("failed and aborted reads do not poison the session cache", async (t) => {
  // Navigation can abort even after fetch resolves; a later mount must still be able to retry.
  const controller = new AbortController();
  let outcome = "failure";
  const fetch = t.mock.method(globalThis, "fetch", async () => {
    if (outcome === "failure") return new Response(null, { status: 502 });
    if (outcome === "abort") controller.abort();
    return Response.json(content);
  });
  const read = (signal?: AbortSignal) =>
    getContent(10, "entry", 2, 0, 20, signal);
  await assert.rejects(read(), { status: 502 });
  outcome = "abort";
  await assert.rejects(read(controller.signal), { name: "AbortError" });
  outcome = "success";
  assert.deepEqual(await read(), content);
  assert.deepEqual(await read(), content);
  await assert.rejects(read(controller.signal), { name: "AbortError" });
  assert.equal(fetch.mock.callCount(), 3);
});

test("an aborted overlapping read cannot replace another caller's cached response", async (t) => {
  // A row can remount before its old fetch settles; its cancelled result must not win the cache race.
  const pending: Array<(response: Response) => void> = [];
  const fetch = t.mock.method(
    globalThis,
    "fetch",
    () => new Promise<Response>((resolve) => pending.push(resolve)),
  );
  const controller = new AbortController();
  const read = (signal?: AbortSignal) =>
    getContent(30, "entry", 2, 0, 20, signal);
  const oldRead = read(controller.signal);
  const newRead = read();
  const aborted = assert.rejects(oldRead, { name: "AbortError" });
  controller.abort();
  pending[1](Response.json(content));
  assert.deepEqual(await newRead, content);
  pending[0](Response.json({ ...content, text: "已取消的响应" }));
  await aborted;
  assert.deepEqual(await read(), content);
  assert.equal(fetch.mock.callCount(), 2);
});

test("session response caches evict least-recently-used data and can reread it", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async (url: URL) =>
    Response.json(url.pathname.endsWith("/content") ? content : replies),
  );
  // Scrolling many segments/threads must not retain every response for the page's lifetime.
  for (const [capacity, read] of [
    [64, (i: number) => getContent(20, "entry", 2, i, 20)],
    [12, (i: number) => getThread(20, `thread-${i}`, null, 2)],
  ] as const) {
    for (let i = 0; i < capacity; i++) await read(i);
    const before = fetch.mock.callCount();
    await read(0);
    await read(capacity);
    await read(0);
    assert.equal(fetch.mock.callCount(), before + 1);
    await read(1);
    assert.equal(fetch.mock.callCount(), before + 2);
  }
});

test("response byte budgets include Unicode payloads and metadata without rejecting oversized reads", async (t) => {
  const largeContent = { ...content, text: "中".repeat(1024 * 1024) };
  const oversized = { ...content, text: "中".repeat(2 * 1024 * 1024) };
  const largeReplies: ActivityPage = {
    ...replies,
    sources: [
      {
        source: "worker",
        status: "partial",
        reason: "😀".repeat(256 * 1024),
        last_success_at: null,
        limitations: [],
      },
    ],
  };
  const fetch = t.mock.method(globalThis, "fetch", async (url: URL) =>
    Response.json(
      url.searchParams.get("key") === "oversized"
        ? oversized
        : url.pathname.endsWith("/content")
          ? largeContent
          : largeReplies,
    ),
  );
  // Two entries fit the count caps, but exceed each cache's byte budget once metadata is counted.
  for (const read of [
    (i: number) => getContent(40, `entry-${i}`, 2, 0, 20),
    (i: number) => getThread(40, `thread-${i}`, null, 2),
  ]) {
    const before = fetch.mock.callCount();
    await read(0);
    await read(1);
    await read(1);
    assert.equal(fetch.mock.callCount(), before + 2);
    await read(0);
    assert.equal(fetch.mock.callCount(), before + 3);
  }
  const before = fetch.mock.callCount();
  for (let i = 0; i < 2; i++)
    assert.deepEqual(await getDiff(40, "oversized", 2), oversized);
  await getContent(40, "entry-0", 2, 0, 20);
  assert.equal(fetch.mock.callCount(), before + 2);
});
