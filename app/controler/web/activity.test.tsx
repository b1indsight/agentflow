import { latestChecklist } from "./taskSteps";
import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import {
  ActivitySummary,
  ActivityView,
  buildConversationRows,
  conversationProvenanceRange,
  OpenWorkerFile,
  sameActivityGroup,
} from "./activity";
import type { ActivityItem, ActivityPage } from "./types";
import {
  ACTIVITY_PROVENANCE_ROWS,
  activityIdentity,
  mergeActivityPage,
  readConversationProvenance,
  type ConversationState,
} from "./useConversation";

const ownership = {
  attempt_id: 1,
};

function record(
  key: string,
  overrides: Partial<ActivityItem> = {},
): ActivityItem {
  const body = overrides.body ?? `body ${key}`;
  return {
    key,
    version: 1,
    source: "worker",
    kind: "tool_call",
    attempt_id: 1,
    author: "assistant",
    occurred_at: "2026-10-27T00:00:00Z",
    updated_at: "2026-10-27T00:00:00Z",
    observed_at: "2026-10-27T00:00:00Z",
    title: "exec",
    body,
    body_length: Array.from(body).length,
    url: null,
    parent_key: null,
    deleted: false,
    prior: false,
    previous_version: null,
    metadata: ownership,
    ...overrides,
  };
}

function stateFor(items: ActivityItem[], snapshot = 1): ConversationState {
  const records = items.map(activityIdentity);
  return {
    records,
    items: new Map(items.map((item) => [item.key, item])),
    pages: Array.from({ length: Math.ceil(items.length / 20) }, (_, page) => ({
      cursor: page ? String(page * 20) : null,
      records: records.slice(page * 20, page * 20 + 20),
      snapshot,
      upper: records[Math.min(items.length, page * 20 + 20) - 1],
    })),
    snapshot,
    total: items.length,
    next_cursor: null,
    has_more: false,
    sources: [],
    changes: {},
    busy: false,
    error: null,
  };
}

function page(
  items: ActivityItem[],
  next_cursor: string | null = null,
  snapshot = 2,
): ActivityPage {
  return {
    items,
    snapshot,
    total: items.length,
    next_cursor,
    has_more: next_cursor !== null,
    sources: [],
    changes: {},
  };
}

function mockActivity(
  t: TestContext,
  respond: (url: URL) => ActivityPage | Promise<ActivityPage>,
) {
  const location = Object.getOwnPropertyDescriptor(globalThis, "location");
  Object.defineProperty(globalThis, "location", {
    configurable: true,
    value: { origin: "https://console.example.test" },
  });
  t.after(() => {
    if (location) Object.defineProperty(globalThis, "location", location);
    else Reflect.deleteProperty(globalThis, "location");
  });
  return t.mock.method(
    globalThis,
    "fetch",
    async (input: Parameters<typeof fetch>[0]) => {
      const result = await respond(new URL(String(input)));
      return new Response(JSON.stringify(result), { status: 200 });
    },
  );
}

test("identity projection preserves ownership values and missingness without retaining payloads", () => {
  // Body eviction must leave the same grouping inputs, without retaining large source metadata.
  const full = record("identity", {
    metadata: {
      attempt_id: 0,
      call_id: "",
      enormous: "x".repeat(4000),
    },
  });
  const identity = activityIdentity(full);
  assert.deepEqual(identity.metadata, {
    attempt_id: 0,
    call_id: "",
  });
  assert.equal(Object.hasOwn(identity.metadata, "session_generation"), false);
  assert.equal(Object.hasOwn(identity, "body"), false);
  assert.equal(Object.hasOwn(identity, "title"), false);
  assert.equal(Object.hasOwn(identity, "updated_at"), false);
  assert.notEqual(identity.metadata, full.metadata);
});

test("workflow reply copies stay out of rows and provenance without shifting raw indexes", () => {
  const result = (key: string, overrides: Partial<ActivityItem> = {}) =>
    record(key, { source: "workflow_result", kind: "message", ...overrides });
  const records = [
    result("workflow_result:12"),
    record("worker:1", { kind: "message" }),
    result("job:13:result"),
    result("notification:published", { metadata: { recipient: "user:owner" } }),
    result("notification:failed", { metadata: { recipient: null } }),
    result("job:14:result", { kind: "failure" }),
    result("scheduling:15:opened"),
    record("task", { source: "agent_task", kind: "message" }),
  ].map(activityIdentity);
  const rows = buildConversationRows(records, new Set());
  assert.deepEqual(
    rows.map((row) => row.kind === "body" && row.rawIndex),
    [1, 4, 5, 6, 7],
  );
  assert.equal(sameActivityGroup(records[3], records[4]), false);
  assert.equal(conversationProvenanceRange(records, 4), null);
  assert.deepEqual(buildConversationRows(records.slice(2, 4), new Set()), []);
});

test("command snapshots only update calls with matching ownership and call ID", () => {
  // A later session can reuse a process number. A cleared snapshot carries no exit code.
  const call = record("start", {
    body: 'text(await tools.exec_command({cmd:"npm test"}))',
    metadata: { ...ownership, call_id: "start" },
  });
  const result = record("result", {
    kind: "tool_result",
    author: "tool",
    body: '{"chunk_id":"abc","wall_time_seconds":0.3,"session_id":31910}',
    metadata: call.metadata,
  });
  const snapshot = record("status", {
    kind: "message",
    author: "developer",
    body: "<command_sessions>exited; poll to collect 31910</command_sessions>",
  });
  const cleared = record("clear", {
    kind: "message",
    author: "developer",
    body: "<command_sessions>none</command_sessions>",
  });
  const rows = (...items: ActivityItem[]) =>
    buildConversationRows(items.map(activityIdentity), new Set(["start"]));
  const status = (...items: ActivityItem[]) => {
    const row = rows(call, result, ...items)[1];
    assert.equal(row.kind, "body");
    return row.commandStatus;
  };
  // A single history update can report both live commands and uncollected exits.
  const mixed = record("mixed", {
    kind: "message",
    author: "developer",
    body: "<command_sessions>running 5383 23561 | exited; poll to collect 31910</command_sessions>",
  });
  const second = {
    ...result,
    key: "second",
    body: result.body.replace("31910", "23561"),
  };
  const history = rows(call, result, { ...call, key: "next" }, second, mixed);
  const summary = history[0];
  assert.equal(summary.kind, "summary");
  assert.equal(summary.group.snapshots, 1);
  assert.equal(summary.group.commands?.get(0)?.state, "已退出，待读取结果");
  assert.equal(summary.group.commands?.get(2)?.state, "运行中");
  assert.equal(history.at(-1)?.key, "body:mixed");
  // A snapshot merged into an earlier call must not own the next assistant message's source link.
  const message = record("intro", { kind: "message" });
  const sources = [message, call, result, mixed, message, call].map(
    activityIdentity,
  );
  assert.deepEqual(conversationProvenanceRange(sources, 0), {
    first: 0,
    last: 2,
  });
  assert.deepEqual(conversationProvenanceRange(sources, 4), {
    first: 4,
    last: 5,
  });
  assert.deepEqual(status(snapshot), {
    id: "31910",
    state: "已退出，待读取结果",
  });
  assert.deepEqual(status(cleared), { id: "31910", state: "已结束，结果未知" });
  for (const change of [{ attempt_id: 2 }]) {
    const other = { ...snapshot, metadata: { ...ownership, ...change } };
    assert.equal(status(other)?.state, "运行中");
    assert.equal(rows(call, result, other).at(-1)?.key, "summary:status");
  }
  assert.equal(
    rows(
      call,
      { ...result, metadata: { ...ownership, call_id: "other" } },
      snapshot,
    ).at(-1)?.key,
    "body:status",
  );
});

test("folded long groups have one identity-only summary and stable independent body rows", () => {
  // A tool run may exceed both the mounted-row and full-body cache budgets.
  const records = Array.from({ length: 300 }, (_, index) =>
    activityIdentity(
      record(`tool-${index}`, {
        kind: index % 2 ? "tool_result" : "tool_call",
        author: index % 2 ? "tool" : "assistant",
        metadata: { ...ownership, call_id: `call-${Math.floor(index / 2)}` },
      }),
    ),
  );
  const folded = buildConversationRows(records, new Set());
  assert.deepEqual(folded, [
    {
      kind: "summary",
      key: "summary:tool-0",
      expanded: false,
      group: {
        key: "tool-0",
        kind: "tool",
        first: 0,
        last: 299,
        calls: 150,
        results: 150,
      },
    },
  ]);
  const expanded = buildConversationRows(records, new Set(["tool-0"]));
  assert.equal(expanded.length, 301);
  assert.deepEqual(expanded[0], { ...folded[0], expanded: true });
  assert.equal(new Set(expanded.map((row) => row.key)).size, expanded.length);
  assert.deepEqual(expanded[2], {
    kind: "body",
    key: "body:tool-1",
    rawIndex: 1,
    groupKey: "tool-0",
    pairedCallKey: "tool-0",
  });
  // A reader can be in the middle of a run when refresh backfills or removes its first member.
  const earlier = activityIdentity(record("earlier-tool"));
  for (const refreshed of [
    records,
    [earlier, ...records],
    [earlier, ...records.slice(1)],
  ]) {
    const reading = buildConversationRows(refreshed, new Set(["tool-101"]));
    assert.equal(reading.length, refreshed.length + 1);
    assert.ok(reading.some((row) => row.key === "body:tool-101"));
  }
  assert.deepEqual(buildConversationRows(records, new Set()), folded);
  assert.deepEqual(conversationProvenanceRange(records, 0), {
    first: 0,
    last: 299,
  });
});

test("tool projection pairs only preceding nonempty IDs and emits every result once beside its nearest call", () => {
  // Interleaving, repeated IDs and fan-out used to move ownership with the mounted window.
  const tool = (key: string, kind: string, call_id: unknown) =>
    activityIdentity(
      record(key, {
        kind,
        author: kind === "tool_call" ? "assistant" : "tool",
        metadata: { ...ownership, call_id },
      }),
    );
  const records = [
    tool("early", "tool_result", "a"),
    tool("a1", "tool_call", "a"),
    tool("b", "tool_call", "b"),
    tool("b-result", "tool_result", "b"),
    tool("a1-result", "tool_result", "a"),
    tool("a1-more", "tool_result", "a"),
    tool("a2", "tool_call", "a"),
    tool("a2-result", "tool_result", "a"),
    tool("empty-call", "tool_call", ""),
    tool("empty-result", "tool_result", ""),
    tool("missing-result", "tool_result", undefined),
    tool("unknown-result", "tool_result", "unknown"),
  ];
  const rows = buildConversationRows(records, new Set(["early"]));
  assert.deepEqual(
    rows
      .filter((row) => row.kind === "body")
      .map((row) => [records[row.rawIndex].key, row.pairedCallKey]),
    [
      ["early", null],
      ["a1", null],
      ["a1-result", "a1"],
      ["a1-more", "a1"],
      ["b", null],
      ["b-result", "b"],
      ["a2", null],
      ["a2-result", "a2"],
      ["empty-call", null],
      ["empty-result", null],
      ["missing-result", null],
      ["unknown-result", null],
    ],
  );
  assert.equal(rows.length, records.length + 1);
});

test("identity classifiers retain cross-source operations and worker ownership and history boundaries", () => {
  const call = record("call", { metadata: { ...ownership, call_id: "a" } });
  const result = record("result", {
    kind: "tool_result",
    author: "tool",
    metadata: { ...ownership, call_id: "a" },
  });
  for (const patch of [
    { metadata: { ...ownership, attempt_id: 2, call_id: "a" } },
    { metadata: { call_id: "a" } },
    { prior: true },
    { deleted: true },
    { parent_key: "thread" },
    { source: "other" },
    { kind: "thread" },
  ] satisfies Partial<ActivityItem>[]) {
    const other = { ...result, ...patch };
    assert.equal(
      sameActivityGroup(activityIdentity(call), activityIdentity(other)),
      false,
    );
    assert.equal(
      sameActivityGroup(activityIdentity(other), activityIdentity(call)),
      false,
    );
    const rows = buildConversationRows(
      [call, other].map(activityIdentity),
      new Set([call.key, other.key]),
    );
    assert.ok(
      rows.every((row) => row.kind !== "body" || row.pairedCallKey === null),
    );
  }
  assert.equal(sameActivityGroup(call, result), true);
  assert.equal(
    sameActivityGroup(activityIdentity(call), activityIdentity(result)),
    true,
  );
  assert.equal(
    sameActivityGroup(
      record("missing", { metadata: {} }),
      record("missing-too", { metadata: {} }),
    ),
    false,
  );
  const separated = [call, record("message", { kind: "message" }), result].map(
    activityIdentity,
  );
  const turns = buildConversationRows(
    separated,
    new Set([call.key, result.key]),
  );
  assert.equal(turns.filter((row) => row.kind === "summary").length, 2);
  assert.ok(
    turns.every((row) => row.kind !== "body" || row.pairedCallKey === null),
  );
  assert.deepEqual(conversationProvenanceRange(separated, 0), {
    first: 0,
    last: 2,
  });

  const check = record("check", {
    source: "commit.check_runs:one",
    kind: "check",
    author: "bot",
    metadata: {},
  });
  const event = record("event", {
    source: "pr.timeline",
    kind: "event",
    author: "bot",
    body_length: 0,
    metadata: {},
  });
  const last = record("last", {
    source: "commit.check_runs:two",
    kind: "check",
    author: "bot",
    metadata: {},
  });
  const rows = buildConversationRows(
    [check, event, last].map(activityIdentity),
    new Set(),
  );
  assert.deepEqual(rows, [
    {
      kind: "summary",
      key: "summary:check",
      expanded: false,
      group: {
        key: "check",
        kind: "operation",
        first: 0,
        last: 2,
        calls: 0,
        results: 0,
      },
    },
  ]);
  assert.deepEqual(
    conversationProvenanceRange([check, event, last].map(activityIdentity), 0),
    { first: 0, last: 2 },
  );
  assert.equal(
    conversationProvenanceRange([check, event, last].map(activityIdentity), 1),
    null,
  );
  assert.equal(
    buildConversationRows([activityIdentity(check)], new Set())[0].kind,
    "body",
  );
  assert.equal(sameActivityGroup(check, { ...event, attempt_id: 108 }), false);
  assert.equal(sameActivityGroup(check, { ...event, body_length: 1 }), false);
  assert.equal(sameActivityGroup(check, { ...event, author: "other" }), false);
  assert.equal(sameActivityGroup(check, { ...event, source: "worker" }), false);
});

test("summary rendering needs no body while expanded result rows own only their own body and metadata", () => {
  const call = record("call", { body: "run command" });
  const result = record("result", {
    kind: "tool_result",
    author: "tool",
    body: "unique output",
    body_length: 13,
  });
  const rows = buildConversationRows(
    [call, result].map(activityIdentity),
    new Set(),
  );
  assert.equal(rows[0].kind, "summary");
  if (rows[0].kind !== "summary") return;
  const summary = renderToStaticMarkup(
    <ActivitySummary
      entry={activityIdentity(call)}
      group={rows[0].group}
      expanded={false}
      onToggle={() => assert.fail("render expanded a group")}
    />,
  );
  assert.match(summary, /工具活动/);
  assert.match(summary, /1 次调用 · 1 条结果/);
  assert.match(summary, /aria-expanded="false"/);
  assert.doesNotMatch(
    summary,
    /<pre|body call|run command|unique output|<article[^>]* hidden=/,
  );
  const resultBody = renderToStaticMarkup(
    <ActivityView entry={result} groupKey="call" pairedCallKey="call" />,
  );
  assert.equal((resultBody.match(/aria-label="工具摘要"/g) ?? []).length, 1);
  assert.match(resultBody, /<blockquote[^>]*data-paired-call="call"/);
  assert.match(resultBody, /unique output/);
  assert.doesNotMatch(
    resultBody,
    /run command|<details|hidden=""[^>]*data-entry=/,
  );
  const callBody = renderToStaticMarkup(
    <ActivityView entry={call} groupKey="call" />,
  );
  assert.match(callBody, /tool-call-name/);
  assert.doesNotMatch(callBody, /unique output/);
});

test("merged provenance labels use identity counts even when member bodies are absent", () => {
  const entry = record("first", { kind: "message" });
  const html = renderToStaticMarkup(
    <ActivityView
      entry={entry}
      provenance={{
        first: 0,
        last: 299,
        read: async () =>
          assert.fail("closed provenance must not read archive pages"),
      }}
    />,
  );
  assert.match(html, /来源信息与查询定位 · 300 条记录/);
  assert.doesNotMatch(html, /enormous|下一页来源记录/);
});

test("lazy provenance rereads only a bounded metadata page in its pinned snapshot", async (t) => {
  // A source group can outlive every cached body; opening Info must not fetch its whole history.
  const full = Array.from({ length: 45 }, (_, i) =>
    record(`record-${i}`, {
      kind: "message",
      metadata: { ...ownership, complete_source: `source-${i}` },
    }),
  );
  const state = stateFor(full, 2);
  state.items = new Map([[full[44].key, full[44]]]);
  const requested: (string | null)[] = [];
  mockActivity(t, (url) => {
    assert.equal(url.searchParams.get("snapshot"), "2");
    const cursor = url.searchParams.get("cursor");
    requested.push(cursor);
    const start = Number(cursor ?? 0);
    return page(
      full.slice(start, start + 20),
      start + 20 < full.length ? String(start + 20) : null,
    );
  });
  const result = await readConversationProvenance(
    42,
    state,
    { first: 18, last: 44 },
    0,
    new AbortController().signal,
  );
  assert.deepEqual(requested, [null, "20"]);
  assert.equal(result.items.length, ACTIVITY_PROVENANCE_ROWS);
  assert.equal(result.total, 27);
  assert.equal(result.next_offset, 20);
  assert.equal(result.items[0].key, "record-18");
  assert.equal(result.items[19].metadata.complete_source, "source-37");
  assert.equal(Object.hasOwn(result.items[0], "body"), false);
  assert.equal(state.items.size, 1);
  requested.length = 0;
  const tail = await readConversationProvenance(
    42,
    state,
    { first: 18, last: 44 },
    20,
    new AbortController().signal,
  );
  assert.deepEqual(requested, ["20", "40"]);
  assert.equal(tail.items.length, 7);
  assert.equal(tail.next_offset, null);
  assert.equal(tail.items[6].key, "record-44");
});

test("paging up after a refresh moves corrected records without duplicating them", () => {
  // A timestamp correction moves b from the loaded tail into the skipped history.
  const before = stateFor([record("b"), record("c")]);
  before.pages[0].cursor = "A";
  const wanted = new Set<string>();
  const refreshed = mergeActivityPage(
    before,
    { ...page([record("d")], "D"), has_more: false },
    "C",
    wanted,
  );
  const earlier = mergeActivityPage(
    refreshed,
    page([record("b"), record("a")]),
    null,
    wanted,
    "previous",
  );
  assert.deepEqual(
    earlier.records.map((entry) => entry.key),
    ["b", "a", "c", "d"],
  );
  assert.equal(earlier.next_cursor, "D");
  assert.equal(earlier.pages[0].cursor, null);
});

test("backfilled history can span two reads without losing its old end or duplicating the new tail", () => {
  // x and y arrived late; z is already in the new tail when we revisit the old (a,c] range.
  const a = record("a"),
    b = record("b"),
    c = record("c"),
    z = record("z");
  const x = record("a-1"),
    y = record("a-2");
  const wanted = new Set<string>();
  const before = stateFor([a, b, c]);
  let s = mergeActivityPage(
    before,
    { ...page([z], "Z"), has_more: false },
    "C",
    wanted,
  );
  s = mergeActivityPage(s, page([a, x, y], "Y"), null, wanted, s.pages[0]);
  s = mergeActivityPage(s, page([b, c, z], "Z"), "Y", wanted, s.pages[1]);
  assert.deepEqual(
    s.records.map((i) => i.key),
    ["a", "a-1", "a-2", "b", "c", "z"],
  );
  assert.equal(s.next_cursor, "Z");
  assert.equal(s.has_more, false);
});

test("GitHub and Agent content cannot inject HTML or unsafe destinations", () => {
  // Reviews, tool output and identity attributes all carry untrusted repository text.
  const payload =
    '\"><img src=x onerror="alert(1)"><script>alert(2)</script>&\n\n' +
    '<svg onload="alert(3)"></svg>\n\n' +
    "[危险](javascript:alert%281%29)\n\n![图片](javascript:alert%281%29)\n\n" +
    "![内联图片](data:image/svg+xml;base64,PHN2Zz4=)\n\n![邮件](mailto:owner@example.test)";
  const kinds = [
    "comment",
    "message",
    "tool_call",
    "tool_result",
    "event",
    "check",
  ];
  for (const kind of kinds) {
    const html = renderToStaticMarkup(
      <ActivityView
        entry={
          {
            key: payload,
            version: 1,
            attempt_id: null,
            author: payload,
            occurred_at: "2026-10-17T00:00:00Z",
            updated_at: "2026-10-17T00:00:00Z",
            observed_at: "2026-10-17T00:00:00Z",
            source: payload,
            kind,
            title: payload,
            body: payload,
            body_length: payload.length,
            url: null,
            parent_key: null,
            deleted: false,
            prior: false,
            previous_version: null,
            metadata: {
              name: payload,
              workflow_name: payload,
              status: payload,
            },
          } satisfies ActivityItem
        }
      />,
    );
    assert.doesNotMatch(html, /<img|<script|data-entry="">/);
    assert.match(html, /&lt;img/);
    assert.match(html, /&quot;/);
    assert.match(html, /&amp;/);
    assert.match(html, /&quot;&gt;&lt;img/);
    assert.match(html, /&lt;svg onload=/);
    assert.doesNotMatch(html, /href="javascript:|<iframe|<svg[^>]*onload=/);
    assert.doesNotMatch(html, /已编辑|查看历史版本/);
  }
});

test("Markdown destinations use the message source, never the console origin", () => {
  // Archived GitHub comments commonly contain root-, path-, query- and fragment-relative links.
  const body = [
    "[相关](/owner/agentflow/issues/7)",
    "[同级](../pull/98)",
    "[查询](?page=2)",
    "[片段](#issuecomment-456)",
    "[外部](https://example.test/guide)",
    "[邮件](mailto:owner@example.test)",
    "[危险](javascript:alert%281%29)",
    "![相对图片](../assets/status.svg)",
    "![危险图片](javascript:alert%281%29)",
    '![截图](https://example.test/assets/preview "运行截图")',
    "[图片链接](https://example.test/result.WEBP?token=signed#preview)",
    "http://example.test/plain.png",
    "[文档查询](https://example.test/guide?file=example.png)",
    "`https://example.test/code.png`",
    "[![小图](https://example.test/small.gif)](https://example.test/full.png)",
  ].join("\n\n");
  const entry: ActivityItem = {
    key: "source-links",
    version: 1,
    attempt_id: 1,
    author: "owner",
    occurred_at: "2026-10-20T00:00:00Z",
    updated_at: "2026-10-20T00:00:00Z",
    observed_at: "2026-10-20T00:00:00Z",
    source: "pr.comments",
    kind: "comment",
    title: "评论",
    body,
    body_length: body.length,
    url: "https://github.com/owner/agentflow/issues/85#issuecomment-123",
    parent_key: null,
    deleted: false,
    prior: false,
    previous_version: null,
    metadata: {},
  };
  const html = renderToStaticMarkup(<ActivityView entry={entry} />);
  for (const destination of [
    "https://github.com/owner/agentflow/issues/7",
    "https://github.com/owner/agentflow/pull/98",
    "https://github.com/owner/agentflow/issues/85?page=2",
    "https://github.com/owner/agentflow/issues/85#issuecomment-456",
    "https://example.test/guide",
    "mailto:owner@example.test",
    "https://example.test/result.WEBP?token=signed#preview",
    "http://example.test/plain.png",
    "https://example.test/guide?file=example.png",
    "https://example.test/full.png",
  ])
    assert.ok(html.includes(`href="${destination}"`), destination);
  for (const destination of [
    "https://github.com/owner/agentflow/assets/status.svg",
    "https://example.test/assets/preview",
    "https://example.test/result.WEBP?token=signed#preview",
    "http://example.test/plain.png",
    "https://example.test/small.gif",
  ])
    assert.ok(html.includes(`src="${destination}"`), destination);
  assert.equal((html.match(/<img /g) ?? []).length, 5);
  assert.equal((html.match(/loading="lazy"/g) ?? []).length, 5);
  assert.equal((html.match(/referrerPolicy="no-referrer"/g) ?? []).length, 5);
  assert.match(html, /alt="截图" title="运行截图"/);
  assert.doesNotMatch(html, /(?:href|src)="javascript:|<a[^>]*><a/);

  for (const url of [null, "invalid source"]) {
    const withoutSource = renderToStaticMarkup(
      <ActivityView entry={{ ...entry, url }} />,
    );
    assert.doesNotMatch(withoutSource, /href="(?:\/|\.\.|\?|#)/);
    assert.match(withoutSource, /href="https:\/\/example.test\/guide"/);
    assert.match(withoutSource, /相关/);
    assert.match(withoutSource, /图片：相对图片/);
    assert.doesNotMatch(withoutSource, /src="https:\/\/github.com/);
  }
});

test("tool results expose standalone recording links without rendering arbitrary Markdown", (t) => {
  mockActivity(t, () => assert.fail("rendering must not fetch a file"));
  const path = `/api/files/${"a".repeat(32)}#name=${"b".repeat(64)}.mp3`;
  const body = `[untrusted](https://example.test)\n${path}\ntext ${path}`;
  const entry = record("audio", {
    kind: "tool_result",
    author: "tool",
    body,
    body_length: body.length,
  });
  const render = (value: "history-only" | (() => void)) =>
    renderToStaticMarkup(
      <OpenWorkerFile value={value}>
        <ActivityView entry={entry} groupKey="call" pairedCallKey="call" />
      </OpenWorkerFile>,
    );
  const html = render(() => assert.fail("rendering activated a link"));
  assert.equal((html.match(/<a /g) ?? []).length, 1);
  assert.ok(html.includes(`href="${path}"`));
  assert.doesNotMatch(render("history-only"), /<a /);
});

test("only original worker file destinations become detail actions before relative URL resolution", (t) => {
  mockActivity(t, () => assert.fail("rendering must not fetch a file"));
  const id = "0123456789abcdef0123456789abcdef";
  const path = `/api/files/${id}`;
  const body = [
    `[文件](${path})`,
    `![图片](https://console.example.test${path})`,
    `[规范化路径](/other/..${path})`,
    `![非文件入口](https://console.example.test${path}?raw=1#name=bad%2Fname.png)`,
    "![外部图片](https://images.example.test/preview.png)",
    "[普通相对](../guide.md)",
  ].join("\n\n");
  const render = (source: string, url: string | null) =>
    renderToStaticMarkup(
      <OpenWorkerFile value={() => assert.fail("rendering activated a link")}>
        <ActivityView
          entry={record("files", { kind: "message", body, source, url })}
        />
      </OpenWorkerFile>,
    );
  for (const url of [
    null,
    "https://console.example.test/messages/1",
    "https://github.com/owner/repo/issues/1",
  ]) {
    const html = render("worker", url);
    const anchors = html.match(/<a\b[^>]*>[^<]*<\/a>/g) ?? [];
    for (const label of ["文件", "图片：图片"]) {
      const anchor = anchors.find((anchor) => anchor.endsWith(`>${label}</a>`));
      assert.ok(anchor, label);
      assert.doesNotMatch(anchor, /target=/);
    }
    const normalized = anchors.find((anchor) =>
      anchor.endsWith(">规范化路径</a>"),
    );
    assert.match(normalized ?? "", /target="_blank"/);
    assert.equal((html.match(/<img /g) ?? []).length, 1);
    assert.match(html, /<img src="https:\/\/images.example.test\/preview.png"/);
    assert.doesNotMatch(html, /<img[^>]*src="https:\/\/console.example.test/);
  }
  const github = render(
    "pr.comments",
    "https://github.com/owner/repo/issues/1",
  );
  assert.match(
    github,
    new RegExp(`href="https://github.com${path}" target="_blank"`),
  );
  assert.match(github, /href="https:\/\/github.com\/owner\/repo\/guide.md"/);
  assert.doesNotMatch(github, /<img[^>]*src="https:\/\/console.example.test/);
});

test("CI checks show workflow, job and status beside the app without hiding summaries", () => {
  // Checks have app identity and job names; completed alone would hide success versus failure.
  const check: ActivityItem = {
    key: "check-1",
    version: 1,
    attempt_id: null,
    source: "commit.check_runs:head",
    kind: "check",
    author: "GitHub Actions",
    title: "check (3.10)",
    occurred_at: "2026-10-20T06:49:33Z",
    updated_at: "2026-10-20T06:49:33Z",
    observed_at: "2026-10-20T06:49:33Z",
    body: "检查通过",
    body_length: 4,
    url: null,
    parent_key: null,
    deleted: false,
    prior: false,
    previous_version: null,
    metadata: {
      workflow_name: "CI",
      status: "completed",
      conclusion: "success",
    },
  };
  const html = renderToStaticMarkup(<ActivityView entry={check} />);
  assert.match(
    html,
    /class="event-action">CI: check \(3\.10\): success<\/span>/,
  );
  assert.doesNotMatch(html, /class="message-title"/);
  assert.match(html, /检查通过/);
  for (const [metadata, label] of [
    [
      { workflow_name: "CI", conclusion: "failure" },
      "CI: check (3.10): failure",
    ],
    [{ workflow_name: "CI", status: "queued" }, "CI: check (3.10): queued"],
    [
      { workflow_name: "Release", status: "in_progress", conclusion: "" },
      "Release: check (3.10): in_progress",
    ],
    [
      { status: "completed", conclusion: "cancelled" },
      "未知工作流: check (3.10): cancelled",
    ],
    [{}, "未知工作流: check (3.10): unknown"],
  ] satisfies [ActivityItem["metadata"], string][]) {
    const markup = renderToStaticMarkup(
      <ActivityView entry={{ ...check, metadata }} />,
    );
    assert.ok(markup.includes(`class="event-action">${label}</span>`), label);
  }
});

test("nested checklist validation covers each descendant and preserves display order", async () => {
  const metadata = { ...ownership, call_id: "nested" };
  const leaf = { title: "Reject empty input", status: "done" };
  const parent = { title: "Validate input", status: "in_progress" };
  const sibling = { title: "Run tests", status: "pending" };
  async function read(children: unknown, total = 4, done = 1) {
    const steps = [{ ...parent, children }, sibling];
    const state = stateFor([
      record("call", {
        title: "update_steps",
        body: JSON.stringify({ steps }),
        metadata,
      }),
      record("result", {
        kind: "tool_result",
        author: "tool",
        body: JSON.stringify({ changed: true, total, done }),
        metadata,
      }),
    ]);
    return latestChecklist(
      42,
      1,
      state.records,
      state.items,
      undefined,
      new AbortController().signal,
    );
  }
  const middle = { title: "Check missing fields", status: "in_progress" };
  const children = [{ ...middle, children: [leaf] }];
  assert.deepEqual((await read(children))?.steps, [
    parent,
    { ...middle, depth: 1 },
    { ...leaf, depth: 2 },
    sibling,
  ]);
  assert.equal(await read(children, 2, 0), undefined);
  assert.equal(await read(children, 4, 0), undefined);
  assert.equal(await read(null, 2, 0), undefined);
  for (const extra of [{ status: "unknown" }, { title: " " }, { depth: 3 }])
    assert.equal(
      await read([{ ...middle, children: [{ ...leaf, ...extra }] }]),
      undefined,
    );
});

test("a confirmed checklist survives later turns and page eviction in the same attempt", async () => {
  const metadata = { ...ownership, call_id: "one" };
  const steps = [{ title: "check", status: "in_progress" }];
  const call = record("call", {
    title: "update_steps",
    body: JSON.stringify({ steps }),
    metadata,
  });
  const result = record("result", {
    kind: "tool_result",
    author: "tool",
    body: JSON.stringify({ changed: false, total: 1, done: 0 }),
    metadata,
  });
  const signal = new AbortController().signal;
  const read = (state: ConversationState) =>
    latestChecklist(42, 1, state.records, state.items, state.checklist, signal);
  const before = stateFor([call]);
  assert.equal(await read(before), undefined);
  const after = mergeActivityPage(before, page([result]), null, new Set());
  const confirmed = await read(after);
  assert.deepEqual(confirmed?.steps, steps);
  after.items.clear();
  after.checklist = confirmed;
  assert.equal(await read(after), confirmed);
  for (const extra of [
    { body: "invalid", body_length: 7 },
    { metadata: { ...metadata, attempt_id: 2 } },
    { metadata: { ...metadata, call_id: "other" } },
    { body: JSON.stringify({ changed: false, total: 1, done: 1 }) },
  ])
    assert.equal(
      await read(stateFor([call, { ...result, ...extra }])),
      undefined,
    );
  const newer = record("newer", {
    title: "update_steps",
    body: '{"steps":[]}',
    metadata: { ...metadata, call_id: "two" },
  });
  const clear = record("clear", {
    kind: "tool_result",
    author: "tool",
    body: '{"changed":true,"total":0,"done":0}',
    metadata: newer.metadata,
  });
  const cleared = stateFor([newer, clear]);
  const backfill = mergeActivityPage(
    cleared,
    page([call, result], null, 1),
    null,
    new Set(),
    "previous",
  );
  assert.deepEqual((await read(backfill))?.steps, []);
  assert.deepEqual(
    (
      await read(
        stateFor([
          call,
          result,
          newer,
          { ...clear, body: "failed", body_length: 6 },
        ]),
      )
    )?.steps,
    steps,
  );
  const resumed = stateFor([
    call,
    result,
    record("user", { kind: "message", author: "user" }),
  ]);
  assert.deepEqual((await read(resumed))?.steps, steps);
  assert.equal(
    await latestChecklist(
      42,
      2,
      resumed.records,
      resumed.items,
      confirmed,
      signal,
    ),
    undefined,
  );
});
