import { expect, type Locator, type Page, type Route } from "@playwright/test";
import type {
  ActivityItem,
  ActivityPage,
  ContentPage,
  FlowDetail,
  FlowSummary,
  Phase,
} from "../types";

export const now = "2026-10-17T12:00:00Z";
export const atOffset = (ms: number) =>
  new Date(Date.parse(now) + ms).toISOString();
export const artifactRoot =
  process.env.PLAYWRIGHT_ARTIFACT_DIR ?? "../../../.amp/in/artifacts";

const allPhases: readonly Phase[] = [
  "queued",
  "running",
  "review",
  "blocked",
  "archived",
];

export const countsOf = (
  overrides: Partial<Record<Phase, number>> = {},
): Record<Phase, number> => ({
  queued: 0,
  running: 0,
  review: 0,
  blocked: 0,
  archived: 0,
  ...overrides,
});

export const phaseCounts = (
  items: Pick<FlowSummary, "phase">[],
): Record<Phase, number> =>
  Object.fromEntries(
    allPhases.map((p) => [p, items.filter((item) => item.phase === p).length]),
  ) as Record<Phase, number>;

export const flow: FlowSummary &
  Pick<
    FlowDetail,
    "task_content" | "workspace_diff" | "current_attempt_coding_agent"
  > = {
  id: 42,
  history_only: false,
  repo: "owner/agentflow",
  issue_number: 85,
  issue_url: "https://example.test/issues/85",
  task_content: null,
  workspace_diff: null,
  title: "真实 DTO Flow",
  pr_number: 87,
  pr_url: "https://example.test/pulls/87",
  lifecycle: "running",
  phase: "running",
  action: "正在验证",
  worker_id: "worker-1",
  worker_historical: false,
  revision_cycles: 1,
  branch: "flow/85",
  created_at: now,
  updated_at: now,
  current_attempt_id: 73,
  current_attempt_coding_agent: "codex",
  attempt_started_at: now,
  archive_reason: null,
  archive_summary: null,
  archived_at: null,
  state_version: 2,
};

export const flowDetail: FlowDetail = {
  ...flow,
  reason: "真实原因",
  next_condition: "真实条件",
  sources: [],
};

export const blockedFlow: FlowDetail = {
  ...flowDetail,
  lifecycle: "blocked",
  phase: "blocked",
  action: "execution_failed",
  reason: "执行受阻",
  next_condition: "修复受阻原因后重试",
};

export const archivedFlow: FlowDetail = {
  ...blockedFlow,
  lifecycle: "archived",
  phase: "archived",
  action: "archived",
  archive_reason: "succeeded",
  archive_summary: "已完成实现并通过验证。",
  attempt_started_at: "2026-10-17T13:00:00Z",
  archived_at: "2026-10-17T14:30:00Z",
  updated_at: "2026-10-17T14:30:00Z",
  worker_historical: true,
  reason: "本次执行已归档",
  next_condition: "如需继续，请重新开工",
};

export const flowItem = (overrides: Partial<FlowDetail> = {}): FlowDetail => ({
  ...flowDetail,
  ...overrides,
});

export const activity: ActivityItem = {
  key: "comment-1",
  version: 2,
  attempt_id: null,
  source: "github",
  kind: "comment",
  occurred_at: now,
  updated_at: now,
  observed_at: now,
  author: "owner",
  title: "评论",
  body: "真实活动正文",
  body_length: 6,
  url: null,
  parent_key: null,
  deleted: false,
  prior: false,
  previous_version: 1,
  metadata: {},
};

export function activityItem(
  overrides: Partial<ActivityItem> = {},
): ActivityItem {
  const body = overrides.body ?? activity.body;
  return {
    ...activity,
    previous_version: null,
    ...overrides,
    body,
    body_length: overrides.body_length ?? Array.from(body).length,
  };
}

export const workerMsg = (
  key: string,
  body: string,
  overrides: Partial<ActivityItem> = {},
): ActivityItem =>
  activityItem({
    key,
    source: "worker",
    author: "assistant",
    kind: "message",
    title: "message",
    body,
    ...overrides,
  });

export const toolCall = (
  key: string,
  title: string,
  body: string,
  overrides: Partial<ActivityItem> = {},
): ActivityItem => {
  const { metadata, ...rest } = overrides;
  return activityItem({
    key,
    source: "worker",
    author: "assistant",
    kind: "tool_call",
    title,
    body,
    ...rest,
    metadata: { call_id: key, ...metadata },
  });
};

export const toolResult = (
  key: string,
  body: string,
  callId?: string | null,
  overrides: Partial<ActivityItem> = {},
): ActivityItem => {
  const { metadata, ...rest } = overrides;
  return activityItem({
    key,
    source: "worker",
    author: "tool",
    kind: "tool_result",
    title: "tool_result",
    body,
    ...rest,
    metadata: { ...(callId != null ? { call_id: callId } : {}), ...metadata },
  });
};

export const githubComment = (
  key: string,
  body: string,
  overrides: Partial<ActivityItem> = {},
): ActivityItem =>
  activityItem({
    key,
    source: "github",
    kind: "comment",
    title: "评论",
    body,
    ...overrides,
  });

export const pageOf = <T, E extends Record<string, unknown> = {}>(
  items: T[],
  extra?: E,
) => ({ items, next_cursor: null as string | null, has_more: false, ...extra });

export const flowsPage = (
  items: FlowSummary[],
  extra: {
    counts?: Record<Phase, number>;
    next_cursor?: string | null;
    has_more?: boolean;
  } = {},
) => ({
  items,
  counts: extra.counts ?? phaseCounts(items),
  next_cursor: extra.next_cursor ?? null,
  has_more: extra.has_more ?? false,
});

/** Scenarios own the records and request gates; only the 20-record page bookkeeping is shared. */
export function activityPage(
  items: ActivityItem[],
  start: number,
  total: number,
  snapshot = 2,
  extra: Partial<ActivityPage> = {},
): ActivityPage {
  const next = start + items.length;
  return {
    items,
    snapshot,
    total,
    next_cursor: next ? String(next) : null,
    has_more: next < total,
    sources: [],
    changes: {},
    ...extra,
  };
}

export const singleActivityPage = (
  items: ActivityItem[],
  extra: Partial<ActivityPage> = {},
): ActivityPage => ({
  items,
  next_cursor: null,
  has_more: false,
  snapshot: 2,
  total: items.length,
  sources: [],
  changes: {},
  ...extra,
});

export function activityAfter(
  url: string,
  items: ActivityItem[],
  snapshot = 2,
) {
  const start = Number(new URL(url).searchParams.get("cursor") ?? 0);
  return activityPage(
    items.slice(start, start + 20),
    start,
    items.length,
    snapshot,
  );
}

export const contentPage = (
  key: string,
  text: string,
  extra: Partial<ContentPage> = {},
): ContentPage => ({
  key,
  version: 2,
  previous_version: null,
  text,
  next_offset: null,
  total: Array.from(text).length,
  ...extra,
});

export function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export function collectPageErrors(page: Page) {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  return errors;
}

export const artifactPath = (name: string) =>
  `${artifactRoot}/${name.endsWith(".png") ? name : `${name}.png`}`;

export function shot(
  target: Page,
  name: string,
  options?: Omit<Parameters<Page["screenshot"]>[0], "path">,
): Promise<Buffer>;
export function shot(
  target: Locator,
  name: string,
  options?: Omit<Parameters<Locator["screenshot"]>[0], "path">,
): Promise<Buffer>;
export function shot(
  target: Page | Locator,
  name: string,
  options?: Record<string, unknown>,
) {
  return target.screenshot({ path: artifactPath(name), ...options });
}

export function mockJson(
  page: Page,
  pattern: string | RegExp,
  handler: (url: URL, route: Route) => unknown | Promise<unknown>,
  status?: number,
): Promise<void>;
export function mockJson(
  page: Page,
  pattern: string | RegExp,
  body: object | string | number | boolean | null,
  status?: number,
): Promise<void>;
export async function mockJson(
  page: Page,
  pattern: string | RegExp,
  body: unknown,
  status = 200,
) {
  await page.route(pattern, async (route) => {
    if (typeof body !== "function")
      return route.fulfill({ status, json: body });
    const result = await (
      body as (url: URL, route: Route) => unknown | Promise<unknown>
    )(new URL(route.request().url()), route);
    if (result !== undefined) return route.fulfill({ status, json: result });
  });
}

type MockActivityResult =
  | (Omit<ActivityPage, "changes"> & {
      changes?: Record<string, number | undefined>;
    })
  | void;

export function mockActivity(
  page: Page,
  handler:
    | ActivityItem[]
    | ActivityPage
    | ((
        url: URL,
        route: Route,
      ) => MockActivityResult | Promise<MockActivityResult>),
  flowId = 42,
) {
  return page.route(`**/api/flows/${flowId}/activity?**`, async (route) => {
    if (Array.isArray(handler))
      return route.fulfill({ json: singleActivityPage(handler) });
    if (typeof handler !== "function") return route.fulfill({ json: handler });
    const result = await handler(new URL(route.request().url()), route);
    if (result !== undefined) return route.fulfill({ json: result });
  });
}

export const mockActivityPages = (
  page: Page,
  items: ActivityItem[],
  snapshot = 2,
  flowId = 42,
) =>
  mockActivity(page, (url) => activityAfter(url.href, items, snapshot), flowId);

type MockContentResult = Partial<ContentPage> | void;

export function mockContent(
  page: Page,
  handler:
    | Partial<ContentPage>
    | ((
        url: URL,
        route: Route,
      ) => MockContentResult | Promise<MockContentResult>),
  flowId = 42,
) {
  return page.route(
    `**/api/flows/${flowId}/activity/content?**`,
    async (route) => {
      if (typeof handler !== "function")
        return route.fulfill({ json: handler });
      const result = await handler(new URL(route.request().url()), route);
      if (result !== undefined) return route.fulfill({ json: result });
    },
  );
}

/** Preview real components against mutable DTOs, including post-write board refreshes. */
export async function mockFlows(page: Page, current: () => FlowDetail[]) {
  await page.route("**/api/flows?**", (route) =>
    route.fulfill({ json: flowsPage(current()) }),
  );
  await page.route(/\/api\/flows\/\d+(?:\?sync=false)?$/, (route) => {
    const id = Number(
      new URL(route.request().url()).pathname.split("/").at(-1),
    );
    const item = current().find((item) => item.id === id);
    return item
      ? route.fulfill({ json: item })
      : route.fulfill({ status: 404, json: { detail: "flow_not_found" } });
  });
}

export function mockDefaultApi(page: Page) {
  return page.route("**/api/**", async (route) => {
    const url = new URL(route.request().url());
    if (
      url.pathname === "/api/flow-events" ||
      url.pathname.endsWith("/agent-usage")
    )
      return route.fulfill({ status: 204 });
    if (url.pathname === "/api/settings/values/worker-agents")
      return route.fulfill({ json: { workers: [] } });
    if (url.pathname === "/api/repos")
      return route.fulfill({ json: pageOf([flow.repo]) });
    if (url.pathname === "/api/flows")
      return route.fulfill({ json: flowsPage([flow]) });
    if (url.pathname === "/api/flows/42")
      return route.fulfill({ json: flowDetail });
    if (url.pathname.endsWith("/jobs"))
      return route.fulfill({ json: pageOf([]) });
    if (url.pathname.endsWith("/inference-notices"))
      return route.fulfill({ json: pageOf([], { snapshot: 2 }) });
    if (url.pathname.endsWith("/activity"))
      return route.fulfill({ json: activityAfter(url.href, [activity]) });
    if (
      url.pathname.endsWith("/content") &&
      url.searchParams.get("compare") === "true"
    )
      return route.fulfill({
        json: contentPage(
          activity.key,
          "--- 上一版\n+++ 当前版本\n@@ -1 +1 @@\n-原来的活动正文\n+真实活动正文",
          { previous_version: 1, total: 59 },
        ),
      });
    return route.fulfill({ status: 500, json: { detail: "模拟失败" } });
  });
}

export async function expectNoOverflow(page: Page) {
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
}

export async function expectEvenIconSpacing(group: Locator, count: number) {
  const bounds = (await group.boundingBox())!;
  const icons = group.locator("button:visible svg, a:visible svg");
  await expect(icons).toHaveCount(count);
  const slot = bounds.width / count;
  for (let i = 0; i < count; i++) {
    const icon = (await icons.nth(i).boundingBox())!;
    expect(
      Math.abs(icon.x + icon.width / 2 - (bounds.x + (i + 0.5) * slot)),
    ).toBeLessThan(1);
  }
}

export async function openWorkspaceActions(page: Page) {
  const menu = page.getByRole("button", { name: "切换任务" });
  if ((await menu.isVisible()) && !(await page.locator(".rail").isVisible()))
    await menu.click();
}

export async function refreshWorkspace(page: Page) {
  await openWorkspaceActions(page);
  await page.getByRole("button", { name: "刷新当前视图" }).click();
}

export async function scrollToSnapshotEnd(page: Page) {
  const root = page.locator(".detail-body");
  await expect
    .poll(
      async () => {
        await root.evaluate((node) => {
          node.scrollTop = node.scrollHeight;
        });
        return page
          .getByRole("button", {
            name: "已到当前本地快照末尾 · 点击刷新",
            exact: true,
          })
          .isVisible();
      },
      { timeout: 15000 },
    )
    .toBe(true);
}

/** Sample painted geometry without waiting for a missing target to become mounted. */
export function sampleReadingFrames(root: Locator, selector: string) {
  return root.evaluate(async (node, selector) => {
    const positions: number[] = [],
      offsets: number[] = [];
    let overlap = 0,
      mounted = 0;
    for (let frame = 0; frame < 18; frame++) {
      // rAF precedes ResizeObserver delivery; sample after that paint, without skipping a frame.
      await new Promise<void>((resolve) =>
        requestAnimationFrame(() => setTimeout(resolve, 0)),
      );
      const viewport = node.getBoundingClientRect();
      const top =
        node.querySelector(selector)?.getBoundingClientRect().top ?? Infinity;
      positions.push(top);
      offsets.push(top - viewport.top - node.clientTop);
      // Body pages are nested windows; compare sibling activity rows, not parents with their children.
      const rows = [
        ...node.querySelectorAll(
          ".conversation-stream > .window-list > [data-window-row]",
        ),
      ].map((row) => row.getBoundingClientRect());
      for (let index = 1; index < rows.length; index++)
        if (
          rows[index].top < viewport.bottom &&
          rows[index - 1].bottom > viewport.top
        )
          overlap = Math.max(overlap, rows[index - 1].bottom - rows[index].top);
      mounted = Math.max(mounted, rows.length);
    }
    return {
      positions,
      offsets,
      overlap,
      mounted,
      scrollTop: node.scrollTop,
      maxScroll: node.scrollHeight - node.clientHeight,
    };
  }, selector);
}
