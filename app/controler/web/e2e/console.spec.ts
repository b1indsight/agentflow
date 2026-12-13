import {
  expect,
  test,
  type Locator,
  type Page,
  type Route,
} from "@playwright/test";
import type {
  ActivityItem,
  ActivityPage,
  FlowDetail,
  FlowSummary,
  InferenceNotice,
  JobSummary,
  SourceStatus,
} from "../types";

async function expectEvenIconSpacing(group: Locator, count: number) {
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

async function openWorkspaceActions(page: Page) {
  const menu = page.getByRole("button", { name: "切换任务" });
  if ((await menu.isVisible()) && !(await page.locator(".rail").isVisible()))
    await menu.click();
}

async function refreshWorkspace(page: Page) {
  await openWorkspaceActions(page);
  await page.getByRole("button", { name: "刷新当前视图" }).click();
}

const now = "2026-10-17T12:00:00Z";
const artifactRoot =
  process.env.PLAYWRIGHT_ARTIFACT_DIR ?? "../../../.amp/in/artifacts";
const flow: FlowSummary &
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
const blockedFlow: FlowDetail = {
  ...flow,
  lifecycle: "blocked",
  phase: "blocked",
  action: "execution_failed",
  reason: "执行受阻",
  next_condition: "修复受阻原因后重试",
  sources: [],
};
const archivedFlow: FlowDetail = {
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

/** Preview real components against mutable DTOs, including post-write board refreshes. */
async function mockFlows(page: Page, current: () => FlowDetail[]) {
  await page.route("**/api/flows?**", (route) => {
    const items = current();
    return route.fulfill({
      json: {
        items,
        counts: Object.fromEntries(
          ["queued", "running", "review", "blocked", "archived"].map(
            (phase) => [
              phase,
              items.filter((item) => item.phase === phase).length,
            ],
          ),
        ),
        next_cursor: null,
        has_more: false,
      },
    });
  });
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
const activity = {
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

/** Scenarios own the records and request gates; only the 20-record page bookkeeping is shared. */
function activityPage(
  items: ActivityItem[],
  start: number,
  total: number,
  snapshot = 2,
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
  };
}

function activityAfter(url: string, items: ActivityItem[], snapshot = 2) {
  const start = Number(new URL(url).searchParams.get("cursor") ?? 0);
  return activityPage(
    items.slice(start, start + 20),
    start,
    items.length,
    snapshot,
  );
}

async function scrollToSnapshotEnd(page: Page) {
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
function sampleReadingFrames(root: Locator, selector: string) {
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

test.beforeEach(async ({ page }) => {
  await page.route("**/api/**", async (route) => {
    const url = new URL(route.request().url());
    const pageOf = (items: unknown[]) => ({
      items,
      next_cursor: null,
      has_more: false,
    });
    if (url.pathname === "/api/flow-events")
      return route.fulfill({ status: 204 });
    if (url.pathname === "/api/settings/values/worker-agents")
      return route.fulfill({ json: { workers: [] } });
    if (url.pathname === "/api/repos")
      return route.fulfill({ json: pageOf([flow.repo]) });
    if (url.pathname === "/api/flows")
      return route.fulfill({
        json: {
          ...pageOf([flow]),
          counts: { queued: 0, running: 1, review: 0, blocked: 0, archived: 0 },
        },
      });
    if (url.pathname === "/api/flows/42")
      return route.fulfill({
        json: {
          ...flow,
          reason: "真实原因",
          next_condition: "真实条件",
          sources: [],
        },
      });
    if (url.pathname.endsWith("/jobs"))
      return route.fulfill({ json: pageOf([]) });
    if (url.pathname.endsWith("/inference-notices"))
      return route.fulfill({ json: { ...pageOf([]), snapshot: 2 } });
    if (url.pathname.endsWith("/activity"))
      return route.fulfill({
        json: activityAfter(url.href, [activity]),
      });
    if (
      url.pathname.endsWith("/content") &&
      url.searchParams.get("compare") === "true"
    )
      return route.fulfill({
        json: {
          key: activity.key,
          version: 2,
          previous_version: 1,
          text: "--- 上一版\n+++ 当前版本\n@@ -1 +1 @@\n-原来的活动正文\n+真实活动正文",
          next_offset: null,
          total: 59,
        },
      });
    return route.fulfill({ status: 500, json: { detail: "模拟失败" } });
  });
});

test("workspace diff shares the PR row and links the repository", async ({
  page,
}) => {
  let snapshot: FlowDetail["workspace_diff"] = {
    added: 2021,
    deleted: 1800,
    modified: 1300,
  };
  await mockFlows(page, () => [
    { ...blockedFlow, ...flow, workspace_diff: snapshot },
  ]);
  const firstHeader =
    "diff --git a/app/controler/workflow/effects.py b/app/controler/workflow/effects.py\n--- a/app/controler/workflow/effects.py\n+++ b/app/controler/workflow/effects.py\n";
  const secondHeader =
    "diff --git a/second.py b/second.py\n--- a/second.py\n+++ b/second.py\n";
  const modeChange =
    "diff --git a/file with spaces b/file with spaces\nold mode 100644\nnew mode 100755\n";
  const replacement = "@@ -1 +1 @@\n-old\n+new\n";
  const initialPatch =
    firstHeader +
    "@@ -1,12 +1,12 @@\n" +
    "-old\n".repeat(12) +
    "+new\n".repeat(12) +
    secondHeader +
    replacement +
    modeChange;
  const longHunk =
    "@@ -0,0 +1,2100 @@\n" +
    Array.from({ length: 2100 }, (_, i) => `+line ${i + 1}\n`).join("");
  const refreshedPatch =
    firstHeader +
    longHunk +
    secondHeader +
    "@@ -1 +1 @@\n-old\n+edited again\n" +
    modeChange;
  let patch = initialPatch;
  await page.route("**/api/flows/42/workspace-diff", (route) =>
    route.fulfill({
      json: { counts: { added: 0, deleted: 0, modified: 2 }, patch },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const header = page.locator(".detail-head");
  const badge = header.getByRole("button", {
    name: /工作区差异/,
  });
  await expect(badge).toHaveText("+2k−1.8k~1.3k");
  await expect(
    header.getByRole("link", { name: /owner\/agentflow/ }),
  ).toHaveAttribute("href", "https://github.com/owner/agentflow");
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    const pr = (await header
      .getByRole("link", { name: /PR #87/ })
      .boundingBox())!;
    const diff = (await badge.boundingBox())!;
    expect(diff.y + diff.height / 2).toBeGreaterThanOrEqual(pr.y);
    expect(diff.y + diff.height / 2).toBeLessThanOrEqual(pr.y + pr.height);
    await header.screenshot({
      path: `../../../.amp/in/artifacts/workspace-diff-${width}.png`,
    });
    patch = initialPatch;
    await badge.click();
    const cards = page.locator(".workspace-diff-card");
    await expect(badge).toHaveText("+0−0~2");
    await expect(cards.locator(".diff-window")).toHaveCount(2);
    await expect(cards.nth(1).locator(".diff-code-insert")).toHaveText("new");
    // A collapsed file keeps its own counts and leaves the adjacent diff readable.
    const first = cards.first();
    const toggle = first.getByRole("button");
    await toggle.focus();
    await toggle.press("Space");
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(first.locator(".diff-window")).toHaveCount(0);
    await expect(first.locator(".added")).toHaveText("+12");
    await expect(first.locator(".deleted")).toHaveText("−12");
    await expect(cards.getByRole("heading")).toHaveText([
      "app/controler/workflow/effects.py",
      "second.py",
      "file with spaces",
    ]);
    await expect(cards.nth(2)).toContainText("new mode 100755");
    const blocks = first.locator(".diffstat-blocks");
    await expect(blocks).toBeVisible();
    await expect(blocks.locator("span")).toHaveCount(5);
    await expect(blocks.locator(".diffstat-add")).toHaveCount(2);
    await expect(blocks.locator(".diffstat-delete")).toHaveCount(2);
    await first.locator("header").screenshot({
      path: `../../../.amp/in/artifacts/workspace-diff-collapsed-header-${width}.png`,
    });
    await expect(cards.nth(1).locator(".diff-window")).toBeVisible();
    await toggle.press("Enter");
    await expect(first.locator(".diff-window")).toBeVisible();
    await first.locator("header").screenshot({
      path: `../../../.amp/in/artifacts/workspace-diff-expanded-file-${width}.png`,
    });
    patch = refreshedPatch;
    await badge.click();
    await expect(cards.nth(1).locator(".diff-code-insert")).toHaveCount(0);
    await expect(page.getByRole("tab", { name: "分支差异" })).toHaveCount(1);
    const longDiff = cards.first();
    await expect(longDiff.getByRole("button", { name: /段差异/ })).toHaveCount(
      0,
    );
    const pane = longDiff.locator("xpath=ancestor::*[@data-scroll-root][1]");
    await expect(
      longDiff.getByText("line 1", { exact: true }),
    ).toBeInViewport();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/workspace-diff-cards-${width}.png`,
    });
    await pane.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await expect(
      longDiff.getByText("line 2100", { exact: true }),
    ).toBeInViewport();
    await expect(cards.nth(1).locator(".diff-code-insert")).toHaveText(
      "edited again",
    );
    await expect(cards.nth(2).getByRole("heading")).toBeInViewport();
    await pane.evaluate((node) => {
      node.scrollTop = 0;
    });
    await expect(
      longDiff.getByText("line 1", { exact: true }),
    ).toBeInViewport();
    await expect(cards.nth(1).locator(".diff-window")).toHaveCount(0);
    await page.getByRole("button", { name: "关闭 分支差异" }).click();
  }
  // Each completed execution replaces the snapshot served with ordinary Flow detail.
  snapshot = { added: 0, deleted: 0, modified: 0 };
  const indicator = header.getByRole("button", { name: /工作区/ });
  await refreshWorkspace(page);
  await expect(indicator).toHaveCount(0);
  await header.screenshot({
    path: "../../../.amp/in/artifacts/workspace-diff-clean.png",
  });
  snapshot = { added: 0, deleted: 7, modified: 0 };
  await refreshWorkspace(page);
  await expect(indicator).toHaveText("+0−7~0");
  await header.screenshot({
    path: "../../../.amp/in/artifacts/workspace-diff-single.png",
  });
  snapshot = null;
  await refreshWorkspace(page);
  await expect(indicator).toHaveCount(0);
});

test("an open diff refreshes only on confirmed review entry", async ({
  page,
}) => {
  const counts = { added: 1, deleted: 0, modified: 0 };
  let current: FlowDetail = {
    ...blockedFlow,
    ...flow,
    workspace_diff: counts,
    phase: "review",
    lifecycle: "review",
  };
  await mockFlows(page, () => [current]);
  const reads: string[] = [];
  await page.route("**/workspace-diff*", (route) => {
    reads.push(new URL(route.request().url()).search);
    return route.fulfill({
      json: {
        counts,
        patch: `diff --git a/f.ts b/f.ts\n--- a/f.ts\n+++ b/f.ts\n@@ -0,0 +1 @@\n+${reads.at(-1) ? "previous" : "base"}\n`,
      },
    });
  });
  async function update(detail: Partial<FlowDetail>) {
    const version = current.state_version + 1;
    current = {
      ...current,
      ...detail,
      state_version: version,
      title: `version ${version}`,
    };
    await refreshWorkspace(page);
    await expect(page.locator(".detail-head h1")).toHaveText(current.title!);
  }
  await page.goto("/#flow/42/conversation");
  await page.getByRole("button", { name: /工作区差异/ }).click();
  await page.getByRole("button", { name: "相对 base" }).click();
  const search = page.getByRole("searchbox", { name: "搜索文件名" });
  await expect(page.locator(".workspace-diff-card .diff-code")).toHaveText(
    "previous",
  );
  await search.fill("f");
  const initialReads = reads.length;
  await update({});
  await update({ phase: "running", lifecycle: "running" });
  await expect(search).toHaveValue("f");
  await expect(
    page.getByRole("button", { name: "相对上一提交" }),
  ).toBeVisible();
  expect(reads).toHaveLength(initialReads);
  await update({ phase: "review", lifecycle: "review" });
  await expect.poll(() => reads.length).toBe(initialReads + 1);
  await update({});
  // A coalesced detail update can skip the intermediate running phase.
  await update({ revision_cycles: current.revision_cycles + 1 });
  await expect.poll(() => reads.length).toBe(initialReads + 2);
  expect(reads.slice(initialReads)).toEqual([
    "?previous=true",
    "?previous=true",
  ]);
});

test("reviews files and quotes selected diff lines into the existing draft", async ({
  page,
}) => {
  const counts = { added: 2, deleted: 0, modified: 0 };
  const file = (name: string) =>
    `diff --git a/${name} b/${name}\n--- a/${name}\n+++ b/${name}\n@@ -0,0 +1,2 @@\n+first line\n+second line\n`;
  await mockFlows(page, () => [
    { ...blockedFlow, ...flow, workspace_diff: counts },
  ]);
  await page.route("**/workspace-diff*", (route) =>
    route.fulfill({
      json: {
        counts,
        patch: route.request().url().includes("previous=true")
          ? file("latest.ts")
          : file("older.ts") + file("latest.ts"),
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const draft = page.getByRole("textbox", { name: "补充要求" });
  await draft.fill("已有草稿");
  await page.getByRole("button", { name: /工作区差异/ }).click();
  await page.getByRole("button", { name: "全部折叠" }).click();
  const cards = page.locator(".workspace-diff-card");
  await expect(cards.locator(".diff-window")).toHaveCount(0);
  const search = page.getByRole("searchbox", { name: "搜索文件名" });
  await search.fill("[");
  await expect(page.getByText("正则表达式无效")).toBeVisible();
  await search.fill("missing");
  await expect(page.getByText("无匹配文件")).toBeVisible();
  await search.fill("^LAT.*\\.ts$");
  await expect(cards).toHaveCount(1);
  await page.getByRole("button", { name: "全部展开" }).click();
  const latest = cards.filter({
    has: page.getByRole("heading", { name: "latest.ts" }),
  });
  await expect(latest.locator(".diff-code")).toHaveCount(2);
  await latest.getByRole("checkbox", { name: "未审阅 latest.ts" }).check();
  await search.fill("");
  await expect(cards).toHaveCount(2);
  await expect(
    latest.getByRole("checkbox", { name: "已审阅 latest.ts" }),
  ).toBeChecked();
  await expect(latest.locator(".diff-window")).toHaveCount(0);
  await page.getByRole("button", { name: "相对 base" }).click();
  await expect(cards).toHaveCount(1);
  await expect(latest.getByRole("checkbox")).toBeChecked();
  await page.getByRole("button", { name: "全部展开" }).click();
  // Expanding the virtual list mounts the diff after the card enters the viewport.
  await expect(latest.locator(".diff-code")).toHaveCount(2);
  await latest.locator(".diff-code").evaluateAll((cells) => {
    const range = document.createRange();
    range.setStart(cells[0], 0);
    range.setEnd(cells[1], cells[1].childNodes.length);
    document.getSelection()!.removeAllRanges();
    document.getSelection()!.addRange(range);
  });
  await latest.getByRole("button", { name: "引用选中代码" }).click();
  await expect(draft).toBeVisible();
  await expect(draft).toHaveValue(
    "已有草稿\n\nlatest.ts (新 L1–新 L2)\n```diff\n+first line\n+second line\n```",
  );
});

test("workspace diff scrolls continuously and mounts only nearby files", async ({
  page,
}) => {
  const counts = { added: 100, deleted: 0, modified: 0 };
  await mockFlows(page, () => [
    { ...blockedFlow, ...flow, workspace_diff: counts },
  ]);
  const patch = Array.from({ length: 100 }, (_, i) => {
    // More than 60 groups of 32 lines mounts a second virtual list in the same scroll pane.
    const lines = i === 50 ? 2100 : 1;
    return (
      `diff --git a/f${i}.ts b/f${i}.ts\n--- a/f${i}.ts\n+++ b/f${i}.ts\n@@ -0,0 +1,${lines} @@\n` +
      `+const n = ${i};\n`.repeat(lines)
    );
  }).join("");
  await page.route("**/api/flows/42/workspace-diff", (route) =>
    route.fulfill({ json: { counts, patch } }),
  );
  await page.goto("/#flow/42/conversation");
  await page.getByRole("button", { name: /工作区差异/ }).click();
  const cards = page.locator(".workspace-diff-card");
  const pane = page
    .locator(".workspace-diff-cards")
    .locator("xpath=ancestor::*[@data-scroll-root][1]");
  const file = (index: number) =>
    cards.filter({
      has: page.getByRole("heading", { name: `f${index}.ts`, exact: true }),
    });
  await expect(file(0)).toBeInViewport();
  await expect(page.getByRole("group", { name: "差异文件分页" })).toHaveCount(
    0,
  );
  // The tall middle file contributes to the scroll range before its hunks are parsed.
  await pane.evaluate((node) => {
    node.scrollTop = node.scrollHeight / 2;
  });
  await expect(file(50).getByRole("heading")).toBeInViewport();
  // A scrollbar jump must reach the end without paging or keeping distant cards mounted.
  await pane.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(file(99).locator(".diff-code-insert")).toBeInViewport();
  await expect(file(98).locator(".diff-code-insert")).toHaveText(
    "const n = 98;",
  );
  await expect(
    page.locator('[data-window-list="差异文件"] > [data-window-row="0"]'),
  ).toHaveCount(0);
  await expect.poll(() => cards.count()).toBeLessThan(20);
  await file(99).getByRole("checkbox").check();
  await pane.evaluate((node) => {
    node.scrollTop = 0;
  });
  await expect(file(0).locator(".diff-code-insert")).toBeInViewport();
  await expect.poll(() => cards.count()).toBeLessThan(20);

  // Filtering remaps row positions. Review state must follow the original file.
  const search = page.getByRole("searchbox", { name: "搜索文件名" });
  await search.fill("^f99");
  await expect(cards).toHaveCount(1);
  await expect(file(99).getByRole("checkbox")).toBeChecked();
  await expect(file(99).locator(".diff-window")).toHaveCount(0);
  await search.clear();
  await expect(file(0)).toBeInViewport();
  await expect(file(0).getByRole("checkbox")).not.toBeChecked();

  // A previously measured tall file must not leave a large gap when collapsed offscreen.
  await page.getByRole("button", { name: "全部折叠" }).click();
  await expect
    .poll(() => pane.evaluate((node) => node.scrollHeight))
    .toBeLessThan(8000);
  await page.getByRole("button", { name: "全部展开" }).click();
  await expect(file(0).locator(".diff-code-insert")).toBeInViewport();
});

for (const width of [1440, 390]) {
  test(`diff file headers hand off below the toolbar at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 850 });
    const counts = { added: 2, deleted: 0, modified: 0 };
    await mockFlows(page, () => [
      { ...blockedFlow, ...flow, workspace_diff: counts },
    ]);
    const lines = Array.from(
      { length: 100 },
      (_, i) => `+line ${i} ${"text ".repeat(30)}\n`,
    ).join("");
    const names =
      width === 1440 ? ["a".repeat(150), "b".repeat(150)] : ["one", "two"];
    const patch = names
      .map(
        (name) =>
          `diff --git a/${name} b/${name}\n--- a/${name}\n+++ b/${name}\n@@ -0,0 +1,100 @@\n${lines}`,
      )
      .join("");
    await page.route("**/api/flows/42/workspace-diff", (route) =>
      route.fulfill({ json: { counts, patch } }),
    );
    await page.goto("/#flow/42/conversation");
    await page.getByRole("button", { name: /工作区差异/ }).click();
    const headers = page.locator(".workspace-diff-header");
    const toolbar = page.locator(".diff-review-controls");
    // Scroll inside each file, including after the toolbar wraps on a narrow pane.
    for (const [index, name] of names.entries()) {
      const card = page.locator(".workspace-diff-card").nth(index);
      await card.evaluate((node) => {
        const root = node.closest("[data-scroll-root]")!;
        root.scrollTop +=
          node.getBoundingClientRect().top -
          root.getBoundingClientRect().top +
          200;
      });
      const header = headers.filter({
        has: page.getByRole("heading", { name, exact: true }),
      });
      await expect
        .poll(async () => {
          const bar = (await toolbar.boundingBox())!;
          const file = await header.boundingBox();
          return file && Math.round(file.y - bar.y - bar.height);
        })
        .toBe(0);
      if (width === 1440) {
        // The reading area starts below the sticky filename, which can wrap as the pane narrows.
        const line = card.locator(".diff-code-insert").nth(20);
        await line.evaluate((node) => {
          const root = node.closest("[data-scroll-root]")!;
          const header = node
            .closest(".workspace-diff-card")!
            .querySelector(".workspace-diff-header")!;
          root.scrollTop +=
            node.getBoundingClientRect().top -
            header.getBoundingClientRect().bottom;
        });
        const before = (await header.boundingBox())!.height;
        const divider = page.locator(".pane-divider");
        for (let step = 0; step < 5; step++)
          await divider.press(index === 0 ? "ArrowRight" : "ArrowLeft");
        const pinned = (await header.boundingBox())!;
        if (index === 0) expect(pinned.height).toBeGreaterThan(before);
        else expect(pinned.height).toBeLessThan(before);
        expect(
          Math.abs((await line.boundingBox())!.y - pinned.y - pinned.height),
        ).toBeLessThan(2);
      }
      await expect(toolbar).toBeInViewport({ ratio: 1 });
    }
  });
}

test("resizing the sidebar keeps long Inbox titles within two lines", async ({
  page,
}) => {
  // Narrowing the rail must clamp only the title so the repository stays visible.
  const item = { ...blockedFlow, title: "LongFlowTitle".repeat(18) };
  await mockFlows(page, () => [item]);
  await page.goto("/#flow/42/overview");
  const rail = page.locator(".rail");
  const divider = page.getByRole("separator", { name: "调整侧栏宽度" });
  const box = (await divider.boundingBox())!;
  const x = box.x + box.width / 2;
  await page.mouse.move(x, 120);
  await page.mouse.down();
  await page.mouse.move(x + 100, 120);
  await page.mouse.up();
  await expect(rail).toHaveCSS("width", "362px");
  await divider.press("ArrowLeft");
  await expect(rail).toHaveCSS("width", "346px");

  const modifiedArrowHandled = await divider.evaluate(
    (el) =>
      !el.dispatchEvent(
        new KeyboardEvent("keydown", {
          key: "ArrowLeft",
          altKey: true,
          bubbles: true,
          cancelable: true,
        }),
      ),
  );
  expect(modifiedArrowHandled).toBe(false);
  await page.mouse.move(x + 84, 120);
  await page.mouse.down();
  await page.mouse.move(0, 120);
  await page.mouse.up();
  await expect(rail).toHaveCSS("width", "225px");
  const scroll = (await rail.locator(".rail-scroll").boundingBox())!;
  expect(scroll.x + scroll.width).toBeLessThanOrEqual(
    (await divider.boundingBox())!.x,
  );

  for (const layout of ["desktop", "mobile"]) {
    if (layout === "mobile") {
      await page.setViewportSize({ width: 390, height: 844 });
      await page.locator(".mobile-nav").click();
      await expect(rail).toHaveCSS("width", "280px");
      await expect(divider).toBeHidden();
    }
    const row = rail.locator(".rail-inbox .flow-tab").first();
    const title = row.locator(".flow-tab-title");
    const lines = await title.evaluate(
      (el) => el.clientHeight / parseFloat(getComputedStyle(el).lineHeight),
    );
    expect(lines).toBeCloseTo(2, 1);
    await expect(title).toHaveAttribute("title", item.title);
    const bounds = (await row.boundingBox())!;
    for (const part of [title, row.locator(".meta")]) {
      const box = (await part.boundingBox())!;
      expect(box.x).toBeGreaterThanOrEqual(bounds.x);
      expect(box.x + box.width).toBeLessThanOrEqual(bounds.x + bounds.width);
      expect(box.y + box.height).toBeLessThanOrEqual(bounds.y + bounds.height);
    }
    await rail.screenshot({
      path: `${artifactRoot}/sidebar-clamp-${layout}.png`,
    });
  }
});

test("only the touch that starts a sidebar drag can resize it", async ({
  page,
}) => {
  // A second finger on the divider gets implicit pointer capture in Chromium.
  await mockFlows(page, () => [blockedFlow]);
  await page.goto("/#flow/42/overview");
  const divider = page.getByRole("separator", { name: "调整侧栏宽度" });
  const box = (await divider.boundingBox())!;
  const first = { id: 1, x: box.x + box.width / 2, y: 80 };
  const second = { ...first, id: 2, y: 120 };
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Input.dispatchTouchEvent", {
    type: "touchStart",
    touchPoints: [first],
  });
  await cdp.send("Input.dispatchTouchEvent", {
    type: "touchStart",
    touchPoints: [first, second],
  });
  second.x += 70;
  await cdp.send("Input.dispatchTouchEvent", {
    type: "touchMove",
    touchPoints: [first, second],
  });
  await expect(divider).toHaveAttribute("aria-valuenow", "262");
  first.x += 40;
  await cdp.send("Input.dispatchTouchEvent", {
    type: "touchMove",
    touchPoints: [first, second],
  });
  await expect(divider).toHaveAttribute("aria-valuenow", "302");
  await cdp.send("Input.dispatchTouchEvent", {
    type: "touchEnd",
    touchPoints: [],
  });
});

test("switching flows keeps navigation stable while only the detail panel loads or fails", async ({
  page,
}) => {
  // Keying the whole detail view used to remove the sidebar during every Flow read.
  const other = { ...flow, id: 43, title: "另一条 Flow" };
  const flows = [
    flow,
    ...Array.from({ length: 20 }, (_, i) => ({
      ...flow,
      id: 50 + i,
      title: `其他任务 ${i}`,
    })),
    other,
  ];
  const listReads: string[] = [];
  await page.route("**/api/flows?**", (route) => {
    listReads.push(route.request().url());
    return route.fulfill({
      json: {
        items: flows,
        counts: {
          queued: 0,
          running: flows.length,
          review: 0,
          blocked: 0,
          archived: 0,
        },
        next_cursor: null,
        has_more: false,
      },
    });
  });
  let finish = () => {};
  let pending = new Promise<void>((resolve) => {
    finish = resolve;
  });
  await page.route("**/api/flows/43", async (route) => {
    await pending;
    return route.fulfill({ status: 503, json: { detail: "详情暂不可用" } });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  const rail = page.getByRole("complementary", { name: "Flow 导航" });
  const target = rail.getByRole("button", { name: other.title, exact: true });
  await expect(target).toBeVisible();
  await page.waitForLoadState("networkidle");
  listReads.length = 0;
  await target.scrollIntoViewIfNeeded();
  const scrollTop = await rail
    .locator(".rail-scroll")
    .evaluate((x) => x.scrollTop);
  expect(scrollTop).toBeGreaterThan(0);
  await target.click();
  await expect(page.locator(".detail")).toContainText("正在读取 Flow…");
  await expect(rail).toBeVisible();
  await expect(target).toBeFocused();
  await expect(target).toHaveClass(/active/);
  expect(await rail.locator(".rail-scroll").evaluate((x) => x.scrollTop)).toBe(
    scrollTop,
  );
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-loading.png",
  });
  finish();
  await expect(page.locator(".detail")).toContainText("详情暂不可用");
  await expect(target).toBeFocused();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-error.png",
  });
  await rail
    .getByRole("button", { name: "真实 DTO Flow", exact: true })
    .click();
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  await page.goBack();
  await expect(page.locator(".detail")).toContainText("详情暂不可用");
  await page.goForward();
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-ready.png",
  });
  await page.setViewportSize({ width: 390, height: 844 });
  pending = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const menu = page.getByRole("button", { name: "切换任务" });
  const mobileRail = page.getByRole("dialog", { name: "Flow 导航" });
  await menu.click();
  await mobileRail
    .getByRole("button", { name: other.title, exact: true })
    .click();
  await expect(page.locator(".detail")).toContainText("正在读取 Flow…");
  await expect(mobileRail).toHaveCount(0);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-loading-mobile.png",
  });
  await menu.click();
  await expect(
    mobileRail.getByRole("button", { name: other.title, exact: true }),
  ).toHaveClass(/active/);
  await page.keyboard.press("Escape");
  finish();
  await expect(page.locator(".detail")).toContainText("详情暂不可用");
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-error-mobile.png",
  });
  await menu.click();
  await mobileRail
    .getByRole("button", { name: "真实 DTO Flow", exact: true })
    .click();
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/flow-panel-ready-mobile.png",
  });
  expect(listReads).toHaveLength(0);
});

for (const width of [1440, 390]) {
  test(`detail composer appends an Agent task safely at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current: FlowDetail = {
      ...flow,
      pr_number: null,
      pr_url: null,
      reason: "正在编码",
      next_condition: "等待执行结果",
      sources: [],
    };
    await page.route("**/api/flows/42", (route) =>
      route.fulfill({ json: current }),
    );
    const requests: {
      instruction: string;
      request_id: string;
      images?: string[];
    }[] = [];
    const messages: ActivityItem[] = [activity];
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({
        json: activityAfter(
          route.request().url(),
          messages,
          messages.length + 1,
        ),
      }),
    );
    let finish = () => {};
    const committed = new Promise<void>((resolve) => {
      finish = resolve;
    });
    await page.route("**/api/flows/42/agent-tasks", async (route) => {
      expect(route.request().method()).toBe("POST");
      requests.push(route.request().postDataJSON());
      if (requests.length === 1) return route.abort("failed");
      await committed;
      const { instruction, request_id } = requests[1];
      messages.push({
        ...activity,
        key: `agent_task:${request_id}`,
        version: 3,
        source: "agent_task",
        author: "user",
        kind: "message",
        title: "",
        body: instruction,
        body_length: instruction.length,
        previous_version: null,
      });
      return route.fulfill({ json: current });
    });
    await page.goto("/#flow/42/conversation");
    const composer = page.getByRole("form", { name: "与 Agent 交流" });
    const input = composer.getByRole("textbox", { name: "补充要求" });
    const send = composer.locator('button[type="submit"]');
    await expect(send).toHaveAccessibleName("发送");
    await expect(send).toBeDisabled();
    // Native overscroll can expose the page background even when scrollY stays zero.
    await expect(page.locator("html")).toHaveCSS(
      "overscroll-behavior-y",
      "none",
    );
    await input.hover();
    await page.mouse.wheel(0, 900);
    await expect(send).toBeInViewport();
    const picker = (await composer
      .getByRole("button", { name: "添加图片" })
      .boundingBox())!;
    const submit = (await send.boundingBox())!;
    const hint = (await composer
      .getByText("Ctrl / ⌘ + Enter 发送")
      .boundingBox())!;
    expect(picker.width).toBe(submit.width);
    expect(picker.height).toBe(submit.height);
    expect(picker.y).toBeCloseTo(submit.y, 0);
    expect(hint.y + hint.height / 2).toBeCloseTo(
      submit.y + submit.height / 2,
      0,
    );
    expect(submit.x - hint.x - hint.width).toBeCloseTo(6, 0);
    // Compare the editable content box to the painted 14px icons inside their click targets.
    const textEdges = await input.evaluate((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return {
        left: rect.left + parseFloat(style.paddingLeft),
        right: rect.right - parseFloat(style.paddingRight),
      };
    });
    expect(textEdges.left).toBeCloseTo(picker.x + (picker.width - 14) / 2, 0);
    expect(textEdges.right).toBeCloseTo(submit.x + (submit.width + 14) / 2, 0);
    const initial = (await input.boundingBox())!;
    await input.fill("一\n二\n三");
    const expanded = (await input.boundingBox())!;
    expect(expanded.y).toBeLessThan(initial.y);
    expect(expanded.y + expanded.height).toBeCloseTo(
      initial.y + initial.height,
      0,
    );
    // A long draft can still be shortened manually before editing resumes.
    await composer
      .getByRole("button", { name: "调整输入框高度" })
      .press("ArrowDown");
    expect((await input.boundingBox())!.height).toBeLessThan(expanded.height);
    await input.fill("   ");
    await expect(send).toBeDisabled();
    await input.fill("补充键盘导航\n保留原有行为");
    await page.getByRole("tab", { name: "执行记录", exact: true }).click();
    await expect(composer).toBeHidden();
    await page.getByRole("tab", { name: "会话", exact: true }).click();
    await expect(input).toHaveValue("补充键盘导航\n保留原有行为");
    await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
    await input.dispatchEvent("keydown", {
      key: "Enter",
      ctrlKey: true,
      isComposing: true,
    });
    expect(requests).toHaveLength(0);
    await expect(send).toBeEnabled();
    await expect(input).toHaveCSS("border-radius", "0px");
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-default.png`,
    });
    const before = (await input.boundingBox())!;
    const grip = (await composer
      .getByRole("button", { name: "调整输入框高度" })
      .boundingBox())!;
    await page.mouse.move(grip.x + grip.width / 2, grip.y + 5);
    await page.mouse.down();
    await page.mouse.move(grip.x + grip.width / 2, grip.y - 91);
    await page.mouse.up();
    const after = (await input.boundingBox())!;
    expect(after.height - before.height).toBeCloseTo(96, 0);
    expect(after.y + after.height).toBeCloseTo(before.y + before.height, 0);
    const png = await page.evaluate(() => {
      const canvas = document.createElement("canvas");
      canvas.width = 80;
      canvas.height = 50;
      const ctx = canvas.getContext("2d")!;
      ctx.fillStyle = "#d8e7ef";
      ctx.fillRect(0, 0, 80, 50);
      ctx.fillStyle = "#47667f";
      ctx.fillRect(8, 9, 36, 6);
      ctx.fillRect(8, 21, 64, 4);
      return canvas.toDataURL();
    });
    await composer.locator('input[type="file"]').setInputFiles({
      name: "界面.png",
      mimeType: "image/png",
      buffer: Buffer.from(png.split(",")[1], "base64"),
    });
    await expect(
      composer.getByRole("img", { name: "界面.png" }),
    ).toHaveJSProperty("naturalWidth", 80);
    await input.evaluate(async (el, url) => {
      const dt = new DataTransfer();
      dt.items.add(
        new File([await (await fetch(url)).blob()], "拖入.png", {
          type: "image/png",
        }),
      );
      el.dispatchEvent(
        new DragEvent("drop", {
          dataTransfer: dt,
          bubbles: true,
          cancelable: true,
        }),
      );
    }, png);
    await composer.getByRole("button", { name: "移除 界面.png" }).click();
    await expect(
      composer.getByRole("img", { name: "拖入.png" }),
    ).toHaveJSProperty("naturalWidth", 80);
    await input.evaluate(async (el: HTMLTextAreaElement, url) => {
      // Pasting a screenshot over selected task text must only add an attachment.
      el.select();
      const clipboardData = new DataTransfer();
      const blob = await (await fetch(url)).blob();
      clipboardData.items.add(
        new File([blob], "截图.png", { type: blob.type }),
      );
      el.dispatchEvent(
        new ClipboardEvent("paste", {
          clipboardData,
          bubbles: true,
          cancelable: true,
        }),
      );
    }, png);
    await expect(
      composer.getByRole("img", { name: "截图.png" }),
    ).toHaveJSProperty("naturalWidth", 80);
    await composer.getByRole("button", { name: "移除 拖入.png" }).click();
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/image-input-${width}.png`,
    });
    await input.press("Control+Enter");
    await expect(send).toHaveAccessibleName("重试发送");
    await expect(send).toHaveAttribute("title", /无法确认是否已发送/);
    await expect(input).toHaveValue("补充键盘导航\n保留原有行为");
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-error.png`,
    });
    await send.click();
    await expect(input).toBeDisabled();
    await expect(
      composer.getByRole("button", { name: "正在发送…" }),
    ).toBeDisabled();
    await expect.poll(() => requests.length).toBe(2);
    expect(requests[0]).toEqual(requests[1]);
    expect(requests[0].images).toEqual([png]);
    expect(requests[0].instruction).toBe("补充键盘导航\n保留原有行为");
    expect(requests[0].request_id).toMatch(/^[0-9a-f-]{36}$/);
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-pending.png`,
    });
    if (width === 390)
      await page.getByRole("tab", { name: "执行记录", exact: true }).click();
    const afterSend = page.waitForRequest((req) => {
      const url = new URL(req.url());
      return (
        url.pathname === "/api/flows/42/activity" &&
        url.searchParams.has("since")
      );
    });
    finish();
    if (width === 390)
      await page.getByRole("tab", { name: "会话", exact: true }).click();
    await expect(send).toHaveAccessibleName("消息已记录");
    await expect(composer.getByRole("img")).toHaveCount(0);
    await expect(input).toHaveValue("");
    await expect(send).toBeDisabled();
    await expect(
      page.locator(`[data-entry="agent_task:${requests[1].request_id}"]`),
    ).toContainText("保留原有行为");
    expect(new URL((await afterSend).url()).searchParams.has("refresh")).toBe(
      false,
    );
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-success.png`,
    });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
  });

  test(`closing and archived Flows disable input at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current: FlowDetail = {
      ...archivedFlow,
      lifecycle: "finalizing",
      phase: "running",
      action: "finalizing",
      archived_at: null,
    };
    await page.route("**/api/flows/42", (route) =>
      route.fulfill({ json: current }),
    );
    const question = "已完成第一步。\n\n待澄清：\n\n- 下一步使用哪个分支？";
    const failure =
      "运行退出码 65。baseline: local branch has unpublished commits";
    const rows = [
      {
        ...activity,
        key: "worker:1:0:1",
        kind: "message",
        source: "worker",
        author: "assistant",
        title: "message",
        body: question,
        body_length: question.length,
        previous_version: null,
      },
      {
        ...activity,
        key: "workflow_result:3",
        kind: "failure",
        source: "workflow_result",
        author: "Worker",
        title: "任务 #3 失败",
        body: failure,
        body_length: failure.length,
        previous_version: null,
      },
    ];
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({ json: activityAfter(route.request().url(), rows) }),
    );
    let writes = 0;
    await page.route("**/api/flows/42/agent-tasks", (route) => {
      writes++;
      return route.fulfill({ json: current });
    });
    await page.goto("/#flow/42/conversation");
    const composer = page.getByRole("form", { name: "与 Agent 交流" });
    const input = composer.getByRole("textbox");
    await expect(input).toBeDisabled();
    await expect(
      page.getByRole("listitem").filter({ hasText: "下一步使用哪个分支？" }),
    ).toBeVisible();
    await expect(page.getByText(failure)).toBeVisible();
    await expect(composer.locator('button[type="submit"]')).toBeDisabled();
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-finalizing.png`,
    });
    current = archivedFlow;
    await page.reload();
    await expect(input).toBeDisabled();
    await expect(composer.locator('button[type="submit"]')).toBeDisabled();
    expect(writes).toBe(0);
    await composer.screenshot({
      path: `../../../.amp/in/artifacts/active-flow-input-${width}-archived.png`,
    });
  });

  test(`standard tabs keep focus, panels and route history synchronized at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/#flow/42");
    const conversation = page.getByRole("tab", { name: "会话", exact: true });
    const overview = page.getByRole("tab", { name: "概览", exact: true });
    const jobs = page.getByRole("tab", { name: "执行记录", exact: true });
    const panel = page.getByRole("tabpanel");
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(panel).toContainText("真实活动正文");
    // Selection frames only three edges, without moving the tab or the content seam.
    const tabsBefore = await page
      .getByRole("tab")
      .evaluateAll((tabs) =>
        tabs.map((tab) => tab.getBoundingClientRect().toJSON()),
      );
    for (const side of ["top", "right", "left"]) {
      await expect(conversation).toHaveCSS(`border-${side}-width`, "1px");
      await expect(conversation).not.toHaveCSS(
        `border-${side}-color`,
        "rgba(0, 0, 0, 0)",
      );
      await expect(jobs).toHaveCSS(`border-${side}-color`, "rgba(0, 0, 0, 0)");
    }
    await expect(conversation).toHaveCSS("border-bottom-width", "0px");

    // The selected tab must name its panel, and keyboard navigation must move focus too.
    await expect(panel).toHaveAccessibleName("会话");
    await expect(conversation).toHaveAttribute(
      "aria-controls",
      (await panel.getAttribute("id"))!,
    );
    await conversation.focus();
    await conversation.press("ArrowRight");
    await expect(jobs).toBeFocused();
    await expect(jobs).toHaveAttribute("aria-selected", "true");
    await expect(page).toHaveURL(/#flow\/42\/jobs$/);
    await expect(panel).toHaveAccessibleName("执行记录");
    await expect(panel).toContainText("任务执行");
    expect(
      await page
        .getByRole("tab")
        .evaluateAll((tabs) =>
          tabs.map((tab) => tab.getBoundingClientRect().toJSON()),
        ),
    ).toEqual(tabsBefore);
    await expect(jobs).toHaveCSS("border-top-width", "1px");
    await expect(jobs).not.toHaveCSS("border-top-color", "rgba(0, 0, 0, 0)");
    await expect(jobs).toHaveCSS("border-bottom-width", "0px");
    await jobs.press("ArrowRight");
    await expect(overview).toBeFocused();
    await expect(panel).toContainText("当前动作");
    await overview.press("ArrowLeft");
    await expect(jobs).toBeFocused();
    await jobs.press("Home");
    await expect(overview).toBeFocused();
    await overview.press("End");
    await expect(jobs).toBeFocused();
    await jobs.press("Tab");
    await expect(panel).toBeFocused();

    await conversation.click();
    await expect(panel).toContainText("真实活动正文");
    await page.goBack();
    await expect(jobs).toHaveAttribute("aria-selected", "true");
    await expect(panel).toHaveAccessibleName("执行记录");
    await page.goForward();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(panel).toContainText("真实活动正文");

    await page.reload();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(panel).toHaveAccessibleName("会话");
    await page.goto("/#flow/42/unknown");
    await expect(page.getByRole("main", { name: "工作看板" })).toBeVisible();
  });
}

test("execution timeline keeps timestamps and metadata when loading older jobs", async ({
  page,
}) => {
  // Retried executions can share kind/attempt; their creation times distinguish them.
  const jobs: JobSummary[] = ["running", "failed", "done", "queued"].map(
    (state, i) => ({
      id: 4 - i,
      flow_id: flow.id,
      attempt_id: i < 2 ? 73 : i === 2 ? 72 : 71,
      coding_agent: i < 2 ? "codex" : i === 2 ? "amp" : null,
      attempt: 1,
      kind: "coding",
      state,
      worker_id: state === "queued" ? null : "worker-1",
      created_at: new Date(Date.parse(now) - i * 3_600_000).toISOString(),
      started_at: state === "queued" ? null : now,
      updated_at: now,
      finished_at: state === "failed" || state === "done" ? now : null,
      error_code: state === "failed" ? "execution_error" : null,
    }),
  );
  await page.route("**/api/flows/42/jobs?**", (route) => {
    const older = new URL(route.request().url()).searchParams.get("cursor");
    return route.fulfill({
      json: {
        items: older ? jobs.slice(2) : jobs.slice(0, 2),
        next_cursor: older ? null : "older-jobs",
        has_more: !older,
      },
    });
  });
  await page.goto("/#flow/42/jobs");
  const records = page.getByRole("article");
  await expect(records).toHaveCount(2);
  await expect(records.nth(0)).toContainText("running");
  await expect(records.nth(1)).toContainText("worker-1 · execution_error");
  await page.getByRole("button", { name: "读取更多执行记录" }).click();
  await expect(records).toHaveCount(4);
  await expect(records.locator(".badge")).toHaveText([
    "running",
    "failed",
    "done",
    "queued",
  ]);
  for (const [i, job] of jobs.entries()) {
    await expect(records.nth(i).locator("time")).toHaveAttribute(
      "datetime",
      job.created_at,
    );
    await expect(records.nth(i).locator("time")).toHaveText(
      await page.evaluate(
        (date) => `创建于 ${new Date(date).toLocaleString()}`,
        job.created_at,
      ),
    );
  }
  await expect(records.nth(3)).toContainText("无 Worker");
  await expect(records.nth(2)).toContainText("Attempt #72 · 编码 Agent：Amp");
  await expect(records.nth(3)).toContainText("编码 Agent：未记录");
  await expect(
    page.getByRole("button", { name: "读取更多执行记录" }),
  ).toHaveCount(0);
  await records
    .nth(2)
    .evaluate((node) => node.scrollIntoView({ block: "center" }));
  await page.screenshot({
    path: `${artifactRoot}/jobs-timeline-desktop.png`,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(records.nth(3)).toBeVisible();
  await records
    .nth(2)
    .evaluate((node) => node.scrollIntoView({ block: "center" }));
  expect(
    await page
      .locator(".detail-body")
      .evaluate((e) => e.scrollWidth <= e.clientWidth),
  ).toBe(true);
  await page.screenshot({
    path: `${artifactRoot}/jobs-timeline-mobile.png`,
  });
});

const inferenceNotice: InferenceNotice = {
  key: "inference-exhausted:10",
  batch_id: 10,
  occurred_at: now,
  updated_at: now,
  attempts: 3,
  max_attempts: 3,
  last_failure_code: "rpc_timeout",
  last_worker_id: "worker-inference-1",
  backend: "codex",
  stop_reason: "max_attempts",
  elapsed_ms: 1200,
  historical: false,
  next_condition: "本批次仍待处理，后续扫描可继续尝试。",
};

test("unified inference jobs show dispatched attempts and queued zero", async ({
  page,
}) => {
  await page.route("**/api/flows/42/jobs?**", (route) =>
    route.fulfill({
      json: {
        items: ["queued", "running", "failed", "done"].map((state, i) => ({
          id: 10 - i,
          flow_id: 42,
          attempt_id: 73,
          attempt: state === "queued" ? 0 : state === "failed" ? 3 : 1,
          kind: "inference",
          state,
          worker_id: state === "queued" ? null : "__local_bub__",
          started_at: null,
          updated_at: now,
          created_at: now,
          finished_at: null,
          error_code: state === "failed" ? "execution_error" : null,
        })),
        next_cursor: null,
        has_more: false,
      },
    }),
  );
  await page.goto("/#flow/42/jobs");
  const jobs = page.locator(".timeline-item");
  await expect(jobs).toHaveCount(4);
  await expect(jobs.locator("strong")).toHaveText([
    "推理 · 派发次数 0",
    "推理 · 派发次数 1",
    "推理 · 派发次数 3",
    "推理 · 派发次数 1",
  ]);
  await expect(jobs.locator(".badge")).toHaveText([
    "queued",
    "running",
    "failed",
    "done",
  ]);
  await expect(
    page.getByText("尝试次数包含已授权派发但结果未知的任务。", {
      exact: false,
    }),
  ).toBeVisible();
  expect(
    await page
      .locator(".detail-body")
      .evaluate((node) => node.scrollWidth <= node.clientWidth),
  ).toBe(true);
});

test("inference notices keep authorized attempts, history and snapshot paging on mobile", async ({
  page,
}) => {
  // Budget exhaustion and a final authentication failure must not imply three retries or Flow failure.
  await page.setViewportSize({ width: 390, height: 900 });
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  const requests: URL[] = [];
  await page.route("**/api/flows/42/inference-notices?**", (route) => {
    const url = new URL(route.request().url());
    requests.push(url);
    const older = url.searchParams.has("cursor");
    return route.fulfill({
      json: {
        items: [
          older
            ? {
                ...inferenceNotice,
                key: "inference-exhausted:9",
                batch_id: 9,
                historical: true,
                last_failure_code: "authentication",
                stop_reason: "non_retryable",
                next_condition: "该批次已完成，此通知仅作历史记录。",
              }
            : {
                ...inferenceNotice,
                attempts: 2,
                stop_reason: "deadline",
              },
        ],
        snapshot: 17,
        next_cursor: older ? null : "older-notices",
        has_more: !older,
      },
    });
  });
  await page.goto("/#flow/42/jobs");
  const notices = page.getByRole("region", { name: "推理通知", exact: true });
  await expect(notices.getByRole("article")).toHaveCount(1);
  await expect(notices).toContainText("尝试 2 / 3 次");
  await expect(notices).toContainText("总预算耗尽");
  await expect(notices).toContainText("推理请求超时");
  await expect(notices).toContainText("worker-inference-1");
  await expect(notices).toContainText("codex");
  await expect(notices).toContainText(inferenceNotice.next_condition);
  await expect(notices.locator("time").first()).toHaveAttribute(
    "datetime",
    now,
  );
  await expect(
    notices.getByRole("button", { name: "重试", exact: true }),
  ).toHaveCount(0);
  await notices.getByRole("button", { name: "读取更多推理通知" }).click();
  const historical = notices.getByRole("article").last();
  await expect(historical).toContainText("历史通知");
  await expect(historical).toContainText("尝试 3 / 3 次");
  await expect(historical).toContainText("身份验证失败");
  await expect(historical).toContainText("不可直接重试");
  await expect(historical).toContainText("该批次已完成，此通知仅作历史记录。");
  // StrictMode can abort and repeat the first read; every initial read must still start a fresh snapshot.
  for (const url of requests.filter((url) => !url.searchParams.has("cursor")))
    expect(Object.fromEntries(url.searchParams)).toEqual({ limit: "20" });
  expect(
    requests
      .filter((url) => url.searchParams.has("cursor"))
      .map((url) => Object.fromEntries(url.searchParams)),
  ).toEqual([{ cursor: "older-notices", snapshot: "17", limit: "20" }]);
  expect(
    await page
      .locator(".detail-body")
      .evaluate((node) => node.scrollWidth <= node.clientWidth),
  ).toBe(true);
  expect(errors).toEqual([]);
});

test("inference notice read failures preserve jobs and loaded notices, with safe empty and error states", async ({
  page,
}) => {
  // A separate read can fail at either boundary; never erase the other list or leak a proxy error body.
  let failNotices = true;
  let failJobs = false;
  let empty = false;
  let mixedSnapshot = false;
  const queries: URL[] = [];
  await page.route("**/api/flows/42/jobs?**", (route) =>
    route.fulfill(
      failJobs
        ? { status: 503, json: { detail: "jobs unavailable" } }
        : {
            json: {
              items: [
                {
                  id: 1,
                  flow_id: 42,
                  kind: "initial",
                  attempt_id: 73,
                  attempt: 1,
                  state: "done",
                  created_at: now,
                  worker_id: "coding-worker",
                },
              ],
              next_cursor: null,
              has_more: false,
            },
          },
    ),
  );
  await page.route("**/api/flows/42/inference-notices?**", (route) => {
    const url = new URL(route.request().url());
    queries.push(url);
    return route.fulfill(
      failNotices
        ? {
            status: 503,
            json: { detail: "private stderr /secret/workspace TOKEN=secret" },
          }
        : {
            json: {
              items:
                empty || url.searchParams.has("cursor")
                  ? []
                  : [inferenceNotice],
              snapshot: mixedSnapshot ? 18 : 17,
              next_cursor:
                empty || url.searchParams.has("cursor") ? null : "next-notice",
              has_more: !empty && !url.searchParams.has("cursor"),
            },
          },
    );
  });
  await page.goto("/#flow/42/jobs");
  const notices = page.getByRole("region", { name: "推理通知", exact: true });
  await expect(notices.getByRole("alert")).toContainText("推理通知读取失败");
  await expect(page.locator(".timeline")).toContainText("coding-worker");
  await expect(page.getByRole("tabpanel")).not.toContainText("TOKEN=secret");
  failNotices = false;
  await notices.getByRole("button", { name: "重新读取推理通知" }).click();
  await expect(notices.getByRole("article")).toHaveCount(1);
  failNotices = true;
  await notices.getByRole("button", { name: "读取更多推理通知" }).click();
  await expect(notices.getByRole("alert")).toBeVisible();
  await expect(notices.getByRole("article")).toHaveCount(1);
  await expect(page.locator(".timeline")).toContainText("coding-worker");
  failNotices = false;
  mixedSnapshot = true;
  await notices.getByRole("button", { name: "重新读取推理通知" }).click();
  await expect(notices.getByRole("alert")).toContainText("快照已变化");
  await expect(notices.getByRole("article")).toHaveCount(1);
  mixedSnapshot = false;
  await notices.getByRole("button", { name: "重新读取推理通知" }).click();
  await expect(notices.getByRole("alert")).toHaveCount(0);
  expect(
    queries.slice(-2).map((url) => Object.fromEntries(url.searchParams)),
  ).toEqual([
    { limit: "20", cursor: "next-notice", snapshot: "17" },
    { limit: "20", cursor: "next-notice", snapshot: "17" },
  ]);
  failJobs = true;
  await refreshWorkspace(page);
  await expect(
    page.getByRole("button", { name: /读取失败：jobs unavailable/ }),
  ).toBeVisible();
  await expect(notices.getByRole("article")).toHaveCount(1);
  expect(queries.at(-1)?.searchParams.has("snapshot")).toBe(false);
  failJobs = false;
  empty = true;
  await refreshWorkspace(page);
  await expect(notices).toContainText("暂无推理通知");
  await expect(notices.getByRole("article")).toHaveCount(0);
});

test("late inference notices cannot overwrite another Flow", async ({
  page,
}) => {
  // A late response must not appear in the new Flow even if the transport ignores abort.
  await page.addInitScript(() => {
    const fetchOriginal = window.fetch;
    window.fetch = async (input, options) => {
      if (!String(input).includes("/inference-notices"))
        return fetchOriginal(input, options);
      const response = await fetchOriginal(input, {
        ...options,
        signal: undefined,
      });
      const body = await response.clone().json();
      sessionStorage.setItem("notice-completed", body.items[0].next_condition);
      return response;
    };
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let requested = false;
  await page.route("**/api/flows/*/inference-notices?**", async (route) => {
    const old = new URL(route.request().url()).pathname.includes("/42/");
    if (old) {
      requested = true;
      await gate;
    }
    return route.fulfill({
      json: {
        items: [
          {
            ...inferenceNotice,
            next_condition: old ? "旧 Flow 请求" : "新 Flow 请求",
          },
        ],
        snapshot: 17,
        next_cursor: null,
        has_more: false,
      },
    });
  });
  await page.route("**/api/flows/43", (route) =>
    route.fulfill({
      json: {
        ...flow,
        id: 43,
        title: "另一个 Flow",
        reason: "原因",
        next_condition: "条件",
        sources: [],
      },
    }),
  );
  await page.goto("/#flow/42/jobs");
  await expect.poll(() => requested).toBe(true);
  await page.evaluate(() => {
    location.hash = "flow/43/jobs";
  });
  await expect(
    page.getByRole("heading", { name: "另一个 Flow" }),
  ).toBeVisible();
  const notices = page.getByRole("region", { name: "推理通知", exact: true });
  await expect(notices).toContainText("新 Flow 请求");
  release();
  await expect
    .poll(() => page.evaluate(() => sessionStorage.getItem("notice-completed")))
    .toBe("旧 Flow 请求");
  // Wait for the late fetch to reach React, not just for the network route to release.
  await page.evaluate(
    () =>
      new Promise<void>((resolve) =>
        requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
      ),
  );
  await expect(notices).toContainText("新 Flow 请求");
  await expect(notices).not.toContainText("旧 Flow 请求");
});

test("shared virtual lists preserve distant focus, omitted gaps and keyboard order", async ({
  page,
}) => {
  // A focused first row must stay at its old location while the viewport displays a distant range.
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/flows?**", (route) => {
    const url = new URL(route.request().url());
    const phase = url.searchParams.get("phase");
    const start = Number(url.searchParams.get("cursor") ?? 0);
    const rows = (phase: string, size: number) =>
      Array.from({ length: size }, (_, i) => ({
        ...flow,
        id: (phase === "running" ? 42 : 200) + start + i,
        lifecycle: phase,
        phase,
        title: `${phase} Flow ${start + i}`,
      }));
    return route.fulfill({
      json: {
        items: phase
          ? rows(phase, 70 - start)
          : [...rows("queued", 25), ...rows("running", 25)],
        next_cursor: phase ? null : "25",
        has_more: !phase,
        counts: { queued: 70, running: 70, review: 0, blocked: 0, archived: 0 },
      },
    });
  });
  await page.route("**/api/flows/111", (route) =>
    route.fulfill({
      json: {
        ...flow,
        id: 111,
        title: "running Flow 69",
        reason: "正在验证",
        next_condition: "等待验证完成",
        sources: [],
      },
    }),
  );
  await page.route("**/api/flows/111/jobs?**", (route) => {
    const start = Number(
      new URL(route.request().url()).searchParams.get("cursor") ?? 0,
    );
    return route.fulfill({
      json: {
        items: Array.from({ length: Math.min(50, 90 - start) }, (_, i) => ({
          id: 90 - start - i,
          flow_id: 111,
          attempt_id: 73,
          attempt: start + i + 1,
          kind: "initial",
          state: "done",
          worker_id: "worker-1",
          created_at: new Date(
            Date.parse(now) - (start + i) * 1000,
          ).toISOString(),
          started_at: now,
          updated_at: now,
          finished_at: now,
          error_code: null,
        })),
        next_cursor: start + 50 < 90 ? String(start + 50) : null,
        has_more: start + 50 < 90,
      },
    });
  });
  const scrollToEnd = async (root: Locator, last: Locator) => {
    // Measured rows can shrink estimated gaps after a jump; re-read the end before checking navigation.
    await expect(async () => {
      await root.evaluate(async (node) => {
        node.scrollTop = node.scrollHeight;
        for (let i = 0; i < 4; i++) await new Promise(requestAnimationFrame);
      });
      await expect(last).toBeInViewport({ timeout: 250 });
    }).toPass({ timeout: 5000 });
  };
  const checkPinnedNavigation = async (
    root: Locator,
    first: Locator,
    next: Locator,
    last: Locator,
  ) => {
    await root.evaluate((node) => {
      node.scrollTop = 0;
    });
    await first.focus();
    await scrollToEnd(root, last);
    await expect(first).toBeFocused();
    await expect(first).not.toBeInViewport();
    expect(await root.evaluate((node) => node.scrollTop)).toBeGreaterThan(2000);
    await page.keyboard.press("Tab");
    await expect(next).toBeFocused();
    await expect(next).toBeInViewport();
    await page.keyboard.press("Shift+Tab");
    await expect(first).toBeFocused();
    await expect(first).toBeInViewport();
  };
  await page.goto("/#board");
  for (const phase of ["queued", "running"]) {
    const root = page.locator(`[data-phase="${phase}"]`);
    await expect
      .poll(async () => {
        await root.evaluate((node) => {
          node.scrollTop = node.scrollHeight;
        });
        return root
          .locator("[data-window-list]")
          .getAttribute("data-window-count");
      })
      .toBe("70");
  }
  const board = page.locator('[data-phase="running"]');
  await checkPinnedNavigation(
    board,
    board.getByRole("button", { name: /running Flow 0 / }),
    board.getByRole("button", { name: /running Flow 1 / }),
    board.getByRole("button", { name: /running Flow 69 / }),
  );
  await board.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await board.getByRole("button", { name: /running Flow 69 / }).click();
  const rail = page.locator(".rail-scroll");
  await expect(
    rail.locator('[data-window-list="侧栏-queued"]'),
  ).toHaveAttribute("data-window-count", "70");
  await expect(
    rail.locator('[data-window-list="侧栏-running"]'),
  ).toHaveAttribute("data-window-count", "70");
  await checkPinnedNavigation(
    rail,
    rail.getByRole("button", { name: "queued Flow 0", exact: true }),
    rail.getByRole("button", { name: "queued Flow 1", exact: true }),
    rail.getByRole("button", { name: "running Flow 69", exact: true }),
  );
  await page.getByRole("tab", { name: "执行记录", exact: true }).click();
  await page.getByRole("button", { name: "读取更多执行记录" }).click();
  const jobs = page.locator('[data-window-list="执行记录"]');
  await expect(jobs).toHaveAttribute("data-window-count", "90");
  const detail = page.locator(".detail-body");
  await scrollToEnd(detail, page.getByText("initial #90", { exact: true }));
  await detail.evaluate((node) => {
    node.scrollTop = 0;
  });
  await expect(page.getByText("initial #1", { exact: true })).toBeInViewport();
  for (const list of await page.locator("[data-window-list]").all())
    expect(
      await list.locator(":scope > [data-window-row]").count(),
    ).toBeLessThanOrEqual(60);
  expect(errors).toEqual([]);
});

for (const width of [1440, 390]) {
  test(`six-state preview keeps finalizing in running and only business archives in archived at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const items: FlowDetail[] = [
      { ...blockedFlow, ...flow, title: "实现与验证进行中" },
      {
        ...blockedFlow,
        id: 43,
        lifecycle: "queued",
        phase: "queued",
        title: "等待开始的新任务",
      },
      {
        ...blockedFlow,
        id: 44,
        lifecycle: "review",
        phase: "review",
        title: "等待审核的变更",
      },
      {
        ...blockedFlow,
        id: 45,
        title: "PR 关闭，等待处理",
      },
      {
        ...blockedFlow,
        id: 46,
        lifecycle: "finalizing",
        phase: "running",
        action: "finalizing",
        archive_reason: "succeeded",
        archive_summary: "PR 已合并，等待收尾。",
        title: "PR 合并，正在安全收尾",
        reason: "正在结束本次执行，尚未归档",
        next_condition: "等待原 Worker 收尾完成",
      },
      { ...archivedFlow, id: 47, title: "本次执行已成功归档" },
      {
        ...archivedFlow,
        id: 48,
        archive_reason: "abandoned",
        title: "本次执行已废弃归档",
        archive_summary: "需求调整，结束本次执行。",
      },
    ];
    await mockFlows(page, () => items);
    await page.goto("/#board");
    await expect(page.locator(".col-header")).toHaveText([
      "待处理1",
      "进行中2",
      "待审核1",
      "受阻1",
      "已归档2",
    ]);
    for (const [id, phase, status] of [
      [42, "running", "进行中"],
      [43, "queued", "待处理"],
      [44, "review", "待审核"],
      [45, "blocked", "受阻"],
      [46, "running", "进行中"],
      [47, "archived", "已归档 · 成功"],
      [48, "archived", "已归档 · 废弃"],
    ] as const) {
      // Color-only cards must still expose their phase and archive outcome.
      if (width === 390)
        await page.locator(`.mobile-stages .phase-${phase}`).click();
      const marker = page.locator(`.card[data-flow="${id}"]`).getByRole("img");
      await expect(marker).toHaveCount(1);
      await expect(marker).toHaveAccessibleName(status);
    }
    if (width === 390)
      await page.locator(".mobile-stages .phase-running").click();
    if (width === 390) {
      const group = page.locator(".bar-status");
      const path = (await page.locator(".bar-path").boundingBox())!;
      expect((await group.boundingBox())!.x - path.x - path.width).toBeCloseTo(
        12,
      );
      await expectEvenIconSpacing(group, 3);
    }
    await expect(page.locator(".column.phase-finalizing")).toHaveCount(0);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-default-${width}.png`,
    });
    const search = page
      .locator(".workspace-bar")
      .getByRole("combobox", { name: "搜索任务与筛选条件" });
    await expect(search).toBeVisible();
    // A broad local match should fit in three slots even with every phase loaded.
    await search.fill("owner/agentflow");
    await expect(page.getByRole("option")).toHaveCount(3);
    await page.screenshot({
      path: `${artifactRoot}/loaded-flow-search-${width}.png`,
    });
    await search.fill("没有这个任务");
    await expect(page.getByRole("status")).toContainText("没有匹配项");
    await search.fill("status:arch");
    await expect(page.getByRole("option", { name: /已归档/ })).toContainText(
      "status:archived",
    );
    await search.fill("is:arch");
    const archivedOption = page.getByRole("option", { name: /已归档/ });
    await expect(archivedOption).toContainText("is:archived");
    await archivedOption.click();
    await expect(search).toHaveValue("is:archived ");
    const query = page.waitForRequest((request) => {
      const url = new URL(request.url());
      return (
        url.pathname === "/api/flows" &&
        url.searchParams.get("q") === "is:archived"
      );
    });
    await search.press("Enter");
    await query;
    await search.fill("is:done");
    await search.press("Enter");
    await expect(page.getByRole("alert")).toContainText(
      "is: 支持 active（活跃）或 archived（已归档）。",
    );
    expect(new URL(page.url()).searchParams.get("q")).toBe("is:archived");
    await search.fill("");
    // The old snapshot can still offer Flow 46 until the unfiltered board reloads.
    await Promise.all([
      page.waitForResponse((response) => {
        const url = new URL(response.url());
        return url.pathname === "/api/flows" && !url.searchParams.get("q");
      }),
      search.press("Enter"),
    ]);
    await search.press("Escape");
    await search.fill("安全收尾");
    await expect(
      page.getByRole("option", { name: /安全收尾.*#46/ }),
    ).toBeVisible();
    await search.press("ArrowDown");
    await search.press("Enter");
    await expect(page).toHaveURL(/#flow\/46\/conversation$/);
    await page.getByRole("tab", { name: "概览" }).click();
    await expect(page.locator(".detail-head .badge")).toHaveText("进行中");
    await expect(page.locator(".task-facts")).toContainText(
      "finalizing / 进行中",
    );
    await expect(
      page.getByRole("heading", { name: "正在收尾（finalizing）" }),
    ).toBeVisible();
    await expect(
      page.getByRole("button", { name: /^(重试|重新开工|归档)$/ }),
    ).toHaveCount(0);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-execution-finalizing-${width}.png`,
    });
    await page.evaluate(() => {
      location.hash = "flow/47/overview";
    });
    await expect(page.locator(".detail-head .badge")).toHaveText(
      "已归档 · 成功",
    );
    const reopen = page.getByRole("button", { name: "重新开工", exact: true });
    await reopen.click({ trial: true });
    await expect(
      page.getByRole("button", { name: "重试", exact: true }),
    ).toHaveCount(0);
    await expect(page.locator(".task-facts")).toContainText("归档时间");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-execution-archived-actions-${width}.png`,
    });
    const archivedAt = page.getByText("归档时间", { exact: true });
    await archivedAt.scrollIntoViewIfNeeded();
    await expect(archivedAt.locator("+ dd")).toBeInViewport({ ratio: 1 });
    // The fixed composer sits outside the overview scroller. Show the execution
    // start, outcome and branch together, including on a narrow phone.
    await page
      .locator(".task-facts")
      .evaluate((el) => el.scrollIntoView({ block: "start" }));
    for (const field of ["开工时间", "归档结果", "本次执行结论", "分支"]) {
      await expect(
        page.getByText(field, { exact: true }).locator("+ dd"),
      ).toBeInViewport({ ratio: 1 });
    }
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-execution-archived-facts-${width}.png`,
    });
    await reopen.click({ trial: true });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    expect(errors).toEqual([]);
  });
}

test("overview identifies coding paused without a PR", async ({ page }) => {
  await mockFlows(page, () => [
    {
      ...flow,
      lifecycle: "review",
      phase: "review",
      pr_number: null,
      pr_url: null,
      action: "awaiting_input",
      reason: "编码已暂停，未创建 PR",
      next_condition: "有新内容时继续编码，也可以直接归档；不要求回复",
      sources: [],
    },
  ]);
  await page.goto("/#flow/42/overview");
  const card = page.locator(".execution-summary");
  await expect(card.getByRole("heading")).toHaveText("编码已暂停");
  await card.screenshot({
    path: "../../../.amp/in/artifacts/paused-action.png",
  });
});

test("open Flow overview follows its SSE events and resynchronizes on ready", async ({
  page,
}) => {
  // Claims and start confirmations can change only the detail. A missed completion
  // on reconnect must also replace the actions without unmounting the owner's draft.
  let selected: FlowDetail = {
    ...flow,
    action: "initial:running",
    reason: "等待 Worker 确认开始",
    next_condition: "等待执行确认",
    sources: [],
  };
  const sibling = { ...selected, id: 43, title: "另一个 Flow" };
  await mockFlows(page, () => [selected, sibling]);
  let holdOpening!: (route: Route) => void;
  const opening = new Promise<Route>((resolve) => (holdOpening = resolve));
  await page.route("**/api/flows/42", holdOpening, { times: 1 });
  const detailReads: (string | null)[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.pathname === "/api/flows/42")
      detailReads.push(url.searchParams.get("sync"));
  });
  let connected!: (route: Route) => void;
  const connection = () =>
    new Promise<Route>((resolve) => {
      connected = resolve;
    });
  let next = connection();
  await page.route("**/api/flow-events", (route) => connected(route));
  let cursor = 0;
  const send = async (event: string, data: object) => {
    const route = await next;
    next = connection();
    await route.fulfill({
      contentType: "text/event-stream",
      body: `retry: 10\nid: ${++cursor}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
    });
  };
  await page.goto("/#flow/42/overview", { waitUntil: "domcontentloaded" });
  const card = page.locator(".execution-summary");
  const draft = page.locator(".flow-input textarea");
  // Ready must leave the opening source sync alive while the projection advances.
  const delayed = await opening;
  const original = selected;
  selected = { ...selected, state_version: 3, reason: "等待领取确认" };
  await send("ready", {});
  await expect(card).toContainText(selected.reason);
  expect(detailReads).toEqual([null, "false"]);
  const openingRequest = delayed.request();
  expect(openingRequest.failure()).toBeNull();
  await Promise.all([
    page.waitForEvent(
      "requestfinished",
      (request) => request === openingRequest,
    ),
    delayed.fulfill({ json: original }),
  ]);
  expect(openingRequest.failure()).toBeNull();
  await page.getByRole("tab", { name: "会话", exact: true }).click();
  await draft.fill("保留这段草稿");
  await page.getByRole("tab", { name: "概览", exact: true }).click();
  await send("flow.status.v1", {
    flow_id: sibling.id,
    payload: {
      status: {
        lifecycle: "blocked",
        updated_at: "2026-10-18T00:00:00Z",
        current_attempt_id: sibling.current_attempt_id,
        archive_reason: null,
      },
    },
  });
  await expect(page.locator(".phase-blocked.rail-group .flow-tab")).toHaveText(
    sibling.title,
  );
  expect(detailReads).toEqual([null, "false"]);
  // The sibling update has rendered without another detail read to mask a stale overwrite.
  await expect(card).toContainText(selected.reason);
  await expect(card).not.toContainText(original.reason);

  selected = {
    ...selected,
    state_version: 4,
    reason: "初始编码正在执行",
    next_condition: "等待 Worker 返回执行结果",
  };
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(card).toContainText(selected.reason);
  await expect(card).toContainText(selected.next_condition);

  selected = { ...blockedFlow, state_version: 5 };
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(card.getByRole("heading")).toHaveText(selected.action);
  await expect(card).toContainText(selected.reason);
  await expect(card).toContainText(selected.next_condition);
  await expect(card.getByRole("button", { name: "重试" })).toBeVisible();
  await expect(page.locator(".detail-head .badge")).toHaveText("受阻");

  await page.route(
    "**/api/flows/42?sync=false",
    (route) => route.fulfill({ status: 503 }),
    { times: 1 },
  );
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(page.getByRole("alert")).toContainText("刷新 Flow 失败");
  await expect(card.getByRole("button", { name: "重试" })).toBeVisible();
  selected = { ...archivedFlow, state_version: 2 };
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(page.getByRole("alert")).toHaveCount(0);
  await expect(card.getByRole("heading")).toHaveText(blockedFlow.action);
  selected = { ...archivedFlow, state_version: 6 };
  await send("ready", {});
  await expect(card.getByRole("heading")).toHaveText("已归档 · 成功");
  await expect(card.getByRole("button", { name: "重新开工" })).toBeVisible();
  await expect(card.getByRole("button", { name: "重试" })).toHaveCount(0);
  await expect(draft).toHaveValue("保留这段草稿");
  await (await next).fulfill({ status: 204 });
});

for (const command of ["retry", "agent-tasks"]) {
  test(`a delayed ${command} response preserves the newer SSE detail`, async ({
    page,
  }) => {
    // Recovery can clear backoff while the owner is still waiting for a command receipt.
    let selected = blockedFlow;
    await mockFlows(page, () => [selected]);
    let emit!: () => void;
    const commandStarted = new Promise<void>((resolve) => (emit = resolve));
    await page.route("**/api/flow-events", async (route) => {
      await commandStarted;
      await route.fulfill({
        contentType: "text/event-stream",
        body: 'retry: 60000\nevent: flow.detail.v1\ndata: {"flow_id":42,"payload":{}}\n\n',
      });
    });
    let release!: () => void;
    const delayed = new Promise<void>((resolve) => (release = resolve));
    await page.route(`**/api/flows/42/${command}`, async (route) => {
      selected = {
        ...blockedFlow,
        state_version: blockedFlow.state_version + 1,
        reason: "校验退避已结束",
        next_condition: "等待写入确认",
      };
      emit();
      await delayed;
      await route.fulfill({ json: blockedFlow });
    });
    await page.goto("/#flow/42/overview", { waitUntil: "domcontentloaded" });
    const card = page.locator(".execution-summary");
    await expect(card).toContainText(blockedFlow.reason);
    if (command === "retry") {
      await card.getByRole("button", { name: "重试" }).click();
    } else {
      await page.getByRole("tab", { name: "会话", exact: true }).click();
      await page.locator(".flow-input textarea").fill("继续执行");
      await page.getByRole("button", { name: "发送", exact: true }).click();
      await page.getByRole("tab", { name: "概览", exact: true }).click();
    }
    await expect(card).toContainText("校验退避已结束");
    release();
    if (command === "retry")
      await expect(card.getByRole("status")).toContainText("重试请求已受理");
    else {
      await page.getByRole("tab", { name: "会话", exact: true }).click();
      await expect(
        page.getByRole("button", { name: "消息已记录" }),
      ).toBeVisible();
      await page.getByRole("tab", { name: "概览", exact: true }).click();
    }
    await expect(card).toContainText(selected.reason);
    await expect(card).toContainText(selected.next_condition);
  });
}

test("a manual source sync failure survives a successful ready refresh", async ({
  page,
}) => {
  let selected = blockedFlow;
  await mockFlows(page, () => [selected]);
  // Simulate loss of the replay cursor on the existing connection during a toolbar refresh.
  let emitReady!: () => void;
  const ready = new Promise<void>((resolve) => (emitReady = resolve));
  let connections = 0;
  await page.route("**/api/flow-events", async (route) => {
    connections++;
    await ready;
    await route.fulfill({
      contentType: "text/event-stream",
      body: "retry: 60000\nevent: ready\ndata: {}\n\n",
    });
  });
  await page.goto("/#flow/42/overview", { waitUntil: "domcontentloaded" });
  const card = page.locator(".execution-summary");
  await expect(card).toContainText(selected.reason);
  await expect.poll(() => connections).toBeGreaterThan(0);
  const originalConnections = connections;
  let holdProjection!: (route: Route) => void;
  const projection = new Promise<Route>(
    (resolve) => (holdProjection = resolve),
  );
  await page.route("**/api/flows/42?sync=false", holdProjection, { times: 1 });
  await page.route(
    "**/api/flows/42",
    async (route) => {
      emitReady();
      await projection;
      await route.fulfill({ status: 503 });
    },
    { times: 1 },
  );
  await refreshWorkspace(page);
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("503");
  selected = { ...selected, state_version: 3, reason: "已重新读取本地状态" };
  await (await projection).fulfill({ json: selected });
  await expect(card).toContainText(selected.reason);
  await expect(alert).toContainText("503");
  selected = { ...selected, state_version: 4, reason: "来源同步请求已受理" };
  await refreshWorkspace(page);
  await expect(card).toContainText(selected.reason);
  await expect(alert).toHaveCount(0);
  expect(connections).toBe(originalConnections);
});

for (const query of ["", "is:active"]) {
  test(`Flow SSE moves a sibling despite late pages and replays after reconnect (filter: ${query || "all"})`, async ({
    page,
  }) => {
    const selected = { ...flow, reason: "", next_condition: "", sources: [] };
    const sibling: FlowDetail = { ...selected, id: 43, title: "另一项任务" };
    await mockFlows(page, () => [selected, sibling]);
    const listReads: Record<string, string>[] = [];
    page.on("request", (request) => {
      const url = new URL(request.url());
      if (url.pathname === "/api/flows")
        listReads.push(Object.fromEntries(url.searchParams));
    });
    const expectedReads = [{ ...(query ? { q: query } : {}), limit: "50" }];
    const ready = "id: 0\nevent: ready\ndata: {}\n\n";
    const status = (lifecycle: string, micros: string) => ({
      lifecycle,
      updated_at: `2026-10-18T00:00:00.${micros}Z`,
      current_attempt_id: sibling.current_attempt_id,
      archive_reason: null,
    });
    const frame = (n: number, name: string, payload: object, id = sibling.id) =>
      `id: ${n}\nevent: ${name}\ndata: ${JSON.stringify({ flow_id: id, payload })}\n\n`;
    let reconnect!: () => void;
    const disconnected = new Promise<void>((resolve) => (reconnect = resolve));
    let connections = 0;
    await page.route("**/api/flow-events", async (route) => {
      if (++connections > 1) await disconnected;
      await route.fulfill({
        contentType: "text/event-stream",
        body:
          connections === 1
            ? `retry: 50\n${ready}${frame(1, "flow.job.finished.v2", { job_id: 7, kind: "initial", state: "failed", status: status("blocked", "000001") })}: keep-alive\n\n`
            : `retry: 60000\nevent: flow.result.v1\ndata: {}\n\n` +
              frame(2, "flow.status.v1", {
                status: status("archived", "000003"),
              }) +
              frame(3, "flow.status.v1", {
                status: status("review", "000002"),
              }) +
              frame(
                4,
                "flow.status.v1",
                { status: status("blocked", "000004") },
                777,
              ),
      });
    });
    await page.goto(`/?q=${query}#flow/42/overview`);
    // The shared snapshot still places the sibling in running when the event arrives.
    await expect(
      page.locator(".phase-running.rail-group .flow-tab"),
    ).toHaveText([selected.title!]);
    await expect(
      page.locator(".phase-blocked.rail-group .flow-tab"),
    ).toHaveText(sibling.title!);
    await expect(page.locator(".rail-inbox .count")).toHaveText("1");
    expect(listReads).toEqual(expectedReads);
    reconnect();
    await expect(page.locator(".rail-inbox .count")).toHaveText("0");
    await expect(
      page.locator(".phase-archived.rail-group .flow-tab"),
    ).toHaveText(query ? [] : [sibling.title!]);
    expect(listReads).toEqual(expectedReads);
  });
}

test("detail reads synchronize sidebar and board without reloading the page", async ({
  page,
}) => {
  // A worker can fail a Flow after the board loaded, before its detail is opened.
  let current: FlowDetail = {
    ...flow,
    phase: "running",
    reason: "正在执行",
    next_condition: "等待执行结果",
    sources: [],
  };
  const other = { ...current, id: 43, title: "仍在执行的 Flow" };
  await mockFlows(page, () => [current, other]);
  await page.goto("/#board");
  await expect(page.locator(".column.phase-running .card")).toHaveCount(2);
  const listReads: string[] = [];
  page.on("request", (req) => {
    if (new URL(req.url()).pathname === "/api/flows") listReads.push(req.url());
  });
  current = {
    ...current,
    lifecycle: "blocked",
    phase: "blocked",
    action: "failed",
    state_version: 3,
    reason: "Flow 已失败",
  };
  await page.locator('.card[data-flow="42"]').click();
  await expect(page.locator(".detail-head .badge")).toHaveText("受阻");
  await expect(page.locator(".rail-group.phase-running .count")).toHaveText(
    "1",
  );
  await expect(page.locator(".rail-group.phase-blocked .flow-tab")).toHaveText(
    flow.title!,
  );
  await expect(page.locator(".rail-group.phase-blocked .count")).toHaveText(
    "1",
  );
  await page.getByRole("tab", { name: "概览", exact: true }).click();
  await expect(page.locator(".task-facts")).toContainText("blocked / 受阻");
  expect(listReads).toEqual([]);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/detail-board-sync-failed.png",
  });

  current = {
    ...current,
    lifecycle: "review",
    phase: "review",
    action: "awaiting_review",
    state_version: 4,
    reason: "PR 已打开，当前没有待执行任务",
    next_condition: "等待审核或人工合并",
  };
  await refreshWorkspace(page);
  await expect(page.locator(".detail-head .badge")).toHaveText("待审核");
  await expect(page.locator(".rail-group.phase-blocked .flow-tab")).toHaveCount(
    0,
  );
  await expect(page.locator(".rail-group.phase-blocked .count")).toHaveText(
    "0",
  );
  await expect(page.locator(".rail-group.phase-review .count")).toHaveText("1");

  // Same-phase updates must also replace cached card titles.
  const updatedTitle = "更新后的任务标题";
  current = { ...current, title: updatedTitle, state_version: 5 };
  await refreshWorkspace(page);
  await expect(page.locator(".detail-head h1")).toHaveText(updatedTitle);
  await expect(page.locator(".rail-group.phase-review .flow-tab")).toHaveText(
    updatedTitle,
  );
  await page.screenshot({
    path: "../../../.amp/in/artifacts/detail-board-sync-review.png",
  });
  await page.getByRole("button", { name: "返回看板", exact: true }).click();
  await expect(page.locator(".column.phase-review .card")).toContainText(
    updatedTitle,
  );
  await expect(page.locator(".column.phase-running .card")).toHaveText(
    /仍在执行的 Flow/,
  );
  await expect(page.locator(".column.phase-blocked .card")).toHaveCount(0);
});

test("retry disables both commands until commit, then refreshes detail and board", async ({
  page,
}) => {
  let current = blockedFlow;
  await mockFlows(page, () => [current]);
  let finish = () => {};
  const committed = new Promise<void>((resolve) => {
    finish = resolve;
  });
  await page.route("**/api/flows/42/retry", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().headers()["content-type"]).toBe("application/json");
    expect(route.request().postDataJSON()).toEqual({});
    await committed;
    current = {
      ...current,
      lifecycle: "queued",
      phase: "queued",
      action: "initial:queued",
      state_version: 3,
      reason: "等待 Worker",
      next_condition: "等待调度",
    };
    return route.fulfill({ json: current });
  });
  await page.goto("/#flow/42/overview");
  await page.getByRole("button", { name: "重试", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "正在提交重试…" }),
  ).toBeDisabled();
  await expect(
    page.getByRole("button", { name: "归档", exact: true }),
  ).toBeDisabled();
  await expect(page.locator(".rail-group.phase-blocked .count")).toHaveText(
    "1",
  );
  finish();
  await expect(
    page.locator(".execution-summary").getByRole("status"),
  ).toContainText("重试请求已受理");
  await expect(page.locator(".detail-head .badge")).toHaveText("待处理");
  await expect(page.locator(".rail-group.phase-blocked .count")).toHaveText(
    "0",
  );
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  await page.evaluate(() => {
    location.hash = "board";
  });
  await expect(page.locator(".column.phase-queued .card")).toContainText(
    flow.title!,
  );
  await expect(page.locator(".column.phase-blocked .card")).toHaveCount(0);
});

for (const [code, message] of [
  ["retry_stop_pending", "停止确认"],
  ["retry_no_change", "没有可重试的任务"],
  ["network", "无法确认重试是否已提交"],
]) {
  test(`retry failure explains ${code} without reporting success or resending`, async ({
    page,
  }) => {
    await page.route("**/api/flows/42", (route) =>
      route.fulfill({ json: blockedFlow }),
    );
    let requests = 0;
    await page.route("**/api/flows/42/retry", (route) => {
      requests++;
      return code === "network"
        ? route.abort("failed")
        : route.fulfill({ status: 409, json: { detail: code } });
    });
    await page.goto("/#flow/42/overview");
    const retry = page.getByRole("button", { name: "重试", exact: true });
    await retry.click();
    await expect(
      page.locator(".execution-summary").getByRole("alert"),
    ).toContainText(message);
    await expect(
      page.locator(".execution-summary").getByRole("status"),
    ).toHaveCount(0);
    await expect(retry).toBeEnabled();
    expect(requests).toBe(1);
  });
}

for (const width of [1440, 390]) {
  test(`one-click archive waits for finalization then resumes at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current: FlowDetail = {
      ...blockedFlow,
      pr_number: null,
      pr_url: null,
      title: "结束本次执行并保留全部历史",
    };
    await mockFlows(page, () => [current]);
    let requests = 0;
    let finish: () => void = () => {};
    const committed = new Promise<void>((resolve) => {
      finish = resolve;
    });
    await page.route("**/api/flows/42/archive", async (route) => {
      requests++;
      expect(route.request().method()).toBe("POST");
      expect(route.request().headers()["content-type"]).toBe(
        "application/json",
      );
      expect(route.request().postDataJSON()).toEqual({
        reason: "abandoned",
        summary: "",
        expected_attempt_id: 73,
      });
      await committed;
      current = {
        ...current,
        lifecycle: "finalizing",
        phase: "running",
        archive_reason: "abandoned",
        archive_summary: null,
        state_version: 3,
        reason: "已受理结束请求，正在停止和收尾",
        next_condition: "等待停止确认、结果对账及收尾完成",
      };
      return route.fulfill({ json: current });
    });
    await page.goto("/?q=repo%3Aowner%2Fagentflow#flow/42/overview");
    const archive = page.getByRole("button", {
      name: "归档",
      exact: true,
    });
    await expect(archive).toBeEnabled();
    await archive.evaluate((el) => el.scrollIntoView({ block: "center" }));
    await archive.click({ trial: true });
    await expect(archive).toBeInViewport({ ratio: 1 });
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-one-click-archive-${width}.png`,
      animations: "disabled",
    });
    await archive.click();
    await expect(
      page.getByRole("button", { name: "正在请求归档…" }),
    ).toBeDisabled();
    await expect(
      page.getByRole("button", { name: "重试", exact: true }),
    ).toBeDisabled();
    await expect(page.locator(".detail-head .badge")).toHaveText("受阻");
    finish();
    await expect(
      page.locator(".execution-summary").getByRole("status"),
    ).toContainText("归档请求已受理");
    await expect(page.locator(".rail-group.phase-running .count")).toHaveText(
      "1",
    );
    await expect(page.locator(".rail-inbox").getByRole("status")).toHaveCount(
      0,
    );
    await expect(page.locator(".detail-head .badge")).toHaveText("进行中");
    await expect(page.locator(".task-facts")).toContainText(
      "finalizing / 进行中",
    );
    await expect(page.getByText("归档时间", { exact: true })).toHaveCount(0);
    await expect(
      page.getByRole("button", { name: "重新开工", exact: true }),
    ).toHaveCount(0);
    await expect(page.locator(".rail-group.phase-archived .count")).toHaveText(
      "0",
    );
    current = {
      ...current,
      lifecycle: "archived",
      phase: "archived",
      archived_at: now,
      state_version: 4,
      reason: "本次执行已归档",
      next_condition: "可重新开工",
    };
    await refreshWorkspace(page);
    await expect(page.locator(".detail-head .badge")).toHaveText(
      "已归档 · 废弃",
    );
    await expect(page.locator(".task-facts")).toContainText("归档时间");
    await expect(page.locator(".task-facts")).not.toContainText("本次执行结论");
    await page.reload();
    await expect(page.locator(".detail-head .badge")).toHaveText(
      "已归档 · 废弃",
    );
    await page.getByRole("tab", { name: "会话" }).click();
    await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
    await page.getByRole("tab", { name: "概览" }).click();
    await expect(
      page.getByRole("button", { name: "重试", exact: true }),
    ).toHaveCount(0);
    await expect(page.getByText(/同一 Flow 开始新的执行/)).toContainText(
      "新 PR",
    );
    let resumeRequests = 0;
    const reopenAgent = page
      .locator(".round-actions")
      .getByLabel("新一轮编码 Agent");
    await expect(reopenAgent).toHaveValue("");
    await reopenAgent.click();
    await expect(
      page.getByRole("option", { name: "Amp", exact: true }),
    ).toBeVisible();
    await page.getByRole("option", { name: "Amp", exact: true }).click();
    await page.screenshot({
      path: `${artifactRoot}/attempt-agent-reopen-${width}.png`,
    });
    let resume = () => {};
    const resumed = new Promise<void>((resolve) => {
      resume = resolve;
    });
    await page.route("**/api/flows/42/resume", async (route) => {
      resumeRequests++;
      expect(route.request().method()).toBe("POST");
      expect(route.request().headers()["content-type"]).toBe(
        "application/json",
      );
      expect(route.request().postDataJSON()).toEqual({
        expected_attempt_id: 73,
        coding_agent: "amp",
      });
      await resumed;
      current = {
        ...current,
        lifecycle: "queued",
        phase: "queued",
        current_attempt_id: 108,
        current_attempt_coding_agent: "amp",
        action: "initial:queued",
        next_condition: "等待可用 Worker 领取任务",
        attempt_started_at: "2026-10-18T12:00:00Z",
        updated_at: "2026-10-18T12:00:00Z",
        revision_cycles: 0,
        worker_id: null,
        branch: null,
        archived_at: null,
        archive_reason: null,
        archive_summary: null,
        state_version: 5,
        reason: "已重新开工，等待处理",
      };
      return route.fulfill({ json: current });
    });
    await page.getByRole("button", { name: "重新开工", exact: true }).click();
    await expect(
      page.getByRole("button", { name: "正在重新开工…" }),
    ).toBeDisabled();
    await expect(page.locator(".detail-head .badge")).toHaveText(
      "已归档 · 废弃",
    );
    resume();
    await expect(
      page.locator(".execution-summary").getByRole("status"),
    ).toContainText("重新开工请求已受理");
    await expect(page.locator(".detail-head .badge")).toHaveText("待处理");
    await page.getByRole("tab", { name: "会话", exact: true }).click();
    await expect(page.locator(".flow-input .composer-agent")).toHaveText("Amp");
    await page.getByRole("tab", { name: "概览", exact: true }).click();
    await expect(reopenAgent).toHaveCount(0);
    await expect(page.locator(".task-facts")).not.toContainText("Attempt");
    const startLabel = page.getByText("开工时间", { exact: true });
    await page
      .locator(".task-facts")
      .evaluate((el) => el.scrollIntoView({ block: "start" }));
    await expect(startLabel.locator("+ dd")).toBeInViewport({ ratio: 1 });
    await expect(page.getByText("尚未创建", { exact: true })).toBeInViewport({
      ratio: 1,
    });
    await expect(startLabel.locator("+ dd")).toHaveText(
      await page.evaluate(() =>
        new Date("2026-10-18T12:00:00Z").toLocaleString(),
      ),
    );
    await page.screenshot({
      path: `${artifactRoot}/flow-execution-restarted-${width}.png`,
      animations: "disabled",
    });
    await expect(page).toHaveURL(
      /q=repo%3Aowner%2Fagentflow#flow\/42\/overview/,
    );
    await expect(page.getByText("归档时间", { exact: true })).toHaveCount(0);
    await page.evaluate(() => {
      location.hash = "board";
    });
    if (width === 390)
      await page
        .locator(".mobile-stages")
        .getByRole("button", { name: /待处理/ })
        .click();
    await expect(
      page
        .locator('.column.phase-queued [data-flow="42"]')
        .getByRole("img", { name: "待处理", exact: true }),
    ).toBeVisible();
    await expect(page.locator(".column.phase-archived .card")).toHaveCount(0);
    expect(requests).toBe(1);
    expect(resumeRequests).toBe(1);
  });
}

for (const action of ["archive", "resume"] as const) {
  for (const failure of ["conflict", "network"] as const) {
    test(`lifecycle commands ${action} ${failure} preserve state without success or automatic resubmission`, async ({
      page,
    }) => {
      // A stale tab can target an old Attempt; a lost response can follow a committed write.
      const current = action === "archive" ? blockedFlow : archivedFlow;
      await mockFlows(page, () => [current]);
      let requests = 0;
      await page.route(`**/api/flows/42/${action}`, (route) => {
        requests++;
        expect(route.request().postDataJSON()).not.toHaveProperty(
          "coding_agent",
        );
        return failure === "network"
          ? route.abort("failed")
          : route.fulfill({
              status: 409,
              json: { detail: `${action}_rejected` },
            });
      });
      await page.goto("/#flow/42/overview");
      await page
        .getByRole("button", {
          name: action === "archive" ? "归档" : "重新开工",
          exact: true,
        })
        .click();
      await expect(
        page.locator(".execution-summary").getByRole("alert"),
      ).toContainText(failure === "conflict" ? "未受理" : "无法确认");
      await expect(
        page.locator(".execution-summary").getByRole("alert"),
      ).toContainText("刷新核对");
      await expect(
        page.locator(".execution-summary").getByRole("status"),
      ).toHaveCount(0);
      await expect(page.locator(".detail-head .badge")).toHaveText(
        action === "archive" ? "受阻" : "已归档 · 成功",
      );
      expect(requests).toBe(1);
    });
  }
}

test("a retry finishing after navigation cannot overwrite another flow", async ({
  page,
}) => {
  await page.route("**/api/flows/42", (route) =>
    route.fulfill({ json: blockedFlow }),
  );
  await page.route("**/api/flows/43", (route) =>
    route.fulfill({
      json: {
        ...flow,
        id: 43,
        title: "另一条 Flow",
        reason: "正在执行",
        next_condition: "等待结果",
        sources: [],
      },
    }),
  );
  let finish = () => {};
  const committed = new Promise<void>((resolve) => {
    finish = resolve;
  });
  await page.route("**/api/flows/42/retry", async (route) => {
    await committed;
    return route.fulfill({
      json: {
        ...flow,
        lifecycle: "queued",
        phase: "queued",
        state_version: 3,
        reason: "已重排",
        next_condition: "等待 Worker",
        sources: [],
      },
    });
  });
  await page.goto("/#flow/42/overview");
  await page.getByRole("button", { name: "重试", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "正在提交重试…" }),
  ).toBeDisabled();
  await page.evaluate(() => {
    location.hash = "flow/43/overview";
  });
  await expect(
    page.getByRole("heading", { name: "另一条 Flow", exact: true }),
  ).toBeVisible();
  const completed = page.waitForResponse("**/api/flows/42/retry");
  finish();
  await completed;
  await expect(
    page.getByRole("heading", { name: "另一条 Flow", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "重试", exact: true }),
  ).toHaveCount(0);
  await expect(
    page.locator(".execution-summary").getByRole("status"),
  ).toHaveCount(0);
});

test("overview sources explain sync progress separately from historical gaps", async ({
  page,
}) => {
  // A new sync retains its last result: pending + no_session must not claim
  // there is still no session, and a history gap must not look like a read error.
  const sources: SourceStatus[] = [
    {
      source: "github",
      status: "pending",
      reason: null,
      last_success_at: "2026-10-20T06:42:31.689912Z",
      limitations: ["remote_deleted_or_pre_ingestion_versions_unrecoverable"],
    },
    {
      source: "issue.comments",
      status: "available",
      reason: null,
      last_success_at: "2026-10-20T06:42:33.701871Z",
      limitations: [],
    },
    {
      source: "issue.description",
      status: "partial",
      reason: null,
      last_success_at: "2026-10-20T06:42:32.510914Z",
      limitations: ["pre_ingestion_edits_and_deleted_bodies_unrecoverable"],
    },
    {
      source: "issue.reactions",
      status: "partial",
      reason: null,
      last_success_at: "2026-10-20T06:42:32.557021Z",
      limitations: ["reaction_removals_have_no_webhook_or_revision_clock"],
    },
    {
      source: "issue.timeline",
      status: "available",
      reason: null,
      last_success_at: "2026-10-20T06:42:32.505066Z",
      limitations: [],
    },
    {
      source: "worker",
      status: "pending",
      reason: "no_session",
      last_success_at: null,
      limitations: [],
    },
  ];
  await page.route("**/api/flows/42", (route) =>
    route.fulfill({
      json: {
        ...flow,
        reason: "正在验证",
        next_condition: "等待验证结果",
        sources,
      },
    }),
  );
  await page.goto("/#flow/42/overview");
  const list = page.getByRole("list", { name: "数据来源明细" });
  const github = list.getByRole("listitem").filter({
    has: page.getByText("GitHub 同步入口", { exact: true }),
  });
  await expect(github).toContainText("等待同步");
  await expect(github).toContainText("上次成功同步：");
  await expect(github.locator("time")).toHaveAttribute(
    "datetime",
    "2026-10-20T06:42:31.689912Z",
  );
  await expect(list.getByText("历史记录受限", { exact: true })).toHaveCount(2);
  await expect(list).toContainText("无法完整追踪表情回应的移除记录。");
  await expect(list).toContainText("上次读取：尚无执行会话");
  await expect(list).toContainText("上次成功同步：暂无记录");
  await expect(list).not.toContainText("no_session");
  await expect(list).not.toContainText("unrecoverable");
  await expect(list.getByText("读取失败", { exact: true })).toHaveCount(0);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 1200 });
    await list.scrollIntoViewIfNeeded();
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await list.screenshot({
      path: `../../../.amp/in/artifacts/source-list-${width}.png`,
    });
  }
});

test("conversation sources keep routine diagnostics collapsed and surface actionable failures", async ({
  page,
}) => {
  // Historical coverage limits and a not-yet-created worker session are normal
  // on a new flow; an actual read failure must still be visible and retryable.
  const historyLimit = "pre_ingestion_edits_and_deleted_bodies_unrecoverable";
  const historyExplanation = "无法恢复首次采集前的正文编辑历史和已删除的正文。";
  let sources: SourceStatus[] = [
    {
      source: "issue.description",
      status: "partial",
      reason: null,
      last_success_at: now,
      limitations: [historyLimit],
    },
    {
      source: "worker",
      status: "available",
      reason: null,
      last_success_at: now,
      limitations: [],
    },
    {
      source: "pr.commits",
      status: "partial",
      reason: null,
      last_success_at: now,
      limitations: ["github_pr_commit_list_maximum_250"],
    },
    {
      source: "pr.review_threads",
      status: "partial",
      reason: null,
      last_success_at: now,
      limitations: ["thread_state_has_no_remote_change_timestamp"],
    },
  ];
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        ...activityAfter(route.request().url(), [activity]),
        sources,
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const status = page.getByRole("region", { name: "会话数据状态" });
  const details = status.locator("details");
  const warning = status.getByRole("alert");
  await expect(status).toBeVisible();
  await expect(details).not.toHaveAttribute("open");
  await expect(
    status.getByText(historyExplanation, { exact: true }),
  ).toBeHidden();
  await expect(warning).toHaveCount(0);
  await details.locator("summary").click();
  await expect(
    status.getByText("GitHub 最多返回此 PR 的 250 条提交记录。", {
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    status.getByText("评审讨论状态缺少远端变更时间，无法精确还原变更历史。", {
      exact: true,
    }),
  ).toBeVisible();
  await details.locator("summary").click();
  await status.screenshot({
    path: "../../../.amp/in/artifacts/closed-pr-sources-normal.png",
  });

  sources = [
    ...sources,
    {
      source: "issue.timeline",
      status: "unavailable",
      reason: "unexpected_response",
      last_success_at: null,
      limitations: [],
    },
  ];
  await refreshWorkspace(page);
  await expect(warning).toContainText("Issue 时间线：来源返回了无法识别的数据");
  await expect(warning).not.toContainText("PR 提交记录");
  await expect(warning).not.toContainText("PR 评审讨论");
  await warning.screenshot({
    path: "../../../.amp/in/artifacts/closed-pr-sources-desktop.png",
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.locator("body")).toHaveJSProperty("scrollWidth", 390);
  await warning.screenshot({
    path: "../../../.amp/in/artifacts/closed-pr-sources-mobile.png",
  });
  await page.setViewportSize({ width: 1440, height: 900 });
  sources = [
    sources[0],
    { ...sources[1], status: "unavailable", reason: "no_session" },
  ];
  await refreshWorkspace(page);
  await expect(status.getByRole("status")).toHaveText("尚无执行会话");
  await expect(warning).toHaveCount(0);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/sources-empty.png",
  });
  sources = [sources[0], { ...sources[1], reason: "no_worker" }];
  await refreshWorkspace(page);
  await expect(status.getByRole("status")).toHaveText(
    "尚未绑定 Worker，暂不读取执行会话",
  );
  await expect(warning).toHaveCount(0);

  sources = [sources[0], { ...sources[1], reason: "query_timeout" }];
  await refreshWorkspace(page);
  await expect(warning).toContainText("执行会话：会话读取超时");
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/sources-warning.png",
  });
  await details.locator("summary").click();
  await expect(
    status.getByText(historyExplanation, { exact: true }),
  ).toBeVisible();
  await expect(status.locator("time").first()).toHaveAttribute("datetime", now);
  await page.setViewportSize({ width: 390, height: 844 });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/sources-details-mobile.png",
    fullPage: true,
  });

  sources = sources.map((source) => ({
    ...source,
    status: "available",
    reason: null,
    limitations: [],
  }));
  await warning.getByRole("button", { name: "重新同步" }).click();
  await expect(warning).toHaveCount(0);
  await expect(status.getByRole("status")).toHaveCount(0);

  // Unexplained or newly introduced partial coverage must not be hidden.
  for (const limitations of [[], ["new_unknown_limitation"]]) {
    sources = [{ ...sources[0], status: "partial", limitations }];
    await refreshWorkspace(page);
    await expect(warning).toContainText("内容采集不完整");
  }
});

test("activity content hierarchy keeps provenance secondary and expandable", async ({
  page,
}) => {
  await page.clock.setFixedTime(new Date(now));
  const description = {
    ...activity,
    author: "b1indsight",
    source: "issue.description",
    title: "测试 agentflow 是否正常运行",
    body: "如果能正常响应就返回 ok",
    body_length: Array.from("如果能正常响应就返回 ok").length,
    prior: true,
    previous_version: null,
    url: "https://example.test/issues/85",
    metadata: { issue_number: 85, repository: "b1indsight/agentflow" },
  };
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [description],
        next_cursor: null,
        has_more: false,
        snapshot: 2,
        total: 1,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const message = page.locator("article[data-entry='comment-1']");
  const time = message.locator("time");
  await expect(time).toHaveText(/^\d{2}:\d{2}$/);
  await expect(time).toHaveAttribute(
    "title",
    await page.evaluate((value) => new Date(value).toLocaleString(), now),
  );
  await expect(message.getByText("此前交互", { exact: true })).toBeVisible();
  await expect(message.getByText("此前交互", { exact: true })).toHaveAttribute(
    "title",
    "发生于此 Flow 创建之前的历史内容",
  );
  await expect(
    message.getByRole("heading", { name: description.title }),
  ).toBeVisible();
  await expect(
    message.getByText(description.body, { exact: true }),
  ).toBeVisible();
  const github = message.getByRole("link", { name: "在 GitHub 中查看" });
  await expect(github).toHaveAttribute("href", description.url);
  await expect(github).toHaveAttribute("title", "在 GitHub 中查看");
  await expect(github).toHaveText("");
  await expect(github.locator("svg")).toBeVisible();
  const metadata = message.locator(".message-provenance");
  const toggle = message.getByRole("button", { name: "来源信息与查询定位" });
  await expect(toggle).toHaveAccessibleName("来源信息与查询定位");
  await expect(toggle).toHaveAttribute("title", "来源信息与查询定位");
  await expect(toggle).toHaveText("");
  await expect(toggle.locator("svg")).toBeVisible();
  const expectUnframedIcon = async () => {
    for (const control of [github, toggle]) {
      await expect(control).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
      await expect(control).toHaveCSS("border-top-width", "0px");
      await expect(control).toHaveCSS("outline-style", "none");
    }
  };
  const expectCornerIcon = async () => {
    // Both controls must stay adjacent when the separate metadata panel expands.
    const icon = await toggle.boundingBox();
    const time = await message.locator("time").boundingBox();
    const link = await github.boundingBox();
    if (!icon || !time || !link)
      throw new Error("Message controls are missing");
    expect(icon.width).toBeLessThanOrEqual(28);
    expect(icon.height).toBeGreaterThanOrEqual(24);
    expect(link.width).toBeLessThanOrEqual(28);
    expect(time.x - icon.x - icon.width).toBeCloseTo(4);
    expect(time.y).toBeGreaterThanOrEqual(icon.y);
    expect(Math.abs(link.y - icon.y)).toBeLessThan(1);
    expect(icon.x - link.x - link.width).toBeCloseTo(4);
    // Plus and refresh have different path extents even with equal SVG boxes.
    // Only measure toolbar triggers, not buttons inside the closed create dialog.
    const ink = await page
      .locator(".workspace-actions > button:visible svg, .message-actions svg")
      .evaluateAll((icons) =>
        icons.map((svg) => {
          const bounds = [...svg.children].map((shape) => {
            const rect = shape.getBoundingClientRect();
            const style = getComputedStyle(shape);
            const stroke =
              style.stroke === "none"
                ? 0
                : parseFloat(style.strokeWidth) *
                  (style.vectorEffect === "non-scaling-stroke"
                    ? 1
                    : Math.hypot(
                        (shape as SVGGraphicsElement).getScreenCTM()!.a,
                        (shape as SVGGraphicsElement).getScreenCTM()!.b,
                      ));
            return {
              left: rect.left - stroke / 2,
              right: rect.right + stroke / 2,
              top: rect.top - stroke / 2,
              bottom: rect.bottom + stroke / 2,
            };
          });
          const left = Math.min(...bounds.map((b) => b.left)),
            right = Math.max(...bounds.map((b) => b.right)),
            top = Math.min(...bounds.map((b) => b.top)),
            bottom = Math.max(...bounds.map((b) => b.bottom));
          return {
            width: right - left,
            height: bottom - top,
            centerY: (top + bottom) / 2,
          };
        }),
      );
    for (const icon of ink) {
      expect(Math.max(icon.width, icon.height)).toBeCloseTo(14, 1);
    }
    const [githubInk, infoInk] = ink.slice(-2);
    expect(Math.abs(githubInk.width - infoInk.width)).toBeLessThan(0.5);
    expect(Math.abs(githubInk.height - infoInk.height)).toBeLessThan(0.5);
    expect(Math.abs(githubInk.centerY - infoInk.centerY)).toBeLessThan(0.5);
  };
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(metadata).not.toBeVisible();
  await expectCornerIcon();
  await expectUnframedIcon();
  await page.locator(".content").screenshot({
    path: "../../../.amp/in/artifacts/activity-icons-aligned-desktop.png",
  });
  await toggle.hover();
  await expectUnframedIcon();
  await page.locator(".content").screenshot({
    path: "../../../.amp/in/artifacts/activity-icons-aligned-hover-desktop.png",
  });
  await github.focus();
  await github.press("Tab");
  await expect(toggle).toBeFocused();
  await toggle.press("Enter");
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  await expect(metadata.getByLabel("文本")).toContainText("issue_number");
  await expectCornerIcon();
  await expectUnframedIcon();
  await expect(toggle.locator("svg path").first()).toHaveCSS(
    "stroke-width",
    "3px",
  );
  await page.locator(".content").screenshot({
    path: "../../../.amp/in/artifacts/activity-icons-aligned-details-desktop.png",
  });
  await toggle.press("Space");
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(metadata).not.toBeVisible();
  await toggle.evaluate((element) => element.blur());
  await page.setViewportSize({ width: 390, height: 844 });
  await expectCornerIcon();
  await expectUnframedIcon();
  await page.locator(".content").screenshot({
    path: "../../../.amp/in/artifacts/activity-icons-aligned-mobile.png",
  });
  await toggle.click();
  await expect(metadata.getByLabel("文本")).toContainText("issue_number");
  await expectCornerIcon();
  await expectUnframedIcon();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.locator(".content").screenshot({
    path: "../../../.amp/in/artifacts/activity-icons-aligned-details-mobile.png",
  });
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  await expect(metadata.getByLabel("文本")).toContainText("issue_number");
  await expectCornerIcon();
});

test("uses console DTOs and a collapsible edited hint with the previous-version diff", async ({
  page,
}) => {
  await page.goto("/");
  await expect(page.locator(".card[data-flow='42']").first()).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-board.png",
    fullPage: true,
  });
  await page.locator(".card[data-flow='42']").first().click();
  await expect(
    page.getByRole("heading", { name: "真实 DTO Flow" }),
  ).toBeVisible();
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("真实活动正文")).toBeVisible();
  const edited = page.getByRole("button", { name: "已编辑", exact: true });
  await expect(edited).toHaveAttribute("aria-expanded", "false");
  await expect(page.getByRole("button", { name: "查看历史版本" })).toHaveCount(
    0,
  );
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-edited-collapsed.png",
    fullPage: true,
  });
  await edited.focus();
  await page.keyboard.press("Enter");
  const diff = page.getByRole("region", { name: "与上一版的差异" });
  await expect(diff.locator(".diff-code-delete")).toHaveText("原来的活动正文");
  await expect(diff.locator(".diff-code-insert")).toHaveText("真实活动正文");
  await expect(diff.locator(".diff-code-edit").first()).toBeVisible();
  await expect(edited).toHaveAttribute("aria-expanded", "true");
  expect(
    await page
      .locator("[data-window-list]")
      .evaluateAll((lists) =>
        lists.every(
          (list) =>
            list.querySelectorAll(":scope > [data-window-row]").length <= 60,
        ),
      ),
  ).toBe(true);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-edited-diff.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(diff).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-edited-mobile.png",
    fullPage: true,
  });
  await edited.click();
  await expect(diff).toHaveCount(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.getByRole("tab", { name: "概览" }).click();
  await expect(page.getByRole("heading", { name: "任务信息" })).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-overview.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByText("更新", { exact: true }).scrollIntoViewIfNeeded();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-overview-times-mobile.png",
    fullPage: true,
  });
});

test("reads a complete patch once and windows parsed rows without losing line numbers or text safety", async ({
  page,
}) => {
  // One large hunk crosses both the former 16K response boundary and several DOM windows.
  const rows = Array.from(
    { length: 450 },
    (_, i) => `第 ${i + 1} 行正文，完整保留这次观察到的内容。`,
  );
  const text = [
    "--- 上一版",
    "+++ 当前版本",
    "@@ -1,450 +1,450 @@",
    ...rows.map((s) => `-${s}`),
    ...rows.map((s) => `+更新后的${s}`),
    "@@ -900 +900 @@",
    '-<script>alert("old")</script>',
    '+<img src=x onerror="alert(1)">',
  ].join("\n");
  expect(text.length).toBeGreaterThan(16384);
  let requests = 0;
  await page.route("**/api/flows/42/activity/content?**", async (route) => {
    requests++;
    const url = new URL(route.request().url());
    expect(url.searchParams.has("offset")).toBe(false);
    expect(url.searchParams.has("limit")).toBe(false);
    await route.fulfill({
      json: {
        key: activity.key,
        version: 2,
        previous_version: 1,
        text,
        next_offset: null,
        total: text.length,
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const edited = page.getByRole("button", { name: "已编辑", exact: true });
  await edited.click();
  const diff = page.getByRole("region", { name: "与上一版的差异" });
  const next = diff.getByRole("button", { name: "下一段差异" });
  await expect(diff.locator(".diff-line")).toHaveCount(200);
  await expect(diff.locator(".diff-gutter-delete").first()).toHaveText("1");
  expect(
    await diff.locator(".diff-window").evaluate((node) => node.clientHeight),
  ).toBeLessThanOrEqual(480);
  await diff.screenshot({
    path: "../../../.amp/in/artifacts/console-diff-long.png",
  });
  for (let i = 0; i < 4; i++) {
    await next.click();
    expect(await diff.locator(".diff-line").count()).toBeLessThanOrEqual(200);
  }
  await expect(diff.locator(".diff-code-insert").last()).toHaveText(
    '<img src=x onerror="alert(1)">',
  );
  await expect(diff.locator(".diff-gutter-insert").last()).toHaveText("900");
  await expect(diff.locator("script, img")).toHaveCount(0);
  await expect(next).toBeDisabled();
  await diff.getByRole("button", { name: "上一段差异" }).click();
  const firstNumber = diff
    .locator(".diff-line")
    .first()
    .locator(".diff-gutter-insert")
    .last();
  await expect(firstNumber).toHaveText("151");
  await edited.click();
  await edited.click();
  await expect(firstNumber).toHaveText("151");
  // Virtual rows and tab navigation unmount the diff, but its version is immutable.
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await edited.click();
  await expect(firstNumber).toHaveText("151");
  expect(requests).toBe(1);
});

test("surfaces API failures without replacing existing UI", async ({
  page,
}) => {
  const listReads: string[] = [];
  await page.route("**/api/flows?**", (route) => {
    listReads.push(new URL(route.request().url()).search);
    if (listReads.length === 1)
      return route.fulfill({ status: 503, json: { detail: "服务暂不可用" } });
    return route.fallback();
  });
  await page.goto("/");
  const retry = page
    .getByRole("button", { name: "读取失败：服务暂不可用（重试）" })
    .first();
  await expect(retry).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-error.png",
    fullPage: true,
  });
  // Retrying from one column must restore the shared first page for every group.
  await retry.click();
  await expect(page.locator(".column.phase-running .card")).toHaveText(
    /真实 DTO Flow/,
  );
  await expect(retry).toHaveCount(0);
  expect(listReads).toEqual(["?limit=50", "?limit=50"]);
});

for (const width of [1440, 390]) {
  test(`conversation prefetches before the page boundary without moving the reading position at ${width}px`, async ({
    page,
  }) => {
    // Leave enough unread messages for fast scrolling while the next page is delayed.
    await page.setViewportSize({ width, height: 900 });
    const cursors: string[] = [];
    let releasePage!: () => void;
    const pageGate = new Promise<void>((resolve) => {
      releasePage = resolve;
    });
    await page.route("**/api/flows/42/activity?**", async (route) => {
      const url = new URL(route.request().url());
      expect(url.searchParams.has("refresh")).toBe(false);
      const cursor = url.searchParams.get("cursor");
      if (cursor) {
        cursors.push(`${cursor}:${url.searchParams.get("snapshot")}`);
        await pageGate;
      }
      const start = cursor ? 20 : 0;
      return route.fulfill({
        json: {
          items: Array.from({ length: 20 }, (_, i) => {
            const n = start + i;
            const body = [
              `会话正文 ${n}`,
              ...Array.from(
                { length: 3 + (n % 3) },
                () => "下滑阅读时，后续消息会提前读取，当前内容保持稳定。",
              ),
            ].join("\n\n");
            return {
              ...activity,
              key: `prefetch-${n}`,
              author: n % 2 ? "assistant" : "owner",
              body,
              body_length: body.length,
              previous_version: null,
            };
          }),
          snapshot: 2,
          total: 40,
          next_cursor: cursor ? null : "page-2",
          has_more: !cursor,
          sources: [],
          changes: {},
        },
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = page.locator(".detail-body");
    const list = page.locator('[data-window-list="会话活动"]');
    await expect(list).toHaveAttribute("data-window-count", "20");
    expect(cursors).toEqual([]);
    const reading = await root.evaluate(async (node) => {
      // Allow the virtual list to settle after scrolling.
      for (let step = 0; step < 2; step++) {
        node.scrollTop = node.scrollHeight - node.clientHeight * 4.5;
        for (let i = 0; i < 6; i++) await new Promise(requestAnimationFrame);
      }
      const bounds = node.getBoundingClientRect();
      const entries = [...node.querySelectorAll<HTMLElement>("[data-entry]")];
      // The bottom composer can leave only intersecting long messages on mobile.
      const entry =
        entries.find((item) => {
          const rect = item.getBoundingClientRect();
          return rect.top >= bounds.top && rect.bottom <= bounds.bottom;
        }) ??
        entries.find((item) => {
          const rect = item.getBoundingClientRect();
          return rect.top < bounds.bottom && rect.bottom > bounds.top;
        })!;
      return {
        key: entry.dataset.entry!,
        top: entry.getBoundingClientRect().top,
        remaining:
          node.querySelector(".load-sentinel")!.getBoundingClientRect().top -
          bounds.bottom,
        viewport: node.clientHeight,
      };
    });
    expect(reading.remaining).toBeGreaterThan(reading.viewport * 3);
    await expect.poll(() => cursors).toEqual(["page-2:null"]);
    await expect(list).toHaveAttribute("data-window-count", "20");
    const positions = root.evaluate(async (node, key) => {
      const values: number[] = [];
      for (let i = 0; i < 18; i++) {
        await new Promise<void>((resolve) =>
          requestAnimationFrame(() => setTimeout(resolve, 0)),
        );
        values.push(
          node.querySelector(`[data-entry="${key}"]`)!.getBoundingClientRect()
            .top,
        );
      }
      return values;
    }, reading.key);
    releasePage();
    await expect(list).toHaveAttribute("data-window-count", "40");
    expect(
      Math.max(...(await positions).map((top) => Math.abs(top - reading.top))),
    ).toBeLessThan(2);
    expect(cursors).toEqual(["page-2:null"]);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/conversation-prefetch-${width}.png`,
    });
  });
}

test("jump to latest scrolls through replies as the current snapshot loads", async ({
  page,
}) => {
  // A long first page keeps automatic prefetch out of reach until the user jumps.
  const items = Array.from({ length: 61 }, (_, i) => ({
    ...activity,
    key: `jump-${i}`,
    body: [`回复 ${i}`, ...Array(8).fill("会话正文")].join("\n\n"),
  }));
  const cursors: string[] = [];
  let release!: () => void;
  const secondPage = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route("**/api/flows/42/activity?**", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    const start = Number(params.get("cursor"));
    if (start) cursors.push(`${start}:${params.get("snapshot")}`);
    if (start === 20) await secondPage;
    return route.fulfill({
      json: activityPage(items.slice(start, start + 20), start, items.length),
    });
  });
  await page.goto("/#flow/42/conversation");
  const jump = page.getByRole("button", { name: "跳到最新回复" });
  await expect(jump).toBeInViewport();
  await expect(jump).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  const positions = await page
    .locator(".detail-body")
    .evaluateHandle((root) => {
      root.scrollTop = root.clientHeight;
      const from = root.scrollTop;
      const end = root.scrollHeight - root.clientHeight;
      const intermediate = new Set<number>();
      root.addEventListener("scroll", () => {
        if (root.scrollTop > from && root.scrollTop < end - 1)
          intermediate.add(root.scrollTop);
      });
      return intermediate;
    });
  expect(cursors).toEqual([]);
  await jump.click();
  await expect(jump).toHaveText("");
  await expect(jump).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  const spinner = jump.locator("svg");
  await expect(spinner).toHaveCSS("animation-name", "spin");
  // A slow next page must not freeze the viewport or teleport it to the loaded tail.
  await expect
    .poll(() => positions.evaluate((seen) => seen.size))
    .toBeGreaterThan(2);
  await expect.poll(() => cursors).toEqual(["20:null"]);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/conversation-jump-pending.png",
  });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await expect(spinner).toHaveCSS("animation-name", "none");
  await page.emulateMedia({ reducedMotion: "no-preference" });
  release();
  await expect(page.getByText("回复 60", { exact: true })).toBeInViewport();
  await expect(
    page.getByRole("button", { name: "已到当前本地快照末尾 · 点击刷新" }),
  ).toBeInViewport();
  await expect(jump).toBeEnabled();
  expect(cursors).toEqual(["20:null", "40:null", "60:null"]);
});

test("conversation keeps loading when fast pages extend the same collapsed tool group", async ({
  page,
}) => {
  // Fast responses can batch busy=true/false into one render. Folded tools leave the sentinel in place.
  const items: ActivityItem[] = Array.from({ length: 61 }, (_, index) => {
    const body = index === 60 ? "工具活动之后的正文" : `工具记录 ${index}`;
    return {
      ...activity,
      key: `fast-tool-${index}`,
      source: "worker",
      kind: index === 60 ? "message" : index % 2 ? "tool_result" : "tool_call",
      author: index % 2 ? "tool" : "assistant",
      title: "exec",
      body,
      body_length: body.length,
      previous_version: null,
      metadata: {
        attempt_id: 1,
        session_id: "fast-tools",
        session_generation: 0,
        call_id: `call-${Math.floor(index / 2)}`,
      },
    };
  });
  const pages = Array.from({ length: 4 }, (_, index) =>
    activityPage(
      items.slice(index * 20, (index + 1) * 20),
      index * 20,
      items.length,
    ),
  );
  await page.addInitScript((pages) => {
    const fetch = window.fetch;
    window.fetch = async (input, init) => {
      const url = new URL(input instanceof Request ? input.url : input);
      if (url.pathname !== "/api/flows/42/activity") return fetch(input, init);
      const start = Number(url.searchParams.get("cursor") ?? 0);
      const result = pages[start / 20];
      const response = Response.json(result);
      response.json = async () => result;
      return response;
    };
  }, pages);
  await page.goto("/#flow/42/conversation");
  // Do not scroll, expand the group or click a load control to make pagination advance.
  await expect(
    page.getByText("工具活动之后的正文", { exact: true }),
  ).toBeVisible();
  const group = page.getByRole("button", { name: /^工具活动/ });
  await expect(group).toHaveAccessibleName("工具活动 · 30 次调用 · 30 条结果");
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(
    page.getByRole("button", { name: "已到当前本地快照末尾 · 点击刷新" }),
  ).toBeVisible();
});

test("large activity stays windowed, re-reads evicted pages, and refreshes explicitly", async ({
  page,
}) => {
  let headSnapshot = 2;
  const rereads: string[] = [],
    errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.route("**/api/flows/42/activity?**", async (route) => {
    const url = new URL(route.request().url());
    if (url.searchParams.get("refresh") === "true") headSnapshot = 3;
    const snapshot = Number(url.searchParams.get("snapshot") ?? headSnapshot);
    const start = Number(url.searchParams.get("cursor") ?? 0);
    rereads.push(`${start}:${url.searchParams.get("snapshot")}`);
    const total = snapshot === 3 ? 321 : 320;
    const items = Array.from(
      { length: Math.min(20, total - start) },
      (_, i) => ({
        ...activity,
        key: `large-${start + i}`,
        occurred_at: new Date(
          Date.parse(now) + (start + i) * 1000,
        ).toISOString(),
        version: snapshot,
        body:
          snapshot === 3 && start + i === 0
            ? "补正的首条消息"
            : `归档正文 ${start + i}`,
        body_length: `归档正文 ${start + i}`.length,
      }),
    );
    return route.fulfill({
      json: {
        ...activityPage(items, start, total, snapshot),
        changes: snapshot === 3 ? { edited: 1 } : {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("归档正文 0", { exact: true })).toBeVisible();
  const root = page.locator(".detail-body");
  const head = await page.locator(".detail-head").boundingBox();
  await expect
    .poll(
      async () => {
        await root.evaluate((x) => {
          x.scrollTop = x.scrollHeight;
        });
        return page
          .locator('[data-window-list="会话活动"]')
          .getAttribute("data-window-count");
      },
      { timeout: 15000 },
    )
    .toBe("320");
  await root.evaluate((x) => {
    x.scrollTop = 0;
  });
  await expect(page.getByText("归档正文 0", { exact: true })).toBeVisible();
  expect(rereads.filter((x) => x === "0:2").length).toBeGreaterThan(0);
  await expect(page.locator('[data-window-list="会话活动"]')).toHaveAttribute(
    "data-window-count",
    "320",
  );
  expect(
    await page
      .locator(".conversation-stream > .window-list > [data-window-row]")
      .count(),
  ).toBeLessThanOrEqual(60);
  expect((await page.locator(".detail-head").boundingBox())?.y).toBe(head?.y);
  await root.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(
    page.getByText("归档正文 319", { exact: true }),
  ).toBeInViewport();
  rereads.length = 0;
  await refreshWorkspace(page);
  await expect(
    page.getByRole("status").filter({ hasText: "快照更新" }),
  ).toBeVisible();
  await expect(page.getByText("归档正文 320", { exact: true })).toBeVisible();
  expect(rereads).toEqual(["320:null"]);
  await root.hover();
  await page.mouse.wheel(0, -100000);
  await expect(
    page.getByText("补正的首条消息", { exact: true }),
  ).toBeInViewport();
  expect(rereads).toContain("0:3");
  expect(errors).toEqual([]);
});

for (const scenario of [
  "messages",
  "collapsed tool groups",
  "expanded tool groups",
]) {
  test(`scrolling up from the conversation boundary keeps ${scenario} steady`, async ({
    page,
  }) => {
    test.setTimeout(45000);
    // Moving the mounted boundary must not change author headers or move results between calls and rows.
    const tools = scenario !== "messages";
    const expanded = scenario === "expanded tool groups";
    const total = tools ? 180 : 320;
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    page.on("console", (message) => {
      if (message.type() === "error") errors.push(message.text());
    });
    await page.addInitScript(() => {
      window.addEventListener("error", (event) => console.error(event.message));
    });
    await page.route("**/api/flows/42/activity?**", (route) => {
      const start = Number(
        new URL(route.request().url()).searchParams.get("cursor") ?? 0,
      );
      return route.fulfill({
        json: activityPage(
          Array.from({ length: 20 }, (_, i) => {
            const n = start + i;
            const message = expanded ? n === 179 : n % 20 === 19;
            const body =
              n % 5 === 0
                ? `第 ${n} 条消息\n\n\`\`\`text\n${"检查变高会话的阅读位置\n".repeat(3 + (n % 11))}\`\`\``
                : `第 ${n} 条消息。${"向上滚动时保留正文阅读位置。".repeat(1 + (n % 4))}`;
            return {
              ...activity,
              key: `steady-${n}`,
              source: tools ? "worker" : activity.source,
              kind: tools
                ? message
                  ? "message"
                  : n % 2
                    ? "tool_result"
                    : "tool_call"
                : activity.kind,
              title: tools ? "exec" : activity.title,
              author: tools && !message && n % 2 ? "tool" : "assistant",
              body,
              body_length: body.length,
              previous_version: null,
              metadata: tools
                ? {
                    attempt_id: 1,
                    session_id: "steady-tools",
                    session_generation: 0,
                    call_id: `call-${Math.floor(n / 2)}`,
                  }
                : {},
            };
          }),
          start,
          total,
        ),
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = page.locator(".detail-body");
    await scrollToSnapshotEnd(page);
    if (expanded)
      await page
        .getByRole("button", { name: /^工具活动/ })
        .first()
        .click();
    await expect
      .poll(
        () =>
          root.evaluate(async (element, total) => {
            element.scrollTop = element.scrollHeight;
            for (let i = 0; i < 4; i++)
              await new Promise(requestAnimationFrame);
            const bounds = element
              .querySelector(`[data-entry="steady-${total - 1}"]`)
              ?.getBoundingClientRect();
            const viewport = element.getBoundingClientRect();
            return Boolean(
              bounds &&
              bounds.top < viewport.bottom &&
              bounds.bottom > viewport.top,
            );
          }, total),
        { timeout: 15000, intervals: [100] },
      )
      .toBe(true);
    const bounds = (await root.boundingBox())!;
    await page.mouse.move(
      bounds.x + bounds.width / 2,
      bounds.y + bounds.height / 2,
    );
    for (let step = 0; step < 18; step++) {
      // Sample during input too: a new body can outgrow its old position before the range settles.
      const [frames] = await Promise.all([
        root.evaluate(async (element) => {
          let overlap = 0,
            rows = 0,
            bodies = 0,
            emptyFrames = 0;
          for (let frame = 0; frame < 18; frame++) {
            await new Promise(requestAnimationFrame);
            const viewport = element.getBoundingClientRect();
            const mounted = [
              ...element.querySelectorAll(
                ".conversation-stream > .window-list > [data-window-row]",
              ),
            ];
            const rectangles = mounted
              .map((row) => row.getBoundingClientRect())
              .filter((rectangle) => rectangle.height > 0);
            // An empty window must not pass merely because there are no overlapping rows.
            if (
              !rectangles.some(
                (row) => row.top < viewport.bottom && row.bottom > viewport.top,
              )
            )
              emptyFrames++;
            for (let i = 1; i < rectangles.length; i++) {
              const previous = rectangles[i - 1],
                current = rectangles[i];
              if (
                current.top < viewport.bottom &&
                previous.bottom > viewport.top
              )
                overlap = Math.max(overlap, previous.bottom - current.top);
            }
            rows = Math.max(rows, mounted.length);
            bodies = Math.max(
              bodies,
              element.querySelectorAll(
                '.message-body, pre[aria-label="工具摘要"]',
              ).length,
            );
          }
          return { overlap, rows, bodies, emptyFrames };
        }),
        page.mouse.wheel(0, -240),
      ]);
      expect(
        frames.overlap,
        `Rows overlapped during wheel step ${step}`,
      ).toBeLessThan(1);
      expect(frames.rows).toBeLessThanOrEqual(60);
      expect(frames.bodies).toBeLessThanOrEqual(60);
      expect(frames.emptyFrames, `Empty window during wheel step ${step}`).toBe(
        0,
      );
      const movement = await root.evaluate(async (element) => {
        // Check several painted frames after input, not just the eventual final position.
        for (let i = 0; i < 6; i++) await new Promise(requestAnimationFrame);
        const top = element.getBoundingClientRect().top;
        const anchor = [...element.querySelectorAll("[data-entry]")].find(
          (row) => row.getBoundingClientRect().bottom > top + 100,
        )!;
        const positions: number[] = [];
        for (let i = 0; i < 12; i++) {
          await new Promise(requestAnimationFrame);
          positions.push(anchor.getBoundingClientRect().top);
        }
        return Math.max(...positions) - Math.min(...positions);
      });
      expect(
        movement,
        `Reading anchor oscillated after wheel step ${step}`,
      ).toBeLessThan(2);
    }
    expect(
      await page
        .locator(".conversation-stream > .window-list > [data-window-row]")
        .count(),
    ).toBeLessThanOrEqual(60);
    expect(errors).toEqual([]);
  });
}

test("height changes above, within and below the reading row preserve its top through every frame", async ({
  page,
}) => {
  // Unlike wheel-only checks, asymmetric expansion distinguishes anchoring from shifting by every height delta.
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/flows/42/activity?**", (route) => {
    const start = Number(
      new URL(route.request().url()).searchParams.get("cursor") ?? 0,
    );
    return route.fulfill({
      json: activityPage(
        Array.from({ length: Math.min(20, 100 - start) }, (_, i) => {
          const n = start + i;
          const body = `高度校准正文 ${n}。${"保留稳定阅读位置。".repeat(3)}`;
          return {
            ...activity,
            key: `resize-${n}`,
            author: n % 2 ? "reviewer" : "owner",
            body,
            body_length: body.length,
            previous_version: null,
            metadata: {
              diagnostics: Array.from(
                { length: 12 },
                (_, i) => `${n}-${i} ${"完整来源信息。".repeat(4)}`,
              ),
            },
          };
        }),
        start,
        100,
      ),
    });
  });
  await page.goto("/#flow/42/conversation");
  const root = page.locator(".detail-body");
  await scrollToSnapshotEnd(page);
  const key = await root.evaluate(async (node) => {
    node.scrollTop = node.scrollHeight - 1800;
    for (let i = 0; i < 6; i++) await new Promise(requestAnimationFrame);
    const top = node.getBoundingClientRect().top + node.clientTop;
    const bottom = top + node.clientHeight;
    return [...node.querySelectorAll<HTMLElement>("article[data-entry]")].find(
      (entry) => {
        const rect = entry.parentElement!.getBoundingClientRect();
        return rect.top >= top && rect.bottom <= bottom;
      },
    )!.dataset.entry!;
  });
  const index = Number(key.slice("resize-".length));
  const anchor = page.locator(`article[data-entry="${key}"]`);
  const before = await anchor.evaluate(
    (entry) => entry.getBoundingClientRect().top,
  );
  for (const relative of [-2, 0, 2]) {
    const toggle = page
      .locator(`article[data-entry="resize-${index + relative}"]`)
      .getByRole("button", { name: "来源信息与查询定位", exact: true });
    await toggle.evaluate((button) => button.focus({ preventScroll: true }));
    for (const expanded of ["true", "false"]) {
      const [frames] = await Promise.all([
        sampleReadingFrames(root, `article[data-entry="${key}"]`),
        page.keyboard.press("Enter"),
      ]);
      await expect(toggle).toHaveAttribute("aria-expanded", expanded);
      expect(
        frames.overlap,
        `Rows overlapped when row ${relative} changed height`,
      ).toBeLessThan(1);
      expect(
        Math.max(...frames.positions.map((top) => Math.abs(top - before))),
        `Offset changed when row ${relative} ${expanded === "true" ? "grew" : "shrank"}: ${JSON.stringify(frames.positions)}`,
      ).toBeLessThan(2);
    }
  }
  expect(errors).toEqual([]);
});

test("thread comments show archived code context automatically with optional line numbers and truncation", async ({
  page,
}) => {
  // GitHub attaches diff hunks to comments, not to the empty thread container.
  const hunk =
    "@@ -94,2 +95,2 @@\n         self.gateway = gateway\n-        self.files = files\n+        self.files = self.gateway.files";
  const replies = [
    {
      ...activity,
      key: "inline-context",
      kind: "inline_comment",
      title: "",
      body: "runtime.files 在哪里被使用",
      body_length: 20,
      previous_version: null,
      metadata: {
        path: "app/controler/runtime.py",
        line: 196,
        original_line: 96,
        code_excerpt: hunk,
        code_summary_truncated: false,
      },
    },
    {
      ...activity,
      key: "inline-truncated",
      author: "reviewer",
      body: "历史代码片段",
      body_length: 6,
      previous_version: null,
      url: "https://github.com/owner/agentflow/pull/87#discussion_r2",
      metadata: {
        path: "app/controler/workers/archived/long-file-name.py",
        line: null,
        code_excerpt:
          "@@ -8,4 +9,4 @@\n context\n-old_value = 1\n+archived_value = 1",
        code_summary_truncated: true,
      },
    },
    {
      ...activity,
      key: "inline-unlocated",
      author: "unknown-line-reviewer",
      body: "评论行不可用",
      body_length: 6,
      previous_version: null,
      url: "https://github.com/owner/agentflow/pull/87#discussion_r3",
      metadata: {
        path: "removed.py",
        code_excerpt: "",
        code_summary_truncated: true,
      },
    },
    {
      ...activity,
      key: "inline-without-code",
      author: "long-github-reviewer-name-for-wrapping",
      deleted: true,
      previous_version: null,
    },
  ];
  await page.route("**/api/flows/42/activity?**", (route) => {
    const parent = new URL(route.request().url()).searchParams.get("parent");
    return route.fulfill({
      json: activityPage(
        parent
          ? replies
          : [
              {
                ...activity,
                kind: "thread",
                title: "",
                body: "",
                body_length: 0,
              },
            ],
        0,
        parent ? replies.length : 1,
      ),
    });
  });
  await page.goto("/#flow/42/conversation");
  const contexts = page.getByRole("region", { name: "评审代码上下文" });
  await expect(contexts).toHaveCount(3);
  await expect(contexts.first()).toContainText("app/controler/runtime.py");
  await expect(contexts.first()).toContainText("Line 96");
  await expect(contexts.first()).not.toContainText("Line 196");
  const diff = contexts.first().getByLabel("版本差异");
  await expect(diff.locator(".diff-code-delete")).toHaveText(
    "self.files = files",
  );
  await expect(diff.locator(".diff-code-insert")).toHaveText(
    "self.files = self.gateway.files",
  );
  await expect(diff.locator(".diff-gutter-delete").first()).toHaveText("95");
  await expect(diff.locator(".diff-gutter-insert").last()).toHaveText("96");
  await expect(diff.locator(".diff-code-delete")).toHaveCSS(
    "background-color",
    "rgba(255, 82, 102, 0.15)",
  );
  await expect(diff.locator(".diff-code-insert")).toHaveCSS(
    "background-color",
    "rgba(26, 255, 91, 0.15)",
  );
  // One inline edit can span several syntax tokens.
  expect(
    (await diff.locator(".diff-code-edit").allTextContents()).join(""),
  ).toBe("self.gateway.");
  await expect(contexts.nth(1).locator(".diff-code-insert")).toHaveText(
    "archived_value = 1",
  );
  await expect(
    contexts.nth(1).locator(".diff-gutter-insert").last(),
  ).toHaveText("10");
  await expect(contexts.nth(1)).not.toContainText("Line");
  await expect(
    page.getByText("仅显示有限代码上下文。", { exact: true }),
  ).toBeVisible();
  await expect(
    contexts.nth(1).getByRole("link", { name: "在 GitHub 查看完整上下文" }),
  ).toHaveAttribute("href", replies[1].url!);
  await expect(contexts.last()).toContainText("无法定位评论行。");
  await expect(contexts.last().getByLabel("版本差异")).toHaveCount(0);
  await expect(
    contexts.last().getByRole("link", { name: "在 GitHub 查看完整上下文" }),
  ).toHaveAttribute("href", replies[2].url!);
  await expect(
    page.getByText("runtime.files 在哪里被使用", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText("真实活动正文", { exact: true })).toBeVisible();
  const replyArticles = page
    .getByRole("region", { name: "线程回复", exact: true })
    .getByRole("article");
  await expect(replyArticles).toHaveCount(4);
  await expect(replyArticles.locator(".message-avatar")).toHaveText([
    "O",
    "R",
    "U",
    "L",
  ]);
  await expect(
    replyArticles.last().getByText("已删除", { exact: true }),
  ).toBeVisible();
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 1200 });
    for (const [index, reply] of replies.entries()) {
      const row = replyArticles.nth(index);
      const avatar = await row.locator(".message-avatar").boundingBox();
      const author = await row
        .getByText(reply.author, { exact: true })
        .boundingBox();
      const body = await row
        .getByText(reply.body, { exact: true })
        .boundingBox();
      const parentAvatar = await page
        .locator(
          "[data-entry='comment-1'] > .message-main > .message-label > .message-avatar",
        )
        .boundingBox();
      expect(avatar!.width).toBeLessThan(parentAvatar!.width);
      expect(avatar!.x).toBeLessThan(author!.x);
      expect(Math.abs(avatar!.x - body!.x)).toBeLessThan(1);
      expect(body!.y).toBeGreaterThanOrEqual(author!.y + author!.height);
    }
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
    expect(
      await diff.evaluate((node) => node.scrollWidth - node.clientWidth),
    ).toBeLessThanOrEqual(1);
    await page.locator("[data-entry='comment-1']").screenshot({
      path: `../../../.amp/in/artifacts/thread-context-bounded-${width}.png`,
    });
    await contexts.last().screenshot({
      path: `../../../.amp/in/artifacts/thread-context-unlocated-${width}.png`,
    });
  }
});

test("thread replies and body continuation use the pinned snapshot and Unicode offsets", async ({
  page,
}) => {
  const thread = { ...activity, kind: "thread", body: "😀", body_length: 3 };
  let bodyReads = 0;
  let replyReads = 0;
  await page.route("**/api/flows/42/activity?**", async (route) => {
    const url = new URL(route.request().url());
    const parent = url.searchParams.get("parent");
    if (parent) {
      replyReads++;
      expect(url.searchParams.get("snapshot")).toBe("2");
    }
    return route.fulfill({
      json: {
        items: parent
          ? [{ ...activity, key: "reply", body: "线程回复正文" }]
          : [thread],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    });
  });
  await page.route("**/api/flows/42/activity/content?**", (route) => {
    bodyReads++;
    const url = new URL(route.request().url());
    expect(url.searchParams.get("offset")).toBe("1");
    expect(url.searchParams.get("version")).toBe("2");
    return route.fulfill({
      json: {
        key: thread.key,
        version: 2,
        text: "后文",
        next_offset: null,
        total: 3,
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("😀后文", { exact: true })).toBeVisible();
  await expect(page.getByText("线程回复正文", { exact: true })).toBeVisible();
  // Both continuations and replies load on mount; StrictMode can abort an initial read.
  const initialBodyReads = bodyReads;
  const initialReplyReads = replyReads;
  // Tab changes unmount the activity row, just as virtual-window eviction does.
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(page.getByText("😀后文", { exact: true })).toBeVisible();
  await expect(page.getByText("线程回复正文", { exact: true })).toBeVisible();
  expect(bodyReads).toBe(initialBodyReads);
  expect(replyReads).toBe(initialReplyReads);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("button", { name: "切换任务" }).click();
  await expect(page.getByRole("dialog", { name: "Flow 导航" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/console-mobile.png",
    fullPage: true,
  });
});

test("empty conversations stay cached until explicit refresh or page reload", async ({
  page,
}) => {
  let reads = 0;
  let snapshot = 0;
  await page.route("**/api/flows/42/activity?**", (route) => {
    reads++;
    const url = new URL(route.request().url());
    if (
      url.searchParams.get("since") === "0" &&
      !url.searchParams.has("refresh")
    )
      snapshot = 2;
    return route.fulfill({
      json: {
        items: snapshot ? [activity] : [],
        snapshot,
        total: snapshot ? 1 : 0,
        next_cursor: null,
        has_more: false,
        sources: [],
        changes: {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const boundary = page.locator(".refresh-boundary");
  await expect(boundary).toBeEnabled();
  const initialReads = reads;
  // A successful empty snapshot is cached data, not an uninitialized conversation.
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(boundary).toBeEnabled();
  expect(reads).toBe(initialReads);
  await boundary.click();
  await expect(page.getByText(activity.body, { exact: true })).toBeVisible();
  expect(reads).toBe(initialReads + 1);
  await page.reload();
  await expect(page.getByText(activity.body, { exact: true })).toBeVisible();
  expect(reads).toBeGreaterThan(initialReads + 1);
});

test("returning to a cached flow keeps it resident when another flow is opened", async ({
  page,
}) => {
  const reads = new Map<number, number>();
  await page.route(/\/api\/flows\/\d+$/, (route) => {
    const id = Number(new URL(route.request().url()).pathname.split("/")[3]);
    return route.fulfill({ json: { ...blockedFlow, id } });
  });
  await page.route(/\/api\/flows\/\d+\/activity\?/, (route) => {
    const id = Number(new URL(route.request().url()).pathname.split("/")[3]);
    const body = `会话 ${id}`;
    reads.set(id, (reads.get(id) ?? 0) + 1);
    return route.fulfill({
      json: {
        items: [{ ...activity, body, body_length: body.length }],
        snapshot: 2,
        total: 1,
        next_cursor: null,
        has_more: false,
        sources: [],
        changes: {},
      },
    });
  });
  const visit = async (id: number) => {
    await page.evaluate((id) => {
      location.hash = `flow/${id}/conversation`;
    }, id);
    await expect(page.getByText(`会话 ${id}`, { exact: true })).toBeVisible();
    await expect(page.locator(".refresh-boundary")).toBeEnabled();
  };
  await page.goto("/#board");
  for (const id of [42, 43, 44, 45]) await visit(id);
  const initialReads = new Map(reads);
  // Revisiting a Flow without fetching must still promote it ahead of less recently read Flows.
  // Hold the mutable detail request: its latency must not hide an already loaded conversation.
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route("**/api/flows/42", async (route) => {
    await gate;
    await route.fulfill({ json: { ...blockedFlow, id: 42 } });
  });
  await visit(42);
  release();
  expect(reads).toEqual(initialReads);
  await visit(46);
  await visit(42);
  expect(reads.get(42)).toBe(initialReads.get(42));
  await visit(43);
  expect(reads.get(43)).toBeGreaterThan(initialReads.get(43)!);
});

test("an oversized refreshed conversation stays readable without retaining its old snapshot", async ({
  page,
}) => {
  let reads = 0;
  let snapshot = 2;
  // Large metadata lives in the items Map, so counting only JSON.stringify(state) would miss it.
  const largeMetadata = "x".repeat(8 * 1024 * 1024);
  await page.route("**/api/flows/42/activity?**", (route) => {
    reads++;
    if (new URL(route.request().url()).searchParams.has("since")) snapshot = 3;
    return route.fulfill({
      json: activityAfter(
        route.request().url(),
        Array.from({ length: snapshot - 1 }, (_, i) => ({
          ...activity,
          key: `message-${i}`,
          version: i + 2,
          body: `快照 ${i + 2}`,
          body_length: 4,
          metadata: i ? { payload: largeMetadata } : {},
        })),
        snapshot,
      ),
    });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("快照 2", { exact: true })).toBeVisible();
  await page.locator(".refresh-boundary").click();
  await expect(page.getByText("快照 3", { exact: true })).toBeVisible();
  const beforeReturn = reads;
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(page.getByText("快照 3", { exact: true })).toBeVisible();
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  expect(reads).toBeGreaterThan(beforeReturn);
  await expect(page.getByRole("alert")).toHaveCount(0);
});

test("refresh resets reply cursors even when the thread version is unchanged", async ({
  page,
}) => {
  let snapshot = 2;
  const reads: string[] = [];
  await page.route("**/api/flows/42/activity?**", async (route) => {
    const url = new URL(route.request().url());
    const parent = url.searchParams.get("parent");
    if (url.searchParams.get("refresh") === "true") snapshot = 3;
    if (parent) {
      const cursor = url.searchParams.get("cursor");
      const pinned = url.searchParams.get("snapshot");
      reads.push(`${cursor}:${pinned}`);
      if (cursor && cursor !== `reply-${pinned}`)
        return route.fulfill({
          status: 422,
          json: { detail: "cursor_invalid" },
        });
      return route.fulfill({
        json: {
          items: [
            {
              ...activity,
              key: `${cursor ? "next" : "reply"}-${pinned}`,
              body: `快照 ${pinned}${cursor ? " 下一页" : ""} 回复`,
            },
          ],
          snapshot,
          total: 2,
          has_more: !cursor,
          next_cursor: cursor ? null : `reply-${pinned}`,
          sources: [],
          changes: {},
        },
      });
    }
    return route.fulfill({
      json: activityAfter(
        url.href,
        [{ ...activity, kind: "thread" }],
        snapshot,
      ),
    });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("快照 2 回复", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "下一页线程回复" }).click();
  await expect(
    page.getByText("快照 2 下一页 回复", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText("快照 2 回复", { exact: true })).toHaveCount(0);
  await refreshWorkspace(page);
  await expect(page.getByText("快照 3 回复", { exact: true })).toBeVisible();
  await expect(
    page.getByText("快照 2 下一页 回复", { exact: true }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "下一页线程回复" }).click();
  await expect(
    page.getByText("快照 3 下一页 回复", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText("快照 3 回复", { exact: true })).toHaveCount(0);
  // StrictMode replays mount reads and aborts the first; only the cursor/snapshot pairs matter.
  await expect
    .poll(() => new Set(reads))
    .toEqual(new Set(["null:2", "reply-2:2", "null:3", "reply-3:3"]));
  await expect(page.getByRole("alert")).toHaveCount(0);
});

test("cached later-page errors retain a working retry after changing tabs", async ({
  page,
}) => {
  const cursors: string[] = [];
  let failures = 1;
  await page.route("**/api/flows/42/activity?**", async (route) => {
    const url = new URL(route.request().url());
    const cursor = url.searchParams.get("cursor");
    if (cursor) {
      cursors.push(`${cursor}:${url.searchParams.get("snapshot")}`);
      if (failures-- > 0) return route.fulfill({ status: 502, body: "" });
    }
    return route.fulfill({
      json: {
        items: [
          {
            ...activity,
            key: cursor ? "later" : "first",
            body: cursor ? "后页正文" : "首页正文",
          },
        ],
        snapshot: 2,
        total: 2,
        has_more: !cursor,
        next_cursor: cursor ? null : "page-2",
        sources: [],
        changes: {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const retry = page.getByRole("button", {
    name: "读取失败：请求失败 (502)（重试）",
  });
  await expect(retry).toBeVisible();
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(retry).toBeVisible();
  await retry.click();
  await expect(page.getByText("后页正文", { exact: true })).toBeVisible();
  expect(cursors).toEqual(["page-2:null", "page-2:null"]);
  await expect(retry).toHaveCount(0);
});

test("visible bodies append Unicode Markdown and retry from the failed offset", async ({
  page,
}) => {
  // The Markdown emphasis crosses the archive preview and a second network boundary.
  const body = "**" + "首".repeat(1998) + "😀".repeat(16400) + "末尾**";
  const points = Array.from(body);
  const reads: number[] = [];
  let fail = true;
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            previous_version: null,
            body: points.slice(0, 2000).join(""),
            body_length: points.length,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.route("**/api/flows/42/activity/content?**", (route) => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    reads.push(offset);
    expect(url.searchParams.get("version")).toBe("2");
    if (fail) return route.fulfill({ status: 502, body: "" });
    const text = points.slice(offset, offset + limit).join("");
    return route.fulfill({
      json: {
        key: activity.key,
        version: 2,
        text,
        total: points.length,
        next_offset:
          offset + Array.from(text).length < points.length
            ? offset + Array.from(text).length
            : null,
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const row = page.locator("[data-entry='comment-1']");
  await expect(row.getByRole("alert")).toBeVisible();
  await expect(row.locator(".message-body")).toHaveText(body.slice(0, 2000));
  await row.getByRole("alert").screenshot({
    path: "../../../.amp/in/artifacts/continuous-body-error.png",
  });
  fail = false;
  await row.getByRole("button", { name: "重试正文读取" }).click();
  await expect(row.locator(".message-body strong")).toHaveText(
    body.slice(2, -2),
  );
  expect(reads.slice(0, 2)).toEqual([2000, 2000]);
  expect([...new Set(reads)]).toEqual([2000, 18384]);
  await expect(row.getByRole("button", { name: /上一段|下一段/ })).toHaveCount(
    0,
  );
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(row.locator(".message-body strong")).toHaveText(
    body.slice(2, -2),
  );
});

test("file tool previews load continuously on desktop and mobile", async ({
  page,
}) => {
  // Reading a file returns more than the archive preview and can cross both line and Unicode budgets.
  const body = Array.from(
    { length: 360 },
    (_, i) =>
      `${String(i + 1).padStart(3, "0")}  const label = "文件内容 😀 ${i + 1}";\n`,
  ).join("");
  const points = Array.from(body);
  const reads: number[] = [];
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            kind: "tool_result",
            source: "worker",
            author: "tool",
            title: "read_file",
            previous_version: null,
            body: points.slice(0, 2000).join(""),
            body_length: points.length,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.route("**/api/flows/42/activity/content?**", (route) => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    reads.push(offset);
    expect(limit).toBe(8192);
    return route.fulfill({
      json: {
        key: activity.key,
        version: 2,
        total: points.length,
        text: points.slice(offset, offset + limit).join(""),
        next_offset: offset + limit < points.length ? offset + limit : null,
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  expect(reads).toEqual([]);
  await page.getByRole("button", { name: /工具活动/ }).click();
  const row = page.locator("article[data-entry='comment-1']");
  const root = page.locator(".detail-body");
  await expect(row.locator("pre")).toHaveText(points.slice(0, 2000).join(""));
  expect(reads).toEqual([]);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/file-preview-desktop.png",
  });
  await expect
    .poll(async () => {
      await root.evaluate((node) => {
        node.scrollTop = node.scrollHeight;
      });
      return (await row.locator("pre code").allTextContents()).join("");
    })
    .toBe(body);
  expect([...new Set(reads)]).toEqual([2000, 10192]);
  await expect(row.getByRole("button", { name: /上一段|下一段/ })).toHaveCount(
    0,
  );
  await page.setViewportSize({ width: 390, height: 844 });
  await root.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(row.getByText(/360  const label/)).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    390,
  );
  await page.screenshot({
    path: "../../../.amp/in/artifacts/file-preview-mobile.png",
  });
  await root.evaluate((node) => {
    node.scrollTop = 0;
  });
  await expect(row.getByText(/001  const label/)).toBeVisible();
  expect(errors).toEqual([]);
});

test("visible Markdown grows one review diff across reads without scrolling", async ({
  page,
}) => {
  // An archive preview can end in the middle of an added line inside a review hunk.
  const preview = [
    "这个字段什么作用？",
    "```python",
    "def setup():",
    "    return True",
    "```",
    "```diff",
    "--- a/config.py",
    "+++ b/config.py",
    "@@ -8,2 +8,3 @@",
    " def setup():",
    "-    enabled = False",
    "+    enabled = True",
    "+    ret",
  ].join("\n");
  const body = preview + "urn enabled\n```\n\n+ **普通列表**";
  const points = Array.from(body);
  let resume!: () => void;
  const delay = new Promise<void>((resolve) => {
    resume = resolve;
  });
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            previous_version: null,
            body: preview,
            body_length: points.length,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.route("**/api/flows/42/activity/content?**", async (route) => {
    const url = new URL(route.request().url());
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    await delay;
    return route.fulfill({
      json: {
        key: activity.key,
        version: 2,
        total: points.length,
        text: points.slice(offset, offset + limit).join(""),
        next_offset: offset + limit < points.length ? offset + limit : null,
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const message = page.locator("[data-entry='comment-1'] .markdown-body");
  const inserts = message.locator(".diff-code-insert");
  await expect(inserts).toHaveText(["enabled = True"]);
  await message.screenshot({
    path: "../../../.amp/in/artifacts/review-diff-preview.png",
  });
  resume();
  await expect(inserts).toHaveText(["enabled = True", "return enabled"]);
  await expect(message.locator(".diff-code-delete")).toHaveText(
    "enabled = False",
  );
  for (const block of [
    message.locator("pre code"),
    message.getByLabel("版本差异"),
  ]) {
    await expect(block.getByText("setup", { exact: true })).toHaveCSS(
      "color",
      "rgb(102, 57, 186)",
    );
    await expect(block.getByText("True", { exact: true })).toHaveCSS(
      "color",
      "rgb(5, 80, 174)",
    );
  }
  await expect(message.locator("li")).toHaveText(["普通列表"]);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await message.screenshot({
      path: `../../../.amp/in/artifacts/review-diff-${width}.png`,
    });
  }
});

test("multi-file diff labels files and keeps oversized lines local to their rows", async ({
  page,
}) => {
  // Generated files can have enormous lines, while short edits can occur far into another file.
  const body = [
    "```diff",
    "diff --git a/src/old.ts b/src/new.ts",
    "rename from src/old.ts",
    "rename to src/new.ts",
    "--- a/src/old.ts",
    "+++ b/src/new.ts",
    "@@ -3 +3,2 @@",
    "-old",
    "+" + "x".repeat(8193),
    "+keep this line",
    "diff --git a/src/config.ts b/src/config.ts",
    "--- a/src/config.ts",
    "+++ b/src/config.ts",
    "@@ -90001 +90001 @@",
    "-disabled",
    "+enabled",
    "```",
  ].join("\n");
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            body,
            body_length: body.length,
            previous_version: null,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const message = page.locator("[data-entry='comment-1'] .markdown-body");
  const files = message.getByLabel("版本差异", { exact: true });
  await expect(
    files.nth(0).getByText("src/old.ts → src/new.ts", { exact: true }),
  ).toBeVisible();
  await expect(files.nth(0).locator(".diff-code-insert")).toHaveText([
    "字符太多",
    "keep this line",
  ]);
  await expect(
    files.nth(1).getByText("src/config.ts", { exact: true }),
  ).toBeVisible();
  await expect(files.nth(1).locator(".diff-code-insert")).toHaveText("enabled");
  await expect(files.nth(1).locator(".diff-gutter-insert").last()).toHaveText(
    "90001",
  );
  await expect(files.nth(1).locator(".diff-code-edit")).toHaveCount(0);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await message.screenshot({
      path: `../../../.amp/in/artifacts/multi-file-diff-${width}.png`,
    });
  }
});

test("a Codex poll updates the original tool call in folded and expanded history", async ({
  page,
}) => {
  // The poll has its own call ID. Its exit code belongs to the command started earlier.
  const output = "Script completed\nWall time 0.4 seconds\nOutput:\n\n";
  const items = [
    ["start", "assistant", 'text(await tools.exec_command({cmd:"npm test"}))'],
    [
      "start",
      "tool",
      output +
        '{"chunk_id":"a","wall_time_seconds":0.2,"session_id":31910,"output":""}',
    ],
    ["", "developer", "<command_sessions>running 31910</command_sessions>"],
    [
      "poll",
      "assistant",
      'text(await tools.write_stdin({session_id:31910,chars:""}))',
    ],
    [
      "poll",
      "tool",
      output +
        '{"chunk_id":"b","wall_time_seconds":0.1,"exit_code":1,"output":""}',
    ],
    ["", "developer", "<command_sessions>none</command_sessions>"],
  ].map(([call_id, author, body], index) => ({
    ...activity,
    key: "cmd-" + index,
    source: "worker",
    attempt_id: 1,
    author,
    body,
    body_length: body.length,
    kind: !call_id
      ? "message"
      : author === "tool"
        ? "tool_result"
        : "tool_call",
    title: author === "assistant" ? "exec" : "message",
    metadata: {
      attempt_id: 1,
      session_id: "thread",
      session_generation: 0,
      call_id,
    },
  }));
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({ json: activityPage(items, 0, items.length) }),
  );
  await page.goto("/#flow/42/conversation");
  const summary = page.locator("[data-activity-summary='cmd-0']");
  const label = "命令 31910 · 执行失败，退出码 1";
  await expect(summary.getByText(label)).toBeVisible();
  await expect(page.getByText("命令会话快照")).toHaveCount(0);
  await summary.getByRole("button", { name: /工具活动/ }).click();
  await expect(page.locator("[data-entry='cmd-0']")).toContainText(label);
  await expect(page.getByText(label)).toHaveCount(1);
});

test("Codex command sessions render as historical snapshots", async ({
  page,
}) => {
  // Codex also includes these tags in quoted prompts. Only standalone developer records are snapshots.
  const records = [
    "running 31910",
    "running 25752 31910",
    "running 31910 (in use)",
    "exited; poll to collect 31910",
    "none",
    "running unknown",
    "running 31910",
  ];
  const items = records.map((status, index) => {
    const body = "<command_sessions>" + status + "</command_sessions>";
    return {
      ...activity,
      key: "session-" + index,
      source: "worker",
      kind: "message",
      title: "message",
      author: index === records.length - 1 ? "user" : "developer",
      body,
      body_length: body.length,
    };
  });
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({ json: activityPage(items, 0, items.length) }),
  );
  await page.goto("/#flow/42/conversation");
  const rows = page.locator("article[data-entry^='session-']");
  await expect(rows.locator("dd")).toHaveText([
    "31910（运行中）",
    "25752、31910（运行中）",
    "31910（运行中，已占用）",
    "31910（已退出，待读取结果）",
    "无命令会话",
  ]);
  await expect(rows.nth(5)).toContainText(items[5].body);
  await expect(rows.nth(6)).toContainText(items[6].body);
});

test("Codex environment status expands into fields", async ({ page }) => {
  // Codex stores the status as a user message with nested XML permission attributes.
  const body =
    '<environment_context><timezone>Asia/Singapore</timezone><filesystem><workspace_roots><root>/work</root></workspace_roots><permission_profile type="disabled"><file_system type="unrestricted" /></permission_profile></filesystem></environment_context>';
  const item = {
    ...activity,
    key: "environment",
    source: "worker",
    author: "user",
    kind: "message",
    body,
    body_length: body.length,
  };
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({ json: activityPage([item], 0, 1) }),
  );
  await page.goto("/#flow/42/conversation");
  const row = page.locator("article[data-entry='environment']");
  const toggle = row.getByRole("button", { name: "运行环境" });
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await toggle.click();
  await expect(row.getByText("Asia/Singapore")).toBeVisible();
  await expect(row.getByText("unrestricted")).toBeVisible();
});

test("paged revision context folds the current request with its history", async ({
  page,
}) => {
  const file = `/api/files/${"a".repeat(32)}`;
  // Codex places attachment wrappers before the context marker in image revisions.
  const attachments = [1, 2]
    .map(
      (n) =>
        `<image name=[Image #${n}] path="/tmp/image ${n}.png">\n[image]\n</image>\n`,
    )
    .join("");
  const prefix = `${attachments}<agentflow_context>\n<![CDATA[\n# Previous summary\n说明评论路由。\n\n![上轮截图](${file}#name=preview.png)\n]]>\n</agentflow_`;
  await page.route(`**${file}`, (route) =>
    route.fulfill({
      body: Buffer.from(
        "iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC",
        "base64",
      ),
      contentType: "application/octet-stream",
    }),
  );
  const tail = "context>\n\n# Current request\n请将本轮要求放在最后。";
  const item = {
    ...activity,
    key: "revision-prompt",
    source: "worker",
    kind: "message",
    author: "user",
    body: prefix,
    body_length: prefix.length + tail.length,
  };
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({ json: activityPage([item], 0, 1) }),
  );
  await page.route("**/api/flows/42/activity/content?**", (route) =>
    route.fulfill({
      json: {
        key: item.key,
        version: item.version,
        text: tail,
        next_offset: null,
        total: item.body_length,
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const row = page.locator("article[data-entry='revision-prompt']");
  const request = row.getByText("请将本轮要求放在最后。");
  const context = row.getByText("说明评论路由。");
  await expect(request).toBeHidden();
  await expect(
    row.getByRole("heading", { name: "Current request" }),
  ).toBeHidden();
  await expect(context).toBeHidden();
  await row.getByRole("button", { name: "修订上下文" }).focus();
  await page.keyboard.press("Enter");
  await expect(context).toBeVisible();
  await expect
    .poll(() =>
      row
        .getByRole("img", { name: "上轮截图" })
        .evaluate((img) => (img as HTMLImageElement).naturalWidth),
    )
    .toBe(2);
  await expect(request).toBeVisible();
});

test("consecutive authors share identity while conversation bodies render safe Markdown", async ({
  page,
}) => {
  // Codex emits multiple developer instructions in one session; page boundaries must not repeat identity.
  const context = {
    attempt_id: 1,
    session_id: "session-a",
    session_generation: 0,
  };
  const message = (key: string, author: string, body: string) => ({
    ...activity,
    key,
    source: "worker",
    kind: "message",
    title: "message",
    author,
    body,
    body_length: Array.from(body).length,
    previous_version: null,
    metadata: context,
  });
  const command =
    "npm run build -- --example=" +
    "long-argument-".repeat(12) +
    "\n  echo " +
    "x".repeat(96) +
    " --complete";
  const items = [
    message(
      "instructions-a",
      "developer",
      "## 会话阅读\n\n- 连续同作者共用 **作者栏**\n- 正文支持 `Markdown`\n\n[查看说明](https://example.test/guide)",
    ),
    message(
      "instructions-b",
      "developer",
      `> 保留每条消息的来源信息。\n\n\`\`\`sh\n${command}\n\`\`\`\n\n| 内容 | 状态 |\n| --- | --- |\n| Markdown | 已启用 |`,
    ),
    message("system", "system", "系统消息保留独立作者栏。"),
    message("instructions-c", "developer", "间隔其他作者后重新显示作者栏。"),
    {
      ...message("other-session", "developer", "不同会话不合并。"),
      metadata: { ...context, session_id: "session-b" },
    },
    {
      ...message("unattributed", "developer", "缺少归属不合并。"),
      metadata: {},
    },
    {
      ...message("unattributed-2", "developer", "归属不明仍独立。"),
      metadata: {},
    },
    {
      ...message("github-a", "owner", "### GitHub 评论\n\n支持 **Markdown**。"),
      source: "pr.comments",
      kind: "comment",
      title: "评论",
      metadata: { comment_id: 1 },
      url: "https://example.test/comments/1",
    },
    {
      ...message("github-b", "owner", "同作者下一条评论。"),
      source: "pr.comments",
      kind: "comment",
      title: "评论",
      metadata: { comment_id: 2 },
      url: "https://example.test/comments/2",
    },
  ];
  await page.route("**/api/flows/42/activity?**", (route) => {
    const later = new URL(route.request().url()).searchParams.has("cursor");
    return route.fulfill({
      json: {
        items: later ? items.slice(1) : items.slice(0, 1),
        snapshot: 2,
        total: items.length,
        has_more: !later,
        next_cursor: later ? null : "instructions",
        sources: [],
        changes: {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const first = page.locator("article[data-entry='instructions-a']");
  const second = page.locator("article[data-entry='instructions-b']");
  await expect(second).toHaveClass(/continuation/);
  await expect(first.getByRole("heading", { name: "会话阅读" })).toBeVisible();
  await expect(first.locator("li")).toHaveCount(2);
  await expect(first.locator("strong")).toHaveText("作者栏");
  await expect(first.locator(".message-body code")).toHaveText("Markdown");
  await expect(first.getByRole("link", { name: "查看说明" })).toHaveAttribute(
    "href",
    "https://example.test/guide",
  );
  await expect(second.locator("blockquote")).toHaveText(
    "保留每条消息的来源信息。",
  );
  await expect(second.locator("pre code")).toContainText("npm run build");
  await expect(second.getByRole("cell", { name: "已启用" })).toBeVisible();
  await expect(second.locator(".message-identity")).not.toBeVisible();
  for (const key of [
    "system",
    "instructions-c",
    "other-session",
    "unattributed",
    "unattributed-2",
  ])
    await expect(
      page.locator(`article[data-entry='${key}'] .message-label`),
    ).toBeVisible();
  const github = page.locator("article[data-entry='github-b']");
  await expect(github.locator(".message-identity")).not.toBeVisible();
  await expect(
    github.getByRole("link", { name: "在 GitHub 中查看" }),
  ).toHaveAttribute("href", "https://example.test/comments/2");
  const capture = async (name: string) => {
    await first.scrollIntoViewIfNeeded();
    const a = await first.boundingBox();
    const b = await second.boundingBox();
    if (!a || !b) throw new Error("Developer messages are not mounted");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/conversation-markdown-${name}.png`,
      clip: { x: a.x, y: a.y, width: a.width, height: b.y + b.height - a.y },
    });
  };
  await page.setViewportSize({ width: 1440, height: 1200 });
  await capture("desktop");
  await page.setViewportSize({ width: 390, height: 1200 });
  await capture("mobile");
  await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
  await expect(second.locator(".markdown-code-toolbar")).toContainText("sh");
  await second.getByRole("button", { name: "复制代码" }).click();
  await expect(second.getByRole("status")).toHaveText("已复制");
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(
    `${command}\n`,
  );
  const code = second.locator(".message-body pre");
  // Narrow screens must show the full command, including unbroken tokens, without horizontal scrolling.
  await expect(code).toHaveText(`${command}\n`);
  await expect
    .poll(() =>
      code.evaluate((element) => element.scrollWidth <= element.clientWidth),
    )
    .toBe(true);
  expect(
    await code.evaluate((element) => {
      const style = getComputedStyle(element);
      return (
        element.clientHeight -
          parseFloat(style.paddingTop) -
          parseFloat(style.paddingBottom) >
        parseFloat(style.lineHeight) * 2
      );
    }),
  ).toBe(true);
  await code.screenshot({
    path: "../../../.amp/in/artifacts/conversation-markdown-code-wrapped.png",
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await first.getByLabel(/来源信息与查询定位/).click();
  await expect(first.getByLabel("文本")).toContainText("instructions-b");
  await first.locator(".message-provenance").screenshot({
    path: "../../../.amp/in/artifacts/conversation-markdown-provenance.png",
  });
});

test("conversation images load inline and fit the body on desktop and mobile", async ({
  page,
}) => {
  // Registered images are served as authenticated downloads, not public image URLs.
  const privateId = "0123456789abcdef0123456789abcdef";
  const body = [
    "## 图片预览",
    '![运行截图](https://images.example.test/assets/preview "运行截图")',
    "[图片链接](https://images.example.test/result.WEBP?token=signed#preview)",
    "https://images.example.test/conversation-screenshot-with-a-long-file-name.JPG?raw=1",
    "[![小图](https://images.example.test/small.svg)](https://example.test/full.png)",
    "[普通文档](https://example.test/guide?file=sample.png)",
    "`https://images.example.test/code.png`",
    `![私有图片](/api/files/${privateId}#name=private.png)`,
    // Worker rewrites a screenshot link to an opaque ID; only its fragment retains the extension.
    `[卡片显示“编码已暂停”](/api/files/${privateId}#name=%E6%88%AA%E5%9B%BE.PNG)`,
    "图片随正文列宽调整。",
  ].join("\n\n");
  const referrers: (string | undefined)[] = [];
  const png = Buffer.from(
    await page.evaluate(() => {
      const canvas = document.createElement("canvas");
      const ctx = canvas.getContext("2d")!;
      ctx.fillStyle = "#edf5ee";
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      ctx.fillStyle = "#27653f";
      ctx.font = "20px sans-serif";
      ctx.fillText("Worker attachment", 30, 80);
      return canvas.toDataURL().split(",")[1];
    }),
    "base64",
  );
  await page.route(`**/api/files/${privateId}`, (route) => {
    return route.fulfill({
      contentType: "application/octet-stream",
      body: png,
    });
  });
  await page.route("https://images.example.test/**", (route) => {
    referrers.push(route.request().headers().referer);
    const small = route.request().url().endsWith("small.svg");
    return route.fulfill({
      contentType: "image/svg+xml",
      // A plain illustration tests natural sizing without resembling a console button.
      body: small
        ? '<svg xmlns="http://www.w3.org/2000/svg" width="120" height="60"><path fill="#e7f0f6" d="M0 0h120v60H0z"/><circle cx="94" cy="15" r="8" fill="#e8c76b"/><path fill="#638f83" d="m0 60 36-42 30 30 18-18 36 30z"/></svg>'
        : '<svg xmlns="http://www.w3.org/2000/svg" width="1800" height="480"><rect width="100%" height="100%" rx="12" fill="#edf5ee"/><path d="M24 100h1752M24 200h1752M24 300h1752" stroke="#b7d7c1" stroke-width="3"/><text x="24" y="80" font-family="sans-serif" font-size="40" fill="#27653f">Conversation image · 1800 × 480</text></svg>',
    });
  });
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            source: "worker",
            kind: "message",
            title: "message",
            body,
            body_length: Array.from(body).length,
            previous_version: null,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const row = page.locator("article[data-entry='comment-1']");
  const images = row.locator(".markdown-body img");
  await expect(row.getByRole("img", { name: "私有图片" })).toHaveJSProperty(
    "naturalWidth",
    300,
  );
  const screenshot = row.getByRole("link", { name: "卡片显示“编码已暂停”" });
  await expect(screenshot.locator("img")).toHaveJSProperty("naturalWidth", 300);
  await expect(images).toHaveCount(6);
  await expect(row.getByRole("img", { name: "运行截图" })).toHaveAttribute(
    "title",
    "运行截图",
  );
  await expect(row.getByRole("link", { name: "小图" })).toHaveAttribute(
    "href",
    "https://example.test/full.png",
  );
  await expect(row.locator(".markdown-body").getByRole("button")).toHaveCount(
    0,
  );
  await expect(row.locator(".markdown-body a a")).toHaveCount(0);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 1200 });
    for (const image of await images.all()) {
      await image.scrollIntoViewIfNeeded();
      await expect
        .poll(() =>
          image.evaluate((element: HTMLImageElement) => element.naturalWidth),
        )
        .toBeGreaterThan(0);
      expect(
        await image.evaluate((element: HTMLImageElement) => {
          const box = element.getBoundingClientRect();
          const body = element
            .closest(".markdown-body")!
            .getBoundingClientRect();
          return (
            box.width <= Math.min(body.width, element.naturalWidth) + 1 &&
            box.left >= body.left &&
            box.right <= body.right + 1 &&
            Math.abs(
              box.height -
                (box.width * element.naturalHeight) / element.naturalWidth,
            ) < 1
          );
        }),
      ).toBe(true);
    }
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/conversation-images-no-controls-${width}.png`,
      fullPage: true,
    });
  }
  expect(referrers).toHaveLength(4);
  expect(referrers.every((referrer) => !referrer)).toBe(true);
  await page
    .context()
    .route("https://example.test/full.png", (route) =>
      route.fulfill({ body: "Original image destination" }),
    );
  const destination = page.waitForEvent("popup");
  await row.getByRole("link", { name: "小图" }).click();
  const original = await destination;
  await expect(original).toHaveURL("https://example.test/full.png");
  await original.close();
  await row.getByRole("link", { name: "私有图片" }).press("Enter");
  await expect(
    page.getByRole("tab", { name: "private.png", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("img", { name: "文件图片预览" })).toBeVisible();
});

test("footnotes navigate within their own message without replacing the conversation route", async ({
  page,
}) => {
  // Different comments reuse footnote labels, and one comment can cite the same note twice.
  const items = ["first", "second"].map((key) => {
    const body = `正文 ${key}[^同名]，再次引用[^同名]。\n\n[^同名]: ${key} 的脚注内容。`;
    return {
      ...activity,
      key,
      previous_version: null,
      body,
      body_length: Array.from(body).length,
      url:
        key === "first"
          ? "https://github.com/owner/agentflow/issues/85#issuecomment-first"
          : null,
    };
  });
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items,
        snapshot: 2,
        total: items.length,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  for (const key of ["first", "second"]) {
    const body = page.locator(`article[data-entry='${key}'] .markdown-body`);
    const refs = body.locator("a[data-footnote-ref]");
    const note = body.locator("section[data-footnotes] li");
    const backrefs = note.locator("a[data-footnote-backref]");
    await expect(refs).toHaveCount(2);
    await expect(backrefs).toHaveCount(2);
    await expect(note).toContainText(`${key} 的脚注内容。`);
    const labelId = await body
      .locator("section[data-footnotes] h2")
      .getAttribute("id");
    if (!labelId) throw new Error("Footnotes have no accessible label target");
    for (let index = 0; index < 2; index++) {
      const ref = refs.nth(index);
      const refId = await ref.getAttribute("id");
      expect(refId).toBeTruthy();
      await expect(ref).toHaveAttribute("aria-describedby", labelId);
      await expect(backrefs.nth(index)).toHaveAttribute("href", `#${refId}`);
      await ref.click();
      await expect(note).toBeFocused();
      await expect(page).toHaveURL(/#flow\/42\/conversation$/);
      await backrefs.nth(index).press("Enter");
      await expect(ref).toBeFocused();
      await expect(page).toHaveURL(/#flow\/42\/conversation$/);
      // A backlink must not remove its reference from native keyboard traversal.
      await page.keyboard.press("Tab");
      await expect(index === 0 ? refs.nth(1) : backrefs.first()).toBeFocused();
      await page.keyboard.press("Shift+Tab");
      await expect(ref).toBeFocused();
    }
    await refs.first().click({ button: "middle" });
  }
  const ids = await page
    .locator(".markdown-body [id]")
    .evaluateAll((elements) => elements.map((element) => element.id));
  expect(new Set(ids).size).toBe(ids.length);
  expect(page.context().pages()).toHaveLength(1);
});

test("footnote labels cannot collide with repeated-reference suffixes", async ({
  page,
}) => {
  // The second citation of `a` and the first citation of `a-2` previously shared an ID.
  const body = "A[^a] B[^a] C[^a-2]\n\n[^a]: 第一条脚注\n[^a-2]: 第二条脚注";
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            ...activity,
            previous_version: null,
            body,
            body_length: Array.from(body).length,
          },
        ],
        snapshot: 2,
        total: 1,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const message = page.locator(
    "article[data-entry='comment-1'] .markdown-body",
  );
  const refs = message.locator("a[data-footnote-ref]");
  const notes = message.locator("section[data-footnotes] li");
  await expect(refs).toHaveText(["1", "1", "2"]);
  await expect(notes.nth(0)).toContainText("第一条脚注");
  await expect(notes.nth(1)).toContainText("第二条脚注");
  const ids = await message
    .locator("[id]")
    .evaluateAll((elements) => elements.map((element) => element.id));
  expect(new Set(ids).size).toBe(ids.length);
  for (let index = 0; index < 3; index++) {
    const ref = refs.nth(index);
    const note = notes.nth(index === 2 ? 1 : 0);
    await ref.click();
    await expect(note).toBeFocused();
    await note
      .locator("a[data-footnote-backref]")
      .nth(index === 1 ? 1 : 0)
      .press("Enter");
    await expect(ref).toBeFocused();
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
  }
});

test("consecutive actor operations collapse across pages and sources without hiding messages", async ({
  page,
}) => {
  // A bot's Issue cross-reference and PR label can straddle pages; source changes must not split them.
  const check = {
    ...activity,
    source: "commit.check_runs:head",
    kind: "check",
    author: "GitHub Actions",
    body: "",
    body_length: 0,
    previous_version: null,
  };
  const checks = [
    ["Images", "publish", "skipped"],
    ["Operations validation", "recovery", "success"],
    ["Images", "build", "success"],
    ["Kubernetes templates", "render", "success"],
    ["CI", "pytest", "failure"],
    ["CI", "Ruff", "success"],
    ["CI", "Frontend", "success"],
    ["CI", "Mypy", "success"],
    ["CI", "Build", "success"],
  ].map(([workflow, title, conclusion], index) => {
    const body = conclusion === "failure" ? "测试失败，请检查日志。" : "";
    return {
      ...check,
      key: `check-${index}`,
      title,
      body,
      body_length: Array.from(body).length,
      occurred_at: new Date(Date.parse(now) + index * 1000).toISOString(),
      url: `https://example.test/checks/${index}`,
      metadata: { workflow_name: workflow, status: "completed", conclusion },
    };
  });
  const event = {
    ...activity,
    source: "pr.timeline",
    kind: "event",
    author: "b1indsight-bot[bot]",
    body: "",
    body_length: 0,
    previous_version: null,
  };
  const items = [
    ...checks,
    {
      ...event,
      key: "cross-reference",
      source: "issue.timeline",
      title: "cross-referenced",
      occurred_at: "2026-10-24T21:02:30Z",
      url: "https://github.com/b1indsight/agentflow/issues/88",
      metadata: { event: "cross-referenced" },
    },
    {
      ...event,
      key: "label",
      title: "labeled",
      occurred_at: "2026-10-24T21:02:32Z",
      url: "https://github.com/b1indsight/agentflow/pull/113",
      metadata: { event: "labeled", label: "flow:in-review" },
    },
    {
      ...activity,
      key: "message",
      source: check.source,
      author: check.author,
      occurred_at: "2026-10-24T21:02:33Z",
      previous_version: null,
    },
    {
      ...checks[0],
      key: "after-message",
      occurred_at: "2026-10-24T21:02:34Z",
    },
    {
      ...checks[1],
      key: "other-commit",
      source: "commit.check_runs:other",
      occurred_at: "2026-10-24T21:02:35Z",
    },
  ];
  await page.route("**/api/flows/42/activity?**", (route) => {
    const later = new URL(route.request().url()).searchParams.has("cursor");
    return route.fulfill({
      json: {
        items: later ? items.slice(10) : items.slice(0, 10),
        snapshot: 2,
        total: items.length,
        has_more: !later,
        next_cursor: later ? null : "operations",
        sources: [],
        changes: {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  const group = page.getByRole("button", {
    name: "操作记录 · 9 条",
    exact: true,
  });
  const events = page
    .locator("article[data-activity-summary='cross-reference']")
    .getByRole("button", { name: "操作记录 · 2 条", exact: true });
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(events).toHaveAttribute("aria-expanded", "false");
  await expect(
    page.getByText("CI: pytest: failure", { exact: true }),
  ).not.toBeVisible();
  await expect(
    page.getByText(checks[4].body, { exact: true }),
  ).not.toBeVisible();
  await expect(page.getByText(activity.body, { exact: true })).toBeVisible();
  await expect(
    page
      .locator("article[data-activity-summary='after-message']")
      .getByRole("button", { name: "操作记录 · 2 条", exact: true }),
  ).toHaveAttribute("aria-expanded", "false");
  for (const key of ["after-message", "other-commit"]) {
    const row = page.locator(`article[data-entry='${key}']`);
    await expect(row.locator(".event-action")).not.toBeVisible();
  }
  const capture = async (state: string) => {
    const viewport = page.viewportSize()!;
    // Element screenshots cannot capture content clipped by the shared scroll root.
    await page.setViewportSize({ ...viewport, height: 2000 });
    await page.locator(".conversation-stream").screenshot({
      path: `../../../.amp/in/artifacts/activity-operations-cross-source-${state}.png`,
    });
    await page.setViewportSize(viewport);
  };
  await capture("desktop-collapsed");
  await group.focus();
  await page.keyboard.press("Enter");
  await expect(group).toHaveAttribute("aria-expanded", "true");
  await expect(page.getByText(checks[4].body, { exact: true })).toBeVisible();
  for (const [index, check] of checks.entries()) {
    const row = page.locator(`article[data-entry='${check.key}']`);
    await expect(row.locator(".event-action")).toHaveText(
      `${check.metadata.workflow_name}: ${check.title}: ${check.metadata.conclusion}`,
    );
    await expect(row.locator("time:visible")).toHaveAttribute(
      "title",
      await page.evaluate(
        (date) => new Date(date).toLocaleString(),
        check.occurred_at,
      ),
    );
    await expect(
      row.getByRole("link", { name: "在 GitHub 中查看" }),
    ).toHaveAttribute("href", `https://example.test/checks/${index}`);
  }
  await expect(
    page.getByText("cross-referenced", { exact: true }),
  ).not.toBeVisible();
  await events.click();
  await expect(
    page.getByText("cross-referenced", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("添加标签：flow:in-review", { exact: true }),
  ).toBeVisible();
  for (const [key, url] of [
    ["cross-reference", "https://github.com/b1indsight/agentflow/issues/88"],
    ["label", "https://github.com/b1indsight/agentflow/pull/113"],
  ]) {
    await expect(
      page
        .locator(`article[data-entry='${key}']`)
        .getByRole("link", { name: "在 GitHub 中查看" }),
    ).toHaveAttribute("href", url);
  }
  await capture("desktop-expanded");
  await events.click();
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(
    page.getByText("CI: pytest: failure", { exact: true }),
  ).not.toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await capture("mobile-collapsed");
  await group.click();
  await expect(
    page.getByText("CI: pytest: failure", { exact: true }),
  ).toBeVisible();
  await events.click();
  await expect(
    page.getByText("cross-referenced", { exact: true }),
  ).toBeVisible();
  await capture("mobile-expanded");
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("assistant tools share one compact activity bar across pages without crossing turns", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  const context = {
    attempt_id: 1,
    session_id: "session-a",
    session_generation: 0,
  };
  const worker = {
    ...activity,
    source: "worker",
    previous_version: null,
    metadata: context,
  };
  const items = [
    {
      ...activity,
      key: "label",
      source: "issue.timeline",
      kind: "event",
      title: "labeled",
      body: "",
      body_length: 0,
      previous_version: null,
      metadata: { event: "labeled", label: "flow" },
    },
    {
      ...worker,
      key: "message",
      author: "assistant",
      kind: "message",
      title: "message",
      body: "我会先检查仓库，再运行验证。",
      body_length: 14,
    },
    {
      ...worker,
      key: "call-a",
      author: "assistant",
      kind: "tool_call",
      title: "exec",
      body: "git status --short",
      body_length: 18,
      metadata: { ...context, call_id: "call-a" },
    },
    {
      ...worker,
      key: "call-b",
      author: "assistant",
      kind: "tool_call",
      title: "test",
      body: "pytest",
      body_length: 6,
      metadata: { ...context, call_id: "call-b" },
    },
    {
      ...worker,
      key: "result-b",
      author: "tool",
      kind: "tool_result",
      title: "tool_result",
      body: "测试通过",
      body_length: 4,
      metadata: { ...context, call_id: "call-b" },
    },
    {
      ...worker,
      key: "result-a",
      author: "tool",
      kind: "tool_result",
      title: "tool_result",
      body: "工作目录干净",
      body_length: 6,
      metadata: { ...context, call_id: "call-a" },
    },
    {
      ...worker,
      key: "answer",
      author: "assistant",
      kind: "message",
      title: "message",
      body: "验证完成，下面是修复结果。",
      body_length: 13,
    },
    {
      ...worker,
      key: "orphan",
      author: "tool",
      kind: "tool_result",
      title: "tool_result",
      body: "其他会话的结果",
      body_length: 7,
      metadata: { ...context, session_id: "session-b", call_id: "call-a" },
    },
    {
      ...worker,
      key: "missing-id",
      author: "tool",
      kind: "tool_result",
      title: "tool_result",
      body: "没有调用编号的结果",
      body_length: 9,
      metadata: { ...context, session_id: "session-b", call_id: "" },
    },
    {
      ...worker,
      key: "user-turn",
      author: "user",
      kind: "message",
      title: "message",
      body: "继续",
      body_length: 2,
    },
    {
      ...worker,
      key: "next-call",
      author: "assistant",
      kind: "tool_call",
      title: "exec",
      body: "pwd",
      body_length: 3,
      metadata: { ...context, call_id: "call-a" },
    },
    {
      ...worker,
      key: "next-result",
      author: "tool",
      kind: "tool_result",
      title: "tool_result",
      body: "下一次执行的目录",
      body_length: 6,
      metadata: { ...context, call_id: "call-a" },
    },
  ];
  await page.route("**/api/flows/42/activity?**", (route) => {
    const later = new URL(route.request().url()).searchParams.has("cursor");
    return route.fulfill({
      json: {
        items: later ? items.slice(4) : items.slice(0, 4),
        snapshot: 2,
        total: items.length,
        has_more: !later,
        next_cursor: later ? null : "tools",
        sources: [],
        changes: {},
      },
    });
  });
  await page.goto("/#flow/42/conversation");
  await expect(page.locator("[data-activity-summary='orphan']")).toBeAttached();
  await expect(page.getByText("添加标签：flow", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("heading", { name: /^(message|tool_result|exec|labeled)$/ }),
  ).toHaveCount(0);
  await expect(
    page.locator("[data-activity-summary='orphan']"),
  ).not.toHaveClass(/continuation/);
  await expect(
    page.getByText("工作目录干净", { exact: true }),
  ).not.toBeVisible();
  const tools = page.getByRole("button", {
    name: "工具活动 · 2 次调用 · 2 条结果",
    exact: true,
  });
  await expect(tools).toHaveCount(1);
  await expect(
    page.getByText("验证完成，下面是修复结果。", { exact: true }),
  ).toBeVisible();
  await expect(page.locator("[data-entry='answer']")).toHaveClass(
    /continuation/,
  );
  await expect(
    page.getByText("下一次执行的目录", { exact: true }),
  ).not.toBeVisible();
  // Capture this turn only; later fixture rows deliberately exercise unrelated sessions/turns.
  const captureOutput = async (name: string) => {
    const first = await page.locator("[data-entry='message']").boundingBox();
    const last = await page.locator("[data-entry='answer']").boundingBox();
    if (!first || !last) throw new Error("Assistant output is not mounted");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/tool-bar-${name}.png`,
      clip: {
        x: first.x,
        y: first.y,
        width: first.width,
        height: last.y + last.height - first.y,
      },
    });
  };
  await captureOutput("desktop-collapsed");
  await tools.click();
  await expect(page.getByText("工作目录干净", { exact: true })).toBeVisible();
  await expect(page.getByText("测试通过", { exact: true })).toBeVisible();
  await expect(
    page.getByText("其他会话的结果", { exact: true }),
  ).not.toBeVisible();
  await expect(
    page.getByText("下一次执行的目录", { exact: true }),
  ).not.toBeVisible();
  await expect(page.locator(".tool-activity-body pre")).toHaveText([
    "exec git status --short",
    "工作目录干净",
    "test pytest",
    "测试通过",
  ]);
  const callA = page.locator("article[data-entry='call-a']");
  const callB = page.locator("article[data-entry='call-b']");
  await expect(callA).toHaveClass(/continuation/);
  await expect(
    page.locator("article[data-entry='result-a'] blockquote"),
  ).toHaveText("工作目录干净");
  await expect(
    page.locator("article[data-entry='result-b'] blockquote"),
  ).toHaveText("测试通过");
  await expect(page.locator(".tool-activity-body small")).toHaveCount(0);
  await expect(callA.locator(".tool-activity-body")).not.toContainText(
    "call-a",
  );
  await expect(callB.locator(".tool-activity-body")).not.toContainText(
    "call-b",
  );
  await page.setViewportSize({ width: 1440, height: 1100 });
  await captureOutput("desktop-expanded");
  await page.setViewportSize({ width: 390, height: 844 });
  await tools.click();
  await expect(tools).toHaveAttribute("aria-expanded", "false");
  await expect(
    page.getByText("验证完成，下面是修复结果。", { exact: true }),
  ).toBeVisible();
  await expect(page.locator("body")).toHaveJSProperty("scrollWidth", 390);
  await captureOutput("mobile-collapsed");
  await tools.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText("工作目录干净", { exact: true })).toBeVisible();
  await page.setViewportSize({ width: 390, height: 1100 });
  await captureOutput("mobile-expanded");
  await page.setViewportSize({ width: 1440, height: 1100 });
  await page.getByRole("tab", { name: "概览" }).click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(tools).toHaveAttribute("aria-expanded", "false");
  await expect(
    page.getByText("工作目录干净", { exact: true }),
  ).not.toBeVisible();
  await expect(page.getByText("测试通过", { exact: true })).not.toBeVisible();
  await page
    .getByRole("button", {
      name: "工具活动 · 1 次调用 · 1 条结果",
      exact: true,
    })
    .click();
  await expect(
    page.getByText("下一次执行的目录", { exact: true }),
  ).toBeVisible();
  await expect(
    page
      .locator("article[data-entry='next-result']")
      .getByText("下一次执行的目录", { exact: true }),
  ).toBeVisible();
  await page
    .locator("[data-activity-summary='orphan']")
    .getByRole("button", { name: /^工具活动/ })
    .click();
  await expect(
    page
      .locator("article[data-entry='orphan']")
      .getByText("其他会话的结果", { exact: true }),
  ).toBeVisible();
  await expect(
    page
      .locator("article[data-entry='missing-id']")
      .getByText("没有调用编号的结果", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("工作目录干净", { exact: true }),
  ).not.toBeVisible();
  expect(errors).toEqual([]);
});

for (const kind of ["tool", "operation"] as const) {
  test(`folded ${kind} history automatically continues through unchanged display rows`, async ({
    page,
  }) => {
    // A long worker turn or bot-event burst adds no visible rows when another page only extends its summary.
    const errors: string[] = [],
      continuations: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.route("**/api/flows/42/activity?**", async (route) => {
      const url = new URL(route.request().url());
      const start = Number(url.searchParams.get("cursor") ?? 0);
      if (start)
        continuations.push(`${start}:${url.searchParams.get("snapshot")}`);
      return route.fulfill({
        json: activityPage(
          Array.from({ length: Math.min(20, 121 - start) }, (_, i) => {
            const n = start + i;
            if (n === 120) {
              const body = "折叠记录之后的正文";
              return {
                ...activity,
                key: "after-folded",
                body,
                body_length: body.length,
                previous_version: null,
              };
            }
            const body = kind === "tool" ? `折叠工具记录 ${n}` : "";
            return {
              ...activity,
              key: `folded-${n}`,
              source:
                kind === "tool"
                  ? "worker"
                  : n % 2
                    ? "pr.timeline"
                    : "issue.timeline",
              kind:
                kind === "tool"
                  ? n % 2
                    ? "tool_result"
                    : "tool_call"
                  : "event",
              author:
                kind === "tool" ? (n % 2 ? "tool" : "assistant") : "bot[bot]",
              title:
                kind === "tool" ? (n % 2 ? "tool_result" : "exec") : "labeled",
              occurred_at: new Date(Date.parse(now) + n * 1000).toISOString(),
              body,
              body_length: body.length,
              previous_version: null,
              metadata:
                kind === "tool"
                  ? {
                      attempt_id: 1,
                      session_id: "folded-history",
                      session_generation: 0,
                      call_id: `call-${Math.floor(n / 2)}`,
                    }
                  : { event: "labeled", label: `archive-${n}` },
            };
          }),
          start,
          121,
        ),
      });
    });
    await page.goto("/#flow/42/conversation");
    // No scroll, expansion or manual load is needed to reach the message after the folded run.
    await expect(
      page.getByText("折叠记录之后的正文", { exact: true }),
    ).toBeVisible();
    const summary = page.getByRole("button", {
      name: kind === "tool" ? /^工具活动/ : /^操作记录/,
    });
    await expect(summary).toHaveAccessibleName(
      kind === "tool"
        ? "工具活动 · 60 次调用 · 60 条结果"
        : "操作记录 · 120 条",
    );
    await expect(summary).toHaveAttribute("aria-expanded", "false");
    await expect(summary).toBeInViewport();
    expect(continuations).toEqual(
      Array.from({ length: 6 }, (_, i) => `${(i + 1) * 20}:null`),
    );
    await expect(page.locator('article[data-entry^="folded-"]')).toHaveCount(0);
    await expect(
      page.getByRole("button", { name: "已到当前本地快照末尾 · 点击刷新" }),
    ).toBeVisible();
    expect(errors).toEqual([]);
  });
}

for (const change of [
  "prepending a member",
  "replacing the old first member",
] as const) {
  test(`snapshot refresh preserves visible expanded tool bodies and offsets after ${change}`, async ({
    page,
  }) => {
    // Archive backfills can precede the output being read, and a stale first record can disappear.
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const records = Array.from({ length: 52 }, (_, n) => {
      const unrelated = n >= 12 && n < 20;
      const main = n >= 20 && n < 36;
      const tool = unrelated || main;
      const member = unrelated ? n - 12 : n - 20;
      const session = unrelated ? "refresh-unrelated" : "refresh-main";
      const body = tool
        ? `${unrelated ? "无关工具正文" : "刷新工具正文"} ${member}\n${"刷新时保留正在阅读的工具输出。\n".repeat(5)}`
        : `刷新普通正文 ${n}。${"保留本行阅读位置。".repeat(4)}`;
      return {
        ...activity,
        key: tool ? `${session}-${member}` : `refresh-message-${n}`,
        source: tool ? "worker" : activity.source,
        kind: tool ? (member % 2 ? "tool_result" : "tool_call") : "comment",
        author: tool
          ? member % 2
            ? "tool"
            : "assistant"
          : n % 2
            ? "reviewer"
            : "owner",
        title: tool ? (member % 2 ? "tool_result" : "exec") : "评论",
        // Numeric key suffixes are not archive ordering; every record has its real ascending time.
        occurred_at: new Date(Date.parse(now) + n * 1000).toISOString(),
        body,
        body_length: body.length,
        previous_version: null,
        metadata: tool
          ? {
              attempt_id: 1,
              session_id: session,
              session_generation: 0,
              call_id: `${session}-call-${Math.floor(member / 2)}`,
            }
          : {},
      };
    });
    const original = records.filter((_, n) => n < 16 || n >= 20);
    const body = "补采的更早工具调用\n保留后面的可见工具正文。";
    const earlier = {
      ...records[20],
      key: "refresh-earlier",
      occurred_at: new Date(Date.parse(now) + 19500).toISOString(),
      body,
      body_length: body.length,
      metadata: { ...records[20].metadata, call_id: "backfilled-call" },
    };
    const removeFirst = change === "replacing the old first member";
    // Extra unrelated records occupy the main group's former raw indexes; they must not inherit its expansion.
    const refreshed = [
      ...records.slice(0, 20),
      earlier,
      ...records.slice(removeFirst ? 21 : 20),
    ];
    let head = 2;
    await page.route("**/api/flows/42/activity?**", (route) => {
      const url = new URL(route.request().url());
      if (url.searchParams.has("refresh")) head = 3;
      const snapshot = Number(url.searchParams.get("snapshot") ?? head);
      const items = snapshot === 3 ? refreshed : original;
      const cursor = url.searchParams.get("cursor");
      const start = cursor
        ? items.findIndex((item) => item.occurred_at > cursor)
        : 0;
      const result = start < 0 ? [] : items.slice(start, start + 20);
      return route.fulfill({
        json: {
          ...activityPage(
            result.map((entry) => ({ ...entry, version: snapshot })),
            start < 0 ? items.length : start,
            items.length,
            snapshot,
          ),
          next_cursor: result.at(-1)?.occurred_at ?? cursor,
          changes:
            snapshot === 3 ? { added: 5, removed: removeFirst ? 1 : 0 } : {},
        },
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = page.locator(".detail-body");
    await scrollToSnapshotEnd(page);
    const main = page.getByRole("button", {
      name: "工具活动 · 8 次调用 · 8 条结果",
      exact: true,
    });
    await expect(
      page.getByRole("button", {
        name: "工具活动 · 2 次调用 · 2 条结果",
        exact: true,
      }),
    ).toHaveAttribute("aria-expanded", "false");
    await main.click();
    const target = page.locator('article[data-entry="refresh-main-2"]');
    await expect(target.locator("pre")).toContainText("刷新工具正文 2");
    const before = await target.evaluate(async (entry) => {
      const node = entry.closest<HTMLElement>("[data-scroll-root]")!;
      const row = entry.closest("[data-window-row]")!;
      const previous = node
        .querySelector('[data-entry="refresh-main-1"]')!
        .closest("[data-window-row]")!;
      node.scrollTop +=
        row.getBoundingClientRect().top -
        node.getBoundingClientRect().top -
        node.clientTop -
        previous.getBoundingClientRect().height / 2;
      for (let frame = 0; frame < 6; frame++)
        await new Promise(requestAnimationFrame);
      const top = node.getBoundingClientRect().top + node.clientTop;
      const first = [
        ...node.querySelectorAll(
          ".conversation-stream > .window-list > [data-window-row]",
        ),
      ].find((item) => {
        const bounds = item.getBoundingClientRect();
        return bounds.top >= top && bounds.bottom <= top + node.clientHeight;
      });
      return {
        offset: row.getBoundingClientRect().top - top,
        first: first?.querySelector<HTMLElement>("article")?.dataset.entry,
      };
    });
    expect(before.first).toBe("refresh-main-2");
    await expect(
      page.locator('article[data-entry="refresh-main-0"]'),
    ).not.toBeInViewport();
    await refreshWorkspace(page);
    await expect(
      page.getByRole("status").filter({ hasText: "快照更新" }),
    ).toBeVisible();
    // No head replay: the backfilled group appears only when we revisit its interval.
    await root.hover();
    await page.mouse.wheel(0, -1);
    await expect(
      page.getByRole("button", {
        name: `工具活动 · ${removeFirst ? 8 : 9} 次调用 · 8 条结果`,
        exact: true,
      }),
    ).toHaveAttribute("aria-expanded", "true");
    await expect(target.locator("pre")).toContainText("刷新工具正文 2");
    await expect(target).toBeInViewport();
    await expect
      .poll(() =>
        target.evaluate((entry, offset) => {
          // A lazy interval replacement can remount this version between locator resolution and measurement.
          const node = entry.closest<HTMLElement>("[data-scroll-root]");
          if (!node) return Infinity;
          return Math.abs(
            entry.closest("[data-window-row]")!.getBoundingClientRect().top -
              node.getBoundingClientRect().top -
              node.clientTop -
              offset,
          );
        }, before.offset),
      )
      .toBeLessThan(2);
    await expect(
      page.getByRole("button", {
        name: "工具活动 · 4 次调用 · 4 条结果",
        exact: true,
      }),
    ).toHaveAttribute("aria-expanded", "false");
    await expect(
      page.locator('article[data-entry^="refresh-unrelated-"]'),
    ).toHaveCount(0);
    if (removeFirst)
      await expect(
        page.locator('article[data-entry="refresh-main-0"]'),
      ).toHaveCount(0);
    expect(errors).toEqual([]);
  });
}

for (const reading of [
  "tool body",
  "tall tool body",
  "following message",
] as const) {
  test(`conversation tab re-entry folds groups and restores the ${reading} logical offset in a virtual list`, async ({
    page,
  }) => {
    test.setTimeout(45000);
    // Leaving a long conversation folds its tools; restoring old pixels would land on unrelated later messages.
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const tall = reading === "tall tool body";
    const records = Array.from({ length: 200 }, (_, n) => {
      const tool = n >= 90 && n < 110;
      const body = tool
        ? `重返工具正文 ${n}\n${"切换标签页后继续阅读同一位置。\n".repeat(tall && n === 96 ? 100 : 5)}`
        : `重返普通正文 ${n}。${"前后消息让折叠后的目标偏移仍然可达。".repeat(3)}`;
      return {
        ...activity,
        key: `reentry-${n}`,
        source: tool ? "worker" : activity.source,
        kind: tool ? (n % 2 ? "tool_result" : "tool_call") : "comment",
        author: tool
          ? n % 2
            ? "tool"
            : "assistant"
          : n % 2
            ? "reviewer"
            : "owner",
        title: tool ? (n % 2 ? "tool_result" : "exec") : "评论",
        occurred_at: new Date(Date.parse(now) + n * 1000).toISOString(),
        body,
        body_length: body.length,
        previous_version: null,
        metadata: tool
          ? {
              attempt_id: 1,
              session_id: "tab-reentry",
              session_generation: 0,
              call_id: `call-${Math.floor(n / 2)}`,
            }
          : {},
      };
    });
    await page.route("**/api/flows/42/activity?**", (route) => {
      const start = Number(
        new URL(route.request().url()).searchParams.get("cursor") ?? 0,
      );
      return route.fulfill({
        json: activityPage(
          records.slice(start, start + 20),
          start,
          records.length,
        ),
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = page.locator(".detail-body");
    const list = page.locator('[data-window-list="会话活动"]');
    await scrollToSnapshotEnd(page);
    await expect(list).toHaveAttribute("data-window-count", "181");
    await expect(list).toHaveClass(/virtual-list/);
    await root.evaluate((node) => {
      node.scrollTop = 0;
    });
    const bar = page.getByRole("button", {
      name: "工具活动 · 10 次调用 · 10 条结果",
      exact: true,
    });
    // Both targets are known but unmounted, not merely absent because their API pages are unread.
    await expect(bar).toHaveCount(0);
    await expect(page.locator('article[data-entry="reentry-110"]')).toHaveCount(
      0,
    );
    expect(
      await list.locator(":scope > [data-window-row]").count(),
    ).toBeLessThanOrEqual(60);
    await expect
      .poll(
        async () => {
          if (!(await bar.count()))
            await root.evaluate((node) => {
              node.scrollTop += node.clientHeight;
            });
          return bar.count();
        },
        { timeout: 15000, intervals: [100] },
      )
      .toBe(1);
    await bar.click();
    await expect(bar).toHaveAttribute("aria-expanded", "true");
    await expect(list).toHaveAttribute("data-window-count", "201");
    const targetIndex = reading === "following message" ? 110 : 96;
    const target = page.locator(`article[data-entry="reentry-${targetIndex}"]`);
    await expect
      .poll(
        async () => {
          if (!(await target.count()))
            await root.evaluate((node) => {
              node.scrollTop += node.clientHeight / 2;
            });
          return target.count();
        },
        { timeout: 15000, intervals: [100] },
      )
      .toBe(1);
    const before = await target.evaluate(
      async (entry, { index, tall }) => {
        const node = entry.closest<HTMLElement>("[data-scroll-root]")!;
        const row = entry.closest("[data-window-row]")!;
        const previous = node
          .querySelector(`[data-entry="reentry-${index - 1}"]`)!
          .closest("[data-window-row]")!;
        // A tall body leaves no complete row; otherwise half the preceding tool remains visible.
        const offset = tall
          ? -node.clientHeight / 2
          : previous.getBoundingClientRect().height / 2;
        node.scrollTop +=
          row.getBoundingClientRect().top -
          node.getBoundingClientRect().top -
          node.clientTop -
          offset;
        for (let frame = 0; frame < 6; frame++)
          await new Promise(requestAnimationFrame);
        const top = node.getBoundingClientRect().top + node.clientTop;
        const rows = [
          ...node.querySelectorAll(
            ".conversation-stream > .window-list > [data-window-row]",
          ),
        ];
        const first =
          rows.find((item) => {
            const bounds = item.getBoundingClientRect();
            return (
              bounds.top >= top && bounds.bottom <= top + node.clientHeight
            );
          }) ??
          rows.find((item) => {
            const bounds = item.getBoundingClientRect();
            return bounds.bottom > top && bounds.top < top + node.clientHeight;
          });
        return {
          offset: row.getBoundingClientRect().top - top,
          first: first?.querySelector<HTMLElement>("article")?.dataset.entry,
          previousTop: previous.getBoundingClientRect().top - top,
          previousBottom: previous.getBoundingClientRect().bottom - top,
        };
      },
      { index: targetIndex, tall },
    );
    expect(before.first).toBe(`reentry-${targetIndex}`);
    expect(before.previousTop).toBeLessThan(0);
    if (tall) expect(before.previousBottom).toBeLessThanOrEqual(0);
    else expect(before.previousBottom).toBeGreaterThan(0);
    await expect(target).toBeInViewport();
    await expect(bar).toHaveAttribute("aria-expanded", "true");
    await page.getByRole("tab", { name: "概览" }).click();
    await expect(page.getByRole("heading", { name: "任务信息" })).toBeVisible();
    await page.getByRole("tab", { name: "会话" }).click();
    await expect(list).toHaveAttribute("data-window-count", "181");
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await expect(list.locator(".tool-activity-body")).toHaveCount(0);
    const restored = reading === "following message" ? target : bar;
    // A short summary must be visible even when the former body began above the viewport.
    const expectedOffset = tall ? 0 : before.offset;
    await expect(restored).toBeInViewport();
    await expect
      .poll(() =>
        restored.evaluate((entry, offset) => {
          const node = entry.closest<HTMLElement>("[data-scroll-root]")!;
          return Math.abs(
            entry.closest("[data-window-row]")!.getBoundingClientRect().top -
              node.getBoundingClientRect().top -
              node.clientTop -
              offset,
          );
        }, expectedOffset),
      )
      .toBeLessThan(2);
    const frames = await sampleReadingFrames(
      root,
      reading === "following message"
        ? `[data-window-row]:has([data-entry="reentry-${targetIndex}"])`
        : '[data-window-row]:has([data-activity-summary="reentry-90"])',
    );
    expect(
      Math.max(
        ...frames.offsets.map((offset) => Math.abs(offset - expectedOffset)),
      ),
    ).toBeLessThan(2);
    expect(frames.mounted).toBeLessThanOrEqual(60);
    // Prefix and suffix messages keep the expected offset away from unavoidable boundary clamping.
    expect(frames.scrollTop).toBeGreaterThan(0);
    expect(frames.scrollTop).toBeLessThan(frames.maxScroll);
    expect(errors).toEqual([]);
  });
}

test("long tool activity remains bounded and readable across virtual windows", async ({
  page,
}) => {
  // The group outlives the 240-body cache without changing statistics or fetching bodies while folded.
  const errors: string[] = [],
    rereads: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/flows/42/activity?**", (route) => {
    const url = new URL(route.request().url());
    const start = Number(url.searchParams.get("cursor") ?? 0);
    rereads.push(`${start}:${url.searchParams.get("snapshot")}`);
    return route.fulfill({
      json: activityPage(
        Array.from({ length: Math.min(20, 321 - start) }, (_, index) => {
          const n = start + index;
          const body = n === 320 ? "本次执行全部完成" : `工具记录 ${n}`;
          return {
            ...activity,
            key: `tool-run-${n}`,
            source: "worker",
            author: n % 2 ? "tool" : "assistant",
            kind: n === 320 ? "message" : n % 2 ? "tool_result" : "tool_call",
            title: n === 320 ? "message" : n % 2 ? "tool_result" : "exec",
            body,
            body_length: body.length,
            previous_version: null,
            metadata: {
              attempt_id: 1,
              session_id: "long-tools",
              session_generation: 0,
              call_id: `call-${Math.floor(n / 2)}`,
              archive_locator: `tool-source-${n}`,
            },
          };
        }),
        start,
        321,
      ),
    });
  });
  await page.goto("/#flow/42/conversation");
  const root = page.locator(".detail-body");
  const list = page.locator('[data-window-list="会话活动"]');
  await scrollToSnapshotEnd(page);
  await expect(list).toHaveAttribute("data-window-count", "2");
  await root.evaluate((e) => {
    e.scrollTop = 0;
  });
  const bar = page.getByRole("button", { name: /^工具活动/ }).first();
  await expect(bar).toHaveAccessibleName("工具活动 · 160 次调用 · 160 条结果");
  await expect(bar).toHaveAttribute("aria-expanded", "false");
  expect(rereads.filter((read) => read === "0:2")).toHaveLength(0);
  await bar.click();
  await expect(page.getByText("工具记录 0", { exact: true })).toBeVisible();
  expect(rereads.filter((read) => read === "0:2").length).toBeGreaterThan(0);
  const source = page
    .locator('article[data-entry="tool-run-0"]')
    .getByRole("button", {
      name: "来源信息与查询定位 · 321 条记录",
      exact: true,
    });
  await source.click();
  await expect(page.getByRole("group", { name: "来源记录分页" })).toContainText(
    "记录 1–20 / 321",
  );
  await page
    .getByRole("button", { name: "下一页来源记录", exact: true })
    .click();
  await expect(page.getByRole("group", { name: "来源记录分页" })).toContainText(
    "记录 21–40 / 321",
  );
  await expect(
    page.locator('article[data-entry="tool-run-0"] .message-provenance'),
  ).toContainText('"archive_locator": "tool-source-20"');
  await source.click();
  await expect
    .poll(async () => {
      await root.evaluate(async (e) => {
        e.scrollTop = e.scrollHeight;
        // ResizeObserver and the next React range update must settle before asserting visibility.
        await new Promise<void>((resolve) =>
          requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
        );
      });
      // Measured tool rows can grow after scrolling; reach the final message as well.
      return (
        (await page.getByText("工具记录 319", { exact: true }).isVisible()) &&
        (await page.getByText("本次执行全部完成", { exact: true }).isVisible())
      );
    })
    .toBe(true);
  await expect(
    page.getByText("本次执行全部完成", { exact: true }),
  ).toBeVisible();
  expect(
    await list.locator(":scope > [data-window-row]").count(),
  ).toBeLessThanOrEqual(60);
  expect(errors).toEqual([]);
});

for (const [expandedRows, width] of [
  [59, 1440],
  [60, 1440],
  [61, 1440],
  [61, 390],
]) {
  test(`whole-group visibility and collapse preserve reading at ${expandedRows} rows, ${width}px`, async ({
    page,
  }) => {
    // A prefix makes the replacement summary's inherited offset reachable after removing the anchor.
    await page.setViewportSize({ width, height: 900 });
    const records = Array.from({ length: expandedRows - 1 }, (_, n) => {
      const tool = n >= 12 && n < 32;
      const body = tool
        ? `工具正文 ${n}\n${"保持工具输出可读。\n".repeat(5)}`
        : `普通正文 ${n}。${"保留本行阅读位置。".repeat(5)}`;
      return {
        ...activity,
        key: `visibility-${n}`,
        source: tool ? "worker" : activity.source,
        kind: tool ? (n % 2 ? "tool_result" : "tool_call") : "comment",
        author: tool ? (n % 2 ? "tool" : "assistant") : "owner",
        title: tool ? "exec" : "评论",
        body,
        body_length: body.length,
        previous_version: null,
        metadata: tool
          ? {
              attempt_id: 1,
              session_id: "visibility",
              session_generation: 0,
              call_id: `visibility-call-${Math.floor(n / 2)}`,
            }
          : {},
      };
    });
    await page.route("**/api/flows/42/activity?**", (route) => {
      const start = Number(
        new URL(route.request().url()).searchParams.get("cursor") ?? 0,
      );
      return route.fulfill({
        json: activityPage(
          records.slice(start, start + 20),
          start,
          records.length,
        ),
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = page.locator(".detail-body");
    const list = page.locator('[data-window-list="会话活动"]');
    await scrollToSnapshotEnd(page);
    const bar = page.getByRole("button", {
      name: "工具活动 · 10 次调用 · 10 条结果",
      exact: true,
    });
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await bar.click();
    await expect(list).toHaveAttribute(
      "data-window-count",
      String(expandedRows),
    );
    await expect(bar).toBeFocused();
    await expect(page.getByText(/^工具正文 12/)).toBeVisible();
    await bar.evaluate((button) => {
      const root = button.closest<HTMLElement>("[data-scroll-root]")!;
      const row = button.closest("[data-window-row]")!;
      root.scrollTop +=
        row.getBoundingClientRect().bottom -
        root.getBoundingClientRect().top +
        30;
    });
    await expect(bar).not.toBeInViewport();
    await expect(bar).toHaveAttribute("aria-expanded", "true");
    const offset = await root.evaluate((node) => {
      const top = node.getBoundingClientRect().top + node.clientTop;
      const bottom = Math.min(top + node.clientHeight, innerHeight);
      const first = [
        ...node.querySelectorAll(
          ".conversation-stream > .window-list > [data-window-row]",
        ),
      ].find((row) => {
        const rect = row.getBoundingClientRect();
        return rect.height > 0 && rect.top >= top && rect.bottom <= bottom;
      })!;
      return first.getBoundingClientRect().top - top;
    });
    // Enter on the still-focused, offscreen summary must not scroll it into view before collapsing.
    await page.keyboard.press("Enter");
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await expect
      .poll(() =>
        bar.evaluate((button, offset) => {
          const root = button.closest<HTMLElement>("[data-scroll-root]")!;
          return Math.abs(
            button.closest("[data-window-row]")!.getBoundingClientRect().top -
              root.getBoundingClientRect().top -
              root.clientTop -
              offset,
          );
        }, offset),
      )
      .toBeLessThan(2);
    await bar.click();
    await expect(bar).toHaveAttribute("aria-expanded", "true");
    await root.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    // Focus pins and overscan are not visibility: all member bodies are now above the viewport.
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await expect(
      page.getByText(new RegExp(`^普通正文 ${records.length - 1}。`)),
    ).toBeVisible();
    await bar.scrollIntoViewIfNeeded();
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await bar.click();
    await expect(bar).toHaveAttribute("aria-expanded", "true");
    await root.evaluate((node) => {
      node.scrollTop = 0;
    });
    // The same reset applies when the entire group is below the viewport, not only above it.
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    await expect(page.getByText(/^普通正文 0。/)).toBeInViewport();
    await bar.scrollIntoViewIfNeeded();
    await expect(bar).toHaveAttribute("aria-expanded", "false");
    expect(
      await list.locator(":scope > [data-window-row]").count(),
    ).toBeLessThanOrEqual(60);
    expect(
      await list.locator('.message-body, pre[aria-label="工具摘要"]').count(),
    ).toBeLessThanOrEqual(60);
  });
}

test("mobile detail keeps the status line and tabs in place while reading", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const title = "修复会话正文分页、工具输出分组与手机详情阅读布局";
  await page.route("**/api/flows/42", (route) =>
    route.fulfill({
      json: {
        ...flow,
        repo: "example/a-long-repository-name-that-overflows-the-mobile-header",
        title,
        reason: "正在验证",
        next_condition: "等待验证完成",
        sources: [],
      },
    }),
  );
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: {
        items: Array.from({ length: 20 }, (_, i) => ({
          ...activity,
          key: `mobile-${i}`,
          previous_version: null,
          body: `第 ${i} 条会话内容`,
          body_length: `第 ${i} 条会话内容`.length,
        })),
        snapshot: 2,
        total: 20,
        has_more: false,
        next_cursor: null,
        sources: [],
        changes: {},
      },
    }),
  );
  await page.goto("/#flow/42/conversation");
  const head = page.locator(".detail-head");
  const line = head.locator(".status-line");
  await expect(line).toBeVisible();
  // A long repository name must remain reachable without a visible scrollbar.
  await expect(line).toHaveCSS("scrollbar-width", "none");
  await line.hover();
  await page.mouse.wheel(200, 0);
  await expect
    .poll(() => line.evaluate((node) => node.scrollLeft))
    .toBeGreaterThan(0);
  await page.mouse.wheel(-200, 0);
  await expect.poll(() => line.evaluate((node) => node.scrollLeft)).toBe(0);
  const rect = await line.boundingBox();
  expect(rect!.y).toBe(0);
  expect(rect!.height).toBeLessThan(48);
  await page.locator(".detail-body").evaluate((node) => {
    node.scrollTop = 420;
  });
  expect(await line.boundingBox()).toEqual(rect);
  await expect(head.getByRole("tablist")).toBeVisible();
  await page.screenshot({ path: `${artifactRoot}/mobile-status-line.png` });
  await page.route(
    "**/api/flows/42",
    (route) => route.fulfill({ status: 503 }),
    {
      times: 1,
    },
  );
  await refreshWorkspace(page);
  await expect(head.getByRole("alert")).toBeVisible();
  await expect(line).toBeVisible();
});

test("detail Inbox combines manual work with pagination, navigation, filtering and refresh", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  let items: FlowDetail[] = [
    {
      ...blockedFlow,
      id: 41,
      title: "等待人工审核",
      phase: "review",
      lifecycle: "review",
      action: "awaiting_review",
    },
    {
      ...blockedFlow,
      title: "等待修复与重试",
      workspace_diff: { added: 36, deleted: 8, modified: 12 },
    },
    { ...blockedFlow, id: 40, title: "等待归档处理" },
    {
      ...blockedFlow,
      id: 44,
      title: "执行中的任务",
      phase: "running",
      lifecycle: "running",
    },
    { ...archivedFlow, id: 45, title: "已归档任务" },
    ...Array.from({ length: 45 }, (_, i) => ({ ...archivedFlow, id: 47 + i })),
    {
      ...blockedFlow,
      id: 46,
      title: "排队中的任务",
      phase: "queued",
      lifecycle: "queued",
    },
  ];
  await page.route("**/api/flows?**", (route) => {
    const params = new URL(route.request().url()).searchParams;
    const visible = items.filter(
      (item) =>
        params.get("q") !== "status:running" || item.phase === "running",
    );
    const counts = {
      queued: 0,
      running: 0,
      review: 0,
      blocked: 0,
      archived: 0,
    };
    for (const item of visible) counts[item.phase]++;
    const phase = params.get("phase");
    const after = Number(params.get("cursor") ?? Infinity);
    const group = visible
      .filter((item) => (!phase || item.phase === phase) && item.id < after)
      .sort((a, b) => b.id - a.id);
    return route.fulfill({
      json: {
        items: group.slice(0, 50),
        counts,
        next_cursor: group.length > 50 ? String(group[49].id) : null,
        has_more: group.length > 50,
      },
    });
  });
  await page.route(/\/api\/flows\/\d+$/, (route) =>
    route.fulfill({
      json: items.find(
        (item) =>
          item.id ===
          Number(new URL(route.request().url()).pathname.split("/").at(-1)),
      ),
    }),
  );
  await page.goto("/#flow/42/overview");
  const inbox = page.locator(".rail-inbox");
  await expect(inbox.locator("summary")).toHaveText("Inbox3");
  await expect(inbox.locator(".flow-tab")).toHaveCount(2);
  await expect(
    inbox.getByRole("button", {
      name: "等待人工审核 owner/agentflow · PR #87",
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    inbox.getByRole("button", {
      name: "等待修复与重试 owner/agentflow · PR #87",
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    inbox.getByText(/需要人工处理 ·|受阻待处理|待审核 \/ 合并/),
  ).toHaveCount(0);
  await expect(
    inbox.getByText(/执行中的任务|已归档任务|排队中的任务/),
  ).toHaveCount(0);
  await inbox.getByRole("button", { name: "更多受阻任务" }).click();
  await expect(inbox.locator(".flow-tab")).toHaveCount(3);
  await expect(inbox.getByRole("button", { name: "更多受阻任务" })).toHaveCount(
    0,
  );
  await expect(page.locator(".phase-archived.rail-group")).not.toHaveAttribute(
    "open",
  );
  const railHead = page.locator(".rail-head");
  const statusLine = page.locator(".status-line");
  for (const width of [1024, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    const left = (await railHead.boundingBox())!;
    const right = (await statusLine.boundingBox())!;
    expect(left.y + left.height).toBe(right.y + right.height);
    expect(right.x - (left.x + left.width)).toBe(1); // The sidebar's vertical border.
    const controls = railHead.locator("button, a");
    await expect(controls).toHaveCount(6);
    const spacing = (left.width - 12) / 6;
    let index = 0;
    expect(
      (await page.getByRole("tab", { name: "概览" }).boundingBox())!.x,
    ).toBe(right.x);
    for (const control of await controls.all()) {
      const box = (await control.boundingBox())!;
      expect(
        Math.abs(
          box.x + box.width / 2 - left.x - 6 - spacing * (index++ + 0.5),
        ),
      ).toBeLessThan(1);
      expect(box.y + box.height / 2).toBeCloseTo(
        left.y + (left.height - 1) / 2,
      );
      expect(box.x + box.width).toBeLessThanOrEqual(left.x + left.width);
    }
  }
  await page.locator(".status-line").hover();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/inbox-revision-desktop.png",
  });
  await inbox.getByRole("button", { name: /等待人工审核/ }).click();
  await expect(page).toHaveURL(/#flow\/41\/overview$/);
  await expect(
    inbox.getByRole("button", { name: /等待人工审核/ }),
  ).toHaveAttribute("aria-current", "page");
  await inbox.locator("summary").click();
  await page.getByRole("tab", { name: "会话" }).click();
  await expect(inbox).not.toHaveAttribute("open");
  await expect(
    inbox.getByRole("button", { name: /等待人工审核/ }),
  ).not.toBeVisible();
  await inbox.locator("summary").click();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("button", { name: "切换任务" }).click();
  await expect(page.getByRole("dialog", { name: "Flow 导航" })).toBeVisible();
  await expectEvenIconSpacing(railHead, 5);
  await page.screenshot({
    path: "../../../.amp/in/artifacts/inbox-revision-mobile.png",
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await inbox.getByRole("button", { name: /等待归档处理/ }).click();
  await expect(page).toHaveURL(/#flow\/40\/conversation$/);
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await page.getByRole("button", { name: "切换任务" }).click();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  const openSearch = page.getByRole("button", { name: "搜索任务" });
  await openSearch.click();
  const dialog = page.getByRole("dialog", { name: "搜索 Flow" });
  const search = dialog.getByRole("combobox", { name: "搜索任务与筛选条件" });
  await expect(search).toBeFocused();
  // Clicking the backdrop used to blur the input and leave the modal open.
  await page.mouse.click(5, 5);
  await expect(dialog).toBeHidden();
  await expect(openSearch).toBeFocused();
  await openSearch.click();
  // All five fields remain selectable alongside the three predictions.
  const options = dialog.getByRole("option");
  await expect(options).toHaveCount(8);
  await expect(options.first()).toContainText("排队中的任务");
  const firstField = options.nth(3);
  await expect(firstField).toContainText("仓库");
  await expect(firstField).toHaveCSS("border-top-width", "1px");
  for (let i = 0; i < 4; i++) await search.press("ArrowDown");
  await expect(firstField).toHaveAttribute("aria-selected", "true");
  await dialog.screenshot({
    path: `${artifactRoot}/detail-search-predictions-first.png`,
  });
  await dialog.getByRole("option", { name: /执行状态/ }).click();
  await expect(search).toHaveValue("status:");
  await expect(options).toHaveCount(5);
  await expect(options.first()).toHaveCSS("border-top-width", "0px");
  await dialog.getByRole("option", { name: /status:running/ }).click();
  await expect(search).toHaveValue("status:running ");
  await expect(
    dialog.getByRole("option", { name: /执行中的任务/ }),
  ).toBeVisible();
  await search.fill("owner/agentflow");
  await expect(dialog.getByRole("option")).toHaveCount(3);
  await search.press("ArrowDown");
  for (const width of [390, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    const bounds = (await dialog.boundingBox())!;
    expect(bounds.x + bounds.width / 2).toBeCloseTo(width / 2);
    expect(bounds.y + bounds.height / 2).toBeCloseTo(450);
    expect(bounds.width).toBeLessThanOrEqual(Math.min(760, width - 32));
    const results = (await dialog.getByRole("listbox").boundingBox())!;
    expect(results.y).toBeGreaterThan((await search.boundingBox())!.y);
    expect(results.y + results.height).toBeLessThanOrEqual(
      bounds.y + bounds.height,
    );
    await page.screenshot({
      path: `${artifactRoot}/detail-search-dialog-${width}.png`,
    });
  }
  await search.press("Enter");
  await expect(page).toHaveURL(/#flow\/46\/conversation$/);
  await expect(dialog).toBeHidden();
  await openSearch.click();
  await search.fill("status:running");
  await search.press("Enter");
  await expect(inbox.locator("summary")).toHaveText("Inbox0");
  await expect(inbox.getByText("当前筛选下暂无待人工处理的任务")).toBeVisible();
  await page.screenshot({
    path: "../../../.amp/in/artifacts/inbox-revision-empty.png",
  });
  await openSearch.click();
  await dialog.getByRole("button", { name: "清空搜索条件" }).click();
  await search.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(openSearch).toBeFocused();
  await expect(inbox.locator("summary")).toHaveText("Inbox3");
  // Manual work completed elsewhere must leave the Inbox when the owner refreshes detail.
  items = items.map((item) => ({
    ...item,
    phase: "archived",
    lifecycle: "archived",
  }));
  await refreshWorkspace(page);
  await expect(inbox.locator("summary")).toHaveText("Inbox0");
  await expect(inbox.locator(".flow-tab")).toHaveCount(0);
  await expect(inbox.getByText("当前筛选下暂无待人工处理的任务")).toBeVisible();
  expect(errors).toEqual([]);
});

test("detail Inbox preserves partial results and distinguishes failed reads from empty work", async ({
  page,
}) => {
  let fail = true;
  let release = () => {};
  const loaded = new Promise<void>((resolve) => {
    release = resolve;
  });
  const counts = { queued: 0, running: 49, review: 1, blocked: 1, archived: 0 };
  await page.route("**/api/flows?**", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    // An older blocked Flow is outside the initial page of 50.
    if (!params.has("phase"))
      return route.fulfill({
        json: {
          items: [
            { ...flow, id: 92, phase: "review", title: "等待人工审核" },
            ...Array.from({ length: 49 }, (_, i) => ({ ...flow, id: 91 - i })),
          ],
          counts,
          next_cursor: "older",
          has_more: true,
        },
      });
    expect(Object.fromEntries(params)).toEqual({
      phase: "blocked",
      cursor: "older",
      limit: "50",
    });
    if (fail)
      return route.fulfill({ status: 503, json: { detail: "暂时不可用" } });
    await loaded;
    return route.fulfill({
      json: {
        items: [blockedFlow],
        counts,
        next_cursor: null,
        has_more: false,
      },
    });
  });
  await page.goto("/#flow/42/overview");
  const inbox = page.locator(".rail-inbox");
  await inbox.getByRole("button", { name: "更多受阻任务" }).click();
  await expect(inbox.getByRole("alert")).toContainText(
    "受阻读取失败：暂时不可用",
  );
  await expect(
    inbox.getByRole("button", { name: /等待人工审核/ }),
  ).toBeVisible();
  await expect(inbox.getByText("当前筛选下暂无待人工处理的任务")).toHaveCount(
    0,
  );
  await page.screenshot({
    path: "../../../.amp/in/artifacts/inbox-revision-error.png",
  });
  fail = false;
  await inbox.getByRole("button", { name: "重试读取受阻任务" }).click();
  await expect(inbox.getByRole("status")).toHaveText("正在加载受阻任务…");
  await expect(
    inbox.getByRole("button", { name: "更多受阻任务" }),
  ).toBeDisabled();
  await expect(inbox.getByText("当前筛选下暂无待人工处理的任务")).toHaveCount(
    0,
  );
  release();
  await expect(inbox.getByRole("status")).toHaveCount(0);
  await expect(inbox.getByRole("alert")).toHaveCount(0);
  await expect(inbox.locator(".flow-tab")).toHaveCount(2);
});

for (const width of [1440, 390]) {
  test(`history-only Flow shows saved records without write actions at ${width}px`, async ({
    page,
    baseURL,
  }) => {
    // A migrated record can retain a lifecycle and a Worker attachment, but neither is actionable.
    await page.setViewportSize({ width, height: width === 390 ? 844 : 900 });
    const issue = width === 390 ? 85 : null;
    const original = "为发布检查补充失败用例。";
    const source: FlowDetail = {
      ...archivedFlow,
      history_only: true,
      issue_number: issue,
      issue_url: issue ? flow.issue_url : null,
      pr_number: null,
      pr_url: null,
      title: "发布检查与升级验证",
      task_content: issue ? null : original,
    };
    await mockFlows(page, () => [source]);
    const badRequests: string[] = [];
    page.on("request", (req) => {
      const url = new URL(req.url());
      if (
        url.pathname.startsWith("/api/files/") ||
        (url.pathname.startsWith("/api/flows/42/") &&
          (req.method() !== "GET" ||
            url.searchParams.get("refresh") === "true" ||
            url.pathname.endsWith("/conversation")))
      )
        badRequests.push(req.url());
    });
    const body = `已保存升级检查结果。[验证日志](${baseURL}/api/files/${"a".repeat(32)}#name=upgrade.log)`;
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({
        json: activityPage(
          [
            {
              ...activity,
              source: "worker",
              kind: "message",
              title: "message",
              author: "assistant",
              body,
              body_length: body.length,
            },
          ],
          0,
          1,
        ),
      }),
    );
    await page.goto("/console/#flow/42/conversation");
    await expect(
      page.getByText("已保存升级检查结果。", { exact: false }).first(),
    ).toBeVisible();
    await expect(
      page.getByText("历史记录 · 只读", { exact: true }),
    ).toBeVisible();
    await expect(page.getByRole("link", { name: "验证日志" })).toHaveCount(0);
    await expect(page.getByText("已到保存记录末尾")).toBeVisible();
    await refreshWorkspace(page);
    await page.getByRole("tab", { name: "执行记录" }).click();
    await expect(page.getByRole("heading", { name: "任务执行" })).toBeVisible();
    await page.getByRole("tab", { name: "概览" }).click();
    await expect(page.getByRole("heading", { name: "任务信息" })).toBeVisible();
    await expect(page.locator(".detail textarea:visible")).toHaveCount(0);
    await expect(
      page.getByRole("button", { name: /^(归档|重试|重新开工)$/ }),
    ).toHaveCount(0);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/history-only-${width}.png`,
    });
    await expect(
      page.getByRole("button", { name: "创建新 Flow 继续" }),
    ).toHaveCount(0);
    expect(badRequests).toEqual([]);
  });

  test(`direct Flow creation preserves content, prevents duplicate writes and opens filtered-out detail at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const body =
      "\r\n  为零历史仓库添加分页 😀  \r\n\r\n保留 **完整任务**。\r\n<script>alert('unsafe')</script>\r\n";
    const visibleBody = body.replace(/\r\n/g, "\n");
    const title = "服务器生成：完善仓库分页";
    let posts = 0;
    let boardReads = 0;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    let created: FlowDetail = {
      ...blockedFlow,
      id: 91,
      repo: "fresh/no-history",
      issue_number: null,
      issue_url: null,
      pr_number: null,
      pr_url: null,
      title: null,
      lifecycle: "queued",
      phase: "queued",
      action: "等待空闲 Worker",
      reason: "任务已排队",
      next_condition: "等待空闲 Worker",
      task_content: body,
      current_attempt_coding_agent: "agy",
    };
    await page.route("**/api/settings/values/worker-agents", (route) =>
      route.fulfill({
        json: {
          workers: [
            {
              worker_id: "worker-01",
              coding_agent: "amp",
              allowed_coding_agents: ["amp", "codex"],
              default_coding_agent: "codex",
            },
          ],
        },
      }),
    );
    await page.route("**/api/flows?**", (route) => {
      boardReads++;
      return route.fulfill({
        json: {
          items: [],
          counts: { queued: 0, running: 0, review: 0, blocked: 0, archived: 0 },
          has_more: false,
          next_cursor: null,
        },
      });
    });
    await page.route("**/api/flow-targets**", (route) =>
      route.fulfill({
        json: {
          items: [{ repo: created.repo, installation_id: 71 }],
          next_cursor: null,
          has_more: false,
        },
      }),
    );
    await page.route("**/api/flows/91", (route) =>
      route.fulfill({ json: created }),
    );
    await page.route(/\/api\/flows$/, async (route) => {
      posts++;
      expect(route.request().postDataJSON()).toEqual({
        repo: created.repo,
        installation_id: 71,
        task_content: body,
        coding_agent: "agy",
      });
      await gate;
      return route.fulfill({ status: 201, json: created });
    });
    await page.goto("/console/?q=repo:old/only");
    const trigger = page.getByRole("button", {
      name: "新建 Flow",
      exact: true,
    });
    await expect(trigger).toBeVisible();
    await expect(trigger).toHaveText("");
    await expect(trigger.locator("svg")).toHaveCount(1);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-board-${width}.png`,
      animations: "disabled",
    });
    await trigger.click();
    const dialog = page.getByRole("dialog", { name: "新建 Flow", exact: true });
    const project = dialog.getByLabel("Project（代码仓库）");
    await expect(dialog.getByLabel("任务内容", { exact: true })).toBeFocused();
    const cancel = dialog.getByRole("button", { name: "取消", exact: true });
    await expect(cancel).toHaveText("Esc");
    await expect(cancel).toHaveAttribute("title", "取消");
    const create = dialog.getByRole("button", {
      name: "创建 ⌘↵",
      exact: true,
    });
    await expect(create).toHaveCSS("border-top-width", "0px");
    await expect(create.locator("svg")).toHaveCount(1);
    // Escape from the project picker must return focus inside the creation dialog.
    await project.click();
    const target = project.getByRole("option", { name: created.repo });
    await expect(target).toBeVisible();
    await expect(target).toHaveCSS("font-size", "13px");
    await expect(project.getByRole("option")).toHaveText([created.repo]);
    await page.screenshot({
      path: `${artifactRoot}/flow-project-picker-${width}.png`,
    });
    await page.keyboard.press("Escape");
    await expect(project).toBeFocused();
    await project.click();
    await target.click();
    const agent = dialog
      .locator(".input-images")
      .getByLabel("新一轮编码 Agent");
    await expect(agent).toHaveValue("");
    await expect(agent.locator("button")).toHaveText("Codex");
    await expect(
      dialog.getByRole("option", { name: "Antigravity" }),
    ).toBeHidden();
    await page.screenshot({
      path: `${artifactRoot}/create-agent-closed-${width}.png`,
    });
    await agent.click();
    await expect(agent.getByRole("option")).toHaveText([
      "Codex",
      "Amp",
      "Antigravity",
    ]);
    await expect(
      dialog.getByRole("option", { name: "Antigravity" }),
    ).toBeVisible();
    await page.screenshot({
      path: `${artifactRoot}/create-agent-open-${width}.png`,
    });
    await dialog.getByRole("option", { name: "Antigravity" }).click();
    const content = dialog.getByLabel("任务内容", { exact: true });
    // Browser paste normally normalizes CRLF; the submitted string must retain the clipboard bytes.
    await content.evaluate((input, text) => {
      const clipboardData = new DataTransfer();
      clipboardData.setData("text/plain", text);
      input.dispatchEvent(
        new ClipboardEvent("paste", {
          clipboardData,
          bubbles: true,
          cancelable: true,
        }),
      );
    }, body);
    await expect(content).toHaveValue(visibleBody);
    // Editing in the middle must preserve untouched CRLF lines and the caret position.
    await content.evaluate((input) => {
      if (!(input instanceof HTMLTextAreaElement))
        throw new Error("Expected textarea");
      const start = input.value.indexOf("完整任务");
      input.focus();
      input.setSelectionRange(start, start);
    });
    await page.keyboard.type("新");
    await page.keyboard.press("Backspace");
    await expect(content).toHaveValue(visibleBody);
    await expect(dialog).not.toContainText("无需 Issue");
    await expect(dialog).not.toContainText("全文原样保存");
    await expect(dialog).not.toContainText("创建后由服务器生成标题");
    await expect(content).not.toHaveAttribute("aria-describedby");
    await expect(dialog.getByLabel("标题预览")).toHaveCount(0);
    await project.focus();
    await page.keyboard.press("Tab");
    await expect(
      dialog.getByRole("button", { name: "重新读取项目", exact: true }),
    ).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(cancel).toBeFocused();
    await page.keyboard.press("Tab");
    const resize = dialog.getByRole("button", { name: "调整输入框高度" });
    await expect(resize).toBeFocused();
    await resize.press("ArrowUp");
    await page.keyboard.press("Tab");
    await expect(dialog.getByLabel("任务内容", { exact: true })).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(
      dialog.getByRole("button", { name: "添加图片" }),
    ).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(agent).toBeFocused();
    await content.focus();
    await page.keyboard.press("Shift+Tab");
    await expect(resize).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(cancel).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(
      dialog.getByRole("button", { name: "重新读取项目", exact: true }),
    ).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(dialog).not.toBeVisible();
    await expect(trigger).toBeFocused();
    expect(posts).toBe(0);
    await trigger.click();
    await expect(dialog.getByLabel("任务内容", { exact: true })).toHaveValue(
      visibleBody,
    );
    expect(
      await dialog.evaluate((node) => node.scrollWidth <= node.clientWidth),
    ).toBe(true);
    await page.screenshot({
      path: `${artifactRoot}/task-text-form-${width}.png`,
      animations: "disabled",
    });
    const readsBefore = boardReads;
    await content.press(width === 390 ? "Meta+Enter" : "Control+Enter");
    await expect(
      dialog.getByRole("button", { name: "正在创建…" }),
    ).toBeDisabled();
    await expect(
      dialog.getByRole("button", { name: "取消", exact: true }),
    ).toBeDisabled();
    await dialog.locator("form").evaluate((form) => {
      if (!(form instanceof HTMLFormElement))
        throw new Error("Expected creation form");
      form.requestSubmit();
      form.requestSubmit();
    });
    await page.keyboard.press("Escape");
    await expect(dialog).toBeVisible();
    expect(posts).toBe(1);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-pending-${width}.png`,
      animations: "disabled",
    });
    release();
    await expect(page).toHaveURL(/#flow\/91\/conversation$/);
    await expect(dialog).not.toBeVisible();
    await expect(
      page.getByRole("heading", { name: "Flow #91", exact: true }),
    ).toBeVisible();
    await expect(
      page.getByRole("tab", { name: "会话", exact: true }),
    ).toHaveAttribute("aria-selected", "true");
    await page.getByRole("tab", { name: "概览", exact: true }).click();
    await expect(
      page.getByRole("region", { name: "原始任务内容" }),
    ).toContainText("完整任务");
    await expect(
      page.getByRole("region", { name: "原始任务内容" }).locator("script"),
    ).toHaveCount(0);
    await expect(
      page.locator(".links").getByRole("link", { name: /Issue/ }),
    ).toHaveCount(0);
    await expect(page.getByRole("list", { name: "数据来源明细" })).toHaveCount(
      0,
    );
    expect(boardReads).toBe(readsBefore);
    await expect(page.locator(".rail-scroll .flow-tab")).toHaveCount(0);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/task-text-detail-pending-${width}.png`,
      animations: "disabled",
    });
    // A failed or still-pending inference leaves the same fallback; no client title is inferred.
    const [pendingTitle] = await Promise.all([
      page.waitForResponse(
        (response) => new URL(response.url()).pathname === "/api/flows/91",
      ),
      refreshWorkspace(page),
    ]);
    expect(await pendingTitle.json()).toMatchObject({ title: null });
    await expect(
      page.getByRole("heading", { name: "Flow #91", exact: true }),
    ).toBeVisible();
    created = { ...created, title, state_version: created.state_version + 1 };
    await refreshWorkspace(page);
    await expect(
      page.getByRole("heading", { name: title, exact: true }),
    ).toBeVisible();
    await expect(
      page.getByRole("region", { name: "原始任务内容" }),
    ).toContainText("完整任务");
    expect(
      await page
        .locator(".detail-body")
        .evaluate((node) => node.scrollWidth <= node.clientWidth),
    ).toBe(true);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/task-text-detail-generated-${width}.png`,
      animations: "disabled",
    });
    await openWorkspaceActions(page);
    await trigger.click();
    await expect(dialog.getByLabel("任务内容", { exact: true })).toHaveValue(
      "",
    );
    await expect(project.locator("option:checked")).toHaveText(created.repo);
    await page.goto("/console/");
    await trigger.click();
    await expect(project.locator("option:checked")).toHaveText(created.repo);
    expect(posts).toBe(1);
  });

  test(`creation target pagination keeps drafts through empty pages, read failures and reload at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const cursors: (string | null)[] = [];
    let fail = true;
    let exhausted = false;
    let failReload = false;
    await page.route("**/api/flow-targets**", async (route) => {
      const cursor = new URL(route.request().url()).searchParams.get("cursor");
      cursors.push(cursor);
      if (cursors.length === 1) await gate;
      if (cursor === "next" && fail) {
        fail = false;
        return route.fulfill({ status: 503, json: { detail: "读取暂不可用" } });
      }
      if (!cursor && failReload) {
        failReload = false;
        return route.fulfill({ status: 503, json: { detail: "重新读取失败" } });
      }
      return route.fulfill({
        json: {
          items:
            exhausted || !cursor || cursor === "empty-middle"
              ? []
              : [
                  {
                    repo:
                      cursor === "next" ? "fresh/repo" : "other/installation",
                    installation_id: cursor === "next" ? 7 : 8,
                  },
                ],
          next_cursor: exhausted
            ? null
            : !cursor
              ? "next"
              : cursor === "next"
                ? "empty-middle"
                : cursor === "empty-middle"
                  ? "last"
                  : null,
          has_more: !exhausted && cursor !== "last",
        },
      });
    });
    await page.goto("/console/");
    await page.getByRole("button", { name: "新建 Flow", exact: true }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("任务内容", { exact: true }).fill("保留草稿");
    const refresh = dialog.getByRole("button", { name: "重新读取项目" });
    const more = dialog.getByRole("button", { name: "读取更多项目" });
    const retry = dialog.getByRole("button", { name: "重试读取项目" });
    await expect(refresh).toHaveAttribute("aria-busy", "true");
    await expect(refresh).toBeDisabled();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-loading-${width}.png`,
      animations: "disabled",
    });
    release();
    await expect(more).toBeEnabled();
    await dialog.getByRole("button", { name: "读取更多项目" }).click();
    await expect(retry).toHaveAttribute("title", /读取暂不可用/);
    await expect(retry).toHaveText("");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-read-error-${width}.png`,
      animations: "disabled",
    });
    await dialog.getByRole("button", { name: "重试读取项目" }).click();
    await dialog
      .getByLabel("Project（代码仓库）")
      .selectOption({ label: "fresh/repo" });
    await expect(more).toBeEnabled();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-partial-${width}.png`,
      animations: "disabled",
    });
    await dialog.getByRole("button", { name: "读取更多项目" }).click();
    expect(cursors).toEqual([null, "next", "next", "empty-middle"]);
    await expect(more).toBeEnabled();
    // Reload can fail while a continuation cursor is still active; retry must restart at null.
    failReload = true;
    await dialog.getByRole("button", { name: "重新读取项目" }).click();
    await expect(retry).toHaveAttribute("title", /重新读取失败/);
    await dialog.getByRole("button", { name: "重试读取项目" }).click();
    await expect(more).toBeEnabled();
    expect(cursors.slice(-2)).toEqual([null, null]);
    for (let index = 0; index < 3; index++) {
      await dialog.getByRole("button", { name: "读取更多项目" }).click();
      await expect(
        dialog.getByRole("button", { name: "重新读取项目" }),
      ).toBeEnabled();
    }
    await expect(
      dialog.getByLabel("Project（代码仓库）").locator("option:not([hidden])"),
    ).toHaveText(["fresh/repo", "other/installation"]);
    exhausted = true;
    await dialog.getByRole("button", { name: "重新读取项目" }).click();
    await expect(refresh).toBeEnabled();
    await expect(more).toHaveCount(0);
    await expect(dialog.getByLabel("任务内容", { exact: true })).toHaveValue(
      "保留草稿",
    );
    await expect(
      dialog.getByLabel("Project（代码仓库）").locator("option:checked"),
    ).toHaveText("fresh/repo");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/flow-create-empty-${width}.png`,
      animations: "disabled",
    });
  });
}

for (const outcome of [
  "refused",
  "network",
  "server",
  "response-lost",
] as const) {
  test(`creation ${outcome} retains draft and never blindly resends an unknown write`, async ({
    page,
  }) => {
    let posts = 0;
    await page.route("**/api/flow-targets**", (route) =>
      route.fulfill({
        json: {
          items: [{ repo: "fresh/repo", installation_id: 7 }],
          next_cursor: null,
          has_more: false,
        },
      }),
    );
    await page.route(/\/api\/flows$/, (route) => {
      posts++;
      expect(route.request().postDataJSON()).not.toHaveProperty("coding_agent");
      return outcome === "network"
        ? route.abort("failed")
        : route.fulfill({
            status:
              outcome === "refused"
                ? 403
                : outcome === "response-lost"
                  ? 201
                  : 503,
            json:
              outcome === "response-lost"
                ? {}
                : { detail: "target_unavailable" },
          });
    });
    await page.goto("/console/?q=repo:old/only");
    const trigger = page.getByRole("button", {
      name: "新建 Flow",
      exact: true,
    });
    await trigger.click();
    const dialog = page.getByRole("dialog");
    await dialog
      .getByLabel("Project（代码仓库）")
      .selectOption({ label: "fresh/repo" });
    const content = dialog.getByLabel("任务内容", { exact: true });
    await content.fill(" \n\t");
    await expect(
      dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }),
    ).toBeDisabled();
    await content.fill("😀".repeat(8192) + "a");
    await expect(dialog.getByRole("alert")).toContainText("32768");
    await expect(
      dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }),
    ).toBeDisabled();
    await content.fill("保留这份任务草稿");
    await dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }).click();
    await expect(dialog.getByRole("alert")).toContainText(
      outcome === "refused" ? "未受理" : "无法确认",
    );
    await expect(content).toHaveValue("保留这份任务草稿");
    expect(posts).toBe(1);
    const screenshotState =
      outcome === "refused" ? "refused" : `unknown-${outcome}`;
    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: 900 });
      await page.screenshot({
        path: `../../../.amp/in/artifacts/flow-create-${screenshotState}-${width}.png`,
        animations: "disabled",
      });
      expect(
        await dialog.evaluate((node) => node.scrollWidth <= node.clientWidth),
      ).toBe(true);
    }
    if (outcome === "refused") {
      await expect(
        dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }),
      ).toBeEnabled();
      await page.keyboard.press("Escape");
    } else {
      await expect(
        dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }),
      ).toBeDisabled();
      await dialog
        .getByRole("button", { name: "关闭并清空筛选、刷新看板核对" })
        .click();
      await expect(page).toHaveURL(/#board$/);
      expect(new URL(page.url()).searchParams.has("q")).toBe(false);
      await trigger.click();
      await expect(content).toHaveValue("保留这份任务草稿");
      await expect(
        dialog.getByRole("button", { name: "创建 ⌘↵", exact: true }),
      ).toBeDisabled();
      expect(posts).toBe(1);
    }
  });
}

test("direct Flow cards use Flow IDs for null titles and preserve PR and Issue identities", async ({
  page,
}) => {
  let direct: FlowDetail = {
    ...blockedFlow,
    id: 93,
    title: null,
    issue_number: null,
    issue_url: null,
    pr_number: null,
    pr_url: null,
    task_content: "原始任务正文",
  };
  const withPr: FlowDetail = {
    ...direct,
    id: 94,
    title: null,
    pr_number: 97,
    pr_url: "https://example.test/pulls/97",
  };
  const withIssue = { ...blockedFlow, title: null };
  await mockFlows(page, () => [direct, withPr, withIssue]);
  for (const width of [1440, 390]) {
    direct = { ...direct, title: null };
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/console/");
    if (width === 390)
      await page
        .locator(".mobile-stages")
        .getByRole("button", { name: /受阻/ })
        .click();
    await expect(page.locator('[data-flow="93"]')).toContainText("Flow #93");
    await expect(page.locator('[data-flow="94"]')).toContainText("PR #97");
    await expect(page.locator('[data-flow="42"]')).toContainText("PR #87");
    await expect(page.locator('[data-flow="93"] h2')).toHaveText("Flow #93");
    await expect(page.locator('[data-flow="94"] h2')).toHaveText("Flow #94");
    await expect(page.locator('[data-flow="42"] h2')).toHaveText("Flow #42");
    await expect(page.locator(".board-page")).not.toContainText("Issue #null");
    await page.screenshot({
      path: `../../../.amp/in/artifacts/task-text-fallback-cards-${width}.png`,
      animations: "disabled",
    });
    // Inference can fill the title without a phase change; refreshing must update cached cards too.
    const generatedTitle = "服务器生成的任务标题";
    direct = {
      ...direct,
      title: generatedTitle,
      state_version: direct.state_version + 1,
    };
    await refreshWorkspace(page);
    await expect(page.locator('[data-flow="93"] h2')).toHaveText(
      generatedTitle,
    );
    await page.locator('[data-flow="93"]').click();
    await expect(
      page.getByRole("heading", { name: generatedTitle, exact: true }),
    ).toBeVisible();
    await page.goto("/console/#flow/94/overview");
    await expect(
      page.getByRole("heading", { name: "Flow #94", exact: true }),
    ).toBeVisible();
    await expect(
      page.locator(".links").getByRole("link", { name: /PR #97/ }),
    ).toBeVisible();
    await expect(
      page.locator(".links").getByRole("link", { name: /Issue/ }),
    ).toHaveCount(0);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/task-text-fallback-pr-${width}.png`,
      animations: "disabled",
    });
    await page.goto("/console/#flow/42/overview");
    await expect(
      page.getByRole("heading", { name: "Flow #42", exact: true }),
    ).toBeVisible();
    await expect(
      page.getByRole("region", { name: "原始任务内容" }),
    ).toHaveCount(0);
    await expect(
      page.locator(".links").getByRole("link", { name: /Issue #85/ }),
    ).toBeVisible();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/task-text-fallback-issue-${width}.png`,
      animations: "disabled",
    });
  }
});

for (const width of [1440, 390]) {
  test(`worker files open named editor tabs safely at ${width}px`, async ({
    page,
  }) => {
    // Only image links are read before a file tab is explicitly opened.
    await page.setViewportSize({ width, height: 900 });
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const ids = Array.from({ length: 7 }, (_, i) => String(i + 1).repeat(32));
    const paths = ids.map((id) => `/api/files/${id}`);
    const names = [
      "报告 (100%#).html",
      "preview.png",
      "data.bin",
      "damaged.png",
      "offline.md",
      "large.log",
      "private.txt",
    ];
    const links = paths.map(
      (path, i) => `${path}#name=${encodeURIComponent(names[i])}`,
    );
    const body = [
      `[源码](${links[0]})`,
      `[位图](${links[1]}) [二进制](${links[2]}) [伪装图片](${links[3]})`,
      `[离线](${links[4]}) [超限](${links[5]}) [登录](${links[6]})`,
      `[外部](https://example.test/guide) [跨域文件](https://other.test${paths[0]})`,
      "[普通相对](../guide.md)",
      "脚注[^a]。\n\n[^a]: 本地脚注。",
    ].join("\n\n");
    const items: ActivityItem[] = Array.from({ length: 18 }, (_, i) => ({
      ...activity,
      key: `file-message-${i}`,
      source: "worker",
      kind: "message",
      author: i % 2 ? "assistant" : "user",
      title: "message",
      body: i === 4 ? body : `阅读位置 ${i}：前后的普通会话。\n\n第二段。`,
      body_length: 0,
      previous_version: null,
      url: null,
    }));
    items.forEach((item) => (item.body_length = Array.from(item.body).length));
    const githubBody = `[GitHub文件路径](${paths[0]}) [GitHub相对](../pull/87)`;
    items[5] = {
      ...items[5],
      source: "pr.comments",
      kind: "comment",
      url: "https://github.com/owner/agentflow/issues/85",
      body: githubBody,
      body_length: Array.from(githubBody).length,
    };
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({ json: activityPage(items, 0, items.length) }),
    );
    let png = Buffer.alloc(0);
    let offline = true;
    const reads: string[] = [];
    const source =
      '<script>window.fileExecuted=true</script>\n<svg onload="alert(1)"/>\n# 源码\n' +
      "长代码".repeat(5000);
    await page.route("**/api/files/*", (route) => {
      const path = new URL(route.request().url()).pathname;
      reads.push(path);
      if (path === paths[4] && offline)
        return route.fulfill({
          status: 503,
          json: { detail: "worker_unavailable" },
        });
      if (path === paths[5])
        return route.fulfill({
          status: 413,
          json: { detail: "file_too_large" },
        });
      if (path === paths[6])
        return route.fulfill({
          status: 401,
          json: { detail: "access_required" },
        });
      return route.fulfill({
        contentType: "application/octet-stream",
        headers: {
          "Content-Disposition": "attachment",
          "Cache-Control": "no-store",
        },
        body:
          path === paths[1]
            ? png
            : path === paths[2]
              ? Buffer.from([0, 255, 128])
              : path === paths[3]
                ? Buffer.from([137, 80, 78, 71, 13, 10, 26, 10, 0])
                : source,
      });
    });
    png = Buffer.from(
      await page.evaluate(() => {
        const canvas = document.createElement("canvas");
        canvas.width = 640;
        canvas.height = 240;
        const context = canvas.getContext("2d")!;
        context.fillStyle = "#edf6f1";
        context.fillRect(0, 0, 640, 240);
        context.fillStyle = "#147657";
        context.font = "28px sans-serif";
        context.fillText("Worker image preview", 32, 125);
        return canvas.toDataURL("image/png").split(",")[1];
      }),
      "base64",
    );
    await page.goto("/console/#flow/42/conversation");
    await page.evaluate(() => {
      // Vite removes the production CSP for HMR; retain its image restriction in this regression.
      const policy = document.createElement("meta");
      policy.httpEquiv = "Content-Security-Policy";
      policy.content = "img-src 'self' data:";
      document.head.append(policy);
    });
    await expect(
      page.getByRole("tab", { name: "文件", exact: true }),
    ).toHaveCount(0);
    const fileTab = page.getByRole("tab", { name: names[0], exact: true });
    const message = page.locator('[data-entry="file-message-4"]');
    await message
      .getByRole("link", { name: "源码", exact: true })
      .scrollIntoViewIfNeeded();
    await expect(
      message.getByText("普通相对", { exact: true }),
    ).not.toHaveAttribute("href");
    await expect(
      message.getByRole("link", { name: "外部", exact: true }),
    ).toHaveAttribute("target", "_blank");
    await expect(
      message.getByRole("link", { name: "跨域文件" }),
    ).toHaveAttribute("href", `https://other.test${paths[0]}`);
    const github = page.locator('[data-entry="file-message-5"]');
    await expect(
      github.getByRole("link", { name: "GitHub文件路径" }),
    ).toHaveAttribute("href", `https://github.com${paths[0]}`);
    await expect(
      github.getByRole("link", { name: "GitHub相对" }),
    ).toHaveAttribute("href", "https://github.com/owner/agentflow/pull/87");
    await message.locator("a[data-footnote-ref]").press("Enter");
    await expect(message.locator("section[data-footnotes] li")).toBeFocused();
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    await message
      .getByRole("link", { name: "源码", exact: true })
      .click({ button: "middle" });
    expect(new Set(reads)).toEqual(new Set([paths[1], paths[3]]));
    await expect(
      message.getByRole("link", { name: "伪装图片" }).locator("img"),
    ).toHaveCount(0);
    await message.getByRole("link", { name: "源码", exact: true }).focus();
    const root = page.locator(".detail-body");
    const noOverflow = async () => {
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      ).toBe(true);
      expect(
        await root.evaluate((node) => node.scrollWidth <= node.clientWidth),
      ).toBe(true);
    };
    const before = await sampleReadingFrames(
      root,
      '[data-entry="file-message-4"]',
    );
    await message
      .getByRole("link", { name: "源码", exact: true })
      .press("Enter");
    await expect(fileTab).toHaveAttribute("aria-selected", "true");
    await expect(fileTab).toBeFocused();
    await expect(
      page.getByRole("button", { name: `关闭 ${names[0]}`, exact: true }),
    ).toBeInViewport({ ratio: 1 });
    await expect(page).toHaveURL(
      width === 390
        ? new RegExp(`#flow/42/file-${ids[0]}$`)
        : /#flow\/42\/conversation$/,
    );
    const panel = page
      .getByRole("tabpanel")
      .filter({ has: page.getByRole("region", { name: "文件查看器" }) });
    await expect(panel).toHaveAccessibleName(names[0]);
    await expect(panel.getByRole("heading")).toHaveCount(0);
    await expect(page.getByLabel("文件源码", { exact: true })).toContainText(
      "<script>window.fileExecuted=true</script>",
    );
    // Inspect untrusted source separately from the toolbar icons.
    await expect(
      page
        .getByLabel("文件源码", { exact: true })
        .locator("script, svg, iframe, img"),
    ).toHaveCount(0);
    expect(await page.evaluate(() => "fileExecuted" in window)).toBe(false);
    expect(
      await page.getByLabel("文件源码", { exact: true }).textContent(),
    ).toHaveLength(8192);
    const numbers = panel.locator("[data-line-number]");
    await expect(numbers).toHaveCount(4);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "4");
    await noOverflow();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/numbered-file-long-${width}.png`,
    });
    const readsBeforeScroll = reads.length;
    await panel.getByLabel("文件源码", { exact: true }).evaluate((node) => {
      const root = node.closest("[data-scroll-root]")!;
      root.scrollTop = root.scrollHeight;
    });
    await expect
      .poll(() => page.getByLabel("文件源码", { exact: true }).textContent())
      .toBe(source);
    await expect(numbers).toHaveCount(4);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "4");
    expect(reads).toHaveLength(readsBeforeScroll);
    await page.getByRole("tab", { name: "会话", exact: true }).click();
    await expect(message).toBeVisible();
    const after = await sampleReadingFrames(
      root,
      '[data-entry="file-message-4"]',
    );
    expect(
      Math.abs(after.offsets.at(-1)! - before.offsets.at(-1)!),
      JSON.stringify({ before, after }),
    ).toBeLessThan(4);

    const open = async (label: string, index: number) => {
      await message.getByRole("link", { name: label, exact: true }).click();
      await expect(panel).toHaveAccessibleName(names[index]);
    };
    const conversation = async () => {
      await page.getByRole("tab", { name: "会话", exact: true }).click();
    };
    await open("源码", 0);
    await expect(page.getByRole("tab", { includeHidden: true })).toHaveCount(4);
    await conversation();
    await open("位图", 1);
    const image = panel.getByRole("img", { name: "文件图片预览" });
    await expect(image).toBeVisible();
    await expect(image).toHaveJSProperty("naturalWidth", 640);
    await noOverflow();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/editor-file-image-${width}.png`,
    });
    if (width === 1440) {
      // Exercise actual browser decoders, not just signature classification, for every allowed format.
      for (const mime of ["image/jpeg", "image/webp"]) {
        png = Buffer.from(
          await image.evaluate((node: HTMLImageElement, mime) => {
            const canvas = document.createElement("canvas");
            canvas.width = node.naturalWidth;
            canvas.height = node.naturalHeight;
            canvas.getContext("2d")!.drawImage(node, 0, 0);
            return canvas.toDataURL(mime).split(",")[1];
          }, mime),
          "base64",
        );
        await panel.getByRole("button", { name: "重新读取" }).click();
        await expect(image).toHaveAttribute(
          "src",
          new RegExp(`^data:${mime};base64,`),
        );
        await expect(image).toHaveJSProperty("naturalWidth", 640);
      }
      png = Buffer.from(
        "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7",
        "base64",
      );
      await panel.getByRole("button", { name: "重新读取" }).click();
      await expect(image).toHaveAttribute("src", /^data:image\/gif;base64,/);
      await expect(image).toHaveJSProperty("naturalWidth", 1);
      png = Buffer.alloc(0);
      await panel.getByRole("button", { name: "重新读取" }).click();
      await expect(panel).toContainText("空文件");
    }
    await conversation();
    await open("二进制", 2);
    await expect(panel).toContainText("此二进制格式不支持预览");
    await expect(
      panel.getByRole("link", { name: "下载原文件" }),
    ).toHaveAttribute("href", paths[2]);
    await expect(
      panel.getByRole("link", { name: "下载原文件" }),
    ).toHaveAttribute("download", names[2]);
    await noOverflow();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/editor-file-binary-${width}.png`,
    });
    await conversation();
    await open("伪装图片", 3);
    await expect(panel).toContainText("此二进制格式不支持预览");
    await expect(panel.locator("img")).toHaveCount(0);
    await conversation();
    await open("离线", 4);
    await expect(panel.getByRole("alert")).toContainText("Worker 离线");
    await expect(panel.getByRole("link", { name: "下载原文件" })).toHaveCount(
      0,
    );
    await noOverflow();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/editor-file-error-${width}.png`,
    });
    offline = false;
    await panel.getByRole("button", { name: "重试读取" }).click();
    await expect(page.getByLabel("文件源码", { exact: true })).toBeVisible();
    await conversation();
    await open("超限", 5);
    await expect(panel.getByRole("alert")).toContainText("512 KiB");
    await expect(panel.getByRole("link", { name: "下载原文件" })).toHaveCount(
      0,
    );
    await conversation();
    await open("登录", 6);
    await expect(panel.getByRole("alert")).toContainText("登录已失效");
    await expect(
      panel.getByRole("link", { name: "重新登录 / 刷新页面" }),
    ).toBeVisible();
    await noOverflow();
    const readCount = reads.length;
    await page.reload();
    await expect(
      page.getByRole("tab", { name: "会话", exact: true }),
    ).toHaveAttribute("aria-selected", "true");
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    expect(
      reads
        .slice(readCount)
        .every((path) => path === paths[1] || path === paths[3]),
    ).toBe(true);
    expect(page.context().pages()).toHaveLength(1);
    expect(errors).toEqual([]);
  });
}

for (const width of [1440, 390]) {
  test(`worker file source keeps original line numbers and copy text at ${width}px`, async ({
    page,
    context,
  }) => {
    // CRLF, empty lines and wrapped source must not shift numbering across the line budget.
    await page.setViewportSize({ width, height: 900 });
    await context.grantPermissions(["clipboard-read", "clipboard-write"]);
    const id = "d".repeat(32);
    const body = `[查看代码](/api/files/${id}#name=example.ts)`;
    const example = [
      'const message = "带行号的只读代码预览";',
      "",
      '\tconst description = "长行自动换行，仍然只显示一个原文件行号。";',
      "function isShort(text: string) {",
      "  return text.length < 80 && /预览/.test(text);",
      "}",
    ];
    const lines = Array.from(
      { length: 235 },
      (_, i) => example[i] ?? `// 原文件第 ${i + 1} 行`,
    );
    const source = lines.join("\r\n") + "\r\n";
    const first = lines.slice(0, 200).join("\r\n") + "\r\n";
    let content = source;
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({
        json: activityPage(
          [
            {
              ...activity,
              source: "worker",
              kind: "message",
              body,
              body_length: body.length,
              previous_version: null,
            },
          ],
          0,
          1,
        ),
      }),
    );
    await page.route(`**/api/files/${id}`, (route) =>
      route.fulfill({ body: content }),
    );
    await page.goto("/console/#flow/42/conversation");
    await page.getByRole("link", { name: "查看代码" }).click();
    const preview = page.getByLabel("文件源码", { exact: true });
    const numbers = preview.locator("[data-line-number]");
    await expect(numbers).toHaveCount(200);
    await expect(numbers.first()).toHaveAttribute("data-line-number", "1");
    await expect(numbers.last()).toHaveAttribute("data-line-number", "200");
    expect(await preview.textContent()).toBe(first);
    await expect(preview.locator(".syntax-keyword").first()).toHaveText(
      "const",
    );
    await expect(preview.locator(".syntax-string").first()).toHaveText(
      '"带行号的只读代码预览"',
    );
    await expect(preview.getByText("isShort", { exact: true })).toHaveCSS(
      "color",
      "rgb(102, 57, 186)",
    );
    expect(
      await numbers
        .first()
        .evaluate((node) => getComputedStyle(node, "::before").content),
    ).toBe('"1"');
    await preview.evaluate((node) => {
      const range = document.createRange();
      range.selectNodeContents(node);
      const selection = window.getSelection()!;
      selection.removeAllRanges();
      selection.addRange(range);
    });
    await page.keyboard.press("ControlOrMeta+c");
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(
      first,
    );
    await page.evaluate(() => window.getSelection()?.removeAllRanges());
    await page.screenshot({
      path: `../../../.amp/in/artifacts/numbered-file-code-${width}.png`,
    });
    await expect(
      page.getByRole("button", { name: /^(上一段|下一段)$/ }),
    ).toHaveCount(0);
    const fileRoot = page
      .locator("[data-scroll-root]")
      .filter({ has: preview });
    await fileRoot.evaluate((node) => (node.scrollTop = node.scrollHeight));
    await expect(numbers).toHaveCount(235);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "235");
    expect(await preview.textContent()).toBe(source);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    expect(
      await fileRoot.evaluate((node) => node.scrollWidth <= node.clientWidth),
    ).toBe(true);
    await numbers.last().scrollIntoViewIfNeeded();
    await page.screenshot({
      path: `../../../.amp/in/artifacts/numbered-file-next-${width}.png`,
    });
    await fileRoot.evaluate((node) => (node.scrollTop = 0));
    await expect(numbers.first()).toBeInViewport();
    content = "";
    await page.getByRole("button", { name: "重新读取", exact: true }).click();
    await expect(page.getByText("空文件", { exact: true })).toBeVisible();
    await expect(numbers).toHaveCount(1);
    await expect(numbers.first()).toHaveAttribute("data-line-number", "1");
    expect(await preview.textContent()).toBe("");
  });
}

async function mockEditorLinks(
  page: Page,
  ids: string[],
  names: string[],
  history: ActivityItem[] = [],
) {
  const body = ids
    .map(
      (id, i) =>
        `[打开${i}](/api/files/${id}#name=${encodeURIComponent(names[i])})`,
    )
    .join("\n\n");
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: activityAfter(route.request().url(), [
        ...history,
        {
          ...activity,
          source: "worker",
          kind: "message",
          body,
          body_length: body.length,
          previous_version: null,
        },
      ]),
    }),
  );
}

test("dragging the divider keeps both panes on their top text", async ({
  page,
}) => {
  // Rewrapping inside a single message or source group moves text even when the row stays put.
  const id = "d".repeat(32);
  const body = "正文随栏宽自动换行。".repeat(160);
  await mockEditorLinks(
    page,
    [id],
    ["notes.txt"],
    [
      {
        ...activity,
        key: "long",
        body,
        body_length: body.length,
        previous_version: null,
      },
    ],
  );
  await page.route("**/api/files/*", (route) =>
    route.fulfill({ body: body + "\nmore".repeat(50) }),
  );
  await page.setViewportSize({ width: 1600, height: 800 });
  await page.goto("/console/#flow/42/conversation");
  await page.getByRole("link", { name: "打开0" }).click();
  // Align the middle of each wrapped text node so the divider hits the gap above a glyph.
  const markers = await Promise.all(
    [".detail-body", ".file-pane"].map((selector) =>
      page
        .locator(selector)
        .getByText(body, { exact: true })
        .evaluateHandle((node) => {
          const root = node.closest<HTMLElement>("[data-scroll-root]")!;
          const rect = root.getBoundingClientRect();
          const top =
            root.querySelector(".file-toolbar")?.getBoundingClientRect()
              .bottom ?? rect.top;
          const range = document.createRange();
          range.setStart(node.firstChild!, 800);
          range.collapse(true);
          root.scrollTop += range.getBoundingClientRect().top - top - 12;
          const caret = document.caretPositionFromPoint(
            rect.left + rect.width / 4,
            top + 10,
          )!;
          if (!node.contains(caret.offsetNode))
            throw new Error("Expected a character inside the wrapped text");
          range.setStart(caret.offsetNode, caret.offset);
          range.collapse(true);
          return range;
        }),
    ),
  );
  const positions = () =>
    Promise.all(
      markers.map((marker) =>
        marker.evaluate((range) => range.getBoundingClientRect().top),
      ),
    );
  const before = await positions();
  const divider = page.locator(".pane-divider");
  const width = Number(await divider.getAttribute("aria-valuenow"));
  const box = (await divider.boundingBox())!;
  await page.mouse.move(box.x + 4, box.y + 50);
  await page.mouse.down();
  for (const dx of [100, -100, 0]) {
    await page.mouse.move(box.x + 4 + dx, box.y + 50, { steps: 5 });
    await expect(divider).toHaveAttribute("aria-valuenow", String(width + dx));
    const after = await positions();
    for (const [i, y] of after.entries())
      expect(Math.abs(y - before[i])).toBeLessThan(2);
  }
  // Deliver a burst just before native capture loss, with no frame between moves and release.
  await divider.evaluate((node: HTMLElement) => {
    node.addEventListener(
      "pointerup",
      (event) => {
        for (const dx of [20, 40]) {
          node.dispatchEvent(
            new PointerEvent("pointermove", {
              bubbles: true,
              pointerId: event.pointerId,
              clientX: event.clientX + dx,
            }),
          );
        }
      },
      { once: true },
    );
  });
  await page.mouse.up();
  await expect(divider).toHaveAttribute("aria-valuenow", String(width + 40));
  for (const [i, y] of (await positions()).entries())
    expect(Math.abs(y - before[i])).toBeLessThan(2);
});

test("drag a file tab into any visible detail column", async ({ page }) => {
  const ids = ["a".repeat(32), "b".repeat(32), "c".repeat(32)];
  const names = ["view.ts", "colors.css", "notes.md"];
  const contents = [
    "export const view = 'detail';",
    ".tab { color: navy; }",
    "# 阅读笔记\n\n拖动文件页签后，正文跟随页签显示。",
  ];
  const history = Array.from({ length: 12 }, (_, i) => ({
    ...activity,
    key: `earlier-${i}`,
    body: `先前的会话记录 ${i}`,
    previous_version: null,
  }));
  await mockEditorLinks(page, ids, names, history);
  const reads: string[] = [];
  await page.route("**/api/files/*", (route) => {
    const id = route.request().url().slice(-32);
    reads.push(id);
    return route.fulfill({ body: contents[ids.indexOf(id)] });
  });
  await page.setViewportSize({ width: 1900, height: 800 });
  await page.goto("/console/#flow/42/conversation");
  const tab = (name: string) => page.getByRole("tab", { name, exact: true });
  const link = (i: number) =>
    page.getByRole("link", { name: `打开${i}`, exact: true });
  const panels = page.getByRole("tabpanel");
  const primary = page.getByRole("tablist", { name: "Flow 详情" });
  const tabsIn = (column: number) =>
    page.getByRole("tablist", { name: `文件栏 ${column}` }).getByRole("tab");
  const jobs = tab("执行记录");
  const a = tab(names[2]);
  const startDrag = async (from: Locator, to: Locator, after: boolean) => {
    await from.locator("svg").hover();
    await page.mouse.down();
    const box = (await to.boundingBox())!;
    await page.mouse.move(
      box.x + (after ? box.width - 1 : 1),
      box.y + box.height / 2,
      { steps: 6 },
    );
  };
  const screenshot = (name: string) =>
    page
      .locator("main.detail")
      .screenshot({ path: `../../../.amp/in/artifacts/tab-merge-${name}.png` });
  await scrollToSnapshotEnd(page);
  await link(2).click();
  await expect(panels.last()).toContainText("# 阅读笔记");
  await expect(
    page.getByText("先前的会话记录 0", { exact: true }),
  ).not.toBeInViewport();
  const initialReads = [...reads];
  await startDrag(a, jobs, true);
  await screenshot("insertion");
  await page.mouse.up();
  await expect(primary.getByRole("tab")).toHaveText([
    "概览",
    "会话",
    "执行记录",
    names[2],
  ]);
  await expect(a).toBeFocused();
  await expect(panels).toHaveCount(1);
  await expect(panels).toContainText("# 阅读笔记");
  expect((await panels.boundingBox())!.width).toBeCloseTo(
    (await page.locator("main.detail").boundingBox())!.width,
    0,
  );
  await screenshot("full");
  await tab("会话").click();
  await expect(link(2)).toBeInViewport();
  await a.click();
  await expect(panels).toContainText("# 阅读笔记");
  expect(reads).toEqual(initialReads);
  await a.press("Delete");

  // The right strip has two tabs. Closing that column or replacing the middle
  // file instead of inserting would both lose a visible document.
  for (const i of [0, 1, 2]) await link(i).click();
  await expect(tabsIn(2)).toHaveText([names[1], names[2]]);
  await expect(page.getByRole("tabpanel", { name: names[2] })).toContainText(
    "# 阅读笔记",
  );
  const opened = [...reads];
  await startDrag(tab(names[1]), tab(names[0]), false);
  await page.keyboard.press("Escape");
  await page.mouse.up();
  await expect(a).toHaveAttribute("aria-selected", "true");
  await expect(tabsIn(1)).toHaveText([names[0]]);
  await startDrag(a, jobs, true);
  await page.mouse.move(5, 5);
  await page.mouse.up();
  await expect(tabsIn(2)).toHaveText([names[1], names[2]]);
  await startDrag(a, tab(names[0]), true);
  await page.mouse.up();
  await expect(tabsIn(1)).toHaveText([names[0], names[2]]);
  await expect(tabsIn(2)).toHaveText([names[1]]);
  await expect(panels.nth(0)).toContainText("打开2");
  await expect(page.getByRole("tabpanel", { name: names[2] })).toContainText(
    "# 阅读笔记",
  );
  await expect(page.getByRole("tabpanel", { name: names[1] })).toContainText(
    contents[1],
  );
  await screenshot("middle");
  await startDrag(a, jobs, true);
  await page.mouse.up();
  await expect(panels).toHaveCount(3);
  await expect(panels.first()).toContainText("# 阅读笔记");
  await expect(page.getByRole("tabpanel", { name: names[0] })).toContainText(
    contents[0],
  );
  await startDrag(a, tab(names[1]), false);
  await page.mouse.up();
  await expect(tabsIn(2)).toHaveText([names[2], names[1]]);
  await expect(a).toBeFocused();
  await expect(link(2)).toBeInViewport();
  expect(reads).toEqual(opened);
});

for (const width of [1440, 390]) {
  test(`editor file tabs switch, deduplicate and close with keyboard focus at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const ids = ["a".repeat(32), "b".repeat(32), "c".repeat(32)];
    const names = [
      "README.md",
      "README.md",
      "一段很长的文件名称用来验证页签截断与局部滚动的行为.tsx",
    ];
    await mockEditorLinks(page, ids, names);
    const reads: string[] = [];
    const unchanged: string[] = [];
    let version = 1;
    await page.route("**/api/files/*", (route) => {
      const id = route.request().url().slice(-32);
      reads.push(id);
      const revision = id === ids[1] ? version : 1;
      const headers = { ETag: `"${id}:${revision}"` };
      if (route.request().headers()["if-none-match"] === headers.ETag) {
        unchanged.push(id);
        return route.fulfill({ status: 304, headers });
      }
      return route.fulfill({ headers, body: `source ${id} v${revision}` });
    });
    await page.goto("/console/#flow/42/conversation");
    const conversation = page.getByRole("tab", { name: "会话", exact: true });
    if (width === 1440) {
      // A failed refresh keeps the tabs and lets the toolbar retry in place.
      await expect(conversation).toBeVisible();
      await page.route(
        "**/api/flows/42",
        (route) => route.fulfill({ status: 503 }),
        { times: 1 },
      );
      await refreshWorkspace(page);
      await expect(page.getByRole("alert")).toContainText("刷新 Flow 失败");
      await expect(conversation).toBeVisible();
      await refreshWorkspace(page);
      await expect(conversation).toBeVisible();
      // Measure the detail, not the viewport: the task rail takes part of the width.
      const rail = await page
        .locator(".rail")
        .evaluate((node) => node.getBoundingClientRect().width);
      const resize = (detailWidth: number) =>
        page.setViewportSize({ width: detailWidth + rail, height: 900 });
      const link = (i: number) =>
        page.getByRole("link", { name: `打开${i}`, exact: true });
      const source = (i: number) =>
        page.getByText(`source ${ids[i]} v1`, { exact: true });
      await resize(960);
      await link(0).press("Enter");
      await expect(source(0)).toBeInViewport();
      await expect(link(0)).toBeInViewport();
      // Opening a preview narrows the conversation tab; its jump button must stay inside it.
      const jump = page.getByRole("button", { name: "跳到最新回复" });
      await expect(jump).toBeInViewport({ ratio: 1 });
      const bounds = await jump.boundingBox();
      const preview = await page
        .getByRole("tabpanel", { name: names[0] })
        .boundingBox();
      expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(preview!.x);
      await page.screenshot({
        path: "../../../.amp/in/artifacts/side-preview-two.png",
      });
      // Dragging the seam in the tab strip moves both the tabs and their panels.
      await resize(1200);
      const divider = page.getByRole("separator", { name: "调整第 1 栏宽度" });
      await expect(divider).toHaveAttribute("aria-valuenow", "600");
      const leftPane = (await page.locator(".primary-pane").boundingBox())!;
      const boundary = leftPane.x + leftPane.width;
      await page.mouse.move(boundary, leftPane.y - 6);
      await page.mouse.down();
      await page.mouse.move(boundary + 70, leftPane.y - 6);
      await page.mouse.up();
      await expect(page.locator(".primary-pane")).toHaveCSS("width", "670px");
      await expect(page.locator('[data-file-column="0"]')).toHaveCSS(
        "width",
        "670px",
      );
      await divider.press("ArrowLeft");
      await expect(divider).toHaveAttribute("aria-valuenow", "654");
      await resize(1440);
      await link(1).click();
      await expect(conversation).toHaveAttribute("aria-selected", "true");
      await expect(page).toHaveURL(/#flow\/42\/conversation$/);
      const bodies = [link(0), source(0), source(1)];
      for (const body of bodies) await expect(body).toBeInViewport();
      const boxes = await Promise.all(bodies.map((body) => body.boundingBox()));
      expect(boxes[1]!.x).toBeGreaterThan(boxes[0]!.x + boxes[0]!.width);
      expect(boxes[2]!.x).toBeGreaterThan(boxes[1]!.x + boxes[1]!.width);
      await page.screenshot({
        path: "../../../.amp/in/artifacts/side-preview-three.png",
      });
      await link(2).click();
      await expect(source(0)).toBeInViewport();
      await expect(source(1)).toHaveCount(0);
      await expect(source(2)).toBeInViewport();
      const openedReads = [...reads];
      await link(0).click();
      await expect(
        page.getByRole("tab", { name: "README.md aaaaaa" }),
      ).toBeFocused();
      await resize(960);
      await link(1).click();
      await expect(source(0)).toHaveCount(0);
      await expect(source(1)).toBeInViewport();
      await expect(link(0)).toBeInViewport();
      await page
        .getByRole("tab", { name: "README.md bbbbbb" })
        .press("ArrowLeft");
      await expect(source(0)).toBeInViewport();
      await resize(959);
      await expect(source(0)).toHaveCount(0);
      await expect(link(0)).toBeInViewport();
      await page.screenshot({
        path: "../../../.amp/in/artifacts/side-preview-recovered-959.png",
      });
      await resize(1440);
      await expect(page.getByRole("tabpanel")).toHaveCount(1);
      await link(2).click();
      await page.getByRole("tab", { name: names[2] }).press("Delete");
      await expect(
        page.getByRole("tab", { name: "README.md bbbbbb" }),
      ).toBeFocused();
      await expect(source(1)).toBeInViewport();
      expect(reads).toEqual(openedReads);
      await resize(959);
      // Continue with the existing single-pane keyboard and history checks.
    }
    const panel = page.getByRole("tabpanel");
    for (let i = 0; i < ids.length; i++) {
      await conversation.click();
      await page.getByRole("link", { name: `打开${i}`, exact: true }).click();
      await expect(panel).toContainText(`source ${ids[i]}`);
    }
    await expect(page.getByRole("tab")).toHaveCount(6);
    await expect(
      page.getByRole("tab", { name: names[2], exact: true }),
    ).toHaveAttribute("title", names[2]);
    await expect(
      page.getByRole("button", { name: `关闭 ${names[2]}`, exact: true }),
    ).toBeInViewport({ ratio: 1 });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await page.screenshot({
      path: `../../../.amp/in/artifacts/editor-file-tabs-${width}.png`,
    });
    // Open tabs keep the version already read, even if the Worker file changes.
    const initialReads = [...reads];
    version++;
    await conversation.click();
    await page.getByRole("link", { name: "打开0", exact: true }).click();
    await expect(page.getByRole("tab")).toHaveCount(6);
    const first = page.getByRole("tab", {
      name: "README.md aaaaaa",
      exact: true,
    });
    const second = page.getByRole("tab", {
      name: "README.md bbbbbb",
      exact: true,
    });
    await expect(first).toBeFocused();
    await first.press("ArrowRight");
    await expect(second).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]} v1`);
    expect(reads).toEqual(initialReads);
    await panel.getByRole("button", { name: "重新读取" }).click();
    await expect(panel).toContainText(`source ${ids[1]} v2`);
    await page.goBack();
    await expect(first).toHaveAttribute("aria-selected", "true");
    await page.goForward();
    await expect(second).toHaveAttribute("aria-selected", "true");
    // Closing the first file selects its right neighbour without reopening a duplicate.
    await first.click();
    await first.press("Delete");
    await expect(
      page.getByRole("tab", { name: "README.md", exact: true }),
    ).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]} v2`);
    expect(reads).toEqual([...initialReads, ids[1]]);
    await conversation.click();
    await page.getByRole("link", { name: "打开0", exact: true }).click();
    // Closing discarded the tab, but a 304 can still restore its decoded preview.
    await expect(panel).toContainText(`source ${ids[0]} v1`);
    expect(unchanged).toContain(ids[0]);
    await expect(page.getByRole("tab")).toHaveCount(6);
    await second.click();
    // Closing an inactive file must not switch the current document.
    await page
      .getByRole("button", { name: `关闭 ${names[2]}`, exact: true })
      .click();
    await expect(second).toHaveAttribute("aria-selected", "true");
    // The last file has no right neighbour, so closing it selects the file on its left.
    await first.click();
    await expect(first).toHaveAttribute("aria-selected", "true");
    await first.press("Delete");
    const remaining = page.getByRole("tab", { name: "README.md", exact: true });
    await expect(remaining).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]}`);
    await page
      .getByRole("button", { name: "关闭 README.md", exact: true })
      .click();
    await expect(conversation).toBeFocused();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(page.getByRole("tab")).toHaveCount(3);
    await page.goBack();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    expect(page.context().pages()).toHaveLength(1);
  });
}

for (const [extension, content] of [
  [
    "HTML",
    '<h1>Report</h1><script>document.title="executed"</script><img src="/external.png">',
  ],
  [
    "svg",
    '<svg xmlns="http://www.w3.org/2000/svg" width="20" height="10" onload="alert(1)"><rect width="20" height="10"/></svg>',
  ],
  [
    "markdown",
    '# Report\n\n~~old~~ ![remote](/external.png) <img src="/external.png">\n\n```js\nconst x = 1;\n```\n\n| Name |\n| --- |\n| x |',
  ],
]) {
  test(`worker file preview renders static ${extension} and preserves source`, async ({
    page,
  }) => {
    // Worker-authored files must not initiate requests using the console session.
    const requests: string[] = [];
    // CSP-blocked loads can emit request events but never reach routing.
    await page.route("**/external.png", (route) => {
      requests.push(route.request().url());
      return route.abort();
    });
    const id = "d".repeat(32);
    const body = `[查看代码](/api/files/${id}#name=example.${extension})`;
    await page.route("**/api/flows/42/activity?**", (route) =>
      route.fulfill({
        json: activityPage(
          [
            {
              ...activity,
              source: "worker",
              kind: "message",
              body,
              body_length: body.length,
              previous_version: null,
            },
          ],
          0,
          1,
        ),
      }),
    );
    await page.route(`**/api/files/${id}`, (route) =>
      route.fulfill({ body: content }),
    );
    await page.goto("/console/#flow/42/conversation");
    await page.getByRole("link", { name: "查看代码" }).click();

    const viewer = page.getByRole("region", { name: "文件查看器" });
    await viewer.getByRole("button", { name: "预览", exact: true }).click();
    if (extension === "HTML") {
      const frame = viewer.locator("iframe");
      await expect(frame).toHaveAttribute("sandbox", "");
      await expect(frame.contentFrame().getByRole("heading")).toHaveText(
        "Report",
      );
      await expect(frame.contentFrame().locator("title")).toHaveCount(0);
    } else if (extension === "svg") {
      await expect(
        viewer.getByRole("img", { name: "SVG 预览" }),
      ).toHaveJSProperty("naturalWidth", 20);
    } else {
      // Default Markdown elements lose the conversation toolbar and scrollable table in file previews.
      await expect(
        viewer.getByRole("button", { name: "复制代码" }),
      ).toBeVisible();
      await expect(
        viewer.getByLabel("Markdown 表格").getByRole("cell"),
      ).toHaveText("x");
      await expect(viewer.locator("del")).toHaveText("old");
      await expect(viewer.locator("img")).toHaveCount(0);
    }
    await viewer.getByRole("button", { name: "查看源码" }).click();
    await expect(viewer.getByLabel("文件源码", { exact: true })).toHaveText(
      content,
    );
    expect(requests).toEqual([]);
  });
}

test("pending worker file reads survive switching tabs and cancel on close", async ({
  page,
}) => {
  const ids = ["a".repeat(32), "b".repeat(32)];
  const body = ids
    .map((id, i) => `[文件${i}](/api/files/${id}#name=file-${i})`)
    .join("\n\n");
  await page.route("**/api/flows/42/activity?**", (route) =>
    route.fulfill({
      json: activityPage(
        [
          {
            ...activity,
            source: "worker",
            kind: "message",
            body,
            body_length: body.length,
            previous_version: null,
          },
        ],
        0,
        1,
      ),
    }),
  );
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let rereading = false;
  let pending = 0;
  let completed = 0;
  await page.route(`**/api/files/${ids[0]}`, async (route) => {
    if (!rereading) return route.fulfill({ body: "original response" });
    pending++;
    await gate;
    try {
      await route.fulfill({ body: "stale response" });
    } catch (error) {
      if (!route.request().failure()) throw error;
    } finally {
      completed++;
    }
  });
  await page.route(`**/api/files/${ids[1]}`, (route) =>
    route.fulfill({ body: "current response" }),
  );
  await page.goto("/console/#flow/42/conversation");
  await page.getByRole("link", { name: "文件0", exact: true }).click();
  const viewer = page.getByRole("region", { name: "文件查看器" });
  await expect(viewer).toContainText("original response");
  rereading = true;
  const started = page.waitForRequest(`**/api/files/${ids[0]}`);
  await viewer.getByRole("button", { name: "重新读取" }).click();
  const request = await started;
  await expect(viewer.getByRole("status")).toContainText("正在读取文件");
  await page.getByRole("tab", { name: "会话", exact: true }).click();
  await page.getByRole("link", { name: "文件1", exact: true }).click();
  await expect(page.getByLabel("文件源码", { exact: true })).toHaveText(
    "current response",
  );
  await page.getByRole("tab", { name: "file-0", exact: true }).click();
  await expect(viewer.getByRole("status")).toContainText("正在读取文件");
  expect(request.failure()).toBeNull();
  await page.getByRole("button", { name: "关闭 file-0" }).click();
  await expect.poll(() => request.failure()?.errorText).toBeTruthy();
  release();
  await expect.poll(() => completed).toBe(pending);
  expect(pending).toBe(1);
  await expect(page.getByLabel("文件源码", { exact: true })).toHaveText(
    "current response",
  );
  expect(page.context().pages()).toHaveLength(1);
});

async function createSidebarFlow(page: Page) {
  await page.route("**/api/flow-targets**", (route) =>
    route.fulfill({
      json: {
        items: [{ repo: flow.repo, installation_id: 7 }],
        next_cursor: null,
        has_more: false,
      },
    }),
  );
  await page.getByRole("button", { name: "新建 Flow", exact: true }).click();
  const dialog = page.getByRole("dialog");
  await dialog
    .getByLabel("Project（代码仓库）")
    .selectOption({ label: flow.repo });
  await dialog.getByLabel("任务内容", { exact: true }).fill("创建任务");
  await dialog.getByRole("button", { name: "创建 ⌘↵" }).click();
  await expect(page).toHaveURL(/#flow\/91\/conversation$/);
}

for (const pageFirst of [false, true]) {
  test(`creation preserves the live sidebar when pagination finishes ${pageFirst ? "before an ID-only" : "after a full"} response`, async ({
    page,
  }) => {
    // A worker can pick up the Flow before POST returns, while an older page is still loading.
    await page.setViewportSize({ width: 1440, height: 330 });
    const created = { ...blockedFlow, id: 91, title: "新增任务" };
    const cursors: (string | null)[] = [];
    let streams = 0;
    let detailReads = 0;
    await page.addInitScript(() => {
      window.EventSource = class extends EventSource {
        constructor(url: string | URL) {
          super(url);
          window.addEventListener("transition", (event) => {
            this.dispatchEvent(
              new MessageEvent("flow.status.v1", {
                data: JSON.stringify((event as CustomEvent).detail),
              }),
            );
          });
        }
      };
    });
    await page.route("**/api/flow-events", (route) => {
      streams++;
      return route.fulfill({
        contentType: "text/event-stream",
        body: "retry: 60000\nevent: ready\ndata: {}\n\n",
      });
    });
    let finishPage!: () => void;
    const delayedPage = new Promise<void>((resolve) => (finishPage = resolve));
    await page.route("**/api/flows?**", async (route) => {
      const cursor = new URL(route.request().url()).searchParams.get("cursor");
      cursors.push(cursor);
      if (cursor === "second") await delayedPage;
      const next =
        cursor === null ? "second" : cursor === "second" ? "third" : null;
      return route.fulfill({
        json: {
          items:
            cursor === null
              ? [flow]
              : cursor === "second"
                ? [
                    {
                      ...flow,
                      id: 91,
                      state_version: pageFirst ? 1 : created.state_version,
                    },
                    { ...flow, id: 41, title: "第二页" },
                  ]
                : [{ ...flow, id: 40, title: "第三页" }],
          counts: { queued: 0, running: 3, review: 0, blocked: 0, archived: 0 },
          next_cursor: next,
          has_more: !!next,
        },
      });
    });
    let finishDetail!: () => void;
    const delayedDetail = new Promise<void>(
      (resolve) => (finishDetail = resolve),
    );
    await page.route("**/api/flows/91", async (route) => {
      detailReads++;
      await delayedDetail;
      return route.fulfill({ json: created });
    });
    const transition = (lifecycle: "running" | "review", updated_at: string) =>
      page.evaluate(
        (detail) =>
          window.dispatchEvent(new CustomEvent("transition", { detail })),
        {
          flow_id: 91,
          payload: {
            status: {
              current_attempt_id: flow.current_attempt_id,
              updated_at,
              lifecycle,
              archive_reason: null,
            },
          },
        },
      );
    await page.route(/\/api\/flows$/, async (route) => {
      await transition("running", "2026-10-17T12:01:00Z");
      if (pageFirst) {
        finishPage();
        await expect(running.getByText("第二页")).toBeAttached();
        finishDetail();
      }
      return route.fulfill({
        status: 201,
        json: pageFirst ? { id: created.id } : created,
      });
    });
    await page.goto("/#flow/42/overview");
    const running = page.locator(".rail-group.phase-running");
    const more = running.getByRole("button", { name: "更多进行中任务" });
    await more.click();
    await expect.poll(() => cursors).toEqual([null, "second"]);
    const rail = page.locator(".rail-scroll");
    await rail.evaluate((node) => (node.scrollTop = 20));
    await expect(rail).toHaveJSProperty("scrollTop", 20);
    const before = streams;
    await createSidebarFlow(page);
    await expect(page.locator(".status-line .badge")).toHaveClass(
      /phase-running/,
    );
    await expect(running.locator(".flow-tab.active")).toHaveText("新增任务");
    await expect(running.locator(".count")).toHaveText("4");
    await expect(rail).toHaveJSProperty("scrollTop", 20);
    await transition("review", "2026-10-17T12:02:00Z");
    finishPage();
    finishDetail();
    await expect(running.getByText("第二页")).toBeVisible();
    await more.click();
    await expect(running.getByText("第三页")).toBeVisible();
    await expect(running.locator(".flow-tab")).toHaveCount(3);
    await expect(running.locator(".count")).toHaveText("3");
    await expect(page.locator(".rail-group.phase-review .flow-tab")).toHaveText(
      "新增任务",
    );
    await expect(page.locator(".rail-inbox .count")).toHaveText("1");
    expect(cursors).toEqual([null, "second", "third"]);
    expect(streams).toBe(before);
    expect(detailReads).toBe(1);
  });
}

for (const incomplete of [
  { title: { text: "invalid" } },
  { action: undefined },
]) {
  test(`creation recovers a malformed ${Object.keys(incomplete)[0]} after leaving the detail`, async ({
    page,
  }) => {
    // The old cursor excludes 91. Only the in-flight detail read can supply its card.
    const created = { ...blockedFlow, id: 91, title: "补全的任务" };
    let finish!: () => void;
    const delayed = new Promise<void>((resolve) => (finish = resolve));
    let reads = 0;
    await page.route(/\/api\/flows$/, (route) =>
      route.fulfill({ status: 201, json: { ...created, ...incomplete } }),
    );
    await page.route("**/api/flows/91", async (route) => {
      reads++;
      await delayed;
      return route.fulfill({ json: created });
    });
    await page.goto("/#flow/42/overview");
    const original = page.locator(".rail-group.phase-running .flow-tab");
    await expect(original).toBeVisible();
    await createSidebarFlow(page);
    await expect.poll(() => reads).toBe(1);
    const inbox = page.locator(".rail-inbox");
    await expect(inbox.locator(".count")).toHaveText("0");
    await original.click();
    await expect(page).toHaveURL(/#flow\/42\//);
    await expect(original).toHaveAttribute("aria-current", "page");
    finish();
    await expect(inbox.locator(".flow-tab-title")).toHaveText(created.title);
    await expect(inbox.locator(".count")).toHaveText("1");
    expect(reads).toBe(1);
  });
}

test("creation is counted once when an overlapping first page already includes it in totals", async ({
  page,
}) => {
  // An initial snapshot can finish during POST with 50 newer matching IDs ahead of this Flow.
  const created = { ...blockedFlow, id: 91, title: "首屏以外" };
  const cursors: (string | null)[] = [];
  let finish!: () => void;
  const delayed = new Promise<void>((resolve) => (finish = resolve));
  await page.route("**/api/flows?**", async (route) => {
    const cursor = new URL(route.request().url()).searchParams.get("cursor");
    cursors.push(cursor);
    if (!cursor) await delayed;
    return route.fulfill({
      json: {
        items: cursor
          ? [created]
          : Array.from({ length: 50 }, (_, i) => ({ ...flow, id: 141 - i })),
        counts: { running: 50, queued: 0, review: 0, blocked: 1, archived: 0 },
        next_cursor: cursor ? null : "below-92",
        has_more: !cursor,
      },
    });
  });
  await page.route("**/api/flows/91", (route) =>
    route.fulfill({ json: created }),
  );
  await page.route(/\/api\/flows$/, async (route) => {
    finish();
    await expect(page.locator(".rail-inbox .count")).toHaveText("1");
    return route.fulfill({ status: 201, json: created });
  });
  await page.goto("/#flow/42/overview");
  await expect.poll(() => cursors).toEqual([null]);
  await createSidebarFlow(page);
  const inbox = page.locator(".rail-inbox");
  await expect(inbox.locator(".flow-tab-title")).toHaveText(created.title);
  await expect(inbox.locator(".count")).toHaveText("1");
  const more = inbox.getByRole("button", { name: "更多受阻任务" });
  await more.click();
  await expect(more).toHaveCount(0);
  await expect(inbox.locator(".flow-tab-title")).toHaveText(created.title);
  await expect(inbox.locator(".count")).toHaveText("1");
  expect(cursors).toEqual([null, "below-92"]);
});
