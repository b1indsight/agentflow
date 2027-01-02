import { expect, type Locator, type Page, type Route } from "@playwright/test";
import type {
  ActivityItem,
  FlowDetail,
  InferenceNotice,
  JobSummary,
  SourceStatus,
} from "../types";
import {
  activity,
  activityItem,
  activityPage,
  activityPageAt,
  archivedFlow,
  atOffset,
  blockedFlow,
  collectPageErrors,
  contentPage,
  countsOf,
  cursorOffset,
  deferred,
  expectEvenIconSpacing,
  expectNoOverflow,
  flow,
  flowItem,
  flowDetail,
  flowsPage,
  generatedActivityPage,
  mockActivity,
  mockActivityPages,
  mockContent,
  mockDefaultApi,
  mockFlows,
  mockJson,
  now,
  openWorkspaceActions,
  pageOf,
  refreshWorkspace,
  sampleReadingFrames,
  scrollToSnapshotEnd,
  shot,
  singleActivityPage,
  stillShot,
  toolCall,
  toolResult,
  workerMsg,
} from "./fixtures";
import { test, within } from "./locators";

/** Adjacent call/result records share an ID even when a page starts mid-pair. */
function toolFields(
  attempt_id: number,
  index: number,
  call_id = `call-${Math.floor(index / 2)}`,
) {
  const result = index % 2 === 1;
  return {
    source: "worker",
    kind: result ? "tool_result" : "tool_call",
    author: result ? "tool" : "assistant",
    title: result ? "tool_result" : "exec",
    metadata: { attempt_id, call_id },
  };
}

/** Force a page boundary inside a message group using the scenario's opaque cursor. */
function mockSplitActivity(
  page: Page,
  items: ActivityItem[],
  split: number,
  cursor: string,
) {
  return mockActivity(page, (url) => {
    if (url.searchParams.get("cursor") === "end")
      return singleActivityPage([], {
        total: items.length,
        next_cursor: "end",
      });
    const later = url.searchParams.has("cursor");
    return singleActivityPage(
      later ? items.slice(split) : items.slice(0, split),
      {
        total: items.length,
        has_more: !later,
        next_cursor: later ? "end" : cursor,
      },
    );
  });
}

async function expectWindowLimit(list: Locator) {
  const rows = list.locator(":scope > [data-window-row]");
  expect(await rows.count()).toBeLessThanOrEqual(60);
}

test.beforeEach(async ({ page }) => {
  await mockDefaultApi(page);
});

test("循环等待随工作区恢复解除", async ({ page }) => {
  let blocked = true;
  await mockJson(page, /\/api\/flows\/42(?:\?.*)?$/, () => ({
    ...flowDetail,
    scheduling_blocked: blocked,
    scheduling_alert: blocked
      ? {
          waiting_seconds: 8,
          slots: [
            {
              worker_id: "W1",
              workspace: "api-1",
              holder: 41,
              target: 42,
              occupied: 2,
              limit: 1,
            },
          ],
        }
      : null,
  }));
  await page.goto("/#flow/42/overview");
  const alert = page.getByRole("alert").filter({ hasText: "循环等待" });
  await expect(alert).toContainText("已等待 8 秒");
  await expect(alert).toContainText("W1 / api-1");
  await expect(alert).toContainText("配额 2/1");
  await expect(alert.getByRole("link")).toHaveAttribute(
    "href",
    "#flow/41/overview",
  );
  blocked = false;
  await refreshWorkspace(page);
  await expect(alert).toHaveCount(0);
});

/** Measure painted paths including strokes, independent of the SVG slot. */
function iconBounds(locator: Locator) {
  return locator.evaluateAll((icons) =>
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
        left,
        right,
        width: right - left,
        height: bottom - top,
        centerY: (top + bottom) / 2,
      };
    }),
  );
}

test("workspace diff shares the PR row and links the repository", async ({
  page,
  ui,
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
  await mockJson(page, "**/api/flows/42/workspace-diff", () => ({
    counts: { added: 0, deleted: 0, modified: 2 },
    patch,
  }));
  await page.goto("/#flow/42/conversation");
  const header = page.locator(".detail-head");
  const badge = within(header).button(/工作区差异/);
  await expect(badge).toHaveText("+2k−1.8k~1.3k");
  await expect(within(header).link(/owner\/agentflow/)).toHaveAttribute(
    "href",
    "https://github.com/owner/agentflow",
  );
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    const pr = (await within(header)
      .link(/PR #87/)
      .boundingBox())!;
    const diff = (await badge.boundingBox())!;
    expect(diff.y + diff.height / 2).toBeGreaterThanOrEqual(pr.y);
    expect(diff.y + diff.height / 2).toBeLessThanOrEqual(pr.y + pr.height);
    await shot(header, `workspace-diff-${width}`);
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
    await shot(
      first.locator("header"),
      `workspace-diff-collapsed-header-${width}`,
    );
    await expect(cards.nth(1).locator(".diff-window")).toBeVisible();
    await toggle.press("Enter");
    await expect(first.locator(".diff-window")).toBeVisible();
    await shot(
      first.locator("header"),
      `workspace-diff-expanded-file-${width}`,
    );
    patch = refreshedPatch;
    await badge.click();
    await expect(cards.nth(1).locator(".diff-code-insert")).toHaveCount(0);
    await expect(ui.tab("分支差异")).toHaveCount(1);
    const longDiff = cards.first();
    await expect(within(longDiff).button(/段差异/)).toHaveCount(0);
    const pane = longDiff.locator("xpath=ancestor::*[@data-scroll-root][1]");
    await expect(within(longDiff).exactText("line 1")).toBeInViewport();
    await shot(page, `workspace-diff-cards-${width}`);
    await pane.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await expect(within(longDiff).exactText("line 2100")).toBeInViewport();
    await expect(cards.nth(1).locator(".diff-code-insert")).toHaveText(
      "edited again",
    );
    await expect(cards.nth(2).getByRole("heading")).toBeInViewport();
    await pane.evaluate((node) => {
      node.scrollTop = 0;
    });
    await expect(within(longDiff).exactText("line 1")).toBeInViewport();
    await expect(cards.nth(1).locator(".diff-window")).toHaveCount(0);
    await ui.button("关闭 分支差异").click();
  }
  // Each completed execution replaces the snapshot served with ordinary Flow detail.
  snapshot = { added: 0, deleted: 0, modified: 0 };
  const indicator = within(header).button(/工作区/);
  await refreshWorkspace(page);
  await expect(indicator).toHaveCount(0);
  await shot(header, "workspace-diff-clean");
  snapshot = { added: 0, deleted: 7, modified: 0 };
  await refreshWorkspace(page);
  await expect(indicator).toHaveText("+0−7~0");
  await shot(header, "workspace-diff-single");
  snapshot = null;
  await refreshWorkspace(page);
  await expect(indicator).toHaveCount(0);
});

test("an open diff refreshes only on confirmed review entry", async ({
  page,
  ui,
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
  await mockJson(page, "**/workspace-diff*", (url) => {
    reads.push(url.search);
    return {
      counts,
      patch: `diff --git a/f.ts b/f.ts\n--- a/f.ts\n+++ b/f.ts\n@@ -0,0 +1 @@\n+${reads.at(-1) ? "previous" : "base"}\n`,
    };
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
  await ui.button(/工作区差异/).click();
  await ui.button("相对 base").click();
  const search = page.getByRole("searchbox", { name: "搜索文件名" });
  await expect(page.locator(".workspace-diff-card .diff-code")).toHaveText(
    "previous",
  );
  await search.fill("f");
  const initialReads = reads.length;
  await update({});
  await update({ phase: "running", lifecycle: "running" });
  await expect(search).toHaveValue("f");
  await expect(ui.button("相对上一提交")).toBeVisible();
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
  ui,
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
  await ui.button(/工作区差异/).click();
  await ui.button("全部折叠").click();
  const cards = page.locator(".workspace-diff-card");
  await expect(cards.locator(".diff-window")).toHaveCount(0);
  const search = page.getByRole("searchbox", { name: "搜索文件名" });
  await search.fill("[");
  await expect(page.getByText("正则表达式无效")).toBeVisible();
  await search.fill("missing");
  await expect(page.getByText("无匹配文件")).toBeVisible();
  await search.fill("^LAT.*\\.ts$");
  await expect(cards).toHaveCount(1);
  await ui.button("全部展开").click();
  const latest = cards.filter({
    has: ui.heading("latest.ts"),
  });
  await expect(latest.locator(".diff-code")).toHaveCount(2);
  await latest.getByRole("checkbox", { name: "未审阅 latest.ts" }).check();
  await search.fill("");
  await expect(cards).toHaveCount(2);
  await expect(
    latest.getByRole("checkbox", { name: "已审阅 latest.ts" }),
  ).toBeChecked();
  await expect(latest.locator(".diff-window")).toHaveCount(0);
  await ui.button("相对 base").click();
  await expect(cards).toHaveCount(1);
  await expect(latest.getByRole("checkbox")).toBeChecked();
  await ui.button("全部展开").click();
  // Expanding the virtual list mounts the diff after the card enters the viewport.
  await expect(latest.locator(".diff-code")).toHaveCount(2);
  // Quoting must append to the latest local edit even when the diff stays mounted.
  await draft.pressSequentially("补充");
  await latest.locator(".diff-code").evaluateAll((cells) => {
    const range = document.createRange();
    range.setStart(cells[0], 0);
    range.setEnd(cells[1], cells[1].childNodes.length);
    document.getSelection()!.removeAllRanges();
    document.getSelection()!.addRange(range);
  });
  await within(latest).button("引用选中代码").click();
  await expect(draft).toBeVisible();
  await expect(draft).toHaveValue(
    "已有草稿补充\n\nlatest.ts (新 L1–新 L2)\n```diff\n+first line\n+second line\n```",
  );
});

test("workspace diff scrolls continuously and mounts only nearby files", async ({
  page,
  ui,
}) => {
  const counts = { added: 100, deleted: 0, modified: 0 };
  await mockFlows(page, () => [
    { ...blockedFlow, ...flow, workspace_diff: counts },
  ]);
  const patch = Array.from({ length: 100 }, (_, i) => {
    // Exactly 60 groups used to mount all 1,920 lines in the shared scroll pane.
    const lines = i === 50 ? 1920 : 1;
    return (
      `diff --git a/f${i}.ts b/f${i}.ts\n--- a/f${i}.ts\n+++ b/f${i}.ts\n@@ -0,0 +1,${lines} @@\n` +
      `+const n = ${i};\n`.repeat(lines)
    );
  }).join("");
  await mockJson(page, "**/api/flows/42/workspace-diff", { counts, patch });
  await page.goto("/#flow/42/conversation");
  await ui.button(/工作区差异/).click();
  const cards = page.locator(".workspace-diff-card");
  const pane = page
    .locator(".workspace-diff-cards")
    .locator("xpath=ancestor::*[@data-scroll-root][1]");
  const file = (index: number) =>
    cards.filter({
      has: ui.exactHeading(`f${index}.ts`),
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
  await expect(file(50).locator(".diff-code").first()).toBeVisible();
  expect(await file(50).locator(".diff-code").count()).toBeLessThan(512);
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
  await ui.button("全部折叠").click();
  await expect
    .poll(() => pane.evaluate((node) => node.scrollHeight))
    .toBeLessThan(8000);
  await ui.button("全部展开").click();
  await expect(file(0).locator(".diff-code-insert")).toBeInViewport();
});

for (const width of [1440, 390]) {
  test(`diff file headers hand off below the toolbar at ${width}px`, async ({
    page,
    ui,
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
    await mockJson(page, "**/api/flows/42/workspace-diff", { counts, patch });
    await page.goto("/#flow/42/conversation");
    await ui.button(/工作区差异/).click();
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
        has: ui.exactHeading(name),
      });
      await expect
        .poll(async () => {
          const bar = (await toolbar.boundingBox())!;
          const file = await header.boundingBox();
          return file && Math.round(file.y - bar.y - bar.height);
        })
        .toBe(0);
      const titleColor = await header
        .locator("h3")
        .evaluate((el) => getComputedStyle(el).color);
      await expect(header.locator("button svg")).toHaveCSS(
        "stroke",
        titleColor,
      );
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

async function freezeSidebar(page: Page) {
  // Freeze the short slide at creation so assertions don't race the compositor.
  await page.locator(".rail-scroll").evaluate((rail) => {
    new MutationObserver(() => {
      for (const animation of rail.getAnimations({ subtree: true }))
        if (animation.id.startsWith("sidebar-")) animation.pause();
    }).observe(rail, { childList: true, subtree: true });
  });
}

for (const width of [1440, 390]) {
  test(`sidebar dice follow the current phase at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current = flowItem({ title: "Build" });
    await mockFlows(page, () => [
      flowItem({
        id: 45,
        title: "Queue",
        phase: "queued",
        lifecycle: "queued",
      }),
      flowItem({ id: 44, title: "Run" }),
      flowItem({
        id: 43,
        title: "Review",
        phase: "review",
        lifecycle: "review",
      }),
      current,
      { ...blockedFlow, id: 41, title: "Blocked" },
      { ...archivedFlow, id: 40, title: "Done" },
    ]);
    await page.goto("/#flow/42/overview");
    await openWorkspaceActions(page);
    const titles = ui.inbox.locator(".flow-tab-title");
    const initial = ["Blocked", "Review", "Run", "Build", "Queue"];
    await expect(page.locator(".rail-group summary")).toHaveText([
      "Inbox5",
      "已归档1",
    ]);
    await expect(titles).toHaveText(initial);
    const selected = ui.inbox.locator('[aria-current="page"]');
    const die = selected.locator(".status-die");
    const faces = die.locator(":scope > span:empty");
    await expect(faces).toHaveCount(6);
    await expect(faces.first()).toHaveCSS(
      "background-color",
      "rgba(0, 0, 0, 0)",
    );
    await expect(faces.first()).toHaveCSS("border-style", "solid");
    const blue = await faces
      .first()
      .evaluate((face) => getComputedStyle(face).borderColor);
    await expect(die).toHaveCSS("animation-duration", "8s");
    await shot(page.locator(".rail"), `sidebar-dice-${width}`);

    async function update(detail: Partial<FlowDetail>) {
      current = {
        ...current,
        ...detail,
        state_version: current.state_version + 1,
      };
      await page.evaluate(() => window.dispatchEvent(new Event("online")));
      await expect(selected).toHaveClass(new RegExp(`phase-${current.phase}`));
    }

    await freezeSidebar(page);
    const start = (await selected.boundingBox())!.y;
    await update({ lifecycle: "finalizing", title: "Finishing" });
    await expect(selected.locator(".flow-tab-title")).toHaveText("Finishing");
    await expect(die).toHaveCSS("animation-name", "spin-die");
    // Re-sorting by ID on arrival would slide the existing blocked task down.
    await update({ phase: "blocked", lifecycle: "blocked", title: "Build" });
    await expect(titles).toHaveText([
      "Blocked",
      "Build",
      "Review",
      "Run",
      "Queue",
    ]);
    await expect(selected).toHaveCSS("opacity", "1");
    await expect(selected).toHaveAccessibleDescription("受阻");
    function slidePath() {
      return selected.evaluate((row) => {
        const [slide] = row.getAnimations();
        slide.currentTime = 0;
        const from = row.getBoundingClientRect().top;
        const sibling = row
          .closest("nav")!
          .querySelector('[data-slide-id="41"]')!;
        const siblingStart = sibling.getBoundingClientRect().top;
        slide.currentTime = 40;
        const early = row.getBoundingClientRect().top;
        for (const animation of row
          .closest("nav")!
          .getAnimations({ subtree: true }))
          if (animation.id.startsWith("sidebar-")) animation.finish();
        return {
          from,
          early,
          to: row.getBoundingClientRect().top,
          siblingShift: sibling.getBoundingClientRect().top - siblingStart,
        };
      });
    }
    const path = await slidePath();
    expect(path.from).toBeCloseTo(start);
    expect(path.to).toBeLessThan(start);
    expect(path.early).toBeLessThan(start);
    expect(start - path.early).toBeLessThan((start - path.to) / 8);
    expect(path.siblingShift).toBe(0);
    await expect(die).toHaveCSS("animation-name", "none");
    await expect(faces.first()).not.toHaveCSS("border-color", blue);
    await shot(page.locator(".rail"), `sidebar-dice-blocked-${width}`);
    await update({ title: "Rebuild" });
    await expect(titles).toHaveText([
      "Blocked",
      "Rebuild",
      "Review",
      "Run",
      "Queue",
    ]);
    await update({ phase: "running", lifecycle: "running", title: "Build" });
    await expect(titles).toHaveText(initial);
    await expect(die).toHaveCSS("animation-name", "spin-die");
    await expect(faces.first()).toHaveCSS("border-color", blue);
    const back = await slidePath();
    expect(back.from).toBeCloseTo(path.to);
    expect(back.to).toBeCloseTo(start);
    await page.emulateMedia({ reducedMotion: "reduce" });
    await expect(die).toHaveCSS("animation-name", "none");
    await update({ phase: "review", lifecycle: "review" });
    expect(await selected.evaluate((row) => row.getAnimations().length)).toBe(
      0,
    );
    await ui.archived.locator("summary").click();
    await expect(ui.railTabs("archived")).toHaveText("Done");
    await page.emulateMedia({ reducedMotion: "no-preference" });
    current = {
      ...archivedFlow,
      title: "Build",
      state_version: current.state_version + 1,
    };
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await expect(page.locator(".rail-group summary")).toHaveText([
      "Inbox4",
      "已归档2",
    ]);
    const archived = ui.archived.locator('[aria-current="page"]');
    await expect(ui.railTabs("archived")).toHaveText(["Done", "Build"]);
    await expect(archived).toHaveText("Build");
    expect(
      await archived.evaluate((row) => row.getAnimations().map((a) => a.id)),
    ).toContain("sidebar-slide");
  });
}

test("sidebar retargets a live slide and preserves the Inbox fade", async ({
  page,
  ui,
}) => {
  // Fast updates can reverse a slide, keep a pending Inbox entry, or hide its destination.
  let current = flowItem();
  const other = flowItem({ id: 41, phase: "review", lifecycle: "review" });
  await mockFlows(page, () => [current, other]);
  await page.goto("/#flow/42/overview");
  await expect(ui.railTabs("running")).toBeVisible();
  await freezeSidebar(page);
  const rail = page.locator(".rail-scroll");
  const inbox = ui.inbox.locator('[aria-current="page"]');
  async function update(phase: FlowDetail["phase"]) {
    current = flowItem({
      phase,
      lifecycle: phase,
      state_version: current.state_version + 1,
    });
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await expect(
      ui.railTabs(phase).and(page.locator('[aria-current="page"]')),
    ).toHaveCount(1);
  }
  function positions(time: number) {
    return rail.evaluate((root, t) => {
      for (const animation of root.getAnimations({ subtree: true }))
        if (animation.id.startsWith("sidebar-")) animation.currentTime = t;
      return ['[data-slide-id="42"]', '[data-slide-id="41"]'].map(
        (selector) => root.querySelector(selector)!.getBoundingClientRect().top,
      );
    }, time);
  }
  const start = await positions(0);
  await update("review");
  expect(await positions(120)).toEqual(start);
  await update("blocked");
  const midway = await positions(120);
  expect(midway[0]).toBeLessThan(start[0]);
  expect(midway[1]).toBeGreaterThan(start[1]);
  await update("running");
  const reversed = await positions(0);
  expect(reversed[0]).toBeCloseTo(midway[0]);
  expect(reversed[1]).toBeCloseTo(midway[1]);
  expect(await positions(320)).toEqual(start);

  await update("archived");
  await update("review");
  await positions(200);
  const opacity = await inbox.evaluate((row) => getComputedStyle(row).opacity);
  expect(Number(opacity)).toBeGreaterThan(0);
  expect(Number(opacity)).toBeLessThan(1);
  await update("blocked");
  await expect(inbox).toHaveCSS("opacity", opacity);
  await update("archived");
  expect(
    await rail.evaluate(
      (root) =>
        root
          .getAnimations({ subtree: true })
          .filter((a) => a.id === "sidebar-fade").length,
    ),
  ).toBe(0);
});

test("sidebar keeps clipped Inbox entries visible and slides pagination controls", async ({
  page,
  ui,
}) => {
  // A blocked task pushes the partially clipped first review fully into view.
  let current = archivedFlow;
  await page.setViewportSize({ width: 1440, height: 600 });
  const reviews = Array.from({ length: 5 }, (_, i) =>
    flowItem({
      phase: "review",
      lifecycle: "review",
      id: 41 - i,
      title: `Review ${i}`,
    }),
  );
  const rows = () => [
    current,
    ...reviews,
    ...Array.from({ length: 5 }, (_, i) => ({ ...archivedFlow, id: 30 - i })),
  ];
  await mockFlows(page, rows);
  await mockJson(page, "**/api/flows?**", () =>
    flowsPage(rows(), {
      counts: { ...flowsPage(rows()).counts, running: 2 },
      next_cursor: "next",
      has_more: true,
    }),
  );
  await page.goto("/#flow/42/overview");
  const rail = page.locator(".rail-scroll");
  await ui.archived.locator("summary").click();
  const existing = rail
    .locator(".rail-inbox .flow-tab")
    .filter({ hasText: "Review 0" });
  const more = ui.exactButton("更多进行中任务");
  await expect(more).toBeVisible();
  await existing.evaluate((row) => {
    const root = row.closest("nav")!;
    root.scrollTop =
      row.getBoundingClientRect().top - root.getBoundingClientRect().top + 8;
  });
  const top = (await more.boundingBox())!.y;
  const scroll = await rail.evaluate((el) => el.scrollTop);
  expect(scroll).toBeGreaterThan(0);
  await freezeSidebar(page);
  current = flowItem({
    phase: "blocked",
    lifecycle: "blocked",
    state_version: current.state_version + 1,
  });
  await page.evaluate(() => window.dispatchEvent(new Event("online")));
  await expect(ui.railTabs("blocked")).toHaveCount(1);
  await expect(existing).toHaveCSS("opacity", "1");
  expect(await rail.evaluate((el) => el.scrollTop)).toBe(scroll);
  expect((await more.boundingBox())!.y).toBeCloseTo(top);
  expect(await more.evaluate((button) => button.getAnimations().length)).toBe(
    1,
  );
});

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
    // An inset on the scroll container used to leave a strip beside selected rows.
    const edge = await rail.evaluate(
      (el) => el.getBoundingClientRect().left + el.clientWidth,
    );
    expect(bounds.x + bounds.width).toBe(edge);
    for (const part of [title, row.locator(".meta")]) {
      const box = (await part.boundingBox())!;
      expect(box.x).toBeGreaterThanOrEqual(bounds.x);
      expect(box.x + box.width).toBeLessThanOrEqual(bounds.x + bounds.width);
      expect(box.y + box.height).toBeLessThanOrEqual(bounds.y + bounds.height);
    }
    await shot(rail, `sidebar-clamp-${layout}`);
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
  ui,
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
  await mockJson(page, "**/api/flows?**", (url) => {
    listReads.push(url.href);
    return flowsPage(flows, { counts: countsOf({ running: flows.length }) });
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
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  const rail = page.getByRole("complementary", { name: "Flow 导航" });
  const target = within(rail).button(other.title);
  await expect(target).toBeVisible();
  await page.waitForLoadState("networkidle");
  listReads.length = 0;
  await target.scrollIntoViewIfNeeded();
  const scrollTop = await rail
    .locator(".rail-scroll")
    .evaluate((x) => x.scrollTop);
  expect(scrollTop).toBeGreaterThan(0);
  await target.click();
  await expect(ui.detail).toContainText("正在读取 Flow…");
  await expect(rail).toBeVisible();
  await expect(target).toBeFocused();
  await expect(target).toHaveClass(/active/);
  expect(await rail.locator(".rail-scroll").evaluate((x) => x.scrollTop)).toBe(
    scrollTop,
  );
  await shot(page, "flow-panel-loading");
  finish();
  await expect(ui.detail).toContainText("详情暂不可用");
  await expect(target).toBeFocused();
  await shot(page, "flow-panel-error");
  await within(rail).button("真实 DTO Flow").click();
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  await page.goBack();
  await expect(ui.detail).toContainText("详情暂不可用");
  await page.goForward();
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  await shot(page, "flow-panel-ready");
  await page.setViewportSize({ width: 390, height: 844 });
  pending = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const menu = ui.button("切换任务");
  const mobileRail = ui.namedDialog("Flow 导航");
  await menu.click();
  await within(mobileRail).button(other.title).click();
  await expect(ui.detail).toContainText("正在读取 Flow…");
  await expect(mobileRail).toHaveCount(0);
  await shot(page, "flow-panel-loading-mobile");
  await menu.click();
  await expect(within(mobileRail).button(other.title)).toHaveClass(/active/);
  await page.keyboard.press("Escape");
  finish();
  await expect(ui.detail).toContainText("详情暂不可用");
  await shot(page, "flow-panel-error-mobile");
  await menu.click();
  await within(mobileRail).button("真实 DTO Flow").click();
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  await shot(page, "flow-panel-ready-mobile");
  expect(listReads).toHaveLength(0);
});

for (const width of [1440, 390]) {
  test(`detail composer appends an Agent task safely at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current: FlowDetail = flowItem({
      pr_number: null,
      pr_url: null,
      reason: "正在编码",
      next_condition: "等待执行结果",
    });
    await mockJson(page, "**/api/flows/42", () => current);
    const requests: {
      instruction: string;
      request_id: string;
      images?: string[];
    }[] = [];
    const messages: ActivityItem[] = [activity];
    await mockActivity(page, (url) =>
      activityPageAt(cursorOffset(url), messages, messages.length + 1),
    );
    const { promise: committed, resolve: finish } = deferred();
    await page.route("**/api/flows/42/agent-tasks", async (route) => {
      expect(route.request().method()).toBe("POST");
      requests.push(route.request().postDataJSON());
      if (requests.length === 1) return route.abort("failed");
      await committed;
      const { instruction, request_id } = requests[1];
      messages.push(
        activityItem({
          key: `agent_task:${request_id}`,
          version: 3,
          source: "agent_task",
          author: "user",
          kind: "message",
          title: "",
          body: instruction,
        }),
      );
      return route.fulfill({ json: current });
    });
    await page.goto("/#flow/42/conversation");
    const composer = ui.form("与 Agent 交流");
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
    const addImage = within(composer).button("添加图片");
    const shortcut = composer.getByText("Ctrl / ⌘ + Enter 发送");
    const hintColor = await shortcut.evaluate(
      (el) => getComputedStyle(el).color,
    );
    await expect(addImage.locator("svg")).toHaveCSS("stroke", hintColor);
    await expect(addImage).toHaveCSS("opacity", "1");
    const picker = (await addImage.boundingBox())!;
    const submit = (await send.boundingBox())!;
    const hint = (await shortcut.boundingBox())!;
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
    await within(composer).button("调整输入框高度").press("ArrowDown");
    expect((await input.boundingBox())!.height).toBeLessThan(expanded.height);
    await input.fill("   ");
    await expect(send).toBeDisabled();
    await input.fill("补充键盘导航\n保留原有行为");
    await ui.exactTab("执行记录").click();
    await expect(composer).toBeHidden();
    await ui.exactTab("会话").click();
    await expect(input).toHaveValue("补充键盘导航\n保留原有行为");
    await expect(ui.exactText("真实活动正文")).toBeVisible();
    await input.dispatchEvent("keydown", {
      key: "Enter",
      ctrlKey: true,
      isComposing: true,
    });
    expect(requests).toHaveLength(0);
    await expect(send).toBeEnabled();
    await expect(send.locator("svg")).toHaveCSS("stroke", hintColor);
    await expect(input).toHaveCSS("border-radius", "0px");
    await shot(composer, `active-flow-input-${width}-default`);
    const before = (await input.boundingBox())!;
    const grip = (await within(composer)
      .button("调整输入框高度")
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
    const expectAttachment = (name: string) =>
      expect(within(composer).img(name)).toHaveJSProperty("naturalWidth", 80);
    await expectAttachment("界面.png");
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
    await within(composer).button("移除 界面.png").click();
    await expectAttachment("拖入.png");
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
    await expectAttachment("截图.png");
    await within(composer).button("移除 拖入.png").click();
    await shot(composer, `image-input-${width}`);
    await input.press("Control+Enter");
    await expect(send).toHaveAccessibleName("重试发送");
    await expect(send).toHaveAttribute("title", /无法确认是否已发送/);
    await expect(composer.getByRole("status")).toHaveCSS("clip", "auto");
    await expect(input).toHaveValue("补充键盘导航\n保留原有行为");
    await shot(composer, `active-flow-input-${width}-error`);
    await send.click();
    await expect(input).toBeDisabled();
    await expect(within(composer).button("正在发送…")).toBeDisabled();
    await expect.poll(() => requests.length).toBe(2);
    expect(requests[0]).toEqual(requests[1]);
    expect(requests[0].images).toEqual([png]);
    expect(requests[0].instruction).toBe("补充键盘导航\n保留原有行为");
    expect(requests[0].request_id).toMatch(/^[0-9a-f-]{36}$/);
    await shot(composer, `active-flow-input-${width}-pending`);
    if (width === 390) await ui.exactTab("执行记录").click();
    const afterSend = page.waitForRequest((req) => {
      const url = new URL(req.url());
      return (
        url.pathname === "/api/flows/42/activity" &&
        url.searchParams.has("since")
      );
    });
    finish();
    if (width === 390) await ui.exactTab("会话").click();
    await expect(send).toHaveAccessibleName("消息已记录");
    await expect(composer.getByRole("img")).toHaveCount(0);
    await expect(input).toHaveValue("");
    await expect(send).toBeDisabled();
    await expect(
      ui.entry(`agent_task:${requests[1].request_id}`),
    ).toContainText("保留原有行为");
    expect(new URL((await afterSend).url()).searchParams.has("refresh")).toBe(
      false,
    );
    await shot(composer, `active-flow-input-${width}-success`);
    await expectNoOverflow(page);
  });

  test(`closing and archived Flows disable input at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    let current: FlowDetail = {
      ...archivedFlow,
      lifecycle: "finalizing",
      phase: "running",
      action: "finalizing",
      archived_at: null,
    };
    await mockJson(page, "**/api/flows/42", () => current);
    const question = "已完成第一步。\n\n待澄清：\n\n- 下一步使用哪个分支？";
    const failure =
      "运行退出码 65。baseline: local branch has unpublished commits";
    const rows = [
      workerMsg("worker:1:0:1", question),
      activityItem({
        key: "workflow_result:3",
        kind: "failure",
        source: "workflow_result",
        author: "Worker",
        title: "任务 #3 失败",
        body: failure,
      }),
    ];
    await mockActivityPages(page, rows);
    let writes = 0;
    await page.route("**/api/flows/42/agent-tasks", (route) => {
      writes++;
      return route.fulfill({ json: current });
    });
    await page.goto("/#flow/42/conversation");
    const composer = ui.form("与 Agent 交流");
    const input = composer.getByRole("textbox");
    await expect(input).toBeDisabled();
    await expect(
      page.getByRole("listitem").filter({ hasText: "下一步使用哪个分支？" }),
    ).toBeVisible();
    await expect(page.getByText(failure)).toBeVisible();
    await expect(composer.locator('button[type="submit"]')).toBeDisabled();
    await shot(composer, `active-flow-input-${width}-finalizing`);
    current = archivedFlow;
    await page.reload();
    await expect(input).toBeDisabled();
    await expect(composer.locator('button[type="submit"]')).toBeDisabled();
    expect(writes).toBe(0);
    await shot(composer, `active-flow-input-${width}-archived`);
  });

  test(`standard tabs keep focus, panels and route history synchronized at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/#flow/42");
    const conversation = ui.exactTab("会话");
    const overview = ui.exactTab("概览");
    const jobs = ui.exactTab("执行记录");
    const panel = ui.tabpanel;
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(panel).toContainText("真实活动正文");
    // Selection frames only three edges, without moving the tab or the content seam.
    const tabBounds = () =>
      ui.tabs.evaluateAll((tabs) =>
        tabs.map((tab) => tab.getBoundingClientRect().toJSON()),
      );
    const tabsBefore = await tabBounds();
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
    expect(await tabBounds()).toEqual(tabsBefore);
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
  ui,
}) => {
  // Retried executions can share kind/attempt; their creation times distinguish them.
  const cases = [
    ["running", "verification_error"],
    ["failed", "execution_error"],
    ["done", null],
    ["queued", "preparation_error"],
  ] as const;
  const jobs: JobSummary[] = cases.map(([state, error_code], i) => ({
    id: 4 - i,
    flow_id: flow.id,
    attempt_id: i < 2 ? 73 : i === 2 ? 72 : 71,
    coding_agent: i < 2 ? "codex" : i === 2 ? "amp" : null,
    attempt: 1,
    kind: "coding",
    state,
    worker_id: state === "queued" ? null : "worker-1",
    created_at: atOffset(-i * 3_600_000),
    started_at: state === "queued" ? null : now,
    updated_at: now,
    finished_at: state === "failed" || state === "done" ? now : null,
    error_code,
  }));
  await mockJson(page, "**/api/flows/42/jobs?**", (url) => {
    const older = url.searchParams.get("cursor");
    return {
      items: older ? jobs.slice(2) : jobs.slice(0, 2),
      next_cursor: older ? null : "older-jobs",
      has_more: !older,
    };
  });
  await page.goto("/#flow/42/jobs");
  const records = page.getByRole("article");
  await expect(records).toHaveCount(2);
  await expect(records.nth(0)).toContainText("running");
  await expect(records.nth(0)).toContainText("worker-1 · verification_error");
  await expect(records.nth(1)).toContainText("worker-1 · execution_error");
  await ui.button("读取更多执行记录").click();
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
  await expect(records.nth(3)).toContainText("无 Worker · preparation_error");
  await expect(records.nth(2)).toContainText("Attempt #72 · 编码 Agent：Amp");
  await expect(records.nth(3)).toContainText("编码 Agent：未记录");
  await expect(ui.button("读取更多执行记录")).toHaveCount(0);
  await records
    .nth(2)
    .evaluate((node) => node.scrollIntoView({ block: "center" }));
  await shot(page, `jobs-timeline-desktop`);
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(records.nth(3)).toBeVisible();
  await records
    .nth(2)
    .evaluate((node) => node.scrollIntoView({ block: "center" }));
  await expectNoOverflow(ui.detailBody);
  await shot(page, `jobs-timeline-mobile`);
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
  next_condition: "批次等待处理已保存的推理结果，同一评审上下文不会自动重试。",
};

test("standalone and workspace ask jobs show claim counts and queued zero", async ({
  page,
  ui,
}) => {
  await mockJson(
    page,
    "**/api/flows/42/jobs?**",
    pageOf(
      ["queued", "running", "failed", "done"].map((state, i) => ({
        id: 10 - i,
        flow_id: 42,
        attempt_id: 73,
        attempt: state === "queued" ? 0 : state === "failed" ? 3 : 1,
        kind: "ask",
        coding_agent: state === "done" ? "codex" : null,
        state,
        worker_id: state === "queued" ? null : "worker-1",
        started_at: null,
        updated_at: now,
        created_at: now,
        finished_at: null,
        error_code: state === "failed" ? "execution_error" : null,
      })),
    ),
  );
  await page.goto("/#flow/42/jobs");
  const jobs = page.locator(".timeline-item");
  await expect(jobs).toHaveCount(4);
  await expect(jobs.locator("strong")).toHaveText([
    "ask · 领取次数 0",
    "ask · 领取次数 1",
    "ask · 领取次数 3",
    "ask · 领取次数 1",
  ]);
  await expect(jobs.locator(".badge")).toHaveText([
    "queued",
    "running",
    "failed",
    "done",
  ]);
  await expect(
    page.getByText("领取后即计次，派发前断线重新领取会再计一次。", {
      exact: false,
    }),
  ).toBeVisible();
  await expectNoOverflow(ui.detailBody);
});

test("inference notices keep claim counts, history and snapshot paging on mobile", async ({
  page,
  ui,
}) => {
  // A reclaimed reservation counts twice even when the model ran only once.
  await page.setViewportSize({ width: 390, height: 900 });
  const errors = collectPageErrors(page);
  const requests: URL[] = [];
  await mockJson(page, "**/api/flows/42/inference-notices?**", (url) => {
    requests.push(url);
    const older = url.searchParams.has("cursor");
    return {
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
              max_attempts: 1,
              stop_reason: "deadline",
            },
      ],
      snapshot: 17,
      next_cursor: older ? null : "older-notices",
      has_more: !older,
    };
  });
  await page.goto("/#flow/42/jobs");
  const notices = ui.exactRegion("推理通知");
  await expect(notices.getByRole("article")).toHaveCount(1);
  await expect(notices).toContainText("领取 2 次 · 执行超时");
  await expect(notices).toContainText("推理请求超时");
  await expect(notices).toContainText("worker-inference-1");
  await expect(notices).toContainText("codex");
  await expect(notices).toContainText(inferenceNotice.next_condition);
  await expect(notices.locator("time").first()).toHaveAttribute(
    "datetime",
    now,
  );
  await expect(within(notices).exactButton("重试")).toHaveCount(0);
  await within(notices).button("读取更多推理通知").click();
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
  await expectNoOverflow(ui.detailBody);
  expect(errors).toEqual([]);
});

test("inference notice read failures preserve jobs and loaded notices, with safe empty and error states", async ({
  page,
  ui,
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
            json: pageOf([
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
            ]),
          },
    ),
  );
  await mockJson(page, "**/api/flows/42/inference-notices?**", (url, route) => {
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
  const notices = ui.exactRegion("推理通知");
  await expect(notices.getByRole("alert")).toContainText("推理通知读取失败");
  await expect(page.locator(".timeline")).toContainText("coding-worker");
  await expect(ui.tabpanel).not.toContainText("TOKEN=secret");
  failNotices = false;
  await within(notices).button("重新读取推理通知").click();
  await expect(notices.getByRole("article")).toHaveCount(1);
  failNotices = true;
  await within(notices).button("读取更多推理通知").click();
  await expect(notices.getByRole("alert")).toBeVisible();
  await expect(notices.getByRole("article")).toHaveCount(1);
  await expect(page.locator(".timeline")).toContainText("coding-worker");
  failNotices = false;
  mixedSnapshot = true;
  await within(notices).button("重新读取推理通知").click();
  await expect(notices.getByRole("alert")).toContainText("快照已变化");
  await expect(notices.getByRole("article")).toHaveCount(1);
  mixedSnapshot = false;
  await within(notices).button("重新读取推理通知").click();
  await expect(notices.getByRole("alert")).toHaveCount(0);
  expect(
    queries.slice(-2).map((url) => Object.fromEntries(url.searchParams)),
  ).toEqual([
    { limit: "20", cursor: "next-notice", snapshot: "17" },
    { limit: "20", cursor: "next-notice", snapshot: "17" },
  ]);
  failJobs = true;
  await refreshWorkspace(page);
  await expect(ui.button(/读取失败：jobs unavailable/)).toBeVisible();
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
  ui,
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
  const { promise: gate, resolve: release } = deferred();
  let requested = false;
  await mockJson(page, "**/api/flows/*/inference-notices?**", async (url) => {
    const old = url.pathname.includes("/42/");
    if (old) {
      requested = true;
      await gate;
    }
    return pageOf(
      [
        {
          ...inferenceNotice,
          next_condition: old ? "旧 Flow 请求" : "新 Flow 请求",
        },
      ],
      { snapshot: 17 },
    );
  });
  await mockJson(
    page,
    "**/api/flows/43",
    flowItem({
      id: 43,
      title: "另一个 Flow",
      reason: "原因",
      next_condition: "条件",
    }),
  );
  await page.goto("/#flow/42/jobs");
  await expect.poll(() => requested).toBe(true);
  await page.evaluate(() => {
    location.hash = "flow/43/jobs";
  });
  await expect(ui.heading("另一个 Flow")).toBeVisible();
  const notices = ui.exactRegion("推理通知");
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
  ui,
}) => {
  // A focused first row must stay at its old location while the viewport displays a distant range.
  const errors = collectPageErrors(page);
  await mockJson(page, "**/api/flows?**", (url) => {
    const phase = url.searchParams.get("phase");
    const start = cursorOffset(url);
    const rows = (phase: string, size: number) =>
      Array.from({ length: size }, (_, i) => ({
        ...flow,
        id: (phase === "running" ? 42 : 200) + start + i,
        lifecycle: phase,
        phase,
        title: `${phase} Flow ${start + i}`,
      }));
    return {
      items: phase
        ? rows(phase, 70 - start)
        : [...rows("queued", 25), ...rows("running", 25)],
      next_cursor: phase ? null : "25",
      has_more: !phase,
      counts: countsOf({ queued: 70, running: 70 }),
    };
  });
  await mockJson(
    page,
    "**/api/flows/111",
    flowItem({
      id: 111,
      title: "running Flow 69",
      reason: "正在验证",
      next_condition: "等待验证完成",
    }),
  );
  await mockJson(page, "**/api/flows/111/jobs?**", (url) => {
    const start = cursorOffset(url);
    return {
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
    };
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
    within(board).button(/running Flow 0 /),
    within(board).button(/running Flow 1 /),
    within(board).button(/running Flow 69 /),
  );
  await board.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await within(board)
    .button(/running Flow 69 /)
    .click();
  const rail = page.locator(".rail-scroll");
  await expect(rail.locator('[data-window-list="侧栏-inbox"]')).toHaveAttribute(
    "data-window-count",
    "140",
  );
  await checkPinnedNavigation(
    rail,
    within(rail).button(/running Flow 0 /),
    within(rail).button(/running Flow 1 /),
    within(rail).button(/queued Flow 69 /),
  );
  await ui.exactTab("执行记录").click();
  await ui.button("读取更多执行记录").click();
  const jobs = page.locator('[data-window-list="执行记录"]');
  await expect(jobs).toHaveAttribute("data-window-count", "90");
  const detail = ui.detailBody;
  await scrollToEnd(detail, ui.exactText("initial #90"));
  await detail.evaluate((node) => {
    node.scrollTop = 0;
  });
  await expect(ui.exactText("initial #1")).toBeInViewport();
  for (const list of await page.locator("[data-window-list]").all())
    await expectWindowLimit(list);
  expect(errors).toEqual([]);
});

for (const width of [1440, 390]) {
  test(`six-state preview keeps finalizing in running and only business archives in archived at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const errors = collectPageErrors(page);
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
    await shot(page, `flow-default-${width}`);
    const search = within(page.locator(".workspace-bar")).combobox(
      "搜索任务与筛选条件",
    );
    await expect(search).toBeVisible();
    const field = page.locator(".workspace-bar .query-field");
    const lens = field.locator(".query-icon");
    const placeholder = await search.evaluate(
      (el) => getComputedStyle(el, "::placeholder").color,
    );
    await expect(lens).toHaveCSS("color", placeholder);
    // A broad local match should fit in three slots even with every phase loaded.
    await search.fill("owner/agentflow");
    await expect(page.getByRole("option")).toHaveCount(3);
    // Different click targets must still leave equal space around the painted icons.
    const [leading, trailing] = await iconBounds(field.locator("svg"));
    const box = (await search.boundingBox())!;
    expect(
      Math.abs(leading.left - box.x - (box.x + box.width - trailing.right)),
    ).toBeLessThanOrEqual(1);
    for (const icon of [leading, trailing]) {
      expect(
        Math.abs(icon.centerY - box.y - box.height / 2),
      ).toBeLessThanOrEqual(1);
    }
    const color = await search.evaluate((el) => getComputedStyle(el).color);
    await expect(lens).toHaveCSS("color", color);
    await expect(field.locator(".query-clear svg")).toHaveCSS("color", color);
    await shot(page, `loaded-flow-search-${width}`);
    await search.fill("没有这个任务");
    await expect(ui.status).toContainText("没有匹配项");
    await search.fill("status:arch");
    await expect(ui.option(/已归档/)).toContainText("status:archived");
    await search.fill("is:need");
    await expect(ui.option(/需你回复/)).toContainText("is:needs-input");
    await search.fill("is:arch");
    const archivedOption = ui.option(/已归档/);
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
    await expect(ui.alert).toContainText(
      "is: 支持 active（活跃）、archived（已归档）或 needs-input（需你回复）。",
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
    await expect(ui.option(/安全收尾.*#46/)).toBeVisible();
    await search.press("ArrowDown");
    await search.press("Enter");
    await expect(page).toHaveURL(/#flow\/46\/conversation$/);
    await ui.tab("概览").click();
    await expect(ui.badge).toHaveText("进行中");
    await expect(ui.taskFacts).toContainText("finalizing / 进行中");
    await expect(ui.heading("正在收尾（finalizing）")).toBeVisible();
    await expect(ui.button(/^(重试|重新开工|归档)$/)).toHaveCount(0);
    await shot(page, `flow-execution-finalizing-${width}`);
    await page.evaluate(() => {
      location.hash = "flow/47/overview";
    });
    await expect(ui.badge).toHaveText("已归档 · 成功");
    const reopen = ui.exactButton("重新开工");
    await reopen.click({ trial: true });
    await expect(ui.exactButton("重试")).toHaveCount(0);
    await expect(ui.taskFacts).toContainText("归档时间");
    await shot(page, `flow-execution-archived-actions-${width}`);
    const archivedAt = ui.exactText("归档时间");
    await archivedAt.scrollIntoViewIfNeeded();
    await expect(archivedAt.locator("+ dd")).toBeInViewport({ ratio: 1 });
    // The fixed composer sits outside the overview scroller. Show the execution
    // start, outcome and branch together, including on a narrow phone.
    await ui.taskFacts.evaluate((el) => el.scrollIntoView({ block: "start" }));
    for (const field of ["开工时间", "归档结果", "本次执行结论", "分支"]) {
      await expect(ui.exactText(field).locator("+ dd")).toBeInViewport({
        ratio: 1,
      });
    }
    await shot(page, `flow-execution-archived-facts-${width}`);
    await reopen.click({ trial: true });
    await expectNoOverflow(page);
    expect(errors).toEqual([]);
  });
}

for (const width of [1440, 390]) {
  test(`Inbox shows the intent of identical finishes at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const reasons = ["needs_input", "waiting_flow", "delivered", null] as const;
    const paused = reasons.map((reason, index) =>
      flowItem({
        id: 42 + index,
        title: `导出方案 ${index + 1}`,
        lifecycle: "review",
        phase: "review",
        action: "awaiting_input",
        finish_reason: reason,
        finish_preview: reason && "采用方案 A？",
        reason: "需你回复",
        next_condition: "请查看本轮问题，在会话中回复以继续",
      }),
    );
    await mockFlows(page, () => paused);
    await page.goto("/#flow/42/overview");
    await expect(ui.executionSummary.getByRole("heading")).toHaveText(
      "需你回复",
    );
    await expect(ui.executionSummary).toContainText("采用方案 A？");
    await openWorkspaceActions(page);
    await expect(ui.inbox.locator(".finish-label")).toHaveText([
      "需你回复",
      "等待 Flow",
      "已交付，无需回复",
      "编码已暂停",
    ]);
    await expectNoOverflow(page);
    await shot(page, `inbox-finishes-${width}`);
  });
}

test("a stale Inbox page cannot restore a resolved question", async ({
  page,
  ui,
}) => {
  // A child result can enter the queue while the paused row is still in flight.
  const question = flowItem({
    lifecycle: "review",
    phase: "review",
    action: "awaiting_input",
    finish_reason: "needs_input",
    finish_preview: "采用方案 A？",
    reason: "需你回复",
    next_condition: "在会话中回复",
  });
  let detail = question;
  await mockFlows(page, () => [detail]);
  await mockJson(page, "**/api/flows?**", flowsPage([question]));
  const { promise: arrived, resolve: notify } = deferred();
  await page.route("**/api/flow-events", async (route) => {
    await arrived;
    await route.fulfill({
      contentType: "text/event-stream",
      body: 'retry: 60000\nevent: flow.detail.v1\ndata: {"flow_id":42,"payload":{}}\n\n',
    });
  });
  await page.route(
    "**/api/flow-events",
    (route) =>
      route.fulfill({
        contentType: "text/event-stream",
        body: "retry: 50\nevent: ready\ndata: {}\n\n",
      }),
    { times: 1 },
  );
  await page.goto("/?q=is%3Aneeds-input#flow/42/overview", {
    waitUntil: "domcontentloaded",
  });
  await expect(ui.inbox).toContainText("需你回复");
  detail = {
    ...question,
    state_version: question.state_version + 1,
    finish_reason: null,
    finish_preview: null,
    reason: "编码已暂停",
    next_condition: "可继续编码",
  };
  notify();
  await expect(ui.executionSummary.getByRole("heading")).toHaveText(
    "编码已暂停",
  );
  await expect(ui.inbox.locator(".flow-tab")).toHaveCount(0);
  await expect(ui.inbox.locator(".count")).toHaveText("0");
});

test("overview identifies coding paused without a PR", async ({ page, ui }) => {
  await mockFlows(page, () => [
    flowItem({
      lifecycle: "review",
      phase: "review",
      pr_number: null,
      pr_url: null,
      action: "awaiting_input",
      reason: "编码已暂停",
      next_condition: "有新内容时可在会话中继续编码",
    }),
  ]);
  await page.goto("/#flow/42/overview");
  const card = ui.executionSummary;
  await expect(card.getByRole("heading")).toHaveText("编码已暂停");
  await shot(card, "paused-action");
});

test("open Flow overview follows its SSE events and resynchronizes on ready", async ({
  page,
  ui,
}) => {
  // Upstream events can change only the explanation, even during the opening read.
  const sibling = { ...flowItem({ id: 43 }), title: "另一个 Flow" };
  let selected: FlowDetail = flowItem({
    state_version: 3,
    action: "waiting_dependencies",
    depends_on: [sibling.id],
    reason: "等待核验共同基线",
    next_condition: "等待核验通过",
  });
  await mockFlows(page, () => [selected, sibling]);
  const { promise: opening, resolve: holdOpening } = deferred<Route>();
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
  const card = ui.executionSummary;
  const draft = page.locator(".flow-input textarea");
  // Ready must leave the opening source sync alive while the projection advances.
  const delayed = await opening;
  const original = selected;
  selected = { ...selected, reason: "等待前置 #43 完成" };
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
  await ui.exactTab("会话").click();
  await draft.fill("保留这段草稿");
  await ui.exactTab("概览").click();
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
  await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
    sibling.title,
  );
  expect(detailReads).toEqual([null, "false"]);
  // The sibling update has rendered without another detail read to mask a stale overwrite.
  await expect(card).toContainText(selected.reason);
  await expect(card).not.toContainText(original.reason);

  selected = { ...selected, reason: "前置 #43 执行受阻" };
  await send("flow.detail.v1", { flow_id: sibling.id, payload: {} });
  await expect(card).toContainText(selected.reason);
  expect(detailReads).toEqual([null, "false", "false"]);

  selected = {
    ...selected,
    state_version: 4,
    action: "initial:running",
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
  await expect(within(card).button("重试")).toBeVisible();
  await expect(ui.badge).toHaveText("受阻");

  await page.route(
    "**/api/flows/42?sync=false",
    (route) => route.fulfill({ status: 503 }),
    { times: 1 },
  );
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(ui.alert).toContainText("刷新 Flow 失败");
  await expect(within(card).button("重试")).toBeVisible();
  selected = { ...archivedFlow, state_version: 2 };
  await send("flow.detail.v1", { flow_id: flow.id, payload: {} });
  await expect(ui.alert).toHaveCount(0);
  await expect(card.getByRole("heading")).toHaveText(blockedFlow.action);
  selected = { ...archivedFlow, state_version: 6 };
  await send("ready", {});
  await expect(card.getByRole("heading")).toHaveText("已归档 · 成功");
  await expect(within(card).button("重新开工")).toBeVisible();
  await expect(within(card).button("重试")).toHaveCount(0);
  await expect(draft).toHaveValue("保留这段草稿");
  await (await next).fulfill({ status: 204 });
});

for (const command of ["retry", "agent-tasks"]) {
  test(`a delayed ${command} response preserves the newer SSE detail`, async ({
    page,
    ui,
  }) => {
    // Recovery can clear backoff while the owner is still waiting for a command receipt.
    let selected = blockedFlow;
    await mockFlows(page, () => [selected]);
    const { promise: commandStarted, resolve: emit } = deferred();
    await page.route("**/api/flow-events", async (route) => {
      await commandStarted;
      await route.fulfill({
        contentType: "text/event-stream",
        body: 'retry: 60000\nevent: flow.detail.v1\ndata: {"flow_id":42,"payload":{}}\n\n',
      });
    });
    const { promise: delayed, resolve: release } = deferred();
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
    const card = ui.executionSummary;
    await expect(card).toContainText(blockedFlow.reason);
    if (command === "retry") {
      await within(card).button("重试").click();
    } else {
      await ui.exactTab("会话").click();
      await page.locator(".flow-input textarea").fill("继续执行");
      await ui.exactButton("发送").click();
      await ui.exactTab("概览").click();
    }
    await expect(card).toContainText("校验退避已结束");
    release();
    if (command === "retry")
      await expect(card.getByRole("status")).toContainText("重试请求已受理");
    else {
      await ui.exactTab("会话").click();
      await expect(ui.button("消息已记录")).toBeVisible();
      await ui.exactTab("概览").click();
    }
    await expect(card).toContainText(selected.reason);
    await expect(card).toContainText(selected.next_condition);
  });
}

test("a manual source sync failure survives a successful ready refresh", async ({
  page,
  ui,
}) => {
  let selected = blockedFlow;
  await mockFlows(page, () => [selected]);
  // Simulate loss of the replay cursor on the existing connection during a toolbar refresh.
  const { promise: ready, resolve: emitReady } = deferred();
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
  const card = ui.executionSummary;
  await expect(card).toContainText(selected.reason);
  await expect.poll(() => connections).toBeGreaterThan(0);
  const originalConnections = connections;
  const { promise: projection, resolve: holdProjection } = deferred<Route>();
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
  const alert = ui.alert;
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
    ui,
  }) => {
    const selected = flowItem({ reason: "", next_condition: "" });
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
    const { promise: disconnected, resolve: reconnect } = deferred();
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
    await expect(ui.railTabs("running").locator(".flow-tab-title")).toHaveText([
      selected.title!,
    ]);
    await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
      sibling.title!,
    );
    await expect(ui.inbox.locator(".count")).toHaveText("2");
    expect(listReads).toEqual(expectedReads);
    reconnect();
    await expect(ui.inbox.locator(".count")).toHaveText("1");
    await expect(ui.railTabs("archived")).toHaveText(
      query ? [] : [sibling.title!],
    );
    // The replay also includes unknown Flow 777, which needs one list read.
    await expect
      .poll(() => listReads)
      .toEqual([...expectedReads, ...expectedReads]);
  });
}

for (const view of ["board", "flow/42/overview"]) {
  test(`continuous detail events share fixed refresh windows on ${view}`, async ({
    page,
    ui,
  }) => {
    // A busy worker can emit changes faster than the board and detail reads settle.
    await page.clock.install();
    await page.clock.pauseAt(new Date(Date.now() + 5000));
    await page.addInitScript(() => {
      window.EventSource = class extends EventSource {
        constructor(url: string | URL) {
          super(url);
          window.addEventListener("update-flow", () => {
            this.dispatchEvent(
              new MessageEvent("flow.detail.v1", {
                data: JSON.stringify({ flow_id: 42 }),
              }),
            );
          });
        }
      };
    });
    let selected = flowItem({ state_version: 9 });
    await mockFlows(page, () => [selected]);
    await page.goto("/#" + view, { waitUntil: "networkidle" });
    const reads: string[] = [];
    page.on("request", (request) => {
      const path = new URL(request.url()).pathname;
      if (path.startsWith("/api/")) reads.push(path);
    });
    for (let version = 10; version < 34; version++) {
      selected = {
        ...selected,
        state_version: version,
        reason: "Update " + version,
        title: "Title " + version,
      };
      await page.evaluate(() => window.dispatchEvent(new Event("update-flow")));
      await page.clock.runFor(500);
    }
    await page.clock.runFor(2000);
    await expect(
      page.getByText("Title 33", { exact: true }).first(),
    ).toBeVisible();
    if (view !== "board")
      await expect(ui.executionSummary).toContainText("Update 33");
    expect(reads).toHaveLength(view === "board" ? 6 : 12);
    if (view === "board") return;

    // A slow projection must finish, then fetch the change received while it was busy.
    const { promise: pending, resolve: hold } = deferred<Route>();
    await page.route("**/api/flows/42?sync=false", hold, { times: 1 });
    await page.evaluate(() => window.dispatchEvent(new Event("update-flow")));
    await page.clock.runFor(2000);
    const delayed = await pending;
    const prior = selected;
    selected = { ...selected, state_version: 34, reason: "After slow read" };
    await page.evaluate(() => window.dispatchEvent(new Event("update-flow")));
    await page.clock.runFor(2000);
    await delayed.fulfill({ json: prior });
    await expect(ui.executionSummary).toContainText(selected.reason);
    expect(delayed.request().failure()).toBeNull();
  });
}

test("sidebar batches sibling changes and recovers missed events without a reload", async ({
  page,
  ui,
}) => {
  await page.clock.install();
  await page.clock.pauseAt(new Date(Date.now() + 5000));
  const selected = flowItem({ reason: "", next_condition: "" });
  let sibling = { ...selected, id: 43, title: "旧标题" };
  let reads = 0;
  await mockFlows(page, () => [selected, sibling]);
  await page.route("**/api/flows?**", (route) => {
    reads++;
    if (reads === 4) return route.fulfill({ status: 503 });
    return route.fulfill({ json: flowsPage([selected, sibling]) });
  });
  await page.route("**/api/flow-events", (route) =>
    route.fulfill({
      contentType: "text/event-stream",
      body:
        "retry: 600000\nevent: ready\ndata: {}\n\n" +
        'event: flow.detail.v1\ndata: {"flow_id":43}\n\n'.repeat(3),
    }),
  );
  await page.goto("/#flow/42/overview");
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  sibling = { ...sibling, title: "事件更新" };
  await page.clock.fastForward(2000);
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  expect(reads).toBe(2);
  sibling = { ...sibling, title: "静默更新" };
  await page.clock.fastForward(60000);
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  const failed = page.waitForResponse((response) => response.status() === 503);
  await page.clock.fastForward(60000);
  await failed;
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  sibling = { ...sibling, title: "切回页面" };
  await page.evaluate(() =>
    document.dispatchEvent(new Event("visibilitychange")),
  );
  await page.clock.fastForward(500);
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  sibling = { ...sibling, title: "恢复连接" };
  await page.evaluate(() => window.dispatchEvent(new Event("online")));
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
});

test("sidebar pagination wins over an in-flight refresh and survives the next sync", async ({
  page,
  ui,
}) => {
  const cursors: (string | null)[] = [];
  let title = "第三页";
  await page.setViewportSize({ width: 1440, height: 330 });
  await mockJson(page, "**/api/flows?**", (url) => {
    const cursor = url.searchParams.get("cursor");
    cursors.push(cursor);
    const item =
      cursor === null
        ? flow
        : cursor === "second"
          ? { ...flow, id: 41, title: "第二页" }
          : { ...flow, id: 40, title };
    return flowsPage([item], {
      counts: countsOf({ running: 3 }),
      next_cursor:
        cursor === null ? "second" : cursor === "second" ? "third" : null,
      has_more: cursor !== "third",
    });
  });
  await page.goto("/#flow/42/overview");
  const more = within(ui.inbox).button("更多进行中任务");
  await more.click();
  await expect(ui.railTabs("running")).toContainText(["第二页"]);
  const { promise: pending, resolve: hold } = deferred<Route>();
  await page.route("**/api/flows?**", hold, { times: 1 });
  const sync = () =>
    page.evaluate(() => window.dispatchEvent(new Event("online")));
  await sync();
  const delayed = await pending;
  await more.click();
  await expect(ui.railTabs("running")).toContainText([title]);
  await delayed.abort();
  title = "第三页已更新";
  await sync();
  await expect(ui.railTabs("running")).toContainText([title]);
  expect(cursors).toEqual([null, "second", "third", null, "second", "third"]);
});

test("two hours without a successful list sync forces a fresh SSE connection", async ({
  page,
  ui,
}) => {
  await page.clock.install();
  await page.clock.pauseAt(new Date(Date.now() + 5000));
  const selected = flowItem({ reason: "", next_condition: "" });
  let sibling = { ...selected, id: 43, title: "初始标题" };
  await mockFlows(page, () => [selected, sibling]);
  let streams = 0;
  await page.route("**/api/flow-events", (route) => {
    streams++;
    return route.fulfill({ status: 204 });
  });
  await page.goto("/#flow/42/overview");
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  const minute = 60_000;
  sibling = { ...sibling, title: "同步成功" };
  await page.clock.fastForward(60 * minute);
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  // A successful read restarts the deadline. A failed read must not.
  await page.route(
    "**/api/flows?**",
    (route) => route.fulfill({ status: 503 }),
    { times: 1 },
  );
  const failure = page.waitForResponse((response) => response.status() === 503);
  await page.clock.fastForward(119 * minute);
  await failure;
  expect(streams).toBe(1);
  sibling = { ...sibling, title: "超时恢复" };
  await page.clock.fastForward(minute);
  await expect.poll(() => streams).toBe(2);
  await expect(ui.railTabs("running")).toContainText([sibling.title]);
  await page.clock.fastForward(minute);
  expect(streams).toBe(2);
});

test("detail reads synchronize sidebar and board without reloading the page", async ({
  page,
  ui,
}) => {
  // A worker can fail a Flow after the board loaded, before its detail is opened.
  let current: FlowDetail = flowItem({
    phase: "running",
    reason: "正在执行",
    next_condition: "等待执行结果",
  });
  const other = { ...current, id: 43, title: "仍在执行的 Flow" };
  await mockFlows(page, () => [current, other]);
  await page.goto("/#board");
  await expect(ui.cards("running")).toHaveCount(2);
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
  await expect(ui.badge).toHaveText("受阻");
  await expect(ui.railTabs("running")).toHaveCount(1);
  await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
    flow.title!,
  );
  await expect(ui.inbox.locator(".count")).toHaveText("2");
  await ui.exactTab("概览").click();
  await expect(ui.taskFacts).toContainText("blocked / 受阻");
  expect(listReads).toEqual([]);
  await shot(page, "detail-board-sync-failed");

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
  await expect(ui.badge).toHaveText("待审核");
  await expect(ui.railTabs("blocked")).toHaveCount(0);
  await expect(ui.railTabs("review")).toHaveCount(1);
  await expect(ui.inbox.locator(".count")).toHaveText("2");

  // Same-phase updates must also replace cached card titles.
  const updatedTitle = "更新后的任务标题";
  current = { ...current, title: updatedTitle, state_version: 5 };
  await refreshWorkspace(page);
  await expect(page.locator(".detail-head h1")).toHaveText(updatedTitle);
  await expect(ui.railTabs("review").locator(".flow-tab-title")).toHaveText(
    updatedTitle,
  );
  await shot(page, "detail-board-sync-review");
  await ui.exactButton("返回看板").click();
  await expect(ui.cards("review")).toContainText(updatedTitle);
  await expect(ui.cards("running")).toHaveText(/仍在执行的 Flow/);
  await expect(ui.cards("blocked")).toHaveCount(0);
});

test("queued placement can retry once before the next assessment", async ({
  page,
  ui,
}) => {
  const queued = {
    ...blockedFlow,
    lifecycle: "queued",
    phase: "queued",
    action: "initial:queued",
    scheduling: { state: "waiting", can_reassess: true },
  };
  await mockJson(page, "**/api/flows/42", queued);
  await mockJson(page, "**/api/flows/42/retry", {
    ...queued,
    state_version: queued.state_version + 1,
    scheduling: { state: "waiting", reason: "assessing_resources" },
  });
  await page.goto("/#flow/42/overview");
  await ui.exactButton("重试").click();
  await expect(ui.executionStatus).toContainText("重试请求已受理");
  await expect(ui.exactButton("重试")).toHaveCount(0);
});

test("retry disables both commands until commit, then refreshes detail and board", async ({
  page,
  ui,
}) => {
  let current = blockedFlow;
  await mockFlows(page, () => [current]);
  const { promise: committed, resolve: finish } = deferred();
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
  const retry = ui.exactButton("重试");
  await expect(retry).toHaveText("重试");
  await retry.click();
  await expect(ui.button("正在提交重试…")).toBeDisabled();
  await expect(ui.exactButton("归档")).toBeDisabled();
  await expect(ui.railTabs("blocked")).toHaveCount(1);
  finish();
  await expect(ui.executionStatus).toContainText("重试请求已受理");
  await expect(ui.badge).toHaveText("待处理");
  await expect(ui.railTabs("blocked")).toHaveCount(0);
  await ui.tab("会话").click();
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  await page.evaluate(() => {
    location.hash = "board";
  });
  await expect(ui.cards("queued")).toContainText(flow.title!);
  await expect(ui.cards("blocked")).toHaveCount(0);
});

for (const [code, message] of [
  ["retry_stop_pending", "停止确认"],
  ["retry_no_change", "没有可重试的任务"],
  ["network", "无法确认重试是否已提交"],
]) {
  test(`retry failure explains ${code} without reporting success or resending`, async ({
    page,
    ui,
  }) => {
    await mockJson(page, "**/api/flows/42", blockedFlow);
    let requests = 0;
    await page.route("**/api/flows/42/retry", (route) => {
      requests++;
      return code === "network"
        ? route.abort("failed")
        : route.fulfill({ status: 409, json: { detail: code } });
    });
    await page.goto("/#flow/42/overview");
    const retry = ui.exactButton("重试");
    await retry.click();
    await expect(ui.executionSummary.getByRole("alert")).toContainText(message);
    await expect(ui.executionStatus).toHaveCount(0);
    await expect(retry).toBeEnabled();
    expect(requests).toBe(1);
  });
}

for (const width of [1440, 390]) {
  test(`one-click archive waits for finalization then resumes at ${width}px`, async ({
    page,
    ui,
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
    const { promise: committed, resolve: finish } = deferred();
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
    const archive = ui.exactButton("归档");
    await expect(archive).toBeEnabled();
    await archive.evaluate((el) => el.scrollIntoView({ block: "center" }));
    await archive.click({ trial: true });
    await expect(archive).toBeInViewport({ ratio: 1 });
    await stillShot(page, `flow-one-click-archive-${width}`);
    await archive.click();
    await expect(ui.button("正在请求归档…")).toBeDisabled();
    await expect(ui.exactButton("重试")).toBeDisabled();
    await expect(ui.badge).toHaveText("受阻");
    finish();
    await expect(ui.executionStatus).toContainText("归档请求已受理");
    await expect(ui.railTabs("running")).toHaveCount(1);
    await expect(ui.inbox.getByRole("status")).toHaveCount(0);
    await expect(ui.badge).toHaveText("进行中");
    await expect(ui.taskFacts).toContainText("finalizing / 进行中");
    await expect(ui.exactText("归档时间")).toHaveCount(0);
    await expect(ui.exactButton("重新开工")).toHaveCount(0);
    await expect(ui.archived.locator(".count")).toHaveText("0");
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
    await expect(ui.badge).toHaveText("已归档 · 废弃");
    await expect(ui.taskFacts).toContainText("归档时间");
    await expect(ui.taskFacts).not.toContainText("本次执行结论");
    await page.reload();
    await expect(ui.badge).toHaveText("已归档 · 废弃");
    await ui.tab("会话").click();
    await expect(ui.exactText("真实活动正文")).toBeVisible();
    await ui.tab("概览").click();
    await expect(ui.exactButton("重试")).toHaveCount(0);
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
    await shot(page, `attempt-agent-reopen-${width}`);
    const { promise: resumed, resolve: resume } = deferred();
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
    await ui.exactButton("重新开工").click();
    await expect(ui.button("正在重新开工…")).toBeDisabled();
    await expect(ui.badge).toHaveText("已归档 · 废弃");
    resume();
    await expect(ui.executionStatus).toContainText("重新开工请求已受理");
    await expect(ui.badge).toHaveText("待处理");
    await ui.exactTab("会话").click();
    await expect(page.locator(".flow-input .composer-agent")).toHaveText("Amp");
    await ui.exactTab("概览").click();
    await expect(reopenAgent).toHaveCount(0);
    await expect(ui.taskFacts).not.toContainText("Attempt");
    const startLabel = ui.exactText("开工时间");
    await ui.taskFacts.evaluate((el) => el.scrollIntoView({ block: "start" }));
    await expect(startLabel.locator("+ dd")).toBeInViewport({ ratio: 1 });
    await expect(ui.exactText("尚未创建")).toBeInViewport({
      ratio: 1,
    });
    await expect(startLabel.locator("+ dd")).toHaveText(
      await page.evaluate(() =>
        new Date("2026-10-18T12:00:00Z").toLocaleString(),
      ),
    );
    await stillShot(page, `flow-execution-restarted-${width}`);
    await expect(page).toHaveURL(
      /q=repo%3Aowner%2Fagentflow#flow\/42\/overview/,
    );
    await expect(ui.exactText("归档时间")).toHaveCount(0);
    await page.evaluate(() => {
      location.hash = "board";
    });
    if (width === 390)
      await within(page.locator(".mobile-stages"))
        .button(/待处理/)
        .click();
    await expect(
      page
        .locator('.column.phase-queued [data-flow="42"]')
        .getByRole("img", { name: "待处理", exact: true }),
    ).toBeVisible();
    await expect(ui.cards("archived")).toHaveCount(0);
    expect(requests).toBe(1);
    expect(resumeRequests).toBe(1);
  });
}

for (const action of ["archive", "resume"] as const) {
  for (const failure of ["conflict", "network"] as const) {
    test(`lifecycle commands ${action} ${failure} preserve state without success or automatic resubmission`, async ({
      page,
      ui,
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
      await ui.exactButton(action === "archive" ? "归档" : "重新开工").click();
      await expect(ui.executionSummary.getByRole("alert")).toContainText(
        failure === "conflict" ? "未受理" : "无法确认",
      );
      await expect(ui.executionSummary.getByRole("alert")).toContainText(
        "刷新核对",
      );
      await expect(ui.executionStatus).toHaveCount(0);
      await expect(ui.badge).toHaveText(
        action === "archive" ? "受阻" : "已归档 · 成功",
      );
      expect(requests).toBe(1);
    });
  }
}

test("a retry finishing after navigation cannot overwrite another flow", async ({
  page,
  ui,
}) => {
  await mockJson(page, "**/api/flows/42", blockedFlow);
  await mockJson(
    page,
    "**/api/flows/43",
    flowItem({
      id: 43,
      title: "另一条 Flow",
      reason: "正在执行",
      next_condition: "等待结果",
    }),
  );
  const { promise: committed, resolve: finish } = deferred();
  await page.route("**/api/flows/42/retry", async (route) => {
    await committed;
    return route.fulfill({
      json: flowItem({
        lifecycle: "queued",
        phase: "queued",
        state_version: 3,
        reason: "已重排",
        next_condition: "等待 Worker",
      }),
    });
  });
  await page.goto("/#flow/42/overview");
  await ui.exactButton("重试").click();
  await expect(ui.button("正在提交重试…")).toBeDisabled();
  await page.evaluate(() => {
    location.hash = "flow/43/overview";
  });
  await expect(ui.exactHeading("另一条 Flow")).toBeVisible();
  const completed = page.waitForResponse("**/api/flows/42/retry");
  finish();
  await completed;
  await expect(ui.exactHeading("另一条 Flow")).toBeVisible();
  await expect(ui.exactButton("重试")).toHaveCount(0);
  await expect(ui.executionStatus).toHaveCount(0);
});

function sourceStatus(
  source: string,
  status: SourceStatus["status"],
  last_success_at: string | null = now,
  limitations: string[] = [],
  reason: string | null = null,
): SourceStatus {
  return { source, status, reason, last_success_at, limitations };
}

test("overview sources explain sync progress separately from historical gaps", async ({
  page,
  ui,
}) => {
  // A new sync retains its last result: pending + no_attempt must not claim
  // there is still no Attempt, and a history gap must not look like a read error.
  const sources: SourceStatus[] = [
    sourceStatus("github", "pending", "2026-10-20T06:42:31.689912Z", [
      "remote_deleted_or_pre_ingestion_versions_unrecoverable",
    ]),
    sourceStatus("issue.comments", "available", "2026-10-20T06:42:33.701871Z"),
    sourceStatus(
      "issue.description",
      "partial",
      "2026-10-20T06:42:32.510914Z",
      ["pre_ingestion_edits_and_deleted_bodies_unrecoverable"],
    ),
    sourceStatus("issue.reactions", "partial", "2026-10-20T06:42:32.557021Z", [
      "reaction_removals_have_no_webhook_or_revision_clock",
    ]),
    sourceStatus("issue.timeline", "available", "2026-10-20T06:42:32.505066Z"),
    sourceStatus("worker", "pending", null, [], "no_attempt"),
  ];
  await mockJson(page, "**/api/flows/42", {
    ...flow,
    reason: "正在验证",
    next_condition: "等待验证结果",
    sources,
  });
  await page.goto("/#flow/42/overview");
  const list = ui.sources;
  const github = list.getByRole("listitem").filter({
    has: ui.exactText("GitHub 同步入口"),
  });
  await expect(github).toContainText("等待同步");
  await expect(github).toContainText("上次成功同步：");
  await expect(github.locator("time")).toHaveAttribute(
    "datetime",
    "2026-10-20T06:42:31.689912Z",
  );
  await expect(within(list).exactText("历史记录受限")).toHaveCount(2);
  await expect(list).toContainText("无法完整追踪表情回应的移除记录。");
  await expect(list).toContainText("上次读取：尚无执行记录");
  await expect(list).toContainText("上次成功同步：暂无记录");
  await expect(list).not.toContainText("no_attempt");
  await expect(list).not.toContainText("unrecoverable");
  await expect(within(list).exactText("读取失败")).toHaveCount(0);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 1200 });
    await list.scrollIntoViewIfNeeded();
    await expectNoOverflow(page);
    await shot(list, `source-list-${width}`);
  }
});

test("conversation sources keep routine diagnostics collapsed and surface actionable failures", async ({
  page,
  ui,
}) => {
  // Historical coverage limits and a not-yet-created Attempt are normal
  // on a new flow; an actual read failure must still be visible and retryable.
  const historyLimit = "pre_ingestion_edits_and_deleted_bodies_unrecoverable";
  const historyExplanation = "无法恢复首次采集前的正文编辑历史和已删除的正文。";
  let sources: SourceStatus[] = [
    sourceStatus("issue.description", "partial", now, [historyLimit]),
    sourceStatus("worker", "available"),
    sourceStatus("pr.commits", "partial", now, [
      "github_pr_commit_list_maximum_250",
    ]),
    sourceStatus("pr.review_threads", "partial", now, [
      "thread_state_has_no_remote_change_timestamp",
    ]),
  ];
  await mockActivity(page, (url) => ({
    ...activityPageAt(cursorOffset(url), [activity]),
    sources,
  }));
  await page.goto("/#flow/42/conversation");
  const status = ui.region("会话数据状态");
  const details = status.locator("details");
  const warning = status.getByRole("alert");
  await expect(status).toBeVisible();
  await expect(details).not.toHaveAttribute("open");
  await expect(within(status).exactText(historyExplanation)).toBeHidden();
  await expect(warning).toHaveCount(0);
  await details.locator("summary").click();
  await expect(
    within(status).exactText("GitHub 最多返回此 PR 的 250 条提交记录。"),
  ).toBeVisible();
  await expect(
    within(status).exactText(
      "评审讨论状态缺少远端变更时间，无法精确还原变更历史。",
    ),
  ).toBeVisible();
  await details.locator("summary").click();
  await shot(status, "closed-pr-sources-normal");

  sources = [
    ...sources,
    sourceStatus(
      "issue.timeline",
      "unavailable",
      null,
      [],
      "unexpected_response",
    ),
  ];
  await refreshWorkspace(page);
  await expect(warning).toContainText("Issue 时间线：来源返回了无法识别的数据");
  await expect(warning).not.toContainText("PR 提交记录");
  await expect(warning).not.toContainText("PR 评审讨论");
  await shot(warning, "closed-pr-sources-desktop");
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.locator("body")).toHaveJSProperty("scrollWidth", 390);
  await shot(warning, "closed-pr-sources-mobile");
  await page.setViewportSize({ width: 1440, height: 900 });
  sources = [
    sources[0],
    { ...sources[1], status: "unavailable", reason: "no_attempt" },
  ];
  await refreshWorkspace(page);
  await expect(status.getByRole("status")).toHaveText("尚无执行记录");
  await expect(warning).toHaveCount(0);
  await shot(page, "sources-empty");
  sources = [sources[0], { ...sources[1], reason: "no_worker" }];
  await refreshWorkspace(page);
  await expect(status.getByRole("status")).toHaveText(
    "尚未绑定 Worker，暂不读取执行记录",
  );
  await expect(warning).toHaveCount(0);

  sources = [sources[0], { ...sources[1], reason: "query_timeout" }];
  await refreshWorkspace(page);
  await expect(warning).toContainText("执行会话：会话读取超时");
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  await shot(page, "sources-warning");
  await details.locator("summary").click();
  await expect(within(status).exactText(historyExplanation)).toBeVisible();
  await expect(status.locator("time").first()).toHaveAttribute("datetime", now);
  await page.setViewportSize({ width: 390, height: 844 });
  await expectNoOverflow(page);
  await shot(page, "sources-details-mobile", { fullPage: true });

  sources = sources.map((source) => ({
    ...source,
    status: "available",
    reason: null,
    limitations: [],
  }));
  await within(warning).button("重新同步").click();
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
  ui,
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
  await mockActivity(page, [description]);
  await page.goto("/#flow/42/conversation");
  const message = ui.article("comment-1");
  const time = message.locator("time");
  await expect(time).toHaveText(/^\d{2}:\d{2}$/);
  await expect(time).toHaveAttribute(
    "title",
    await page.evaluate((value) => new Date(value).toLocaleString(), now),
  );
  await expect(within(message).exactText("此前交互")).toBeVisible();
  await expect(within(message).exactText("此前交互")).toHaveAttribute(
    "title",
    "发生于此 Flow 创建之前的历史内容",
  );
  await expect(within(message).heading(description.title)).toBeVisible();
  await expect(within(message).exactText(description.body)).toBeVisible();
  const github = within(message).link("在 GitHub 中查看");
  await expect(github).toHaveAttribute("href", description.url);
  await expect(github).toHaveAttribute("title", "在 GitHub 中查看");
  await expect(github).toHaveText("");
  await expect(github.locator("svg")).toBeVisible();
  const metadata = message.locator(".message-provenance");
  const toggle = within(message).button("来源信息与查询定位");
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
    const ink = await iconBounds(
      page.locator(
        ".workspace-actions > button:visible svg, .message-actions svg",
      ),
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
  await shot(page.locator(".content"), "activity-icons-aligned-desktop");
  await toggle.hover();
  await expectUnframedIcon();
  await shot(page.locator(".content"), "activity-icons-aligned-hover-desktop");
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
  await shot(
    page.locator(".content"),
    "activity-icons-aligned-details-desktop",
  );
  await toggle.press("Space");
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(metadata).not.toBeVisible();
  await toggle.evaluate((element) => element.blur());
  await page.setViewportSize({ width: 390, height: 844 });
  await expectCornerIcon();
  await expectUnframedIcon();
  await shot(page.locator(".content"), "activity-icons-aligned-mobile");
  await toggle.click();
  await expect(metadata.getByLabel("文本")).toContainText("issue_number");
  await expectCornerIcon();
  await expectUnframedIcon();
  await expectNoOverflow(page);
  await shot(page.locator(".content"), "activity-icons-aligned-details-mobile");
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  await expect(metadata.getByLabel("文本")).toContainText("issue_number");
  await expectCornerIcon();
});

test("uses console DTOs and a collapsible edited hint with the previous-version diff", async ({
  page,
  ui,
}) => {
  await page.goto("/");
  await expect(page.locator(".card[data-flow='42']").first()).toBeVisible();
  await shot(page, "console-board", { fullPage: true });
  await page.locator(".card[data-flow='42']").first().click();
  await expect(ui.heading("真实 DTO Flow")).toBeVisible();
  await page.goto("/#flow/42/conversation");
  await expect(page.getByText("真实活动正文")).toBeVisible();
  const edited = ui.exactButton("已编辑");
  await expect(edited).toHaveAttribute("aria-expanded", "false");
  await expect(ui.button("查看历史版本")).toHaveCount(0);
  await shot(page, "console-edited-collapsed", { fullPage: true });
  await edited.focus();
  await page.keyboard.press("Enter");
  const diff = ui.region("与上一版的差异");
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
  await shot(page, "console-edited-diff", { fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(diff).toBeVisible();
  await expectNoOverflow(page);
  await shot(page, "console-edited-mobile", { fullPage: true });
  await edited.click();
  await expect(diff).toHaveCount(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  await ui.tab("概览").click();
  await expect(ui.heading("任务信息")).toBeVisible();
  await shot(page, "console-overview", { fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  await ui.exactText("更新").scrollIntoViewIfNeeded();
  await shot(page, "console-overview-times-mobile", { fullPage: true });
});

test("reads a complete patch once and windows parsed rows without losing line numbers or text safety", async ({
  page,
  ui,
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
  await mockContent(page, async (url, route) => {
    requests++;
    expect(url.searchParams.has("offset")).toBe(false);
    expect(url.searchParams.has("limit")).toBe(false);
    await route.fulfill({
      json: contentPage(activity.key, text, { previous_version: 1 }),
    });
  });
  await page.goto("/#flow/42/conversation");
  const edited = ui.exactButton("已编辑");
  await edited.click();
  const diff = ui.region("与上一版的差异");
  const next = within(diff).button("下一段差异");
  await expect(diff.locator(".diff-line")).toHaveCount(200);
  await expect(diff.locator(".diff-gutter-delete").first()).toHaveText("1");
  expect(
    await diff.locator(".diff-window").evaluate((node) => node.clientHeight),
  ).toBeLessThanOrEqual(480);
  await shot(diff, "console-diff-long");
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
  await within(diff).button("上一段差异").click();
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
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await edited.click();
  await expect(firstNumber).toHaveText("151");
  expect(requests).toBe(1);
});

test("surfaces API failures without replacing existing UI", async ({
  page,
  ui,
}) => {
  const listReads: string[] = [];
  await mockJson(page, "**/api/flows?**", (url, route) => {
    listReads.push(url.search);
    if (listReads.length === 1)
      return route.fulfill({ status: 503, json: { detail: "服务暂不可用" } });
    return route.fallback();
  });
  await page.goto("/");
  const retry = ui.button("读取失败：服务暂不可用（重试）").first();
  await expect(retry).toBeVisible();
  await shot(page, "console-error", { fullPage: true });
  // Retrying from one column must restore the shared first page for every group.
  await retry.click();
  await expect(ui.cards("running")).toHaveText(/真实 DTO Flow/);
  await expect(retry).toHaveCount(0);
  expect(listReads).toEqual(["?limit=50", "?limit=50"]);
});

for (const width of [1440, 390]) {
  test(`conversation prefetches before the page boundary without moving the reading position at ${width}px`, async ({
    page,
    ui,
  }) => {
    // Leave enough unread messages for fast scrolling while the next page is delayed.
    await page.setViewportSize({ width, height: 900 });
    const cursors: string[] = [];
    const { promise: pageGate, resolve: releasePage } = deferred();
    await mockActivity(page, async (url) => {
      expect(url.searchParams.has("refresh")).toBe(false);
      const cursor = url.searchParams.get("cursor");
      if (cursor) {
        cursors.push(`${cursor}:${url.searchParams.get("snapshot")}`);
        await pageGate;
      }
      const start = cursor ? 20 : 0;
      return singleActivityPage(
        Array.from({ length: 20 }, (_, i) => {
          const n = start + i;
          const body = [
            `会话正文 ${n}`,
            ...Array.from(
              { length: 3 + (n % 3) },
              () => "下滑阅读时，后续消息会提前读取，当前内容保持稳定。",
            ),
          ].join("\n\n");
          return activityItem({
            key: `prefetch-${n}`,
            author: n % 2 ? "assistant" : "owner",
            body,
          });
        }),
        { total: 40, has_more: !cursor, next_cursor: cursor ? null : "page-2" },
      );
    });
    await page.goto("/#flow/42/conversation");
    const root = ui.detailBody;
    const list = ui.conversationList;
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
    await shot(page, `conversation-prefetch-${width}`);
  });
}

test("background paging reaches the end without scrolling a long conversation", async ({
  page,
  ui,
}) => {
  const offsets: number[] = [];
  await mockActivity(page, (url) => {
    const offset = cursorOffset(url);
    if (offset) offsets.push(offset);
    return generatedActivityPage(offset, 41, (n) =>
      activityItem({
        key: `idle-${n}`,
        author: n % 2 ? "assistant" : "user",
        body: [`消息 ${n}`, ...Array(10).fill("长段落")].join("\n\n"),
      }),
    );
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("消息 0")).toBeInViewport();
  await expect(page.locator(".refresh-boundary")).toBeEnabled({
    timeout: 10000,
  });
  expect(offsets).toEqual([20, 40]);
  await expect(ui.exactText("消息 0")).toBeInViewport();
});

test("jump at a cached end appends new replies and follows a multi-page tail", async ({
  page,
  ui,
}) => {
  let total = 1;
  const reads: string[] = [];
  await mockActivity(page, (url) => {
    const params = url.searchParams;
    const backward = params.has("backward");
    const start = backward
      ? Number(params.get("cursor") ?? total) - 20
      : cursorOffset(url);
    if (total > 1) reads.push(`${backward}:${start}:${params.get("since")}`);
    return {
      ...generatedActivityPage(
        start,
        total,
        (n) => workerMsg(`fresh-${n}`, `新回复 ${n}`),
        total,
      ),
      previous_cursor: backward ? String(start) : null,
      has_more: !backward && start + 20 < total,
    };
  });
  await page.goto("/#flow/42/conversation");
  const jump = ui.button("跳到最新回复");
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  total = 2;
  await jump.focus();
  await page.keyboard.press("Enter");
  await expect(ui.exactText("新回复 1")).toBeInViewport();
  await expect(ui.exactText("新回复 0")).toBeVisible();
  await expect(jump).toBeEnabled();
  total = 62;
  await jump.click();
  await expect(ui.exactText("新回复 61")).toBeInViewport();
  expect(reads.slice(0, 3)).toEqual(["false:1:1", "false:2:2", "true:42:null"]);
});

test("reopening a conversation fills a gap before its saved cursor", async ({
  page,
  ui,
}) => {
  const first = workerMsg("first", "起始消息", { occurred_at: atOffset(0) });
  const last = workerMsg("last", "末尾消息", { occurred_at: atOffset(2000) });
  const middle = workerMsg("middle", "补录消息", {
    occurred_at: atOffset(1000),
  });
  await mockActivity(page, (url) => {
    if (url.searchParams.has("since"))
      return {
        ...activityPage([], 2, 3, 3),
        has_more: false,
        changes: { backfilled: 1 },
      };
    if (url.searchParams.get("snapshot") === "3")
      return activityPage([first, middle, last], 0, 3, 3);
    return activityPage([first, last]);
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("末尾消息")).toBeVisible();
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(ui.exactText("补录消息")).toBeVisible();
  await expect(ui.exactText("末尾消息")).toHaveCount(1);
});

test("an initially syncing worker catches up without a job event and pauses off tab", async ({
  page,
  ui,
}) => {
  let tails = 0;
  await mockActivity(page, (url) => {
    if (url.searchParams.has("since")) tails++;
    if (tails === 2)
      return activityPage([workerMsg("late", "同步完成")], 1, 2, 3);
    return {
      ...activityPageAt(cursorOffset(url), [activity]),
      sources: [sourceStatus("worker", "syncing")],
    };
  });
  await openJobConversation(page);
  await page.clock.runFor(2000);
  await expect.poll(() => tails).toBe(1);
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  await ui.tab("概览").click();
  await page.clock.runFor(60000);
  expect(tails).toBe(1);
  await ui.tab("会话").click();
  await expect(ui.exactText("同步完成")).toBeVisible();
  await page.clock.runFor(60000);
  expect(tails).toBe(2);
});

test("jump to latest skips intermediate pages and can load earlier replies", async ({
  page,
  ui,
}) => {
  // A long first page keeps automatic prefetch out of reach until the user jumps.
  const items = Array.from({ length: 61 }, (_, i) => ({
    ...activity,
    key: `jump-${i}`,
    body: [`回复 ${i}`, ...Array(8).fill("会话正文")].join("\n\n"),
  }));
  const requests: string[] = [];
  const { promise: pending, resolve: release } = deferred();
  const earlier = deferred();
  await mockActivity(page, async (url) => {
    const params = url.searchParams;
    const backward = params.get("backward") === "true";
    const cursor = params.get("cursor");
    requests.push(`${backward}:${cursor}:${params.get("snapshot")}`);
    if (params.has("since"))
      return activityPage([], items.length, items.length);
    if (backward) await (cursor ? earlier.promise : pending);
    const start = backward
      ? Number(cursor ?? items.length) - 20
      : Number(cursor);
    return {
      ...activityPageAt(start, items),
      previous_cursor: backward ? String(start) : null,
      has_more: !backward,
    };
  });
  await page.goto("/#flow/42/conversation");
  const jump = ui.button("跳到最新回复");
  await expect(jump).toBeInViewport();
  await expect(jump).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  requests.length = 0;
  await jump.click();
  await expect(jump).toHaveText("");
  await expect(jump).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
  const spinner = jump.locator("svg");
  await expect(spinner).toHaveCSS("animation-name", "spin");
  await expect.poll(() => requests).toEqual(["true:null:null"]);
  await page.emulateMedia({ reducedMotion: "reduce" });
  await expect(spinner).toHaveCSS("animation-name", "none");
  await page.emulateMedia({ reducedMotion: "no-preference" });
  release();
  await expect(ui.exactText("回复 60")).toBeInViewport();
  await expect(ui.button("已到当前本地快照末尾 · 点击刷新")).toBeInViewport();
  await expect(jump).toBeEnabled();
  await jump.click();
  await expect(jump).toBeEnabled();
  await expect(ui.button("读取更早交互")).toHaveCount(0);
  expect(requests).toEqual(["true:null:null", "false:61:null"]);
  // Scroll into the upper prefetch range after skipping directly to the tail.
  const root = ui.detailBody;
  await root.evaluate((node) => (node.scrollTop = node.clientHeight * 2));
  await expect
    .poll(() => requests)
    .toEqual(["true:null:null", "false:61:null", "true:41:2"]);
  const reading = await root.evaluate((node) => {
    const top = node.getBoundingClientRect().top;
    const entry = [...node.querySelectorAll<HTMLElement>("[data-entry]")].find(
      (item) => item.getBoundingClientRect().bottom > top,
    )!;
    return { key: entry.dataset.entry, top: entry.getBoundingClientRect().top };
  });
  earlier.resolve();
  await expect(ui.conversationList).toHaveAttribute("data-window-count", "40");
  const anchor = root.locator(`[data-entry="${reading.key}"]`);
  await expect
    .poll(async () => Math.abs((await anchor.boundingBox())!.y - reading.top))
    .toBeLessThan(2);
  expect(requests).toEqual(["true:null:null", "false:61:null", "true:41:2"]);
});

test("conversation keeps loading when fast pages extend the same collapsed tool group", async ({
  page,
  ui,
}) => {
  // Fast responses can batch busy=true/false into one render. Folded tools leave the sentinel in place.
  const items: ActivityItem[] = Array.from({ length: 61 }, (_, index) => {
    const body = index === 60 ? "工具活动之后的正文" : `工具记录 ${index}`;
    return activityItem({
      ...toolFields(1, index),
      key: `fast-tool-${index}`,
      title: "exec",
      body,
      ...(index === 60 && { kind: "message" }),
    });
  });
  const pages = Array.from({ length: 4 }, (_, index) =>
    activityPageAt(index * 20, items),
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
  await expect(ui.exactText("工具活动之后的正文")).toBeVisible();
  const group = ui.button(/^工具活动/);
  await expect(group).toHaveAccessibleName("工具活动 · 30 次调用 · 30 条结果");
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(ui.button("已到当前本地快照末尾 · 点击刷新")).toBeVisible();
});

test("large activity stays windowed, re-reads evicted pages, and refreshes explicitly", async ({
  page,
  ui,
}) => {
  let headSnapshot = 2;
  const rereads: string[] = [];
  const errors = collectPageErrors(page);
  await mockActivity(page, async (url) => {
    if (url.searchParams.get("refresh") === "true") headSnapshot = 3;
    const snapshot = Number(url.searchParams.get("snapshot") ?? headSnapshot);
    const start = cursorOffset(url);
    rereads.push(`${start}:${url.searchParams.get("snapshot")}`);
    const total = snapshot === 3 ? 321 : 320;
    const result = generatedActivityPage(
      start,
      total,
      (n) => ({
        ...activity,
        key: `large-${n}`,
        occurred_at: atOffset(n * 1000),
        version: snapshot,
        body: snapshot === 3 && n === 0 ? "补正的首条消息" : `归档正文 ${n}`,
        body_length: `归档正文 ${n}`.length,
      }),
      snapshot,
    );
    return {
      ...result,
      changes: snapshot === 3 ? { edited: 1 } : {},
    };
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("归档正文 0")).toBeVisible();
  const root = ui.detailBody;
  const head = await page.locator(".detail-head").boundingBox();
  await expect
    .poll(
      async () => {
        await root.evaluate((x) => {
          x.scrollTop = x.scrollHeight;
        });
        return ui.conversationList.getAttribute("data-window-count");
      },
      { timeout: 15000 },
    )
    .toBe("320");
  await root.evaluate((x) => {
    x.scrollTop = 0;
  });
  await expect(ui.exactText("归档正文 0")).toBeVisible();
  expect(rereads.filter((x) => x === "0:2").length).toBeGreaterThan(0);
  await expect(ui.conversationList).toHaveAttribute("data-window-count", "320");
  expect(await ui.conversationRows.count()).toBeLessThanOrEqual(60);
  expect((await page.locator(".detail-head").boundingBox())?.y).toBe(head?.y);
  await root.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(ui.exactText("归档正文 319")).toBeInViewport();
  rereads.length = 0;
  await refreshWorkspace(page);
  await expect(ui.status.filter({ hasText: "快照更新" })).toBeVisible();
  await expect(ui.exactText("归档正文 320")).toBeVisible();
  expect(rereads).toEqual(["320:null"]);
  await root.hover();
  await page.mouse.wheel(0, -100000);
  await expect(ui.exactText("补正的首条消息")).toBeInViewport();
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
    ui,
  }) => {
    test.setTimeout(45000);
    // Moving the mounted boundary must not change author headers or move results between calls and rows.
    const tools = scenario !== "messages";
    const expanded = scenario === "expanded tool groups";
    const total = tools ? 180 : 320;
    const errors = collectPageErrors(page);
    page.on("console", (message) => {
      if (message.type() === "error") errors.push(message.text());
    });
    await page.addInitScript(() => {
      window.addEventListener("error", (event) => console.error(event.message));
    });
    await mockActivity(page, (url) => {
      const start = cursorOffset(url);
      return generatedActivityPage(start, total, (n) => {
        const message = expanded ? n === 179 : n % 20 === 19;
        const body =
          n % 5 === 0
            ? `第 ${n} 条消息\n\n\`\`\`text\n${"检查变高会话的阅读位置\n".repeat(3 + (n % 11))}\`\`\``
            : `第 ${n} 条消息。${"向上滚动时保留正文阅读位置。".repeat(1 + (n % 4))}`;
        return activityItem({
          key: `steady-${n}`,
          body,
          author: "assistant",
          ...(tools && {
            ...toolFields(1, n),
            title: "exec",
            ...(message && { kind: "message", author: "assistant" }),
          }),
        });
      });
    });
    await page.goto("/#flow/42/conversation");
    const root = ui.detailBody;
    await scrollToSnapshotEnd(page);
    if (expanded)
      await ui
        .button(/^工具活动/)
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
    expect(await ui.conversationRows.count()).toBeLessThanOrEqual(60);
    expect(errors).toEqual([]);
  });
}

test("height changes above, within and below the reading row preserve its top through every frame", async ({
  page,
  ui,
}) => {
  // Unlike wheel-only checks, asymmetric expansion distinguishes anchoring from shifting by every height delta.
  const errors = collectPageErrors(page);
  await mockActivity(page, (url) => {
    const start = cursorOffset(url);
    return generatedActivityPage(start, 100, (n) => {
      const body = `高度校准正文 ${n}。${"保留稳定阅读位置。".repeat(3)}`;
      return activityItem({
        key: `resize-${n}`,
        author: n % 2 ? "reviewer" : "owner",
        body,
        metadata: {
          diagnostics: Array.from(
            { length: 12 },
            (_, i) => `${n}-${i} ${"完整来源信息。".repeat(4)}`,
          ),
        },
      });
    });
  });
  await page.goto("/#flow/42/conversation");
  const root = ui.detailBody;
  await scrollToSnapshotEnd(page);
  for (const distance of [1800, 0]) {
    const key = await root.evaluate(async (node, distance) => {
      // At the bottom, collapsing content above the reader also clamps scrollTop.
      node.scrollTop = node.scrollHeight - distance;
      for (let i = 0; i < 6; i++) await new Promise(requestAnimationFrame);
      const top = node.getBoundingClientRect().top + node.clientTop;
      const bottom = top + node.clientHeight;
      return [
        ...node.querySelectorAll<HTMLElement>("article[data-entry]"),
      ].find((entry) => {
        const rect = entry.parentElement!.getBoundingClientRect();
        return rect.top >= top && rect.bottom <= bottom;
      })!.dataset.entry!;
    }, distance);
    const index = Number(key.slice("resize-".length));
    const anchor = ui.article(key);
    const before = await anchor.evaluate(
      (entry) => entry.getBoundingClientRect().top,
    );
    for (const relative of [-2, 0, 2]) {
      const toggle = within(
        ui.article(`resize-${index + relative}`),
      ).exactButton("来源信息与查询定位");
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
  }
  expect(errors).toEqual([]);
});

test("thread comments show archived code context automatically with optional line numbers and truncation", async ({
  page,
  ui,
}) => {
  // GitHub attaches diff hunks to comments, not to the empty thread container.
  const hunk =
    "@@ -94,2 +95,2 @@\n         self.gateway = gateway\n-        self.files = files\n+        self.files = self.gateway.files";
  const replies = [
    activityItem({
      key: "inline-context",
      kind: "inline_comment",
      title: "",
      body: "runtime.files 在哪里被使用",
      metadata: {
        path: "app/controler/runtime.py",
        line: 196,
        original_line: 96,
        code_excerpt: hunk,
        code_summary_truncated: false,
      },
    }),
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
    activityItem({
      key: "inline-without-code",
      author: "long-github-reviewer-name-for-wrapping",
      deleted: true,
    }),
  ];
  await mockActivity(page, (url) => {
    const parent = url.searchParams.get("parent");
    return activityPage(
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
    );
  });
  await page.goto("/#flow/42/conversation");
  const contexts = ui.region("评审代码上下文");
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
  await expect(ui.exactText("仅显示有限代码上下文。")).toBeVisible();
  await expect(
    within(contexts.nth(1)).link("在 GitHub 查看完整上下文"),
  ).toHaveAttribute("href", replies[1].url!);
  await expect(contexts.last()).toContainText("无法定位评论行。");
  await expect(contexts.last().getByLabel("版本差异")).toHaveCount(0);
  await expect(
    within(contexts.last()).link("在 GitHub 查看完整上下文"),
  ).toHaveAttribute("href", replies[2].url!);
  await expect(ui.exactText("runtime.files 在哪里被使用")).toBeVisible();
  await expect(ui.exactText("真实活动正文")).toBeVisible();
  const replyArticles = ui.exactRegion("线程回复").getByRole("article");
  await expect(replyArticles).toHaveCount(4);
  await expect(replyArticles.locator(".message-avatar")).toHaveText([
    "O",
    "R",
    "U",
    "L",
  ]);
  await expect(within(replyArticles.last()).exactText("已删除")).toBeVisible();
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 1200 });
    for (const [index, reply] of replies.entries()) {
      const row = replyArticles.nth(index);
      const avatar = await row.locator(".message-avatar").boundingBox();
      const author = await within(row).exactText(reply.author).boundingBox();
      const body = await within(row).exactText(reply.body).boundingBox();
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
    await shot(ui.entry("comment-1"), `thread-context-bounded-${width}`);
    await shot(contexts.last(), `thread-context-unlocated-${width}`);
  }
});

test("thread replies and body continuation use the pinned snapshot and Unicode offsets", async ({
  page,
  ui,
}) => {
  const thread = { ...activity, kind: "thread", body: "😀", body_length: 3 };
  let bodyReads = 0;
  let replyReads = 0;
  await mockActivity(page, async (url) => {
    const parent = url.searchParams.get("parent");
    if (parent) {
      replyReads++;
      expect(url.searchParams.get("snapshot")).toBe("2");
    }
    return parent
      ? singleActivityPage([
          { ...activity, key: "reply", body: "线程回复正文" },
        ])
      : activityPageAt(cursorOffset(url), [thread]);
  });
  await mockContent(page, (url) => {
    bodyReads++;
    expect(url.searchParams.get("offset")).toBe("1");
    expect(url.searchParams.get("version")).toBe("2");
    return {
      key: thread.key,
      version: 2,
      text: "后文",
      next_offset: null,
      total: 3,
    };
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("😀后文")).toBeVisible();
  await expect(ui.exactText("线程回复正文")).toBeVisible();
  // Both continuations and replies load on mount; StrictMode can abort an initial read.
  const initialBodyReads = bodyReads;
  const initialReplyReads = replyReads;
  // Tab changes unmount the activity row, just as virtual-window eviction does.
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(ui.exactText("😀后文")).toBeVisible();
  await expect(ui.exactText("线程回复正文")).toBeVisible();
  expect(bodyReads).toBe(initialBodyReads);
  expect(replyReads).toBe(initialReplyReads);
  await page.setViewportSize({ width: 390, height: 844 });
  await ui.button("切换任务").click();
  await expect(ui.namedDialog("Flow 导航")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(ui.dialog).toHaveCount(0);
  await shot(page, "console-mobile", { fullPage: true });
});

/** Send completion events over the page's shared stream with deterministic batching. */
async function openJobConversation(page: Page) {
  await page.clock.install();
  await page.clock.pauseAt(new Date(Date.now() + 5000));
  await page.addInitScript(() => {
    window.EventSource = class extends EventSource {
      constructor(url: string | URL) {
        super(url);
        window.addEventListener("finish-job", (event) => {
          this.dispatchEvent(
            new MessageEvent("flow.job.finished.v2", {
              data: JSON.stringify((event as CustomEvent).detail),
            }),
          );
        });
      }
    };
  });
  await page.goto("/#flow/42/conversation", { waitUntil: "networkidle" });
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  return (flow_id: number, state = "done") =>
    page.evaluate(
      (detail) =>
        window.dispatchEvent(new CustomEvent("finish-job", { detail })),
      {
        flow_id,
        payload: { job_id: 71, kind: "coding", state, status: null },
      },
    );
}

test("job completion appends committed history and catches up with a delayed worker", async ({
  page,
  ui,
}) => {
  // The completion can arrive before the background worker publishes its final page.
  const reads: URLSearchParams[] = [];
  const reply = workerMsg("reply", "已完成任务");
  await mockActivity(page, (url) => {
    if (!url.searchParams.has("cursor"))
      return activityPage([activity], 0, 1, 605);
    reads.push(url.searchParams);
    if (reads.length === 1)
      return {
        ...activityPage([], 1, 1, 606),
        sources: [sourceStatus("worker", "syncing")],
      };
    return activityPage([reply], 1, 2, 607);
  });
  const finish = await openJobConversation(page);
  const draft = page.getByRole("textbox", { name: "补充要求" });
  await draft.fill("保留草稿");
  await finish(43);
  await page.clock.runFor(2000);
  expect(reads).toHaveLength(0);
  await finish(42);
  await page.clock.runFor(1000);
  await finish(42);
  await page.clock.runFor(1000);
  await expect.poll(() => reads.length).toBe(1);
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  await page.clock.runFor(2000);
  await expect(ui.exactText(reply.body)).toBeVisible();
  await expect(ui.exactText(activity.body)).toBeVisible();
  await expect(draft).toHaveValue("保留草稿");
  await page.clock.runFor(5000);
  expect(reads.map((query) => Object.fromEntries(query))).toEqual([
    { cursor: "1", since: "605", limit: "20" },
    { cursor: "1", since: "606", limit: "20" },
  ]);
});

test("a failed job waits for the manual read and backs off until the worker catches up", async ({
  page,
  ui,
}) => {
  const { promise: pending, resolve: hold } = deferred<Route>();
  const failure = workerMsg("failed", "任务执行失败");
  let tails = 0;
  await mockActivity(page, (url) => {
    if (!url.searchParams.has("cursor")) return activityPage([activity]);
    tails++;
    if (tails === 4)
      return activityPage([workerMsg("late", "迟到的回复")], 2, 3, 3);
    return {
      ...activityPage(tails === 1 ? [failure] : [], cursorOffset(url), 2),
      sources: [sourceStatus("worker", "pending")],
    };
  });
  const finish = await openJobConversation(page);
  await page.route("**/api/flows/42/activity?**", hold, { times: 1 });
  await page.locator(".refresh-boundary").click();
  const manual = await pending;
  await finish(42, "failed");
  await page.clock.runFor(2000);
  expect(tails).toBe(0);
  // The tab can go into the background while a completion waits for a slow read.
  const setHidden = (hidden: boolean) =>
    page.evaluate((hidden) => {
      Object.defineProperty(document, "hidden", {
        configurable: true,
        value: hidden,
      });
      document.dispatchEvent(new Event("visibilitychange"));
    }, hidden);
  await setHidden(true);
  await manual.fulfill({ json: activityPage([], 1, 1) });
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  await page.clock.runFor(2000);
  expect(tails).toBe(0);
  await setHidden(false);
  await expect(ui.exactText(failure.body)).toBeVisible();
  for (let i = 2; i <= 3; i++) {
    await page.clock.runFor(i === 2 ? 2000 : 4000);
    await expect.poll(() => tails).toBe(i);
    await expect(page.locator(".refresh-boundary")).toBeEnabled();
  }
  await page.clock.runFor(6000);
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  expect(tails).toBe(3);
  await page.clock.runFor(2000);
  await expect(ui.exactText("迟到的回复")).toBeVisible();
  await page.clock.runFor(60000);
  expect(tails).toBe(4);
});

test("job completion keeps history readable when the tail request fails", async ({
  page,
  ui,
}) => {
  const reply = workerMsg("reply", "重试后可见");
  await mockActivity(page, (url) =>
    url.searchParams.has("cursor")
      ? activityPage([reply], 1, 2)
      : activityPage([activity]),
  );
  const finish = await openJobConversation(page);
  await page.route(
    "**/api/flows/42/activity?**",
    (route) => route.fulfill({ status: 502 }),
    { times: 1 },
  );
  await finish(42);
  await page.clock.runFor(2000);
  const retry = ui.button("读取失败：请求失败 (502)（重试）");
  await expect(retry).toBeVisible();
  await expect(ui.exactText(activity.body)).toBeVisible();
  await page.clock.runFor(6000);
  await retry.click();
  await expect(ui.exactText(reply.body)).toBeVisible();
});

test("returning to a Flow catches up after leaving before a pending job completion", async ({
  page,
  ui,
}) => {
  await mockFlows(page, () => [flowDetail, flowItem({ id: 43 })]);
  const reads: string[] = [];
  await mockJson(page, /\/api\/flows\/\d+\/activity\?/, (url) => {
    reads.push(url.pathname);
    if (url.searchParams.has("since")) {
      expect(url.searchParams.get("cursor")).toBe("1");
      return activityPage([workerMsg("late", "切换期间的新消息")], 1, 2, 3);
    }
    return activityPage([activityItem({ body: url.pathname })]);
  });
  const finish = await openJobConversation(page);
  await finish(42);
  await page.evaluate(() => {
    location.hash = "flow/43/conversation";
  });
  await expect(ui.exactText("/api/flows/43/activity")).toBeVisible();
  reads.length = 0;
  await page.clock.runFor(4000);
  await page.evaluate(() => {
    location.hash = "flow/42/conversation";
  });
  await expect(ui.exactText("/api/flows/42/activity")).toBeVisible();
  await page.clock.runFor(2000);
  await expect(ui.exactText("切换期间的新消息")).toBeVisible();
  expect(reads).toEqual(["/api/flows/42/activity"]);
});

test("returning to an empty cached conversation checks for new messages", async ({
  page,
  ui,
}) => {
  let reads = 0;
  let snapshot = 0;
  await mockActivity(page, (url) => {
    reads++;
    if (
      url.searchParams.get("since") === "0" &&
      !url.searchParams.has("refresh")
    )
      snapshot = 2;
    return singleActivityPage(snapshot ? [activity] : [], {
      snapshot: snapshot,
      total: snapshot ? 1 : 0,
    });
  });
  await page.goto("/#flow/42/conversation");
  const boundary = page.locator(".refresh-boundary");
  await expect(boundary).toBeEnabled();
  const initialReads = reads;
  // A successful empty snapshot is cached data, not an uninitialized conversation.
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(boundary).toBeEnabled();
  await expect(ui.exactText(activity.body)).toBeVisible();
  expect(reads).toBe(initialReads + 1);
  await page.reload();
  await expect(ui.exactText(activity.body)).toBeVisible();
  expect(reads).toBeGreaterThan(initialReads + 1);
});

test("returning to a cached flow keeps it resident when another flow is opened", async ({
  page,
  ui,
}) => {
  const reads = new Map<number, number>();
  await mockJson(page, /\/api\/flows\/\d+$/, (url) => {
    const id = Number(url.pathname.split("/")[3]);
    return { ...blockedFlow, id };
  });
  await mockJson(page, /\/api\/flows\/\d+\/activity\?/, (url) => {
    const id = Number(url.pathname.split("/")[3]);
    const body = `会话 ${id}`;
    reads.set(id, (reads.get(id) ?? 0) + 1);
    if (url.searchParams.has("since")) return activityPage([], 1, 1);
    return activityPage([{ ...activity, body, body_length: body.length }]);
  });
  const visit = async (id: number) => {
    await page.evaluate((id) => {
      location.hash = `flow/${id}/conversation`;
    }, id);
    await expect(ui.exactText(`会话 ${id}`)).toBeVisible();
    await expect(page.locator(".refresh-boundary")).toBeEnabled();
  };
  await page.goto("/#board");
  await visit(42);
  const first = await ui.exactText("会话 42").elementHandle();
  for (const id of [43, 44, 45, 46]) await visit(id);
  await expect(ui.exactText("会话 42")).toHaveCount(0);
  const initialReads = new Map(reads);
  // Revisiting a Flow promotes its cached view and checks the tail.
  // Hold the mutable detail request: its latency must not hide an already loaded conversation.
  const { promise: gate, resolve: release } = deferred();
  await page.route("**/api/flows/42", async (route) => {
    await gate;
    await route.fulfill({ json: { ...blockedFlow, id: 42 } });
  });
  await visit(42);
  release();
  expect(reads.get(42)).toBe(initialReads.get(42)! + 1);
  // The sixth Flow must evict 43 while preserving the original Markdown DOM for 42.
  await visit(47);
  await visit(42);
  expect(await first!.evaluate((node) => node.isConnected)).toBe(true);
  expect(reads.get(42)).toBe(initialReads.get(42)! + 2);
  await visit(43);
  expect(reads.get(43)).toBeGreaterThan(initialReads.get(43)!);
});

test("a hidden Flow resumes an interrupted diff only when visible again", async ({
  page,
  ui,
}) => {
  // Switch while a comparison is pending. The next panel owns all automatic detail reads.
  await mockFlows(page, () => [flowDetail, flowItem({ id: 43 })]);
  const { promise: started, resolve: hold } = deferred<Route>();
  await page.route("**/api/flows/42/activity/content?**", hold, { times: 1 });
  const { promise: events, resolve: stream } = deferred<Route>();
  await page.route("**/api/flow-events", stream);
  const projections: string[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.searchParams.get("sync") === "false")
      projections.push(url.pathname);
  });
  await page.goto("/#flow/42/conversation");
  await ui.exactButton("已编辑").click();
  const pending = await started;
  await page.evaluate(() => {
    location.hash = "flow/43/conversation";
  });
  await expect(ui.exactButton("已编辑")).toHaveAttribute(
    "aria-expanded",
    "false",
  );
  await pending.abort();
  const updated = page.waitForResponse("**/api/flows/43?sync=false");
  await (
    await events
  ).fulfill({
    contentType: "text/event-stream",
    body: 'retry: 60000\nevent: flow.detail.v1\ndata: {"flow_id":42}\n\nevent: flow.detail.v1\ndata: {"flow_id":43}\n\n',
  });
  await updated;
  expect(projections).toEqual(["/api/flows/43"]);
  await page.evaluate(() => {
    location.hash = "flow/42/conversation";
  });
  await expect(
    ui.region("与上一版的差异").locator(".diff-code-delete"),
  ).toHaveText("原来的活动正文");
});

test("returning immediately to a byte-evicted Flow reloads its conversation", async ({
  page,
  ui,
}) => {
  // Each snapshot fits alone but together they exceed the 16 MiB session budget.
  const payload = "x".repeat(4.5 * 1024 * 1024);
  await mockFlows(page, () => [flowDetail, flowItem({ id: 43 })]);
  let version = 1;
  await mockJson(page, /\/api\/flows\/\d+\/activity\?/, (url) => {
    const body = `${url.pathname.split("/")[3]} revision ${version}`;
    return singleActivityPage([
      { ...activity, body, body_length: body.length, metadata: { payload } },
    ]);
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("42 revision 1")).toBeVisible();
  await page.evaluate(() => {
    location.hash = "flow/43/conversation";
  });
  await expect(ui.exactText("43 revision 1")).toBeVisible();
  version++;
  await page.evaluate(() => {
    location.hash = "flow/42/conversation";
  });
  await expect(ui.exactText("42 revision 2")).toBeVisible();
});

test("an oversized refreshed conversation stays readable without retaining its old snapshot", async ({
  page,
  ui,
}) => {
  let reads = 0;
  let snapshot = 2;
  // Large metadata lives in the items Map, so counting only JSON.stringify(state) would miss it.
  const largeMetadata = "x".repeat(8 * 1024 * 1024);
  await mockActivity(page, (url) => {
    reads++;
    if (url.searchParams.has("since")) snapshot = 3;
    return activityPageAt(
      cursorOffset(url),
      Array.from({ length: snapshot - 1 }, (_, i) => ({
        ...activity,
        key: `message-${i}`,
        version: i + 2,
        body: `快照 ${i + 2}`,
        body_length: 4,
        metadata: i ? { payload: largeMetadata } : {},
      })),
      snapshot,
    );
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("快照 2")).toBeVisible();
  await page.locator(".refresh-boundary").click();
  await expect(ui.exactText("快照 3")).toBeVisible();
  const beforeReturn = reads;
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(ui.exactText("快照 3")).toBeVisible();
  await expect(page.locator(".refresh-boundary")).toBeEnabled();
  expect(reads).toBeGreaterThan(beforeReturn);
  await expect(ui.alert).toHaveCount(0);
});

test("refresh resets reply cursors even when the thread version is unchanged", async ({
  page,
  ui,
}) => {
  let snapshot = 2;
  const reads: string[] = [];
  await mockActivity(page, async (url, route) => {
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
      return singleActivityPage(
        [
          {
            ...activity,
            key: `${cursor ? "next" : "reply"}-${pinned}`,
            body: `快照 ${pinned}${cursor ? " 下一页" : ""} 回复`,
          },
        ],
        {
          snapshot,
          total: 2,
          has_more: !cursor,
          next_cursor: cursor ? null : `reply-${pinned}`,
        },
      );
    }
    return activityPageAt(
      cursorOffset(url),
      [{ ...activity, kind: "thread" }],
      snapshot,
    );
  });
  await page.goto("/#flow/42/conversation");
  await expect(ui.exactText("快照 2 回复")).toBeVisible();
  await ui.button("下一页线程回复").click();
  await expect(ui.exactText("快照 2 下一页 回复")).toBeVisible();
  await expect(ui.exactText("快照 2 回复")).toHaveCount(0);
  await refreshWorkspace(page);
  await expect(ui.exactText("快照 3 回复")).toBeVisible();
  await expect(ui.exactText("快照 2 下一页 回复")).toHaveCount(0);
  await ui.button("下一页线程回复").click();
  await expect(ui.exactText("快照 3 下一页 回复")).toBeVisible();
  await expect(ui.exactText("快照 3 回复")).toHaveCount(0);
  // StrictMode replays mount reads and aborts the first; only the cursor/snapshot pairs matter.
  await expect
    .poll(() => new Set(reads))
    .toEqual(new Set(["null:2", "reply-2:2", "null:3", "reply-3:3"]));
  await expect(ui.alert).toHaveCount(0);
});

test("returning to a failed page retries it and keeps a manual retry on failure", async ({
  page,
  ui,
}) => {
  const cursors: string[] = [];
  let failures = 2;
  await mockActivity(page, async (url, route) => {
    const cursor = url.searchParams.get("cursor");
    if (cursor) {
      cursors.push(`${cursor}:${url.searchParams.get("snapshot")}`);
      if (failures-- > 0) return route.fulfill({ status: 502, body: "" });
    }
    return singleActivityPage(
      [
        {
          ...activity,
          key: cursor ? "later" : "first",
          body: cursor ? "后页正文" : "首页正文",
        },
      ],
      { total: 2, has_more: !cursor, next_cursor: cursor ? null : "page-2" },
    );
  });
  await page.goto("/#flow/42/conversation");
  const retry = ui.button("读取失败：请求失败 (502)（重试）");
  await expect(retry).toBeVisible();
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect.poll(() => cursors.length).toBe(2);
  await expect(retry).toBeVisible();
  await retry.click();
  await expect(ui.exactText("后页正文")).toBeVisible();
  expect(cursors).toEqual(["page-2:null", "page-2:null", "page-2:null"]);
  await expect(retry).toHaveCount(0);
});

/** Content offsets count Unicode code points, including emoji, rather than UTF-16 units. */
function contentSlice(points: string[], offset: number, limit: number) {
  const chunk = points.slice(offset, offset + limit);
  const next = offset + chunk.length;
  return {
    key: activity.key,
    version: activity.version,
    total: points.length,
    text: chunk.join(""),
    next_offset: next < points.length ? next : null,
  };
}

test("visible bodies append Unicode Markdown and retry from the failed offset", async ({
  page,
  ui,
}) => {
  // The Markdown emphasis crosses the archive preview and a second network boundary.
  const body = "**" + "首".repeat(1998) + "😀".repeat(16400) + "末尾**";
  const points = Array.from(body);
  const reads: number[] = [];
  let fail = true;
  await mockActivity(page, [
    activityItem({
      body: points.slice(0, 2000).join(""),
      body_length: points.length,
    }),
  ]);
  await mockContent(page, (url, route) => {
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    reads.push(offset);
    expect(url.searchParams.get("version")).toBe("2");
    if (fail) return route.fulfill({ status: 502, body: "" });
    return contentSlice(points, offset, limit);
  });
  await page.goto("/#flow/42/conversation");
  const row = ui.entry("comment-1");
  await expect(row.getByRole("alert")).toBeVisible();
  await expect(row.locator(".message-body")).toHaveText(body.slice(0, 2000));
  await shot(row.getByRole("alert"), "continuous-body-error");
  fail = false;
  await within(row).button("重试正文读取").click();
  await expect(row.locator(".message-body strong")).toHaveText(
    body.slice(2, -2),
  );
  expect(reads.slice(0, 2)).toEqual([2000, 2000]);
  expect([...new Set(reads)]).toEqual([2000, 18384]);
  await expect(within(row).button(/上一段|下一段/)).toHaveCount(0);
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(row.locator(".message-body strong")).toHaveText(
    body.slice(2, -2),
  );
});

test("file tool previews load continuously on desktop and mobile", async ({
  page,
  ui,
}) => {
  // Reading a file returns more than the archive preview and can cross both line and Unicode budgets.
  const body = Array.from(
    { length: 360 },
    (_, i) =>
      `${String(i + 1).padStart(3, "0")}  const label = "文件内容 😀 ${i + 1}";\n`,
  ).join("");
  const points = Array.from(body);
  const reads: number[] = [];
  const errors = collectPageErrors(page);
  await mockActivity(page, [
    activityItem({
      kind: "tool_result",
      source: "worker",
      author: "tool",
      title: "read_file",
      body: points.slice(0, 2000).join(""),
      body_length: points.length,
    }),
  ]);
  await mockContent(page, (url) => {
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    reads.push(offset);
    expect(limit).toBe(8192);
    return contentSlice(points, offset, limit);
  });
  await page.goto("/#flow/42/conversation");
  expect(reads).toEqual([]);
  await ui.button(/工具活动/).click();
  const row = ui.article("comment-1");
  const root = ui.detailBody;
  await expect(row.locator("pre")).toHaveText(points.slice(0, 2000).join(""));
  expect(reads).toEqual([]);
  await shot(page, "file-preview-desktop");
  await expect
    .poll(async () => {
      await root.evaluate((node) => {
        node.scrollTop = node.scrollHeight;
      });
      return (await row.locator("pre code").allTextContents()).join("");
    })
    .toBe(body);
  expect([...new Set(reads)]).toEqual([2000, 10192]);
  await expect(within(row).button(/上一段|下一段/)).toHaveCount(0);
  await page.setViewportSize({ width: 390, height: 844 });
  await root.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(row.getByText(/360  const label/)).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    390,
  );
  await shot(page, "file-preview-mobile");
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
  const { promise: delay, resolve: resume } = deferred();
  await mockActivity(page, [
    activityItem({ body: preview, body_length: points.length }),
  ]);
  await mockContent(page, async (url) => {
    const offset = Number(url.searchParams.get("offset"));
    const limit = Number(url.searchParams.get("limit"));
    await delay;
    return contentSlice(points, offset, limit);
  });
  await page.goto("/#flow/42/conversation");
  const message = page.locator("[data-entry='comment-1'] .markdown-body");
  const inserts = message.locator(".diff-code-insert");
  await expect(inserts).toHaveText(["enabled = True"]);
  await shot(message, "review-diff-preview");
  resume();
  await expect(inserts).toHaveText(["enabled = True", "return enabled"]);
  await expect(message.locator(".diff-code-delete")).toHaveText(
    "enabled = False",
  );
  for (const block of [
    message.locator("pre code"),
    message.getByLabel("版本差异"),
  ]) {
    await expect(within(block).exactText("setup")).toHaveCSS(
      "color",
      "rgb(102, 57, 186)",
    );
    await expect(within(block).exactText("True")).toHaveCSS(
      "color",
      "rgb(5, 80, 174)",
    );
  }
  await expect(message.locator("li")).toHaveText(["普通列表"]);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await shot(message, `review-diff-${width}`);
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
  await mockActivity(page, [activityItem({ body })]);
  await page.goto("/#flow/42/conversation");
  const message = page.locator("[data-entry='comment-1'] .markdown-body");
  const files = message.getByLabel("版本差异", { exact: true });
  await expect(
    within(files.nth(0)).exactText("src/old.ts → src/new.ts"),
  ).toBeVisible();
  await expect(files.nth(0).locator(".diff-code-insert")).toHaveText([
    "字符太多",
    "keep this line",
  ]);
  await expect(within(files.nth(1)).exactText("src/config.ts")).toBeVisible();
  await expect(files.nth(1).locator(".diff-code-insert")).toHaveText("enabled");
  await expect(files.nth(1).locator(".diff-gutter-insert").last()).toHaveText(
    "90001",
  );
  await expect(files.nth(1).locator(".diff-code-edit")).toHaveCount(0);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 900 });
    await shot(message, `multi-file-diff-${width}`);
  }
});

test("a Codex poll updates the original tool call in folded and expanded history", async ({
  page,
  ui,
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
      call_id,
    },
  }));
  await mockActivity(page, activityPage(items));
  await page.goto("/#flow/42/conversation");
  const summary = ui.summary("cmd-0");
  const label = "命令 31910 · 执行失败，退出码 1";
  await expect(summary.getByText(label)).toBeVisible();
  await expect(page.getByText("命令会话快照")).toHaveCount(0);
  await within(summary).button("工具活动 · 2 次调用 · 2 条结果").click();
  await expect(ui.entry("cmd-0")).toContainText(label);
  await expect(page.getByText(label)).toHaveCount(1);
});

test("Codex command sessions render as historical snapshots", async ({
  page,
  ui,
}) => {
  // Codex also includes these tags in quoted prompts. Only standalone developer records are snapshots.
  const records = [
    "running 31910",
    "running 25752 31910",
    "running 31910 (in use)",
    "exited; poll to collect 31910",
    "none",
    "running 5383 23561 | exited; poll to collect 86461",
    "running unknown",
    "running 31910",
  ];
  const items = records.map((status, index) => {
    const body = "<command_sessions>" + status + "</command_sessions>";
    return {
      ...activity,
      key: "session-" + index,
      source: "worker",
      metadata: { attempt_id: 1 },
      kind: "message",
      title: "message",
      author: index === records.length - 1 ? "user" : "developer",
      body,
      body_length: body.length,
    };
  });
  await mockActivity(page, activityPage(items));
  await page.goto("/#flow/42/conversation");
  const rows = page.locator("article[data-entry^='session-']");
  await expect(rows).toHaveCount(2);
  const snapshots = ui.button("工具活动 · 6 条命令会话快照");
  await snapshots.click();
  await expect(rows.locator("dd")).toHaveText([
    "31910（运行中）",
    "25752、31910（运行中）",
    "31910（运行中，已占用）",
    "31910（已退出，待读取结果）",
    "无命令会话",
    "5383、23561（运行中）；86461（已退出，待读取结果）",
  ]);
  await expect(rows.nth(6)).toContainText(items[6].body);
  await expect(rows.nth(7)).toContainText(items[7].body);
});

test("Codex environment status expands into fields", async ({ page, ui }) => {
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
  await mockActivity(page, activityPage([item]));
  await page.goto("/#flow/42/conversation");
  const row = ui.article("environment");
  const toggle = within(row).button("运行环境");
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await toggle.click();
  await expect(row.getByText("Asia/Singapore")).toBeVisible();
  await expect(row.getByText("unrestricted")).toBeVisible();
});

for (const width of [1440, 390]) {
  test(`uploaded images render once inside the task and current request at ${width}`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const digest = "a".repeat(64);
    const path = `/api/flows/42/input-images/${digest}`;
    const wrapper =
      '<image name=[Image #1] path="/work/input.png">\n[image]\n</image>\n';
    const task = `${wrapper}# VCS guidance\n保留已有工作。\n\n# Task\n检查图片\n\nimage:${digest}`;
    const reply = `${wrapper}<agentflow_context>\n<![CDATA[\n继续工作\n]]>\n</agentflow_context>\n\n# Current request\nimage:${digest}`;
    await mockActivity(page, [
      workerMsg("task-image", task, { author: "user" }),
      workerMsg("reply-image", reply, { author: "user" }),
      workerMsg("after-image", "后续消息"),
    ]);
    await page.route(`**${path}`, (route) =>
      route.fulfill({
        body: Buffer.from(
          "iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC",
          "base64",
        ),
        contentType: "image/png",
      }),
    );
    await page.goto("/#flow/42/conversation");
    for (const [key, toggle] of [
      ["task-image", "Task"],
      ["reply-image", "修订上下文"],
    ]) {
      const row = ui.article(key);
      await within(row).button(toggle).press("Enter");
      const image = within(row).img("输入图片");
      await expect(image).toHaveCount(1);
      await expect
        .poll(() =>
          image.evaluate((img) => (img as HTMLImageElement).naturalWidth),
        )
        .toBe(2);
      await expect(row).not.toContainText("[image]");
      await expect(row).not.toContainText(digest);
    }
    await expect(ui.article("after-image")).toContainText("后续消息");
    await stillShot(page, `input-images-${width}`);
  });
}

for (const order of ["guidance first", "task first"] as const) {
  test(`initial worker prompt folds VCS guidance before Task independently (${order})`, async ({
    page,
    ui,
  }) => {
    const attachment =
      '<image name=[Image #1] path="/work/task.png">\n[image]\n</image>\n';
    const instructions = "保留已有工作，使用 `feature/test`。";
    const content = "检查 **分支**。\n\n# Task\n\n# VCS guidance\n任务中的示例";
    const [prefix, tail] =
      order === "guidance first"
        ? [
            `${attachment}# VCS guidance\n${instructions}\n\n# Ta`,
            `sk\n${content}`,
          ]
        : [
            `${attachment}# Task\n${content}\n\n# VCS gui`,
            `dance\n${instructions}`,
          ];
    const item = workerMsg("initial-prompt", prefix, {
      author: "user",
      body_length: prefix.length + tail.length,
    });
    await mockActivity(page, [
      item,
      workerMsg("answer", "# Task\n回复正文\n\n# VCS guidance\n回复说明"),
      workerMsg("ordinary", "# Task\n普通留言", { author: "user" }),
    ]);
    await mockContent(page, {
      key: item.key,
      version: item.version,
      text: tail,
      next_offset: null,
      total: item.body_length,
    });
    await page.goto("/#flow/42/conversation");
    const row = ui.article(item.key);
    const guidance = within(row).button("VCS guidance");
    const task = within(row).button("Task");
    await expect(row.locator(".activity-toggle")).toHaveText([
      "VCS guidance",
      "Task",
    ]);
    await expect(guidance).toHaveAttribute("aria-expanded", "false");
    await expect(task).toHaveAttribute("aria-expanded", "false");
    await expect(row.locator(".markdown-body")).toHaveCount(0);
    await expect(ui.article("answer")).toContainText("回复说明");
    await expect(ui.article("ordinary")).toContainText("普通留言");
    await task.press("Enter");
    await expect(row.locator("strong")).toHaveText("分支");
    await expect(row).toContainText("任务中的示例");
    await expect(row).toContainText("[image]");
    await expect(row).not.toContainText("feature/test");
    await guidance.click();
    await expect(row.locator("code")).toHaveText("feature/test");
    await expect(row.locator("strong")).toBeVisible();
    await task.click();
    await expect(row).not.toContainText("任务中的示例");
    await expect(row.locator("code")).toBeVisible();
  });
}

test("paged revision context folds the current request with its history", async ({
  page,
  ui,
}) => {
  const file = `/api/files/${"a".repeat(32)}`;
  // Codex places attachment wrappers before the context marker in image revisions.
  const attachments = [`![输入图片](${file}#name=input.png)`, "[image]"]
    .map(
      (image, i) =>
        `<image name=[Image #${i + 1}] path="/tmp/image ${i + 1}.png">\n${image}\n</image>\n`,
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
  await mockActivity(page, activityPage([item]));
  await mockContent(page, {
    key: item.key,
    version: item.version,
    text: tail,
    next_offset: null,
    total: item.body_length,
  });
  await page.goto("/#flow/42/conversation");
  const row = ui.article("revision-prompt");
  const request = row.getByText("请将本轮要求放在最后。");
  const context = row.getByText("说明评论路由。");
  await expect(request).toBeHidden();
  await expect(within(row).heading("Current request")).toBeHidden();
  await expect(context).toBeHidden();
  await within(row).button("修订上下文").focus();
  await page.keyboard.press("Enter");
  await expect(context).toBeVisible();
  await expect(within(row).img("输入图片")).toBeVisible();
  await expect
    .poll(() =>
      within(row)
        .img("上轮截图")
        .evaluate((img) => (img as HTMLImageElement).naturalWidth),
    )
    .toBe(2);
  await expect(request).toBeVisible();
});

test("consecutive authors share identity while conversation bodies render safe Markdown", async ({
  page,
  ui,
}) => {
  // Codex emits multiple developer instructions in one Attempt; page boundaries must not repeat identity.
  const context = {
    attempt_id: 1,
  };
  const message = (key: string, author: string, body: string) =>
    workerMsg(key, body, { author, metadata: context });
  const prComment = (key: string, comment_id: number, body: string) =>
    activityItem({
      key,
      body,
      source: "pr.comments",
      metadata: { comment_id },
      url: `https://example.test/comments/${comment_id}`,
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
      metadata: { ...context, attempt_id: 2 },
    },
    {
      ...message("unattributed", "developer", "缺少归属不合并。"),
      metadata: {},
    },
    {
      ...message("unattributed-2", "developer", "归属不明仍独立。"),
      metadata: {},
    },
    prComment("github-a", 1, "### GitHub 评论\n\n支持 **Markdown**。"),
    prComment("github-b", 2, "同作者下一条评论。"),
  ];
  await mockSplitActivity(page, items, 1, "instructions");
  await page.goto("/#flow/42/conversation");
  const first = ui.article("instructions-a");
  const second = ui.article("instructions-b");
  await expect(second).toHaveClass(/continuation/);
  await expect(within(first).heading("会话阅读")).toBeVisible();
  await expect(first.locator("li")).toHaveCount(2);
  await expect(first.locator("strong")).toHaveText("作者栏");
  await expect(first.locator(".message-body code")).toHaveText("Markdown");
  await expect(within(first).link("查看说明")).toHaveAttribute(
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
  const github = ui.article("github-b");
  await expect(github.locator(".message-identity")).not.toBeVisible();
  await expect(within(github).link("在 GitHub 中查看")).toHaveAttribute(
    "href",
    "https://example.test/comments/2",
  );
  const capture = async (name: string) => {
    await first.scrollIntoViewIfNeeded();
    const a = await first.boundingBox();
    const b = await second.boundingBox();
    if (!a || !b) throw new Error("Developer messages are not mounted");
    await shot(page, `conversation-markdown-${name}`, {
      clip: { x: a.x, y: a.y, width: a.width, height: b.y + b.height - a.y },
    });
  };
  await page.setViewportSize({ width: 1440, height: 1200 });
  await capture("desktop");
  await page.setViewportSize({ width: 390, height: 1200 });
  await capture("mobile");
  await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
  await expect(second.locator(".markdown-code-toolbar")).toContainText("sh");
  await within(second).button("复制代码").click();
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
  await shot(code, "conversation-markdown-code-wrapped");
  await expectNoOverflow(page);
  await first.getByLabel(/来源信息与查询定位/).click();
  await expect(first.getByLabel("文本")).toContainText("instructions-b");
  await shot(
    first.locator(".message-provenance"),
    "conversation-markdown-provenance",
  );
});

test("conversation images load inline and fit the body on desktop and mobile", async ({
  page,
  ui,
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
  await mockJson(page, "https://images.example.test/**", (url, route) => {
    referrers.push(route.request().headers().referer);
    const small = url.href.endsWith("small.svg");
    return route.fulfill({
      contentType: "image/svg+xml",
      // A plain illustration tests natural sizing without resembling a console button.
      body: small
        ? '<svg xmlns="http://www.w3.org/2000/svg" width="120" height="60"><path fill="#e7f0f6" d="M0 0h120v60H0z"/><circle cx="94" cy="15" r="8" fill="#e8c76b"/><path fill="#638f83" d="m0 60 36-42 30 30 18-18 36 30z"/></svg>'
        : '<svg xmlns="http://www.w3.org/2000/svg" width="1800" height="480"><rect width="100%" height="100%" rx="12" fill="#edf5ee"/><path d="M24 100h1752M24 200h1752M24 300h1752" stroke="#b7d7c1" stroke-width="3"/><text x="24" y="80" font-family="sans-serif" font-size="40" fill="#27653f">Conversation image · 1800 × 480</text></svg>',
    });
  });
  await mockActivity(page, [
    activityItem({ source: "worker", kind: "message", title: "message", body }),
  ]);
  await page.goto("/#flow/42/conversation");
  const row = ui.article("comment-1");
  const images = row.locator(".markdown-body img");
  await expect(within(row).img("私有图片")).toHaveJSProperty(
    "naturalWidth",
    300,
  );
  const screenshot = within(row).link("卡片显示“编码已暂停”");
  await expect(screenshot.locator("img")).toHaveJSProperty("naturalWidth", 300);
  await expect(images).toHaveCount(6);
  await expect(within(row).img("运行截图")).toHaveAttribute(
    "title",
    "运行截图",
  );
  await expect(within(row).link("小图")).toHaveAttribute(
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
    await expectNoOverflow(page);
    await shot(page, `conversation-images-no-controls-${width}`, {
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
  await within(row).link("小图").click();
  const original = await destination;
  await expect(original).toHaveURL("https://example.test/full.png");
  await original.close();
  await within(row).link("私有图片").press("Enter");
  await expect(ui.exactTab("private.png")).toBeVisible();
  await expect(ui.img("文件图片预览")).toBeVisible();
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
  await mockActivity(page, items);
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
  await mockActivity(page, [activityItem({ body })]);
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
  ui,
}) => {
  // A bot's Issue cross-reference and PR label can straddle pages; source changes must not split them.
  const check = activityItem({
    source: "commit.check_runs:head",
    kind: "check",
    author: "GitHub Actions",
    body: "",
  });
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
      occurred_at: atOffset(index * 1000),
      url: `https://example.test/checks/${index}`,
      metadata: { workflow_name: workflow, status: "completed", conclusion },
    };
  });
  const event = activityItem({
    source: "pr.timeline",
    kind: "event",
    author: "b1indsight-bot[bot]",
    body: "",
  });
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
    activityItem({
      key: "message",
      source: check.source,
      author: check.author,
      occurred_at: "2026-10-24T21:02:33Z",
    }),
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
  await mockSplitActivity(page, items, 10, "operations");
  await page.goto("/#flow/42/conversation");
  const group = ui.exactButton("操作记录 · 9 条");
  const operations = (key: string) => {
    const summary = page.locator(`article[data-activity-summary="${key}"]`);
    return within(summary).exactButton("操作记录 · 2 条");
  };
  const events = operations("cross-reference");
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(events).toHaveAttribute("aria-expanded", "false");
  await expect(ui.exactText("CI: pytest: failure")).not.toBeVisible();
  await expect(ui.exactText(checks[4].body)).not.toBeVisible();
  await expect(ui.exactText(activity.body)).toBeVisible();
  await expect(operations("after-message")).toHaveAttribute(
    "aria-expanded",
    "false",
  );
  for (const key of ["after-message", "other-commit"]) {
    const row = ui.article(key);
    await expect(row.locator(".event-action")).not.toBeVisible();
  }
  const capture = async (state: string) => {
    const viewport = page.viewportSize()!;
    // Element screenshots cannot capture content clipped by the shared scroll root.
    await page.setViewportSize({ ...viewport, height: 2000 });
    await shot(
      page.locator(".conversation-stream"),
      `activity-operations-cross-source-${state}`,
    );
    await page.setViewportSize(viewport);
  };
  await capture("desktop-collapsed");
  await group.focus();
  await page.keyboard.press("Enter");
  await expect(group).toHaveAttribute("aria-expanded", "true");
  await expect(ui.exactText(checks[4].body)).toBeVisible();
  for (const [index, check] of checks.entries()) {
    const row = ui.article(check.key);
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
    await expect(within(row).link("在 GitHub 中查看")).toHaveAttribute(
      "href",
      `https://example.test/checks/${index}`,
    );
  }
  await expect(ui.exactText("cross-referenced")).not.toBeVisible();
  await events.click();
  await expect(ui.exactText("cross-referenced")).toBeVisible();
  await expect(ui.exactText("添加标签：flow:in-review")).toBeVisible();
  for (const [key, url] of [
    ["cross-reference", "https://github.com/b1indsight/agentflow/issues/88"],
    ["label", "https://github.com/b1indsight/agentflow/pull/113"],
  ]) {
    await expect(
      within(ui.article(key)).link("在 GitHub 中查看"),
    ).toHaveAttribute("href", url);
  }
  await capture("desktop-expanded");
  await events.click();
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(group).toHaveAttribute("aria-expanded", "false");
  await expect(ui.exactText("CI: pytest: failure")).not.toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await capture("mobile-collapsed");
  await group.click();
  await expect(ui.exactText("CI: pytest: failure")).toBeVisible();
  await events.click();
  await expect(ui.exactText("cross-referenced")).toBeVisible();
  await capture("mobile-expanded");
  await expectNoOverflow(page);
});

test("assistant tools share one compact activity bar across pages without crossing turns", async ({
  page,
  ui,
}) => {
  const errors = collectPageErrors(page);
  const context = {
    attempt_id: 1,
  };
  const session = { metadata: context };
  const otherSession = { metadata: { ...context, attempt_id: 2 } };
  const items = [
    activityItem({
      key: "label",
      source: "issue.timeline",
      kind: "event",
      title: "labeled",
      body: "",
      metadata: { event: "labeled", label: "flow" },
    }),
    workerMsg("message", "我会先检查仓库，再运行验证。", session),
    toolCall("call-a", "exec", "git status --short", session),
    toolCall("call-b", "test", "pytest", session),
    toolResult("result-b", "测试通过", "call-b", session),
    toolResult("result-a", "工作目录干净", "call-a", session),
    workerMsg("answer", "验证完成，下面是修复结果。", session),
    toolResult("orphan", "其他会话的结果", "call-a", otherSession),
    toolResult("missing-id", "没有调用编号的结果", "", otherSession),
    workerMsg("user-turn", "继续", { ...session, author: "user" }),
    toolCall("next-call", "exec", "pwd", {
      metadata: { ...context, call_id: "call-a" },
    }),
    toolResult("next-result", "下一次执行的目录", "call-a", {
      ...session,
      body_length: 6,
    }),
  ];
  await mockSplitActivity(page, items, 4, "tools");
  await page.goto("/#flow/42/conversation");
  await expect(ui.summary("orphan")).toBeAttached();
  await expect(ui.exactText("添加标签：flow")).toBeVisible();
  await expect(ui.heading(/^(message|tool_result|exec|labeled)$/)).toHaveCount(
    0,
  );
  await expect(ui.summary("orphan")).not.toHaveClass(/continuation/);
  await expect(ui.exactText("工作目录干净")).not.toBeVisible();
  const tools = ui.exactButton("工具活动 · 2 次调用 · 2 条结果");
  await expect(tools).toHaveCount(1);
  await expect(ui.exactText("验证完成，下面是修复结果。")).toBeVisible();
  await expect(ui.entry("answer")).toHaveClass(/continuation/);
  await expect(ui.exactText("下一次执行的目录")).not.toBeVisible();
  // Capture this turn only; later fixture rows deliberately exercise unrelated sessions/turns.
  const captureOutput = async (name: string) => {
    const first = await ui.entry("message").boundingBox();
    const last = await ui.entry("answer").boundingBox();
    if (!first || !last) throw new Error("Assistant output is not mounted");
    await shot(page, `tool-bar-${name}`, {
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
  await expect(ui.exactText("工作目录干净")).toBeVisible();
  await expect(ui.exactText("测试通过")).toBeVisible();
  await expect(ui.exactText("其他会话的结果")).not.toBeVisible();
  await expect(ui.exactText("下一次执行的目录")).not.toBeVisible();
  await expect(page.locator(".tool-activity-body pre")).toHaveText([
    "exec git status --short",
    "工作目录干净",
    "test pytest",
    "测试通过",
  ]);
  const callA = ui.article("call-a");
  const callB = ui.article("call-b");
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
  await expect(ui.exactText("验证完成，下面是修复结果。")).toBeVisible();
  await expect(page.locator("body")).toHaveJSProperty("scrollWidth", 390);
  await captureOutput("mobile-collapsed");
  await tools.focus();
  await page.keyboard.press("Enter");
  await expect(ui.exactText("工作目录干净")).toBeVisible();
  await page.setViewportSize({ width: 390, height: 1100 });
  await captureOutput("mobile-expanded");
  await page.setViewportSize({ width: 1440, height: 1100 });
  await ui.tab("概览").click();
  await ui.tab("会话").click();
  await expect(tools).toHaveAttribute("aria-expanded", "false");
  await expect(ui.exactText("工作目录干净")).not.toBeVisible();
  await expect(ui.exactText("测试通过")).not.toBeVisible();
  await ui.exactButton("工具活动 · 1 次调用 · 1 条结果").click();
  await expect(ui.exactText("下一次执行的目录")).toBeVisible();
  await expect(
    within(ui.article("next-result")).exactText("下一次执行的目录"),
  ).toBeVisible();
  await within(ui.summary("orphan"))
    .button(/^工具活动/)
    .click();
  await expect(
    within(ui.article("orphan")).exactText("其他会话的结果"),
  ).toBeVisible();
  await expect(
    within(ui.article("missing-id")).exactText("没有调用编号的结果"),
  ).toBeVisible();
  await expect(ui.exactText("工作目录干净")).not.toBeVisible();
  expect(errors).toEqual([]);
});

for (const kind of ["tool", "operation"] as const) {
  test(`folded ${kind} history automatically continues through unchanged display rows`, async ({
    page,
    ui,
  }) => {
    // A long worker turn or bot-event burst adds no visible rows when another page only extends its summary.
    const errors = collectPageErrors(page);
    const continuations: string[] = [];
    await mockActivity(page, async (url) => {
      const start = cursorOffset(url);
      if (start)
        continuations.push(`${start}:${url.searchParams.get("snapshot")}`);
      return generatedActivityPage(start, 121, (n) => {
        if (n === 120) {
          const body = "折叠记录之后的正文";
          return activityItem({ key: "after-folded", body });
        }
        const body = kind === "tool" ? `折叠工具记录 ${n}` : "";
        return activityItem({
          key: `folded-${n}`,
          body,
          occurred_at: atOffset(n * 1000),
          ...(kind === "tool"
            ? toolFields(1, n)
            : {
                source: n % 2 ? "pr.timeline" : "issue.timeline",
                kind: "event",
                author: "bot[bot]",
                title: "labeled",
                metadata: { event: "labeled", label: `archive-${n}` },
              }),
        });
      });
    });
    await page.goto("/#flow/42/conversation");
    // No scroll, expansion or manual load is needed to reach the message after the folded run.
    await expect(ui.exactText("折叠记录之后的正文")).toBeVisible();
    const summary = ui.button(kind === "tool" ? /^工具活动/ : /^操作记录/);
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
    await expect(ui.button("已到当前本地快照末尾 · 点击刷新")).toBeVisible();
    expect(errors).toEqual([]);
  });
}

for (const change of [
  "prepending a member",
  "replacing the old first member",
] as const) {
  test(`snapshot refresh preserves visible expanded tool bodies and offsets after ${change}`, async ({
    page,
    ui,
  }) => {
    // Archive backfills can precede the output being read, and a stale first record can disappear.
    const errors = collectPageErrors(page);
    const records = Array.from({ length: 52 }, (_, n) => {
      const unrelated = n >= 12 && n < 20;
      const main = n >= 20 && n < 36;
      const tool = unrelated || main;
      const member = unrelated ? n - 12 : n - 20;
      const session = unrelated ? "refresh-unrelated" : "refresh-main";
      const body = tool
        ? `${unrelated ? "无关工具正文" : "刷新工具正文"} ${member}\n${"刷新时保留正在阅读的工具输出。\n".repeat(5)}`
        : `刷新普通正文 ${n}。${"保留本行阅读位置。".repeat(4)}`;
      // Numeric key suffixes are not archive ordering; use the ascending timestamp.
      return activityItem({
        key: tool ? `${session}-${member}` : `refresh-message-${n}`,
        occurred_at: atOffset(n * 1000),
        body,
        body_length: body.length,
        ...(tool
          ? toolFields(
              unrelated ? 2 : 1,
              member,
              `${session}-call-${Math.floor(member / 2)}`,
            )
          : { author: n % 2 ? "reviewer" : "owner" }),
      });
    });
    const original = records.filter((_, n) => n < 16 || n >= 20);
    const body = "补采的更早工具调用\n保留后面的可见工具正文。";
    const earlier = {
      ...records[20],
      key: "refresh-earlier",
      occurred_at: atOffset(19500),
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
    await mockActivity(page, (url) => {
      if (url.searchParams.has("refresh")) head = 3;
      const snapshot = Number(url.searchParams.get("snapshot") ?? head);
      const items = snapshot === 3 ? refreshed : original;
      const cursor = url.searchParams.get("cursor");
      const start = cursor
        ? items.findIndex((item) => item.occurred_at > cursor)
        : 0;
      const result = activityPageAt(
        start < 0 ? items.length : start,
        items,
        snapshot,
      );
      return {
        ...result,
        items: result.items.map((entry) => ({ ...entry, version: snapshot })),
        next_cursor: result.items.at(-1)?.occurred_at ?? cursor,
        changes:
          snapshot === 3 ? { added: 5, removed: removeFirst ? 1 : 0 } : {},
      };
    });
    await page.goto("/#flow/42/conversation");
    const root = ui.detailBody;
    await scrollToSnapshotEnd(page);
    const main = ui.exactButton("工具活动 · 8 次调用 · 8 条结果");
    await expect(
      ui.exactButton("工具活动 · 2 次调用 · 2 条结果"),
    ).toHaveAttribute("aria-expanded", "false");
    await main.click();
    const target = ui.article("refresh-main-2");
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
    await expect(ui.article("refresh-main-0")).not.toBeInViewport();
    await refreshWorkspace(page);
    await expect(ui.status.filter({ hasText: "快照更新" })).toBeVisible();
    // No head replay: the backfilled group appears only when we revisit its interval.
    await root.hover();
    await page.mouse.wheel(0, -1);
    await expect(
      ui.exactButton(`工具活动 · ${removeFirst ? 8 : 9} 次调用 · 8 条结果`),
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
      ui.exactButton("工具活动 · 4 次调用 · 4 条结果"),
    ).toHaveAttribute("aria-expanded", "false");
    await expect(
      page.locator('article[data-entry^="refresh-unrelated-"]'),
    ).toHaveCount(0);
    if (removeFirst) await expect(ui.article("refresh-main-0")).toHaveCount(0);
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
    ui,
  }) => {
    test.setTimeout(45000);
    // Leaving a long conversation folds its tools; restoring old pixels would land on unrelated later messages.
    const errors = collectPageErrors(page);
    const tall = reading === "tall tool body";
    const records = Array.from({ length: 200 }, (_, n) => {
      const tool = n >= 90 && n < 110;
      const body = tool
        ? `重返工具正文 ${n}\n${"切换标签页后继续阅读同一位置。\n".repeat(tall && n === 96 ? 100 : 5)}`
        : `重返普通正文 ${n}。${"前后消息让折叠后的目标偏移仍然可达。".repeat(3)}`;
      return activityItem({
        key: `reentry-${n}`,
        occurred_at: atOffset(n * 1000),
        body,
        ...(tool ? toolFields(1, n) : { author: n % 2 ? "reviewer" : "owner" }),
      });
    });
    await mockActivityPages(page, records);
    await page.goto("/#flow/42/conversation");
    const root = ui.detailBody;
    const list = ui.conversationList;
    await scrollToSnapshotEnd(page);
    await expect(list).toHaveAttribute("data-window-count", "181");
    await expect(list).toHaveClass(/virtual-list/);
    await root.evaluate((node) => {
      node.scrollTop = 0;
    });
    const bar = ui.exactButton("工具活动 · 10 次调用 · 10 条结果");
    // Both targets are known but unmounted, not merely absent because their API pages are unread.
    await expect(bar).toHaveCount(0);
    await expect(ui.article("reentry-110")).toHaveCount(0);
    await expectWindowLimit(list);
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
    const target = ui.article(`reentry-${targetIndex}`);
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
    await ui.tab("概览").click();
    await expect(ui.heading("任务信息")).toBeVisible();
    await ui.tab("会话").click();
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
  ui,
}) => {
  // The group outlives the 240-body cache without changing statistics or fetching bodies while folded.
  const errors = collectPageErrors(page);
  const rereads: string[] = [];
  await mockActivity(page, (url) => {
    const start = cursorOffset(url);
    rereads.push(`${start}:${url.searchParams.get("snapshot")}`);
    return generatedActivityPage(start, 321, (n) => {
      const body = n === 320 ? "本次执行全部完成" : `工具记录 ${n}`;
      const tool = toolFields(1, n);
      return activityItem({
        ...tool,
        key: `tool-run-${n}`,
        body,
        ...(n === 320 && { kind: "message", title: "message" }),
        metadata: { ...tool.metadata, archive_locator: `tool-source-${n}` },
      });
    });
  });
  await page.goto("/#flow/42/conversation");
  const root = ui.detailBody;
  const list = ui.conversationList;
  await scrollToSnapshotEnd(page);
  await expect(list).toHaveAttribute("data-window-count", "2");
  await root.evaluate((e) => {
    e.scrollTop = 0;
  });
  const bar = ui.button(/^工具活动/).first();
  await expect(bar).toHaveAccessibleName("工具活动 · 160 次调用 · 160 条结果");
  await expect(bar).toHaveAttribute("aria-expanded", "false");
  expect(rereads.filter((read) => read === "0:2")).toHaveLength(0);
  await bar.click();
  await expect(ui.exactText("工具记录 0")).toBeVisible();
  expect(rereads.filter((read) => read === "0:2").length).toBeGreaterThan(0);
  const source = within(ui.article("tool-run-0")).exactButton(
    "来源信息与查询定位 · 321 条记录",
  );
  await source.click();
  await expect(page.getByRole("group", { name: "来源记录分页" })).toContainText(
    "记录 1–20 / 321",
  );
  await ui.exactButton("下一页来源记录").click();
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
        (await ui.exactText("工具记录 319").isVisible()) &&
        (await ui.exactText("本次执行全部完成").isVisible())
      );
    })
    .toBe(true);
  await expect(ui.exactText("本次执行全部完成")).toBeVisible();
  await expectWindowLimit(list);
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
    ui,
  }) => {
    // A prefix makes the replacement summary's inherited offset reachable after removing the anchor.
    await page.setViewportSize({ width, height: 900 });
    const records = Array.from({ length: expandedRows - 1 }, (_, n) => {
      const tool = n >= 12 && n < 32;
      const body = tool
        ? `工具正文 ${n}\n${"保持工具输出可读。\n".repeat(5)}`
        : `普通正文 ${n}。${"保留本行阅读位置。".repeat(5)}`;
      return activityItem({
        key: `visibility-${n}`,
        body,
        ...(tool && {
          ...toolFields(1, n, `visibility-call-${Math.floor(n / 2)}`),
          title: "exec",
        }),
      });
    });
    await mockActivityPages(page, records);
    await page.goto("/#flow/42/conversation");
    const root = ui.detailBody;
    const list = ui.conversationList;
    await scrollToSnapshotEnd(page);
    const bar = ui.exactButton("工具活动 · 10 次调用 · 10 条结果");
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
    await expectWindowLimit(list);
    expect(
      await list.locator('.message-body, pre[aria-label="工具摘要"]').count(),
    ).toBeLessThanOrEqual(60);
  });
}

test("mobile detail keeps the status line and tabs in place while reading", async ({
  page,
  ui,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const title = "修复会话正文分页、工具输出分组与手机详情阅读布局";
  await mockJson(
    page,
    "**/api/flows/42",
    flowItem({
      repo: "example/a-long-repository-name-that-overflows-the-mobile-header",
      title,
      reason: "正在验证",
      next_condition: "等待验证完成",
    }),
  );
  await mockActivity(
    page,
    singleActivityPage(
      Array.from({ length: 20 }, (_, i) =>
        activityItem({ key: `mobile-${i}`, body: `第 ${i} 条会话内容` }),
      ),
      { total: 20 },
    ),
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
  await ui.detailBody.evaluate((node) => {
    node.scrollTop = 420;
  });
  expect(await line.boundingBox()).toEqual(rect);
  await expect(head.getByRole("tablist")).toBeVisible();
  await shot(page, `mobile-status-line`);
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

test("detail Inbox combines unarchived work with pagination, navigation, filtering and refresh", async ({
  page,
  ui,
}) => {
  const errors = collectPageErrors(page);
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
  await mockJson(page, "**/api/flows?**", (url) => {
    const params = url.searchParams;
    const visible = items.filter(
      (item) =>
        params.get("q") !== "status:running" || item.phase === "running",
    );
    const counts = countsOf();
    for (const item of visible) counts[item.phase]++;
    const phase = params.get("phase");
    const after = Number(params.get("cursor") ?? Infinity);
    const group = visible
      .filter((item) => (!phase || item.phase === phase) && item.id < after)
      .sort((a, b) => b.id - a.id);
    return {
      items: group.slice(0, 50),
      counts,
      next_cursor: group.length > 50 ? String(group[49].id) : null,
      has_more: group.length > 50,
    };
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
  const inbox = ui.inbox;
  await expect(inbox.locator("summary")).toHaveText("Inbox5");
  await expect(inbox.locator(".flow-tab")).toHaveCount(4);
  await expect(
    within(inbox).exactButton("等待人工审核 owner/agentflow · PR #87"),
  ).toBeVisible();
  await expect(
    within(inbox).exactButton("等待修复与重试 owner/agentflow · PR #87"),
  ).toBeVisible();
  await expect(
    inbox.getByText(/需要人工处理 ·|受阻待处理|待审核 \/ 合并/),
  ).toHaveCount(0);
  await expect(inbox.getByText("已归档任务")).toHaveCount(0);
  await within(inbox).button("更多受阻任务").click();
  await expect(inbox.locator(".flow-tab-title")).toHaveText([
    "等待修复与重试",
    "等待归档处理",
    "等待人工审核",
    "执行中的任务",
    "排队中的任务",
  ]);
  await expect(within(inbox).button("更多受阻任务")).toHaveCount(0);
  await expect(ui.archived).not.toHaveAttribute("open");
  const railHead = page.locator(".rail-head");
  const statusLine = ui.statusLine;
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
    expect((await ui.tab("概览").boundingBox())!.x).toBe(right.x);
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
  await ui.statusLine.hover();
  await shot(page, "inbox-revision-desktop");
  await within(inbox)
    .button(/等待人工审核/)
    .click();
  await expect(page).toHaveURL(/#flow\/41\/overview$/);
  await expect(within(inbox).button(/等待人工审核/)).toHaveAttribute(
    "aria-current",
    "page",
  );
  await inbox.locator("summary").click();
  await ui.tab("会话").click();
  await expect(inbox).not.toHaveAttribute("open");
  await expect(within(inbox).button(/等待人工审核/)).not.toBeVisible();
  await inbox.locator("summary").click();
  await page.setViewportSize({ width: 390, height: 844 });
  await ui.button("切换任务").click();
  await expect(ui.namedDialog("Flow 导航")).toBeVisible();
  await expectEvenIconSpacing(railHead, 5);
  await shot(page, "inbox-revision-mobile");
  await expectNoOverflow(page);
  await within(inbox)
    .button(/等待归档处理/)
    .click();
  await expect(page).toHaveURL(/#flow\/40\/conversation$/);
  await expect(ui.dialog).toHaveCount(0);
  await ui.button("切换任务").click();
  await page.keyboard.press("Escape");
  await expect(ui.dialog).toHaveCount(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  const openSearch = ui.button("搜索任务");
  await openSearch.click();
  const dialog = ui.namedDialog("搜索 Flow");
  const search = within(dialog).combobox("搜索任务与筛选条件");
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
  await shot(dialog, `detail-search-predictions-first`);
  await within(dialog)
    .option(/执行状态/)
    .click();
  await expect(search).toHaveValue("status:");
  await expect(options).toHaveCount(5);
  await expect(options.first()).toHaveCSS("border-top-width", "0px");
  await within(dialog)
    .option(/status:running/)
    .click();
  await expect(search).toHaveValue("status:running ");
  await expect(within(dialog).option(/执行中的任务/)).toBeVisible();
  // SearchBox restores the caret on the next frame and could undo fill's select-all.
  await search.evaluate(() => new Promise(requestAnimationFrame));
  await search.fill("owner/agentflow");
  await expect(options).toHaveCount(3);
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
    await shot(page, `detail-search-dialog-${width}`);
  }
  await search.press("Enter");
  await expect(page).toHaveURL(/#flow\/46\/conversation$/);
  await expect(dialog).toBeHidden();
  await openSearch.click();
  await search.fill("status:running");
  await search.press("Enter");
  await expect(inbox.locator("summary")).toHaveText("Inbox1");
  await expect(inbox.locator(".flow-tab-title")).toHaveText("执行中的任务");
  await shot(page, "inbox-revision-running");
  await openSearch.click();
  await within(dialog).button("清空搜索条件").click();
  await search.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(openSearch).toBeFocused();
  await expect(inbox.locator("summary")).toHaveText("Inbox5");
  // Manual work completed elsewhere must leave the Inbox when the owner refreshes detail.
  items = items.map((item) => ({
    ...item,
    phase: "archived",
    lifecycle: "archived",
  }));
  await refreshWorkspace(page);
  await expect(inbox.locator("summary")).toHaveText("Inbox0");
  await expect(inbox.locator(".flow-tab")).toHaveCount(0);
  await expect(inbox.getByText("当前筛选下暂无未归档任务")).toBeVisible();
  expect(errors).toEqual([]);
});

test("detail Inbox preserves partial results and distinguishes failed reads from empty work", async ({
  page,
  ui,
}) => {
  let fail = true;
  const { promise: loaded, resolve: release } = deferred();
  const counts = countsOf({ running: 49, review: 1, blocked: 1 });
  await mockJson(page, "**/api/flows?**", async (url, route) => {
    const params = url.searchParams;
    // An older blocked Flow is outside the initial page of 50.
    if (!params.has("phase"))
      return {
        items: [
          { ...flow, id: 92, phase: "review", title: "等待人工审核" },
          ...Array.from({ length: 49 }, (_, i) => ({ ...flow, id: 91 - i })),
        ],
        counts,
        next_cursor: "older",
        has_more: true,
      };
    expect(Object.fromEntries(params)).toEqual({
      phase: "blocked",
      cursor: "older",
      limit: "50",
    });
    if (fail)
      return route.fulfill({ status: 503, json: { detail: "暂时不可用" } });
    await loaded;
    return flowsPage([blockedFlow], { counts: counts });
  });
  await page.goto("/#flow/42/overview");
  const inbox = ui.inbox;
  await within(inbox).button("更多受阻任务").click();
  await expect(inbox.getByRole("alert")).toContainText(
    "受阻读取失败：暂时不可用",
  );
  await expect(within(inbox).button(/等待人工审核/)).toBeVisible();
  await expect(inbox.getByText("当前筛选下暂无未归档任务")).toHaveCount(0);
  await shot(page, "inbox-revision-error");
  fail = false;
  await within(inbox).button("重试读取受阻任务").click();
  await expect(inbox.getByRole("status")).toHaveText("正在加载受阻任务…");
  await expect(within(inbox).button("更多受阻任务")).toBeDisabled();
  await expect(inbox.getByText("当前筛选下暂无未归档任务")).toHaveCount(0);
  release();
  await expect(inbox.getByRole("status")).toHaveCount(0);
  await expect(inbox.getByRole("alert")).toHaveCount(0);
  await expect(ui.railTabs("blocked")).toHaveCount(1);
  await expect(inbox.locator(".count")).toHaveText("51");
});

for (const width of [1440, 390]) {
  test(`history-only Flow shows saved records without write actions at ${width}px`, async ({
    page,
    baseURL,
    ui,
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
            url.searchParams.has("since") ||
            url.pathname.endsWith("/conversation")))
      )
        badRequests.push(req.url());
    });
    const body = `已保存升级检查结果。[验证日志](${baseURL}/api/files/${"a".repeat(32)}#name=upgrade.log)`;
    await mockActivity(
      page,
      activityPage([
        {
          ...activity,
          source: "worker",
          kind: "message",
          title: "message",
          author: "assistant",
          body,
          body_length: body.length,
        },
      ]),
    );
    await page.goto("/console/#flow/42/conversation");
    await expect(
      page.getByText("已保存升级检查结果。", { exact: false }).first(),
    ).toBeVisible();
    await expect(ui.exactText("历史记录 · 只读")).toBeVisible();
    await expect(ui.link("验证日志")).toHaveCount(0);
    await expect(page.getByText("已到保存记录末尾")).toBeVisible();
    await refreshWorkspace(page);
    await ui.tab("执行记录").click();
    await expect(ui.heading("任务执行")).toBeVisible();
    await ui.tab("概览").click();
    await expect(ui.heading("任务信息")).toBeVisible();
    await expect(page.locator(".detail textarea:visible")).toHaveCount(0);
    await expect(ui.button(/^(归档|重试|重新开工)$/)).toHaveCount(0);
    await shot(page, `history-only-${width}`);
    await ui.tab("会话").click();
    await ui.button("跳到最新回复").click();
    await expect(ui.button("跳到最新回复")).toBeEnabled();
    await expect(ui.button("创建新 Flow 继续")).toHaveCount(0);
    expect(badRequests).toEqual([]);
  });

  test(`direct Flow creation preserves content, prevents duplicate writes and opens filtered-out detail at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const body =
      "\r\n  为零历史仓库添加分页 😀  \r\n\r\n保留 **完整任务**。\r\n<script>alert('unsafe')</script>\r\n";
    const visibleBody = body.replace(/\r\n/g, "\n");
    const title = "服务器生成：完善仓库分页";
    let posts = 0;
    let boardReads = 0;
    const { promise: gate, resolve: release } = deferred();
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
    await mockJson(page, "**/api/settings/values/worker-agents", {
      workers: [
        {
          worker_id: "worker-01",
          name: "worker-01",
          coding_agent: "amp",
          allowed_coding_agents: ["amp", "codex"],
          default_coding_agent: "codex",
        },
      ],
    });
    await page.route("**/api/flows?**", (route) => {
      boardReads++;
      return route.fulfill({
        json: flowsPage([], { counts: countsOf() }),
      });
    });
    await mockJson(
      page,
      "**/api/flow-targets**",
      pageOf([{ repo: created.repo, installation_id: 71 }]),
    );
    await mockJson(page, "**/api/flows/91", () => created);
    await page.route(/\/api\/flows$/, async (route) => {
      posts++;
      expect(route.request().postDataJSON()).toEqual({
        repo: created.repo,
        installation_id: 71,
        task_content: body,
        coding_agent: width === 390 ? "agy" : "amp",
      });
      await gate;
      return route.fulfill({ status: 201, json: created });
    });
    await page.goto("/console/?q=repo:old/only");
    const trigger = ui.exactButton("新建 Flow");
    await expect(trigger).toBeVisible();
    await expect(trigger).toHaveText("");
    await expect(trigger.locator("svg")).toHaveCount(1);
    await stillShot(page, `flow-create-board-${width}`);
    await trigger.click();
    const dialog = page.getByRole("dialog", { name: "新建 Flow", exact: true });
    const content = dialog.getByLabel("任务内容", { exact: true });
    const project = dialog.getByLabel("Project（代码仓库）");
    await expect(content).toBeFocused();
    const form = within(dialog);
    const cancel = form.exactButton("取消");
    await expect(cancel).toHaveText("Esc");
    await expect(cancel).toHaveAttribute("title", "取消");
    const create = form.exactButton("创建 ⌘↵");
    await expect(create).toHaveCSS("border-top-width", "0px");
    await expect(create.locator("svg")).toHaveCount(1);
    const insets = await content.evaluate((el) => {
      const style = getComputedStyle(el);
      return [style.paddingLeft, style.paddingRight];
    });
    expect(insets[0]).toBe(insets[1]);
    const titleBox = (await dialog.locator("h2").boundingBox())!;
    const editorBox = (await content.boundingBox())!;
    expect(titleBox.x).toBeCloseTo(editorBox.x + parseFloat(insets[0]), 0);
    const projectColor = await project.evaluate(
      (el) => getComputedStyle(el).color,
    );
    await expect(
      dialog.locator("header .console-select > svg:last-child"),
    ).toHaveCSS("color", projectColor);
    // Escape from the project picker must return focus inside the creation dialog.
    await project.click();
    const target = within(project).option(created.repo);
    await expect(target).toBeVisible();
    await expect(target).toHaveCSS("font-size", "13px");
    await expect(project.getByRole("option")).toHaveText([created.repo]);
    await shot(page, `flow-project-picker-${width}`);
    await page.keyboard.press("Escape");
    await expect(project).toBeFocused();
    await project.click();
    await target.click();
    const agent = dialog
      .locator(".input-images")
      .getByLabel("新一轮编码 Agent");
    await expect(agent).toHaveValue("");
    await expect(agent.locator("button")).toHaveText("Codex");
    await expect(form.option("Antigravity")).toBeHidden();
    await shot(page, `create-agent-closed-${width}`);
    await agent.click();
    await expect(agent.getByRole("option")).toHaveText([
      "Codex",
      "Amp",
      "Antigravity",
    ]);
    await expect(form.option("Antigravity")).toBeVisible();
    await shot(page, `create-agent-open-${width}`);
    await form.option(width === 390 ? "Antigravity" : "Amp").click();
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
    await expect(form.exactButton("重新读取项目")).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(cancel).toBeFocused();
    await page.keyboard.press("Tab");
    const resize = form.button("调整输入框高度");
    await expect(resize).toBeFocused();
    await resize.press("ArrowUp");
    await page.keyboard.press("Tab");
    await expect(content).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(form.button("添加图片")).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(agent).toBeFocused();
    await content.focus();
    await page.keyboard.press("Shift+Tab");
    await expect(resize).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(cancel).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(form.exactButton("重新读取项目")).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(dialog).not.toBeVisible();
    await expect(trigger).toBeFocused();
    expect(posts).toBe(0);
    await trigger.click();
    await expect(content).toHaveValue(visibleBody);
    await expectNoOverflow(dialog);
    await stillShot(page, `task-text-form-${width}`);
    const readsBefore = boardReads;
    await content.press(width === 390 ? "Meta+Enter" : "Control+Enter");
    await expect(form.button("正在创建…")).toBeDisabled();
    await expect(cancel).toBeDisabled();
    await dialog.locator("form").evaluate((form) => {
      if (!(form instanceof HTMLFormElement))
        throw new Error("Expected creation form");
      form.requestSubmit();
      form.requestSubmit();
    });
    await page.keyboard.press("Escape");
    await expect(dialog).toBeVisible();
    expect(posts).toBe(1);
    await stillShot(page, `flow-create-pending-${width}`);
    release();
    await expect(page).toHaveURL(/#flow\/91\/conversation$/);
    await expect(dialog).not.toBeVisible();
    await expect(ui.exactHeading("Flow #91")).toBeVisible();
    await expect(ui.exactTab("会话")).toHaveAttribute("aria-selected", "true");
    await ui.exactTab("概览").click();
    await expect(ui.region("原始任务内容")).toContainText("完整任务");
    await expect(ui.region("原始任务内容").locator("script")).toHaveCount(0);
    await expect(within(page.locator(".links")).link(/Issue/)).toHaveCount(0);
    await expect(ui.sources).toHaveCount(0);
    expect(boardReads).toBe(readsBefore);
    await expect(page.locator(".rail-scroll .flow-tab")).toHaveCount(0);
    await stillShot(page, `task-text-detail-pending-${width}`);
    // A failed or still-pending inference leaves the same fallback; no client title is inferred.
    const [pendingTitle] = await Promise.all([
      page.waitForResponse(
        (response) => new URL(response.url()).pathname === "/api/flows/91",
      ),
      refreshWorkspace(page),
    ]);
    expect(await pendingTitle.json()).toMatchObject({ title: null });
    await expect(ui.exactHeading("Flow #91")).toBeVisible();
    created = { ...created, title, state_version: created.state_version + 1 };
    await refreshWorkspace(page);
    await expect(ui.exactHeading(title)).toBeVisible();
    await expect(ui.region("原始任务内容")).toContainText("完整任务");
    await expectNoOverflow(ui.detailBody);
    await stillShot(page, `task-text-detail-generated-${width}`);
    await openWorkspaceActions(page);
    await trigger.click();
    await expect(content).toHaveValue("");
    await expect(project.locator("option:checked")).toHaveText(created.repo);
    await page.goto("/console/");
    await trigger.click();
    await expect(project.locator("option:checked")).toHaveText(created.repo);
    expect(posts).toBe(1);
  });

  test(`creation target pagination keeps drafts through empty pages, read failures and reload at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const { promise: gate, resolve: release } = deferred();
    const cursors: (string | null)[] = [];
    let fail = true;
    let exhausted = false;
    let failReload = false;
    await mockJson(page, "**/api/flow-targets**", async (url, route) => {
      const cursor = url.searchParams.get("cursor");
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
      return {
        items:
          exhausted || !cursor || cursor === "empty-middle"
            ? []
            : [
                {
                  repo: cursor === "next" ? "fresh/repo" : "other/installation",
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
      };
    });
    await page.goto("/console/");
    await ui.exactButton("新建 Flow").click();
    const dialog = ui.dialog;
    const content = dialog.getByLabel("任务内容", { exact: true });
    await content.fill("保留草稿");
    const refresh = within(dialog).button("重新读取项目");
    const more = within(dialog).button("读取更多项目");
    const retry = within(dialog).button("重试读取项目");
    await expect(refresh).toHaveAttribute("aria-busy", "true");
    await expect(refresh).toBeDisabled();
    await stillShot(page, `flow-create-loading-${width}`);
    release();
    await expect(more).toBeEnabled();
    await more.click();
    await expect(retry).toHaveAttribute("title", /读取暂不可用/);
    await expect(retry).toHaveText("");
    await expect(dialog.getByRole("alert")).toContainText("读取暂不可用");
    await stillShot(page, `flow-create-read-error-${width}`);
    await retry.click();
    const project = dialog.getByLabel("Project（代码仓库）");
    await project.selectOption({ label: "fresh/repo" });
    await expect(more).toBeEnabled();
    // Refresh and pagination used to squeeze the selected repository down to zero width.
    const label = project.locator("selectedcontent");
    await expect(label).toHaveText("fresh/repo");
    await expect(label).toBeVisible();
    expect(await label.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
      true,
    );
    await stillShot(page, `flow-create-partial-${width}`);
    await more.click();
    expect(cursors).toEqual([null, "next", "next", "empty-middle"]);
    await expect(more).toBeEnabled();
    // Reload can fail while a continuation cursor is still active; retry must restart at null.
    failReload = true;
    await refresh.click();
    await expect(retry).toHaveAttribute("title", /重新读取失败/);
    await retry.click();
    await expect(more).toBeEnabled();
    expect(cursors.slice(-2)).toEqual([null, null]);
    for (let index = 0; index < 3; index++) {
      await more.click();
      await expect(refresh).toBeEnabled();
    }
    await expect(project.locator("option:not([hidden])")).toHaveText([
      "fresh/repo",
      "other/installation",
    ]);
    exhausted = true;
    await refresh.click();
    await expect(refresh).toBeEnabled();
    await expect(more).toHaveCount(0);
    await expect(content).toHaveValue("保留草稿");
    await expect(project.locator("option:checked")).toHaveText("fresh/repo");
    await stillShot(page, `flow-create-empty-${width}`);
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
    ui,
  }) => {
    let posts = 0;
    await mockJson(
      page,
      "**/api/flow-targets**",
      pageOf([{ repo: "fresh/repo", installation_id: 7 }]),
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
    const trigger = ui.exactButton("新建 Flow");
    await trigger.click();
    const dialog = ui.dialog;
    await dialog
      .getByLabel("Project（代码仓库）")
      .selectOption({ label: "fresh/repo" });
    const content = dialog.getByLabel("任务内容", { exact: true });
    await content.fill(" \n\t");
    await expect(within(dialog).exactButton("创建 ⌘↵")).toBeDisabled();
    await content.fill("😀".repeat(8192) + "a");
    const alert = dialog.getByRole("alert");
    const create = within(dialog).exactButton("创建 ⌘↵");
    await expect(alert).toContainText("32768");
    await expect(create).toBeDisabled();
    await content.fill("保留这份任务草稿");
    await create.click();
    await expect(alert).toContainText(
      outcome === "refused" ? "未受理" : "无法确认",
    );
    // A lost response used to leave a disabled retry icon and a second, unlabeled
    // refresh below the composer. Touch users need the reason and one clear action.
    const action = dialog.locator(".create-flow-submit");
    await expect(alert).toHaveCSS("clip", "auto");
    await expect(action).toHaveText(
      outcome === "refused" ? "重试创建" : "刷新核对",
    );
    await expect(action).toBeEnabled();
    await expect(content).toHaveValue("保留这份任务草稿");
    expect(posts).toBe(1);
    const screenshotState =
      outcome === "refused" ? "refused" : `unknown-${outcome}`;
    for (const width of [1440, 390, 320]) {
      await page.setViewportSize({ width, height: 900 });
      await expect(alert).toBeInViewport();
      await expect(action).toBeInViewport({ ratio: 1 });
      await stillShot(page, `flow-create-${screenshotState}-${width}`);
      await expectNoOverflow(dialog);
    }
    if (outcome === "refused") {
      await action.click();
      await expect.poll(() => posts).toBe(2);
    } else {
      await expect(dialog.locator('[type="submit"]')).toHaveCount(0);
      await expect(dialog.locator(".lucide-refresh-cw")).toHaveCount(1);
      await action.click();
      await expect(page).toHaveURL(/#board$/);
      expect(new URL(page.url()).searchParams.has("q")).toBe(false);
      await trigger.click();
      await expect(content).toHaveValue("保留这份任务草稿");
      await expect(action).toHaveText("刷新核对");
      expect(posts).toBe(1);
    }
  });
}

test("direct Flow cards use Flow IDs for null titles and preserve PR and Issue identities", async ({
  page,
  ui,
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
      await within(page.locator(".mobile-stages")).button(/受阻/).click();
    await expect(page.locator('[data-flow="93"]')).toContainText("Flow #93");
    await expect(page.locator('[data-flow="94"]')).toContainText("PR #97");
    await expect(page.locator('[data-flow="42"]')).toContainText("PR #87");
    await expect(page.locator('[data-flow="93"] h2')).toHaveText("Flow #93");
    await expect(page.locator('[data-flow="94"] h2')).toHaveText("Flow #94");
    await expect(page.locator('[data-flow="42"] h2')).toHaveText("Flow #42");
    await expect(page.locator(".board-page")).not.toContainText("Issue #null");
    await stillShot(page, `task-text-fallback-cards-${width}`);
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
    await expect(ui.exactHeading(generatedTitle)).toBeVisible();
    await page.goto("/console/#flow/94/overview");
    await expect(ui.exactHeading("Flow #94")).toBeVisible();
    await expect(within(page.locator(".links")).link(/PR #97/)).toBeVisible();
    await expect(within(page.locator(".links")).link(/Issue/)).toHaveCount(0);
    await stillShot(page, `task-text-fallback-pr-${width}`);
    await page.goto("/console/#flow/42/overview");
    await expect(ui.exactHeading("Flow #42")).toBeVisible();
    await expect(ui.region("原始任务内容")).toHaveCount(0);
    await expect(
      within(page.locator(".links")).link(/Issue #85/),
    ).toBeVisible();
    await stillShot(page, `task-text-fallback-issue-${width}`);
  }
});

for (const width of [1440, 390]) {
  test(`inline artifact isolates scripts and opens in the file pane at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const ref = "a".repeat(32);
    const link = `[计数器](artifact:${ref})`;
    await mockActivityPages(page, [
      workerMsg("worker:1", link, { author: "user" }),
      workerMsg(
        "worker:2",
        `先试一下这个小应用。\n\n${link}\n\n也可以打开${link}。\n\n\`${link}\`\n\n[错误](artifact:bad)`,
      ),
    ]);
    const body = `<style>body{padding:20px;color:#334155;font:16px system-ui}button{font:inherit;padding:6px 18px}</style>
      <h3>点击次数</h3><button onclick="this.textContent=Number(this.textContent)+1">0</button>
      <script>
        try {parent.document.body; document.body.dataset.read="yes"} catch {document.body.dataset.read="no"}
        fetch("/secret").catch(()=>document.body.dataset.network="blocked");
      </script>`;
    await page.route("**/api/flows/42/artifacts/*", (route) => {
      expect(route.request().url()).toContain("/artifacts/" + ref);
      const frame = route.request().resourceType() === "document";
      return route.fulfill({
        body,
        contentType: frame
          ? "text/html; charset=utf-8"
          : "text/plain; charset=utf-8",
        headers: {
          "Content-Security-Policy":
            "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'self'",
        },
      });
    });
    await page.goto("/console/#flow/42/conversation");
    const card = page.locator(".embedded.artifact");
    await expect(card).toHaveCount(1);
    const frame = card.frameLocator("iframe");
    await expect(card.locator("iframe")).toHaveAttribute(
      "sandbox",
      "allow-scripts",
    );
    await expect(frame.locator("body")).toHaveAttribute("data-read", "no");
    await expect(frame.locator("body")).toHaveAttribute(
      "data-network",
      "blocked",
    );
    await expect(frame.getByRole("heading")).toHaveText("点击次数");
    await frame.getByRole("button").click();
    await expect(frame.getByRole("button")).toHaveText("1");
    await expectNoOverflow(page);
    await shot(page, `artifact-inline-${width}`);
    await card.getByRole("button", { name: "重新运行" }).click();
    await expect(frame.getByRole("button")).toHaveText("0");
    await card.getByRole("button", { name: "查看源码" }).click();
    await expect(card.locator(".numbered-code")).toContainText(
      "parent.document.body",
    );
    await expect(card.locator("iframe")).toHaveCount(0);
    await shot(page, `artifact-source-${width}`);
    await card.getByRole("button", { name: "运行应用" }).click();
    await card.getByRole("button", { name: "在文件栏打开" }).click();
    const panel = page.locator(".artifact:not(.embedded)");
    await expect(panel.frameLocator("iframe").getByRole("button")).toHaveText(
      "0",
    );
    await expectNoOverflow(page);
    await shot(page, `artifact-pane-${width}`);
    if (width === 390) await page.getByRole("tab", { name: "会话" }).click();
    await page
      .getByRole("link", { name: "计数器", exact: true })
      .press("Enter");
    await expect(page.getByRole("tab", { name: /计数器/ })).toHaveCount(1);
    await page.route("**/api/flows/42/artifacts/*", (route) =>
      route.fulfill({
        status: 404,
        json: { detail: "file_not_found" },
      }),
    );
    await panel.getByRole("button", { name: "查看源码" }).click();
    await expect(panel.getByRole("alert")).toContainText("文件不存在");
    await shot(page, `artifact-error-${width}`);
  });

  test(`worker file reply appears once alongside workflow diagnostics at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const result = activityItem({
      source: "workflow_result",
      kind: "message",
      key: "job:2:result",
      title: "待处理",
      author: "Agent",
      body: "本周数据已汇总。\n\n[查看报告](./report.txt)",
    });
    await mockActivityPages(page, [
      workerMsg(
        "worker:1",
        result.body.replace(
          "./report.txt",
          `/api/files/${"d".repeat(32)}#name=report.txt`,
        ),
      ),
      result,
      {
        ...result,
        key: "notification:1",
        title: "给你的结果",
        metadata: { recipient: "user:owner" },
      },
      activityItem({
        ...result,
        key: "notification:2",
        title: "通知未送达",
        body: "目标 Flow 已归档。",
        body_length: undefined,
      }),
    ]);
    await page.route("**/api/files/*", (route) =>
      route.fulfill({ body: "本周报告内容" }),
    );
    await page.goto("/console/#flow/42/conversation");
    await expect(ui.exactText("本周数据已汇总。")).toHaveCount(1);
    await expect(ui.exactText("目标 Flow 已归档。")).toBeVisible();
    await expect(ui.exactText("给你的结果")).toHaveCount(0);
    await expectNoOverflow(page);
    await shot(page, `worker-reply-once-${width}`);
    await ui.exactLink("查看报告").click();
    await expect(ui.fileSource).toHaveText("本周报告内容");
  });

  test(`worker file viewer failure preserves the draft at ${width}px`, async ({
    page,
    ui,
  }) => {
    // An old console can request a missing viewer chunk after a deployment.
    await page.setViewportSize({ width, height: 900 });
    await mockEditorLinks(page, ["d".repeat(32)], ["example.ts"]);
    await page.route(
      "**/FileViewer.tsx*",
      (route) => route.fulfill({ status: 404 }),
      { times: 1 },
    );
    await page.route("**/api/files/*", (route) =>
      route.fulfill({ body: "const ok = true;" }),
    );
    await page.goto("/console/#flow/42/conversation");
    const draft = page.getByRole("textbox", { name: "补充要求" });
    await draft.fill("已有草稿");
    await ui.exactLink("打开0").click();
    await expect(ui.tabpanel.getByRole("alert")).toContainText(
      "文件查看器打开失败",
    );
    if (width === 390) await ui.exactTab("会话").click();
    else await expect(ui.railTabs("running")).toBeVisible();
    await ui.exactButton("关闭 example.ts").click();
    await expect(draft).toHaveValue("已有草稿");
    await page.reload();
    await ui.exactLink("打开0").click();
    await expect(ui.fileSource).toHaveText("const ok = true;");
  });

  test(`worker files open named editor tabs safely at ${width}px`, async ({
    page,
    ui,
  }) => {
    // Only image links are read before a file tab is explicitly opened.
    await page.setViewportSize({ width, height: 900 });
    const errors = collectPageErrors(page);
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
    const items: ActivityItem[] = Array.from({ length: 18 }, (_, i) =>
      workerMsg(
        `file-message-${i}`,
        i === 4 ? body : `阅读位置 ${i}：前后的普通会话。\n\n第二段。`,
        { author: i % 2 ? "assistant" : "user" },
      ),
    );
    const githubBody = `[GitHub文件路径](${paths[0]}) [GitHub相对](../pull/87)`;
    items[5] = {
      ...items[5],
      source: "pr.comments",
      kind: "comment",
      url: "https://github.com/owner/agentflow/issues/85",
      body: githubBody,
      body_length: Array.from(githubBody).length,
    };
    await mockActivity(page, activityPage(items));
    let png = Buffer.alloc(0);
    let offline = true;
    const reads: string[] = [];
    const source =
      '<script>window.fileExecuted=true</script>\n<svg onload="alert(1)"/>\n# 源码\n' +
      "长代码".repeat(5000);
    await mockJson(page, "**/api/files/*", (url, route) => {
      const path = url.pathname;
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
    await expect(ui.exactTab("文件")).toHaveCount(0);
    const fileTab = ui.exactTab(names[0]);
    const message = ui.entry("file-message-4");
    await within(message).exactLink("源码").scrollIntoViewIfNeeded();
    await expect(within(message).exactText("普通相对")).not.toHaveAttribute(
      "href",
    );
    await expect(within(message).exactLink("外部")).toHaveAttribute(
      "target",
      "_blank",
    );
    await expect(within(message).link("跨域文件")).toHaveAttribute(
      "href",
      `https://other.test${paths[0]}`,
    );
    const github = ui.entry("file-message-5");
    await expect(within(github).link("GitHub文件路径")).toHaveAttribute(
      "href",
      `https://github.com${paths[0]}`,
    );
    await expect(within(github).link("GitHub相对")).toHaveAttribute(
      "href",
      "https://github.com/owner/agentflow/pull/87",
    );
    await message.locator("a[data-footnote-ref]").press("Enter");
    await expect(message.locator("section[data-footnotes] li")).toBeFocused();
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    await within(message).exactLink("源码").click({ button: "middle" });
    expect(new Set(reads)).toEqual(new Set([paths[1], paths[3]]));
    await expect(within(message).link("伪装图片").locator("img")).toHaveCount(
      0,
    );
    await within(message).exactLink("源码").focus();
    const root = ui.detailBody;
    const noOverflow = async () => {
      await expectNoOverflow(page);
      await expectNoOverflow(root);
    };
    const before = await sampleReadingFrames(
      root,
      '[data-entry="file-message-4"]',
    );
    await within(message).exactLink("源码").press("Enter");
    await expect(fileTab).toHaveAttribute("aria-selected", "true");
    await expect(fileTab).toBeFocused();
    await expect(ui.exactButton(`关闭 ${names[0]}`)).toBeInViewport({
      ratio: 1,
    });
    await expect(page).toHaveURL(
      width === 390
        ? new RegExp(`#flow/42/file-${ids[0]}$`)
        : /#flow\/42\/conversation$/,
    );
    const panel = ui.tabpanel.filter({ has: ui.region("文件查看器") });
    await expect(panel).toHaveAccessibleName(names[0]);
    await expect(panel.getByRole("heading")).toHaveCount(0);
    await expect(ui.fileSource).toContainText(
      "<script>window.fileExecuted=true</script>",
    );
    const toolbar = panel.locator(".file-toolbar");
    const bar = (await toolbar.boundingBox())!;
    const status = (await toolbar.locator(".file-status").boundingBox())!;
    const [refresh] = await iconBounds(toolbar.locator(".lucide-refresh-cw"));
    expect(
      Math.abs(status.x - bar.x - (bar.x + bar.width - refresh.right)),
    ).toBeLessThanOrEqual(1);
    // Inspect untrusted source separately from the toolbar icons.
    await expect(ui.fileSource.locator("script, svg, iframe, img")).toHaveCount(
      0,
    );
    expect(await page.evaluate(() => "fileExecuted" in window)).toBe(false);
    expect(await ui.fileSource.textContent()).toHaveLength(8192);
    const numbers = panel.locator("[data-line-number]");
    await expect(numbers).toHaveCount(4);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "4");
    await noOverflow();
    await shot(page, `numbered-file-long-${width}`);
    const readsBeforeScroll = reads.length;
    await panel.getByLabel("文件源码", { exact: true }).evaluate((node) => {
      const root = node.closest("[data-scroll-root]")!;
      root.scrollTop = root.scrollHeight;
    });
    await expect.poll(() => ui.fileSource.textContent()).toBe(source);
    await expect(numbers).toHaveCount(4);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "4");
    expect(reads).toHaveLength(readsBeforeScroll);
    await ui.exactTab("会话").click();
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
      await within(message).exactLink(label).click();
      await expect(panel).toHaveAccessibleName(names[index]);
    };
    const openFromConversation = async (label: string, index: number) => {
      await ui.exactTab("会话").click();
      await open(label, index);
    };
    await open("源码", 0);
    await expect(page.getByRole("tab", { includeHidden: true })).toHaveCount(4);
    await openFromConversation("位图", 1);
    const reread = within(panel).button("重新读取");
    const image = within(panel).img("文件图片预览");
    await expect(image).toBeVisible();
    await expect(image).toHaveJSProperty("naturalWidth", 640);
    await noOverflow();
    await shot(page, `editor-file-image-${width}`);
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
        await reread.click();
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
      await reread.click();
      await expect(image).toHaveAttribute("src", /^data:image\/gif;base64,/);
      await expect(image).toHaveJSProperty("naturalWidth", 1);
      // The same authenticated attachment can be a recording regardless of its filename.
      png = Buffer.concat([
        Buffer.from(
          "52494646a43e000057415645666d74201000000001000100401f0000803e00000200100064617461803e0000",
          "hex",
        ),
        Buffer.alloc(16000),
      ]);
      await reread.click();
      const audio = panel.locator("audio");
      await expect(audio).toHaveJSProperty("duration", 1);
      await expect(audio).toHaveJSProperty("paused", true);
      await audio.evaluate((node: HTMLAudioElement) => node.play());
      await expect(audio).toHaveJSProperty("paused", false);
      await expect(within(panel).link("下载原文件")).toHaveAttribute(
        "href",
        paths[1],
      );
      png = Buffer.alloc(0);
      await reread.click();
      await expect(panel).toContainText("空文件");
    }
    await openFromConversation("二进制", 2);
    const download = within(panel).link("下载原文件");
    await expect(panel).toContainText("此二进制格式不支持预览");
    await expect(download).toHaveAttribute("href", paths[2]);
    await expect(download).toHaveAttribute("download", names[2]);
    await noOverflow();
    await shot(page, `editor-file-binary-${width}`);
    await openFromConversation("伪装图片", 3);
    await expect(panel).toContainText("此二进制格式不支持预览");
    await expect(panel.locator("img")).toHaveCount(0);
    await openFromConversation("离线", 4);
    await expect(panel.getByRole("alert")).toContainText("Worker 离线");
    await expect(download).toHaveCount(0);
    await noOverflow();
    await shot(page, `editor-file-error-${width}`);
    offline = false;
    await within(panel).button("重试读取").click();
    await expect(ui.fileSource).toBeVisible();
    await openFromConversation("超限", 5);
    await expect(panel.getByRole("alert")).toContainText("2 MiB");
    await expect(download).toHaveCount(0);
    await openFromConversation("登录", 6);
    await expect(panel.getByRole("alert")).toContainText("登录已失效");
    await expect(within(panel).link("重新登录 / 刷新页面")).toBeVisible();
    await noOverflow();
    const readCount = reads.length;
    await page.reload();
    await expect(ui.exactTab("会话")).toHaveAttribute("aria-selected", "true");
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
    ui,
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
    await mockFileMessage(page, body);
    await page.route(`**/api/files/${id}`, (route) =>
      route.fulfill({ body: content }),
    );
    await page.goto("/console/#flow/42/conversation");
    await ui.link("查看代码").click();
    const preview = ui.fileSource;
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
    await expect(within(preview).exactText("isShort")).toHaveCSS(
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
    await shot(page, `numbered-file-code-${width}`);
    await expect(ui.button(/^(上一段|下一段)$/)).toHaveCount(0);
    const fileRoot = page
      .locator("[data-scroll-root]")
      .filter({ has: preview });
    await fileRoot.evaluate((node) => (node.scrollTop = node.scrollHeight));
    await expect(numbers).toHaveCount(235);
    await expect(numbers.last()).toHaveAttribute("data-line-number", "235");
    expect(await preview.textContent()).toBe(source);
    await expectNoOverflow(page);
    await expectNoOverflow(fileRoot);
    await numbers.last().scrollIntoViewIfNeeded();
    await shot(page, `numbered-file-next-${width}`);
    await fileRoot.evaluate((node) => (node.scrollTop = 0));
    await expect(numbers.first()).toBeInViewport();
    content = "";
    await ui.exactButton("重新读取").click();
    await expect(ui.exactText("空文件")).toBeVisible();
    await expect(numbers).toHaveCount(1);
    await expect(numbers.first()).toHaveAttribute("data-line-number", "1");
    expect(await preview.textContent()).toBe("");
  });
}

function mockFileMessage(page: Page, body: string) {
  const item = activityItem({ source: "worker", kind: "message", body });
  return mockActivity(page, activityPage([item]));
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
  await mockActivityPages(page, [
    ...history,
    activityItem({ source: "worker", kind: "message", body }),
  ]);
}

test("dragging the divider keeps both panes on their top text", async ({
  page,
  ui,
}) => {
  // Rewrapping inside a single message or source group moves text even when the row stays put.
  const id = "d".repeat(32);
  const body = "正文随栏宽自动换行。".repeat(160);
  await mockEditorLinks(
    page,
    [id],
    ["notes.txt"],
    [activityItem({ key: "long", body })],
  );
  await page.route("**/api/files/*", (route) =>
    route.fulfill({ body: body + "\nmore".repeat(50) }),
  );
  await page.setViewportSize({ width: 1600, height: 800 });
  await page.goto("/console/#flow/42/conversation");
  await ui.link("打开0").click();
  // Align the middle of each wrapped text node so the divider hits the gap above a glyph.
  const markers = await Promise.all(
    [".detail-body", ".file-pane"].map((selector) =>
      within(page.locator(selector))
        .exactText(body)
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

test("drag a file tab into any visible detail column", async ({ page, ui }) => {
  const ids = ["a".repeat(32), "b".repeat(32), "c".repeat(32)];
  const names = ["view.ts", "colors.css", "notes.md"];
  const contents = [
    "export const view = 'detail';",
    ".tab { color: navy; }",
    "# 阅读笔记\n\n拖动文件页签后，正文跟随页签显示。",
  ];
  const history = Array.from({ length: 12 }, (_, i) =>
    activityItem({ key: `earlier-${i}`, body: `先前的会话记录 ${i}` }),
  );
  await mockEditorLinks(page, ids, names, history);
  const reads: string[] = [];
  await mockJson(page, "**/api/files/*", (url, route) => {
    const id = url.href.slice(-32);
    reads.push(id);
    return route.fulfill({ body: contents[ids.indexOf(id)] });
  });
  await page.setViewportSize({ width: 1900, height: 800 });
  await page.goto("/console/#flow/42/conversation");
  const tab = ui.exactTab;
  const panel = (index: number) =>
    page.getByRole("tabpanel", { name: names[index] });
  const link = (i: number) => ui.exactLink(`打开${i}`);
  const panels = ui.tabpanel;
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
  await expect(ui.exactText("先前的会话记录 0")).not.toBeInViewport();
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
  await expect(panel(2)).toContainText("# 阅读笔记");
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
  await expect(panel(2)).toContainText("# 阅读笔记");
  await expect(panel(1)).toContainText(contents[1]);
  await screenshot("middle");
  await startDrag(a, jobs, true);
  await page.mouse.up();
  await expect(panels).toHaveCount(3);
  await expect(panels.first()).toContainText("# 阅读笔记");
  await expect(panel(0)).toContainText(contents[0]);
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
    ui,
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
    await mockJson(page, "**/api/files/*", (url, route) => {
      const id = url.href.slice(-32);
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
    const conversation = ui.exactTab("会话");
    if (width === 1440) {
      // A failed refresh keeps the tabs and lets the toolbar retry in place.
      await expect(conversation).toBeVisible();
      await page.route(
        "**/api/flows/42",
        (route) => route.fulfill({ status: 503 }),
        { times: 1 },
      );
      await refreshWorkspace(page);
      await expect(ui.alert).toContainText("刷新 Flow 失败");
      await expect(conversation).toBeVisible();
      await refreshWorkspace(page);
      await expect(conversation).toBeVisible();
      // Measure the detail, not the viewport: the task rail takes part of the width.
      const rail = await page
        .locator(".rail")
        .evaluate((node) => node.getBoundingClientRect().width);
      const resize = (detailWidth: number) =>
        page.setViewportSize({ width: detailWidth + rail, height: 900 });
      const link = (i: number) => ui.exactLink(`打开${i}`);
      const source = (i: number) => ui.exactText(`source ${ids[i]} v1`);
      await resize(960);
      await link(0).press("Enter");
      await expect(source(0)).toBeInViewport();
      await expect(link(0)).toBeInViewport();
      // Opening a preview narrows the conversation tab; its jump button must stay inside it.
      const jump = ui.button("跳到最新回复");
      await expect(jump).toBeInViewport({ ratio: 1 });
      const bounds = await jump.boundingBox();
      const preview = await page
        .getByRole("tabpanel", { name: names[0] })
        .boundingBox();
      expect(bounds!.x + bounds!.width).toBeLessThanOrEqual(preview!.x);
      await shot(page, "side-preview-two");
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
      await shot(page, "side-preview-three");
      await link(2).click();
      await expect(source(0)).toBeInViewport();
      await expect(source(1)).toHaveCount(0);
      await expect(source(2)).toBeInViewport();
      const openedReads = [...reads];
      await link(0).click();
      await expect(ui.tab("README.md aaaaaa")).toBeFocused();
      await resize(960);
      await link(1).click();
      await expect(source(0)).toHaveCount(0);
      await expect(source(1)).toBeInViewport();
      await expect(link(0)).toBeInViewport();
      await ui.tab("README.md bbbbbb").press("ArrowLeft");
      await expect(source(0)).toBeInViewport();
      await resize(959);
      await expect(source(0)).toHaveCount(0);
      await expect(link(0)).toBeInViewport();
      await shot(page, "side-preview-recovered-959");
      await resize(1440);
      await expect(ui.tabpanel).toHaveCount(1);
      await link(2).click();
      await ui.tab(names[2]).press("Delete");
      await expect(ui.tab("README.md bbbbbb")).toBeFocused();
      await expect(source(1)).toBeInViewport();
      expect(reads).toEqual(openedReads);
      await resize(959);
      // Continue with the existing single-pane keyboard and history checks.
    }
    const panel = ui.tabpanel;
    for (let i = 0; i < ids.length; i++) {
      await conversation.click();
      await ui.exactLink(`打开${i}`).click();
      await expect(panel).toContainText(`source ${ids[i]}`);
    }
    await expect(ui.tabs).toHaveCount(6);
    const activeFile = ui.exactTab(names[2]);
    await expect(activeFile).toHaveAttribute("title", names[2]);
    const filenameColor = await activeFile
      .locator(".file-tab-name")
      .evaluate((el) => getComputedStyle(el).color);
    await expect(ui.exactButton(`关闭 ${names[2]}`).locator("svg")).toHaveCSS(
      "stroke",
      filenameColor,
    );
    await expect(ui.exactButton(`关闭 ${names[2]}`)).toBeInViewport({
      ratio: 1,
    });
    await expectNoOverflow(page);
    await shot(page, `editor-file-tabs-${width}`);
    // Open tabs keep the version already read, even if the Worker file changes.
    const initialReads = [...reads];
    version++;
    await conversation.click();
    await ui.exactLink("打开0").click();
    await expect(ui.tabs).toHaveCount(6);
    const first = ui.exactTab("README.md aaaaaa");
    const second = ui.exactTab("README.md bbbbbb");
    await expect(first).toBeFocused();
    await first.press("ArrowRight");
    await expect(second).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]} v1`);
    expect(reads).toEqual(initialReads);
    await within(panel).button("重新读取").click();
    await expect(panel).toContainText(`source ${ids[1]} v2`);
    await page.goBack();
    await expect(first).toHaveAttribute("aria-selected", "true");
    await page.goForward();
    await expect(second).toHaveAttribute("aria-selected", "true");
    // Closing the first file selects its right neighbour without reopening a duplicate.
    await first.click();
    await first.press("Delete");
    await expect(ui.exactTab("README.md")).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]} v2`);
    expect(reads).toEqual([...initialReads, ids[1]]);
    await conversation.click();
    await ui.exactLink("打开0").click();
    // Closing discarded the tab, but a 304 can still restore its decoded preview.
    await expect(panel).toContainText(`source ${ids[0]} v1`);
    expect(unchanged).toContain(ids[0]);
    await expect(ui.tabs).toHaveCount(6);
    await second.click();
    // Closing an inactive file must not switch the current document.
    await ui.exactButton(`关闭 ${names[2]}`).click();
    await expect(second).toHaveAttribute("aria-selected", "true");
    // The last file has no right neighbour, so closing it selects the file on its left.
    await first.click();
    await expect(first).toHaveAttribute("aria-selected", "true");
    await first.press("Delete");
    const remaining = ui.exactTab("README.md");
    await expect(remaining).toBeFocused();
    await expect(panel).toContainText(`source ${ids[1]}`);
    await ui.exactButton("关闭 README.md").click();
    await expect(conversation).toBeFocused();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(ui.tabs).toHaveCount(3);
    await page.goBack();
    await expect(conversation).toHaveAttribute("aria-selected", "true");
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    expect(page.context().pages()).toHaveLength(1);
  });
}

const reviewFlowchart = `flowchart LR
    A[Submit] --> B{Approved?}
    B -->|Yes| C[Merge]
    B -->|No| A`;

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
    [
      '# Report\n\n~~old~~ ![remote](/external.png) <img src="/external.png">',
      "```js\nconst x = 1;\n```",
      "```mermaid\n" + reviewFlowchart + "\n```",
      "```mermaid\nflowchart LR A --> [\n```",
      "| Name |\n| --- |\n| x |",
    ].join("\n\n"),
  ],
  ["mmd", reviewFlowchart],
  [
    "mermaid",
    reviewFlowchart.replace("flowchart", "graph") +
      '\nclick A "https://example.test/external.png"',
  ],
]) {
  test(`worker file preview renders static ${extension} and preserves source`, async ({
    page,
    ui,
  }) => {
    // Worker-authored files must not initiate requests using the console session.
    const requests: string[] = [];
    // CSP-blocked loads can emit request events but never reach routing.
    await mockJson(page, "**/external.png", (url, route) => {
      requests.push(url.href);
      return route.abort();
    });
    const id = "d".repeat(32);
    const body = `[查看代码](/api/files/${id}#name=example.${extension})`;
    await mockFileMessage(page, body);
    let reads = 0;
    await page.route(`**/api/files/${id}`, (route) => {
      reads++;
      return route.fulfill({ body: content });
    });
    if (extension === "mmd")
      await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/console/#flow/42/conversation");
    await ui.link("查看代码").click();

    const viewer = ui.region("文件查看器");
    const preview = within(viewer).exactButton("预览");
    await expect(preview).toBeVisible();
    const initialReads = reads;
    await preview.click();
    if (extension === "HTML") {
      const frame = viewer.locator("iframe");
      await expect(frame).toHaveAttribute("sandbox", "");
      await expect(frame.contentFrame().getByRole("heading")).toHaveText(
        "Report",
      );
      await expect(frame.contentFrame().locator("title")).toHaveCount(0);
    } else if (extension === "svg") {
      await expect(within(viewer).img("SVG 预览")).toHaveJSProperty(
        "naturalWidth",
        20,
      );
    } else {
      if (extension === "markdown") {
        // Default Markdown elements lose the conversation toolbar and scrollable table in file previews.
        await expect(within(viewer).button("复制代码")).toHaveCount(2);
        await expect(
          viewer.getByLabel("Markdown 表格").getByRole("cell"),
        ).toHaveText("x");
        await expect(viewer.locator("del")).toHaveText("old");
        await expect(viewer.getByRole("alert")).toContainText("无法预览");
        await expect(viewer.locator("pre").last()).toHaveText(
          "flowchart LR A --> [",
        );
        await expect(viewer.locator("img")).toHaveCount(1);
      }
      const diagram = within(viewer).img("Mermaid 流程图");
      await expect
        .poll(() =>
          diagram.evaluate((img: HTMLImageElement) => img.naturalWidth),
        )
        .toBeGreaterThan(0);
      const svg = await diagram.evaluate((img: HTMLImageElement) =>
        decodeURIComponent(img.src),
      );
      for (const label of ["Submit", "Approved?", "Yes", "Merge", "No"])
        expect(svg).toContain(`>${label}<`);
      for (const edge of ["A_B", "B_C", "B_A"])
        expect(svg).toContain(`data-id="L_${edge}_`);
      expect(svg).not.toContain("external.png");
      if (extension === "mmd") {
        const scroll = viewer.getByLabel("流程图滚动区");
        await scroll.press("ArrowRight");
        await expect
          .poll(() => scroll.evaluate((el) => el.scrollLeft))
          .toBeGreaterThan(0);
        await expectNoOverflow(viewer);
      }
    }
    await within(viewer).button("查看源码").click();
    await expect(viewer.getByLabel("文件源码", { exact: true })).toHaveText(
      content,
    );
    expect(requests).toEqual([]);
    expect(reads).toBe(initialReads);
  });
}

test("worker file viewer failure stays in the affected tab", async ({
  page,
  ui,
}) => {
  // A render exception in one document must leave its sibling mounted.
  await mockEditorLinks(
    page,
    ["a".repeat(32), "b".repeat(32)],
    ["ok.txt", "broken.txt"],
  );
  await page.route("**/FileViewer.tsx*", (route) =>
    route.fulfill({
      contentType: "text/javascript",
      body: `export default function Viewer({filename, target}) {
      if (!target) return null;
      if (filename === "broken.txt") throw new Error("render failed");
      return "readable content";
    }`,
    }),
  );
  await page.goto("/console/#flow/42/conversation");
  await ui.exactLink("打开0").click();
  await expect(ui.exactText("readable content")).toBeVisible();
  await ui.exactLink("打开1").click();
  const error = ui.tabpanel.getByRole("alert");
  await expect(error).toContainText("文件查看器打开失败");
  await ui.exactTab("ok.txt").click();
  await expect(error).toBeHidden();
  await expect(ui.exactText("readable content")).toBeVisible();
  await ui.exactTab("broken.txt").click();
  await expect(error).toBeVisible();
});

test("pending worker file reads survive switching tabs and cancel on close", async ({
  page,
  ui,
}) => {
  const ids = ["a".repeat(32), "b".repeat(32)];
  const body = ids
    .map((id, i) => `[文件${i}](/api/files/${id}#name=file-${i})`)
    .join("\n\n");
  await mockFileMessage(page, body);
  const { promise: gate, resolve: release } = deferred();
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
  await ui.exactLink("文件0").click();
  const viewer = ui.region("文件查看器");
  await expect(viewer).toContainText("original response");
  rereading = true;
  const started = page.waitForRequest(`**/api/files/${ids[0]}`);
  await within(viewer).button("重新读取").click();
  const request = await started;
  await expect(viewer.getByRole("status")).toContainText("正在读取文件");
  await ui.exactTab("会话").click();
  await ui.exactLink("文件1").click();
  await expect(ui.fileSource).toHaveText("current response");
  await ui.exactTab("file-0").click();
  await expect(viewer.getByRole("status")).toContainText("正在读取文件");
  expect(request.failure()).toBeNull();
  await ui.button("关闭 file-0").click();
  await expect.poll(() => request.failure()?.errorText).toBeTruthy();
  release();
  await expect.poll(() => completed).toBe(pending);
  expect(pending).toBe(1);
  await expect(ui.fileSource).toHaveText("current response");
  expect(page.context().pages()).toHaveLength(1);
});

async function createSidebarFlow(page: Page) {
  await mockJson(
    page,
    "**/api/flow-targets**",
    pageOf([{ repo: flow.repo, installation_id: 7 }]),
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
    ui,
  }) => {
    await page.clock.install();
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
    // The collapsed two-section rail fits this viewport. Open archived rows to exercise scroll retention.
    const archived = [45, 44, 43].map((id) => ({ ...archivedFlow, id }));
    const { promise: delayedPage, resolve: finishPage } = deferred();
    await mockJson(page, "**/api/flows?**", async (url) => {
      const cursor = url.searchParams.get("cursor");
      cursors.push(cursor);
      if (cursor === "second") await delayedPage;
      const next =
        cursor === null ? "second" : cursor === "second" ? "third" : null;
      return {
        items:
          cursor === null
            ? [...archived, flow]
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
        counts: countsOf({ running: 3, archived: archived.length }),
        next_cursor: next,
        has_more: !!next,
      };
    });
    const { promise: delayedDetail, resolve: finishDetail } = deferred();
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
        await expect(ui.inbox.getByText("第二页")).toBeAttached();
        finishDetail();
      }
      return route.fulfill({
        status: 201,
        json: pageFirst ? { id: created.id } : created,
      });
    });
    await page.goto("/#flow/42/overview");
    const inbox = ui.inbox;
    await ui.archived.locator("summary").click();
    const more = within(inbox).button("更多进行中任务");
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
    await expect(inbox.locator(".flow-tab.active .flow-tab-title")).toHaveText(
      "新增任务",
    );
    await expect(ui.railTabs("running").first()).toContainText(flow.title!);
    await expect(inbox.locator(".count")).toHaveText("4");
    await expect(rail).toHaveJSProperty("scrollTop", 20);
    await transition("review", "2026-10-17T12:02:00Z");
    finishPage();
    finishDetail();
    await expect(inbox.getByText("第二页")).toBeVisible();
    await page.clock.fastForward(2000);
    await more.click();
    await expect(inbox.getByText("第三页")).toBeVisible();
    await expect(ui.railTabs("running").locator(".flow-tab-title")).toHaveText([
      flow.title!,
      "第二页",
      "第三页",
    ]);
    await expect(ui.railTabs("review").locator(".flow-tab-title")).toHaveText(
      "新增任务",
    );
    await expect(inbox.locator(".count")).toHaveText("4");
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
    ui,
  }) => {
    // The old cursor excludes 91. Only the in-flight detail read can supply its card.
    const created = { ...blockedFlow, id: 91, title: "补全的任务" };
    const { promise: delayed, resolve: finish } = deferred();
    let reads = 0;
    await mockJson(page, /\/api\/flows$/, { ...created, ...incomplete }, 201);
    await page.route("**/api/flows/91", async (route) => {
      reads++;
      await delayed;
      return route.fulfill({ json: created });
    });
    await page.goto("/#flow/42/overview");
    const original = ui.railTabs("running");
    await expect(original).toBeVisible();
    await createSidebarFlow(page);
    await expect.poll(() => reads).toBe(1);
    const inbox = ui.inbox;
    await expect(inbox.locator(".count")).toHaveText("1");
    await original.click();
    await expect(page).toHaveURL(/#flow\/42\//);
    await expect(original).toHaveAttribute("aria-current", "page");
    finish();
    await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
      created.title,
    );
    await expect(inbox.locator(".count")).toHaveText("2");
    expect(reads).toBe(1);
  });
}

test("creation is counted once when an overlapping first page already includes it in totals", async ({
  page,
  ui,
}) => {
  // An initial snapshot can finish during POST with 50 newer matching IDs ahead of this Flow.
  const created = { ...blockedFlow, id: 91, title: "首屏以外" };
  const cursors: (string | null)[] = [];
  const { promise: delayed, resolve: finish } = deferred();
  await mockJson(page, "**/api/flows?**", async (url) => {
    const cursor = url.searchParams.get("cursor");
    cursors.push(cursor);
    if (!cursor) await delayed;
    return {
      items: cursor
        ? [created]
        : Array.from({ length: 50 }, (_, i) => ({ ...flow, id: 141 - i })),
      counts: { running: 50, queued: 0, review: 0, blocked: 1, archived: 0 },
      next_cursor: cursor ? null : "below-92",
      has_more: !cursor,
    };
  });
  await mockJson(page, "**/api/flows/91", created);
  await page.route(/\/api\/flows$/, async (route) => {
    finish();
    await expect(page.locator(".rail-inbox .count")).toHaveText("51");
    return route.fulfill({ status: 201, json: created });
  });
  await page.goto("/#flow/42/overview");
  await expect.poll(() => cursors).toEqual([null]);
  await createSidebarFlow(page);
  const inbox = ui.inbox;
  await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
    created.title,
  );
  await expect(inbox.locator(".count")).toHaveText("51");
  const more = within(inbox).button("更多受阻任务");
  await more.click();
  await expect(more).toHaveCount(0);
  await expect(ui.railTabs("blocked").locator(".flow-tab-title")).toHaveText(
    created.title,
  );
  await expect(inbox.locator(".count")).toHaveText("51");
  expect(cursors).toEqual([null, "below-92"]);
});

test("the status line ends with 5h and weekly quota on desktop and mobile", async ({
  page,
  ui,
}) => {
  await page.clock.install({ time: new Date(2099999970 * 1000) });
  const weekly = {
    used_percent: 64,
    window_minutes: 10080,
    resets_at: 2100000000,
  };
  const update = {
    quota_key: "codex:worker-1",
    attempt_id: 73,
    tokens: {
      input_tokens: 28209448,
      cached_input_tokens: 28003840,
      output_tokens: 50766,
      reasoning_output_tokens: 6737,
      total_tokens: 28260214,
    },
    windows: [
      weekly,
      { used_percent: 12, window_minutes: 300, resets_at: 2100050000 },
    ],
  };
  const streams = new Set<string>();
  page.on("request", (request) => {
    if (request.resourceType() === "eventsource")
      streams.add(new URL(request.url()).pathname);
  });
  await page.route(
    "**/api/flow-events",
    (route) =>
      route.fulfill({
        contentType: "text/event-stream",
        body: `event: ready\ndata: {}\n\nevent: agent.usage.v1\ndata: ${JSON.stringify(update)}\n\n`,
      }),
    { times: 1 },
  );
  await page.goto("/#flow/42/conversation");
  const line = ui.statusLine;
  const usage = line.locator(".agent-usage");
  await expect(usage).toHaveText(["5h 12%", "周 64%"]);
  await expect(usage.first()).toHaveAccessibleName("Codex 5 小时额度已用 12%");
  await expect(usage.last()).toHaveAccessibleName("Codex 周额度已用 64%");
  for (const [index, percent] of [12, 64].entries()) {
    await expect(usage.nth(index).locator("circle").last()).toHaveAttribute(
      "stroke-dasharray",
      `${percent} 100`,
    );
  }
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 844 });
    // Check visual order on both layouts, including the scrollable mobile row.
    await usage.last().scrollIntoViewIfNeeded();
    const links = await line.locator(".links").boundingBox();
    const short = await usage.first().boundingBox();
    const week = await usage.last().boundingBox();
    expect(links!.x + links!.width).toBeLessThanOrEqual(short!.x);
    expect(short!.x + short!.width).toBeLessThanOrEqual(week!.x);
    await expect(usage.first()).toBeInViewport({ ratio: 1 });
    await expect(usage.last()).toBeInViewport({ ratio: 1 });
    await expectNoOverflow(page);
    await shot(line, `agent-usage-${width}`);
    const total = within(line).button(/会话累计 28,260,214 Token/);
    await expect(total).toHaveText("28.26M");
    await total.click();
    const details = page.locator(".token-details");
    await expect(details).toBeInViewport({ ratio: 1 });
    await expect(details.locator("dd")).toHaveText([
      "28,209,448",
      "28,003,840",
      "50,766",
      "6,737",
      "28,260,214",
    ]);
    await shot(details, `attempt-tokens-${width}`);
    await page.keyboard.press("Escape");
    await expect(details).toBeHidden();
  }
  await page.clock.fastForward(31_000);
  await expect(usage).toHaveText(["5h 12%", "周 —"]);
  await expect(usage.last()).toHaveAccessibleName("Codex 周额度暂无数据");
  await expect(usage.last().locator("circle")).toHaveCount(1);
  await shot(line, "agent-usage-expired");
  expect([...streams]).toEqual(["/api/flow-events"]);
});

test("Agy shows session totals and the matching model quota after reconnect", async ({
  page,
  ui,
}) => {
  // Opening the Flow and the ready event can finish in either order.
  await mockJson(page, /\/api\/flows\/42(?:\?sync=false)?$/, {
    ...flow,
    current_attempt_coding_agent: "agy",
  });
  const ready = {
    agent_usage: {
      "codex:worker-1": [
        { window_minutes: 300, used_percent: 93, resets_at: null },
      ],
      "agy-gemini:worker-1": [
        { window_minutes: 300, used_percent: 0, resets_at: null },
        { window_minutes: 10080, used_percent: 55, resets_at: 2100000000 },
      ],
    },
    attempt_usage: {
      73: {
        quota_key: "agy-gemini:worker-1",
        tokens: {
          input_tokens: 220,
          cached_input_tokens: 200,
          output_tokens: 6,
          reasoning_output_tokens: null,
          total_tokens: 226,
        },
      },
    },
  };
  await page.route("**/api/flow-events", (route) =>
    route.fulfill({
      contentType: "text/event-stream",
      body: `event: ready\ndata: ${JSON.stringify(ready)}\n\n`,
    }),
  );
  await page.goto("/#flow/42/conversation");
  const line = ui.statusLine;
  const rings = line.locator(".agent-usage");
  await expect(rings.first()).toHaveAccessibleName(
    "Antigravity 5 小时额度已用 0%",
  );
  await expect(rings).toHaveText(["5h 0%", "周 55%"]);
  for (const width of [1440, 390]) {
    await page.setViewportSize({ width, height: 844 });
    await rings.last().scrollIntoViewIfNeeded();
    await shot(line, `agy-usage-${width}`);
    await within(line)
      .button(/会话累计 226 Token/)
      .click();
    await expect(page.locator(".token-details dd")).toHaveText([
      "220",
      "200",
      "6",
      "—",
      "226",
    ]);
    await page.keyboard.press("Escape");
  }
});

for (const width of [1440, 390]) {
  test(`worker file Markdown navigation, math and safe HTML at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const id = "e".repeat(32),
      related = "a".repeat(32);
    await mockEditorLinks(page, [id], ["guide.md"]);
    const body = [
      "# 使用指南",
      "[下一节](#示例-1) · [网站](https://example.org) · [相对文档](./readme.md#目的地)",
      "行内公式 $x^2$ 和脚注[^a]，再次引用[^a]。",
      "$$\n\\frac{a}{b} = c\n$$",
      "<details><summary>查看详情</summary>H<sub>2</sub>O <sup>2</sup></details>",
      ...["NOTE", "TIP", "WARNING", "IMPORTANT", "CAUTION"].map(
        (type) => `> [!${type}]\n> 支持 **Markdown** 格式。`,
      ),
      "## 示例",
      "## 示例",
      '<script>alert(1)</script><iframe src="/unsafe"></iframe><a href="javascript:alert(1)">危险</a>',
      '<img src="data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC" alt="小图" onload="alert(1)">',
      `[已登记文件](/api/files/${related}#name=readme.md) ![相对图片](pic.png)`,
      `![工作区图片](/api/files/${"b".repeat(32)}#name=pic.png) ![矢量图](/api/files/${"c".repeat(32)}#name=chart.svg) ![失效图片](https://example.org/missing.png)`,
      "[^a]: 参考说明",
    ].join("\n\n");
    await page.route(`**/api/files/${id}`, (route) => route.fulfill({ body }));
    const unexpected: string[] = [];
    page.on("request", (request) => {
      if (
        /\/(markdown-links|pic\.png|readme\.md)$/.test(
          new URL(request.url()).pathname,
        )
      )
        unexpected.push(request.url());
    });
    await page.route(`**/api/files/${related}`, (route) =>
      route.fulfill({ body: "# 另一个文件\n\n## 目的地" }),
    );
    await page.route("**/api/files/" + "c".repeat(32), (route) =>
      route.fulfill({
        body: '<svg xmlns="http://www.w3.org/2000/svg" width="23" height="4" onload="alert(1)"/>',
      }),
    );
    await page.route("https://example.org/missing.png", (route) =>
      route.abort(),
    );
    await page.route("**/api/files/" + "b".repeat(32), (route) =>
      route.fulfill({
        body: Buffer.from(
          "iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjdAAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC",
          "base64",
        ),
      }),
    );
    await page.goto("/console/#flow/42/conversation");
    await ui.link("打开0").click();
    const viewer = ui.region("文件查看器");
    await within(viewer).exactButton("预览").click();
    const doc = viewer.locator(".file-markdown");
    await expect(doc.locator(".katex")).toHaveCount(2);
    await expect(doc.locator(".katex-display")).toHaveCount(1);
    await expect(doc.locator(".markdown-alert strong")).toHaveCount(5);
    await expect(
      doc.locator('script,iframe,[onload],a[href^="javascript:"]'),
    ).toHaveCount(0);
    await expect(doc.getByRole("link", { name: "网站" })).toHaveAttribute(
      "rel",
      "noopener noreferrer",
    );
    await expect(doc.getByRole("img", { name: "小图" })).toHaveJSProperty(
      "naturalWidth",
      2,
    );
    await expect(doc.getByRole("img", { name: "工作区图片" })).toHaveJSProperty(
      "naturalWidth",
      2,
    );
    await expect(doc.getByRole("img", { name: "矢量图" })).toHaveJSProperty(
      "naturalWidth",
      23,
    );
    await expect(doc.getByText("失效图片", { exact: true })).toBeVisible();
    await doc.getByText("查看详情").click();
    await expect(doc.locator("sub")).toHaveText("2");
    await doc.getByText("目录", { exact: true }).press("Enter");
    const toc = doc.getByRole("navigation", { name: "文档目录" });
    await expect(toc.getByRole("link")).toHaveCount(3);
    await expectNoOverflow(viewer);
    await shot(page, `markdown-preview-${width}`);
    const url = page.url();
    const second = doc.getByRole("heading", { name: /示例/ }).last();
    await toc.getByText("示例").last().click();
    await expect(second).toBeFocused();
    await doc.getByText("下一节").click();
    await expect(second).toBeFocused();
    const ref = doc.locator("[data-footnote-ref]").last();
    await ref.click();
    await expect(doc.locator(".footnotes li")).toBeFocused();
    await doc.locator("[data-footnote-backref]").last().click();
    await expect(ref).toBeFocused();
    expect(page.url()).toBe(url);
    await expect(doc.getByText("相对文档")).toBeVisible();
    await expect(doc.getByRole("link", { name: "相对文档" })).toHaveCount(0);
    await expect(doc.getByText("相对图片")).toBeVisible();
    await doc.getByText("已登记文件").click();
    await expect(page.getByRole("tab", { name: /readme.md/ })).toHaveAttribute(
      "aria-selected",
      "true",
    );
    expect(unexpected).toEqual([]);
  });
}

test("archive descendants previews external waiters and requires fresh confirmation", async ({
  page,
  ui,
}) => {
  await mockFlows(page, () => [blockedFlow]);
  let confirmations = 0;
  let single = 0;
  let version = 1;
  const targets = [
    {
      flow_id: 42,
      attempt_id: 73,
      title: "当前任务",
      state: "blocked",
      reasons: ["root"],
      sources: [],
    },
    {
      flow_id: 43,
      attempt_id: 74,
      title: "活跃子孙",
      state: "running",
      reasons: ["descendant"],
      sources: [],
      pr_number: 88,
    },
    {
      flow_id: 44,
      attempt_id: 75,
      title: "外部等待",
      state: "queued",
      reasons: ["dependency"],
      sources: [43],
    },
  ];
  await page.route("**/api/flows/42/archive/preview", (route) =>
    route.fulfill({
      json: {
        scope: String(version),
        targets,
        skipped: [{ flow_id: 45, reason: "archived" }],
        external_dependencies: [
          { upstream_id: 43, downstream_id: 44, effect: "cancelled" },
        ],
      },
    }),
  );
  await page.route("**/api/flows/42/archive", (route) => {
    if (!route.request().postDataJSON().include_descendants) {
      expect(route.request().postDataJSON()).toEqual({
        expected_attempt_id: 73,
        reason: "abandoned",
        summary: "",
      });
      single++;
      return route.fulfill({
        status: 409,
        json: { detail: "archive_rejected" },
      });
    }
    expect(route.request().postDataJSON()).toEqual({
      expected_attempt_id: 73,
      reason: "abandoned",
      summary: "",
      include_descendants: true,
      scope: String(version),
    });
    if (++confirmations === 1) {
      version++;
      return route.fulfill({
        status: 409,
        json: { detail: "archive_scope_changed" },
      });
    }
    return route.fulfill({
      json: {
        results: targets.map((t) => ({
          ...t,
          lifecycle: t.flow_id === 43 ? "finalizing" : "archived",
          archive_reason: "abandoned",
        })),
      },
    });
  });
  await page.goto("/#flow/42/overview");
  const open = async () => {
    await ui.exactButton("归档范围").click();
    await page.getByRole("menuitem", { name: "同时归档活跃子孙…" }).click();
  };
  await open();
  const dialog = ui.namedDialog("归档当前和活跃子孙");
  await expect(ui.exactButton("关闭归档清单")).toHaveText("Esc");
  await expect(dialog).toContainText("树外等待者也将取消");
  await expect(dialog).toContainText("跳过 #45");
  await expect(dialog).toContainText("PR #88");
  await ui.exactButton("关闭归档清单").click();
  expect(confirmations).toBe(0);
  expect(single).toBe(0);
  await ui.exactButton("归档").click();
  await expect.poll(() => single).toBe(1);
  // Keep both actions reachable when a long title fills the mobile viewport.
  await page.setViewportSize({ width: 390, height: 640 });
  targets[1].title = "LongFlowTitle".repeat(150);
  await open();
  await expect(dialog).toContainText(targets[1].title);
  await expect(ui.exactButton("确认归档")).toBeInViewport({ ratio: 1 });
  await expect(ui.exactButton("关闭归档清单")).toBeInViewport({ ratio: 1 });
  await ui.exactButton("确认归档").click();
  await expect(dialog).toContainText("影响范围已变化");
  expect(confirmations).toBe(1);
  await ui.exactButton("确认归档").click();
  const results = ui.namedDialog("归档结果");
  await expect(results).toContainText("收尾中");
  await expect(results).toContainText("已归档");
  expect(confirmations).toBe(2);
});

test("archive scope shows ordinary cancellation effects without descendants", async ({
  page,
  ui,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockFlows(page, () => [blockedFlow]);
  let writes = 0;
  await page.route("**/api/flows/42/archive", (route) => {
    expect(route.request().postDataJSON()).toEqual({
      expected_attempt_id: 73,
      reason: "abandoned",
      summary: "",
    });
    writes++;
    return route.fulfill({ json: archivedFlow });
  });
  await page.route("**/api/flows/42/archive/preview", (route) =>
    route.fulfill({
      json: {
        scope: "unused",
        targets: [
          {
            flow_id: 42,
            attempt_id: 73,
            title: "当前",
            state: "blocked",
            reasons: ["root"],
            sources: [],
          },
          {
            flow_id: 44,
            attempt_id: 75,
            title: "树外任务",
            state: "queued",
            reasons: ["dependency"],
            sources: [42],
          },
        ],
        external_dependencies: [
          { upstream_id: 42, downstream_id: 44, effect: "cancelled" },
        ],
        skipped: [],
      },
    }),
  );
  await page.goto("/#flow/42/overview");
  await ui.exactButton("归档范围").click();
  await page.getByRole("menuitem", { name: "同时归档活跃子孙…" }).click();
  const dialog = ui.namedDialog("归档当前和活跃子孙");
  await expect(dialog).toContainText("没有活跃子孙");
  await expect(dialog).toContainText("#44 依赖 #42");
  await expect(ui.exactButton("确认归档")).toHaveCount(0);
  await page.keyboard.press("Escape");
  expect(writes).toBe(0);
  await ui.exactButton("归档").click();
  await expect.poll(() => writes).toBe(1);
});

test("dismissing a pending archive preview releases the primary action", async ({
  page,
  ui,
}) => {
  await mockFlows(page, () => [blockedFlow]);
  const { promise, resolve } = deferred();
  await page.route("**/api/flows/42/archive/preview", async (route) => {
    await promise;
    return route.abort();
  });
  await page.goto("/#flow/42/overview");
  const menu = ui.exactButton("归档范围");
  await menu.click();
  const request = page.waitForRequest("**/api/flows/42/archive/preview");
  await page.getByRole("menuitem", { name: "同时归档活跃子孙…" }).click();
  await request;
  try {
    await page.keyboard.press("Escape");
    await expect(ui.exactButton("归档")).toBeEnabled({ timeout: 1500 });
    await expect(menu).toBeFocused();
  } finally {
    resolve();
  }
});

test("a concurrent archive keeps the original results when the root reopens", async ({
  page,
  ui,
}) => {
  let current = blockedFlow;
  const child = { ...archivedFlow, id: 43, current_attempt_id: 74 };
  await mockFlows(page, () => [current, child]);
  let confirmed = false;
  const conflict = { status: 409, json: { detail: "archive_scope_changed" } };
  await page.route("**/api/flows/42/archive/preview", (route) =>
    route.fulfill(
      confirmed
        ? conflict
        : {
            json: {
              scope: "first",
              targets: [
                {
                  flow_id: 42,
                  attempt_id: 73,
                  title: "原始任务",
                  state: "blocked",
                  reasons: ["root"],
                  sources: [],
                },
                {
                  flow_id: 43,
                  attempt_id: 74,
                  title: "子任务",
                  state: "running",
                  reasons: ["descendant"],
                  sources: [],
                },
              ],
              skipped: [],
              external_dependencies: [],
            },
          },
    ),
  );
  await page.route("**/api/flows/42/archive", (route) => {
    confirmed = true;
    current = {
      ...current,
      current_attempt_id: 75,
      state_version: current.state_version + 1,
    };
    return route.fulfill(conflict);
  });
  await page.goto("/#flow/42/overview");
  await ui.exactButton("归档范围").click();
  await page.getByRole("menuitem", { name: "同时归档活跃子孙…" }).click();
  await ui.exactButton("确认归档").click();
  const dialog = ui.namedDialog("归档结果");
  await expect(dialog).toContainText("轮次已变");
  await expect(dialog).toContainText("#43 子任务");
  await expect(ui.exactButton("刷新归档结果")).toBeEnabled();
  await expect(ui.exactButton("确认归档")).toHaveCount(0);
});

for (const width of [1440, 390]) {
  test(`Codex task progress follows conversation reads at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 844 });
    const owner = {
      attempt_id: flow.current_attempt_id,
      metadata: {
        attempt_id: flow.current_attempt_id,
      },
    };
    const items = [
      workerMsg("intro", "正在检查输入校验，并核对历史记录。", owner),
    ];
    type Step = { title: string; status: string; children?: Step[] };
    function append(
      key: string,
      steps: Step[],
      counts = {
        done: steps.filter((s) => s.status === "done").length,
        total: steps.length,
      },
    ) {
      items.push(
        toolCall(key, "update_steps", JSON.stringify({ steps }), owner),
        toolResult(
          key + "-result",
          JSON.stringify({
            changed: true,
            ...counts,
          }),
          key,
          owner,
        ),
      );
    }
    const steps = [
      { title: "复现输入错误", status: "done" },
      { title: "修复解析逻辑", status: "in_progress" },
      { title: "运行回归测试", status: "pending" },
    ];
    append("initial", steps);
    let reads = 0;
    await mockActivity(page, (url) => {
      reads++;
      return activityPageAt(cursorOffset(url), items);
    });
    await page.goto("/#flow/42/conversation");
    const panel = ui.region("任务进度");
    const toggle = panel.getByRole("button");
    await expect(toggle).toContainText("1/3");
    const initialReads = reads;
    await expect(toggle).toHaveAttribute("aria-expanded", String(width > 760));
    if (width <= 760) await toggle.click();
    await expect(panel.getByText("修复解析逻辑")).toBeVisible();
    const input = page.getByRole("textbox", { name: "补充要求" });
    await input.fill("请保留原有行为");
    expect((await panel.boundingBox())!.y).toBeLessThan(
      (await input.boundingBox())!.y,
    );
    await stillShot(page, `steps-expanded-${width}`);
    await toggle.focus();
    await page.keyboard.press("Enter");
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(toggle).toContainText("修复解析逻辑");
    expect(reads).toBe(initialReads);
    items.push(workerMsg("resume", "继续修复", { ...owner, author: "user" }));
    await refreshWorkspace(page);
    await expect(toggle).toContainText("1/3");
    await expect(toggle).toContainText("修复解析逻辑");
    steps[1].status = "done";
    steps[2].status = "in_progress";
    append("next", steps);
    await refreshWorkspace(page);
    await expect(toggle).toContainText("2/3");
    await expect(toggle).toContainText("运行回归测试");
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(input).toHaveValue("请保留原有行为");
    await stillShot(page, `steps-collapsed-${width}`);
    append(
      "nested",
      [
        steps[0],
        steps[1],
        {
          ...steps[2],
          children: [
            { title: "确认合法输入可保存", status: "done" },
            { title: "验证空值被拒绝", status: "in_progress" },
          ],
        },
      ],
      { done: 3, total: 5 },
    );
    await refreshWorkspace(page);
    await expect(toggle).toContainText("3/5");
    await expect(toggle).toContainText("验证空值被拒绝");
    await toggle.click();
    const child = panel.getByText("验证空值被拒绝");
    await expect(child).toBeInViewport();
    expect((await child.boundingBox())!.x).toBeGreaterThan(
      (await panel.getByText("运行回归测试").boundingBox())!.x,
    );
    await expectNoOverflow(page);
    await stillShot(page, `steps-nested-${width}`);
    append(
      "complete",
      steps.map((s) => ({ ...s, status: "done" })),
    );
    await refreshWorkspace(page);
    await expect(toggle).toContainText("全部完成");
    await toggle.click();
    await expect(toggle).toHaveAttribute("aria-expanded", "true");
    append("clear", []);
    await refreshWorkspace(page);
    await expect(panel).toHaveCount(0);
    await expectNoOverflow(page);
  });
}

test("Codex task progress reads the pinned remainder and scrolls only its checklist", async ({
  page,
  ui,
}) => {
  const attempt_id = flow.current_attempt_id;
  const owner = {
    attempt_id,
    metadata: { attempt_id },
  };
  const steps = Array.from({ length: 8 }, (_, i) => ({
    title: i === 0 ? "检查".repeat(1050) : "任务 " + i,
    status:
      i === 7
        ? "in_progress"
        : i === 6
          ? "failed"
          : i === 5
            ? "skipped"
            : "done",
  }));
  const body = JSON.stringify({ steps });
  const { promise: pending, resolve: release } = deferred();
  await mockContent(page, async (url) => {
    await pending;
    const offset = Number(url.searchParams.get("offset"));
    return contentPage("long", body.slice(offset), { total: body.length });
  });
  await mockSplitActivity(
    page,
    [
      toolCall("long", "update_steps", body.slice(0, 2000), {
        ...owner,
        body_length: body.length,
      }),
      toolResult(
        "result",
        '{"changed":true,"done":5,"total":8}',
        "long",
        owner,
      ),
    ],
    1,
    "split",
  );
  await page.goto("/#flow/42/conversation");
  const panel = ui.region("任务进度");
  const input = page.getByRole("textbox", { name: "补充要求" });
  await input.fill("继续检查");
  await expect(panel).toHaveCount(0);
  release();
  await expect(panel.getByText("任务 7")).toBeInViewport();
  await expect(input).toBeFocused();
  await expect(input).toHaveValue("继续检查");
  await expect(panel.getByText("已跳过")).toBeVisible();
  await expect(panel.getByText("失败")).toBeVisible();
  await expect(panel.getByRole("button")).toContainText("5/8");
  await expectNoOverflow(page);
  await stillShot(page, "steps-long");
  await page.setViewportSize({ width: 390, height: 844 });
  await expectNoOverflow(page);
  await stillShot(page, "steps-long-390");
});

async function selectForNote(source: Locator) {
  await source.evaluate((el) => {
    const range = document.createRange();
    range.selectNodeContents(el);
    const selection = document.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
  });
}

for (const width of [1440, 390]) {
  test(`worker file annotations relocate a later source group and reject stale text at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const id = "c".repeat(32);
    await mockEditorLinks(page, [id], ["notes.txt"]);
    let body = "第一段\n".repeat(200) + "最后一行";
    await page.route("**/api/files/*", (route) => route.fulfill({ body }));
    await page.goto("/console/#flow/42/conversation");
    await ui.exactLink("打开0").click();
    const root = page
      .locator("[data-scroll-root]")
      .filter({ has: ui.fileSource });
    await root.evaluate((node) => (node.scrollTop = node.scrollHeight));
    const last = ui.fileSource.getByText("最后一行", { exact: true });
    await expect(last).toBeVisible();
    await last.scrollIntoViewIfNeeded();
    await selectForNote(last);
    await ui.exactButton("为选区写批注").click();
    await page.getByLabel("批注内容", { exact: true }).fill("请解释这一行");
    const inline = ui.form("添加行内批注");
    expect((await inline.boundingBox())!.x).toBeGreaterThanOrEqual(
      (await last.boundingBox())!.x,
    );
    await stillShot(page, `annotations-source-${width}`);
    await ui.exactButton("暂存批注").click();
    await ui.exactButton("关闭 notes.txt").click();
    await page.getByRole("tab", { name: /^批注/ }).click();
    await ui.exactButton("定位原文：L201").click();
    await expect(last).toBeInViewport();
    await expect(ui.exactButton("查看批注：请解释这一行")).toBeInViewport();
    body = body.replace("最后一行", "已经修改");
    await ui.exactButton("重新读取").click();
    await expect(page.getByText("未找到原文，请核对文件内容")).toBeVisible();
    await expect(ui.exactButton("查看批注：请解释这一行")).toHaveCount(0);
    if (width === 390) await page.getByRole("tab", { name: /^批注/ }).click();
    await page.getByLabel("批注补充说明").fill("a".repeat(16000));
    await expect(ui.exactButton("提交批注")).toBeDisabled();
    await expect(page.getByText(/打包后超过/)).toBeVisible();
    await ui.exactButton("删除批注").click();
    await expect(ui.exactTab("会话")).toHaveAttribute("data-state", "active");
    await expect(page.getByRole("tab", { name: /^批注/ })).toHaveCount(0);
  });

  test(`worker file annotations batch across tabs and survive a lost response at ${width}px`, async ({
    page,
    ui,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const errors = collectPageErrors(page);
    const ids = ["c".repeat(32), "d".repeat(32)];
    await mockEditorLinks(page, ids, ["plan.md", "app.ts"]);
    await page.route("**/api/files/*", (route) =>
      route.fulfill({
        body: route.request().url().endsWith(ids[0])
          ? "# 实施方案\n\n## 存储层\n\n新增**数据库**表。\n\n## 接口层\n\n沿用现有的任务提交接口。"
          : "// 源码\nconst value = 12;\nexport { value };",
      }),
    );
    const bodies: {
      instruction: string;
      request_id: string;
      images?: string[];
    }[] = [];
    await page.route("**/api/flows/42/agent-tasks", (route) => {
      bodies.push(route.request().postDataJSON());
      return bodies.length === 1
        ? route.abort("failed")
        : route.fulfill({ json: flowDetail });
    });
    await page.goto("/console/#flow/42/conversation");
    const ordinary = page.getByRole("textbox", { name: "补充要求" });
    await ordinary.fill("会话未发送");
    const notes = page.getByRole("tab", { name: /^批注/ });
    await expect(notes).toHaveCount(0);
    async function add(
      source: Locator,
      next: Locator,
      text: string,
      kind: string,
    ) {
      const before = (await next.boundingBox())!.y;
      await selectForNote(source);
      const plus = ui.exactButton("为选区写批注");
      await expect(plus).toBeVisible();
      const line = (await source.boundingBox())!;
      const gutter = (await plus.boundingBox())!;
      expect(gutter.y + gutter.height / 2).toBeGreaterThanOrEqual(line.y);
      expect(gutter.y + gutter.height / 2).toBeLessThanOrEqual(
        line.y + line.height,
      );
      if (kind === "markdown")
        await stillShot(page, `annotations-selection-${width}`);
      await plus.click();
      const inline = ui.form("添加行内批注");
      const input = inline.getByLabel("批注内容");
      await expect(input).toBeFocused();
      const header = inline.locator("header");
      await expect(header).toContainText(
        kind === "markdown" ? "plan.md" : "app.ts",
      );
      if (kind === "code") {
        await expect(header).toContainText("L2");
        expect((await inline.boundingBox())!.x).toBeGreaterThanOrEqual(line.x);
      }
      const cancel = header.getByRole("button", { name: "取消批注" });
      await expect(cancel).toHaveAttribute("title", "取消批注");
      await expect(cancel).toHaveText("");
      await expect(cancel.locator("svg")).toBeVisible();
      const submit = inline.getByRole("button", { name: "暂存批注" });
      await expect(submit).toContainText("暂存批注");
      await expect(submit).toHaveAttribute("title", /在「批注」页签统一提交/);
      await expect(submit.locator("kbd")).toBeVisible({
        visible: width === 1440,
      });
      await expect(submit).toBeDisabled();
      await expect(
        inline.getByRole("button", { name: "添加图片" }),
      ).toHaveCount(0);
      await expect(input).toHaveCSS("border-top-width", "0px");
      const title = (await header.boundingBox())!;
      expect((await input.boundingBox())!.y).toBeGreaterThanOrEqual(
        title.y + title.height,
      );
      if (kind === "code") {
        await cancel.click();
        await expect(inline).toHaveCount(0);
        await selectForNote(source);
        await plus.click();
      } else {
        await stillShot(page, `annotations-empty-${width}`);
      }
      const startHeight = (await input.boundingBox())!.height;
      await input.fill("多行意见\n".repeat(6));
      await expect
        .poll(async () => (await input.boundingBox())!.height)
        .toBeGreaterThan(startHeight);
      await expect
        .poll(async () => {
          const box = (await inline.boundingBox())!;
          return (await next.boundingBox())!.y >= box.y + box.height;
        })
        .toBe(true);
      await input.fill(text);
      await expect(submit).toBeEnabled();
      await expect(submit).toHaveCSS("background-color", "rgba(0, 0, 0, 0)");
      await expect
        .poll(async () => {
          const box = (await inline.boundingBox())!;
          const after = (await next.boundingBox())!;
          return box.y >= line.y + line.height && after.y >= box.y + box.height;
        })
        .toBe(true);
      await expectNoOverflow(page);
      await stillShot(page, `annotations-${kind}-${width}`);
      if (kind === "markdown") {
        await input.press("Escape");
        await expect(inline).toHaveCount(0);
        await expect(notes).toHaveCount(0);
        await selectForNote(source);
        await plus.click();
        await input.fill(text);
        await input.press("Control+Enter");
      } else await ui.exactButton("暂存批注").click();
      await expect.poll(async () => (await next.boundingBox())!.y).toBe(before);
      expect(bodies).toHaveLength(0);
      await expect(ui.exactButton("查看批注：" + text)).toBeVisible();
      await expect
        .poll(() => page.evaluate(() => CSS.highlights.get("file-note")?.size))
        .toBeGreaterThan(0);
    }
    await ui.exactLink("打开0").click();
    await ui.exactButton("预览").click();
    await add(
      page.locator(".file-markdown p").first(),
      page.getByRole("heading", { name: /接口层/ }),
      "为什么需要新表？",
      "markdown",
    );
    await expect(notes).toHaveText("批注 1");
    await ui.exactButton("关闭 plan.md").click();
    await ui.exactLink("打开1").click();
    await add(
      page.locator(".code-line-text").nth(1),
      page.locator(".code-line-text").nth(2),
      "改为 24",
      "code",
    );
    await ui.exactButton("查看批注：改为 24").click();
    await expect(notes).toHaveAttribute("data-state", "active");
    await expect(page.locator(".note-row").last()).toBeFocused();
    await expect(notes).toHaveText("批注 2");
    await ui.exactButton("编辑批注").last().click();
    await page.getByLabel("编辑批注内容").fill("改为 36");
    await ui.exactButton("保存").click();
    await page.getByLabel("批注补充说明").fill("按顺序处理");
    await ui.exactButton("定位原文：Markdown 预览").click();
    await expect(ui.exactButton("查看批注：为什么需要新表？")).toBeInViewport();
    if (width === 390) await notes.click();
    await expectNoOverflow(page);
    await stillShot(page, `annotations-${width}`);
    const composer = ui.form("提交文件批注");
    const extra = composer.getByLabel("批注补充说明");
    const height = (await extra.boundingBox())!.height;
    await composer
      .getByRole("button", { name: "调整输入框高度" })
      .press("ArrowUp");
    await expect
      .poll(async () => (await extra.boundingBox())!.height)
      .toBeGreaterThan(height);
    const png = await page.evaluate(() =>
      document.createElement("canvas").toDataURL(),
    );
    await composer.locator('input[type="file"]').setInputFiles({
      name: "说明.png",
      mimeType: "image/png",
      buffer: Buffer.from(png.split(",")[1], "base64"),
    });
    await expect(
      composer.getByRole("button", { name: "移除 说明.png" }),
    ).toBeVisible();
    await extra.press("Control+Enter");
    await expect(ui.exactButton("重试提交")).toBeEnabled();
    await expect(page.getByLabel("批注补充说明")).toHaveValue("按顺序处理");
    await stillShot(page, `annotations-error-${width}`);
    await ui.exactButton("重试提交").click();
    await expect(notes).toHaveCount(0);
    await expect(ordinary).toHaveValue("会话未发送");
    expect(bodies).toHaveLength(2);
    expect(bodies[0]).toEqual(bodies[1]);
    expect(bodies[0].images).toEqual([png]);
    for (const part of [
      "plan.md",
      ids[0],
      "新增数据库表。",
      "为什么需要新表？",
      "app.ts",
      ids[1],
      "L2",
      "const value = 12;",
      "改为 36",
      "按顺序处理",
    ])
      expect(bodies[0].instruction).toContain(part);
    expect(errors).toEqual([]);
  });
}
