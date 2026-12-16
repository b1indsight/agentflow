import type { Phase } from "../types";
import { test as base, type Locator, type Page } from "@playwright/test";

/** Scope common accessible selectors to a page, dialog or row. */
export function within(root: Page | Locator) {
  const named =
    (role: Parameters<Page["getByRole"]>[0], exact = false) =>
    (name: string | RegExp) =>
      root.getByRole(role, { name, exact });
  return {
    button: named("button"),
    exactButton: named("button", true),
    tab: named("tab"),
    exactTab: named("tab", true),
    link: named("link"),
    exactLink: named("link", true),
    region: named("region"),
    exactRegion: named("region", true),
    heading: named("heading"),
    exactHeading: named("heading", true),
    img: named("img"),
    option: named("option"),
    combobox: named("combobox"),
    namedDialog: named("dialog"),
    form: named("form"),
    exactText: (text: string | RegExp) => root.getByText(text, { exact: true }),
  };
}

function consoleLocators(page: Page) {
  const executionSummary = page.locator(".execution-summary");
  return {
    ...within(page),
    railTabs: (phase: Phase) =>
      page.locator(`.rail-group.phase-${phase} .flow-tab`),
    railCount: (phase: Phase) =>
      page.locator(`.rail-group.phase-${phase} .count`),
    cards: (phase: Phase) => page.locator(`.column.phase-${phase} .card`),
    article: (key: string) => page.locator(`article[data-entry="${key}"]`),
    entry: (key: string) => page.locator(`[data-entry="${key}"]`),
    summary: (key: string) => page.locator(`[data-activity-summary="${key}"]`),
    fileSource: page.getByLabel("文件源码", { exact: true }),
    conversationRows: page.locator(
      ".conversation-stream > .window-list > [data-window-row]",
    ),
    status: page.getByRole("status"),
    alert: page.getByRole("alert"),
    dialog: page.getByRole("dialog"),
    tabs: page.getByRole("tab"),
    tabpanel: page.getByRole("tabpanel"),
    detail: page.locator(".detail"),
    detailBody: page.locator(".detail-body"),
    badge: page.locator(".detail-head .badge"),
    executionSummary,
    executionStatus: executionSummary.getByRole("status"),
    sources: page.getByRole("list", { name: "数据来源明细" }),
    taskFacts: page.locator(".task-facts"),
    conversationList: page.locator('[data-window-list="会话活动"]'),
    inbox: page.locator(".rail-inbox"),
    statusLine: page.locator(".status-line"),
  };
}

export const test = base.extend<{ ui: ReturnType<typeof consoleLocators> }>({
  ui: async ({ page }, use) => use(consoleLocators(page)),
});
