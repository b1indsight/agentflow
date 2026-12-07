import { expect, test, type Page, type Route } from "@playwright/test";
import type {
  CodingModelSettings,
  FlowDetail,
  ModelCatalog,
  WorkerAgent,
} from "../types";

const setting = (
  model: string | null = null,
  effort: string | null = null,
  utility_model: string | null = null,
  utility_effort: string | null = null,
) => ({ model, effort, utility_model, utility_effort });
const defaults: CodingModelSettings = {
  models: {
    codex: setting(),
    amp: setting(),
    agy: setting(),
  },
  revision: 0,
};
const artifactRoot =
  process.env.PLAYWRIGHT_ARTIFACT_DIR ?? "../../../.amp/in/artifacts";
const model = (id: string, efforts: string[], displayName = id) => ({
  id,
  displayName,
  efforts,
});
const levels = ["low", "medium", "high", "xhigh", "max"];
const catalog: ModelCatalog = {
  codex: {
    status: "ok",
    models: [
      model("gpt-6.1-sol", levels, "GPT-6.1 Sol"),
      model("gpt-6-astra", levels),
      model("gpt-6-luna", ["low", "medium", "high", "max"]),
      model("gpt-5.6-luna", ["low", "medium", "high", "max"]),
      model("gpt-6.1-terra", levels),
    ],
  },
  agy: {
    status: "ok",
    models: [model("gemini-test", ["low", "high"], "Gemini Test")],
  },
  amp: {
    status: "ok",
    models: [
      model("anthropic/claude-opus-5-5", levels, "Claude Opus 5.5"),
      model("openai/gpt-6.1-sol", levels),
      model("deepseek/deepseek-v4.1-flash", ["high", "max"]),
      model("xai/grok-4.5", []),
      model("xai/grok-build-0.1", []),
      model("minimax/MiniMax-M3", ["high"]),
      model("anthropic/claude-sonnet-4-6", ["high"]),
      model("google-vertex/gemini-3.1-pro-preview", ["low", "medium", "high"]),
    ],
  },
};
const flow: FlowDetail = {
  id: 42,
  history_only: false,
  repo: "owner/agentflow",
  issue_number: null,
  issue_url: null,
  title: "模型设置导航回归",
  pr_number: null,
  pr_url: null,
  lifecycle: "running",
  phase: "running",
  action: "正在验证",
  worker_id: "worker-1",
  worker_historical: false,
  revision_cycles: 0,
  branch: "flow/42",
  created_at: "2026-11-14T12:00:00Z",
  updated_at: "2026-11-14T12:00:00Z",
  current_attempt_id: 1,
  current_attempt_coding_agent: null,
  attempt_started_at: "2026-10-17T12:00:00Z",
  archive_reason: null,
  archive_summary: null,
  archived_at: null,
  state_version: 1,
  reason: "正在执行",
  next_condition: "等待结果",
  sources: [],
  task_content: "保留原有会话读取与看板状态。",
  workspace_diff: null,
};

/** Mutable server state and request gates make races deterministic without real services. */
async function server(page: Page, initial = defaults) {
  const state = {
    saved: structuredClone(initial),
    skillRepository: null as string | null,
    puts: [] as Record<string, unknown>[],
    reads: [] as string[],
    get: null as ((route: Route) => Promise<void>) | null,
    put: null as ((route: Route) => Promise<void>) | null,
  };
  await page.route("**/api/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.pathname === "/api/settings/values/worker-agents") {
      state.reads.push(url.pathname);
      return route.fulfill({ json: { workers: [] } });
    }
    if (url.pathname === "/api/settings/values/skill-repository") {
      if (request.method() === "PUT") {
        const body = request.postDataJSON();
        expect(body.expected_repository).toBe(state.skillRepository);
        state.skillRepository = body.target?.repo ?? null;
      } else state.reads.push(url.pathname);
      return route.fulfill({
        contentType: "application/json",
        body: JSON.stringify(state.skillRepository),
      });
    }
    if (url.pathname === "/api/flow-targets") {
      state.reads.push(url.pathname);
      return route.fulfill({
        json: {
          items: [{ repo: "owner/skills", installation_id: 42 }],
          next_cursor: null,
          has_more: false,
        },
      });
    }
    if (url.pathname === "/api/settings/model-catalog") {
      expect(request.method()).toBe("GET");
      state.reads.push(url.pathname);
      return route.fulfill({ json: catalog });
    }
    if (url.pathname === "/api/settings/values/coding-models") {
      if (request.method() === "PUT") {
        const body = request.postDataJSON();
        state.puts.push(body);
        if (state.put) return state.put(route);
        state.saved = {
          models: body.models,
          revision: state.saved.revision + 1,
        };
      } else {
        state.reads.push(url.pathname);
        if (state.get) return state.get(route);
      }
      return route.fulfill({ json: state.saved });
    }
    state.reads.push(url.pathname);
    const pageOf = (items: unknown[]) => ({
      items,
      next_cursor: null,
      has_more: false,
    });
    if (url.pathname === "/api/repos")
      return route.fulfill({ json: pageOf([flow.repo]) });
    if (url.pathname === "/api/flow-events")
      return route.fulfill({ status: 204 });
    if (url.pathname === "/api/flows")
      return route.fulfill({
        json: {
          ...pageOf([flow]),
          counts: { queued: 0, running: 1, review: 0, blocked: 0, archived: 0 },
        },
      });
    if (url.pathname === "/api/flows/42") return route.fulfill({ json: flow });
    if (url.pathname.endsWith("/inference-notices"))
      return route.fulfill({ json: { ...pageOf([]), snapshot: 1 } });
    if (url.pathname.endsWith("/activity"))
      return route.fulfill({
        json: {
          ...pageOf([]),
          snapshot: 1,
          total: 0,
          sources: [],
          changes: {},
        },
      });
    return route.fulfill({ status: 500, json: { detail: "unexpected_api" } });
  });
  return state;
}

const codex = (page: Page) =>
  page.getByRole("combobox", { name: "Codex 模型" });
const amp = (page: Page) => page.getByRole("combobox", { name: "Amp 模型" });
const codexEffort = (page: Page) =>
  page.getByRole("combobox", { name: "Codex 推理强度" });
const ampEffort = (page: Page) =>
  page.getByRole("combobox", { name: "Amp 推理强度" });
const save = (page: Page) =>
  page.getByRole("button", { name: "保存设置", exact: true });

test("Antigravity model and supported effort survive a settings reload", async ({
  page,
}) => {
  const futureAgent = { model: "vendor/custom", effort: "high" };
  const state = await server(page, {
    models: { "future-acp": futureAgent },
    revision: 0,
  });
  await page.goto("/console/#settings");
  const model = page.getByRole("combobox", { name: "Antigravity 模型" });
  const effort = page.getByRole("combobox", { name: "Antigravity 推理强度" });
  await expect(effort).toHaveValue("");
  await model.selectOption("gemini-test");
  await effort.selectOption("high");
  await save(page).click();
  await expect(save(page)).toBeDisabled();
  expect(state.saved).toMatchObject({
    models: {
      agy: { model: "gemini-test", effort: "high" },
      "future-acp": futureAgent,
    },
  });
  await page.reload();
  await expect(model).toHaveValue("gemini-test");
  await expect(effort).toHaveValue("high");
});

test("utility models persist independently alongside coding models", async ({
  page,
}) => {
  const state = await server(page, {
    models: {
      codex: setting("gpt-6.1-sol", "high"),
      amp: setting("anthropic/claude-opus-5-5", "max"),
      agy: setting(),
    },
    revision: 2,
  });
  await page.goto("/console/#settings");
  const codexUtility = page.getByRole("combobox", { name: "Codex 工具模型" });
  const codexUtilityEffort = page.getByRole("combobox", {
    name: "Codex 工具推理强度",
  });
  const ampUtility = page.getByRole("combobox", { name: "Amp 工具模型" });
  const ampUtilityEffort = page.getByRole("combobox", {
    name: "Amp 工具推理强度",
  });
  const agyUtility = page.getByRole("combobox", {
    name: "Antigravity 工具模型",
  });
  const agyUtilityEffort = page.getByRole("combobox", {
    name: "Antigravity 工具推理强度",
  });

  await expect(codexUtility).toHaveValue("");
  await expect(codexUtilityEffort).toHaveValue("");
  await expect(ampUtilityEffort).toBeDisabled();
  await expect(save(page)).toBeDisabled();

  await codexUtility.selectOption("gpt-6-luna");
  await expect(codexUtilityEffort).toHaveValue("low");
  await ampUtility.selectOption("openai/gpt-6.1-sol");
  await expect(ampUtilityEffort).toHaveValue("low");
  await agyUtility.selectOption("gemini-test");
  await expect(agyUtilityEffort).toHaveValue("");
  await agyUtilityEffort.selectOption("low");

  await save(page).click();
  await expect(page.getByRole("status")).toContainText("设置已保存");
  expect(state.puts.at(-1)).toEqual({
    models: {
      codex: setting("gpt-6.1-sol", "high", "gpt-6-luna", "low"),
      amp: setting(
        "anthropic/claude-opus-5-5",
        "max",
        "openai/gpt-6.1-sol",
        "low",
      ),
      agy: setting(null, null, "gemini-test", "low"),
    },
    expected_revision: 2,
  });

  await page.reload();
  await expect(codexUtility).toHaveValue("gpt-6-luna");
  await expect(codexUtilityEffort).toHaveValue("low");
  await expect(ampUtility).toHaveValue("openai/gpt-6.1-sol");
  await expect(ampUtilityEffort).toHaveValue("low");
  await expect(agyUtility).toHaveValue("gemini-test");
  await expect(agyUtilityEffort).toHaveValue("low");
  await expect(save(page)).toBeDisabled();
});

for (const width of [1440, 390]) {
  test(`worker agent overrides are isolated, guarded and clearable at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    await server(page);
    const workers: WorkerAgent[] = [
      {
        worker_id: "worker-01",
        coding_agent: "codex",
        allowed_coding_agents: ["amp", "codex"],
        default_coding_agent: null,
      },
      {
        worker_id: "worker-02",
        coding_agent: "codex",
        allowed_coding_agents: ["codex"],
        default_coding_agent: "agy",
      },
    ];
    const changes: object[] = [];
    await page.route("**/api/settings/values/worker-agents", (route) => {
      if (route.request().method() === "PUT") {
        const body = route.request().postDataJSON();
        changes.push(body);
        if (
          body.expected_default_coding_agent !== workers[0].default_coding_agent
        )
          return route.fulfill({
            status: 409,
            json: { detail: "worker_agent_conflict" },
          });
        workers[0].default_coding_agent = body.default_coding_agent;
      }
      return route.fulfill({ json: { workers } });
    });
    await page.goto("/console/#settings");
    const panel = page.getByRole("region", { name: "Worker 与编码后端" });
    const choice = panel.getByRole("combobox", { name: "worker-01" });
    const other = panel.getByRole("combobox", { name: "worker-02" });
    await expect(panel.getByRole("form", { name: "worker-01" })).toContainText(
      "授权后端：Amp、Codex",
    );
    const save = panel
      .getByRole("form", { name: "worker-01" })
      .getByRole("button", { name: "保存默认值" });
    await expect(other.locator("option:checked")).toHaveText(
      "Antigravity · 未授权",
    );
    await expect(other.locator('option[value="amp"]')).toHaveCount(0);
    await choice.selectOption("amp");
    // A second tab changes this worker after the draft opens. No blind overwrite or retry.
    workers[0].default_coding_agent = "codex";
    await save.click();
    await expect(panel.getByRole("alert")).toContainText(
      "worker_agent_conflict",
    );
    await expect(save).toBeDisabled();
    await panel.getByRole("button", { name: "重新读取 Worker 设置" }).click();
    await expect(choice).toHaveValue("amp");
    await save.click();
    await expect(save).toBeDisabled();
    await page.reload();
    await expect(choice).toHaveValue("amp");
    await panel.scrollIntoViewIfNeeded();
    await page.screenshot({
      path: `${artifactRoot}/worker-agents-${width}.png`,
    });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await choice.selectOption("");
    await save.click();
    await expect(save).toBeDisabled();
    expect(changes).toEqual([
      {
        worker_id: "worker-01",
        default_coding_agent: "amp",
        expected_default_coding_agent: null,
      },
      {
        worker_id: "worker-01",
        default_coding_agent: "amp",
        expected_default_coding_agent: "codex",
      },
      {
        worker_id: "worker-01",
        default_coding_agent: null,
        expected_default_coding_agent: "amp",
      },
    ]);
    await expect(other).toHaveValue("agy");
  });

  test(`body and code fonts persist and reset independently at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 950 });
    await server(page);
    await page.goto("/console/#settings");
    const form = page.getByRole("form", { name: "显示字体" });
    const code = form.locator("code");
    const bodyInput = form.getByLabel("正文字体");
    const codeInput = form.getByLabel("代码字体");
    const apply = form.getByRole("button", { name: "保存字体" });
    await expect(form).toHaveCSS("font-family", /^Inter,/);
    const defaultCode =
      /^"Monaspace Neon", "Microsoft Sans Serif", ui-monospace,/;
    await expect(code).toHaveCSS("font-family", defaultCode);
    // Computed CSS still lists Neon when the bundled font is missing.
    expect(
      await page.evaluate(async () =>
        (await document.fonts.load('14px "Monaspace Neon"')).map(
          (face) => face.status,
        ),
      ),
    ).toContain("loaded");
    await form.scrollIntoViewIfNeeded();
    await page.screenshot({
      path: `${artifactRoot}/fonts-default-${width}.png`,
    });

    await bodyInput.fill("Georgia, serif");
    await apply.click();
    await expect(form).toHaveCSS("font-family", /^Georgia, serif,/);
    await expect(code).toHaveCSS("font-family", defaultCode);
    await codeInput.fill('"Courier New", monospace');
    await apply.click();
    await expect(code).toHaveCSS("font-family", /^"Courier New", monospace,/);
    await page.screenshot({
      path: `${artifactRoot}/fonts-custom-${width}.png`,
    });

    await page.goto("/console/#board");
    await page.reload();
    await expect(page.locator("body")).toHaveCSS(
      "font-family",
      /^Georgia, serif,/,
    );
    await expect(page.locator(".card-ref").first()).toHaveCSS(
      "font-family",
      /^"Courier New", monospace,/,
    );
    await page.getByRole("link", { name: "设置", exact: true }).click();
    await expect(bodyInput).toHaveValue("Georgia, serif");
    await expect(codeInput).toHaveValue('"Courier New", monospace');
    await codeInput.fill("");
    await apply.click();
    await page.reload();
    await expect(code).toHaveCSS("font-family", defaultCode);
    await expect(form).toHaveCSS("font-family", /^Georgia, serif,/);
  });

  test(`skill repository can be saved, reloaded and cleared at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 950 });
    const state = await server(page);
    await page.goto("/console/#settings");
    const choice = page.getByLabel("Skill 仓库", { exact: true });
    const submit = page.getByRole("button", { name: "保存仓库" });
    await expect(choice).toBeEnabled();
    await expect(submit).toBeDisabled();
    await page.screenshot({ path: `${artifactRoot}/skill-empty-${width}.png` });
    // Open the picker itself so a regression to an unstyled system popup is visible.
    await choice.click();
    const repository = choice.getByRole("option", { name: "owner/skills" });
    await expect(repository).toBeVisible();
    await page.screenshot({
      path: `${artifactRoot}/skill-picker-${width}.png`,
    });
    await repository.click();
    await submit.click();
    await expect(page.getByText("Skill 仓库设置已保存。")).toBeVisible();
    // A saved repository may no longer appear in the installation inventory.
    await page.route("**/api/flow-targets", (route) =>
      route.fulfill({
        json: { items: [], next_cursor: null, has_more: false },
      }),
    );
    await page.reload();
    await expect(choice).toHaveValue("owner/skills");
    await page.screenshot({
      path: `${artifactRoot}/skill-selected-${width}.png`,
    });
    await choice.selectOption("");
    await submit.click();
    await expect(page.getByText("Skill 仓库设置已保存。")).toBeVisible();
    expect(state.skillRepository).toBeNull();
    expect(state.puts).toHaveLength(0);
  });
}

test("an empty discovery is distinct from a failed provider and keeps saved defaults", async ({
  page,
}) => {
  const state = await server(page, {
    ...defaults,
    models: {
      ...defaults.models,
      codex: { model: null, effort: "medium" },
      amp: { model: "retired/model", effort: "prior-level" },
    },
  });
  await page.route("**/api/settings/model-catalog", (route) =>
    route.fulfill({
      json: {
        codex: { status: "ok", models: [] },
        agy: catalog.agy,
        amp: { status: "unavailable", models: [] },
      },
    }),
  );
  await page.goto("/console/#settings");
  const coding = page.getByRole("region", { name: "Code agent 模型" });
  await expect(coding.getByText("Codex 目录未返回模型")).toBeVisible();
  await expect(coding.getByText("Amp 模型目录不可用")).toBeVisible();
  await expect(codex(page).locator("option")).toHaveCount(1);
  await expect(amp(page)).toHaveValue("retired/model");
  await expect(ampEffort(page)).toHaveValue("prior-level");
  await expect(save(page)).toBeDisabled();
  expect(state.puts).toHaveLength(0);
});

for (const width of [1440, 390]) {
  test(`dynamic catalog refresh discovers models without changing draft or revision at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const state = await server(page, {
      ...defaults,
      models: {
        ...defaults.models,
        amp: { model: "old/saved", effort: null },
      },
      revision: 4,
    });
    await page.goto("/console/#settings");
    await amp(page).selectOption("anthropic/claude-opus-5-5");
    await ampEffort(page).selectOption("max");
    await expect(codex(page).locator('option[value="new-model"]')).toHaveCount(
      0,
    );
    // A worker comes online while another goes offline. Neither discovery nor its retry is a settings reread.
    const reads = state.reads.length;
    const utility = page.getByRole("region", { name: "工具模型", exact: true });
    const refresh = utility.getByRole("button", { name: "刷新工具模型目录" });
    await page.route("**/api/settings/model-catalog", (route) =>
      route.fulfill({
        json: {
          codex: {
            status: "partial",
            models: [
              ...catalog.codex.models,
              model("new-model", ["high"], "新模型"),
            ],
          },
          agy: catalog.agy,
          amp: { status: "unavailable", models: [] },
        },
      }),
    );
    await refresh.click();
    await expect(utility.getByText("Codex 模型目录部分可用")).toBeVisible();
    await expect(utility.getByText("Amp 模型目录不可用")).toBeVisible();
    await expect(amp(page)).toHaveValue("anthropic/claude-opus-5-5");
    await expect(amp(page).locator('option[value="old/saved"]')).toHaveCount(1);
    await expect(ampEffort(page)).toHaveValue("max");
    await codex(page).selectOption({ label: "新模型" });
    await codexEffort(page).selectOption("high");
    await page.screenshot({
      path: `${artifactRoot}/catalog-partial-${width}.png`,
    });
    await page.route("**/api/settings/model-catalog", (route) =>
      route.abort("failed"),
    );
    await refresh.click();
    await expect(utility.getByText(/模型目录读取失败/)).toBeVisible();
    await expect(codexEffort(page)).toHaveValue("high");
    await expect(ampEffort(page)).toHaveValue("max");
    await page.screenshot({
      path: `${artifactRoot}/catalog-failure-${width}.png`,
    });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    expect(state.reads).toHaveLength(reads);
    expect(state.puts).toHaveLength(0);
    await save(page).click();
    await expect(page.getByRole("status")).toContainText("设置已保存");
    expect(state.puts).toEqual([
      {
        models: {
          codex: setting("new-model", "high"),
          amp: setting("anthropic/claude-opus-5-5", "max"),
          agy: setting(),
        },
        expected_revision: 4,
      },
    ]);
  });

  test(`settings save, reload, defaults and accessible layout at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: width === 390 ? 1200 : 1000 });
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const state = await server(page);
    await page.goto("/console/#settings");
    // Both model groups should be peers in the settings page outline.
    for (const name of ["Code agent 模型", "工具模型"]) {
      await expect(
        page.getByRole("heading", { name, level: 2, exact: true }),
      ).toBeVisible();
    }
    await expect(codex(page)).toHaveValue("");
    await expect(amp(page)).toHaveValue("");
    await expect(codexEffort(page)).toHaveValue("medium");
    await expect(codexEffort(page).locator("option:checked")).toHaveText("mid");
    await expect(ampEffort(page)).toHaveValue("");
    await expect(ampEffort(page)).toBeDisabled();
    await expect(
      page
        .getByRole("region", { name: "Code agent 模型" })
        .getByRole("textbox"),
    ).toHaveCount(0);
    await expect(
      amp(page).locator(
        'option:is([value="low"], [value="medium"], [value="high"], [value="xhigh"])',
      ),
    ).toHaveCount(0);
    await expect(
      page.getByText(/预设快照|当前设置已读取|模型默认/),
    ).toHaveCount(0);
    await expect(page.getByText(/^(Codex|Amp) 推理强度$/)).toHaveCount(0);
    await expect(
      page.getByRole("link", { name: "设置", exact: true }),
    ).toHaveText("");
    await expect(save(page)).toBeEnabled();
    await page.screenshot({
      path: `${artifactRoot}/code-agent-settings-compact-default-${width}.png`,
      animations: "disabled",
    });
    await save(page).click();
    await expect(save(page)).toBeDisabled();
    expect(state.puts.at(-1)).toEqual({
      models: {
        codex: setting(null, "medium"),
        amp: setting(),
        agy: setting(),
      },
      expected_revision: 0,
    });

    await codex(page).selectOption("gpt-6.1-sol");
    await amp(page).selectOption("anthropic/claude-opus-5-5");
    await expect(codexEffort(page)).toHaveValue("medium");
    await expect(ampEffort(page)).toHaveValue("medium");
    await expect(page.getByText("未保存修改", { exact: true })).toBeVisible();
    expect(state.puts).toHaveLength(1);
    await codex(page).focus();
    await page.keyboard.press("Tab");
    await expect(codexEffort(page)).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(amp(page)).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(ampEffort(page)).toBeFocused();
    await page.screenshot({
      path: `${artifactRoot}/code-agent-settings-compact-selected-${width}.png`,
      animations: "disabled",
    });
    await codexEffort(page).selectOption("xhigh");
    await ampEffort(page).selectOption("max");
    await save(page).click();
    await expect(page.getByRole("status")).toContainText("设置已保存");
    expect(state.puts.at(-1)).toEqual({
      models: {
        codex: setting("gpt-6.1-sol", "xhigh"),
        amp: setting("anthropic/claude-opus-5-5", "max"),
        agy: setting(),
      },
      expected_revision: 1,
    });
    await page.screenshot({
      path: `${artifactRoot}/code-agent-settings-compact-saved-${width}.png`,
      animations: "disabled",
    });

    await page.reload();
    await expect(codex(page)).toHaveValue("gpt-6.1-sol");
    await expect(amp(page)).toHaveValue("anthropic/claude-opus-5-5");
    await expect(codexEffort(page)).toHaveValue("xhigh");
    await expect(ampEffort(page)).toHaveValue("max");
    await codex(page).selectOption("");
    await amp(page).selectOption("");
    await codexEffort(page).selectOption("medium");
    await save(page).click();
    await expect(save(page)).toBeDisabled();
    expect(state.puts.at(-1)).toEqual({
      models: {
        codex: setting(null, "medium"),
        amp: setting(),
        agy: setting(),
      },
      expected_revision: 2,
    });
    await page.reload();
    await expect(codex(page)).toHaveValue("");
    await expect(amp(page)).toHaveValue("");
    await expect(codexEffort(page)).toHaveValue("medium");
    await expect(ampEffort(page)).toHaveValue("");
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await expect(codex(page)).toHaveCSS("border-radius", "0px");
    expect(errors).toEqual([]);
  });

  test(`settings read failure, validation and conflict preserve drafts at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: width === 390 ? 1200 : 1000 });
    const state = await server(page);
    state.get = (route) =>
      route.fulfill({ status: 503, json: { detail: "database_unavailable" } });
    await page.goto("/console/#settings");
    await expect(page.getByRole("alert")).toContainText("设置读取失败");
    await expect(codex(page)).toBeDisabled();
    await expect(amp(page)).toBeDisabled();
    await expect(codexEffort(page)).toBeDisabled();
    await expect(ampEffort(page)).toBeDisabled();
    await expect(save(page)).toBeDisabled();
    await page.screenshot({
      path: `${artifactRoot}/code-agent-settings-compact-read-error-${width}.png`,
      animations: "disabled",
    });
    state.get = null;
    await page
      .getByRole("button", { name: "重新读取设置", exact: true })
      .click();
    await expect(codex(page)).toBeEnabled();
    await codex(page).selectOption("gpt-6.1-sol");
    await amp(page).selectOption("openai/gpt-6.1-sol");
    await codexEffort(page).selectOption("xhigh");
    await ampEffort(page).selectOption("max");
    state.put = (route) =>
      route.fulfill({ status: 422, json: { detail: "invalid_model" } });
    await save(page).click();
    await expect(page.getByRole("alert")).toContainText("校验失败");
    await expect(codex(page)).toHaveValue("gpt-6.1-sol");
    await expect(amp(page)).toHaveValue("openai/gpt-6.1-sol");
    await expect(codexEffort(page)).toHaveValue("xhigh");
    await expect(ampEffort(page)).toHaveValue("max");
    state.put = (route) =>
      route.fulfill({ status: 409, json: { detail: "settings_conflict" } });
    await codex(page).selectOption("gpt-6-astra");
    await save(page).click();
    await expect(page.getByRole("alert")).toContainText("设置冲突");
    await expect(save(page)).toBeDisabled();
    await expect(codex(page)).toHaveValue("gpt-6-astra");
    await expect(codexEffort(page)).toHaveValue("xhigh");
    await expect(ampEffort(page)).toHaveValue("max");
    await page.screenshot({
      path: `${artifactRoot}/code-agent-settings-compact-conflict-${width}.png`,
      animations: "disabled",
    });
    state.saved = {
      models: {
        codex: setting("another-owner-tab", "medium"),
        amp: setting("another-provider/new-model", "low"),
        agy: setting(),
      },
      revision: 7,
    };
    state.get = (route) =>
      route.fulfill({ status: 503, json: { detail: "database_unavailable" } });
    await page
      .getByRole("button", { name: "重新读取设置", exact: true })
      .click();
    await expect(page.getByText(/设置读取失败/)).toBeVisible();
    await expect(codex(page)).toHaveValue("gpt-6-astra");
    await expect(save(page)).toBeDisabled();
    state.get = null;
    await page
      .getByRole("button", { name: "重新读取设置", exact: true })
      .click();
    await expect(
      page.getByRole("region", { name: "服务器当前设置" }),
    ).toContainText("another-owner-tab");
    await expect(codex(page)).toHaveValue("gpt-6-astra");
    await expect(codexEffort(page)).toHaveValue("xhigh");
    await expect(ampEffort(page)).toHaveValue("max");
    state.put = null;
    await save(page).click();
    await expect(page.getByRole("status")).toContainText("设置已保存");
    expect(state.puts.at(-1)).toEqual({
      models: {
        codex: setting("gpt-6-astra", "xhigh"),
        amp: setting("openai/gpt-6.1-sol", "max"),
        agy: setting(),
      },
      expected_revision: 7,
    });
  });
}

for (const outcome of [
  "network",
  "503",
  "malformed",
  "effort-mismatch",
] as const) {
  test(`settings unknown ${outcome} write is verified without another PUT or draft replacement`, async ({
    page,
  }) => {
    const state = await server(page);
    await page.goto("/console/#settings");
    await expect(codex(page)).toBeEnabled();
    await codex(page).selectOption("gpt-6.1-sol");
    await amp(page).selectOption("anthropic/claude-opus-5-5");
    await codexEffort(page).selectOption("xhigh");
    await ampEffort(page).selectOption("max");
    state.put = async (route) => {
      state.saved = {
        models: {
          codex: setting("gpt-6.1-sol", "xhigh"),
          amp: setting("anthropic/claude-opus-5-5", "max"),
          agy: setting(),
        },
        revision: state.saved.revision + 1,
      };
      if (outcome === "network") return route.abort("failed");
      return route.fulfill({
        status: outcome === "503" ? 503 : 200,
        json:
          outcome === "503"
            ? { detail: "database_unavailable" }
            : outcome === "effort-mismatch"
              ? {
                  ...state.saved,
                  models: {
                    ...state.saved.models,
                    amp: { ...state.saved.models.amp, effort: "low" },
                  },
                }
              : { revision: 1 },
      });
    };
    await save(page).click();
    await expect(page.getByRole("alert")).toContainText("保存结果未知");
    await expect(save(page)).toBeDisabled();
    if (outcome === "network") {
      for (const width of [1440, 390]) {
        await page.setViewportSize({
          width,
          height: width === 390 ? 1200 : 1000,
        });
        await expect(codex(page)).toHaveValue("gpt-6.1-sol");
        await expect(amp(page)).toHaveValue("anthropic/claude-opus-5-5");
        await expect(codexEffort(page)).toHaveValue("xhigh");
        await expect(ampEffort(page)).toHaveValue("max");
        await expect(
          page.getByRole("button", { name: "回读核对", exact: true }),
        ).toBeEnabled();
        await page.screenshot({
          path: `${artifactRoot}/code-agent-settings-compact-unknown-${width}.png`,
          animations: "disabled",
        });
      }
    }
    // Navigating away must not clear the uncertain-write lock and allow a blind resend.
    await page.getByRole("button", { name: "返回看板" }).click();
    await page.getByRole("link", { name: "设置", exact: true }).click();
    await expect(page.getByRole("status")).toContainText("已回读核对");
    await expect(codex(page)).toHaveValue("gpt-6.1-sol");
    await expect(codexEffort(page)).toHaveValue("xhigh");
    await expect(ampEffort(page)).toHaveValue("max");
    expect(state.puts).toHaveLength(1);

    // An effort-only edit must be dirty and share the same uncertain-write protection.
    await codexEffort(page).selectOption("high");
    await save(page).click();
    await expect(page.getByRole("alert")).toContainText("保存结果未知");
    await expect(
      page.getByRole("button", { name: "使用服务器设置", exact: true }),
    ).toHaveCount(0);
    await codexEffort(page).selectOption("medium");
    await ampEffort(page).selectOption("xhigh");
    state.get = (route) =>
      route.fulfill({ status: 503, json: { detail: "database_unavailable" } });
    await page.getByRole("button", { name: "回读核对", exact: true }).click();
    await expect(page.getByText(/设置读取失败/)).toBeVisible();
    await expect(save(page)).toBeDisabled();
    // Matching models and a newer revision cannot confirm a write whose effort differs.
    state.saved.models.codex.effort = "high";
    state.saved.models.amp.effort = "low";
    state.get = null;
    await page.getByRole("button", { name: "回读核对", exact: true }).click();
    await expect(page.getByRole("status")).toContainText("与上次提交不同");
    await expect(
      page.getByRole("region", { name: "服务器当前设置" }),
    ).toBeVisible();
    await expect(codexEffort(page)).toHaveValue("medium");
    await expect(ampEffort(page)).toHaveValue("xhigh");
    expect(state.puts).toHaveLength(2);
    await page
      .getByRole("button", { name: "使用服务器设置", exact: true })
      .click();
    await expect(codex(page)).toHaveValue("gpt-6.1-sol");
    await expect(codexEffort(page)).toHaveValue("high");
    await expect(ampEffort(page)).toHaveValue("low");
    await expect(save(page)).toBeDisabled();
  });
}

test("settings isolates late reads, saving and route changes from the current draft", async ({
  page,
}) => {
  const state = await server(page);
  await page.goto("/console/#settings");
  await expect(codex(page)).toBeEnabled();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  state.get = async (route) => {
    await gate;
    await route.fulfill({
      json: {
        ...defaults,
        models: {
          ...defaults.models,
          codex: { model: "late-old-model", effort: "low" },
        },
      },
    });
  };
  await page.getByRole("button", { name: "刷新当前视图" }).click();
  await expect(page.getByRole("status")).toContainText("正在读取设置");
  await codexEffort(page).selectOption("xhigh");
  release();
  await expect(page.getByRole("status")).not.toContainText("正在读取设置");
  await expect(codex(page)).toHaveValue("");
  await expect(codexEffort(page)).toHaveValue("xhigh");
  let finish!: () => void;
  const pending = new Promise<void>((resolve) => {
    finish = resolve;
  });
  state.put = async (route) => {
    await pending;
    await route.fulfill({
      json: {
        ...defaults,
        models: {
          ...defaults.models,
          codex: { model: null, effort: "xhigh" },
        },
        revision: 1,
      },
    });
  };
  await save(page).dblclick();
  await expect(page.getByRole("status")).toContainText("正在保存");
  await expect(codex(page)).toBeDisabled();
  await expect(codexEffort(page)).toBeDisabled();
  await expect(ampEffort(page)).toBeDisabled();
  await page.getByRole("button", { name: "刷新当前视图" }).click();
  expect(state.puts).toHaveLength(1);
  finish();
  await expect(page.getByRole("status")).toContainText("设置已保存");
  await expect(codex(page)).toHaveValue("");
  await expect(codexEffort(page)).toHaveValue("xhigh");

  let releaseOld!: () => void;
  const oldGate = new Promise<void>((resolve) => {
    releaseOld = resolve;
  });
  let oldReadDone!: () => void;
  const oldDone = new Promise<void>((resolve) => {
    oldReadDone = resolve;
  });
  state.get = async (route) => {
    await oldGate;
    await route.fulfill({ json: defaults });
    oldReadDone();
  };
  await page.getByRole("button", { name: "刷新当前视图" }).click();
  await expect(page.getByRole("status")).toContainText("正在读取设置");
  await page.getByRole("button", { name: "返回看板" }).click();
  state.get = null;
  state.saved = {
    ...defaults,
    models: {
      ...defaults.models,
      codex: { model: "new-route-model", effort: "future-codex-effort" },
      amp: { model: "provider/new-route-model", effort: "future-amp-effort" },
      agy: { model: null, effort: null },
    },
    revision: 2,
  };
  await page.getByRole("link", { name: "设置", exact: true }).click();
  await expect(codex(page)).toHaveValue("new-route-model");
  releaseOld();
  await oldDone;
  await expect(codex(page)).toHaveValue("new-route-model");
  await expect(codexEffort(page)).toHaveValue("future-codex-effort");
  await expect(ampEffort(page)).toHaveValue("future-amp-effort");
});

test("settings malformed reads and auth refusals stay actionable without changing the draft", async ({
  page,
}) => {
  const state = await server(page);
  state.get = (route) =>
    route.fulfill({ status: 401, json: { detail: "unauthorized" } });
  await page.goto("/console/#settings");
  await expect(page.getByRole("alert")).toContainText("登录已失效");
  await expect(save(page)).toBeDisabled();
  for (const malformed of [
    {
      ...defaults,
      models: {
        amp: { ...defaults.models.amp, model: { id: "provider/model" } },
      },
    },
    { ...defaults, models: { codex: { ...defaults.models.codex, effort: 3 } } },
    {
      ...defaults,
      models: { codex: { ...defaults.models.codex, effort: undefined } },
    },
    {
      ...defaults,
      models: { amp: { ...defaults.models.amp, effort: undefined } },
    },
  ]) {
    state.get = (route) => route.fulfill({ json: malformed });
    await page
      .getByRole("button", { name: "重新读取设置", exact: true })
      .click();
    await expect(page.getByRole("alert")).toContainText("设置响应不完整");
    await expect(save(page)).toBeDisabled();
  }
  state.get = null;
  await page.getByRole("button", { name: "重新读取设置", exact: true }).click();
  await expect(codex(page)).toBeEnabled();
  await codex(page).selectOption("gpt-6.1-sol");
  state.put = (route) =>
    route.fulfill({ status: 403, json: { detail: "forbidden" } });
  await save(page).click();
  await expect(page.getByRole("alert")).toContainText("没有操作权限");
  await expect(codex(page)).toHaveValue("gpt-6.1-sol");
  expect(state.puts).toHaveLength(1);
});

test("settings preserves noncatalog current identifiers through selection, rereads and exact saves", async ({
  page,
}) => {
  // An offline worker can leave saved IDs absent from discovery; never silently save them as null.
  const state = await server(page, {
    ...defaults,
    models: {
      ...defaults.models,
      codex: { model: "codex-future-model", effort: "future-codex-effort" },
      amp: {
        model: "future-provider/Future-Model",
        effort: "future-amp-effort",
      },
      agy: { model: null, effort: null },
    },
    revision: 4,
  });
  await page.goto("/console/#settings");
  await expect(codex(page)).toHaveValue("codex-future-model");
  await expect(amp(page)).toHaveValue("future-provider/Future-Model");
  await expect(codex(page).locator("option:checked")).toContainText("目录外");
  await expect(amp(page).locator("option:checked")).toContainText("目录外");
  await expect(codexEffort(page).locator("option:checked")).toContainText(
    "目录外",
  );
  await expect(ampEffort(page).locator("option:checked")).toContainText(
    "目录外",
  );
  await expect(save(page)).toBeDisabled();
  await codex(page).selectOption("gpt-6.1-sol");
  await expect(codexEffort(page)).toHaveValue("medium");
  await save(page).click();
  await expect(page.getByRole("status")).toContainText("设置已保存");
  expect(state.puts.at(-1)).toEqual({
    models: {
      codex: setting("gpt-6.1-sol", "medium"),
      amp: setting("future-provider/Future-Model", "future-amp-effort"),
      agy: setting(),
    },
    expected_revision: 4,
  });
  await amp(page).selectOption("minimax/MiniMax-M3");
  state.saved = {
    ...defaults,
    models: {
      ...defaults.models,
      codex: { model: "server-newer-codex", effort: "another-codex-effort" },
      amp: { model: "server/newer-amp", effort: "another-amp-effort" },
      agy: { model: null, effort: null },
    },
    revision: 6,
  };
  await page.getByRole("button", { name: "刷新当前视图" }).click();
  await expect(
    page.getByRole("region", { name: "服务器当前设置" }),
  ).toContainText("server/newer-amp");
  await expect(codex(page)).toHaveValue("gpt-6.1-sol");
  await expect(amp(page)).toHaveValue("minimax/MiniMax-M3");
  await page
    .getByRole("button", { name: "使用服务器设置", exact: true })
    .click();
  await expect(codex(page)).toHaveValue("server-newer-codex");
  await expect(amp(page)).toHaveValue("server/newer-amp");
  await expect(codexEffort(page)).toHaveValue("another-codex-effort");
  await expect(ampEffort(page)).toHaveValue("another-amp-effort");
  await codex(page).selectOption("gpt-6.1-terra");
  await save(page).click();
  await expect(page.getByRole("status")).toContainText("设置已保存");
  expect(state.puts.at(-1)).toEqual({
    models: {
      codex: setting("gpt-6.1-terra", "medium"),
      amp: setting("server/newer-amp", "another-amp-effort"),
      agy: setting(),
    },
    expected_revision: 6,
  });
  await page.reload();
  await expect(amp(page)).toHaveValue("server/newer-amp");
  await expect(ampEffort(page)).toHaveValue("another-amp-effort");
});

test("settings model-dependent efforts preserve compatible selections and reset incompatible ones without saving", async ({
  page,
}) => {
  const state = await server(page);
  await page.goto("/console/#settings");
  await expect(codexEffort(page)).toBeEnabled();
  await expect(codexEffort(page).locator("option")).toHaveText([
    "low",
    "mid",
    "high",
    "xhigh",
    "max",
  ]);
  await expect(ampEffort(page).locator("option")).toHaveText(["—"]);
  await expect(ampEffort(page)).toBeDisabled();
  await codex(page).selectOption("gpt-6.1-sol");
  await expect(codexEffort(page).locator("option")).toHaveText([
    "low",
    "mid",
    "high",
    "xhigh",
    "max",
  ]);
  await codexEffort(page).selectOption("xhigh");
  await codex(page).selectOption("gpt-6-astra");
  await expect(codexEffort(page)).toHaveValue("xhigh");
  await codex(page).selectOption("gpt-6-luna");
  await expect(codexEffort(page)).toHaveValue("medium");
  await expect(codexEffort(page).locator('option[value="xhigh"]')).toHaveCount(
    0,
  );
  await codexEffort(page).selectOption("max");
  await codex(page).selectOption("gpt-5.6-luna");
  await expect(codexEffort(page)).toHaveValue("max");
  await expect(codexEffort(page).locator('option[value="xhigh"]')).toHaveCount(
    0,
  );
  await amp(page).selectOption("anthropic/claude-opus-5-5");
  await expect(ampEffort(page)).toHaveValue("medium");
  await expect(ampEffort(page).locator("option")).toHaveText([
    "low",
    "mid",
    "high",
    "xhigh",
    "max",
  ]);
  await ampEffort(page).selectOption("max");
  await amp(page).selectOption("deepseek/deepseek-v4.1-flash");
  await expect(ampEffort(page)).toHaveValue("max");
  await amp(page).selectOption("xai/grok-4.5");
  await expect(ampEffort(page)).toHaveValue("");
  await expect(ampEffort(page).locator("option")).toHaveText(["—"]);
  await expect(ampEffort(page)).toBeDisabled();
  await amp(page).selectOption("google-vertex/gemini-3.1-pro-preview");
  await ampEffort(page).selectOption("medium");
  await amp(page).selectOption("anthropic/claude-sonnet-4-6");
  await expect(ampEffort(page)).toHaveValue("");
  await expect(ampEffort(page).locator("option")).toHaveText([
    "选择强度",
    "high",
  ]);
  await expect(save(page)).toBeDisabled();
  await ampEffort(page).selectOption("high");
  await expect(save(page)).toBeEnabled();
  await amp(page).selectOption("");
  await expect(ampEffort(page)).toHaveValue("");
  await expect(ampEffort(page).locator("option")).toHaveCount(1);
  await expect(ampEffort(page)).toBeDisabled();
  expect(state.puts).toHaveLength(0);
});

test("settings labels saved noncatalog efforts explicitly even for known or zero-effort models", async ({
  page,
}) => {
  const state = await server(page, {
    ...defaults,
    models: {
      ...defaults.models,
      codex: { model: "gpt-6.1-sol", effort: "future-codex-effort" },
      amp: { model: "xai/grok-4.5", effort: "future-amp-effort" },
      agy: { model: null, effort: null },
    },
  });
  await page.goto("/console/#settings");
  await expect(codexEffort(page)).toHaveValue("future-codex-effort");
  await expect(ampEffort(page)).toHaveValue("future-amp-effort");
  await expect(codexEffort(page).locator("option:checked")).toContainText(
    "目录外",
  );
  await expect(ampEffort(page).locator("option:checked")).toContainText(
    "目录外",
  );
  await page.getByRole("button", { name: "刷新当前视图" }).click();
  await expect(save(page)).toBeDisabled();
  await expect(ampEffort(page)).toHaveValue("future-amp-effort");
  await codexEffort(page).selectOption("high");
  await save(page).click();
  await expect(page.getByRole("status")).toContainText("设置已保存");
  expect(state.puts.at(-1)).toEqual({
    models: {
      codex: setting("gpt-6.1-sol", "high"),
      amp: setting("xai/grok-4.5", "future-amp-effort"),
      agy: setting(),
    },
    expected_revision: 0,
  });
  await amp(page).selectOption("xai/grok-build-0.1");
  await expect(ampEffort(page)).toHaveValue("");
  await expect(ampEffort(page).locator("option")).toHaveCount(1);
});

for (const width of [1440, 390]) {
  test(`settings deep links, refresh and browser navigation preserve query, board and conversation cache at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 1000 });
    const state = await server(page);
    await page.goto("/console/?q=repo%3Aagentflow#settings");
    await expect(codex(page)).toBeEnabled();
    const settingsPaths = [
      "/api/flow-targets",
      "/api/settings/model-catalog",
      "/api/settings/values/coding-models",
      "/api/settings/values/skill-repository",
      "/api/settings/values/worker-agents",
    ];
    expect([...new Set(state.reads)].sort()).toEqual(settingsPaths);
    // Development StrictMode may abort a first mount read; count only the explicit refresh delta.
    const initialReads = state.reads.length;
    await page.getByRole("button", { name: "刷新当前视图" }).click();
    await expect
      .poll(() => state.reads.slice(initialReads).sort())
      .toEqual(settingsPaths);
    await page.getByRole("button", { name: "返回看板" }).click();
    await expect(
      page.getByRole("button", { name: /模型设置导航回归/ }),
    ).toBeVisible();
    await expect(
      page.getByRole("combobox", { name: "搜索任务与筛选条件" }),
    ).toHaveValue("repo:agentflow");
    const boardReads = state.reads.filter(
      (path) => path === "/api/flows",
    ).length;
    await page.getByRole("button", { name: /模型设置导航回归/ }).click();
    await expect(page).toHaveURL(/#flow\/42\/conversation$/);
    await expect(
      page.getByRole("tab", { name: "会话", exact: true }),
    ).toHaveAttribute("aria-selected", "true");
    await expect(
      page.getByRole("button", { name: "已到当前本地快照末尾 · 点击刷新" }),
    ).toBeVisible();
    const activityReads = state.reads.filter((path) =>
      path.endsWith("/activity"),
    ).length;
    if (width === 390)
      await page.getByRole("button", { name: "切换任务" }).click();
    await page.getByRole("link", { name: "设置", exact: true }).click();
    await expect(codex(page)).toBeVisible();
    await page.goBack();
    await expect(
      page.getByRole("tab", { name: "会话", exact: true }),
    ).toHaveAttribute("aria-selected", "true");
    await expect(
      page.getByRole("button", { name: "已到当前本地快照末尾 · 点击刷新" }),
    ).toBeVisible();
    expect(
      state.reads.filter((path) => path.endsWith("/activity")),
    ).toHaveLength(activityReads);
    await page.goForward();
    await expect(codex(page)).toBeVisible();
    await page.getByRole("button", { name: "返回看板" }).click();
    await expect(page).toHaveURL(/q=repo%3Aagentflow#board$/);
    expect(state.reads.filter((path) => path === "/api/flows")).toHaveLength(
      boardReads,
    );
    const search = page.getByRole("combobox", { name: "搜索任务与筛选条件" });
    // Let the board restore card focus before interacting with the mobile search panel.
    await expect(
      page.getByRole("button", { name: /模型设置导航回归/ }),
    ).toBeFocused();
    await search.fill("unsubmitted search draft");
    if (width === 390) {
      await expect(page.getByRole("status")).toContainText("没有匹配项");
      await page
        .locator(".mobile-stages")
        .getByRole("button", { name: /待处理/ })
        .click();
    }
    await page.getByRole("link", { name: "设置", exact: true }).click();
    await page.getByRole("button", { name: "返回看板" }).click();
    await expect(search).toHaveValue("unsubmitted search draft");
    if (width === 390)
      await expect(page.locator(".mobile-stages button.active")).toContainText(
        "待处理",
      );
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await search.fill("is:active");
    await search.press("Escape");
    await search.press("Enter");
    await expect(page).toHaveURL(/q=is%3Aactive#board$/);
    await page.goBack();
    await expect(page).toHaveURL(/q=repo%3Aagentflow#settings$/);
    await expect(codex(page)).toBeVisible();
    await page.goForward();
    await expect(search).toHaveValue("is:active");
  });
}

test("returning from settings preserves loaded board pages and column reading position", async ({
  page,
}) => {
  await server(page);
  let reads = 0;
  const items = Array.from({ length: 80 }, (_, index) => ({
    ...flow,
    id: index + 1,
    title: `看板分页任务 ${index + 1}`,
  }));
  await page.route("**/api/flows?**", (route) => {
    reads++;
    const params = new URL(route.request().url()).searchParams;
    const running = !params.has("phase") || params.get("phase") === "running";
    const start = Number(params.get("cursor") ?? 0);
    return route.fulfill({
      json: {
        items: running ? items.slice(start, start + 50) : [],
        counts: { queued: 0, running: 80, review: 0, blocked: 0, archived: 0 },
        next_cursor: running && start === 0 ? "50" : null,
        has_more: running && start === 0,
      },
    });
  });
  await page.goto("/console/#board");
  const column = page.locator('[data-phase="running"]');
  await expect(
    page.getByRole("button", { name: /看板分页任务 1 / }),
  ).toBeVisible();
  await column.evaluate((node) => {
    node.scrollTop = node.scrollHeight;
  });
  await expect(
    page.getByRole("button", { name: /看板分页任务 50 / }),
  ).toBeVisible();
  await expect(column.locator("[data-window-count]")).toHaveAttribute(
    "data-window-count",
    "80",
  );
  const before = await column.evaluate(async (node) => {
    node.scrollTop = 1200;
    // Let the virtual range measure before bookmarking a real visible card.
    for (let frame = 0; frame < 6; frame++)
      await new Promise(requestAnimationFrame);
    const top = node.getBoundingClientRect().top + node.clientTop;
    const card = [...node.querySelectorAll<HTMLElement>("[data-flow]")].find(
      (row) => {
        const bounds = row.getBoundingClientRect();
        return bounds.top >= top && bounds.bottom <= top + node.clientHeight;
      },
    );
    return card
      ? {
          id: card.dataset.flow,
          offset: card.getBoundingClientRect().top - top,
        }
      : null;
  });
  expect(before).not.toBeNull();
  const pageReads = reads;
  await page.getByRole("link", { name: "设置", exact: true }).click();
  await expect(codex(page)).toBeEnabled();
  await page.getByRole("button", { name: "返回看板" }).click();
  const target = column.locator(`[data-flow="${before!.id}"]`);
  await expect(target).toBeInViewport();
  // Remounting discards estimated heights: preserve the card and its offset, not raw scrollTop.
  await expect
    .poll(() =>
      target.evaluate(async (card, offset) => {
        const root = card.closest<HTMLElement>("[data-scroll-root]")!;
        let delta = 0;
        for (let frame = 0; frame < 6; frame++) {
          await new Promise(requestAnimationFrame);
          delta = Math.max(
            delta,
            Math.abs(
              card.getBoundingClientRect().top -
                root.getBoundingClientRect().top -
                root.clientTop -
                offset,
            ),
          );
        }
        return delta;
      }, before!.offset),
    )
    .toBeLessThan(5);
  expect(reads).toBe(pageReads);
  await expect(column.locator("[data-window-count]")).toHaveAttribute(
    "data-window-count",
    "80",
  );
  // Repeated scrolling follows changing estimated heights as the virtual list measures distant cards.
  await expect
    .poll(async () => {
      await column.evaluate((node) => {
        node.scrollTop = node.scrollHeight;
      });
      return page.getByRole("button", { name: /看板分页任务 80 / }).isVisible();
    })
    .toBe(true);
  expect(reads).toBe(pageReads);
});
