import { phases } from "./phases";
import { jsonCacheBytes, SessionCache } from "./sessionCache";
import { codingAgents, type CodingAgent, type WorkerAgent } from "./types";
import type {
  ActivityPage,
  ArchiveBatch,
  UsageSnapshot,
  CodingModelSettings,
  TokenUsage,
  UsageWindow,
  ContentPage,
  FlowDetail,
  FlowPage,
  FlowStatus,
  FlowSummary,
  FlowTarget,
  FlowTargetPage,
  InferenceNoticePage,
  JobPage,
  ModelCatalog,
  RepositoryPage,
} from "./types";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

/** Same-origin API client. Responses are deliberately never replaced with fixtures. */
/** Extract a structured error code from a failed API response without hiding the HTTP status. */
export async function readApiError(response: Response): Promise<ApiError> {
  let code = `请求失败 (${response.status})`;
  try {
    const body = (await response.json()) as { detail?: string };
    if (typeof body.detail === "string" && body.detail) code = body.detail;
  } catch {
    // A proxy may return an empty error body; status remains actionable.
  }
  return new ApiError(code, response.status);
}

export async function api<T>(
  path: string,
  params: Record<string, string | number | boolean | null | undefined> = {},
  signal?: AbortSignal,
  options: RequestInit = {},
): Promise<T> {
  const url = new URL(path, location.origin);
  for (const [key, value] of Object.entries(params))
    if (value !== null && value !== undefined && value !== "")
      url.searchParams.set(key, String(value));
  const response = await fetch(url, {
    ...options,
    credentials: "same-origin",
    cache: "no-store",
    signal,
  });
  if (!response.ok) throw await readApiError(response);
  return response.json() as Promise<T>;
}

export const sendJson = <T>(
  path: string,
  method: "POST" | "PUT",
  body: unknown,
  signal?: AbortSignal,
) =>
  api<T>(path, {}, signal, {
    method,
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });

function isNullableText(value: unknown): value is string | null {
  return value === null || typeof value === "string";
}

function checkedSettings(value: CodingModelSettings): CodingModelSettings {
  if (
    !value ||
    !Number.isSafeInteger(value.revision) ||
    value.revision < 0 ||
    !value.models ||
    typeof value.models !== "object" ||
    Array.isArray(value.models) ||
    !Object.values(value.models).every(
      (entry) =>
        entry &&
        typeof entry === "object" &&
        !Array.isArray(entry) &&
        isNullableText(entry.model) &&
        isNullableText(entry.effort) &&
        (entry.utility_model === undefined ||
          isNullableText(entry.utility_model)) &&
        (entry.utility_effort === undefined ||
          isNullableText(entry.utility_effort)),
    )
  )
    throw new Error("设置响应不完整，请重新读取核对。");
  return value;
}

type SettingKey = "coding-models" | "skill-repository" | "worker-agents";
export const settingPath = (key: SettingKey) => `/api/settings/values/${key}`;

/** Read or replace one worker's override; never accept an unconfirmed save as success. */
export async function workerAgentSettings(
  signal: AbortSignal | undefined,
  change?: {
    worker_id: string;
    default_coding_agent: CodingAgent | null;
    expected_default_coding_agent: CodingAgent | null;
  },
) {
  const result = await (change
    ? sendJson<{ workers: WorkerAgent[] }>(
        settingPath("worker-agents"),
        "PUT",
        change,
        signal,
      )
    : api<{ workers: WorkerAgent[] }>(
        settingPath("worker-agents"),
        {},
        signal,
      ));
  if (
    !Array.isArray(result?.workers) ||
    !result.workers.every(
      (w) =>
        w &&
        typeof w.worker_id === "string" &&
        typeof w.name === "string" &&
        codingAgents.includes(w.coding_agent) &&
        (w.default_coding_agent === null ||
          codingAgents.includes(w.default_coding_agent)) &&
        Array.isArray(w.allowed_coding_agents) &&
        w.allowed_coding_agents.every((a) => codingAgents.includes(a)),
    )
  )
    throw new Error("Worker 设置响应不完整");
  if (
    change &&
    !result.workers.some(
      (w) =>
        w.worker_id === change.worker_id &&
        w.default_coding_agent === change.default_coding_agent,
    )
  )
    throw new Error("保存响应与提交不一致");
  return result.workers;
}

// Mutable settings deliberately bypass the immutable conversation/session caches below.
export const getSettings = async (signal: AbortSignal) =>
  checkedSettings(
    await api<CodingModelSettings>(settingPath("coding-models"), {}, signal),
  );
/** Read discovery independently of the revision-guarded settings document. */
export async function getModelCatalog(
  signal: AbortSignal,
): Promise<ModelCatalog> {
  const catalog = await api<ModelCatalog>(
    "/api/settings/model-catalog",
    {},
    signal,
  );
  for (const agent of codingAgents) {
    const section = catalog?.[agent];
    if (
      !section ||
      !["ok", "partial", "unavailable"].includes(section.status) ||
      !Array.isArray(section.models) ||
      !section.models.every(
        (model) =>
          model &&
          typeof model.id === "string" &&
          model.id &&
          typeof model.displayName === "string" &&
          Array.isArray(model.efforts) &&
          model.efforts.every((level) => typeof level === "string" && level),
      )
    )
      throw new Error("模型目录响应不完整");
  }
  return catalog;
}
export function sameModels(
  a: CodingModelSettings["models"],
  b: CodingModelSettings["models"],
) {
  return (
    Object.keys(a).length === Object.keys(b).length &&
    Object.entries(a).every(
      ([agent, entry]) =>
        entry.model === b[agent]?.model &&
        entry.effort === b[agent]?.effort &&
        (entry.utility_model ?? null) === (b[agent]?.utility_model ?? null) &&
        (entry.utility_effort ?? null) === (b[agent]?.utility_effort ?? null),
    )
  );
}

export const updateSettings = async (
  request: Omit<CodingModelSettings, "revision"> & {
    expected_revision: number;
  },
) => {
  const saved = checkedSettings(
    await sendJson<CodingModelSettings>(
      settingPath("coding-models"),
      "PUT",
      request,
    ),
  );
  if (
    saved.revision !== request.expected_revision + 1 ||
    !sameModels(saved.models, request.models)
  )
    throw new Error("保存响应与提交不一致，请重新读取核对。");
  return saved;
};

const contentCache = new SessionCache<string, ContentPage>(
  64,
  4 * 1024 * 1024,
  jsonCacheBytes,
);
const threadCache = new SessionCache<string, ActivityPage>(
  12,
  2 * 1024 * 1024,
  jsonCacheBytes,
);

/** Cache only completed immutable reads; each caller keeps its own cancellation lifetime. */
async function sessionRead<T>(
  cache: SessionCache<string, T>,
  identity: (string | number | null)[],
  read: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  signal?.throwIfAborted();
  const key = JSON.stringify(identity);
  const saved = cache.get(key);
  if (saved !== undefined) return saved;
  const value = await read();
  signal?.throwIfAborted();
  cache.set(key, value);
  return value;
}

export const getFlows = (
  params: Record<string, string | number | undefined>,
  signal?: AbortSignal,
) => api<FlowPage>("/api/flows", params, signal);
export const getRepos = (cursor: string | null, signal?: AbortSignal) =>
  api<RepositoryPage>("/api/repos", { cursor, limit: 100 }, signal);

// Share only the first project page. Pagination stays owned by the open picker.
let firstTargets: { page?: FlowTargetPage } = {};
export async function getFlowTargets(
  cursor: string | null,
  signal: AbortSignal,
  refresh = false,
) {
  signal.throwIfAborted();
  if (cursor !== null)
    return api<FlowTargetPage>("/api/flow-targets", { cursor }, signal);
  if (refresh) firstTargets = {};
  const entry = firstTargets;
  if (entry.page) return entry.page;
  const page = await api<FlowTargetPage>("/api/flow-targets", {}, signal);
  signal.throwIfAborted();
  entry.page = page;
  return page;
}

async function imagePayload(files: File[]) {
  if (!files.length) return {};
  const images = await Promise.all(
    files.map(
      (file) =>
        new Promise<string>((resolve, reject) => {
          const reader = new FileReader();
          reader.onload = () => resolve(reader.result as string);
          reader.onerror = () =>
            reject(new ApiError("无法读取图片，请重新选择。", 422));
          reader.readAsDataURL(file);
        }),
    ),
  );
  return { images };
}

/** Strip detail-only payloads before retaining a row in the board cache. */
export function flowSummary(flow: FlowDetail): FlowSummary;
export function flowSummary(flow: Partial<FlowDetail>): Partial<FlowSummary>;
export function flowSummary({
  task_content,
  workspace_diff,
  reason,
  next_condition,
  cancellation,
  scheduling_alert,
  sources,
  current_attempt_coding_agent,
  ...summary
}: Partial<FlowDetail>): Partial<FlowSummary> {
  return summary;
}

const nullableText = (value: unknown) =>
  value === null || typeof value === "string";
const validTime = (value: unknown) =>
  typeof value === "string" && Number.isFinite(Date.parse(value));

/** An incomplete row must not mask a complete detail read of the same version. */
function completeSummary(row: Partial<FlowSummary>): row is FlowSummary {
  return (
    Number.isSafeInteger(row.id) &&
    typeof row.repo === "string" &&
    row.repo.length > 0 &&
    nullableText(row.title) &&
    (row.issue_number === null || Number.isSafeInteger(row.issue_number)) &&
    nullableText(row.issue_url) &&
    (row.pr_number === null || Number.isSafeInteger(row.pr_number)) &&
    nullableText(row.pr_url) &&
    phases.some(([phase]) => phase === row.phase) &&
    (row.lifecycle === row.phase ||
      (row.lifecycle === "finalizing" && row.phase === "running")) &&
    typeof row.history_only === "boolean" &&
    typeof row.action === "string" &&
    nullableText(row.worker_id) &&
    typeof row.worker_historical === "boolean" &&
    Number.isSafeInteger(row.revision_cycles) &&
    nullableText(row.branch) &&
    validTime(row.created_at) &&
    validTime(row.updated_at) &&
    Number.isSafeInteger(row.current_attempt_id) &&
    validTime(row.attempt_started_at) &&
    (row.archive_reason === null ||
      row.archive_reason === "succeeded" ||
      row.archive_reason === "abandoned") &&
    nullableText(row.archive_summary) &&
    (row.archived_at === null || validTime(row.archived_at)) &&
    Number.isSafeInteger(row.state_version)
  );
}

/** A confirmed ID is enough to open the detail and recover a missing summary. */
export interface CreatedFlow {
  id: number;
  summary?: FlowSummary;
}

export const createFlow = async (
  target: FlowTarget,
  task: string,
  files: File[] = [],
  codingAgent?: CodingAgent,
): Promise<CreatedFlow> => {
  const flow = await sendJson<Partial<FlowDetail>>("/api/flows", "POST", {
    ...target,
    task_content: task,
    coding_agent: codingAgent,
    ...(await imagePayload(files)),
  });
  // Without an ID the owner must verify the write before trying again.
  const summary = flowSummary(flow);
  const { id } = summary;
  if (typeof id !== "number" || !Number.isSafeInteger(id) || id <= 0)
    throw new Error("创建响应缺少有效的 Flow ID");
  return completeSummary(summary) ? { id, summary } : { id };
};

function quotaMessage(error: unknown): string | undefined {
  if (!(error instanceof ApiError) || error.status !== 409) return;
  if (error.message === "flow_quota_exceeded")
    return "全局未归档 Flow 已达上限，请等待任务归档后重试。";
  if (error.message === "flow_quota_requires_read_committed")
    return "无法安全检查 Flow 配额，请联系管理员将数据库事务隔离级别设为 READ COMMITTED。";
}

/** Only explicit refusals prove no Flow was created; lost responses must never be resent. */
export function createFailure(error: unknown): {
  unknown: boolean;
  message: string;
} {
  const message = quotaMessage(error);
  if (message) return { unknown: false, message };
  if (
    error instanceof ApiError &&
    [400, 401, 403, 404, 409, 410, 422].includes(error.status)
  )
    return {
      unknown: false,
      message: `未受理创建：${error.status === 401 ? "登录已失效，请重新登录。" : error.status === 403 ? "没有操作权限，或目标授权已失效。" : "请检查内容或重新读取项目。"}（${error.message}）`,
    };
  return {
    unknown: true,
    message:
      "无法确认 Flow 是否已创建。请先清空筛选、刷新看板核对；再次创建可能重复。此处不会自动重发。",
  };
}
/** Share one replay cursor between list updates and the currently open detail. */
export function subscribeFlowEvents({
  openFlowId,
  isWaitingFor,
  refreshList,
  invalidateList,
  refreshDetail,
  onJobFinished,
  onUsage,
  applyStatus,
}: {
  openFlowId: () => number | null;
  isWaitingFor: (id: number) => boolean;
  refreshList: () => void;
  invalidateList: (unknownId?: number) => void;
  refreshDetail: (reason: "ready" | "change") => void;
  onJobFinished: (flowId: number) => void;
  onUsage: (usage: UsageSnapshot) => void;
  applyStatus: (id: number, status: FlowStatus) => void;
}) {
  const events = new EventSource("/api/flow-events");
  let initialized = false;
  const snapshot = () => {
    initialized = true;
    refreshList();
  };
  let usage: UsageSnapshot = { windows: new Map(), attempts: {} };
  events.addEventListener("agent.usage.v1", (event: MessageEvent<string>) => {
    const {
      quota_key,
      windows,
      attempt_id,
      tokens,
    }: {
      quota_key: string;
      windows?: UsageWindow[];
      attempt_id: number;
      tokens?: TokenUsage;
    } = JSON.parse(event.data);
    usage = {
      windows: windows
        ? new Map(usage.windows).set(quota_key, windows)
        : usage.windows,
      attempts: { ...usage.attempts, [attempt_id]: { quota_key, tokens } },
    };
    onUsage(usage);
  });
  events.addEventListener("ready", (event: MessageEvent<string>) => {
    const {
      agent_usage,
      attempt_usage,
    }: {
      agent_usage?: Record<string, UsageWindow[]>;
      attempt_usage?: UsageSnapshot["attempts"];
    } = JSON.parse(event.data);
    usage = {
      windows: new Map(Object.entries(agent_usage ?? {})),
      attempts: attempt_usage ?? {},
    };
    onUsage(usage);
    snapshot();
    if (openFlowId() !== null) refreshDetail("ready");
  });
  events.onerror = () => {
    if (!initialized) snapshot(); // Keep the initial list usable without SSE.
  };
  const jobFinished = "flow.job.finished.v2";
  const changed = (event: MessageEvent<string>) => {
    const {
      flow_id,
      payload,
    }: {
      flow_id: number;
      payload: { status?: FlowStatus | null };
    } = JSON.parse(event.data);
    invalidateList(flow_id);
    if (payload.status) applyStatus(flow_id, payload.status);
    if (event.type === jobFinished) onJobFinished(flow_id);
  };
  events.addEventListener("flow.status.v1", changed);
  events.addEventListener(jobFinished, changed);
  events.addEventListener("flow.detail.v1", (event: MessageEvent<string>) => {
    const { flow_id }: { flow_id: number } = JSON.parse(event.data);
    invalidateList();
    if (flow_id === openFlowId() || isWaitingFor(flow_id))
      refreshDetail("change");
  });
  return events;
}

export const getFlow = (id: number, signal?: AbortSignal, sync = true) =>
  api<FlowDetail>(`/api/flows/${id}`, sync ? {} : { sync: false }, signal);
export function archiveFlow(
  id: number,
  expectedAttemptId: number,
): Promise<FlowDetail>;
export function archiveFlow(
  id: number,
  expectedAttemptId: number,
  scope: string,
): Promise<ArchiveBatch>;
export function archiveFlow(
  id: number,
  expectedAttemptId: number,
  scope?: string,
) {
  return sendJson<FlowDetail | ArchiveBatch>(
    `/api/flows/${id}/archive`,
    "POST",
    {
      reason: "abandoned",
      summary: "",
      expected_attempt_id: expectedAttemptId,
      ...(scope === undefined ? {} : { include_descendants: true, scope }),
    },
  );
}
export const resumeFlow = (
  id: number,
  expectedAttemptId: number,
  codingAgent?: CodingAgent,
) =>
  sendJson<FlowDetail>(`/api/flows/${id}/resume`, "POST", {
    expected_attempt_id: expectedAttemptId,
    coding_agent: codingAgent,
  });
export const retryFlow = (id: number) =>
  sendJson<FlowDetail>(`/api/flows/${id}/retry`, "POST", {});

export async function appendAgentTask(
  id: number,
  instruction: string,
  requestId: string,
  files: File[] = [],
) {
  try {
    return await sendJson<FlowDetail>(`/api/flows/${id}/agent-tasks`, "POST", {
      instruction,
      request_id: requestId,
      ...(await imagePayload(files)),
    });
  } catch (error) {
    if (error instanceof ApiError) {
      const refusals: Record<string, string> = {
        image_budget_exceeded:
          "本 Flow 的图片已达到容量上限，请减少图片或缩小尺寸。",
        agent_task_busy:
          "Flow 仍有任务、反馈处理或结果待确认，请刷新后再发送。",
        agent_task_unavailable:
          "当前 Flow 无法接收消息，请刷新确认是否已归档。",
        agent_task_request_conflict:
          "此请求已用于其他内容，请刷新核对后再发送。",
        flow_not_found: "Flow 不存在，请返回看板。",
      };
      if (error.status === 401 || error.status === 403)
        throw new Error("登录失效或没有发送权限，请重新登录后再操作。");
      if (error.status === 422)
        throw new Error(
          files.length
            ? "未受理：请检查图片格式、大小及文字内容。"
            : "请输入 1–16000 字的有效内容。",
        );
      if (refusals[error.message]) throw new Error(refusals[error.message]);
    }
    throw new Error(
      "无法确认是否已发送。请先用顶部刷新核对；当前页面重试会复用请求，避免重复记录。",
    );
  }
}

const retryRefusals: Record<string, string> = {
  flow_not_found: "Flow 不存在，请刷新确认。",
  retry_no_change: "当前没有可重试的任务，请刷新确认状态。",
  retry_stop_pending: "仍在等待停止确认或结果对账，完成后再重试。",
  retry_delivery_closed: "PR 已关闭或暂停，请先重新打开并完成对账。",
  retry_result_pending: "结果仍待对账，请完成对账后再重试。",
  retry_flow_conflict: "同一 Issue 已有其他活跃 Flow，请先处理该 Flow。",
  retry_archived: "本次执行已归档，如需继续，请重新开工。",
  retry_delivery_merged: "PR 已合并，不能重跑编码或评审任务。",
  retry_archive_inactive: "PR 已合并，只能重试活跃 Flow 的归档。",
  retry_archive_binding_missing: "原执行绑定已失效，暂时无法重试归档。",
  retry_execution_unsettled: "执行仍在运行或状态未确认，确认结束后再重试。",
  retry_archive_worker_unavailable:
    "原 Worker 尚未在线或仍有任务，暂时无法重试归档。",
  retry_archive_missing: "没有失败的归档任务可重试，请刷新确认状态。",
};

/** Conflicts are refusals, while a lost write response has an unknown outcome. Never auto-resend. */
export function roundFailureMessage(
  action: "archive" | "resume",
  error: unknown,
): string {
  const label = action === "archive" ? "归档" : "重新开工";
  if (error instanceof ApiError) {
    if (error.status === 401) return "登录已失效，请重新登录后再操作。";
    if (error.status === 403) return "没有操作权限，或请求未通过同源校验。";
    const message = quotaMessage(error);
    if (message) return message;
    if (error.status === 404) return "Flow 不存在，请刷新确认。";
    if (error.status === 409)
      return `未受理${label}：执行身份、状态或安全条件不满足，请刷新核对后再操作（${error.message}）。`;
    if (error.status === 400 || error.status === 422)
      return `未受理${label}：请刷新核对当前执行（${error.message}）。`;
  }
  return `无法确认${label}是否已提交，请先刷新核对状态，不要直接重复提交。`;
}

/** A lost response can follow a committed write; never advise blindly resending it. */
export function retryFailureMessage(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) return "登录已失效，请重新登录后再操作。";
    if (error.status === 403) return "没有重试权限，或请求未通过同源校验。";
    if (error.status === 404 || error.status === 409) {
      return (
        retryRefusals[error.message] ?? "暂时无法重试，请刷新确认当前状态。"
      );
    }
  }
  return "无法确认重试是否已提交，请先刷新核对状态，不要直接重复提交。";
}

export const getJobs = (
  id: number,
  cursor: string | null,
  signal?: AbortSignal,
) => api<JobPage>(`/api/flows/${id}/jobs`, { cursor, limit: 50 }, signal);
export const getInferenceNotices = (
  id: number,
  params: { cursor?: string | null; snapshot?: number },
  signal: AbortSignal,
) =>
  api<InferenceNoticePage>(
    `/api/flows/${id}/inference-notices`,
    { ...params, limit: 20 },
    signal,
  );
export const getActivity = (
  id: number,
  params: {
    backward?: boolean;
    cursor?: string | null;
    snapshot?: number;
    refresh?: boolean;
    since?: number;
    parent?: string;
  },
  signal?: AbortSignal,
) =>
  api<ActivityPage>(
    `/api/flows/${id}/activity`,
    { ...params, limit: 20 },
    signal,
  );
export const getContent = (
  id: number,
  key: string,
  version: number,
  offset: number,
  limit: number,
  signal?: AbortSignal,
) =>
  sessionRead(
    contentCache,
    [id, key, version, offset, limit],
    () =>
      api<ContentPage>(
        `/api/flows/${id}/activity/content`,
        { key, version, offset, limit },
        signal,
      ),
    signal,
  );
export const getDiff = (
  id: number,
  key: string,
  version: number,
  signal?: AbortSignal,
) =>
  sessionRead(
    contentCache,
    [id, key, version, "diff"],
    () =>
      api<ContentPage>(
        `/api/flows/${id}/activity/content`,
        { key, version, compare: true },
        signal,
      ),
    signal,
  );
export const getThread = (
  id: number,
  parent: string,
  cursor: string | null,
  snapshot: number,
  signal?: AbortSignal,
) =>
  sessionRead(
    threadCache,
    [id, parent, cursor, snapshot],
    () => getActivity(id, { parent, cursor, snapshot }, signal),
    signal,
  );
