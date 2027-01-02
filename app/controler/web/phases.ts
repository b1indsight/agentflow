import type {
  ArchiveReason,
  CancellationProgress,
  FlowSummary,
  Phase,
} from "./types";

/** Shared display order and labels, independent of the preview data source. */
export const phases: readonly (readonly [Phase, string])[] = [
  ["queued", "待处理"],
  ["running", "进行中"],
  ["review", "待审核"],
  ["blocked", "受阻"],
  ["archived", "已归档"],
];

export const archiveReasonLabels: Record<ArchiveReason, string> = {
  succeeded: "成功",
  abandoned: "废弃",
};

/** Primary badges use the five-column projection, never the finalizing lifecycle or job action. */
export function flowLabel({
  phase,
  archive_reason,
  history_only,
}: Pick<FlowSummary, "phase" | "archive_reason" | "history_only">): string {
  if (history_only) return "历史记录 · 只读";
  const label = phases.find(([value]) => value === phase)![1];
  return phase === "archived" && archive_reason
    ? `${label} · ${archiveReasonLabels[archive_reason]}`
    : label;
}

/** Execution details can expose finalization without claiming the round is already archived. */
export function actionLabel(flow: FlowSummary): string {
  if (flow.lifecycle === "archived") return flowLabel(flow);
  if (flow.lifecycle === "finalizing") return "正在收尾（finalizing）";
  const { action } = flow;
  if (action === "archive_blocked") return "收尾受阻";
  if (action === "awaiting_input") return "编码已暂停";
  return action;
}

/** Business archival can precede both stop confirmation and slot release. */
export function cancellationLabel(progress: CancellationProgress): string {
  const outcome = {
    cancelled: "已接收取消",
    merged: "PR 已合并",
    closed: "PR 未合并关闭",
    finished: "执行收尾",
  }[progress.outcome];
  const stop = {
    not_required: "无需停止",
    not_received: "Worker 已确认未接单",
    pending: "正在停止",
    stopped: "已停止，等待结算",
    confirmed: "已确认停止",
    unknown: "停止状态未知",
  }[progress.stop];
  const workspace = {
    unassigned: "未分配工作区",
    held: "工作区仍占用",
    reclaiming: "工作区回收中",
    released: "槽位已释放",
    unknown: "工作区归属待核实",
  }[progress.workspace];
  const reasons = {
    worker_offline: "等待 Worker 重连",
    ownership_unknown: "进程所有权待核实",
    waiting_exit: "等待执行进程退出",
    cleanup_failed: "执行器清理失败，等待重连重试",
    pending_result: "等待结果应用",
    remote_effect: "等待远端对账",
    execution_unsettled: "执行结果待核实",
    binding_unknown: "缺少绑定证据",
  };
  return [
    outcome,
    stop,
    workspace,
    ...progress.blockers.map((key) => reasons[key]),
  ].join(" · ");
}
