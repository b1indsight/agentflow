import { getContent } from "./api";
import type { ActivityIdentity, ActivityItem } from "./types";
import { CODE_CHARS } from "./windowing";

export const stepLabels = {
  pending: "待开始",
  in_progress: "进行中",
  done: "已完成",
  skipped: "已跳过",
  failed: "失败",
};

type Step = { title: string; status: keyof typeof stepLabels; depth?: number };
type Counts = { done: number; total: number };
export type StepEvent = "call" | Counts;
export type Checklist = {
  attempt: number;
  key: string;
  version: number;
  steps: Step[];
};

function parse(text: string) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

/** Retain only pairing hints when a history page loses its bodies. */
export function stepEvent(item: ActivityItem): StepEvent | undefined {
  if (
    item.source !== "worker" ||
    item.deleted ||
    item.metadata.source_truncated
  )
    return;
  if (
    item.kind === "tool_call" &&
    item.author === "assistant" &&
    item.title === "update_steps"
  )
    return "call";
  if (
    item.kind !== "tool_result" ||
    item.author !== "tool" ||
    !item.body.includes('"changed"') ||
    Array.from(item.body).length !== item.body_length
  )
    return;
  const result = parse(item.body);
  if (
    typeof result?.changed === "boolean" &&
    Number.isSafeInteger(result.done) &&
    Number.isSafeInteger(result.total) &&
    Object.keys(result).length === 3
  )
    return { done: result.done, total: result.total };
}

function checkedSteps(body: string, counts: Counts): Step[] | undefined {
  const args = parse(body);
  if (!Array.isArray(args?.steps) || Object.keys(args).length !== 1) return;
  // Keep one row per task in display order so the scroll target and counts
  // include descendants, even after the original history body is evicted.
  const rows: Step[] = [];
  const stack = [{ items: args.steps, index: 0 }];
  let done = 0;
  while (stack.length) {
    const depth = stack.length - 1;
    const group = stack[depth];
    if (group.index === group.items.length) {
      stack.pop();
      continue;
    }
    const step = group.items[group.index++];
    if (
      rows.length >= counts.total ||
      typeof step?.title !== "string" ||
      !step.title.trim() ||
      typeof step.status !== "string" ||
      !Object.hasOwn(stepLabels, step.status) ||
      (step.children !== undefined && !Array.isArray(step.children)) ||
      Object.keys(step).length !== (step.children === undefined ? 2 : 3)
    )
      return;
    const row: Step = { title: step.title, status: step.status };
    if (depth) row.depth = depth;
    rows.push(row);
    if (step.status === "done") done++;
    if (step.children?.length) stack.push({ items: step.children, index: 0 });
  }
  if (rows.length === counts.total && done === counts.done) return rows;
}

async function argumentsBody(
  flowId: number,
  call: ActivityIdentity,
  item: ActivityItem | undefined,
  signal: AbortSignal,
) {
  let body = item?.version === call.version ? item.body : "";
  let offset = Array.from(body).length;
  while (offset < call.body_length) {
    const page = await getContent(
      flowId,
      call.key,
      call.version,
      offset,
      CODE_CHARS,
      signal,
    ).catch(() => null);
    if (signal.aborted || !page) return null;
    if (
      page.key !== call.key ||
      page.version !== call.version ||
      page.total !== call.body_length ||
      !page.text
    )
      return;
    body += page.text;
    offset += Array.from(page.text).length;
  }
  if (offset === call.body_length) return body;
}

/** Search in timeline order, independent of tool group expansion or network arrival order. */
export async function latestChecklist(
  flowId: number,
  attempt: number,
  records: ActivityIdentity[],
  items: Map<string, ActivityItem>,
  previous: Checklist | undefined,
  signal: AbortSignal,
): Promise<Checklist | undefined> {
  const results = new Map<string, Counts>();
  for (let i = records.length - 1; i >= 0; i--) {
    const record = records[i];
    if (
      record.source !== "worker" ||
      record.attempt_id !== attempt ||
      record.deleted
    )
      continue;
    const { attempt_id, call_id } = record.metadata;
    if (attempt_id !== attempt || typeof call_id !== "string" || !call_id)
      continue;
    if (
      record.kind === "tool_result" &&
      record.step &&
      record.step !== "call"
    ) {
      results.set(call_id, record.step);
    }
    if (record.kind !== "tool_call") continue;
    const counts = results.get(call_id);
    results.delete(call_id);
    if (!counts || record.step !== "call") continue;
    const { key, version } = record;
    const cached =
      previous?.attempt === attempt &&
      previous.key === key &&
      previous.version === version;
    if (
      cached &&
      previous.steps.length === counts.total &&
      previous.steps.filter((s) => s.status === "done").length === counts.done
    )
      return previous;
    const body = await argumentsBody(flowId, record, items.get(key), signal);
    // A failed content read must not roll back progress to an older call.
    if (body === null)
      return previous?.attempt === attempt ? previous : undefined;
    const steps = body && checkedSteps(body, counts);
    if (steps) return { attempt, key, version, steps };
  }
}
