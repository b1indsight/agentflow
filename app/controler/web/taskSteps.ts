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

type Step = { title: string; status: keyof typeof stepLabels };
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
  if (
    !Array.isArray(args?.steps) ||
    Object.keys(args).length !== 1 ||
    args.steps.length !== counts.total
  )
    return;
  let done = 0;
  for (const step of args.steps) {
    if (
      typeof step?.title !== "string" ||
      !step.title.trim() ||
      typeof step.status !== "string" ||
      !Object.hasOwn(stepLabels, step.status) ||
      Object.keys(step).length !== 2
    )
      return;
    if (step.status === "done") done++;
  }
  if (done === counts.done) return args.steps;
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
    const { attempt_id, session_id, session_generation, call_id } =
      record.metadata;
    if (
      attempt_id !== attempt ||
      typeof session_id !== "string" ||
      !session_id ||
      typeof session_generation !== "number" ||
      typeof call_id !== "string" ||
      !call_id
    )
      continue;
    const pair = JSON.stringify([session_id, session_generation, call_id]);
    if (
      record.kind === "tool_result" &&
      record.step &&
      record.step !== "call"
    ) {
      results.set(pair, record.step);
    }
    if (record.kind !== "tool_call") continue;
    const counts = results.get(pair);
    results.delete(pair);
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
