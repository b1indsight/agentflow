import type { ActivityIdentity, ActivityItem } from "./types";

type Snapshot = {
  kind: "snapshot";
  groups: { ids: string[]; state: string }[];
};
export type CommandEvent =
  | Snapshot
  | { kind: "start" }
  | { kind: "poll"; id: string }
  | { kind: "running"; id: string }
  | { kind: "exit"; code: number };

export interface CommandStatus {
  id: string;
  state: string;
  exitCode?: number;
}

/** Only a complete, standalone developer message describes a session snapshot. */
export function commandSnapshot(text: string): Snapshot | undefined {
  const body = /^<command_sessions>([^<]*)<\/command_sessions>$/
    .exec(text.trim())?.[1]
    .trim();
  if (!body) return;
  const groups: Snapshot["groups"] = [];
  if (body === "none") return { kind: "snapshot", groups };
  const seen = new Set<string>();
  for (const part of body.split("|")) {
    const match =
      /^(running|exited; poll to collect)\s+(\d+(?:\s+\d+)*)(?:\s+(\(in use\)))?$/.exec(
        part.trim(),
      );
    if (!match) return;
    const ids = match[2].split(/\s+/);
    const running = match[1] === "running";
    if (match[3] && (!running || ids.length !== 1)) return;
    for (const id of ids) {
      if (seen.has(id)) return;
      seen.add(id);
    }
    groups.push({
      ids,
      state: match[3]
        ? "运行中，已占用"
        : running
          ? "运行中"
          : "已退出，待读取结果",
    });
  }
  return { kind: "snapshot", groups };
}

/** Keep only structured hints from the first returned exec block, never the command or stdout. */
export function commandEvent(entry: ActivityItem): CommandEvent | undefined {
  if (entry.source !== "worker" || entry.deleted) return;
  const text = entry.body;
  if (
    entry.kind === "message" &&
    entry.author === "developer" &&
    text.trimStart().startsWith("<command_sessions>") &&
    entry.body_length === Array.from(text).length
  )
    return commandSnapshot(text);
  if (entry.kind === "tool_call" && entry.title === "exec") {
    if (/^\s*text\(\s*await\s+tools\.exec_command\(/.test(text))
      return { kind: "start" };
    const poll =
      /^\s*text\(\s*await\s+tools\.write_stdin\(\s*\{\s*["']?session_id["']?\s*:\s*(\d+)\s*[,}]/.exec(
        text,
      );
    if (poll) return { kind: "poll", id: poll[1] };
  }
  if (entry.kind !== "tool_result") return;
  const line =
    /^(?:Script completed\nWall time [\d.]+ seconds\nOutput:\n\s*)?(\{[^\n]*\})\s*(?:\n|$)/.exec(
      text,
    )?.[1];
  if (!line || !line.includes('"chunk_id"')) return;
  try {
    const result = JSON.parse(line);
    if (
      typeof result.chunk_id !== "string" ||
      typeof result.wall_time_seconds !== "number"
    )
      return;
    if (Number.isSafeInteger(result.session_id))
      return { kind: "running", id: String(result.session_id) };
    if (Number.isSafeInteger(result.exit_code))
      return { kind: "exit", code: result.exit_code };
  } catch {
    // A paged result can end partway through JSON. Leave that record unlinked.
  }
}

/** Match only within one worker session generation. A poll updates the original call. */
export function commandTracker() {
  const sessions = new Map<string, Map<string, CommandStatus>>();
  function scope(entry: ActivityIdentity) {
    const { attempt_id, session_id, session_generation } = entry.metadata;
    if (
      typeof attempt_id !== "number" ||
      typeof session_id !== "string" ||
      !session_id ||
      typeof session_generation !== "number"
    )
      return;
    return JSON.stringify([
      entry.attempt_id,
      attempt_id,
      session_id,
      session_generation,
      entry.prior,
      entry.parent_key,
    ]);
  }
  return {
    result(call: ActivityIdentity, result: ActivityIdentity) {
      const action = call.command;
      const event = result.command;
      if (!event || !action) return;
      const key = scope(call);
      if (!key) return;
      const active = sessions.get(key);
      if (action.kind === "start" && event.kind === "running") {
        const status = { id: event.id, state: "运行中" };
        const commands = active ?? new Map<string, CommandStatus>();
        commands.set(event.id, status);
        sessions.set(key, commands);
        return status;
      }
      if (action.kind === "poll" && event.kind === "exit") {
        const command = active?.get(action.id);
        if (command) {
          command.exitCode = event.code;
          command.state = event.code === 0 ? "执行成功" : "执行失败";
        }
      }
    },
    // Keep a standalone row whenever any listed command cannot be accounted for.
    consume(entry: ActivityIdentity) {
      const event = entry.command;
      if (event?.kind !== "snapshot") return false;
      const key = scope(entry);
      const active = key && sessions.get(key);
      if (!active || !active.size) return false;
      const listed = new Map<string, string>();
      for (const { ids, state } of event.groups)
        for (const id of ids) listed.set(id, state);
      const matched = Array.from(listed.keys()).every((id) => active.has(id));
      for (const [id, command] of active) {
        if (command.exitCode === undefined)
          command.state = listed.get(id) ?? "已结束，结果未知";
        if (!listed.has(id)) active.delete(id);
      }
      return matched;
    },
  };
}
