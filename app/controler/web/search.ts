import type { FlowSummary, Phase } from "./types";
import { phases } from "./phases";

export interface SearchQuery {
  terms: string[];
  repo?: string;
  lifecycle?: "active" | "archived";
  needsInput?: true;
  status?: Phase;
  issue?: number;
  pr?: number;
}

/** Validate submitted syntax; the backend owns repository membership and filtering. */
export function parseSearch(
  raw: string,
  repos: readonly string[],
): { ok: true; query: SearchQuery } | { ok: false; error: string } {
  const tokens = raw.match(/(?:[^\s"]|"[^"]*")+/g) ?? [];
  if ((raw.match(/"/g)?.length ?? 0) % 2)
    return { ok: false, error: "请补全成对的双引号。" };
  const query: SearchQuery = { terms: [] };
  const seen = new Set<string>();
  for (const token of tokens) {
    if (token.startsWith('"') || !token.includes(":")) {
      query.terms.push(token.replaceAll('"', "").toLowerCase());
      continue;
    }
    const colon = token.indexOf(":"),
      key = token.slice(0, colon).toLowerCase(),
      value = token.slice(colon + 1).replaceAll('"', "");
    if (seen.has(key))
      return { ok: false, error: `筛选条件 ${key}: 只能出现一次。` };
    seen.add(key);
    switch (key) {
      case "repo": {
        if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(value))
          return { ok: false, error: "repo: 使用 owner/name 格式。" };
        query.repo = value;
        break;
      }
      case "is":
        if (value === "needs-input") {
          query.needsInput = true;
          break;
        }
        if (value !== "active" && value !== "archived")
          return {
            ok: false,
            error:
              "is: 支持 active（活跃）、archived（已归档）或 needs-input（需你回复）。",
          };
        query.lifecycle = value;
        break;
      case "status": {
        const phase = phases.find(([name]) => name === value)?.[0];
        if (!phase)
          return {
            ok: false,
            error: "请选择待处理、进行中、待审核、受阻或已归档阶段。",
          };
        query.status = phase;
        break;
      }
      case "issue":
      case "pr": {
        const number = Number(value);
        if (
          !/^\d+$/.test(value) ||
          !Number.isSafeInteger(number) ||
          number >= 2 ** 31 ||
          number <= 0
        )
          return { ok: false, error: `${key}: 后请输入有效的正整数编号。` };
        query[key] = number;
        break;
      }
      default:
        return {
          ok: false,
          error: `暂不支持 ${key}:，可用 repo:、is:、status:、issue:、pr:。`,
        };
    }
  }
  return { ok: true, query };
}

/** Recheck an already loaded row against the console list's filters after a detail update. */
export function matchesSearch(q: SearchQuery, f: FlowSummary): boolean {
  const text = [f.title, f.id, f.issue_number, f.pr_number, f.repo]
    .filter((part) => part !== null)
    .join(" ")
    .toLowerCase();
  return (
    (!q.repo || q.repo.toLowerCase() === f.repo.toLowerCase()) &&
    (!q.lifecycle ||
      (q.lifecycle === "archived") === (f.lifecycle === "archived")) &&
    (!q.needsInput || f.finish_reason === "needs_input") &&
    (!q.status || q.status === f.phase) &&
    (!q.issue || q.issue === f.issue_number) &&
    (!q.pr || q.pr === f.pr_number) &&
    q.terms.every((term) => text.includes(term))
  );
}
