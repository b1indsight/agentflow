import { createContext, useContext, useEffect, useState } from "react";
import { agentLabels, type CodexUsage, type FlowDetail } from "./types";

function duration(minutes: number) {
  if (minutes === 10080) return "周";
  if (minutes % 60 === 0) return `${minutes / 60}h`;
  return `${minutes}m`;
}

export const CodexUsageContext = createContext<CodexUsage>(new Map());

export function AgentUsage({ flow }: { flow: FlowDetail }) {
  const codexUsage = useContext(CodexUsageContext);
  const agent = flow.current_attempt_coding_agent;
  const snapshot =
    agent === "codex" && flow.worker_id
      ? codexUsage.get(flow.worker_id)
      : undefined;
  const [now, setNow] = useState(Date.now);
  const windows = snapshot?.filter((w) => w.resets_at * 1000 > now) ?? [];
  const next = Math.min(...windows.map((w) => w.resets_at * 1000));
  // A reset only changes what is visible. The next reading comes from a coding job.
  useEffect(() => {
    if (!Number.isFinite(next)) return;
    const expiry = window.setTimeout(
      () => setNow(Date.now()),
      Math.min(next - Date.now(), 2_147_483_647),
    );
    return () => window.clearTimeout(expiry);
  }, [next, now]);

  if (!agent) return null;
  return (
    <span className="agent-usage" role="group" aria-label="编码代理额度用量">
      {agentLabels[agent]} {windows.length ? "已用" : "用量暂无数据"}
      {windows.map(({ used_percent, window_minutes, resets_at }, index) => (
        <span
          key={index}
          title={`Worker 最近上报 · ${new Date(resets_at * 1000).toLocaleString()} 重置`}
        >
          {duration(window_minutes)} {used_percent}%
        </span>
      ))}
    </span>
  );
}
