import { useEffect, useState } from "react";
import { agentLabels, type FlowDetail } from "./types";

interface UsageWindow {
  used_percent: number;
  window_minutes: number;
  resets_at: number;
}

function duration(minutes: number) {
  if (minutes === 10080) return "周";
  if (minutes % 60 === 0) return `${minutes / 60}h`;
  return `${minutes}m`;
}

/** Mounted per attempt so a replacement agent never inherits the previous quota. */
export function AgentUsage({
  flow,
  lastFinishedJob,
}: {
  flow: FlowDetail;
  lastFinishedJob: number | null;
}) {
  const {
    id,
    current_attempt_id: attempt,
    current_attempt_coding_agent: agent,
  } = flow;
  const [windows, setWindows] = useState<UsageWindow[]>([]);
  useEffect(() => {
    if (agent !== "codex") return;
    const events = new EventSource(
      `/api/flows/${id}/agent-usage?attempt_id=${attempt}`,
    );
    // EventSource reconnects after EOF unless the client explicitly closes it.
    events.addEventListener("agent.usage.v1", (event: MessageEvent<string>) => {
      events.close();
      setWindows(JSON.parse(event.data));
    });
    events.onerror = () => {
      events.close();
      setWindows([]);
    };
    return () => events.close();
  }, [id, attempt, agent, lastFinishedJob]);

  useEffect(() => {
    if (!windows.length) return;
    const next = Math.min(...windows.map((w) => w.resets_at * 1000));
    const expiry = window.setTimeout(
      () => {
        setWindows((current) =>
          current.filter((w) => w.resets_at * 1000 > Date.now()),
        );
      },
      Math.min(next - Date.now(), 2_147_483_647),
    );
    return () => window.clearTimeout(expiry);
  }, [windows]);

  if (!agent) return null;
  return (
    <span className="agent-usage" role="group" aria-label="编码代理额度用量">
      {agentLabels[agent]} {windows.length ? "已用" : "用量暂无数据"}
      {windows.map(({ used_percent, window_minutes, resets_at }, index) => (
        <span
          key={index}
          title={`会话最近记录 · ${new Date(resets_at * 1000).toLocaleString()} 重置`}
        >
          {duration(window_minutes)} {used_percent}%
        </span>
      ))}
    </span>
  );
}
