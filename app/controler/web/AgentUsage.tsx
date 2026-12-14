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
export function AgentUsage({ flow }: { flow: FlowDetail }) {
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
    let expiry: number | undefined;
    events.addEventListener("agent.usage.v1", (event: MessageEvent<string>) => {
      const snapshot: UsageWindow[] = JSON.parse(event.data);
      // Drop each window at reset, and the entire snapshot after two missed updates.
      const stale = Date.now() + 120_000;
      const update = () => {
        const now = Date.now();
        const live = snapshot.filter(
          (w) => now < stale && now < w.resets_at * 1000,
        );
        setWindows(live);
        if (live.length) {
          const next = Math.min(stale, ...live.map((w) => w.resets_at * 1000));
          expiry = window.setTimeout(update, next - now);
        }
      };
      window.clearTimeout(expiry);
      update();
    });
    events.onerror = () => {
      if (events.readyState === EventSource.CLOSED) {
        window.clearTimeout(expiry);
        setWindows([]);
      }
    };
    return () => {
      window.clearTimeout(expiry);
      events.close();
    };
  }, [id, attempt, agent]);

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
