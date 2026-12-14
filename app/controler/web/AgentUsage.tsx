import { createContext, useContext, useEffect, useState } from "react";
import { agentLabels, type CodexUsage, type FlowDetail } from "./types";

const WEEK_MINUTES = 7 * 24 * 60;
export const CodexUsageContext = createContext<CodexUsage>(new Map());

export function AgentUsage({ flow }: { flow: FlowDetail }) {
  const codexUsage = useContext(CodexUsageContext);
  const agent = flow.current_attempt_coding_agent;
  const weekly =
    agent === "codex" && flow.worker_id
      ? codexUsage
          .get(flow.worker_id)
          ?.find((w) => w.window_minutes === WEEK_MINUTES)
      : undefined;
  const [now, setNow] = useState(Date.now);
  const reset = weekly && weekly.resets_at * 1000;
  // Expire the display locally. Only a coding job can supply a new reading.
  useEffect(() => {
    if (!reset || reset <= now) return;
    const expiry = window.setTimeout(
      () => setNow(Date.now()),
      Math.min(reset - Date.now(), 2_147_483_647),
    );
    return () => window.clearTimeout(expiry);
  }, [reset, now]);

  if (!agent) return null;
  const percent =
    weekly && reset && reset > now ? weekly.used_percent : undefined;
  const label = `${agentLabels[agent]} 周额度${percent === undefined ? "暂无数据" : `已用 ${percent}%`}`;
  return (
    <span
      className="agent-usage"
      role="img"
      aria-label={label}
      title={
        percent !== undefined && reset
          ? `${label} · ${new Date(reset).toLocaleString()} 重置`
          : label
      }
    >
      <svg viewBox="0 0 18 18" aria-hidden="true">
        <circle
          cx="9"
          cy="9"
          r="6"
          strokeDasharray={percent === undefined ? "2 2" : undefined}
        />
        {percent !== undefined && (
          <circle
            cx="9"
            cy="9"
            r="6"
            pathLength="100"
            strokeDasharray={`${percent} 100`}
            transform="rotate(-90 9 9)"
          />
        )}
      </svg>
      周 {percent === undefined ? "—" : `${percent}%`}
    </span>
  );
}
