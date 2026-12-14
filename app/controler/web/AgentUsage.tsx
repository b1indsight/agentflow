import { createContext, useContext, useEffect, useState } from "react";
import {
  agentLabels,
  type CodexUsage,
  type FlowDetail,
  type UsageWindow,
} from "./types";

const periods = [
  { minutes: 5 * 60, label: "5h", name: "5 小时" },
  { minutes: 7 * 24 * 60, label: "周", name: "周" },
];
export const CodexUsageContext = createContext<CodexUsage>(new Map());

export function AgentUsage({ flow }: { flow: FlowDetail }) {
  const codexUsage = useContext(CodexUsageContext);
  const agent = flow.current_attempt_coding_agent;
  if (!agent) return null;
  const windows =
    agent === "codex" && flow.worker_id
      ? codexUsage.get(flow.worker_id)
      : undefined;
  return periods.map(({ minutes, label, name }) => (
    <UsageRing
      key={minutes}
      label={label}
      name={`${agentLabels[agent]} ${name}额度`}
      reading={windows?.find((w) => w.window_minutes === minutes)}
    />
  ));
}

function UsageRing({
  label,
  name,
  reading,
}: {
  label: string;
  name: string;
  reading: UsageWindow | undefined;
}) {
  const [now, setNow] = useState(Date.now);
  const reset = reading && reading.resets_at * 1000;
  // Expire the display locally. Only a coding job can supply a new reading.
  useEffect(() => {
    if (!reset || reset <= now) return;
    const expiry = window.setTimeout(
      () => setNow(Date.now()),
      Math.min(reset - Date.now(), 2_147_483_647),
    );
    return () => window.clearTimeout(expiry);
  }, [reset, now]);

  const percent =
    reading && reset && reset > now ? reading.used_percent : undefined;
  const description =
    percent === undefined ? `${name}暂无数据` : `${name}已用 ${percent}%`;
  return (
    <span
      className="agent-usage"
      role="img"
      aria-label={description}
      title={
        percent !== undefined && reset
          ? `${description} · ${new Date(reset).toLocaleString()} 重置`
          : description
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
      {label} {percent === undefined ? "—" : `${percent}%`}
    </span>
  );
}
