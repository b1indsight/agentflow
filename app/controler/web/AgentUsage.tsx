import { ChartColumn } from "lucide-react";
import { createContext, useId, useContext, useEffect, useState } from "react";
import {
  agentLabels,
  type UsageSnapshot,
  type FlowDetail,
  type UsageWindow,
  type TokenUsage,
} from "./types";

const periods = [
  { minutes: 5 * 60, label: "5h", name: "5 小时" },
  { minutes: 7 * 24 * 60, label: "周", name: "周" },
];
export const emptyUsage: UsageSnapshot = { windows: new Map(), sessions: {} };
export const UsageSnapshotContext = createContext(emptyUsage);

export function AgentUsage({ flow }: { flow: FlowDetail }) {
  const usageSnapshot = useContext(UsageSnapshotContext);
  const agent = flow.current_attempt_coding_agent;
  if (!agent) return null;
  const session = usageSnapshot.sessions[flow.current_attempt_id];
  const key =
    session?.quota_key ??
    ((agent === "codex" || agent === "codex-app-server") && flow.worker_id
      ? `codex:${flow.worker_id}`
      : undefined);
  const windows = key ? usageSnapshot.windows.get(key) : undefined;
  const tokens = session?.tokens;
  return (
    <>
      {tokens && (
        <SessionTokens key={flow.current_attempt_id} tokens={tokens} />
      )}
      {periods.map(({ minutes, label, name }) => (
        <UsageRing
          key={minutes}
          label={label}
          name={`${agentLabels[agent]} ${name}额度`}
          reading={windows?.find((w) => w.window_minutes === minutes)}
        />
      ))}
    </>
  );
}

const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 2,
});

function SessionTokens({ tokens }: { tokens: TokenUsage }) {
  const id = useId();
  const rows = [
    ["输入", tokens.input_tokens],
    ["其中缓存输入", tokens.cached_input_tokens],
    ["输出", tokens.output_tokens],
    ["其中推理输出", tokens.reasoning_output_tokens],
    ["合计", tokens.total_tokens],
  ] as const;
  return (
    <>
      <button
        type="button"
        className="session-tokens"
        popoverTarget={id}
        aria-label={`会话累计 ${tokens.total_tokens.toLocaleString("en-US")} Token，查看明细`}
      >
        <ChartColumn aria-hidden="true" />
        {compact.format(tokens.total_tokens)}
      </button>
      <div id={id} popover="auto" className="token-details">
        <strong>会话累计 Token</strong>
        <dl>
          {rows.map(([label, count]) => (
            <div key={label}>
              <dt>{label}</dt>
              <dd>{count?.toLocaleString("en-US") ?? "—"}</dd>
            </div>
          ))}
        </dl>
      </div>
    </>
  );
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
  const reset =
    reading?.resets_at == null ? undefined : reading.resets_at * 1000;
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
    reading && (reset === undefined || reset > now)
      ? reading.used_percent
      : undefined;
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
