import { useEffect, useId, useRef, useState } from "react";
import { RefreshCw, Save } from "lucide-react";
import { ApiError, workerAgentSettings } from "./api";
import { Button } from "./components/ui/button";
import { Select } from "./components/ui/select";
import { errorMessage, useAbortController } from "./hooks";
import { agentLabels, type CodingAgent, type WorkerAgent } from "./types";

function workerLabel(worker: WorkerAgent) {
  return worker.name === worker.worker_id
    ? worker.name
    : `${worker.name} (${worker.worker_id})`;
}

/** Saves one stable worker ID at a time; explicit readback resolves conflicts or lost responses. */
export function WorkerAgentSettings({ refresh }: { refresh: number }) {
  const id = useId();
  const reading = useAbortController();
  const writing = useRef(false);
  const [workers, setWorkers] = useState<WorkerAgent[]>([]);
  const [drafts, setDrafts] = useState<Map<string, CodingAgent | null>>(
    new Map(),
  );
  const [busy, setBusy] = useState(true);
  const [locked, setLocked] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const read = () => {
    if (writing.current) return;
    setBusy(true);
    setNotice("正在读取 Worker 设置…");
    setError("");
    void reading.run(workerAgentSettings, {
      onSuccess: (result) => {
        setWorkers(result);
        setLocked(false);
        setNotice(
          locked ? "已重新读取。请核对各 Worker 的当前设置后再保存。" : "",
        );
      },
      onError: (err) => {
        setError(`Worker 设置读取失败：${errorMessage(err, "请求失败")}`);
        setNotice("");
        setLocked(true);
      },
      onFinally: (aborted) => !aborted && setBusy(false),
    });
  };
  useEffect(() => {
    read();
    return () => reading.abort();
  }, [refresh]);

  const save = async (worker: WorkerAgent, agent: CodingAgent | null) => {
    if (writing.current || busy || locked) return;
    writing.current = true;
    setBusy(true);
    setError("");
    setNotice(`正在保存 ${workerLabel(worker)}…`);
    try {
      const result = await workerAgentSettings(undefined, {
        worker_id: worker.worker_id,
        default_coding_agent: agent,
        expected_default_coding_agent: worker.default_coding_agent,
      });
      setWorkers(result);
      setDrafts((prior) => {
        const next = new Map(prior);
        next.delete(worker.worker_id);
        return next;
      });
      setNotice(`${workerLabel(worker)} 的默认编码 Agent 已保存。`);
    } catch (err) {
      setNotice("");
      const refused =
        err instanceof ApiError && err.status >= 400 && err.status < 500;
      setError(
        `${workerLabel(worker)}：${refused ? `未保存（${err.message}）` : "保存结果未知"}。请重新读取并核对。`,
      );
      setLocked(true);
    } finally {
      writing.current = false;
      setBusy(false);
    }
  };

  return (
    <section className="content" aria-labelledby={`${id}-workers`}>
      <div className="settings-catalog-heading">
        <h2 id={`${id}-workers`}>Worker 与编码后端</h2>
        <Button
          type="button"
          className="btn"
          size="icon"
          aria-label="重新读取 Worker 设置"
          title="重新读取 Worker 设置"
          disabled={busy}
          onClick={() => void read()}
        >
          <RefreshCw aria-hidden="true" />
        </Button>
      </div>
      {workers.map((w, index) => {
        const saved = w.default_coding_agent;
        const value = drafts.has(w.worker_id)
          ? (drafts.get(w.worker_id) ?? null)
          : saved;
        const allowed = w.allowed_coding_agents;
        const unavailable = value !== null && !allowed.includes(value);
        return (
          <form
            className="settings-agent settings-worker"
            data-dirty={value !== saved || undefined}
            key={w.worker_id}
            aria-label={workerLabel(w)}
            onSubmit={(e) => {
              e.preventDefault();
              if (!unavailable && value !== saved) void save(w, value);
            }}
          >
            <div className="settings-field">
              <label htmlFor={`${id}-${index}`}>{workerLabel(w)}</label>
              <p className="settings-catalog-notice">
                授权后端：{allowed.map((a) => agentLabels[a]).join("、")}
              </p>
              <Select
                id={`${id}-${index}`}
                value={value ?? ""}
                disabled={busy}
                onChange={(e) => {
                  const next =
                    allowed.find((a) => a === e.target.value) ?? null;
                  setDrafts((prior) => new Map(prior).set(w.worker_id, next));
                  setNotice("");
                }}
              >
                <option value="">
                  使用 Worker 启动配置（{agentLabels[w.coding_agent]}）
                </option>
                {unavailable && (
                  <option value={value} disabled>
                    {agentLabels[value]} · 未授权
                  </option>
                )}
                {allowed.map((a) => (
                  <option key={a} value={a}>
                    {agentLabels[a]}
                  </option>
                ))}
              </Select>
            </div>
            <Button
              type="submit"
              className="btn settings-save"
              disabled={busy || locked || value === saved || unavailable}
            >
              <Save aria-hidden="true" />
              保存默认值
            </Button>
            {saved && !allowed.includes(saved) ? (
              <p className="settings-error">
                当前设置 {agentLabels[saved]} 已不在授权范围内。
              </p>
            ) : (
              value !== saved && (
                <p className="settings-catalog-notice">
                  当前设置：{saved ? agentLabels[saved] : "使用启动配置"}
                </p>
              )
            )}
          </form>
        );
      })}
      {!busy && !error && !workers.length && <p>暂无已登记的编码 Worker。</p>}
      <div aria-live="polite">{notice}</div>
      {error && (
        <p role="alert" className="settings-error">
          {error}
        </p>
      )}
    </section>
  );
}
