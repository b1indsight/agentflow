import { useRef, useState } from "react";
import { Archive, RefreshCw, X } from "lucide-react";
import { ApiError, getFlow, sendJson } from "./api";
import { Button } from "./components/ui/button";
import { phases } from "./phases";
import type {
  ArchiveReason,
  FlowDetail,
  FlowLifecycle,
  FlowSummary,
} from "./types";

type Target = {
  flow_id: number;
  attempt_id: number;
  title: string;
  state: FlowLifecycle;
  reasons: ("root" | "descendant" | "dependency" | "merged")[];
  sources: number[];
  pr_number: number | null;
};
type Preview = {
  scope: string;
  targets: Target[];
  skipped: { flow_id: number; reason: "archived" | "finalizing" }[];
  external_dependencies: {
    upstream_id: number;
    downstream_id: number;
    effect: "cancelled" | "unchanged";
  }[];
};
type Result = {
  flow_id: number;
  lifecycle: FlowLifecycle;
  archive_reason: ArchiveReason | null;
};

function outcome(row: Pick<Result, "lifecycle" | "archive_reason">) {
  if (row.lifecycle === "archived")
    return row.archive_reason === "succeeded" ? "已成功归档" : "已归档";
  return row.lifecycle === "finalizing" ? "收尾中" : "尚未归档";
}

export function ArchiveTree({
  flow,
  disabled,
  onChanged,
}: {
  flow: FlowSummary;
  disabled: boolean;
  onChanged: (detail: FlowDetail) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [preview, setPreview] = useState<Preview>();
  const [results, setResults] = useState<Map<number, string>>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const path = `/api/flows/${flow.id}/archive-tree`;
  const body = { expected_attempt_id: flow.current_attempt_id };
  const active =
    !flow.archive_reason &&
    !["archived", "finalizing"].includes(flow.lifecycle);
  const descendants =
    preview?.targets.filter((t) => t.reasons.includes("descendant")).length ??
    0;

  async function load(message = "") {
    setPreview(undefined);
    setResults(undefined);
    setBusy(true);
    setError(message);
    try {
      setPreview(await sendJson<Preview>(path + "/preview", "POST", body));
    } catch {
      setError("无法核实归档范围，请刷新任务后重试。");
    } finally {
      setBusy(false);
    }
  }

  async function refresh(targets: Target[]) {
    setBusy(true);
    const next = new Map<number, string>();
    for (const item of targets) {
      try {
        const detail = await getFlow(item.flow_id, undefined, false);
        if (detail.id === flow.id) onChanged(detail);
        next.set(
          item.flow_id,
          detail.current_attempt_id !== item.attempt_id
            ? "已重新开工，轮次已变"
            : detail.action === "archive_blocked"
              ? "收尾受阻 · " + detail.reason
              : outcome(detail),
        );
      } catch {
        next.set(item.flow_id, "结果未知，请刷新");
      }
    }
    setResults(next);
    setBusy(false);
  }

  async function confirm(plan: Preview) {
    setBusy(true);
    setError("");
    try {
      const batch = await sendJson<{ results: Result[] }>(path, "POST", {
        ...body,
        scope: plan.scope,
      });
      setResults(
        new Map(batch.results.map((row) => [row.flow_id, outcome(row)])),
      );
    } catch (e) {
      if (e instanceof ApiError && e.status === 409) {
        await load("影响范围已变化，请重新核对后确认。");
        return;
      }
      setError("未收到归档确认，已尝试核对各项状态。请先刷新，避免重复提交。");
      await refresh(plan.targets);
      return;
    }
    setBusy(false);
    getFlow(flow.id, undefined, false)
      .then(onChanged)
      .catch(() => setError("任务详情刷新失败，请刷新归档结果。"));
  }

  return (
    <>
      {active && (
        <Button
          className="btn"
          disabled={disabled || busy}
          onClick={() => {
            dialog.current?.showModal();
            void load();
          }}
        >
          <Archive />
          归档当前和活跃子孙…
        </Button>
      )}
      <dialog
        ref={dialog}
        className="workspace-dialog archive-tree"
        aria-label="归档当前和活跃子孙"
        onCancel={(e) => {
          if (busy && preview && !results) e.preventDefault();
        }}
      >
        <header className="workspace-dialog-header">
          <h2>{results ? "归档结果" : "归档当前和活跃子孙"}</h2>
          <Button
            className="btn"
            disabled={busy && !!preview && !results}
            aria-label="关闭归档清单"
            title="关闭归档清单"
            onClick={() => dialog.current?.close()}
          >
            <X />
          </Button>
        </header>
        <div className="archive-impact">
          {results && (
            <p>业务归档后，原 Worker 可能仍在确认停止和回收工作区。</p>
          )}
          {error && <p role="alert">{error}</p>}
          {busy && (
            <p role="status">
              {results
                ? "正在刷新…"
                : preview
                  ? "正在请求归档…"
                  : "正在核实影响范围…"}
            </p>
          )}
          {preview && (
            <>
              {!results &&
                (descendants ? (
                  <>
                    <strong>
                      共处理 {preview.targets.length} 个 Flow，含当前、
                      {descendants} 个活跃子孙和{" "}
                      {preview.targets.length - descendants - 1}{" "}
                      个树外等待者。已有 PR 将保留。
                    </strong>
                    {preview.external_dependencies.length > 0 && (
                      <div role="alert">
                        存在树外依赖
                        {preview.external_dependencies.map((e) => (
                          <div key={e.upstream_id + "-" + e.downstream_id}>
                            #{e.downstream_id} 依赖 #{e.upstream_id} ·{" "}
                            {e.effect === "cancelled"
                              ? "树外等待者也将取消"
                              : "树外任务不受影响"}
                          </div>
                        ))}
                      </div>
                    )}
                  </>
                ) : (
                  <p>没有活跃子孙，请使用「归档」。</p>
                ))}
              {(results || descendants > 0) && (
                <ul>
                  {preview.targets.map((t) => (
                    <li key={t.flow_id}>
                      <a
                        href={`#flow/${t.flow_id}/overview`}
                        onClick={() => dialog.current?.close()}
                      >
                        #{t.flow_id} {t.title}
                      </a>
                      {t.pr_number && (
                        <>
                          {" "}
                          ·{" "}
                          <a
                            href={`https://github.com/${flow.repo}/pull/${t.pr_number}`}
                            target="_blank"
                            rel="noreferrer"
                          >
                            PR #{t.pr_number}
                          </a>
                        </>
                      )}
                      <div>
                        {results ? (
                          results.get(t.flow_id)
                        ) : (
                          <>
                            {phases.find(([key]) => key === t.state)?.[1]} ·{" "}
                            {t.reasons.includes("root")
                              ? "当前"
                              : t.reasons.includes("descendant")
                                ? "子孙"
                                : "树外等待者"}
                            {t.sources.length > 0 &&
                              " · 依赖 " +
                                t.sources.map((id) => "#" + id).join("、") +
                                "，将连带取消"}
                            {t.reasons.includes("merged") &&
                              " · PR 已合并，按成功归档"}
                          </>
                        )}
                      </div>
                    </li>
                  ))}
                </ul>
              )}
              {preview.skipped.map((t) => (
                <p key={t.flow_id}>
                  跳过 #{t.flow_id}（
                  {t.reason === "archived" ? "已归档" : "收尾中"}）
                </p>
              ))}
              {results ? (
                <Button
                  className="btn"
                  disabled={busy}
                  onClick={() => void refresh(preview.targets)}
                >
                  <RefreshCw />
                  刷新归档结果
                </Button>
              ) : (
                descendants > 0 && (
                  <Button
                    variant="destructive"
                    disabled={busy || disabled || !active}
                    onClick={() => void confirm(preview)}
                  >
                    <Archive />
                    确认归档
                  </Button>
                )
              )}
            </>
          )}
        </div>
      </dialog>
    </>
  );
}
