import { useEffect, useRef, useState } from "react";
import { DropdownMenu } from "radix-ui";
import { Archive, ChevronDown, RefreshCw, X } from "lucide-react";
import { ApiError, getFlow, sendJson } from "./api";
import { Button } from "./components/ui/button";
import { phases } from "./phases";
import type {
  ArchiveBatch,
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
async function readPreview(id: number, attempt: number, signal: AbortSignal) {
  const plan = await sendJson<Preview>(
    `/api/flows/${id}/archive/preview`,
    "POST",
    { expected_attempt_id: attempt },
    signal,
  );
  if (!plan.scope || typeof plan.scope !== "string")
    throw new Error("Missing archive scope");
  return plan;
}

function outcome(row: Pick<FlowSummary, "lifecycle" | "archive_reason">) {
  if (row.lifecycle === "archived")
    return row.archive_reason === "succeeded" ? "已成功归档" : "已归档";
  return row.lifecycle === "finalizing" ? "收尾中" : "尚未归档";
}

type ArchiveProps = {
  flow: FlowSummary;
  disabled: boolean;
  archiving: boolean;
  onArchive: (scope?: string) => Promise<ArchiveBatch | undefined>;
  onChanged: (detail: FlowDetail) => void;
};

export function ArchiveTree(props: ArchiveProps) {
  const { flow, disabled, archiving, onArchive } = props;
  const [attempt, setAttempt] = useState<number>();
  const trigger = useRef<HTMLButtonElement>(null);
  const opening = useRef(false);
  const active = !flow.archive_reason;
  return (
    <>
      {flow.lifecycle !== "archived" && flow.lifecycle !== "finalizing" && (
        <div className="archive-actions">
          <Button
            className="btn"
            disabled={disabled}
            onClick={() => void onArchive()}
          >
            <Archive />
            {archiving ? "正在请求归档…" : "归档"}
          </Button>
          {active && (
            <DropdownMenu.Root modal={false}>
              <DropdownMenu.Trigger asChild>
                <Button
                  className="btn"
                  disabled={disabled}
                  ref={trigger}
                  aria-label="归档范围"
                  title="归档范围"
                >
                  <ChevronDown />
                </Button>
              </DropdownMenu.Trigger>
              <DropdownMenu.Portal>
                <DropdownMenu.Content
                  className="archive-menu"
                  align="end"
                  sideOffset={4}
                  collisionPadding={8}
                  onCloseAutoFocus={(e) => {
                    if (opening.current) e.preventDefault();
                  }}
                >
                  <DropdownMenu.Item
                    onSelect={() => {
                      opening.current = true;
                      setAttempt(flow.current_attempt_id);
                    }}
                  >
                    <Archive />
                    同时归档活跃子孙…
                  </DropdownMenu.Item>
                </DropdownMenu.Content>
              </DropdownMenu.Portal>
            </DropdownMenu.Root>
          )}
        </div>
      )}
      {attempt !== undefined && (
        <ArchiveDialog
          {...props}
          attempt={attempt}
          onDismiss={() => {
            opening.current = false;
            setAttempt(undefined);
            trigger.current?.focus();
          }}
        />
      )}
    </>
  );
}

function ArchiveDialog({
  flow,
  disabled,
  onArchive,
  onChanged,
  attempt,
  onDismiss,
}: ArchiveProps & { attempt: number; onDismiss: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const reads = useRef<AbortController | null>(null);
  const [preview, setPreview] = useState<Preview>();
  const [results, setResults] = useState<Map<number, string>>();
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState("");
  const active =
    flow.current_attempt_id === attempt &&
    !flow.archive_reason &&
    !["archived", "finalizing"].includes(flow.lifecycle);
  const descendants =
    preview?.targets.filter((t) => t.reasons.includes("descendant")).length ??
    0;

  useEffect(() => {
    const request = new AbortController();
    reads.current = request;
    dialog.current?.showModal();
    readPreview(flow.id, attempt, request.signal)
      .then((plan) => {
        if (!request.signal.aborted) setPreview(plan);
      })
      .catch(() => {
        if (!request.signal.aborted)
          setError("无法核实归档范围，请刷新任务后重试。");
      })
      .finally(() => {
        if (!request.signal.aborted) setBusy(false);
      });
    return () => request.abort();
  }, [flow.id, attempt]);

  async function refresh(targets: Target[]) {
    setBusy(true);
    const next = new Map(targets.map((t) => [t.flow_id, "正在核对…"]));
    setResults(new Map(next));
    // Bound simultaneous detail reads and publish each outcome as it arrives.
    const signal = reads.current!.signal;
    const pending = targets.values();
    async function readNext() {
      for (const item of pending) {
        if (signal.aborted) return;
        try {
          const detail = await getFlow(
            item.flow_id,
            AbortSignal.any([signal, AbortSignal.timeout(15000)]),
            false,
          );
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
        setResults(new Map(next));
      }
    }
    await Promise.all(
      Array.from({ length: Math.min(4, targets.length) }, readNext),
    );
    setBusy(false);
  }

  async function confirm(plan: Preview) {
    setBusy(true);
    setError("");
    try {
      const batch = await onArchive(plan.scope);
      if (!batch) return;
      setResults(
        new Map(batch.results.map((row) => [row.flow_id, outcome(row)])),
      );
      getFlow(flow.id, undefined, false)
        .then(onChanged)
        .catch(() => setError("任务详情刷新失败，请刷新归档结果。"));
    } catch (e) {
      if (e instanceof ApiError && e.status === 409) {
        try {
          const replacement = await readPreview(
            flow.id,
            attempt,
            AbortSignal.timeout(15000),
          );
          setPreview(replacement);
          setError("影响范围已变化，请重新核对后确认。");
          return;
        } catch {
          // A concurrent confirmation can retire the root before a replacement preview is available.
          setError("无法重新预览，正在核对原清单。");
        }
      } else setError("未收到归档确认，请核对各项状态，避免重复提交。");
      await refresh(plan.targets);
    } finally {
      setBusy(false);
    }
  }

  return (
    <dialog
      ref={dialog}
      onClose={onDismiss}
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
        {results && <p>业务归档后，原 Worker 可能仍在确认停止和回收工作区。</p>}
        {!active && !busy && !results && (
          <p role="alert">当前轮次或状态已变化，请关闭后重新核对。</p>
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
            {!results && (
              <>
                {!descendants && (
                  <p>没有活跃子孙。请核对下列影响后使用「归档」。</p>
                )}
                <strong>
                  共处理 {preview.targets.length} 个 Flow，含当前、
                  {descendants} 个活跃子孙和{" "}
                  {preview.targets.length - descendants - 1} 个树外等待者。已有
                  PR 将保留。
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
            )}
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
  );
}
