import { useEffect, useState } from "react";
import { api } from "./api";
import type { FlowDetail } from "./types";
import DiffWindow from "./DiffWindow";

type Counts = NonNullable<FlowDetail["workspace_diff"]>;

const errors: Record<string, string> = {
  worker_unavailable: "Worker 当前不可用。",
  workspace_unavailable: "工作区已释放或暂时无法读取。",
  query_busy: "Worker 忙，请稍后再试。",
};

/** Fetch a fresh comparison each time the diff tab is opened. */
export default function WorkspaceDiffViewer({
  flowId,
  onCounts,
}: {
  flowId: number;
  onCounts: (counts: Counts) => void;
}) {
  const [patch, setPatch] = useState<string>();
  const [error, setError] = useState("");
  useEffect(() => {
    const request = new AbortController();
    api<{ counts: Counts; patch: string }>(
      `/api/flows/${flowId}/workspace-diff`,
      {},
      request.signal,
    )
      .then(({ counts, patch }) => {
        if (request.signal.aborted) return;
        setPatch(patch);
        onCounts(counts);
      })
      .catch((reason: unknown) => {
        if (request.signal.aborted) return;
        const message =
          reason instanceof Error ? reason.message : String(reason);
        setError(errors[message] ?? message);
      });
    return () => request.abort();
  }, [flowId, onCounts]);
  return (
    <div className="workspace-diff-cards">
      {error ? (
        <p role="alert">读取分支差异失败：{error}</p>
      ) : patch === undefined ? (
        <p role="status">正在读取分支差异…</p>
      ) : !patch ? (
        <p>当前工作区没有差异。</p>
      ) : (
        <DiffWindow
          cards
          text={patch}
          stateKey={`workspace-diff-${flowId}`}
          fallback={<pre>{patch}</pre>}
        />
      )}
    </div>
  );
}
