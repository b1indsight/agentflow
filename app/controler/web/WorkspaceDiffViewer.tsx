import { useEffect, useState } from "react";
import { api } from "./api";
import DiffWindow from "./DiffWindow";

/** Read the completed snapshot only while its file pane is visible. */
export default function WorkspaceDiffViewer({
  flowId,
  snapshotId,
}: {
  flowId: number;
  snapshotId?: number;
}) {
  const [patch, setPatch] = useState<string>();
  const [error, setError] = useState("");
  useEffect(() => {
    if (!snapshotId) return;
    const request = new AbortController();
    api<string>(
      `/api/flows/${flowId}/workspace-diff/${snapshotId}`,
      {},
      request.signal,
    )
      .then((text) => {
        if (!request.signal.aborted) setPatch(text);
      })
      .catch((reason) => {
        if (!request.signal.aborted) setError(String(reason));
      });
    return () => request.abort();
  }, [flowId, snapshotId]);
  return (
    <div className="workspace-diff-cards">
      {!snapshotId ? (
        <p>本次执行没有保存差异内容。</p>
      ) : error ? (
        <p role="alert">读取分支差异失败：{error}</p>
      ) : patch === undefined ? (
        <p role="status">正在读取分支差异…</p>
      ) : (
        <DiffWindow
          cards
          text={patch}
          stateKey={`workspace-diff-${snapshotId}`}
          fallback={<pre>{patch}</pre>}
        />
      )}
    </div>
  );
}
