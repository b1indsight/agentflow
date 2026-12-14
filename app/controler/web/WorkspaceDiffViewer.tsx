import { useState } from "react";
import { GitCompareArrows } from "lucide-react";
import { Button } from "./components/ui/button";
import { api } from "./api";
import { useAbortableEffect } from "./hooks";
import type { FlowDetail } from "./types";
import ReviewFiles from "./ReviewFiles";

type Counts = NonNullable<FlowDetail["workspace_diff"]>;

const errors: Record<string, string> = {
  worker_unavailable: "Worker 当前不可用。",
  workspace_unavailable: "工作区已释放或暂时无法读取。",
  query_busy: "Worker 忙，请稍后再试。",
};

/** Fetch a fresh comparison each time the diff tab is opened. */
export default function WorkspaceDiffViewer({
  flowId,
  reviewEntry,
  onCounts,
  onQuote,
  reviewedPatches,
}: {
  flowId: number;
  reviewEntry: number;
  reviewedPatches: Map<string, string>;
  onQuote?: (quote: string) => string | undefined;
  onCounts: (counts: Counts) => void;
}) {
  const [quoteError, setQuoteError] = useState("");
  const [previous, setPrevious] = useState(false);
  const [patch, setPatch] = useState<string>();
  const [error, setError] = useState("");
  useAbortableEffect(
    (signal) => {
      setQuoteError("");
      setPatch(undefined);
      setError("");
      return api<{ counts: Counts; patch: string }>(
        `/api/flows/${flowId}/workspace-diff${previous ? "?previous=true" : ""}`,
        {},
        signal,
      )
        .then(({ counts, patch }) => {
          if (signal.aborted) return;
          setPatch(patch);
          if (!previous) onCounts(counts);
        })
        .catch((reason: unknown) => {
          if (signal.aborted) return;
          const message =
            reason instanceof Error ? reason.message : String(reason);
          setError(errors[message] ?? message);
        });
    },
    [flowId, onCounts, previous, reviewEntry],
  );
  const comparison = (
    <Button
      variant="ghost"
      aria-pressed={previous}
      title="切换比较基准"
      onClick={() => setPrevious(!previous)}
    >
      <GitCompareArrows />
      {previous ? "相对上一提交" : "相对 base"}
    </Button>
  );
  return (
    <div className="workspace-diff-cards">
      {(!patch || error) && (
        <div className="diff-review-controls">{comparison}</div>
      )}
      {quoteError && <p role="alert">{quoteError}</p>}
      {error ? (
        <p role="alert">读取分支差异失败：{error}</p>
      ) : patch === undefined ? (
        <p role="status">正在读取分支差异…</p>
      ) : !patch ? (
        <p>当前工作区没有差异。</p>
      ) : (
        <ReviewFiles
          comparison={comparison}
          reviewedPatches={reviewedPatches}
          onQuote={onQuote && ((quote) => setQuoteError(onQuote(quote) ?? ""))}
          text={patch}
        />
      )}
    </div>
  );
}
