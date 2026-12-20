import { GitCompareArrows } from "lucide-react";
import type { FlowDetail } from "./types";

const compact = new Intl.NumberFormat("en", {
  notation: "compact",
  maximumFractionDigits: 1,
});

export function WorkspaceDiff({
  counts,
  onOpen,
}: {
  onOpen: () => void;
  counts: FlowDetail["workspace_diff"];
}) {
  if (!counts) {
    return (
      <button
        type="button"
        className="workspace-diff"
        onClick={onOpen}
        aria-label="查看工作区差异"
        title="查看实时工作区差异"
      >
        <GitCompareArrows size={18} aria-hidden="true" />
        查看差异
      </button>
    );
  }
  const total = counts.added + counts.deleted + counts.modified;
  const label = `工作区差异：新增 ${counts.added} 行，删除 ${counts.deleted} 行，修改 ${counts.modified} 行`;
  const values = [counts.added, counts.deleted, counts.modified];
  const colors = ["added", "deleted", "modified"];
  const segments = values.filter((value) => value > 0).length;
  const gap = segments > 1 ? 5 : 0;
  const coloredLength = 100 - segments * gap;
  let offset = gap / 2;
  return (
    <button
      type="button"
      onClick={onOpen}
      className="workspace-diff"
      aria-label={label}
      title={`查看分支差异。${label}`}
    >
      {total === 0 ? (
        <GitCompareArrows size={18} aria-hidden="true" />
      ) : (
        <svg
          aria-hidden="true"
          width="18"
          height="18"
          viewBox="0 0 20 20"
          fill="none"
          strokeWidth="3"
        >
          {values.map((value, i) => {
            if (!value) return null;
            const start = offset;
            const length = (value / total) * coloredLength;
            offset += length + gap;
            return (
              <circle
                key={i}
                className={colors[i]}
                cx="10"
                cy="10"
                r="7.5"
                pathLength="100"
                stroke="currentColor"
                transform="rotate(-90 10 10)"
                strokeDasharray={`${length} ${100 - length}`}
                strokeDashoffset={-start}
              />
            );
          })}
        </svg>
      )}
      {values.map((value, i) => (
        <span key={i} className={colors[i]}>
          {["+", "−", "~"][i]}
          {compact.format(value).toLowerCase()}
        </span>
      ))}
    </button>
  );
}
