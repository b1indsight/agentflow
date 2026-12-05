import { type ReactNode } from "react";
import { ArrowLeft, ArrowRight } from "lucide-react";
import { Decoration, Diff, Hunk, type FileData } from "react-diff-view";
import { useDiffTokens, useParsedDiff } from "./diffSyntax";
import { CODE_LINES, useReadingState } from "./windowing";

/** Parse a patch or standalone GitHub hunk; window rows without losing their original line numbers. */
export default function DiffWindow({
  text,
  stateKey,
  path,
  fallback = <p>没有文本差异。</p>,
}: {
  text: string;
  stateKey: string;
  path?: string;
  fallback?: ReactNode;
}) {
  const files = useParsedDiff(text, path);
  if (
    !files.length ||
    files.some((file) => !file.hunks.some((hunk) => hunk.changes.length))
  )
    return fallback;
  return files.map((file, index) => (
    <FileDiffWindow
      key={index}
      file={file}
      stateKey={`${stateKey}-${index}`}
      showPath={files.length > 1}
    />
  ));
}

function FileDiffWindow({
  file,
  stateKey,
  showPath,
}: {
  file: FileData;
  stateKey: string;
  showPath: boolean;
}) {
  const tokens = useDiffTokens(file);
  const [saved, setStart] = useReadingState(stateKey, 0);
  const total = file.hunks.reduce((n, hunk) => n + hunk.changes.length, 0);
  const start = saved < total ? saved : 0;
  const end = Math.min(total, start + CODE_LINES);
  let skipped = 0;
  const hunks = file.hunks.flatMap((hunk) => {
    const from = Math.max(0, start - skipped);
    const to = Math.min(hunk.changes.length, end - skipped);
    skipped += hunk.changes.length;
    if (from >= to) return [];
    return [{ ...hunk, changes: hunk.changes.slice(from, to) }];
  });
  return (
    <>
      <div
        key={start}
        className="diff-window"
        tabIndex={0}
        aria-label="版本差异"
      >
        {showPath && (
          <header className="diff-file-path">
            {file.oldPath === file.newPath
              ? file.newPath
              : `${file.oldPath} → ${file.newPath}`}
          </header>
        )}
        <Diff
          viewType="unified"
          diffType={file.type}
          hunks={hunks}
          tokens={tokens}
        >
          {(visible) =>
            visible.flatMap((hunk) => [
              <Decoration key={`header-${hunk.content}`}>
                {hunk.content}
              </Decoration>,
              <Hunk key={hunk.content} hunk={hunk} />,
            ])
          }
        </Diff>
      </div>
      {total > CODE_LINES && (
        <div
          className="text-window-controls"
          role="group"
          aria-label="版本差异分段浏览"
        >
          <button
            type="button"
            aria-label="上一段差异"
            title="上一段差异"
            disabled={!start}
            onClick={() => setStart(Math.max(0, start - CODE_LINES))}
          >
            <ArrowLeft aria-hidden="true" />
          </button>
          <span>
            差异行 {start + 1}–{end} / {total}
          </span>
          <button
            type="button"
            aria-label="下一段差异"
            title="下一段差异"
            disabled={end === total}
            onClick={() => setStart(end)}
          >
            <ArrowRight aria-hidden="true" />
          </button>
        </div>
      )}
    </>
  );
}
