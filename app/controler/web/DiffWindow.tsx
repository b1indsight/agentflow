import { type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { highlightCode } from "@lezer/highlight";
import { ArrowLeft, ArrowRight, ChevronRight } from "lucide-react";
import {
  Decoration,
  Diff,
  type FileData,
  Hunk,
  markEdits,
  parseDiff,
  tokenize,
  type TokenizeEnhancer,
  type TokenPath,
} from "react-diff-view";
import { parserForFile, syntaxColors } from "./fileSyntax";
import {
  CODE_CHARS,
  CODE_LINES,
  useReadingState,
  WindowList,
} from "./windowing";

// The tokenizer allocates space up to the absolute line number, even for a one-line patch.
const MAX_TOKEN_LINE = 65536;

/** Parse a patch or standalone GitHub hunk; window rows without losing their original line numbers. */
export default function DiffWindow({
  text,
  stateKey,
  cards = false,
  path,
  fallback = <p>没有文本差异。</p>,
}: {
  text: string;
  stateKey: string;
  path?: string;
  cards?: boolean;
  fallback?: ReactNode;
}) {
  const files = useMemo(() => {
    try {
      // GitHub's diffHunk omits the file headers required by the patch parser.
      const parsed = parseDiff(
        text.startsWith("@@ ") ? `--- a/code\n+++ b/code\n${text}` : text,
      );
      // parseDiff drops paths from plain unified headers without timestamps.
      const headers =
        /^--- ([^\t\r\n]+)(?:\t[^\r\n]*)?\r?\n\+\+\+ ([^\t\r\n]+)/.exec(text);
      for (const file of parsed) {
        file.oldPath ||= headers?.[1] ?? path ?? "";
        file.newPath ||= headers?.[2] ?? path ?? "";
        for (const hunk of file.hunks) {
          for (const change of hunk.changes) {
            if (change.content.length > CODE_CHARS) change.content = "字符太多";
          }
        }
      }
      return parsed;
    } catch {
      // A fenced diff can be an incomplete patch or just an illustrative snippet.
      return [];
    }
  }, [text, path]);
  const patches = useMemo(
    () => (cards ? text.split(/^(?=diff --git )/m) : []),
    [cards, text],
  );
  if (cards && files.length) {
    return files.map((file, index) => (
      <ViewportFileCard key={index} file={file} patch={patches[index]} />
    ));
  }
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

function fileTitle(file: FileData, patch: string) {
  const rename = /^rename from (.+)\nrename to (.+)$/m.exec(patch);
  if (rename) return `${rename[1]} → ${rename[2]}`;
  // Metadata-only patches lack ---/+++ headers. Match both copies of the
  // path because Git leaves ordinary spaces unquoted in its diff header.
  const samePath = /^diff --git a\/(.+) b\/\1\n/.exec(patch);
  return (
    samePath?.[1] ??
    (file.newPath === "/dev/null" ? file.oldPath : file.newPath)
  );
}

/** Keep each file's place in the pane while its diff and syntax tokens are unmounted. */
function ViewportFileCard({ file, patch }: { file: FileData; patch: string }) {
  const card = useRef<HTMLElement>(null);
  const measuredHeight = useRef<number>(undefined);
  const [visible, setVisible] = useState(false);
  const [expanded, setExpanded] = useState(true);
  const title = fileTitle(file, patch);
  const { added, deleted } = useMemo(() => {
    let added = 0;
    let deleted = 0;
    for (const hunk of file.hunks) {
      for (const change of hunk.changes) {
        if (change.type === "insert") added++;
        if (change.type === "delete") deleted++;
      }
    }
    return { added, deleted };
  }, [file]);
  const total = added + deleted;
  // Keep both kinds visible in a mixed diff and leave fractional blocks neutral.
  const blocksFor = (count: number) =>
    count ? Math.max(1, Math.floor((count * Math.min(total, 5)) / total)) : 0;
  const addedBlocks = blocksFor(added);
  const deletedBlocks = blocksFor(deleted);
  const estimatedHeight = useMemo(() => {
    const rows = file.hunks.length
      ? file.hunks.reduce((sum, hunk) => sum + 1 + hunk.changes.length, 0)
      : patch.trimEnd().split("\n").length;
    return 28 + rows * 20;
  }, [file, patch]);

  useEffect(() => {
    const node = card.current;
    if (!node) return;
    const observer = new IntersectionObserver(
      (entries) => {
        const entry = entries[entries.length - 1];
        if (
          expanded &&
          !entry.isIntersecting &&
          entry.boundingClientRect.height > 0
        )
          measuredHeight.current = entry.boundingClientRect.height;
        setVisible(entry.isIntersecting);
      },
      { root: node.closest("[data-scroll-root]"), rootMargin: "160px 0px" },
    );
    observer.observe(node);
    return () => observer.disconnect();
  }, [expanded]);

  return (
    <article
      ref={card}
      className="workspace-diff-card"
      style={
        visible || !expanded
          ? undefined
          : { height: measuredHeight.current ?? estimatedHeight }
      }
    >
      {(visible || !expanded) && (
        <header className="diff-file-path workspace-diff-header">
          <button
            type="button"
            aria-expanded={expanded}
            aria-label={`${expanded ? "折叠" : "展开"} ${title}`}
            title={expanded ? "折叠文件差异" : "展开文件差异"}
            onClick={() => setExpanded(!expanded)}
          >
            <ChevronRight aria-hidden="true" />
          </button>
          <h3>{title}</h3>
          <span className="added">+{added}</span>
          <span className="deleted">−{deleted}</span>
          <span className="diffstat-blocks" aria-hidden="true">
            {Array.from({ length: 5 }, (_, i) => (
              <span
                key={i}
                className={
                  i < addedBlocks
                    ? "diffstat-add"
                    : i < addedBlocks + deletedBlocks
                      ? "diffstat-delete"
                      : undefined
                }
              />
            ))}
          </span>
        </header>
      )}
      {visible &&
        expanded &&
        (file.hunks.length ? (
          <ContinuousFileDiff file={file} />
        ) : (
          <pre>{patch}</pre>
        ))}
    </article>
  );
}

/** Parse each side of a hunk separately: missing lines between hunks are not source context. */
function highlightHunks(file: FileData): TokenizeEnhancer {
  return (pair) => {
    for (const side of ["old", "new"] as const) {
      const old = side === "old";
      const parser = parserForFile(old ? file.oldPath : file.newPath);
      if (!parser) continue;
      const lines = pair[old ? 0 : 1];
      for (const hunk of file.hunks) {
        const text = hunk.changes
          .filter((change) => change.type !== (old ? "insert" : "delete"))
          .map((change) => change.content)
          .join("\n");
        if (!text) continue;
        let index = (old ? hunk.oldStart : hunk.newStart) - 1;
        let line: TokenPath[] = [];
        highlightCode(
          text,
          parser.parse(text),
          syntaxColors,
          (value, className) => {
            const leaf = { type: "text", value };
            line.push(
              className ? [{ type: "element", className }, leaf] : [leaf],
            );
          },
          () => {
            lines[index++] = line;
            line = [];
          },
        );
        lines[index] = line;
      }
    }
    return pair;
  };
}

function useDiffTokens(file: FileData) {
  return useMemo(
    () =>
      file.hunks.some(
        (hunk) =>
          Math.max(hunk.oldStart, hunk.newStart) + hunk.changes.length - 1 >
          MAX_TOKEN_LINE,
      )
        ? undefined
        : tokenize(file.hunks, {
            enhancers: [highlightHunks(file), markEdits(file.hunks)],
          }),
    [file],
  );
}

/** Render consecutive groups in the file pane, with a header only at each real hunk boundary. */
function ContinuousFileDiff({ file }: { file: FileData }) {
  const linesPerGroup = 32;
  const tokens = useDiffTokens(file);
  const groups = useMemo(() => {
    const groups = [];
    for (const hunk of file.hunks) {
      for (let start = 0; start < hunk.changes.length; start += linesPerGroup) {
        groups.push({ hunk, start });
      }
    }
    return groups;
  }, [file]);

  return (
    <div className="diff-window" aria-label="版本差异">
      <WindowList
        count={groups.length}
        itemKey={(i) => i}
        label="差异行组"
        estimate={linesPerGroup * 20}
      >
        {(i) => {
          const { hunk, start } = groups[i];
          const group = {
            ...hunk,
            changes: hunk.changes.slice(start, start + linesPerGroup),
          };
          return (
            <Diff
              viewType="unified"
              diffType={file.type}
              hunks={[group]}
              tokens={tokens}
            >
              {() => (
                <>
                  {start === 0 && <Decoration>{hunk.content}</Decoration>}
                  <Hunk hunk={group} />
                </>
              )}
            </Diff>
          );
        }}
      </WindowList>
    </div>
  );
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
