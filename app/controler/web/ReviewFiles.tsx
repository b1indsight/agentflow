import {
  type ReactNode,
  useEffect,
  useMemo,
  useLayoutEffect,
  useId,
  useState,
  useRef,
} from "react";
import {
  ChevronLeft,
  ChevronRight,
  ChevronsDownUp,
  ChevronsUpDown,
  Plus,
} from "lucide-react";
import {
  Decoration,
  Diff,
  Hunk,
  getChangeKey,
  type FileData,
} from "react-diff-view";
import { Button } from "./components/ui/button";
import { Input } from "./components/ui/input";
import { sourceLine, useDiffTokens, useParsedDiff } from "./diffSyntax";
import { WindowList } from "./windowing";

const filesPerPage = 20;

/** Index Git headers for global search without parsing off-page hunks. */
function fileTitle(patch: string) {
  // Git leaves ordinary spaces unquoted, including " b/" inside a path.
  const samePath = /^diff --git a\/(.+) b\/\1\n/.exec(patch);
  if (samePath) return samePath[1];
  const rename = /^rename from (.+)\nrename to (.+)$/m.exec(patch);
  if (rename) return `${rename[1]} → ${rename[2]}`;
  return (
    /^diff --git "a\/(.+)" "b\/\1"\n/.exec(patch)?.[1] ??
    patch.split("\n", 1)[0]
  );
}

export default function ReviewFiles({
  text,
  comparison,
  onQuote,
  reviewedPatches,
}: {
  text: string;
  comparison: ReactNode;
  onQuote?: (quote: string) => void;
  reviewedPatches: Map<string, string>;
}) {
  const [page, setPage] = useState(0);
  const toolbar = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const node = toolbar.current;
    if (!node) return;
    const measure = () =>
      node.parentElement!.style.setProperty(
        "--diff-controls-height",
        `${node.getBoundingClientRect().height}px`,
      );
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(node);
    return () => observer.disconnect();
  }, []);
  const patches = useMemo(() => text.split(/^(?=diff --git )/m), [text]);
  const id = useId();
  const [query, setQuery] = useState("");

  const titles = useMemo(() => patches.map(fileTitle), [patches]);
  const [reviewed, setReviewed] = useState(
    () =>
      new Set(
        patches.flatMap((_, i) =>
          reviewedPatches.get(titles[i]) === patches[i] ? [i] : [],
        ),
      ),
  );
  const [collapsed, setCollapsed] = useState(reviewed);
  const allCollapsed = collapsed.size === patches.length;
  const matches = useMemo(() => {
    try {
      const pattern = new RegExp(query, "i");
      return titles.flatMap((title, index) =>
        pattern.test(title) ? [index] : [],
      );
    } catch (error) {
      if (error instanceof SyntaxError) return null;
      throw error;
    }
  }, [query, titles]);
  function expand(index: number, open: boolean) {
    setCollapsed((prior) => {
      const next = new Set(prior);
      if (open) next.delete(index);
      else next.add(index);
      return next;
    });
  }
  const start = page * filesPerPage;
  function changePage(next: number) {
    setPage(next);
    toolbar.current?.closest("[data-scroll-root]")?.scrollTo(0, 0);
  }
  return (
    <>
      <div ref={toolbar} className="diff-review-controls">
        {comparison}
        <Input
          type="search"
          aria-label="搜索文件名"
          placeholder="搜索文件名（支持正则）"
          value={query}
          aria-invalid={matches === null}
          aria-describedby={!matches?.length ? id : undefined}
          onChange={(event) => {
            setQuery(event.target.value);
            changePage(0);
          }}
        />
        {matches && matches.length > filesPerPage && (
          <div
            className="text-window-controls"
            role="group"
            aria-label="差异文件分页"
          >
            <button
              type="button"
              aria-label="上一页文件"
              title="上一页文件"
              disabled={!page}
              onClick={() => changePage(page - 1)}
            >
              <ChevronLeft aria-hidden="true" />
            </button>
            <span aria-live="polite">
              文件 {start + 1}–{Math.min(start + filesPerPage, matches.length)}{" "}
              / {matches.length}
            </span>
            <button
              type="button"
              aria-label="下一页文件"
              title="下一页文件"
              disabled={start + filesPerPage >= matches.length}
              onClick={() => changePage(page + 1)}
            >
              <ChevronRight aria-hidden="true" />
            </button>
          </div>
        )}
        <Button
          className="diff-review-toggle"
          variant="ghost"
          onClick={() =>
            setCollapsed(allCollapsed ? new Set() : new Set(patches.keys()))
          }
        >
          {allCollapsed ? <ChevronsUpDown /> : <ChevronsDownUp />}
          {allCollapsed ? "全部展开" : "全部折叠"}
        </Button>
      </div>
      {!matches?.length && (
        <p id={id} role="status">
          {matches === null ? "正则表达式无效" : "无匹配文件"}
        </p>
      )}
      {matches?.slice(start, start + filesPerPage).map((index) => (
        <ViewportFileCard
          key={index}
          title={titles[index]}
          patch={patches[index]}
          expanded={!collapsed.has(index)}
          setExpanded={(open) => expand(index, open)}
          reviewed={reviewed.has(index)}
          onReview={(checked) => {
            if (checked) reviewedPatches.set(titles[index], patches[index]);
            else reviewedPatches.delete(titles[index]);
            setReviewed((prior) => {
              const next = new Set(prior);
              if (checked) next.add(index);
              else next.delete(index);
              return next;
            });
            expand(index, !checked);
          }}
          onQuote={onQuote}
        />
      ))}
    </>
  );
}

/** Keep each file's place in the pane while its diff and syntax tokens are unmounted. */
function ViewportFileCard({
  patch,
  title,
  expanded,
  setExpanded,
  reviewed,
  onReview,
  onQuote,
}: {
  patch: string;
  title: string;
  expanded: boolean;
  setExpanded: (open: boolean) => void;
  reviewed: boolean;
  onReview: (checked: boolean) => void;
  onQuote?: (quote: string) => void;
}) {
  const [file] = useParsedDiff(patch);
  const card = useRef<HTMLElement>(null);
  const measuredHeight = useRef<number>(undefined);
  const [visible, setVisible] = useState(false);

  const { added, deleted } = useMemo(() => {
    let added = 0;
    let deleted = 0;
    for (const hunk of file?.hunks ?? []) {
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
    const rows = file?.hunks.length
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
          <label className="diff-reviewed">
            <input
              type="checkbox"
              checked={reviewed}
              aria-label={`${reviewed ? "已审阅" : "未审阅"} ${title}`}
              onChange={(event) => onReview(event.target.checked)}
            />
            {reviewed ? "已审阅" : "未审阅"}
          </label>
        </header>
      )}
      {visible &&
        expanded &&
        (file?.hunks.length ? (
          <ContinuousFileDiff file={file} title={title} onQuote={onQuote} />
        ) : (
          <pre>{patch}</pre>
        ))}
    </article>
  );
}

/** Render consecutive groups in the file pane, with a header only at each real hunk boundary. */
function ContinuousFileDiff({
  file,
  title,
  onQuote,
}: {
  file: FileData;
  title: string;
  onQuote?: (quote: string) => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const [range, setRange] = useState<{ first: string; last: string }>();
  useEffect(() => {
    if (!onQuote) return;
    function readSelection() {
      const selection = document.getSelection();
      const bounds =
        selection?.rangeCount && !selection.isCollapsed
          ? selection.getRangeAt(0)
          : null;
      function key(node?: Node) {
        const cell = (
          node instanceof Element ? node : node?.parentElement
        )?.closest<HTMLElement>(".diff-code");
        return cell && root.current?.contains(cell)
          ? cell.dataset.changeKey
          : undefined;
      }
      const first = key(bounds?.startContainer);
      const last = key(bounds?.endContainer);
      setRange(first && last ? { first, last } : undefined);
    }
    document.addEventListener("selectionchange", readSelection);
    return () => document.removeEventListener("selectionchange", readSelection);
  }, [onQuote]);
  function quoteSelection() {
    if (!range || !onQuote) return;
    const changes = file.hunks.flatMap((hunk) => hunk.changes);
    const first = changes.findIndex(
      (change) => getChangeKey(change) === range.first,
    );
    const last = changes.findIndex(
      (change) => getChangeKey(change) === range.last,
    );
    const lines = changes
      .slice(first, last + 1)
      .map(
        (change) =>
          (change.type === "insert"
            ? "+"
            : change.type === "delete"
              ? "-"
              : " ") + sourceLine(change),
      );
    const content = lines.join("\n");
    let fenceLength = 3;
    for (const run of content.matchAll(/`+/g))
      fenceLength = Math.max(fenceLength, run[0].length + 1);
    const fence = "`".repeat(fenceLength);
    const location = (key: string) =>
      (key.startsWith("I") ? "新 L" : "旧 L") + key.slice(1);
    onQuote(
      `${title} (${location(range.first)}–${location(range.last)})\n${fence}diff\n${content}\n${fence}`,
    );
    document.getSelection()?.removeAllRanges();
  }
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
    <div ref={root} className="diff-window" aria-label="版本差异">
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
              renderGutter={({ change, side, renderDefault }) =>
                side === "old" && getChangeKey(change) === range?.first ? (
                  <button
                    className="diff-quote"
                    title="引用选中代码"
                    aria-label="引用选中代码"
                    onMouseDown={(event) => event.preventDefault()}
                    onClick={quoteSelection}
                  >
                    <Plus />
                  </button>
                ) : (
                  renderDefault()
                )
              }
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
