import {
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";
import { FileText, MessageSquareText, Plus, X } from "lucide-react";
import { Button } from "./components/ui/button";
import { FlowTaskInput } from "./FlowTaskInput";
import { WorkspaceDialogHeader } from "./WorkspaceDialogHeader";
import type { WorkerFile } from "./files";

type Point = { line?: number; path: number[]; offset: number };
type Anchor = { start: Point; end: Point; quote: string; sourceEnd?: number };
export type FileNote = Anchor & {
  id: string;
  file: WorkerFile;
  comment: string;
};
export type AnnotationControls = {
  notes: FileNote[];
  jump?: FileNote;
  disabled: boolean;
  add: (note: FileNote) => void;
  show: (note: FileNote) => void;
};

// Source rows are virtualized. Anchor within a physical line, never within
// the transient window of mounted rows. Markdown uses its own rendered tree.
function point(root: Element, node: Node, offset: number): Point | undefined {
  const line = (node instanceof Element ? node : node.parentElement)?.closest(
    ".code-line-text",
  );
  const base = line ?? root.querySelector(".file-markdown");
  if (!base || !root.contains(base) || !base.contains(node)) return;
  const path: number[] = [];
  while (node !== base) {
    const parent = node.parentNode!;
    path.unshift(Array.prototype.indexOf.call(parent.childNodes, node));
    node = parent;
  }
  return {
    line: line
      ? Number(line.previousElementSibling?.getAttribute("data-line-number"))
      : undefined,
    path,
    offset,
  };
}

function resolve(root: Element, point: Point) {
  let node: Node | null | undefined = root.querySelector(
    point.line
      ? `[data-line-number="${point.line}"] + .code-line-text`
      : ".file-markdown",
  );
  for (const i of point.path) node = node?.childNodes[i];
  return node;
}

function locate(root: Element, note: Anchor) {
  const start = resolve(root, note.start);
  const end = resolve(root, note.end);
  if (!start || !end) return;
  const range = new Range();
  try {
    range.setStart(start, note.start.offset);
    range.setEnd(end, note.end.offset);
  } catch {
    return;
  }
  // A reopened link may now serve different content.
  if (range.toString() === note.quote) return range;
}

export function FileAnnotations({
  editor,
  file,
  controls,
  markdown,
  pinLine,
}: {
  editor: RefObject<HTMLDivElement | null>;
  file: WorkerFile;
  controls: AnnotationControls;
  markdown: boolean;
  pinLine: (line?: number) => void;
}) {
  const [selection, setSelection] = useState<{ anchor: Anchor; top: number }>();
  const headingId = useId();
  const form = useRef<HTMLFormElement>(null);
  const [draft, setDraft] = useState<Anchor>();
  const [comment, setComment] = useState("");
  const { notes, jump, disabled } = controls;
  const [marks, setMarks] = useState<{ note: FileNote; top: number }[]>([]);
  const [missing, setMissing] = useState(false);
  const jumped = useRef<FileNote>(undefined);

  useEffect(() => {
    function read() {
      if (draft) return;
      const s = document.getSelection();
      const range = s?.rangeCount && !s.isCollapsed ? s.getRangeAt(0) : null;
      const root = editor.current;
      if (range && root?.contains(range.commonAncestorContainer)) {
        const start = point(root, range.startContainer, range.startOffset);
        const end = point(root, range.endContainer, range.endOffset);
        const quote = range.toString();
        if (start && end && quote.trim()) {
          const sourceEnd =
            root.querySelector<HTMLElement>(".numbered-code")?.dataset
              .sourceEnd;
          const rects = range.getClientRects();
          const rect = rects[rects.length - 1];
          if (!rect) return setSelection(undefined);
          setSelection({
            top:
              rect.top -
              root.getBoundingClientRect().top +
              (rect.height - 24) / 2,
            anchor: {
              start,
              end,
              quote,
              sourceEnd: sourceEnd ? Number(sourceEnd) : undefined,
            },
          });
          return;
        }
      }
      setSelection(undefined);
    }
    document.addEventListener("selectionchange", read);
    return () => document.removeEventListener("selectionchange", read);
  }, [editor, draft]);

  // Keep the editor outside the selectable text. Reserve room below the
  // physical source line or Markdown block without changing saved DOM paths.
  useLayoutEffect(() => {
    const root = editor.current;
    const box = form.current;
    if (!draft || !root || !box) return;
    const range = locate(root, draft);
    if (!range) {
      setDraft(undefined);
      return;
    }
    const end = range.endContainer;
    const el = end instanceof Element ? end : end.parentElement;
    const block = el?.closest<HTMLElement>(
      ".code-line-text, p, pre, li, table, h1, h2, h3, h4, h5, h6, summary, .file-markdown",
    );
    if (!block || !root.contains(block)) {
      setDraft(undefined);
      return;
    }
    pinLine(draft.end.line);
    const registry = globalThis.CSS?.highlights;
    if (registry) {
      if (!registry.has("note-selection"))
        registry.set("note-selection", new Highlight());
      registry.get("note-selection")!.add(range);
    }
    const margin = block.style.marginBottom;
    const position = () => {
      block.style.marginBottom = box.offsetHeight + 16 + "px";
      const anchor = block.getBoundingClientRect();
      const bounds = root.getBoundingClientRect();
      box.style.top = anchor.bottom - bounds.top + 8 + "px";
      // The source grid sizes its gutter to the widest visible line number.
      if (draft.end.line)
        box.style.marginInlineStart = anchor.left - bounds.left + "px";
    };
    position();
    box.querySelector("textarea")?.focus({ preventScroll: true });
    box.scrollIntoView({ block: "nearest" });
    // Reserving space for a growing draft resizes the observed file too.
    // Coalesce both notifications outside the ResizeObserver delivery cycle.
    let frame = 0;
    const observer = new ResizeObserver(() => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(position);
    });
    observer.observe(box);
    observer.observe(root);
    observer.observe(block);
    return () => {
      observer.disconnect();
      cancelAnimationFrame(frame);
      block.style.marginBottom = margin;
      registry?.get("note-selection")?.delete(range);
      pinLine();
    };
  }, [draft, editor, pinLine]);

  useEffect(() => {
    const root = editor.current;
    if (!root) return;
    const current = notes.filter(
      (n) => n.file.id === file.id && (n.start.line === undefined) === markdown,
    );
    const highlights = globalThis.CSS?.highlights;
    const ranges: Range[] = [];
    function clear() {
      const group = highlights?.get("file-note");
      for (const range of ranges) group?.delete(range);
      ranges.length = 0;
    }
    const update = () => {
      clear();
      const top = root.getBoundingClientRect().top;
      const next = [];
      for (const note of current) {
        const range = locate(root, note);
        if (!range) continue;
        ranges.push(range);
        const rect = range.getClientRects()[0];
        if (rect)
          next.push({ note, top: rect.top - top + (rect.height - 28) / 2 });
      }
      if (highlights && ranges.length) {
        if (!highlights.has("file-note"))
          highlights.set("file-note", new Highlight());
        for (const range of ranges) highlights.get("file-note")!.add(range);
      }
      next.sort((a, b) => a.top - b.top);
      for (let i = 1; i < next.length; i++)
        next[i].top = Math.max(next[i].top, next[i - 1].top + 28);
      setMarks(next);
      if (
        jump &&
        current.some((n) => n.id === jump.id) &&
        jumped.current !== jump
      ) {
        const match = next.find((item) => item.note.id === jump.id);
        if (match) {
          const pane = root.closest<HTMLElement>("[data-scroll-root]");
          if (pane) {
            pane.scrollTop +=
              top +
              match.top -
              pane.getBoundingClientRect().top -
              pane.clientHeight / 2;
            jumped.current = jump;
          }
        }
        setMissing(
          !match && !!root.querySelector(".file-markdown, .numbered-code"),
        );
      } else setMissing(false);
    };
    update();
    if (!current.length) return;
    const resize = new ResizeObserver(update);
    resize.observe(root);
    const observer = new MutationObserver(update);
    observer.observe(root, { childList: true, subtree: true });
    return () => {
      clear();
      resize.disconnect();
      observer.disconnect();
    };
  }, [editor, notes, file.id, jump, markdown]);

  function close() {
    setDraft(undefined);
    setComment("");
    setSelection(undefined);
  }
  return (
    <>
      {missing && <span role="alert">未找到原文，请核对文件内容</span>}
      {editor.current?.parentElement &&
        createPortal(
          <>
            {selection && !draft && (
              <Button
                className="btn note-add"
                aria-label="为选区写批注"
                title="为选区写批注"
                style={{ top: selection.top }}
                disabled={disabled}
                onMouseDown={(e) => e.preventDefault()}
                onClick={() => {
                  setDraft(selection.anchor);
                  document.getSelection()?.removeAllRanges();
                }}
              >
                <Plus />
              </Button>
            )}
            {draft && (
              <form
                ref={form}
                aria-label="添加行内批注"
                className="note-inline"
                onKeyDown={(e) => {
                  if (e.nativeEvent.isComposing) return;
                  if (e.key === "Escape") close();
                }}
                onSubmit={(e) => {
                  e.preventDefault();
                  if (disabled || !comment.trim()) return;
                  controls.add({
                    ...draft,
                    id: crypto.randomUUID(),
                    file,
                    comment: comment.trim(),
                  });
                  close();
                }}
              >
                <WorkspaceDialogHeader
                  title="批注"
                  headingId={headingId}
                  closeLabel="取消批注"
                  closeContent={<X aria-hidden="true" />}
                  onClose={close}
                >
                  <FileText aria-hidden="true" />
                  <span
                    className="note-filename"
                    title={file.name ?? undefined}
                  >
                    {file.name ?? "未命名文件"}
                  </span>
                  {draft.start.line && (
                    <span className="note-lines">
                      L{draft.start.line}
                      {draft.end.line !== draft.start.line &&
                        `–L${draft.end.line}`}
                    </span>
                  )}
                </WorkspaceDialogHeader>
                <div className="composer-panel">
                  <FlowTaskInput
                    aria-label="批注内容"
                    placeholder="写下修改建议或问题…"
                    value={comment}
                    onValueChange={setComment}
                    onSubmitShortcut={() => form.current?.requestSubmit()}
                    conversation
                    rows={3}
                  >
                    <Button
                      type="submit"
                      className="btn note-submit"
                      aria-label="暂存批注"
                      title="Ctrl / ⌘ + Enter 暂存批注，稍后在「批注」页签统一提交"
                      disabled={disabled || !comment.trim()}
                    >
                      <Plus aria-hidden="true" />
                      暂存批注 <kbd>⌘↵</kbd>
                    </Button>
                  </FlowTaskInput>
                </div>
              </form>
            )}
            {marks.map(({ note, top }) => (
              <Button
                key={note.id}
                className="btn ghost note-marker"
                style={{ top }}
                aria-label={`查看批注：${note.comment}`}
                title={note.comment}
                onClick={() => controls.show(note)}
              >
                <MessageSquareText />
              </Button>
            ))}
          </>,
          editor.current.parentElement,
        )}
    </>
  );
}
