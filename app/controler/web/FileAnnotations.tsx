import { useEffect, useRef, useState, type RefObject } from "react";
import { createPortal } from "react-dom";
import { Check, MessageSquarePlus, MessageSquareText, X } from "lucide-react";
import { Button } from "./components/ui/button";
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
}: {
  editor: RefObject<HTMLDivElement | null>;
  file: WorkerFile;
  controls: AnnotationControls;
  markdown: boolean;
}) {
  const [selection, setSelection] = useState<Anchor>();
  const [draft, setDraft] = useState<Anchor>();
  const [comment, setComment] = useState("");
  const { notes, jump, disabled } = controls;
  const [marks, setMarks] = useState<{ note: FileNote; top: number }[]>([]);
  const [missing, setMissing] = useState(false);
  const jumped = useRef<FileNote>(undefined);

  useEffect(() => {
    function read() {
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
          setSelection({
            start,
            end,
            quote,
            sourceEnd: sourceEnd ? Number(sourceEnd) : undefined,
          });
          return;
        }
      }
      setSelection(undefined);
    }
    document.addEventListener("selectionchange", read);
    return () => document.removeEventListener("selectionchange", read);
  }, [editor]);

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
        if (rect) next.push({ note, top: rect.top - top });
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
      {selection && !draft && (
        <Button
          className="btn ghost"
          disabled={disabled}
          onMouseDown={(e) => e.preventDefault()}
          onClick={() => {
            setDraft(selection);
            document.getSelection()?.removeAllRanges();
          }}
        >
          <MessageSquarePlus />
          批注
        </Button>
      )}
      {draft && (
        <form
          className="note-popup"
          onKeyDown={(e) => {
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
          <blockquote>{draft.quote}</blockquote>
          <textarea
            autoFocus
            aria-label="批注内容"
            placeholder="写下修改建议或问题"
            value={comment}
            onChange={(e) => setComment(e.target.value)}
          />
          <div className="note-actions">
            <Button
              type="button"
              className="btn ghost"
              aria-label="取消批注"
              title="取消批注"
              onClick={close}
            >
              <X />
            </Button>
            <Button
              type="submit"
              className="btn"
              disabled={disabled || !comment.trim()}
            >
              <Check />
              添加批注
            </Button>
          </div>
        </form>
      )}
      {missing && <span role="alert">未找到原文，请核对文件内容</span>}
      {editor.current?.parentElement &&
        createPortal(
          marks.map(({ note, top }) => (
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
          )),
          editor.current.parentElement,
        )}
    </>
  );
}
