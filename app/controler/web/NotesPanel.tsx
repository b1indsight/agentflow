import { useEffect, useRef, useState } from "react";
import {
  Check,
  ChevronRight,
  FileSearch,
  Pencil,
  Send,
  Trash2,
  X,
} from "lucide-react";
import { Button } from "./components/ui/button";
import type { FileNote } from "./FileAnnotations";
import { errorMessage, useMountedRef } from "./hooks";
import { draftLimit } from "./AgentTaskInput";

function locationLabel({ start, end }: FileNote) {
  if (!start.line) return "Markdown 预览";
  return start.line === end.line
    ? `L${start.line}`
    : `L${start.line}–L${end.line}`;
}
function groupNotes(notes: FileNote[]) {
  const groups = new Map<string, FileNote[]>();
  for (const note of notes) {
    const group = groups.get(note.file.id) ?? [];
    group.push(note);
    groups.set(note.file.id, group);
  }
  return groups;
}

function noteInstruction(groups: Map<string, FileNote[]>, extra: string) {
  const parts = [
    "请结合补充说明逐条处理文件批注，回答问题并执行已授权的修改。引用原文仅供定位，请核对当前文件，无法确认位置时请说明。",
  ];
  if (extra.trim()) parts.push("补充说明\n" + extra.trim());
  for (const [id, group] of groups) {
    parts.push(`## ${group[0].file.name ?? "未命名文件"}（文件 ID ${id}）`);
    for (const [i, note] of group.entries()) {
      parts.push(
        `### 批注 ${i + 1} · ${locationLabel(note)}\n\n> ${note.quote.replace(/\r?\n/g, "\n> ")}\n\n${note.comment}`,
      );
    }
  }
  return parts.join("\n\n");
}

export function NotesPanel({
  active,
  notes,
  focus,
  disabled,
  update,
  locate,
  submit,
}: {
  active: boolean;
  notes: FileNote[];
  focus?: FileNote;
  disabled: boolean;
  update: (notes: FileNote[]) => void;
  locate: (note: FileNote) => void;
  submit: (instruction: string, requestId: string) => Promise<void>;
}) {
  const [extra, setExtra] = useState("");
  const [edit, setEdit] = useState<FileNote>();
  const [error, setError] = useState("");
  const [sending, setSending] = useState(false);
  const request = useRef<{ text: string; id: string }>(null);
  const panel = useRef<HTMLDivElement>(null);
  const mounted = useMountedRef();
  const groups = groupNotes(notes);
  const text = noteInstruction(groups, extra);
  const over = text.length - draftLimit;
  useEffect(() => {
    if (!active || !focus) return;
    const row = panel.current?.querySelector<HTMLElement>(
      `[data-note="${focus.id}"]`,
    );
    if (!row) return;
    row.closest("details")!.open = true;
    row.focus({ preventScroll: true });
    row.scrollIntoView({ block: "center" });
  }, [active, focus]);

  async function send() {
    if (disabled || sending || over > 0 || edit) return;
    setSending(true);
    setError("");
    if (request.current?.text !== text)
      request.current = { text, id: crypto.randomUUID() };
    try {
      await submit(text, request.current.id);
      if (mounted.current) update([]);
    } catch (err) {
      if (mounted.current) setError(errorMessage(err, "提交失败，请重试。"));
    } finally {
      if (mounted.current) setSending(false);
    }
  }

  return (
    <div ref={panel} hidden={!active} className="notes-panel">
      <div className="notes-list">
        {[...groups].map(([id, group]) => {
          const name = group[0].file.name;
          const duplicate = notes.some(
            (n) => n.file.id !== id && n.file.name === name,
          );
          return (
            <details open key={id}>
              <summary>
                <ChevronRight />
                <span>
                  {name ?? "未命名文件"}
                  {(!name || duplicate) && " · " + id.slice(0, 8)}
                </span>
                <small>{group.length} 条</small>
              </summary>
              {group.map((note) => (
                <article
                  key={note.id}
                  className="note-row"
                  data-note={note.id}
                  tabIndex={-1}
                >
                  <div className="note-actions">
                    <Button
                      className="btn ghost note-location"
                      title="定位原文"
                      onClick={() => locate(note)}
                    >
                      <FileSearch />
                      {locationLabel(note)}
                    </Button>
                    {edit?.id === note.id ? (
                      <>
                        <Button
                          className="btn ghost"
                          aria-label="取消编辑"
                          title="取消编辑"
                          onClick={() => setEdit(undefined)}
                        >
                          <X />
                        </Button>
                        <Button
                          className="btn ghost"
                          disabled={!edit.comment.trim() || disabled}
                          onClick={() => {
                            update(
                              notes.map((n) =>
                                n.id === edit.id
                                  ? { ...edit, comment: edit.comment.trim() }
                                  : n,
                              ),
                            );
                            setEdit(undefined);
                          }}
                        >
                          <Check />
                          保存
                        </Button>
                      </>
                    ) : (
                      <>
                        <Button
                          className="btn ghost"
                          aria-label="编辑批注"
                          title="编辑批注"
                          disabled={!!edit || disabled}
                          onClick={() => setEdit(note)}
                        >
                          <Pencil />
                        </Button>
                        <Button
                          className="btn ghost"
                          aria-label="删除批注"
                          title="删除批注"
                          disabled={!!edit || disabled}
                          onClick={() =>
                            update(notes.filter((n) => n.id !== note.id))
                          }
                        >
                          <Trash2 />
                        </Button>
                      </>
                    )}
                  </div>
                  <blockquote>{note.quote}</blockquote>
                  {edit?.id === note.id ? (
                    <textarea
                      autoFocus
                      aria-label="编辑批注内容"
                      value={edit.comment}
                      onChange={(e) =>
                        setEdit({ ...edit, comment: e.target.value })
                      }
                      onKeyDown={(e) => {
                        if (e.key === "Escape") setEdit(undefined);
                      }}
                    />
                  ) : (
                    <p>{note.comment}</p>
                  )}
                </article>
              ))}
            </details>
          );
        })}
      </div>
      <div className="note-submit">
        <textarea
          aria-label="批注补充说明"
          placeholder="补充说明，例如只回答问题，暂不修改代码…"
          disabled={disabled}
          value={extra}
          onChange={(e) => setExtra(e.target.value)}
        />
        {over > 0 && (
          <p role="alert">
            打包后超过 {draftLimit} 字符上限，请缩短 {over} 个字符后再提交。
          </p>
        )}
        {error && <p role="alert">{error}</p>}
        <div className="note-actions">
          <span>
            {groups.size} 个文件 · {notes.length} 条批注
          </span>
          <Button
            className="btn"
            disabled={!!edit || disabled || sending || over > 0}
            onClick={send}
          >
            <Send />
            {sending ? "正在提交…" : error ? "重试提交" : "提交批注"}
          </Button>
        </div>
      </div>
    </div>
  );
}
