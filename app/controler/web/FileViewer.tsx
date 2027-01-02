import { FileAnnotations, type AnnotationControls } from "./FileAnnotations";
import {
  useLayoutEffect,
  lazy,
  Suspense,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";
import { CodeXml, Download, Eye, RefreshCw } from "lucide-react";
import { MermaidPreview } from "./MermaidPreview";
import { ApiError } from "./api";
import { Button } from "./components/ui/button";
import {
  readArtifactSource,
  readFile,
  type FilePreview,
  type WorkerFile,
} from "./files";
import { parserForFile, sourceLines } from "./fileSyntax";
import { useAbortableEffect, useScrollSentinel } from "./hooks";
import { CODE_LINES, textEnd, WindowList } from "./windowing";

type FileState =
  | { kind: "loading" }
  | { kind: "error"; error: Error }
  | ({ kind: "ready" } & FilePreview);

function failureMessage(error: Error) {
  if (error instanceof ApiError) {
    if (error.status === 401) return "登录已失效，请重新登录后重试。";
    if (error.status === 403) return "没有文件读取权限，请核对登录身份。";
    if (error.status === 404)
      return "文件不存在或已被删除，请返回会话核对链接。";
    if (error.status === 409)
      return "文件已被替换，请返回会话获取重新登记的链接。";
    if (error.status === 413)
      return "文件超过 2 MiB 上限，无法预览或通过此接口下载。";
    const messages: Record<string, string> = {
      worker_unavailable: "Worker 离线或连接不可用，恢复连接后可重试。",
      query_busy: "文件读取繁忙，请稍后重试。",
      query_timeout: "Worker 读取超时，请重试。",
      file_unreadable: "Worker 无法读取文件，请核对文件权限后重试。",
      invalid_response: "Worker 返回的文件无效，请重试。",
      database_unavailable: "文件登记服务暂不可用，请重试。",
    };
    return `${messages[error.message] ?? "文件读取失败，请重试。"}（${error.message}）`;
  }
  return "文件读取失败，请检查网络或重新登录后重试。";
}

/** Reveal source in bounded steps; virtualize groups of physical lines so a wrapped line keeps one gutter. */
function FileSource({
  draftLine,
  jump,
  text,
  filename,
}: {
  draftLine?: number;
  jump?: AnnotationControls["jump"];
  text: string;
  filename: string | null;
}) {
  const tree = useMemo(
    () => parserForFile(filename)?.parse(text),
    [filename, text],
  );
  const [end, setEnd] = useState(() => textEnd(text, 0, true));
  const sentinel = useRef<HTMLDivElement>(null);
  const starts = useMemo(() => {
    const offsets = [0];
    let lines = 0;
    for (let i = 0; i < text.length - 1; i++)
      if (text[i] === "\n" && ++lines % CODE_LINES === 0) offsets.push(i + 1);
    return offsets;
  }, [text]);
  useScrollSentinel(
    sentinel,
    true,
    () => setEnd(textEnd(text, end, true)),
    [text, end],
    "0px 0px 160px",
  );
  // Restore only the portion already revealed when the user made the note.
  const pinnedLine = draftLine ?? jump?.start.line;
  const pinIndex = pinnedLine
    ? Math.floor((pinnedLine - 1) / CODE_LINES)
    : undefined;
  useLayoutEffect(() => {
    if (jump?.sourceEnd)
      setEnd((end) => Math.max(end, Math.min(text.length, jump.sourceEnd!)));
  }, [jump, text]);
  const next = starts.findIndex((start) => start > 0 && start >= end);
  return (
    <div
      className="numbered-code"
      data-source-end={end}
      tabIndex={0}
      aria-label="文件源码"
    >
      <WindowList
        pinIndex={pinIndex}
        count={next < 0 ? starts.length : next}
        itemKey={(i) => starts[i]}
        label="文件源码行组"
        estimate={CODE_LINES * 23}
      >
        {(i) => {
          const lines = sourceLines(
            text,
            tree,
            starts[i],
            Math.min(end, starts[i + 1] ?? end),
          );
          return (
            <pre>
              <code>
                {lines.map((line, j) => (
                  <span className="code-line" key={j}>
                    <span
                      className="code-line-number"
                      aria-hidden="true"
                      data-line-number={i * CODE_LINES + j + 1}
                    />
                    <span className="code-line-text">{line}</span>
                  </span>
                ))}
              </code>
            </pre>
          );
        }}
      </WindowList>
      {end < text.length && (
        <div className="body-sentinel" ref={sentinel} aria-hidden="true" />
      )}
    </div>
  );
}

/** Keep static HTML in an opaque origin and block document-initiated requests. */
export function ArtifactSource({ url }: { url: string }) {
  const [source, setSource] = useState<string | Error | null>(null);
  useAbortableEffect(
    (signal) =>
      readArtifactSource(url, signal)
        .then((text) => {
          if (!signal.aborted) setSource(text);
        })
        .catch((error: Error) => {
          if (!signal.aborted) setSource(error);
        }),
    [url],
  );
  if (source instanceof Error)
    return <p role="alert">{failureMessage(source)}</p>;
  return source === null ? (
    <p role="status">正在读取源码…</p>
  ) : (
    <FileSource text={source} filename="index.html" />
  );
}

function HtmlPreview({ text }: { text: string }) {
  const srcDoc = useMemo(() => {
    // Parse inertly so links and refresh directives cannot navigate the frame.
    const doc = document.implementation.createHTMLDocument();
    doc.documentElement.innerHTML = text;
    doc
      .querySelectorAll(
        "meta, base, link, script, iframe, frame, object, embed",
      )
      .forEach((node) => node.remove());
    doc.querySelectorAll("a, area").forEach((node) => {
      node.removeAttribute("href");
      node.removeAttribute("xlink:href");
    });
    const policy = doc.createElement("meta");
    policy.httpEquiv = "Content-Security-Policy";
    policy.content =
      "default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'";
    doc.head.prepend(policy);
    return `<!doctype html>${doc.documentElement.outerHTML}`;
  }, [text]);
  return (
    <iframe
      title="HTML 预览"
      className="file-html"
      sandbox=""
      referrerPolicy="no-referrer"
      srcDoc={srcDoc}
    />
  );
}

type PreviewFormat = "html" | "svg" | "markdown" | "mermaid";

function previewFormat(filename: string | null): PreviewFormat | undefined {
  switch (filename?.match(/\.([^.]+)$/)?.[1].toLowerCase()) {
    case "html":
    case "htm":
      return "html";
    case "svg":
      return "svg";
    case "md":
    case "markdown":
      return "markdown";
    case "mmd":
    case "mermaid":
      return "mermaid";
  }
}

const MarkdownPreview = lazy(() => import("./MarkdownPreview"));

function TextPreview({
  format,
  onOpen,
  text,
}: {
  format: PreviewFormat;
  onOpen: (file: WorkerFile) => void;
  text: string;
}) {
  switch (format) {
    case "html":
      return <HtmlPreview text={text} />;
    case "svg":
      return (
        <img
          className="file-image"
          alt="SVG 预览"
          src={`data:image/svg+xml;charset=utf-8,${encodeURIComponent(text)}`}
        />
      );
    case "mermaid":
      return <MermaidPreview text={text} />;
    case "markdown":
      return (
        <Suspense fallback={<p role="status">正在加载预览…</p>}>
          <MarkdownPreview text={text} onOpen={onOpen} />
        </Suspense>
      );
  }
}

/** Keep the read with its open tab, including when its preview moves into the primary panel. */
export default function FileViewer({
  annotations,
  linkId,
  filename,
  onOpen,
  target,
}: {
  annotations?: AnnotationControls;
  linkId: string;
  filename: string | null;
  onOpen: (file: WorkerFile) => void;
  target: "inline" | HTMLElement | null;
}) {
  const [rendered, setRendered] = useState(false);
  const editor = useRef<HTMLDivElement>(null);
  const [draftLine, setDraftLine] = useState<number>();
  const jump = annotations?.jump;
  useLayoutEffect(() => {
    if (jump) setRendered(jump.start.line === undefined);
  }, [jump]);
  const toggleLabel = rendered ? "查看源码" : "预览";
  const ToggleIcon = rendered ? CodeXml : Eye;
  const [attempt, setAttempt] = useState(0);
  const [state, setState] = useState<FileState>({ kind: "loading" });
  useAbortableEffect(
    (signal) => {
      setState({ kind: "loading" });
      return readFile(linkId, signal)
        .then((file) => {
          if (!signal.aborted) setState({ kind: "ready", ...file });
        })
        .catch((error: Error) => {
          if (!signal.aborted) setState({ kind: "error", error });
        });
    },
    [linkId, attempt],
  );
  if (!target) return null;
  const authError =
    state.kind === "error" &&
    state.error instanceof ApiError &&
    [401, 403].includes(state.error.status);
  const format =
    state.kind === "ready" && state.preview.kind === "text" && state.size > 0
      ? previewFormat(filename)
      : undefined;
  const viewer = (
    <section
      className="file-viewer"
      aria-label="文件查看器"
      aria-busy={state.kind === "loading"}
    >
      <div className="file-toolbar">
        <div
          className="file-status"
          title="显示上次读取的内容，重新读取需要 Worker 在线。上限 2 MiB。预览不执行脚本。"
        >
          <span>只读</span>
          {state.kind === "ready" && (
            <>
              <span>
                {state.preview.kind === "text"
                  ? "UTF-8"
                  : state.preview.kind === "image"
                    ? "图片"
                    : state.preview.kind === "audio"
                      ? "音频"
                      : "二进制"}
              </span>
              <span>{state.size.toLocaleString()} 字节</span>
            </>
          )}
        </div>
        <div className="file-actions">
          {annotations &&
            state.kind === "ready" &&
            state.preview.kind === "text" &&
            (!rendered || format === "markdown") && (
              <FileAnnotations
                key={String(rendered)}
                editor={editor}
                file={{ id: linkId, name: filename }}
                pinLine={setDraftLine}
                controls={annotations}
                markdown={rendered}
              />
            )}
          {format && (
            <Button
              variant="ghost"
              className="btn ghost file-action"
              aria-label={toggleLabel}
              title={toggleLabel}
              onClick={() => setRendered((value) => !value)}
            >
              <ToggleIcon aria-hidden="true" />
            </Button>
          )}
          {state.kind === "ready" && (
            <Button asChild variant="ghost" className="btn ghost file-action">
              <a
                href={`/api/files/${linkId}`}
                download={filename ?? ""}
                rel="noreferrer"
                aria-label="下载原文件"
                title="下载原文件"
              >
                <Download aria-hidden="true" />
              </a>
            </Button>
          )}
          {state.kind !== "loading" && (
            <Button
              variant="ghost"
              className="btn ghost file-action"
              aria-label={state.kind === "error" ? "重试读取" : "重新读取"}
              title={state.kind === "error" ? "重试读取" : "重新读取"}
              onClick={() => setAttempt((n) => n + 1)}
            >
              <RefreshCw aria-hidden="true" />
            </Button>
          )}
        </div>
      </div>
      <div className="note-surface">
        <div className="file-editor" ref={editor}>
          {state.kind === "loading" && <p role="status">正在读取文件…</p>}
          {state.kind === "error" && (
            <p role="alert">{failureMessage(state.error)}</p>
          )}
          {authError && <a href="/console/">重新登录 / 刷新页面</a>}
          {state.kind === "ready" &&
            (state.preview.kind === "text" ? (
              format && rendered ? (
                <TextPreview
                  onOpen={onOpen}
                  format={format}
                  text={state.preview.text}
                />
              ) : (
                <>
                  {state.size === 0 && <p>空文件</p>}
                  <FileSource
                    draftLine={draftLine}
                    jump={jump}
                    text={state.preview.text}
                    filename={filename}
                  />
                </>
              )
            ) : state.preview.kind === "audio" ? (
              <audio controls src={state.preview.url} aria-label="音频预览" />
            ) : state.preview.kind === "image" ? (
              <img
                className="file-image"
                src={state.preview.url}
                alt="文件图片预览"
              />
            ) : (
              <p>此二进制格式不支持预览，请下载原文件。</p>
            ))}
        </div>
      </div>
    </section>
  );
  return target === "inline" ? viewer : createPortal(viewer, target);
}
