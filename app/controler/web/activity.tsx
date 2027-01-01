import {
  commandSnapshot,
  commandTracker,
  type CommandStatus,
} from "./commandSessions";
import {
  createContext,
  type ComponentProps,
  type ReactNode,
  lazy,
  memo,
  Suspense,
  useContext,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";
import {
  ArrowLeft,
  ArrowRight,
  ChevronRight,
  Copy,
  FileDiff,
  Info,
  RefreshCw,
  Terminal,
} from "lucide-react";
import type { Nodes, Root } from "mdast";
import Markdown, {
  defaultUrlTransform,
  type Components,
  type ExtraProps,
} from "react-markdown";
import remarkGfm from "remark-gfm";
import { getContent, getDiff, getThread } from "./api";
import Artifact from "./Artifact";
import {
  artifactUrl,
  readFile,
  workerFileLink,
  type WorkerFile,
} from "./files";
import {
  errorMessage,
  useAbortableEffect,
  useAbortController,
  useScrollSentinel,
} from "./hooks";
import type {
  ActivityIdentity,
  ActivityItem,
  ActivityPage,
  ActivityProvenancePage,
  ActivityProvenanceRange,
  ActivityProvenanceSource,
  ContentPage,
  ConversationGroup,
  ConversationRow,
} from "./types";
import { ACTIVITY_PROVENANCE_ROWS } from "./useConversation";
import {
  CODE_CHARS,
  SavedDetails,
  TextWindow,
  WindowList,
  textEnd,
  useReadingState,
} from "./windowing";

const FencedCode = lazy(() => import("./fileSyntax"));
const LazyDiffWindow = lazy(() => import("./DiffWindow"));

function DiffWindow(props: ComponentProps<typeof LazyDiffWindow>) {
  return (
    <Suspense fallback={props.fallback ?? <p>正在显示差异…</p>}>
      <LazyDiffWindow {...props} />
    </Suspense>
  );
}

function MarkdownImage({ src, alt, title }: ComponentProps<"img">) {
  return src ? (
    <img
      src={src}
      alt={alt ?? "图片"}
      title={title}
      loading="lazy"
      referrerPolicy="no-referrer"
    />
  ) : (
    <>图片：{alt || "查看图片"}</>
  );
}

export const OpenWorkerFile = createContext<
  ((file: WorkerFile) => void) | "history-only" | null
>(null);

export function WorkerImage({
  fileId,
  svg = false,
  alt,
  title,
  children,
}: { fileId: string; svg?: boolean } & ComponentProps<"img">) {
  const [src, setSrc] = useState<string | null>(null);
  useAbortableEffect(
    (signal) => {
      return readFile(fileId, signal)
        .then(({ preview }) => {
          if (signal.aborted) return;
          if (preview.kind === "image") setSrc(preview.url);
          else if (svg && preview.kind === "text")
            setSrc(
              "data:image/svg+xml;charset=utf-8," +
                encodeURIComponent(preview.text),
            );
        })
        .catch(() => {
          /* The file link remains available for errors and retries. */
        });
    },
    [fileId, svg],
  );
  return src ? <MarkdownImage src={src} alt={alt} title={title} /> : children;
}

function MarkdownLink({
  node,
  onFileOpen,
  ...props
}: ComponentProps<"a"> &
  ExtraProps & { onFileOpen?: (file: WorkerFile) => void }) {
  const linkId = node?.properties["data-worker-file-id"];
  const name = node?.properties["data-worker-file-name"];
  if (onFileOpen && typeof linkId === "string")
    return (
      <a
        {...props}
        onClick={(event) => {
          event.preventDefault();
          onFileOpen({
            id: linkId,
            name:
              typeof name === "string"
                ? name
                : typeof props.children === "string"
                  ? props.children
                  : null,
          });
        }}
        onAuxClick={(event) => event.preventDefault()}
      />
    );
  return <a {...props} target="_blank" rel="noopener noreferrer" />;
}

const MessageDiff = createContext<{
  key: string;
  partialEnd?: number;
  tail: string;
} | null>(null);

export function CodeBlock({
  language,
  text,
  children,
}: {
  language: string;
  text: string;
  children: ReactNode;
}) {
  const [feedback, setFeedback] = useState("");
  useEffect(() => {
    if (!feedback) return;
    const timeout = window.setTimeout(() => setFeedback(""), 2500);
    return () => window.clearTimeout(timeout);
  }, [feedback]);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setFeedback("已复制");
    } catch {
      setFeedback("复制失败");
    }
  };
  return (
    <div className="markdown-code-block">
      <div className="markdown-code-toolbar">
        <span title={language}>{language}</span>
        <span role="status">{feedback}</span>
        <button type="button" aria-label="复制代码" onClick={copy}>
          <Copy aria-hidden="true" />
          复制
        </button>
      </div>
      {children}
    </div>
  );
}

export function MarkdownPre({
  node,
  children,
  Mermaid,
}: ComponentProps<"pre"> &
  ExtraProps & {
    Mermaid?: React.ComponentType<{ text: string }>;
  }) {
  const message = useContext(MessageDiff);
  const id = useId();
  const code = node?.children[0];
  const literal = code?.type === "element" ? code.children[0] : undefined;
  if (code?.type !== "element" || (literal && literal.type !== "text"))
    return <pre tabIndex={0}>{children}</pre>;
  const classes = code.properties.className;
  const className =
    Array.isArray(classes) &&
    classes.find(
      (name) => typeof name === "string" && name.startsWith("language-"),
    );
  const language =
    typeof className === "string"
      ? className.slice("language-".length).toLowerCase()
      : "";
  const text = literal?.value ?? "";
  if (Mermaid && language === "mermaid") return <Mermaid text={text} />;
  if (language !== "diff")
    return (
      <CodeBlock language={language || "text"} text={text}>
        <pre tabIndex={0}>
          {language ? (
            <Suspense fallback={children}>
              <FencedCode language={language} text={text} />
            </Suspense>
          ) : (
            children
          )}
        </pre>
      </CodeBlock>
    );
  // Markdown adds a terminal newline even when the response ended halfway through a diff line.
  let patch = text;
  if (
    message?.partialEnd !== undefined &&
    node?.position?.end.offset === message.partialEnd &&
    patch.endsWith(message.tail + "\n")
  )
    patch = patch.slice(0, -(message.tail.length + 1));
  return (
    <CodeBlock language={language} text={patch}>
      <DiffWindow
        text={patch}
        stateKey={`${message?.key ?? id}-diff-${node?.position?.start.offset}`}
        fallback={
          <pre tabIndex={0}>
            <code>{patch}</code>
          </pre>
        }
      />
    </CodeBlock>
  );
}

export const markdownComponents: Components = {
  pre: MarkdownPre,
  table: ({ children }) => (
    <div className="markdown-table" tabIndex={0} aria-label="Markdown 表格">
      <table>{children}</table>
    </div>
  ),
};

/** Numeric identifiers keep labels such as `a-2` distinct from repeated citations of `a`. */
export function numberFootnoteIdentifiers() {
  return (tree: Root) => {
    const identifiers = new Map<string, string>();
    const visit = (node: Nodes) => {
      if (
        node.type === "footnoteDefinition" ||
        node.type === "footnoteReference"
      ) {
        const key = node.identifier.toUpperCase();
        const identifier = identifiers.get(key) ?? String(identifiers.size + 1);
        identifiers.set(key, identifier);
        node.identifier = identifier;
      }
      if ("children" in node) node.children.forEach(visit);
    };
    visit(tree);
  };
}

/** Resolve archived destinations at their source; footnotes stay local to this body segment. */
export const ActivityMarkdown = memo(function ActivityMarkdown({
  text,
  url: sourceUrl,
  artifactFlow,
  onFileOpen,
}: {
  text: string;
  url: string | null;
  artifactFlow?: number;
  onFileOpen?: (file: WorkerFile) => void;
}) {
  const historyOnly = useContext(OpenWorkerFile) === "history-only";
  const id = useId();
  const body = useRef<HTMLDivElement>(null);
  const footnoteLabel = `${id}-footnote-label`;
  // Focusing a row rerenders WindowList; keep anchors mounted so click and keyboard focus survive.
  const components = useMemo<Components>(
    () => ({
      ...markdownComponents,
      p: ({ node, children, ...props }) => {
        const child = node?.children.length === 1 ? node.children[0] : null;
        if (
          artifactFlow &&
          onFileOpen &&
          child?.type === "element" &&
          child.tagName === "a"
        ) {
          const id = child.properties["data-artifact-id"];
          const label = child.children[0];
          if (
            typeof id === "string" &&
            child.children.length === 1 &&
            label?.type === "text"
          ) {
            return (
              <Artifact
                key={id}
                flowId={artifactFlow}
                id={id}
                name={label.value}
                onOpen={onFileOpen}
              />
            );
          }
        }
        return <p {...props}>{children}</p>;
      },
      img: ({ node, src, alt, title }) =>
        typeof src === "string" &&
        typeof location !== "undefined" &&
        workerFileLink(src.split(/[?#]/, 1)[0], location.origin) ? (
          <MarkdownLink node={node} href={src} onFileOpen={onFileOpen}>
            {typeof node?.properties["data-worker-file-id"] === "string" ? (
              <WorkerImage
                key={node.properties["data-worker-file-id"]}
                fileId={node.properties["data-worker-file-id"]}
                alt={alt}
                title={title}
              >
                图片：{alt || "查看图片"}
              </WorkerImage>
            ) : (
              <>图片：{alt || "查看图片"}</>
            )}
          </MarkdownLink>
        ) : (
          <MarkdownImage src={src} alt={alt} title={title} />
        ),
      h2: ({ node: _node, id: headingId, ...props }) => (
        <h2
          {...props}
          id={headingId === "footnote-label" ? footnoteLabel : headingId}
        />
      ),
      a: ({ node, href, ...props }) => {
        if (node?.properties["data-invalid-artifact"])
          return <>{props.children}</>;
        const artifact = node?.properties["data-artifact-id"];
        if (typeof artifact === "string" && onFileOpen) {
          const name =
            typeof props.children === "string" ? props.children : "应用";
          return (
            <a
              {...props}
              href={href}
              onClick={(event) => {
                event.preventDefault();
                onFileOpen({
                  id: `artifact-${artifact}`,
                  name,
                  artifactId: artifact,
                });
              }}
            />
          );
        }
        const reference = node?.properties.dataFootnoteRef !== undefined;
        if (reference || node?.properties.dataFootnoteBackref !== undefined)
          return (
            <a
              {...props}
              href={href}
              aria-describedby={
                reference ? footnoteLabel : props["aria-describedby"]
              }
              onClick={(event) => {
                // Fragment navigation would overwrite the application's hash route.
                event.preventDefault();
                if (!href?.startsWith("#")) return;
                const target = document.getElementById(href.slice(1));
                if (target && body.current?.contains(target)) {
                  if (reference) target.tabIndex = -1;
                  target.focus({ preventScroll: true });
                  target.scrollIntoView({ block: "nearest" });
                }
              }}
              onAuxClick={(event) => event.preventDefault()}
            />
          );
        const hasImage = node?.children.some(
          (child) => child.type === "element" && child.tagName === "img",
        );
        const fileId = node?.properties["data-worker-file-id"];
        const name = node?.properties["data-worker-file-name"];
        let preview;
        if (!hasImage && typeof fileId === "string") {
          if (
            typeof name === "string" &&
            /\.(?:gif|jpe?g|png|webp)$/i.test(name)
          )
            preview = <WorkerImage key={fileId} fileId={fileId} alt="" />;
        } else if (
          !hasImage &&
          href &&
          /^https?:/i.test(href) &&
          /\.(?:apng|avif|bmp|gif|ico|jpe?g|png|svg|webp)$/i.test(
            new URL(href).pathname,
          )
        ) {
          preview = <MarkdownImage src={href} alt="" />;
        }
        return (
          <MarkdownLink
            {...props}
            node={node}
            href={href}
            onFileOpen={onFileOpen}
          >
            {props.children}
            {preview}
          </MarkdownLink>
        );
      },
    }),
    [footnoteLabel, onFileOpen, artifactFlow],
  );
  return (
    <div ref={body} className="message-body markdown-body">
      <Markdown
        remarkPlugins={[remarkGfm, numberFootnoteIdentifiers]}
        remarkRehypeOptions={{ clobberPrefix: `${id}-` }}
        urlTransform={(url, key, node) => {
          if (
            artifactFlow &&
            onFileOpen &&
            key === "href" &&
            node.tagName === "a" &&
            /^artifact:[a-f0-9]{32}$/.test(url)
          ) {
            const artifact = url.slice("artifact:".length);
            node.properties["data-artifact-id"] = artifact;
            return artifactUrl(artifactFlow, artifact);
          }
          if (url.startsWith("artifact:")) {
            node.properties["data-invalid-artifact"] = true;
            return undefined;
          }
          const safe = defaultUrlTransform(url);
          if (!safe) return undefined;
          if (
            node.properties.dataFootnoteRef !== undefined ||
            node.properties.dataFootnoteBackref !== undefined
          )
            return safe;
          const file = onFileOpen
            ? workerFileLink(safe, location.origin)
            : null;
          if (file) {
            // Remember the original match, not a later normalized/source-relative lookalike.
            node.properties["data-worker-file-id"] = file.id;
            if (file.name) node.properties["data-worker-file-name"] = file.name;
            return safe;
          }
          try {
            const destination = /^[a-z][a-z\d+.-]*:/i.test(safe)
              ? new URL(safe)
              : new URL(safe, sourceUrl ?? undefined);
            // A bare absolute attachment link would still read a live Worker in another tab.
            if (
              historyOnly &&
              destination.origin === location.origin &&
              destination.pathname.startsWith("/api/files/")
            )
              return undefined;
            if (key === "src" && !/^https?:$/.test(destination.protocol))
              return undefined;
            return defaultUrlTransform(destination.href) || undefined;
          } catch {
            // Missing or malformed source URLs must not send relative links to the console.
            return undefined;
          }
        }}
        components={components}
      >
        {text}
      </Markdown>
    </div>
  );
});

function BodyReadError({ error, retry }: { error: string; retry: () => void }) {
  return (
    <p role="alert">
      正文读取失败：{error}{" "}
      <button
        type="button"
        className="btn ghost"
        aria-label="重试正文读取"
        title="重试正文读取"
        onClick={retry}
      >
        <RefreshCw aria-hidden="true" />
      </button>
    </p>
  );
}

function ActivityToggle({
  expanded,
  onToggle,
  children,
}: {
  expanded: boolean;
  onToggle: () => void;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      className="activity-toggle"
      aria-expanded={expanded}
      onClick={onToggle}
    >
      <ChevronRight aria-hidden="true" />
      {children}
    </button>
  );
}

/** Read a standalone Codex environment record, including nested permission attributes. */
function environmentFields(text: string) {
  const xml = text.trim();
  if (
    !xml.startsWith("<environment_context>") ||
    !xml.endsWith("</environment_context>")
  )
    return null;
  const root = new DOMParser().parseFromString(
    xml,
    "application/xml",
  ).documentElement;
  if (root.tagName !== "environment_context") return null;
  const fields = Array.from(root.querySelectorAll("*")).flatMap((element) => {
    const values = Array.from(element.attributes, ({ name, value }) => ({
      name: element.tagName + "." + name,
      value,
    }));
    if (!element.children.length && element.textContent.trim())
      values.push({ name: element.tagName, value: element.textContent.trim() });
    return values;
  });
  return fields.length ? fields : null;
}

function PromptSection({
  label,
  stateKey,
  ...markdown
}: ComponentProps<typeof ActivityMarkdown> & {
  label: string;
  stateKey: string;
}) {
  const [expanded, setExpanded] = useReadingState(stateKey, 0);
  return (
    <>
      <ActivityToggle
        expanded={Boolean(expanded)}
        onToggle={() => setExpanded(expanded ? 0 : 1)}
      >
        {label}
      </ActivityToggle>
      {Boolean(expanded) && (
        <MessageDiff value={{ key: stateKey, tail: "" }}>
          <ActivityMarkdown {...markdown} />
        </MessageDiff>
      )}
    </>
  );
}

/** Resolve composer references only within the Flow that owns the message. */
export function inputImageMarkdown(text: string, flowId: number) {
  return text.replace(
    /^image:([a-f0-9]{64})$/gm,
    (_, digest) =>
      `![输入图片](${location.origin}/api/flows/${flowId}/input-images/${digest})`,
  );
}

/** Assemble pages before rendering Markdown; transport offsets count Unicode code points. */
function MessageBody({
  entry,
  flowId,
}: {
  entry: ActivityItem;
  flowId: number;
}) {
  const openFile = useContext(OpenWorkerFile);
  const root = useRef<HTMLDivElement>(null);
  const [page, setPage] = useState(() => {
    const length = Array.from(entry.body).length;
    return {
      text: entry.body,
      next: length < entry.body_length ? length : null,
    };
  });
  const [started, setStarted] = useState(false);
  const [error, setError] = useState("");
  useScrollSentinel(
    root,
    !started && page.next !== null,
    () => setStarted(true),
    [started, page.next],
  );
  useAbortableEffect(
    (signal) => {
      if (!started || page.next === null || error) return;
      return getContent(
        flowId,
        entry.key,
        entry.version,
        page.next,
        16384,
        signal,
      )
        .then((part) => {
          if (!signal.aborted)
            setPage((previous) => ({
              text: previous.text + part.text,
              next: part.next_offset,
            }));
        })
        .catch((e) => {
          if (!signal.aborted) setError(errorMessage(e, "正文读取失败"));
        });
    },
    [started, page.next, error, flowId, entry.key, entry.version],
  );
  let context: string | null = null;
  let body = page.text;
  const workerMessage = entry.source === "worker" && entry.kind === "message";
  const workerPrompt = workerMessage && entry.author === "user";
  const fields = useMemo(
    () =>
      workerPrompt && page.next === null ? environmentFields(page.text) : null,
    [workerPrompt, page],
  );
  // Codex history can prepend one image wrapper per attachment to the prompt.
  const imagePrefix =
    /^(?:<image name=\[Image #\d+\] path="[^"\n]*">\s*(?:\[image\]|!\[输入图片\]\(\/api\/files\/[^)\n]+\))\s*<\/image>\s*)+/;
  let attachments = workerPrompt ? (imagePrefix.exec(body)?.[0] ?? "") : "";
  if (workerPrompt || entry.source === "agent_task") {
    const original = body.slice(attachments.length);
    const content = inputImageMarkdown(original, flowId);
    // Composer references already provide the original images, even after the CLI deletes its files.
    if (content !== original) attachments = "";
    body = attachments + content;
  }
  const prompt = workerPrompt ? body.slice(attachments.length) : "";
  const start = "<agentflow_context>\n<![CDATA[\n";
  const end = "\n]]>\n</agentflow_context>";
  if (prompt.startsWith(start)) {
    const at = prompt.indexOf(end, start.length);
    if (at !== -1 || page.next !== null) {
      context =
        attachments +
        prompt
          .slice(start.length, at === -1 ? undefined : at)
          .replaceAll("]]]]><![CDATA[>", "]]>");
      body = at === -1 ? "" : prompt.slice(at + end.length);
    }
  }
  const onFileOpen =
    entry.source === "worker" && typeof openFile === "function"
      ? openFile
      : undefined;
  const partial = page.next !== null && !body.endsWith("\n");
  const stateKey = `${flowId}-${entry.key}-${entry.version}`;
  const [expanded, setExpanded] = useReadingState(`${stateKey}-context`, 0);
  const taskHeading = "# Task\n";
  const guidanceHeading = "# VCS guidance\n";
  const taskFirst = prompt.startsWith(taskHeading);
  if (taskFirst || prompt.startsWith(guidanceHeading)) {
    if (page.next !== null)
      return (
        <div ref={root}>
          {error ? (
            <BodyReadError error={error} retry={() => setError("")} />
          ) : (
            <p role="status">正在读取正文…</p>
          )}
        </div>
      );
    // The task may quote either heading. Search from the guidance end in both formats.
    const separator = "\n\n" + (taskFirst ? guidanceHeading : taskHeading);
    const at = taskFirst
      ? prompt.lastIndexOf(separator)
      : prompt.indexOf(separator);
    if (at !== -1) {
      const first = prompt.slice(
        taskFirst ? taskHeading.length : guidanceHeading.length,
        at,
      );
      const second = prompt.slice(at + separator.length);
      return (
        <div ref={root} className="initial-prompt">
          <PromptSection
            label="VCS guidance"
            stateKey={`${stateKey}-vcs`}
            text={taskFirst ? second : first}
            url={entry.url}
            onFileOpen={onFileOpen}
          />
          <PromptSection
            label="Task"
            stateKey={`${stateKey}-task`}
            text={attachments + (taskFirst ? first : second)}
            url={entry.url}
            onFileOpen={onFileOpen}
          />
        </div>
      );
    }
  }
  if (workerMessage && entry.author === "developer" && page.next === null) {
    const snapshot = commandSnapshot(page.text);
    if (snapshot)
      return (
        <dl className="environment-fields">
          <div>
            <dt>命令会话快照</dt>
            <dd>
              {snapshot.groups.length
                ? snapshot.groups
                    .map(
                      ({ ids, state }) => ids.join("、") + "（" + state + "）",
                    )
                    .join("；")
                : "无命令会话"}
            </dd>
          </div>
        </dl>
      );
  }
  const foldedRequest =
    context !== null &&
    (/^\s*# Current request(?:\r?\n|$)/.test(body) ||
      (page.next !== null && "# Current request".startsWith(body.trimStart())));
  return (
    <div ref={root}>
      {(fields || context !== null) && (
        <>
          <ActivityToggle
            expanded={Boolean(expanded)}
            onToggle={() => setExpanded(expanded ? 0 : 1)}
          >
            {fields ? "运行环境" : "修订上下文"}
          </ActivityToggle>
          {Boolean(expanded) && fields && (
            <dl className="environment-fields">
              {fields.map(({ name, value }, index) => (
                <div key={index}>
                  <dt>{name}</dt>
                  <dd>{value}</dd>
                </div>
              ))}
            </dl>
          )}
          {Boolean(expanded) && context !== null && (
            <ActivityMarkdown
              text={context}
              url={entry.url}
              onFileOpen={onFileOpen}
            />
          )}
        </>
      )}
      {!fields && (!foldedRequest || Boolean(expanded)) && (
        <MessageDiff
          value={{
            key: stateKey,
            partialEnd: partial ? body.length : undefined,
            tail: partial ? body.slice(body.lastIndexOf("\n") + 1) : "",
          }}
        >
          <ActivityMarkdown
            text={body}
            artifactFlow={
              workerMessage &&
              entry.author === "assistant" &&
              page.next === null
                ? flowId
                : undefined
            }
            url={entry.url}
            onFileOpen={onFileOpen}
          />
        </MessageDiff>
      )}
      {error && <BodyReadError error={error} retry={() => setError("")} />}
    </div>
  );
}

/** Keep tool output literal except for standalone Worker recording links. */
function toolAudioLinks(text: string, open: (file: WorkerFile) => void) {
  return text
    .split(/^(\/api\/files\/[^\s]+#name=[a-f0-9]{64}\.(?:wav|mp3))$/gm)
    .map((part, index) => {
      if (index % 2 === 0) return part;
      const file = workerFileLink(part, location.origin);
      if (!file) return part;
      return (
        <a
          key={index}
          href={part}
          onClick={(event) => {
            event.preventDefault();
            open(file);
          }}
          onAuxClick={(event) => event.preventDefault()}
        >
          音频
        </a>
      );
    });
}

/** Mounted tool pages own their text so virtualization releases old output, not just its DOM. */
function ToolPage({
  entry,
  flowId,
  offset,
  initial,
  more,
  append,
  showName,
}: {
  entry: ActivityItem;
  flowId: number;
  offset: number;
  initial: string;
  more: boolean;
  append: () => void;
  showName: boolean;
}) {
  const [text, setText] = useState<string | null>(
    offset === 0 ? initial : null,
  );
  const [error, setError] = useState("");
  const request = useAbortController();
  const sentinel = useRef<HTMLDivElement>(null);
  const read = () => {
    if (request.current && !request.current.signal.aborted) return;
    setError("");
    void request.run(
      (signal) =>
        getContent(
          flowId,
          entry.key,
          entry.version,
          offset,
          CODE_CHARS,
          signal,
        ),
      {
        supersede: false,
        onSuccess: (p) => setText(p.text),
        onError: (e) => setError(errorMessage(e, "正文读取失败")),
        onFinally: (_, __, c) => request.clear(c),
      },
    );
  };
  useEffect(() => {
    if (offset > 0) read();
    return () => request.abort();
  }, [offset]);
  useScrollSentinel(sentinel, text !== null && more, append, [
    text,
    more,
    append,
  ]);
  const openFile = useContext(OpenWorkerFile);
  const chunks = [];
  if (text !== null) {
    let start = 0;
    do {
      const end = textEnd(text, start, true);
      const part = text.slice(start, end);
      chunks.push(
        <pre key={start} tabIndex={0} aria-label="工具摘要">
          <code>
            {showName && start === 0 && (
              <span className="tool-call-name">{entry.title || "调用"} </span>
            )}
            <span>
              {entry.source === "worker" &&
              entry.kind === "tool_result" &&
              typeof openFile === "function"
                ? toolAudioLinks(part, openFile)
                : part}
            </span>
          </code>
        </pre>,
      );
      start = end;
    } while (start < text.length);
  }
  return (
    <div className="body-page" aria-busy={text === null && !error}>
      {chunks}
      {error && <BodyReadError error={error} retry={read} />}
      {text === null && !error && <p role="status">正在读取正文…</p>}
      {more && <div ref={sentinel} className="body-sentinel" />}
    </div>
  );
}

/** Append immutable pages at the reading boundary; offsets count Unicode code points. */
function ToolBody({
  entry,
  flowId,
  framed = true,
}: {
  entry: ActivityItem;
  flowId: number;
  framed?: boolean;
}) {
  const initial = entry.body.slice(0, textEnd(entry.body, 0, true));
  const firstEnd = Array.from(initial).length;
  const [count, saveCount] = useReadingState(
    `${flowId}-${entry.key}-${entry.version}-body-pages`,
    1,
  );
  const content = (
    <WindowList
      count={count}
      label="正文片段"
      itemKey={(index) => index}
      estimate={400}
    >
      {(index) => (
        <ToolPage
          entry={entry}
          flowId={flowId}
          offset={index === 0 ? 0 : firstEnd + (index - 1) * CODE_CHARS}
          initial={initial}
          more={
            index === count - 1 &&
            firstEnd + index * CODE_CHARS < entry.body_length
          }
          append={() => saveCount(count + 1)}
          showName={!framed && entry.kind === "tool_call" && index === 0}
        />
      )}
    </WindowList>
  );
  return framed ? (
    <SavedDetails
      className="tool"
      stateKey={`${entry.key}-${entry.version}-tool`}
    >
      <summary>
        <ChevronRight className="tool-chevron" aria-hidden="true" />
        <Terminal aria-hidden="true" />
        {entry.title === "tool_result" ? "工具结果" : entry.title || "工具调用"}
      </summary>
      {content}
    </SavedDetails>
  ) : (
    content
  );
}

function ActivityBody(props: {
  entry: ActivityItem;
  flowId: number;
  framed?: boolean;
}) {
  return isToolActivity(props.entry) ? (
    <ToolBody {...props} />
  ) : (
    <MessageBody {...props} />
  );
}

const hourMinute = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});
const datedMinute = new Intl.DateTimeFormat(undefined, {
  year: "numeric",
  month: "numeric",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

function MessageTime({ value }: { value: string }) {
  const date = new Date(value);
  const format =
    date.toDateString() === new Date().toDateString()
      ? hourMinute
      : datedMinute;
  return (
    <time dateTime={value} title={date.toLocaleString()}>
      {format.format(date)}
    </time>
  );
}

/** Keep the per-record controls together and fetch the immutable diff only on demand. */
function MessageHeader({
  entry,
  flowId,
  action,
  actions,
  identity = true,
  reply = false,
}: {
  entry: ActivityIdentity &
    Partial<Pick<ActivityItem, "previous_version" | "url">>;
  flowId?: number;
  action?: string;
  actions?: ReactNode;
  reply?: boolean;
  identity?: boolean;
}) {
  const id = useId();
  const [open, setOpen] = useState(false);
  const [page, setPage] = useState<ContentPage | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useAbortController();
  const read = () => {
    if (flowId === undefined) return;
    setBusy(true);
    setError("");
    void request.run(
      (signal) => getDiff(flowId, entry.key, entry.version, signal),
      {
        onSuccess: setPage,
        onError: (e) =>
          setError(
            e instanceof Error && e.message === "diff_too_large"
              ? entry.url
                ? "内容过长，无法在此计算差异；可通过来源链接查看。"
                : "内容过长，无法在此计算差异；仍可分段查看正文。"
              : "差异读取失败，请重试。",
          ),
        onFinally: (aborted) => !aborted && setBusy(false),
      },
    );
  };
  useEffect(() => {
    // React Activity disconnects the request on hide but preserves the disclosure.
    if (open && busy) read();
  }, []);
  const edited =
    flowId !== undefined && entry.previous_version != null && !entry.deleted;

  if (!identity && !action && !actions && !edited) return null;
  return (
    <>
      <div className="message-label">
        {identity && (
          <div className="message-avatar" aria-hidden="true">
            {entry.author.slice(0, 1).toUpperCase()}
          </div>
        )}
        {identity && (
          <span className="message-identity">
            <span>{entry.author}</span>
            {!reply && <span className="source-tag">{entry.source}</span>}
          </span>
        )}
        {action && <span className="event-action">{action}</span>}
        {identity && !reply && entry.prior && (
          <span
            className="message-context"
            title="发生于此 Flow 创建之前的历史内容"
          >
            此前交互
          </span>
        )}
        {identity && entry.deleted && (
          <span className="message-context">
            {reply ? "已删除" : "已删除（保留历史版本）"}
          </span>
        )}
        <div className="message-actions">
          {edited && (
            <button
              type="button"
              className="edited-link"
              aria-label="已编辑"
              title="已编辑：查看与上一版的差异"
              aria-expanded={open}
              aria-controls={id}
              onClick={() => {
                if (open) {
                  request.current?.abort();
                  setBusy(false);
                } else if (!page) void read();
                setOpen(!open);
              }}
            >
              <FileDiff aria-hidden="true" />
            </button>
          )}
          {actions}
          <MessageTime value={entry.occurred_at} />
        </div>
      </div>
      {open && (
        <section
          id={id}
          className="activity-diff"
          aria-label="与上一版的差异"
          aria-busy={busy}
        >
          <small>与上一版比较 · 删除为红色 −，新增为绿色 +</small>
          {busy && <p role="status">正在读取差异…</p>}
          {error && (
            <p role="alert">
              {error}{" "}
              <button
                type="button"
                className="btn"
                aria-label="重试"
                title="重试"
                onClick={() => void read()}
              >
                <RefreshCw aria-hidden="true" />
              </button>
            </p>
          )}
          {page && (
            <DiffWindow
              text={page.text}
              stateKey={`${flowId}-${entry.key}-${entry.version}-diff`}
            />
          )}
        </section>
      )}
    </>
  );
}

/** Replies replace their visible page, rather than accumulating an unbounded subtree. */
function ThreadReplies({
  entry,
  flowId,
  snapshot,
}: {
  entry: ActivityItem;
  flowId: number;
  snapshot: number;
}) {
  const [page, setPage] = useState<ActivityPage | null>(null);
  const [busy, setBusy] = useState(false),
    [error, setError] = useState("");
  const request = useAbortController();
  const read = () => {
    setBusy(true);
    setError("");
    const cursor = page?.has_more ? page.next_cursor : null;
    void request.run(
      (signal) => getThread(flowId, entry.key, cursor, snapshot, signal),
      {
        supersede: false,
        onSuccess: setPage,
        onError: (e) => setError(errorMessage(e, "关联记录读取失败")),
        onFinally: (aborted) => !aborted && setBusy(false),
      },
    );
  };
  useEffect(() => {
    // Resume an interrupted page without advancing a completed thread on reveal.
    if (!page || busy) read();
    return () => request.abort();
  }, []);
  const label = "线程回复";
  return (
    <section className="activity-pages" aria-label={label}>
      <button
        className="btn"
        aria-label={page?.has_more ? `下一页${label}` : `查看${label}`}
        title={page?.has_more ? `下一页${label}` : `查看${label}`}
        disabled={busy}
        onClick={() => void read()}
      >
        <ArrowRight aria-hidden="true" />
      </button>
      {error && <p role="alert">{error}（点击上方按钮重试）</p>}
      {page?.items.map((item) => {
        const line = item.metadata.original_line ?? item.metadata.line;
        return (
          <div key={`${item.key}-${item.version}`}>
            {typeof item.metadata.code_excerpt === "string" && (
              <section className="review-thread" aria-label="评审代码上下文">
                <header>
                  {typeof item.metadata.path === "string"
                    ? item.metadata.path
                    : "代码上下文"}
                  {typeof line === "number" && (
                    <span className="muted"> · Line {line}</span>
                  )}
                </header>
                {item.metadata.code_excerpt && (
                  <DiffWindow
                    text={item.metadata.code_excerpt}
                    path={
                      typeof item.metadata.path === "string"
                        ? item.metadata.path
                        : undefined
                    }
                    stateKey={`${flowId}-${item.key}-${item.version}-code`}
                  />
                )}
                {item.metadata.code_summary_truncated === true && (
                  <p className="panel-note">
                    <span>
                      {item.metadata.code_excerpt
                        ? "仅显示有限代码上下文。"
                        : "无法定位评论行。"}
                    </span>{" "}
                    {item.url && (
                      <a href={item.url} target="_blank" rel="noreferrer">
                        在 GitHub 查看完整上下文
                      </a>
                    )}
                  </p>
                )}
              </section>
            )}
            <article
              className="message thread-reply"
              aria-label={`${item.author} 的线程回复`}
            >
              <div className="message-main">
                <MessageHeader
                  key={`header-${item.key}-${item.version}`}
                  entry={item}
                  flowId={flowId}
                  reply
                />
                <ActivityBody
                  key={`${item.key}-${item.version}`}
                  entry={item}
                  flowId={flowId}
                />
              </div>
            </article>
          </div>
        );
      })}
      {page && !page.has_more && (
        <small>
          已到{label}末尾 · {page.total} 条
        </small>
      )}
    </section>
  );
}

/** Worker history owns the reply. Keep failures and delivery diagnostics in the timeline. */
function isWorkflowReply(entry: ActivityIdentity): boolean {
  return (
    entry.source === "workflow_result" &&
    entry.kind === "message" &&
    (/^(job:\d+:result|workflow_result:\d+)$/.test(entry.key) ||
      (entry.key.startsWith("notification:") &&
        entry.metadata.recipient != null))
  );
}

/** Adjacent authors share identity; worker records must also have the same explicit Attempt. */
export function sameActivityGroup(
  left: ActivityIdentity | undefined,
  right: ActivityIdentity | undefined,
): boolean {
  const operations = isOperationActivity(left) && isOperationActivity(right);
  const worker = left?.source === "worker" || right?.source === "worker";
  return Boolean(
    left &&
    right &&
    !isWorkflowReply(left) &&
    !isWorkflowReply(right) &&
    ((!worker && operations) || left.source === right.source) &&
    !left.deleted &&
    !right.deleted &&
    left.prior === right.prior &&
    left.attempt_id === right.attempt_id &&
    left.parent_key === right.parent_key &&
    (operations ||
      [left, right].every(
        (item) =>
          item.kind !== "event" &&
          item.kind !== "thread" &&
          item.kind !== "check",
      )) &&
    ((left.author !== "" && left.author === right.author) ||
      (left.source === "worker" &&
        [left.author, right.author].every(
          (role) => role === "assistant" || role === "tool",
        ))) &&
    (worker
      ? left.metadata.attempt_id != null &&
        left.metadata.attempt_id === right.metadata.attempt_id
      : operations || left.kind === right.kind),
  );
}

function eventSummary(entry: ActivityItem): string {
  const event =
    typeof entry.metadata.event === "string"
      ? entry.metadata.event
      : entry.title;
  const actions: Record<string, string> = {
    labeled: "添加标签",
    unlabeled: "移除标签",
    assigned: "指派负责人",
    unassigned: "移除负责人",
    closed: "关闭",
    reopened: "重新打开",
    merged: "合并",
    locked: "锁定讨论",
    unlocked: "解锁讨论",
    milestoned: "设置里程碑",
    demilestoned: "移除里程碑",
    review_requested: "请求审核",
    review_request_removed: "取消审核请求",
  };
  const detail =
    event === "labeled" || event === "unlabeled"
      ? entry.metadata.label
      : event === "assigned" || event === "unassigned"
        ? entry.metadata.assignee
        : event === "milestoned" || event === "demilestoned"
          ? entry.metadata.milestone
          : event === "review_requested" || event === "review_request_removed"
            ? entry.metadata.requested_reviewer || entry.metadata.requested_team
            : null;
  return `${actions[event] || entry.title || event}${typeof detail === "string" && detail ? `：${detail}` : ""}`;
}

/** A folded snapshot can disappear into a previous call. Keep its original role for source links and author headers. */
function groupIdentity(entry: ActivityIdentity): ActivityIdentity {
  return entry.command?.kind === "snapshot"
    ? { ...entry, author: "tool" }
    : entry;
}

function isToolHistory(entry: ActivityIdentity): boolean {
  return (
    entry.source === "worker" &&
    (isToolActivity(entry) || entry.command?.kind === "snapshot")
  );
}

/** Tool calls and results share the same compact disclosure and text budget. */
export function isToolActivity(entry: ActivityIdentity | undefined): boolean {
  return entry?.kind === "tool_call" || entry?.kind === "tool_result";
}

/** Checks and bodyless timeline events can share a compact actor disclosure. */
export function isOperationActivity(
  entry: ActivityIdentity | undefined,
): boolean {
  return (
    entry?.kind === "check" ||
    (entry?.kind === "event" && entry.body_length === 0)
  );
}

/** Keep display-key formatting here; opaque record keys may themselves contain colons. */
export function conversationRowKey(
  kind: ConversationRow["kind"],
  recordKey: string,
) {
  return `${kind}:${recordKey}`;
}

/** Recover the record key from a key produced by conversationRowKey. */
export function conversationRecordKey(rowKey: string) {
  return rowKey.slice(rowKey.indexOf(":") + 1);
}

/**
 * Project data-defined groups into independently virtualizable rows. Folded groups contain only a
 * summary; expanded tool results follow their nearest preceding matching call, one body per row.
 * Expanded keys identify read members, so refreshing a group's first record cannot close it.
 */
export function buildConversationRows(
  records: readonly ActivityIdentity[],
  expanded: ReadonlySet<string>,
): ConversationRow[] {
  const rows: ConversationRow[] = [];
  const tracker = commandTracker();
  const body = (
    rawIndex: number,
    groupKey: string | null,
    pairedCallKey: string | null = null,
    commandStatus?: CommandStatus,
  ) => {
    rows.push({
      kind: "body",
      key: conversationRowKey("body", records[rawIndex].key),
      rawIndex,
      groupKey,
      pairedCallKey,
      ...(commandStatus && { commandStatus }),
    });
  };
  for (let first = 0; first < records.length;) {
    const entry = records[first];
    // Keep raw page positions intact for cursors, body reloads and provenance.
    if (isWorkflowReply(entry)) {
      first++;
      continue;
    }
    const kind = isToolHistory(entry)
      ? "tool"
      : isOperationActivity(entry)
        ? "operation"
        : null;
    let last = first;
    if (kind) {
      const anchor = groupIdentity(entry);
      while (
        last + 1 < records.length &&
        (kind === "tool"
          ? isToolHistory(records[last + 1])
          : isOperationActivity(records[last + 1])) &&
        sameActivityGroup(anchor, groupIdentity(records[last + 1]))
      )
        last++;
    }
    if (kind === null || (kind === "operation" && first === last)) {
      body(first, null);
      first++;
      continue;
    }
    const group: ConversationGroup = {
      key: entry.key,
      kind,
      first,
      last,
      calls: 0,
      results: 0,
    };
    const calls = new Map<string, number>();
    const results = new Map<number, number[]>();
    const nested = new Set<number>();
    let open = false;
    for (let index = first; index <= last; index++) {
      const item = records[index];
      if (expanded.has(item.key)) open = true;
      if (kind !== "tool") continue;
      if (item.command?.kind === "snapshot") {
        if (tracker.consume(item)) nested.add(index);
        else group.snapshots = (group.snapshots ?? 0) + 1;
        continue;
      }
      const callId = item.metadata.call_id;
      if (item.kind === "tool_call") {
        group.calls++;
        if (typeof callId === "string" && callId) calls.set(callId, index);
      } else {
        group.results++;
        const call =
          typeof callId === "string" && callId ? calls.get(callId) : undefined;
        if (call !== undefined) {
          const status = tracker.result(records[call], item);
          if (status) (group.commands ??= new Map()).set(call, status);
          nested.add(index);
          const matches = results.get(call) ?? [];
          matches.push(index);
          results.set(call, matches);
        }
      }
    }
    if (kind === "tool" && !group.calls && !group.results && !group.snapshots) {
      first = last + 1;
      continue;
    }
    rows.push({
      kind: "summary",
      key: conversationRowKey("summary", group.key),
      group,
      expanded: open,
    });
    if (open)
      for (let index = first; index <= last; index++) {
        if (nested.has(index)) continue;
        body(index, group.key, null, group.commands?.get(index));
        for (const result of results.get(index) ?? [])
          body(result, group.key, records[index].key);
      }
    first = last + 1;
  }
  return rows;
}

/** Return a merged source span only at its first raw record; body eviction cannot change its count. */
export function conversationProvenanceRange(
  records: readonly ActivityIdentity[],
  rawIndex: number,
): ActivityProvenanceRange | null {
  const entry = records[rawIndex];
  if (!entry || sameActivityGroup(records[rawIndex - 1], entry)) return null;
  let last = rawIndex;
  while (
    last + 1 < records.length &&
    sameActivityGroup(entry, records[last + 1])
  )
    last++;
  return last > rawIndex ? { first: rawIndex, last } : null;
}

/** A controlled, identity-only disclosure; expansion belongs to the conversation's local Set. */
export interface ActivitySummaryProps {
  entry: ActivityIdentity;
  group: ConversationGroup;
  expanded: boolean;
  onToggle: () => void;
  continuation?: boolean;
}

export function ActivitySummary({
  entry,
  group,
  expanded,
  onToggle,
  continuation = false,
}: ActivitySummaryProps) {
  return (
    <article
      className={`message grouped-activity${group.kind === "operation" ? " compact-event" : ""}${continuation ? " continuation" : ""}${entry.deleted ? " deleted" : ""}`}
      data-activity-summary={group.key}
      data-activity-group={group.key}
    >
      <div className="message-main">
        {!continuation && <MessageHeader entry={entry} />}
        <ActivityToggle expanded={expanded} onToggle={onToggle}>
          {group.kind === "tool"
            ? [
                "工具活动",
                ...(group.calls || group.results
                  ? [`${group.calls} 次调用`, `${group.results} 条结果`]
                  : []),
                ...(group.snapshots
                  ? [`${group.snapshots} 条命令会话快照`]
                  : []),
              ].join(" · ")
            : `操作记录 · ${group.last - group.first + 1} 条`}
        </ActivityToggle>
        {!expanded &&
          group.commands &&
          Array.from(group.commands, ([index, status]) => (
            <CommandLabel key={index} status={status} />
          ))}
      </div>
    </article>
  );
}

function CommandLabel({ status }: { status: CommandStatus }) {
  return (
    <div className="tool-command-status">
      命令 {status.id} · {status.state}
      {status.exitCode !== undefined && "，退出码 " + status.exitCode}
    </div>
  );
}

function displayMetadata(value: unknown) {
  return JSON.stringify(
    value,
    (key, item) =>
      key === "attempt_id" || key === "current_attempt_id" ? undefined : item,
    2,
  );
}

/** Retain only the selected metadata page, separately from persisted panel/text reading state. */
function ProvenancePage({
  source,
  stateKey,
}: {
  source: ActivityProvenanceSource;
  stateKey: string;
}) {
  const [savedOffset, saveOffset] = useReadingState(`${stateKey}-page`, 0);
  const selected = useRef(savedOffset);
  const failedOffset = useRef(savedOffset);
  const [page, setPage] = useState<ActivityProvenancePage | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useAbortController();
  const read = (offset: number) => {
    failedOffset.current = offset;
    setBusy(true);
    setError("");
    void request.run((signal) => source.read(source, offset, signal), {
      onSuccess: (result) => {
        setPage(result);
        selected.current = result.offset;
        saveOffset(result.offset);
      },
      onError: (e) => setError(errorMessage(e, "来源信息读取失败")),
      onFinally: (aborted) => !aborted && setBusy(false),
    });
  };
  useEffect(() => {
    const lastPage =
      Math.floor((source.last - source.first) / ACTIVITY_PROVENANCE_ROWS) *
      ACTIVITY_PROVENANCE_ROWS;
    read(Math.min(selected.current, lastPage));
    return () => request.abort();
  }, [source.first, source.last, source.read]);
  return (
    <div aria-busy={busy}>
      {busy && !page && <p role="status">正在读取来源信息…</p>}
      {page && (
        <>
          <TextWindow
            code
            text={displayMetadata(page.items)}
            stateKey={`${stateKey}-${page.offset}-text`}
          />
          {page.total > ACTIVITY_PROVENANCE_ROWS && (
            <div
              className="text-window-controls"
              role="group"
              aria-label="来源记录分页"
            >
              <button
                type="button"
                aria-label="上一页来源记录"
                title="上一页来源记录"
                disabled={busy || page.offset === 0}
                onClick={() =>
                  void read(Math.max(0, page.offset - ACTIVITY_PROVENANCE_ROWS))
                }
              >
                <ArrowLeft aria-hidden="true" />
              </button>
              <span>
                记录 {page.offset + 1}–{page.offset + page.items.length} /{" "}
                {page.total}
              </span>
              <button
                type="button"
                aria-label="下一页来源记录"
                title="下一页来源记录"
                disabled={busy || page.next_offset === null}
                onClick={() =>
                  page.next_offset !== null && void read(page.next_offset)
                }
              >
                <ArrowRight aria-hidden="true" />
              </button>
            </div>
          )}
        </>
      )}
      {error && (
        <p role="alert">
          来源信息读取失败：{error}{" "}
          <button
            type="button"
            className="btn"
            aria-label="重试来源信息"
            title="重试来源信息"
            disabled={busy}
            onClick={() => void read(failedOffset.current)}
          >
            <RefreshCw aria-hidden="true" />
          </button>
        </p>
      )}
    </div>
  );
}

/** Each view owns one raw record only; group disclosure and result ordering are separate rows. */
export interface ActivityViewProps {
  entry: ActivityItem;
  flowId?: number;
  snapshot?: number;
  continuation?: boolean;
  groupKey?: string | null;
  pairedCallKey?: string | null;
  commandStatus?: CommandStatus;
  provenance?: ActivityProvenanceSource;
}

/** Markdown produces safe React elements; repository-supplied HTML stays escaped text. */
export function ActivityView({
  entry,
  flowId = 0,
  snapshot = entry.version,
  continuation = false,
  groupKey = null,
  pairedCallKey = null,
  commandStatus,
  provenance,
}: ActivityViewProps) {
  const event = entry.kind === "event" && entry.body_length === 0;
  const compact = isOperationActivity(entry);
  const tool = isToolActivity(entry);
  const grouped = groupKey !== null;
  const continuing = continuation || grouped;
  const [metadataOpen, setMetadataOpen] = useReadingState(
    `${entry.key}-${entry.version}-metadata`,
    0,
  );
  const metadataId = useId();
  const title =
    compact || tool || (entry.source === "worker" && entry.title === "message")
      ? ""
      : entry.title;
  let action = event ? eventSummary(entry) : entry.title;
  if (entry.kind === "check") {
    const workflow = entry.metadata.workflow_name;
    const conclusion = entry.metadata.conclusion;
    const status =
      typeof conclusion === "string" && conclusion
        ? conclusion
        : entry.metadata.status;
    action = `${typeof workflow === "string" && workflow ? workflow : "未知工作流"}: ${entry.title}: ${typeof status === "string" && status ? status : "unknown"}`;
  }
  const provenanceCount = provenance
    ? provenance.last - provenance.first + 1
    : 0;
  const metadata =
    (!continuation || compact) &&
    (Object.keys(entry.metadata).some(
      (key) => key !== "attempt_id" && key !== "current_attempt_id",
    ) ||
      provenanceCount > 1);
  const provenanceLabel =
    "来源信息与查询定位" +
    (provenanceCount > 1 ? ` · ${provenanceCount} 条记录` : "");
  return (
    <article
      className={`message${entry.deleted ? " deleted" : ""}${compact ? " compact-event" : ""}${continuing ? " continuation" : ""}${grouped ? " grouped-activity" : ""}`}
      data-entry={entry.key}
      data-activity-group={groupKey ?? undefined}
      aria-label={
        continuing
          ? `${entry.author} · ${new Date(entry.occurred_at).toLocaleString()}`
          : undefined
      }
    >
      <div className="message-main">
        <MessageHeader
          key={`header-${entry.key}-${entry.version}`}
          entry={entry}
          flowId={flowId}
          identity={!continuing}
          action={compact && (grouped || !continuing) ? action : undefined}
          actions={
            (entry.url || metadata) && (
              <>
                {entry.url && (
                  <a
                    className="message-icon"
                    href={entry.url}
                    target="_blank"
                    rel="noreferrer"
                    aria-label="在 GitHub 中查看"
                    title="在 GitHub 中查看"
                  >
                    {/* Primer Octicons mark-github-16, padded to a 14px visible width. */}
                    <svg
                      className="github-mark"
                      viewBox="-2.285714 -2.535714 20.571428 20.571428"
                      aria-hidden="true"
                    >
                      <path d="M6.766 11.328c-2.063-.25-3.516-1.734-3.516-3.656 0-.781.281-1.625.75-2.188-.203-.515-.172-1.609.063-2.062.625-.078 1.468.25 1.968.703.594-.187 1.219-.281 1.985-.281.765 0 1.39.094 1.953.265.484-.437 1.344-.765 1.969-.687.218.422.25 1.515.046 2.047.5.593.766 1.39.766 2.203 0 1.922-1.453 3.375-3.547 3.64.531.344.89 1.094.89 1.954v1.625c0 .468.391.734.86.547C13.781 14.359 16 11.53 16 8.03 16 3.61 12.406 0 7.984 0 3.563 0 0 3.61 0 8.031a7.88 7.88 0 0 0 5.172 7.422c.422.156.828-.125.828-.547v-1.25c-.219.094-.5.156-.75.156-1.031 0-1.64-.562-2.078-1.609-.172-.422-.36-.672-.719-.719-.187-.015-.25-.093-.25-.187 0-.188.313-.328.625-.328.453 0 .844.281 1.25.86.313.452.64.655 1.031.655s.641-.14 1-.5c.266-.265.47-.5.657-.656" />
                    </svg>
                  </a>
                )}
                {metadata && (
                  <button
                    type="button"
                    className="message-icon"
                    aria-label={provenanceLabel}
                    title={provenanceLabel}
                    aria-expanded={Boolean(metadataOpen)}
                    aria-controls={metadataId}
                    onClick={() => setMetadataOpen(metadataOpen ? 0 : 1)}
                  >
                    <Info aria-hidden="true" />
                  </button>
                )}
              </>
            )
          }
        />
        {title && <h3 className="message-title">{title}</h3>}
        {tool && grouped ? (
          <section className="tool-activity-body" aria-label="工具活动详情">
            {commandStatus && <CommandLabel status={commandStatus} />}
            {(() => {
              const body = (
                <ActivityBody
                  key={`${entry.key}-${entry.version}`}
                  entry={entry}
                  flowId={flowId}
                  framed={false}
                />
              );
              return entry.kind === "tool_result" ? (
                <blockquote
                  className="tool-activity-result"
                  aria-label={
                    pairedCallKey === null ? "未配对工具结果" : "工具结果"
                  }
                  data-paired-call={pairedCallKey ?? undefined}
                >
                  {body}
                </blockquote>
              ) : (
                body
              );
            })()}
          </section>
        ) : entry.body_length > 0 || tool ? (
          <ActivityBody
            key={`${entry.key}-${entry.version}`}
            entry={entry}
            flowId={flowId}
          />
        ) : null}
        {metadata && (
          <div
            className="message-provenance"
            id={metadataId}
            hidden={!metadataOpen}
          >
            {provenance && provenanceCount > 1 ? (
              Boolean(metadataOpen) && (
                <ProvenancePage
                  key={snapshot}
                  source={provenance}
                  stateKey={`${entry.key}-${entry.version}-metadata`}
                />
              )
            ) : (
              <TextWindow
                code
                text={displayMetadata(entry.metadata)}
                stateKey={`${entry.key}-${entry.version}-metadata-text`}
              />
            )}
          </div>
        )}
        {entry.kind === "thread" && (
          <ThreadReplies
            key={`${flowId}-${entry.key}-${snapshot}`}
            entry={entry}
            flowId={flowId}
            snapshot={snapshot}
          />
        )}
      </div>
    </article>
  );
}
