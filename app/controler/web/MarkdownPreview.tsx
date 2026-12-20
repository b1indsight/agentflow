import {
  createContext,
  useContext,
  useEffect,
  memo,
  useId,
  useRef,
  useState,
  type ComponentProps,
} from "react";
import Markdown, { defaultUrlTransform, type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import remarkMath from "remark-math";
import remarkAlert from "remark-github-blockquote-alert";
import rehypeRaw from "rehype-raw";
import rehypeSanitize, { defaultSchema } from "rehype-sanitize";
import rehypeKatex from "rehype-katex";
import "katex/dist/katex.min.css";
import GithubSlugger from "github-slugger";
import { visit } from "unist-util-visit";
import type { Element, Root } from "hast";
import { toString } from "hast-util-to-string";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import {
  markdownComponents,
  MarkdownPre,
  numberFootnoteIdentifiers,
  WorkerImage,
} from "./activity";
import { workerFileLink, type WorkerFile } from "./files";
import { useAbortableEffect } from "./hooks";
import { MermaidPreview } from "./MermaidPreview";

// Only generated navigation and KaTeX output may add markup after sanitization.
const schema = {
  ...defaultSchema,
  tagNames: defaultSchema.tagNames?.filter((tag) => tag !== "source"),
  attributes: {
    ...defaultSchema.attributes,
    code: [["className", /^language-./, "math-inline", "math-display"]],
    div: [
      [
        "className",
        "markdown-alert",
        /^markdown-alert-(note|tip|warning|caution|important)$/,
      ],
    ],
    p: [["className", "markdown-alert-title"]],
  },
  protocols: { ...defaultSchema.protocols, src: ["https", "http", "data"] },
};

function navigation(prefix: string) {
  return () => (tree: Root) => {
    const slugger = new GithubSlugger();
    // Explicit HTML IDs and footnote destinations share the same namespace.
    visit(tree, "element", (node) => {
      if (typeof node.properties.id === "string")
        slugger.occurrences[node.properties.id.slice(prefix.length)] = 0;
    });
    const entries: Element[] = [];
    visit(tree, "element", (node) => {
      if (
        !/^h[1-6]$/.test(node.tagName) ||
        node.properties.id === prefix + "footnote-label"
      )
        return;
      const title = toString(node).trim();
      if (!title) return;
      const slug = node.properties.id
        ? String(node.properties.id).slice(prefix.length)
        : slugger.slug(title);
      node.properties.id = prefix + slug;
      const href = "#" + encodeURIComponent(slug);
      node.children.push({
        type: "element",
        tagName: "a",
        properties: {
          href,
          className: ["heading-anchor"],
          ariaLabel: "定位到" + title,
        },
        children: [{ type: "text", value: "#" }],
      });
      entries.push({
        type: "element",
        tagName: "a",
        properties: {
          href,
          style: "padding-left:" + (Number(node.tagName[1]) - 1) * 12 + "px",
        },
        children: [{ type: "text", value: title }],
      });
    });
    if (entries.length)
      tree.children.unshift({
        type: "element",
        tagName: "details",
        properties: { className: ["markdown-toc"] },
        children: [
          {
            type: "element",
            tagName: "summary",
            properties: {},
            children: [{ type: "text", value: "目录" }],
          },
          {
            type: "element",
            tagName: "nav",
            properties: { ariaLabel: "文档目录" },
            children: entries,
          },
        ],
      });
  };
}

function decode(value: string) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function jump(root: HTMLDivElement, id: string) {
  const target = root.querySelector<HTMLElement>("#" + CSS.escape(id));
  if (!target) return;
  for (
    let parent = target.parentElement;
    parent && parent !== root;
    parent = parent.parentElement
  )
    if (parent instanceof HTMLDetailsElement) parent.open = true;
  if (!target.hasAttribute("tabindex") && !target.matches("a[href]"))
    target.tabIndex = -1;
  target.focus({ preventScroll: true });
  target.scrollIntoView({ block: "start" });
}

const embedded = /^data:image\/(?:png|gif|jpeg|webp);base64,[a-z\d+/]+=*$/i;
const web = /^https?:\/\/[^/\\\s]/i;

function remoteImage(src: string) {
  if (!web.test(src)) return false;
  try {
    const url = new URL(src);
    return url.origin !== location.origin && !url.username && !url.password;
  } catch {
    return false;
  }
}

function PreviewImage({ src, alt, title }: ComponentProps<"img">) {
  const [failed, setFailed] = useState(false);
  if (
    typeof src !== "string" ||
    failed ||
    (!remoteImage(src) && !embedded.test(src))
  )
    return <span>{alt || "图片不可用"}</span>;
  return (
    <img
      src={src}
      alt={alt || "图片"}
      title={title}
      loading="lazy"
      referrerPolicy="no-referrer"
      crossOrigin={web.test(src) ? "anonymous" : undefined}
      onError={() => setFailed(true)}
    />
  );
}

const DocumentLinks = createContext<{
  prefix: string;
  fileFor: (url: string) => WorkerFile | null;
  onOpen: (file: WorkerFile) => void;
} | null>(null);

const components: Components = {
  ...markdownComponents,
  pre: (props) => <MarkdownPre {...props} Mermaid={MermaidPreview} />,
  a: function DocumentLink({ node: _, href = "", children, ...props }) {
    const { prefix, fileFor, onOpen } = useContext(DocumentLinks)!;
    if (href.startsWith("#"))
      return (
        <a
          {...props}
          href={href}
          onClick={(event) => {
            event.preventDefault();
            const root =
              event.currentTarget.closest<HTMLDivElement>(".file-markdown");
            if (root) jump(root, prefix + decode(href.slice(1)));
          }}
        >
          {children}
        </a>
      );
    const file = fileFor(href);
    if (file)
      return (
        <a
          href={"/api/files/" + file.id}
          onClick={(event) => {
            event.preventDefault();
            if (/\.(md|markdown)$/i.test(file.name ?? "")) {
              const fragment =
                href.includes("#") && !href.includes("#name=")
                  ? decode(href.slice(href.indexOf("#") + 1))
                  : "";
              onOpen({ ...file, navigation: { fragment } });
            } else onOpen(file);
          }}
        >
          {children}
        </a>
      );
    if (web.test(href) || /^mailto:/i.test(href))
      return (
        <a {...props} href={href} target="_blank" rel="noopener noreferrer">
          {children}
        </a>
      );
    return <span>{children}</span>;
  },
  img: function DocumentImage({ src, alt, title }) {
    const { fileFor } = useContext(DocumentLinks)!;
    const file = typeof src === "string" && fileFor(src);
    if (file)
      return (
        <WorkerImage
          key={file.id}
          fileId={file.id}
          svg={/\.svg$/i.test(file.name ?? "")}
          alt={alt}
          title={title}
        >
          {alt || "图片不可用"}
        </WorkerImage>
      );
    return <PreviewImage src={src} alt={alt} title={title} />;
  },
};

// Resolving attachments should not reparse the document or remount diagrams.
const DocumentBody = memo(function DocumentBody({
  text,
  prefix,
}: {
  text: string;
  prefix: string;
}) {
  return (
    <Markdown
      remarkPlugins={[
        remarkGfm,
        numberFootnoteIdentifiers,
        remarkMath,
        remarkAlert,
      ]}
      remarkRehypeOptions={{
        clobberPrefix: "",
        footnoteLabel: "脚注",
        footnoteBackLabel: (index) => "返回脚注引用 " + (index + 1),
      }}
      rehypePlugins={[
        rehypeRaw,
        [rehypeSanitize, { ...schema, clobberPrefix: prefix }],
        navigation(prefix),
        [rehypeKatex, { trust: false, maxSize: 20, maxExpand: 1000 }],
      ]}
      urlTransform={(url, key) =>
        key === "src" && embedded.test(url) ? url : defaultUrlTransform(url)
      }
      components={components}
    >
      {text}
    </Markdown>
  );
});

export default function MarkdownPreview({
  text,
  linkId,
  navigation: destination,
  onOpen,
}: {
  text: string;
  linkId: string;
  navigation?: WorkerFile["navigation"];
  onOpen: (file: WorkerFile) => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const prefix = "md-" + useId() + "-";
  useEffect(() => {
    if (!destination) return;
    const frame = requestAnimationFrame(() => {
      if (root.current && destination.fragment)
        jump(root.current, prefix + destination.fragment);
      else root.current?.scrollIntoView({ block: "start" });
    });
    return () => cancelAnimationFrame(frame);
  }, [destination, prefix]);
  const [references, setReferences] = useState<Record<string, string>>({});
  useAbortableEffect(
    (signal) => {
      if (!/\]\(|\]:|<(?:a|img)\s/i.test(text)) return;
      return fetch("/api/files/" + linkId + "/markdown-links", {
        signal,
        redirect: "error",
        cache: "no-store",
      })
        .then(async (response) => {
          if (response.ok) {
            const links = await response.json();
            if (!signal.aborted) setReferences(links);
          }
        })
        .catch(() => {
          /* Unavailable files keep their text labels. */
        });
    },
    [linkId, text],
  );
  function fileFor(url: string) {
    const direct = workerFileLink(url, location.origin);
    if (direct) return direct;
    if (!url || /^[/#?]|^[^/?#]*:/.test(url)) return null;
    const path = decode(url.split(/[?#]/)[0]);
    const id = references[bytesToHex(sha256(new TextEncoder().encode(path)))];
    return id
      ? workerFileLink(
          "/api/files/" +
            id +
            "#name=" +
            encodeURIComponent(path.split("/").at(-1)!),
          location.origin,
        )
      : null;
  }
  return (
    <div ref={root} className="markdown-body file-markdown">
      <DocumentLinks value={{ prefix, fileFor, onOpen }}>
        <DocumentBody prefix={prefix} text={text} />
      </DocumentLinks>
    </div>
  );
}
