import { useEffect, useRef, useState } from "react";
import { CodeBlock } from "./activity";
import { useScrollSentinel } from "./hooks";

function diagramImage(svg: string) {
  // SVG images cannot inherit the console's CSS custom properties.
  const style = getComputedStyle(document.documentElement);
  const color = (name: string) => style.getPropertyValue(name).trim();
  const theme = `<style>:root {
    --pele-bg:${color("--paper")};
    --pele-fg:${color("--ink")};
    --pele-muted:${color("--muted")};
    --pele-line:${color("--accent")};
    --pele-surface:${color("--wash")};
    --pele-surface-alt:${color("--surface-soft")};
    --pele-border:${color("--accent-soft")};
    --pele-accent:${color("--accent")};
    --pele-radius:0px;
  }</style>`;
  return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(svg.replace("</svg>", theme + "</svg>"))}`;
}

/** Render only nearby diagrams. Each layout can be stopped independently on timeout or unmount. */
export function MermaidPreview({ text }: { text: string }) {
  const host = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  const [image, setImage] = useState<string | null>();
  useScrollSentinel(host, !visible, () => setVisible(true), [visible], "200px");

  useEffect(() => {
    if (!visible) return;
    setImage(undefined);
    let worker: Worker;
    try {
      worker = new Worker(new URL("./mermaid.worker.ts", import.meta.url), {
        type: "module",
      });
    } catch {
      setImage(null);
      return;
    }
    const stop = () => {
      clearTimeout(timeout);
      worker.terminate();
    };
    const finish = (svg: string | null) => {
      stop();
      setImage(svg ? diagramImage(svg) : null);
    };
    const timeout = setTimeout(() => finish(null), 5000);
    worker.onerror = () => finish(null);
    worker.onmessage = ({ data }: MessageEvent<string | null>) => finish(data);
    worker.postMessage({
      text,
      fontFamily: getComputedStyle(document.documentElement).fontFamily,
    });
    return stop;
  }, [visible, text]);

  return (
    <div className="mermaid-preview" ref={host}>
      {image === undefined ? (
        <p role="status">正在生成流程图…</p>
      ) : image === null ? (
        <>
          <p role="alert">无法预览 Mermaid 流程图，已显示源码。</p>
          <CodeBlock language="mermaid" text={text}>
            <pre tabIndex={0}>
              <code>{text}</code>
            </pre>
          </CodeBlock>
        </>
      ) : (
        <div className="mermaid-scroll" tabIndex={0} aria-label="流程图滚动区">
          <img
            src={image}
            alt="Mermaid 流程图"
            onError={() => setImage(null)}
          />
        </div>
      )}
    </div>
  );
}
