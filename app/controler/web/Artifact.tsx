import { lazy, Suspense, useState } from "react";
import { CodeXml, Eye, PanelRightOpen, RefreshCw } from "lucide-react";
import { FileViewerBoundary } from "./FileViewerBoundary";
import { Button } from "./components/ui/button";
import { artifactUrl, type WorkerFile } from "./files";

const Source = lazy(async () => ({
  default: (await import("./FileViewer")).ArtifactSource,
}));

export default function Artifact({
  flowId,
  id,
  name,
  onOpen,
}: {
  flowId: number;
  id: string;
  name: string;
  onOpen?: (file: WorkerFile) => void;
}) {
  const [source, setSource] = useState(false);
  const [run, setRun] = useState(0);
  const url = artifactUrl(flowId, id);
  const toggle = source ? "运行应用" : "查看源码";
  const ToggleIcon = source ? Eye : CodeXml;
  return (
    <section
      className={
        onOpen ? "file-viewer artifact embedded" : "file-viewer artifact"
      }
      aria-label={name}
    >
      <div className="file-toolbar">
        <span className="artifact-name" title={name}>
          {onOpen ? name : "沙箱应用"}
        </span>
        <div className="file-actions">
          <Button
            variant="ghost"
            className="btn ghost file-action"
            aria-label={toggle}
            title={toggle}
            onClick={() => setSource(!source)}
          >
            <ToggleIcon aria-hidden="true" />
          </Button>
          <Button
            variant="ghost"
            className="btn ghost file-action"
            aria-label="重新运行"
            title="重新运行"
            onClick={() => {
              setSource(false);
              setRun(run + 1);
            }}
          >
            <RefreshCw aria-hidden="true" />
          </Button>
          {onOpen && (
            <Button
              variant="ghost"
              className="btn ghost file-action"
              aria-label="在文件栏打开"
              title="在文件栏打开"
              onClick={() =>
                onOpen({ id: `artifact-${id}`, name, artifactId: id })
              }
            >
              <PanelRightOpen aria-hidden="true" />
            </Button>
          )}
        </div>
      </div>
      {source ? (
        <div
          className="file-editor"
          data-scroll-root={onOpen ? true : undefined}
        >
          <FileViewerBoundary
            fallback={<p role="alert">源码加载失败，请刷新页面重试。</p>}
          >
            <Suspense fallback={<p role="status">正在加载源码…</p>}>
              <Source url={url} />
            </Suspense>
          </FileViewerBoundary>
        </div>
      ) : (
        <iframe
          className="file-html"
          key={run}
          title={name}
          src={url}
          sandbox="allow-scripts"
          loading="lazy"
          referrerPolicy="no-referrer"
        />
      )}
    </section>
  );
}
