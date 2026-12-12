import { type RefObject, useEffect, useId, useRef, useState } from "react";
import { ArrowDown, Book, Plus, RefreshCw } from "lucide-react";
import { createFailure, createFlow, getFlowTargets } from "./api";
import { Button } from "./components/ui/button";
import { Select } from "./components/ui/select";
import { WorkspaceDialogHeader } from "./WorkspaceDialogHeader";
import { FlowTaskInput } from "./FlowTaskInput";
import { AttemptAgentSelect } from "./AttemptAgentSelect";
import { taskContentFromText } from "./flowInput";
import type { CodingAgent, FlowTarget } from "./types";

const targetKey = (target: FlowTarget) =>
  `${target.installation_id}:${target.repo}`;

const repositoryPreference = "agentflow.lastFlowRepository";

function lastRepository(): FlowTarget | null {
  try {
    const target = JSON.parse(
      localStorage.getItem(repositoryPreference) ?? "null",
    );
    return typeof target?.repo === "string" &&
      Number.isSafeInteger(target.installation_id)
      ? target
      : null;
  } catch {
    return null;
  }
}

/** Drafts and uncertain writes survive closing; only confirmed creation clears the form. */
export function CreateFlow({
  dialog,
  onCreated,
  onVerify,
}: {
  dialog: RefObject<HTMLDialogElement | null>;
  onCreated: (id: number) => void;
  onVerify: () => void;
}) {
  const id = useId();
  const request = useRef<AbortController | null>(null);
  const submitting = useRef(false);
  const [targets, setTargets] = useState<FlowTarget[]>([]);
  const [selected, setSelected] = useState<FlowTarget | null>(lastRepository);
  const [investigate, setInvestigate] = useState(false);
  const [agent, setAgent] = useState<CodingAgent>();
  const [body, setBody] = useState("");
  const [files, setFiles] = useState<File[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [next, setNext] = useState<string | null>(null);
  const [more, setMore] = useState(true);
  const [loading, setLoading] = useState(false);
  const [readError, setReadError] = useState<{
    message: string;
    reset: boolean;
  } | null>(null);
  const [pending, setPending] = useState(false);
  const [failure, setFailure] = useState<ReturnType<
    typeof createFailure
  > | null>(null);
  const content = taskContentFromText(body, files.length > 0);
  const uncertain = failure?.unknown ?? false;
  const refreshLabel = readError ? "重试读取项目" : "重新读取项目";
  const options =
    selected &&
    !targets.some((target) => targetKey(target) === targetKey(selected))
      ? [selected, ...targets]
      : targets;

  useEffect(() => () => request.current?.abort(), []);

  const read = async (reset = false) => {
    if (request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setLoading(true);
    setReadError(null);
    try {
      const page = await getFlowTargets(
        reset ? null : next,
        controller.signal,
        reset,
      );
      if (controller.signal.aborted) return;
      setTargets((prior) => {
        const merged = new Map(
          (reset ? [] : prior).map((target) => [targetKey(target), target]),
        );
        page.items.forEach((target) => merged.set(targetKey(target), target));
        return [...merged.values()];
      });
      setNext(page.next_cursor);
      setMore(page.has_more);
      setLoaded(true);
    } catch (error) {
      if (!controller.signal.aborted)
        setReadError({
          message: error instanceof Error ? error.message : "项目读取失败",
          reset,
        });
    } finally {
      if (request.current === controller) {
        request.current = null;
        setLoading(false);
      }
    }
  };
  const close = () => {
    if (!submitting.current) dialog.current?.close();
  };
  const submit = async () => {
    if (submitting.current || uncertain || !selected || !content.ok) return;
    // The synchronous guard also covers repeated Enter/click events before React renders disabled controls.
    submitting.current = true;
    setPending(true);
    setFailure(null);
    try {
      const flow = await createFlow(
        selected,
        content.task,
        files,
        agent,
        investigate,
      );
      setBody("");
      setFiles([]);
      setAgent(undefined);
      setInvestigate(false);
      dialog.current?.close();
      onCreated(flow.id);
    } catch (error) {
      setFailure(createFailure(error));
    } finally {
      submitting.current = false;
      setPending(false);
    }
  };

  return (
    <dialog
      ref={dialog}
      className="workspace-dialog create-flow-dialog"
      aria-labelledby={`${id}-heading`}
      onCancel={(event) => {
        if (submitting.current) event.preventDefault();
      }}
      onToggle={(event) => {
        if (event.newState !== "open") return;
        event.currentTarget.querySelector("textarea")?.focus();
        if (!loaded && !request.current) void read();
      }}
    >
      <form
        onSubmit={(event) => {
          event.preventDefault();
          void submit();
        }}
        aria-busy={pending}
      >
        <WorkspaceDialogHeader
          title="新建 Flow"
          headingId={`${id}-heading`}
          closeLabel={uncertain ? "安全关闭" : "取消"}
          disabled={pending}
          onClose={close}
        >
          <Select
            leadingIcon={Book}
            id={`${id}-project`}
            aria-label="Project（代码仓库）"
            required
            value={selected ? targetKey(selected) : ""}
            disabled={pending || uncertain}
            onChange={(event) => {
              const target = options.find(
                (item) => targetKey(item) === event.target.value,
              );
              if (!target) return;
              setSelected(target);
              try {
                localStorage.setItem(
                  repositoryPreference,
                  JSON.stringify(target),
                );
              } catch {
                // This dialog still remembers the selection when storage is unavailable.
              }
              setFailure(null);
            }}
          >
            <option value="" disabled hidden>
              请选择 owner/name
            </option>
            {options.map((target) => (
              <option key={targetKey(target)} value={targetKey(target)}>
                {target.repo}
              </option>
            ))}
          </Select>
          <Button
            type="button"
            className="btn"
            aria-label={refreshLabel}
            aria-busy={loading}
            title={readError?.message ?? refreshLabel}
            data-state={readError ? "error" : undefined}
            disabled={loading || pending}
            onClick={() => void read(readError?.reset ?? true)}
          >
            <RefreshCw
              aria-hidden="true"
              className={loading ? "motion-safe:animate-spin" : undefined}
            />
          </Button>
          {loaded && more && !readError && (
            <Button
              type="button"
              className="btn"
              aria-label="读取更多项目"
              title="读取更多项目"
              disabled={loading || pending}
              onClick={() => void read()}
            >
              <ArrowDown aria-hidden="true" />
            </Button>
          )}
        </WorkspaceDialogHeader>
        <div className="composer-panel create-flow-input">
          <FlowTaskInput
            files={files}
            onFilesChange={(next) => {
              setFiles(next);
              setFailure(null);
            }}
            id={`${id}-body`}
            required={!files.length}
            aria-label="任务内容"
            conversation
            rows={4}
            onSubmitShortcut={() => void submit()}
            value={body}
            disabled={pending || uncertain}
            aria-invalid={Boolean(body && !content.ok)}
            aria-describedby={
              body && !content.ok ? `${id}-validation` : undefined
            }
            placeholder="描述任务要求、背景和验收方式…"
            onValueChange={(value) => {
              setBody(value);
              setFailure(null);
            }}
          >
            <AttemptAgentSelect
              value={agent}
              disabled={pending || uncertain}
              onChange={(next) => {
                setAgent(next);
                setFailure(null);
              }}
            />
            <label
              className="create-investigation"
              title="让 Agent 先只读调查仓库，再把结论交给编码会话"
            >
              <input
                type="checkbox"
                checked={investigate}
                disabled={pending || uncertain}
                onChange={(event) => setInvestigate(event.target.checked)}
              />
              编码前调查
            </label>
            <Button
              type="submit"
              className="btn create-flow-submit"
              aria-label={pending ? "正在创建…" : "创建 ⌘↵"}
              title={failure?.message ?? "Ctrl / ⌘ + Enter 新建 Flow"}
              data-state={failure ? "error" : undefined}
              disabled={pending || uncertain || !selected || !content.ok}
            >
              {pending || failure ? (
                <RefreshCw
                  aria-hidden="true"
                  className={pending ? "motion-safe:animate-spin" : undefined}
                />
              ) : (
                <>
                  <Plus aria-hidden="true" />
                  创建 ⌘↵
                </>
              )}
            </Button>
          </FlowTaskInput>
        </div>
        {body && !content.ok && (
          <p id={`${id}-validation`} className="create-flow-error" role="alert">
            {content.error}
          </p>
        )}
        {failure && (
          <p className="sr-only" role="alert">
            {failure.message}
          </p>
        )}
        {uncertain && (
          <Button
            type="button"
            className="btn"
            title="关闭并清空筛选、刷新看板核对"
            aria-label="关闭并清空筛选、刷新看板核对"
            onClick={() => {
              close();
              onVerify();
            }}
          >
            <RefreshCw aria-hidden="true" />
          </Button>
        )}
      </form>
    </dialog>
  );
}
