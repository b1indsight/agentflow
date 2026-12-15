import { type RefObject, useId, useRef, useState } from "react";
import { ArrowDown, Book, LoaderCircle, Plus, RefreshCw } from "lucide-react";
import {
  type CreatedFlow,
  createFailure,
  createFlow,
  getFlowTargets,
} from "./api";
import { Button } from "./components/ui/button";
import { Select } from "./components/ui/select";
import { WorkspaceDialogHeader } from "./WorkspaceDialogHeader";
import { FlowTaskInput } from "./FlowTaskInput";
import { AttemptAgentSelect } from "./AttemptAgentSelect";
import { taskContentFromText } from "./flowInput";
import { errorMessage, useAbortController } from "./hooks";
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
  onSubmitting,
  onCreated,
  onVerify,
}: {
  dialog: RefObject<HTMLDialogElement | null>;
  onSubmitting: (pending: boolean) => void;
  onCreated: (flow: CreatedFlow) => void;
  onVerify: () => void;
}) {
  const id = useId();
  const request = useAbortController();
  const submitting = useRef(false);
  const [targets, setTargets] = useState<FlowTarget[]>([]);
  const [selected, setSelected] = useState<FlowTarget | null>(lastRepository);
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
  const SubmitIcon = pending ? LoaderCircle : failure ? RefreshCw : Plus;
  const refreshLabel = readError ? "重试读取项目" : "重新读取项目";
  const options =
    selected &&
    !targets.some((target) => targetKey(target) === targetKey(selected))
      ? [selected, ...targets]
      : targets;

  const read = (reset = false) => {
    if (request.current) return;
    setLoading(true);
    setReadError(null);
    void request.run(
      (signal) => getFlowTargets(reset ? null : next, signal, reset),
      {
        supersede: false,
        onSuccess: (page) => {
          setTargets((prior) => {
            const merged = new Map(
              (reset ? [] : prior).map((target) => [targetKey(target), target]),
            );
            page.items.forEach((target) =>
              merged.set(targetKey(target), target),
            );
            return [...merged.values()];
          });
          setNext(page.next_cursor);
          setMore(page.has_more);
          setLoaded(true);
        },
        onError: (error) =>
          setReadError({
            message: errorMessage(error, "项目读取失败"),
            reset,
          }),
        onFinally: (_, __, controller) => {
          if (request.clear(controller)) setLoading(false);
        },
      },
    );
  };
  const close = () => {
    if (!submitting.current) dialog.current?.close();
  };
  const submit = async () => {
    if (submitting.current || uncertain || !selected || !content.ok) return;
    // The synchronous guard also covers repeated Enter/click events before React renders disabled controls.
    submitting.current = true;
    onSubmitting(true);
    setPending(true);
    setFailure(null);
    try {
      const flow = await createFlow(selected, content.task, files, agent);
      setBody("");
      setFiles([]);
      setAgent(undefined);
      dialog.current?.close();
      onCreated(flow);
    } catch (error) {
      setFailure(createFailure(error));
    } finally {
      onSubmitting(false);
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
          {!uncertain && (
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
              {loading ? (
                <LoaderCircle
                  aria-hidden="true"
                  className="motion-safe:animate-spin"
                />
              ) : (
                <RefreshCw aria-hidden="true" />
              )}
            </Button>
          )}
          {!uncertain && loaded && more && !readError && (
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
        {readError && !uncertain && (
          <p className="composer-error" role="alert">
            {readError.message}。点击上方刷新按钮重试。
          </p>
        )}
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
            {uncertain ? (
              <Button
                type="button"
                className="btn create-flow-submit"
                title="关闭并清空筛选、刷新看板核对"
                onClick={() => {
                  close();
                  onVerify();
                }}
              >
                <RefreshCw aria-hidden="true" />
                刷新核对
              </Button>
            ) : (
              <Button
                type="submit"
                className="btn create-flow-submit"
                title="Ctrl / ⌘ + Enter 新建 Flow"
                disabled={pending || !selected || !content.ok}
              >
                <SubmitIcon
                  aria-hidden="true"
                  className={pending ? "motion-safe:animate-spin" : undefined}
                />
                {pending ? "正在创建…" : failure ? "重试创建" : "创建 ⌘↵"}
              </Button>
            )}
          </FlowTaskInput>
        </div>
        {body && !content.ok && (
          <p id={`${id}-validation`} className="composer-error" role="alert">
            {content.error}
          </p>
        )}
        {failure && (
          <p className="composer-error" role="alert">
            {failure.message}
          </p>
        )}
      </form>
    </dialog>
  );
}
