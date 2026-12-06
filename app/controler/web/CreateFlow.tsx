import { type RefObject, useEffect, useId, useRef, useState } from "react";
import { ArrowDown, Book, Plus, RefreshCw } from "lucide-react";
import { createFailure, createFlow, getFlowTargets } from "./api";
import { Button } from "./components/ui/button";
import { Select } from "./components/ui/select";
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
      const flow = await createFlow(selected, content.task, files, agent);
      setBody("");
      setFiles([]);
      setAgent(undefined);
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
      className="create-flow-dialog"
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
        <header className="create-flow-header">
          <h2 id={`${id}-heading`}>新建 Flow</h2>
          <span aria-hidden="true">/</span>
          <Select
            leadingIcon={Book}
            id={`${id}-project`}
            aria-label="Project（代码仓库）"
            required
            value={selected ? targetKey(selected) : ""}
            disabled={pending || uncertain}
            aria-describedby={`${id}-targets`}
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
            aria-label="重新读取项目"
            title="重新读取项目"
            disabled={loading || pending}
            onClick={() => void read(true)}
          >
            <RefreshCw aria-hidden="true" />
          </Button>
          <Button
            type="button"
            className="btn create-flow-close"
            aria-label={uncertain ? "安全关闭" : "取消"}
            title={uncertain ? "安全关闭" : "取消"}
            disabled={pending}
            onClick={close}
          >
            <kbd>Esc</kbd>
          </Button>
        </header>
        <p
          id={`${id}-targets`}
          className={
            loaded && targets.length && !loading && !more
              ? "sr-only"
              : "create-flow-hint"
          }
          role="status"
        >
          {loading
            ? "正在读取项目…"
            : !loaded
              ? "项目清单尚未读取完成。"
              : more
                ? targets.length
                  ? `已读取 ${targets.length} 个项目，仍有更多项目。`
                  : "尚未读取到可用项目，请继续读取后续页面。"
                : targets.length
                  ? `已读取全部 ${targets.length} 个项目。`
                  : "暂无可用项目。请检查 GitHub App 授权及仓库状态。"}
        </p>
        {selected &&
          loaded &&
          !loading &&
          !more &&
          !targets.some(
            (target) => targetKey(target) === targetKey(selected),
          ) && (
            <p className="create-flow-hint">
              保留了之前选择的项目，但当前清单中未找到；创建时将重新校验访问权限。
            </p>
          )}
        {readError && (
          <p className="create-flow-error" role="alert">
            项目读取失败：{readError.message}
            。可重试读取，或重新读取项目清单。
          </p>
        )}
        {(more || readError) && (
          <Button
            type="button"
            className="btn"
            aria-label={readError ? "重试读取项目" : "读取更多项目"}
            title={readError ? "重试读取项目" : "读取更多项目"}
            disabled={loading || pending}
            onClick={() => void read(readError?.reset ?? false)}
          >
            {readError ? (
              <RefreshCw aria-hidden="true" />
            ) : (
              <ArrowDown aria-hidden="true" />
            )}
            {readError && "重试读取项目"}
          </Button>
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
            <Button
              type="submit"
              className="btn create-flow-submit"
              title="Ctrl / ⌘ + Enter 新建 Flow"
              disabled={pending || uncertain || !selected || !content.ok}
            >
              <Plus aria-hidden="true" />
              {pending ? "正在创建…" : "创建 ⌘↵"}
            </Button>
          </FlowTaskInput>
        </div>
        {body && !content.ok && (
          <p id={`${id}-validation`} className="create-flow-error" role="alert">
            {content.error}
          </p>
        )}
        {failure && (
          <p className="create-flow-error" role="alert">
            {failure.message}
          </p>
        )}
        {pending && (
          <p className="create-flow-hint" role="status">
            正在提交，请勿关闭；关闭表单不能撤销创建。
          </p>
        )}

        {uncertain && (
          <Button
            type="button"
            className="btn create-flow-verify"
            onClick={() => {
              close();
              onVerify();
            }}
          >
            <RefreshCw aria-hidden="true" />
            关闭并清空筛选、刷新看板核对
          </Button>
        )}
      </form>
    </dialog>
  );
}
