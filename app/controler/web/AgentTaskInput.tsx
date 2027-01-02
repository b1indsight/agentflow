import {
  type ReactNode,
  type Ref,
  useImperativeHandle,
  useId,
  useRef,
  useState,
} from "react";
import { Check, LoaderCircle, RefreshCw, Send } from "lucide-react";
import { FlowTaskInput } from "./FlowTaskInput";
import { errorMessage, useMountedRef } from "./hooks";

const composerCopy = {
  active: {
    label: "补充要求",
    placeholder: "补充要求、回答问题，或告诉 Agent 下一步做什么…",
  },
  finalizing: {
    label: "本次执行消息",
    placeholder: "本次执行正在归档",
  },
  archived: {
    label: "本次执行消息",
    placeholder: "本次执行已归档",
  },
};

const draftLimit = 16000;

export type AgentTaskDraft = {
  appendQuote: (quote: string) => string | undefined;
};

/** Append an Agent task; task editing is shared with Flow creation. */
export function AgentTaskInput({
  ref,
  onSubmit,
  mode,
  busy,
  hidden,
  children,
  formatNotes,
}: {
  ref?: Ref<AgentTaskDraft>;
  formatNotes?: (extra: string) => string;
  children?: ReactNode;
  onSubmit: (
    instruction: string,
    requestId: string,
    files: File[],
  ) => Promise<void>;
  mode: keyof typeof composerCopy;
  busy: boolean;
  hidden: boolean;
}) {
  const id = useId();
  const [instruction, setInstruction] = useState("");
  const [files, setFiles] = useState<File[]>([]);
  const [status, setStatus] = useState<"idle" | "pending" | "sent" | "error">(
    "idle",
  );
  const [error, setError] = useState("");
  function edit(value: string) {
    setInstruction(value);
    setError("");
    setStatus("idle");
  }
  // Only quotes cross the panel boundary. Typing stays local to the composer.
  useImperativeHandle(ref, () => ({
    appendQuote(quote: string) {
      const next = instruction ? instruction + "\n\n" + quote : quote;
      if (next.length > draftLimit)
        return `引用后超出输入框的 ${draftLimit} 字符上限，请缩短选区或草稿。`;
      edit(next);
    },
  }));
  const { label, placeholder } = formatNotes
    ? {
        label: "批注补充说明",
        placeholder: "补充说明，例如只回答问题，暂不修改代码…",
      }
    : composerCopy[mode];
  const text = formatNotes
    ? formatNotes(instruction.trim())
    : instruction.trim();
  const over = text.length - draftLimit;
  const canSend = over <= 0 && (!!text || files.length > 0);
  const disabled = busy || status === "pending" || mode !== "active";
  const icon = {
    idle: Send,
    pending: LoaderCircle,
    sent: Check,
    error: RefreshCw,
  };
  const Icon = icon[status];
  const feedback = {
    idle: formatNotes ? "提交批注" : "发送",
    pending: "正在发送…",
    sent: "消息已记录",
    error: formatNotes ? "重试提交" : "重试发送",
  }[status];
  const request = useRef<{ instruction: string; id: string } | null>(null);
  const writing = useRef(false);
  const mounted = useMountedRef();
  const send = async () => {
    if (writing.current || disabled || !canSend) return;
    writing.current = true;
    setStatus("pending");
    setError("");
    try {
      // Reuse the identity after a lost response, even if the user switches tabs.
      if (request.current?.instruction !== text)
        request.current = { instruction: text, id: crypto.randomUUID() };
      await onSubmit(text, request.current.id, files);
      if (mounted.current) {
        setInstruction("");
        setFiles([]);
        request.current = null;
        setStatus("sent");
      }
    } catch (error) {
      if (mounted.current) {
        setStatus("error");
        setError(errorMessage(error, "发送失败，请刷新核对。"));
      }
    } finally {
      writing.current = false;
    }
  };
  return (
    <form
      hidden={hidden}
      className="flow-input composer-panel"
      aria-label={formatNotes ? "提交文件批注" : "与 Agent 交流"}
      onSubmit={(event) => {
        event.preventDefault();
        void send();
      }}
    >
      <FlowTaskInput
        files={files}
        onFilesChange={(next) => {
          setFiles(next);
          request.current = null;
          setStatus("idle");
          setError("");
        }}
        aria-label={label}
        aria-describedby={`${id}-hint`}
        placeholder={placeholder}
        conversation
        rows={2}
        maxLength={draftLimit}
        value={instruction}
        disabled={disabled}
        onValueChange={edit}
        onSubmitShortcut={() => void send()}
      >
        {children}
        <small id={`${id}-hint`}>
          Ctrl / ⌘ + Enter {status === "error" ? "重试" : "发送"}
        </small>
        <button
          type="submit"
          className="btn"
          aria-label={feedback}
          title={error ? `${feedback} · ${error}` : feedback}
          data-state={status}
          disabled={disabled || !canSend}
        >
          <Icon
            aria-hidden="true"
            className={
              status === "pending" ? "motion-safe:animate-spin" : undefined
            }
          />
        </button>
      </FlowTaskInput>
      {over > 0 && (
        <span role="alert" className="composer-error">
          打包后超过 {draftLimit} 字符上限，请缩短 {over} 个字符后再提交。
        </span>
      )}
      <span className={error ? "composer-error" : "sr-only"} role="status">
        {status === "idle" ? "" : error || feedback}
      </span>
    </form>
  );
}
