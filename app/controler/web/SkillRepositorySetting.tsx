import { useId, useRef, useState } from "react";
import { ArrowDown, RefreshCw } from "lucide-react";
import { api, getFlowTargets, sendJson, settingPath } from "./api";
import { Button } from "./components/ui/button";
import { useAbortableEffect } from "./hooks";
import { SettingBody, SettingActions, SettingSelect } from "./SettingControls";
import type { FlowTarget } from "./types";

const path = settingPath("skill-repository");

/** Save this choice independently of the coding-model draft. */
export function SkillRepositorySetting({ refresh }: { refresh: number }) {
  const id = useId();
  const [saved, setSaved] = useState<string | null>();
  const [choice, setChoice] = useState("");
  const [targets, setTargets] = useState<FlowTarget[]>([]);
  const [pageRequest, setPageRequest] = useState<{
    refresh: number;
    cursor: string;
  }>();
  const cursor = pageRequest?.refresh === refresh ? pageRequest.cursor : null;
  const lastRefresh = useRef(refresh);
  const [next, setNext] = useState<string | null>(null);
  const [readError, setReadError] = useState("");
  const [message, setMessage] = useState("");
  const [saving, setSaving] = useState(false);
  const [reload, setReload] = useState(0);

  useAbortableEffect(
    (signal) => {
      setSaved(undefined);
      setMessage("");
      return api<string | null>(path, {}, signal)
        .then((repo) => {
          if (signal.aborted) return;
          setSaved(repo);
          setChoice(repo ?? "");
        })
        .catch(() => {
          if (!signal.aborted) setMessage("无法读取已保存的仓库，请刷新设置。");
        });
    },
    [refresh, reload],
  );

  useAbortableEffect(
    (signal) => {
      setNext(null);
      setReadError("");
      const force = refresh !== lastRefresh.current;
      lastRefresh.current = refresh;
      return getFlowTargets(cursor, signal, force)
        .then((page) => {
          if (signal.aborted) return;
          setTargets((prior) =>
            cursor ? [...prior, ...page.items] : page.items,
          );
          setNext(page.next_cursor);
        })
        .catch(() => {
          if (!signal.aborted)
            setReadError("项目列表读取失败，请刷新设置重试。");
        });
    },
    [cursor, refresh],
  );

  const save = async () => {
    if (saved === undefined || saving) return;
    const target = targets.find((item) => item.repo === choice);
    if (choice && !target) return;
    setSaving(true);
    setMessage("");
    try {
      const repo = await sendJson<string | null>(path, "PUT", {
        target: target ?? null,
        expected_repository: saved,
      });
      setSaved(repo);
      setChoice(repo ?? "");
      setMessage("Skill 仓库设置已保存。");
    } catch (error) {
      setSaved(undefined);
      setMessage(
        `未能确认保存结果，请重新读取：${error instanceof Error ? error.message : "请求失败"}`,
      );
    } finally {
      setSaving(false);
    }
  };

  const dirty = saved !== undefined && choice !== (saved ?? "");
  return (
    <form
      className="settings-form"
      data-dirty={dirty || undefined}
      onSubmit={(event) => {
        event.preventDefault();
        void save();
      }}
    >
      <SettingBody>
        <SettingSelect
          label="Skill 仓库"
          options={targets.map(({ repo }) => ({
            id: repo,
            displayName: repo,
          }))}
          id={id}
          value={choice}
          disabled={saved === undefined || saving}
          onChange={(event) => {
            setChoice(event.target.value);
            setMessage("");
          }}
        >
          <option value="">不指定</option>
        </SettingSelect>
      </SettingBody>
      <SettingActions
        feedback={
          <div className="settings-feedback" aria-live="polite">
            {readError && <p className="settings-error">{readError}</p>}
            {message ? <p>{message}</p> : dirty && <p>未保存修改</p>}
          </div>
        }
        submitLabel="保存仓库"
        disabled={!dirty || saving}
      >
        {next && (
          <Button
            type="button"
            className="btn"
            onClick={() => setPageRequest({ refresh, cursor: next })}
          >
            <ArrowDown />
            更多项目
          </Button>
        )}
        {saved === undefined && message && (
          <Button
            type="button"
            className="btn"
            onClick={() => {
              setMessage("");
              setReload(reload + 1);
            }}
          >
            <RefreshCw />
            重新读取仓库
          </Button>
        )}
      </SettingActions>
    </form>
  );
}
