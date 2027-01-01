import { useEffect, useLayoutEffect, useRef, useState } from "react";
import {
  Check,
  ChevronRight,
  Circle,
  CircleDot,
  SkipForward,
  X,
} from "lucide-react";
import { stepLabels, type Checklist } from "./taskSteps";

const icons = {
  pending: Circle,
  in_progress: CircleDot,
  done: Check,
  failed: X,
  skipped: SkipForward,
};

export function TaskProgress({ steps }: Pick<Checklist, "steps">) {
  const done = steps.filter((s) => s.status === "done").length;
  const complete = done === steps.length;
  const current = steps.reduce(
    (best, step, i) =>
      step.status === "in_progress" &&
      (best < 0 || (step.depth ?? 0) > (steps[best].depth ?? 0))
        ? i
        : best,
    -1,
  );
  function summary() {
    if (current >= 0) return steps[current].title;
    if (complete) return "全部完成";
    const failed = steps.filter((s) => s.status === "failed").length;
    if (failed) return `${failed} 项失败`;
    return steps.some((s) => s.status === "pending") ? "待开始" : "有跳过项";
  }
  const [open, setOpen] = useState(
    () => !complete && !window.matchMedia("(max-width: 760px)").matches,
  );
  const list = useRef<HTMLOListElement>(null);
  useEffect(() => {
    if (complete) setOpen(false);
  }, [complete]);
  useLayoutEffect(() => {
    const el = list.current;
    const row = el?.children[current];
    if (!el || !row) return;
    // Move only this list, never the conversation or the surrounding page.
    const box = el.getBoundingClientRect();
    const target = row.getBoundingClientRect();
    if (target.top < box.top || target.height > box.height)
      el.scrollTop += target.top - box.top;
    else if (target.bottom > box.bottom)
      el.scrollTop += target.bottom - box.bottom;
  }, [open, current, steps]);
  const label = open ? "" : summary();
  return (
    <section className="task-progress" aria-label="任务进度">
      <button
        type="button"
        className="activity-toggle"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
      >
        <ChevronRight aria-hidden="true" />
        任务进度
        <strong>
          {done}/{steps.length}
        </strong>
        {!open && <span title={label}>{label}</span>}
      </button>
      {open && (
        <ol ref={list}>
          {steps.map(({ title, status, depth = 0 }, i) => {
            const Icon = icons[status];
            return (
              <li
                key={i}
                data-status={status}
                aria-level={depth + 1}
                style={{ paddingInlineStart: `min(${depth * 16}px, 25%)` }}
              >
                <Icon aria-hidden="true" />
                <span>{stepLabels[status]}</span>
                <span>{title}</span>
              </li>
            );
          })}
        </ol>
      )}
    </section>
  );
}
