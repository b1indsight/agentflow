import { ArchiveTree } from "./ArchiveTree";
import {
  Activity,
  Component,
  createRef,
  lazy,
  Suspense,
  type CSSProperties,
  type ReactNode,
  useCallback,
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";
import {
  ArrowDown,
  ArrowDownToLine,
  ArrowLeft,
  Search,
  Inbox,
  LoaderCircle,
  Menu,
  PanelLeftClose,
  PanelLeftOpen,
  Plus,
  RefreshCw,
  Settings,
} from "lucide-react";
import {
  appendAgentTask,
  archiveFlow,
  flowSummary,
  getFlow,
  getFlows,
  getJobs,
  getRepos,
  resumeFlow,
  retryFlow,
  retryFailureMessage,
  roundFailureMessage,
  subscribeFlowEvents,
} from "./api";
import {
  ActivityMarkdown,
  ActivitySummary,
  ActivityView,
  buildConversationRows,
  conversationProvenanceRange,
  conversationRecordKey,
  conversationRowKey,
  inputImageMarkdown,
  OpenWorkerFile,
  sameActivityGroup,
} from "./activity";
import { ConversationSources, SourceList } from "./ConversationSources";
import { useAbortableEffect, useAbortController, useMountedRef } from "./hooks";
import { CreateFlow } from "./CreateFlow";
import { AttemptAgentSelect } from "./AttemptAgentSelect";
import { agentLabels, type CodingAgent } from "./types";
import { AgentUsage, UsageSnapshotContext, emptyUsage } from "./AgentUsage";
import { NotesPanel } from "./NotesPanel";
import type { FileNote } from "./FileAnnotations";
import { AgentTaskInput, type AgentTaskDraft } from "./AgentTaskInput";
import { TaskProgress } from "./TaskProgress";
import { PaneLayout, minPaneWidth } from "./PaneDivider";
import { FileTab, FileTabRow } from "./FileTab";
import Artifact from "./Artifact";
import { FileViewerBoundary } from "./FileViewerBoundary";
import type { WorkerFile } from "./files";
import { InferenceNotices } from "./InferenceNotices";
import {
  actionLabel,
  archiveReasonLabels,
  finishLabel,
  flowLabel,
  phases,
} from "./phases";
import { SearchBox } from "./SearchBox";
import { matchesSearch, parseSearch } from "./search";
import { SettingsPage } from "./SettingsPage";
import { WorkspaceDiff } from "./WorkspaceDiff";
import { Button } from "./components/ui/button";
import { Tabs, TabsList, TabsTrigger, TabsContent } from "./components/ui/tabs";
import {
  type ActivityRefresh,
  CONVERSATION_CACHE_FLOWS,
  ConversationJobFinished,
  useConversation,
  useConversationCached,
} from "./useConversation";
import type {
  UsageSnapshot,
  FlowDetail,
  FlowStatus,
  FlowSummary,
  JobSummary,
  Phase,
} from "./types";
import { SavedDetails, WindowList } from "./windowing";
import { useMobileRail } from "./focus";

const diffTab = { id: "workspace-diff", name: "分支差异" };
const WorkspaceDiffViewer = lazy(() => import("./WorkspaceDiffViewer"));
const FileViewer = lazy(() => import("./FileViewer"));

const recordedAgent = (agent: CodingAgent | null) =>
  agent ? agentLabels[agent] : "未记录";

// Date.parse alone loses ordering between two commits in the same millisecond.
function timestamp(value: string) {
  const fraction = value.match(/\.(\d+)/)?.[1] ?? "";
  return Date.parse(value) * 1000 + Number(fraction.padEnd(6, "0").slice(3, 6));
}

function supersedes(status: FlowStatus, old?: FlowStatus) {
  if (!old) return true;
  if (status.current_attempt_id !== old.current_attempt_id)
    return status.current_attempt_id > old.current_attempt_id;
  // An archived attempt cannot reopen. Only resume can create a later attempt.
  if ((status.lifecycle === "archived") !== (old.lifecycle === "archived"))
    return status.lifecycle === "archived";
  return timestamp(status.updated_at) >= timestamp(old.updated_at);
}

function applyStatus(row: FlowSummary, status?: FlowStatus): FlowSummary {
  if (!status || !supersedes(status, row)) return row;
  const { lifecycle } = status;
  return {
    ...row,
    ...status,
    ...(status.current_attempt_id !== row.current_attempt_id ||
    lifecycle !== "review"
      ? { finish_reason: null, finish_preview: null }
      : {}),
    phase: lifecycle === "finalizing" ? "running" : lifecycle,
  };
}

type Column = {
  extraPages: number;
  items: (FlowSummary & { paginated?: boolean })[];
  next: string | null;
  busy: boolean;
  error: string;
};
function blank(error = ""): Record<Phase, Column> {
  const column = (): Column => ({
    extraPages: 0,
    items: [],
    next: null,
    busy: !error,
    error,
  });
  return {
    queued: column(),
    running: column(),
    review: column(),
    blocked: column(),
    archived: column(),
  };
}
const statusDie = (
  <span className="status-die" aria-hidden="true">
    {[
      "rotateY(0deg)",
      "rotateY(90deg)",
      "rotateY(180deg)",
      "rotateY(270deg)",
      "rotateX(90deg)",
      "rotateX(-90deg)",
    ].map((rotation) => (
      <span
        key={rotation}
        style={{ transform: `${rotation} translateZ(var(--die-depth))` }}
      />
    ))}
  </span>
);

const phaseLabels = Object.fromEntries(phases);
const sidebarGroups = [
  {
    key: "inbox",
    label: "Inbox",
    members: ["blocked", "review", "running", "queued"],
  },
  { key: "archived", label: phaseLabels.archived, members: ["archived"] },
] as const;
const flowTabs = [
  { value: "overview", label: "概览" },
  { value: "conversation", label: "会话" },
  { value: "notes", label: "批注" },
  { value: "jobs", label: "执行记录" },
] as const;
type Tab = (typeof flowTabs)[number]["value"] | `file-${string}`;
// Column zero uses the Flow URL for selection; side columns select independently.
type FilePane = { files: WorkerFile[]; active: string | null };
const positions = new Map<string, number>();
const route = () => {
  const m = location.hash.match(/^#flow\/(\d+)(?:\/([^/]+))?$/);
  const base = flowTabs.find(
    ({ value }) => value === (m?.[2] ?? "conversation"),
  );
  const fileId = m?.[2]?.match(
    /^file-((?:artifact-)?[0-9a-f]{32}|workspace-diff)$/,
  )?.[1];
  const tab: Tab = fileId ? `file-${fileId}` : (base?.value ?? "conversation");
  return {
    settings: location.hash === "#settings",
    id: m && (base || fileId) ? Number(m[1]) : null,
    tab,
  };
};
function openFlow(id: number) {
  location.hash = `flow/${id}/conversation`;
}
const name = (f: FlowSummary) => f.title ?? `Flow #${f.id}`;
const ref = (f: FlowSummary) =>
  f.pr_number
    ? `PR #${f.pr_number}`
    : f.issue_number !== null
      ? `Issue #${f.issue_number}`
      : `Flow #${f.id}`;

function RetryButton({
  error,
  onClick,
}: {
  error: string;
  onClick: () => void;
}) {
  return (
    <button className="btn" onClick={onClick}>
      <RefreshCw aria-hidden="true" />
      <span>读取失败：{error}（重试）</span>
    </button>
  );
}

function Board({
  columns,
  counts,
  load,
  go,
  mobile,
  onMobile,
}: {
  columns: ReturnType<typeof blank>;
  counts: Record<Phase, number>;
  load: (p?: Phase) => void;
  go: (id: number) => void;
  mobile: Phase;
  onMobile: (phase: Phase) => void;
}) {
  const host = useRef<HTMLElement>(null);
  useLayoutEffect(() => {
    const frame = requestAnimationFrame(() => {
      host.current
        ?.querySelector<HTMLElement>(
          `[data-flow="${positions.get("card-focus")}"]`,
        )
        ?.focus({ preventScroll: true });
    });
    return () => cancelAnimationFrame(frame);
  }, []);
  return (
    <main ref={host} className="board-page" aria-label="工作看板">
      <div className="mobile-stages">
        {phases.map(([p, l]) => (
          <button
            key={p}
            className={`phase-${p}${mobile === p ? " active" : ""}`}
            onClick={() => onMobile(p)}
          >
            <i className="dot" />
            {l}
            <span>{counts[p]}</span>
          </button>
        ))}
      </div>
      <section className="kanban" aria-label="Flow 看板">
        {phases.map(([phase, label]) => {
          const c = columns[phase];
          return (
            <section
              className={`column phase-${phase}${mobile === phase ? " mobile-selected" : ""}`}
              key={phase}
            >
              <div className="col-header">
                <i className="dot" />
                {label}
                <span className="count">{counts[phase]}</span>
              </div>
              <div
                className="column-scroll"
                data-scroll-root
                data-phase={phase}
                onScroll={(e) => {
                  const x = e.currentTarget;
                  if (
                    c.next &&
                    !c.error &&
                    x.scrollTop + x.clientHeight >= x.scrollHeight - 120
                  )
                    load(phase);
                }}
              >
                <WindowList
                  count={c.items.length}
                  label={`看板-${phase}`}
                  itemKey={(i) => c.items[i].id}
                  estimate={250}
                  reading={{ key: `board:${phase}`, resolve: () => null }}
                >
                  {(i) => {
                    const f = c.items[i];
                    return (
                      <button
                        className={`card phase-${f.phase}`}
                        data-flow={f.id}
                        onClick={() => {
                          positions.set("card-focus", f.id);
                          go(f.id);
                        }}
                      >
                        <div className="card-title">
                          <span
                            className="dot card-status"
                            role="img"
                            aria-label={flowLabel(f)}
                            title={flowLabel(f)}
                          />
                          <h2>
                            {f.scheduling_blocked && (
                              <span className="text-destructive">
                                循环等待 ·{" "}
                              </span>
                            )}
                            {finishLabel(f) && (
                              <span className="finish-label">
                                {finishLabel(f)} ·{" "}
                              </span>
                            )}
                            {name(f)}
                          </h2>
                        </div>
                        <div className="card-meta">
                          <span className="repo-label" title={f.repo}>
                            {f.repo}
                          </span>
                          <span className="card-ref">{ref(f)}</span>
                        </div>
                      </button>
                    );
                  }}
                </WindowList>
                {c.error && (
                  <RetryButton
                    error={c.error}
                    onClick={() => load(c.next ? phase : undefined)}
                  />
                )}
                {c.busy && <p>正在加载…</p>}
                {!c.busy && !c.error && c.next && (
                  <button
                    className="btn"
                    aria-label={`更多${label}任务`}
                    title={`更多${label}任务`}
                    onClick={() => load(phase)}
                  >
                    <ArrowDown aria-hidden="true" />
                  </button>
                )}
                {!c.items.length && !c.busy && !c.next && !c.error && (
                  <div className="empty-col">暂无任务</div>
                )}
              </div>
            </section>
          );
        })}
      </section>
    </main>
  );
}

function ResizableRail({
  rail,
  nav,
  collapsed,
  children,
}: {
  rail: React.RefObject<HTMLElement | null>;
  nav: boolean;
  collapsed: boolean;
  children: ReactNode;
}) {
  const [railWidth, setRailWidth] = useState(() => positions.get("rail-width"));
  const [compact, setCompact] = useState(
    () => matchMedia("(max-width: 1100px)").matches,
  );
  useEffect(() => {
    const query = matchMedia("(max-width: 1100px)");
    const update = () => setCompact(query.matches);
    query.addEventListener("change", update);
    return () => query.removeEventListener("change", update);
  }, []);
  const width = railWidth ?? (compact ? 225 : 262);
  const minWidth = 225;
  const maxWidth = 400;
  const drag = useRef<{ pointerId: number; offset: number } | null>(null);
  function resizeRail(value: number) {
    const next = Math.min(maxWidth, Math.max(minWidth, Math.round(value)));
    positions.set("rail-width", next);
    setRailWidth(next);
  }
  useEffect(() => {
    if (collapsed) drag.current = null;
  }, [collapsed]);
  return (
    <aside
      ref={rail}
      id="flow-navigation"
      style={
        railWidth === undefined
          ? undefined
          : ({ "--rail-width": `${railWidth}px` } as CSSProperties)
      }
      className="rail"
      aria-label="Flow 导航"
      role={nav ? "dialog" : undefined}
      aria-modal={nav || undefined}
    >
      {children}
      {!collapsed && (
        <div
          className="rail-divider"
          role="separator"
          tabIndex={0}
          aria-label="调整侧栏宽度"
          aria-controls="flow-navigation"
          aria-orientation="vertical"
          aria-valuemin={minWidth}
          aria-valuemax={maxWidth}
          aria-valuenow={width}
          aria-valuetext={`${width} 像素`}
          onPointerDown={(event) => {
            if (!event.isPrimary || event.button !== 0 || drag.current) return;
            drag.current = {
              pointerId: event.pointerId,
              offset: event.clientX - width,
            };
            event.currentTarget.setPointerCapture(event.pointerId);
          }}
          onPointerMove={(event) => {
            if (drag.current?.pointerId === event.pointerId)
              resizeRail(event.clientX - drag.current.offset);
          }}
          onLostPointerCapture={(event) => {
            if (drag.current?.pointerId === event.pointerId)
              drag.current = null;
          }}
          onKeyDown={(event) => {
            if (
              event.altKey ||
              event.ctrlKey ||
              event.metaKey ||
              event.shiftKey ||
              (event.key !== "ArrowLeft" && event.key !== "ArrowRight")
            )
              return;
            event.preventDefault();
            resizeRail(width + (event.key === "ArrowLeft" ? -16 : 16));
          }}
        />
      )}
    </aside>
  );
}

// Keep the file-link context stable without retaining a detached panel's tab handlers.
function conversationTarget() {
  const target = {
    host: document.createElement("div"),
    handler: null as ((file: WorkerFile) => void) | null,
    open: (file: WorkerFile) => target.handler?.(file),
  };
  return target;
}

type ConversationSlot = {
  id: number;
  target: ReturnType<typeof conversationTarget>;
  content: ReactNode;
};

function ConversationPortal({
  slot,
  visible,
}: {
  slot: ConversationSlot;
  visible: boolean;
}) {
  const cached = useConversationCached(slot.id);
  // An oversized snapshot is usable only while it is on screen.
  if (!visible && !cached) return null;
  return (
    <Activity mode={visible ? "visible" : "hidden"}>
      {createPortal(slot.content, slot.target.host)}
    </Activity>
  );
}

/** Keep a stable portal target per Flow while the surrounding detail panel remounts. */
function useConversationSlots(id: number, tab: Tab) {
  const [slots, setSlots] = useState<ConversationSlot[]>([]);
  const [active, setActive] = useState<ConversationSlot | null>(null);
  useLayoutEffect(() => {
    // Switching tabs still discards temporary disclosures and folds tool groups.
    if (tab !== "conversation")
      setSlots((previous) => previous.filter((slot) => slot.id !== id));
  }, [id, tab]);
  const show = useCallback((slot: ConversationSlot) => {
    setSlots((previous) =>
      [...previous.filter((other) => other.id !== slot.id), slot].slice(
        -CONVERSATION_CACHE_FLOWS,
      ),
    );
    setActive(slot);
    return () => setActive(null);
  }, []);
  return { slots, active, show };
}

/** Preserve the order of loaded rows within each phase across ID-sorted snapshots. */
function useSidebarColumns(columns: Record<Phase, Column>) {
  const [previous, setPrevious] = useState({
    source: columns,
    ordered: columns,
  });
  if (previous.source === columns) return previous.ordered;

  const ordered = { ...columns };
  for (const [phase] of phases) {
    const column = columns[phase];
    const arrivals = new Map(column.items.map((item) => [item.id, item]));
    const items: Column["items"] = [];
    for (const { id } of previous.ordered[phase].items) {
      const current = arrivals.get(id);
      if (current) {
        items.push(current);
        arrivals.delete(id);
      }
    }
    ordered[phase] = { ...column, items: [...items, ...arrivals.values()] };
  }
  setPrevious({ source: columns, ordered });
  return ordered;
}

function Detail({
  actions,
  id,
  summary,
  status,
  tab,
  columns: sourceColumns,
  counts,
  load,
  refresh,
  detailRevision,
  onChanged,
  onBack,
}: {
  actions: ReactNode;
  id: number;
  summary?: FlowSummary;
  status?: FlowStatus;
  tab: Tab;
  columns: Record<Phase, Column>;
  counts: Record<Phase, number>;
  load: (p?: Phase) => void;
  refresh: number;
  detailRevision: number;
  onChanged: (flow: FlowDetail) => void;
  onBack: () => void;
}) {
  const { slots, active, show } = useConversationSlots(id, tab);
  const columns = useSidebarColumns(sourceColumns);
  const [collapsed, setCollapsed] = useState(
    () => positions.get("collapsed") === 1,
  );
  const { nav, openNav, closeNav, rail } = useMobileRail();
  useEffect(() => closeNav(), [id, refresh, closeNav]);
  return (
    <div
      className={`detail-shell${collapsed ? " rail-collapsed" : ""}${nav ? " nav-open" : ""}`}
    >
      <ResizableRail rail={rail} nav={nav} collapsed={collapsed}>
        <div className="rail-head">
          <button
            className="btn ghost back"
            aria-label="返回看板"
            title="返回看板"
            onClick={onBack}
          >
            <ArrowLeft aria-hidden="true" />
          </button>
          {actions}
          <button
            className="btn rail-toggle"
            aria-label={collapsed ? "展开任务侧栏" : "折叠任务侧栏"}
            title={collapsed ? "展开任务侧栏" : "折叠任务侧栏"}
            onClick={() =>
              setCollapsed((x) => {
                positions.set("collapsed", x ? 0 : 1);
                return !x;
              })
            }
          >
            {collapsed ? <PanelLeftOpen /> : <PanelLeftClose />}
          </button>
        </div>
        <SidebarList columns={columns}>
          {sidebarGroups.map(({ key, label, members }) => {
            const group = members.flatMap((p) => columns[p].items);
            const inbox = key === "inbox";
            const count = members.reduce((total, p) => total + counts[p], 0);
            return (
              <SavedDetails
                open={key !== "archived"}
                data-empty={count === 0 || undefined}
                key={key}
                stateKey={`rail-group-${key}`}
                className={`rail-group${inbox ? " rail-inbox" : ` phase-${key}`}`}
              >
                <summary>
                  {inbox && <Inbox aria-hidden="true" />}
                  {label}
                  <span className="count">{count}</span>
                </summary>
                <WindowList
                  count={group.length}
                  label={`侧栏-${key}`}
                  itemKey={(i) => group[i].id}
                  estimate={78}
                >
                  {(i) => (
                    <button
                      data-slide-id={group[i].id}
                      title={flowLabel(group[i])}
                      className={`flow-tab phase-${group[i].phase}${group[i].id === id ? " active" : ""}`}
                      aria-current={group[i].id === id ? "page" : undefined}
                      onClick={() => {
                        closeNav();
                        location.hash = `flow/${group[i].id}/${tab}`;
                      }}
                    >
                      {statusDie}
                      <span className="name">
                        <span className="flow-tab-title" title={name(group[i])}>
                          {group[i].scheduling_blocked && "循环等待 · "}
                          {name(group[i])}
                        </span>
                        {inbox && finishLabel(group[i]) && (
                          <span
                            className="finish-line"
                            title={group[i].finish_preview ?? undefined}
                          >
                            <span className="finish-label">
                              {finishLabel(group[i])}
                            </span>
                            {group[i].finish_preview &&
                              ` · ${group[i].finish_preview}`}
                          </span>
                        )}
                        {inbox && (
                          <span className="meta">
                            {group[i].repo} · {ref(group[i])}
                          </span>
                        )}
                      </span>
                    </button>
                  )}
                </WindowList>
                {inbox &&
                  !group.length &&
                  members.every(
                    (p) =>
                      !columns[p].busy && !columns[p].error && !columns[p].next,
                  ) && <p className="inbox-note">当前筛选下暂无未归档任务</p>}
                {members.map((p) => {
                  const phaseLabel = phaseLabels[p];
                  const c = columns[p];
                  const label = c.error
                    ? `重试读取${phaseLabel}任务`
                    : `更多${phaseLabel}任务`;
                  return (
                    <div key={p}>
                      {c.busy && (
                        <p className="inbox-note" role="status">
                          正在加载{phaseLabel}任务…
                        </p>
                      )}
                      {c.error && (
                        <p className="inbox-note" role="alert">
                          {phaseLabel}读取失败：{c.error}
                        </p>
                      )}
                      {(c.next || c.error) && (
                        <button
                          className="btn"
                          aria-label={label}
                          title={label}
                          disabled={c.busy}
                          onClick={() => load(c.next ? p : undefined)}
                        >
                          {c.error ? (
                            <RefreshCw aria-hidden="true" />
                          ) : (
                            <ArrowDown aria-hidden="true" />
                          )}
                        </button>
                      )}
                    </div>
                  );
                })}
              </SavedDetails>
            );
          })}
        </SidebarList>
      </ResizableRail>
      <button
        className="mobile-shade"
        aria-label="关闭任务导航"
        onClick={() => closeNav()}
      />
      <DetailPanel
        resident={slots.find((slot) => slot.id === id)?.target}
        showConversation={show}
        key={id}
        id={id}
        summary={summary}
        status={status}
        tab={tab}
        refresh={refresh}
        detailRevision={detailRevision}
        onChanged={onChanged}
        onBack={onBack}
        nav={nav}
        onNav={openNav}
      />
      {slots.map((slot) => (
        <ConversationPortal
          key={slot.id}
          slot={slot}
          visible={slot.id === id && slot === active && tab === "conversation"}
        />
      ))}
    </div>
  );
}

type SidebarListProps = {
  columns: Record<Phase, Column>;
  children: ReactNode;
};

// Flow IDs survive moves within Inbox and across lists. Controls keep their DOM identity.
type VisibleRows = Map<
  number | HTMLElement,
  { row: HTMLElement; center: number }
>;

/** Read both layouts around the React commit, before the browser paints the new group. */
class SidebarList extends Component<SidebarListProps, {}, VisibleRows | null> {
  private root = createRef<HTMLElement>();

  private visibleRows(): VisibleRows {
    const rows: VisibleRows = new Map();
    const root = this.root.current!;
    const viewport = root.getBoundingClientRect();
    if (!viewport.height) return rows;
    for (const row of root.querySelectorAll<HTMLElement>(
      ".rail-group > summary, .rail-group[open] :is(button, .inbox-note)",
    )) {
      const rect = row.getBoundingClientRect();
      if (
        !rect.height ||
        rect.top < viewport.top ||
        rect.bottom > viewport.bottom
      )
        continue;
      // Empty group headings have less padding, so align their text by center.
      rows.set(row.dataset.slideId ? Number(row.dataset.slideId) : row, {
        row,
        center: rect.top + rect.height / 2,
      });
    }
    return rows;
  }

  getSnapshotBeforeUpdate(previous: SidebarListProps) {
    if (
      previous.columns === this.props.columns ||
      matchMedia("(prefers-reduced-motion: reduce)").matches
    )
      return null;
    return this.visibleRows();
  }

  componentDidUpdate(
    previous: SidebarListProps,
    _state: {},
    before?: VisibleRows | null,
  ) {
    if (!before?.size) return;
    // A keyed Inbox row survives a phase change. Track the Flow even when
    // its destination is collapsed or outside the rendered window.
    const previousPhase = new Map<number, Phase>();
    for (const [phase] of phases) {
      for (const item of previous.columns[phase].items)
        previousPhase.set(item.id, phase);
    }
    const changed = new Set<number>();
    for (const [phase] of phases) {
      for (const item of this.props.columns[phase].items) {
        const from = previousPhase.get(item.id);
        if (from && from !== phase) changed.add(item.id);
      }
    }
    if (!changed.size) return;

    const timing = {
      duration: 320,
      easing: "ease-in-out",
      id: "sidebar-slide",
    };
    // On a rapid reversal, start at the painted positions but target the new layout.
    for (const animation of this.root.current!.getAnimations({
      subtree: true,
    })) {
      if (animation.id === timing.id) animation.cancel();
    }
    for (const [id, { row, center }] of this.visibleRows()) {
      const from = before.get(id);
      const moving = typeof id === "number" && changed.has(id);
      if (!from) {
        // A previously clipped Inbox row is not a new arrival.
        if (
          row.closest(".rail-inbox") &&
          (row.classList.contains("inbox-note") ||
            (moving && previousPhase.get(id) === "archived"))
        )
          row.animate(
            { opacity: [0, 0, 1] },
            { ...timing, id: "sidebar-fade" },
          );
        continue;
      }
      const offset = from.center - center;
      if (!offset) continue;
      row.animate(
        {
          transform: [`translateY(${offset}px)`, "translateY(0)"],
          zIndex: moving ? [1, 1] : "auto",
        },
        timing,
      );
    }
  }

  render() {
    return (
      <nav ref={this.root} className="rail-scroll" data-scroll-root>
        {this.props.children}
      </nav>
    );
  }
}

function DetailPanel({
  resident,
  showConversation,
  id,
  summary,
  status,
  tab,
  refresh,
  detailRevision,
  onChanged,
  onBack,
  nav,
  onNav,
}: {
  id: number;
  summary?: FlowSummary;
  status?: FlowStatus;
  tab: Tab;
  refresh: number;
  detailRevision: number;
  onChanged: (flow: FlowDetail) => void;
  onBack: () => void;
  nav: boolean;
  resident?: ConversationSlot["target"];
  showConversation: ReturnType<typeof useConversationSlots>["show"];
  onNav: (trigger: HTMLButtonElement) => void;
}) {
  const [freshFlow, setFlow] = useState<FlowDetail | null>(null),
    [syncError, setSyncError] = useState(""),
    [projectionError, setProjectionError] = useState("");
  const error = syncError ? `来源同步失败：${syncError}` : projectionError;
  // A previously visited conversation can mount while its mutable detail revalidates.
  const flow = freshFlow ?? (tab === "conversation" ? summary : null);
  const showDetail = !!flow;
  const [pending, setPending] = useState<
    "archive" | "resume" | "retry" | "agent-task" | null
  >(null);
  const reviewedPatches = useRef(new Map<string, string>());
  const draft = useRef<AgentTaskDraft>(null);
  const [acceptedInputs, setAcceptedInputs] = useState(0);
  const [reopenChoice, setReopenChoice] = useState<{
    attempt: number;
    agent?: CodingAgent;
  }>();
  const reopenAgent =
    reopenChoice && reopenChoice.attempt === flow?.current_attempt_id
      ? reopenChoice.agent
      : undefined;
  const lastActivityRefresh = useRef({
    toolbar: refresh,
    inputs: acceptedInputs,
  });
  const writing = useRef(false);
  const [writeError, setWriteError] = useState("");
  const [writeNotice, setWriteNotice] = useState("");
  const mounted = useMountedRef();
  const acceptedDetail = useRef<FlowDetail | null>(null);
  const [liveCounts, setLiveCounts] =
    useState<FlowDetail["workspace_diff"]>(null);
  const [diffRead, setDiffRead] = useState(0);
  const [reviewEntry, setReviewEntry] = useState(0);
  const acceptDetail = (value: FlowDetail) => {
    const prior = acceptedDetail.current;
    if (
      prior &&
      (value.current_attempt_id < prior.current_attempt_id ||
        value.state_version < prior.state_version)
    )
      return;
    acceptedDetail.current = value;
    if (mounted.current) {
      setFlow(value);
      // Detail notifications may coalesce a whole revision between two review snapshots.
      if (
        prior &&
        value.phase === "review" &&
        (prior.phase !== "review" ||
          value.current_attempt_id !== prior.current_attempt_id ||
          value.revision_cycles > prior.revision_cycles)
      )
        setReviewEntry((n) => n + 1);
      if (
        value.state_version !== freshFlow?.state_version ||
        value.workspace_diff?.added !== freshFlow?.workspace_diff?.added ||
        value.workspace_diff?.deleted !== freshFlow?.workspace_diff?.deleted ||
        value.workspace_diff?.modified !== freshFlow?.workspace_diff?.modified
      )
        setLiveCounts(null);
    }
    onChanged(value);
  };
  const sendTask = async (
    instruction: string,
    requestId: string,
    files: File[] = [],
  ) => {
    if (writing.current) throw new Error("正在提交其他操作，请稍候。");
    writing.current = true;
    setPending("agent-task");
    try {
      const value = await appendAgentTask(id, instruction, requestId, files);
      acceptDetail(value);
      if (mounted.current) setAcceptedInputs((count) => count + 1);
    } finally {
      writing.current = false;
      if (mounted.current) setPending(null);
    }
  };
  const submit = async (
    ...[action, scope]: ["archive", string?] | ["resume" | "retry"]
  ) => {
    // Fence all writes synchronously, before React renders disabled buttons.
    if (writing.current || !flow || flow.history_only) return;
    writing.current = true;
    setPending(action);
    setWriteError("");
    setWriteNotice("");
    try {
      // Let the write finish after navigation so the board can refresh its committed outcome.
      if (action === "archive" && scope !== undefined)
        return await archiveFlow(id, flow.current_attempt_id, scope);
      const value = await (action === "retry"
        ? retryFlow(id)
        : action === "resume"
          ? resumeFlow(id, flow.current_attempt_id, reopenAgent)
          : archiveFlow(id, flow.current_attempt_id));
      acceptDetail(value);
      if (mounted.current) {
        setWriteNotice(
          action === "retry"
            ? "重试请求已受理，请查看当前动作及执行记录。"
            : action === "resume"
              ? "重新开工请求已受理；历史记录已保留，后续将使用新 PR。"
              : "归档请求已受理；停止确认、结果对账及收尾完成后才会归档。",
        );
      }
    } catch (error) {
      if (scope !== undefined) throw error;
      if (mounted.current) {
        setWriteError(
          action === "retry"
            ? retryFailureMessage(error)
            : roundFailureMessage(action, error),
        );
      }
    } finally {
      writing.current = false;
      if (mounted.current) setPending(null);
    }
  };

  const [panes, setPanes] = useState<FilePane[]>([{ files: [], active: null }]);
  const [notes, setNotes] = useState<FileNote[]>([]);
  const [focusNote, setFocusNote] = useState<FileNote>();
  const [jump, setJump] = useState<FileNote>();
  const hasNotes = notes.length > 0 && !flow?.history_only;
  const canAnnotate =
    freshFlow &&
    !freshFlow.history_only &&
    freshFlow.lifecycle !== "archived" &&
    freshFlow.lifecycle !== "finalizing" &&
    !freshFlow.archive_reason;
  const visiblePanes = flow?.history_only
    ? [{ files: [], active: null }]
    : panes;
  const [detailWidth, setDetailWidth] = useState(0);
  const files = visiblePanes.flatMap((pane) => pane.files);
  const activeFile = visiblePanes[0].files.find(
    (file) => `file-${file.id}` === tab,
  );
  const baseTab =
    flowTabs.find(({ value }) => value === tab)?.value ?? "conversation";
  const selectedTab = activeFile ? tab : baseTab;
  const head = useRef<HTMLElement>(null);
  const paneCapacity = () =>
    Math.max(
      1,
      Math.floor(
        (head.current?.getBoundingClientRect().width ?? 0) / minPaneWidth,
      ),
    );
  useLayoutEffect(() => {
    if (!head.current) return;
    const observer = new ResizeObserver(([entry]) => {
      setDetailWidth(entry.contentRect.width);
      const count = paneCapacity();
      setPanes((prior) => {
        if (prior.length <= count) return prior;
        const remaining = prior.slice(count - 1);
        return [
          ...prior.slice(0, count - 1),
          {
            active: remaining[0].active,
            files: remaining.flatMap((pane) => pane.files),
          },
        ];
      });
    });
    observer.observe(head.current);
    return () => observer.disconnect();
  }, [showDetail]);
  const focusTab = useRef<string | null>(null);

  const openFile = useCallback(
    (file: WorkerFile) => {
      const existing = panes.findIndex((pane) =>
        pane.files.some((item) => item.id === file.id),
      );
      const column =
        existing >= 0 ? existing : Math.min(panes.length, paneCapacity() - 1);
      const next = panes.slice();
      next[column] = {
        files:
          existing >= 0
            ? panes[column].files
            : [...(panes[column]?.files ?? []), file],
        active: column ? file.id : null,
      };
      focusTab.current = `file-${file.id}`;
      setPanes(next);
      if (column === 0) {
        location.hash = `flow/${id}/file-${file.id}`;
      }
    },
    [id, panes],
  );
  // Removing a tab from its source has the same neighbor and empty-column rules
  // whether the user drops it in another strip or closes it.
  const placeFile = (fileId: string, destination?: number, before?: string) => {
    const source = panes.findIndex((pane) =>
      pane.files.some((file) => file.id === fileId),
    );
    if (source < 0) return; // A tab can be closed while the browser owns the drag.
    const peers = panes[source].files;
    const index = peers.findIndex((file) => file.id === fileId);
    const file = peers[index];
    if (
      source === destination &&
      (before === file.id || before === peers[index + 1]?.id)
    )
      return;
    const next = panes.slice();
    const neighbor = peers[index + 1] ?? peers[index - 1];
    next[source] = {
      files: peers.filter((item) => item !== file),
      active:
        panes[source].active === fileId
          ? (neighbor?.id ?? null)
          : panes[source].active,
    };
    if (activeFile === file && destination !== 0) {
      const value = neighbor ? `file-${neighbor.id}` : "conversation";
      location.hash = `flow/${id}/${value}`;
      focusTab.current = value;
    } else if (destination === undefined) {
      const other =
        next[source].active ?? next.findLast((pane) => pane.active)?.active;
      focusTab.current = source && other ? `file-${other}` : selectedTab;
    }
    if (destination !== undefined) {
      const group = [...next[destination].files];
      group.splice(
        before ? group.findIndex((item) => item.id === before) : group.length,
        0,
        file,
      );
      next[destination] = {
        files: group,
        active: destination ? file.id : null,
      };
      if (!destination) location.hash = `flow/${id}/file-${file.id}`;
      focusTab.current = `file-${file.id}`;
    }
    setPanes(next.filter((pane, i) => i === 0 || pane.files.length));
  };
  useEffect(() => {
    // Open documents are local to this Flow visit; stale history entries return to the conversation.
    // Check each render: rapid Back can revisit the same tab prop before hashchange settles.
    if (
      ((tab.startsWith("file-") && !activeFile) ||
        (tab === "notes" && !hasNotes)) &&
      location.hash.endsWith(`/${tab}`)
    )
      location.replace(`#flow/${id}/conversation`);
  });
  const [jobs, setJobs] = useState<JobSummary[]>([]),
    [jobNext, setJobNext] = useState<string | null>(null),
    [jobMore, setJobMore] = useState(true),
    [jobError, setJobError] = useState("");
  const detail = useRef<HTMLDivElement>(null);
  const jobsRequest = useAbortController();
  const jobsBusy = useRef(false);
  const [mainFileHost, setMainFileHost] = useState<HTMLElement | null>(null);
  useLayoutEffect(() => {
    if (!focusTab.current) return;
    const trigger = head.current?.querySelector<HTMLButtonElement>(
      `[data-tab="${focusTab.current}"][data-state="active"]`,
    );
    if (!trigger) return;
    focusTab.current = null;
    trigger.focus({ preventScroll: true });
  }, [selectedTab, panes, Boolean(flow)]);
  useLayoutEffect(() => {
    const node = detail.current;
    if (!node) return;
    if (tab === "conversation") {
      // The conversation restores a logical row after its groups remount folded.
      node.scrollTop = 0;
      return;
    }
    const key = `detail:${id}:${tab}`;
    node.scrollTop = positions.get(key) ?? 0;
    return () => {
      positions.set(key, node.scrollTop);
    };
  }, [id, tab, Boolean(flow)]);
  const historyOnly = flow?.history_only;
  const [stepHost, setStepHost] = useState<HTMLDivElement | null>(null);
  const badge = flow && applyStatus(flow, status);
  const stepAttempt =
    badge?.lifecycle === "running" &&
    !historyOnly &&
    freshFlow?.current_attempt_coding_agent === "codex" &&
    badge.current_attempt_id === freshFlow.current_attempt_id
      ? badge.current_attempt_id
      : undefined;
  const [target] = useState(() => resident ?? conversationTarget());
  useLayoutEffect(() => {
    if (tab !== "conversation" || !mainFileHost) return;
    mainFileHost.append(target.host);
    return () => target.host.remove();
  }, [target, mainFileHost, tab]);
  useLayoutEffect(() => {
    target.handler = openFile;
    return () => {
      target.handler = null;
    };
  }, [target, openFile]);
  useLayoutEffect(() => {
    if (tab !== "conversation" || !mainFileHost) return;
    return showConversation({
      id,
      target,
      content: (
        <OpenWorkerFile value={historyOnly ? "history-only" : target.open}>
          <Conversation
            id={id}
            stepHost={stepHost}
            stepAttempt={stepAttempt}
            root={detail}
            refresh={
              historyOnly ? null : { toolbar: refresh, inputs: acceptedInputs }
            }
            lastRefresh={lastActivityRefresh}
          />
        </OpenWorkerFile>
      ),
    });
  }, [
    showConversation,
    target,
    id,
    tab,
    mainFileHost,
    stepHost,
    stepAttempt,
    historyOnly,
    refresh,
    acceptedInputs,
  ]);
  const latestRead = useRef<AbortSignal | null>(null);
  const readDetail = useEffectEvent((signal: AbortSignal, sync: boolean) => {
    latestRead.current = signal;
    if (sync) setSyncError("");
    const request = sync
      ? signal
      : AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    return getFlow(id, request, sync).then(
      (value) => {
        // A confirmed creation may still need this summary after navigation.
        // acceptDetail updates the board even when the panel has unmounted.
        if (signal.aborted) return;
        if (mounted.current && signal === latestRead.current)
          setProjectionError("");
        // Upstream changes can update a wait reason without bumping this Flow's version.
        if (
          signal !== latestRead.current &&
          value.action === "waiting_dependencies" &&
          value.state_version === acceptedDetail.current?.state_version
        )
          return;
        acceptDetail(value);
      },
      (e) => {
        if (signal.aborted || !mounted.current) return;
        if (sync) setSyncError(e.message);
        else if (signal === latestRead.current) setProjectionError(e.message);
      },
    );
  });
  const queued = useRef(false);
  const explicitRead = useRef<{
    id: number;
    refresh: number;
    controller: AbortController;
  } | null>(null);
  useEffect(() => {
    // Source sync belongs to the owner's action. Keep it through effect replay
    // or navigation; only a subsequent explicit refresh supersedes it.
    const prior = explicitRead.current;
    if (prior?.id === id && prior.refresh === refresh) return;
    queued.current = false;
    prior?.controller.abort();
    const controller = new AbortController();
    explicitRead.current = { id, refresh, controller };
    readDetail(controller.signal, true);
  }, [id, refresh]);
  const openingRevision = useRef(detailRevision);
  const projection = useAbortController();
  useEffect(() => {
    if (detailRevision === openingRevision.current) return;
    // Let a slow read finish even if every window brings another change.
    if (projection.current) {
      queued.current = true;
      return;
    }
    const controller = projection.start();
    const drain = async () => {
      try {
        do {
          queued.current = false;
          await readDetail(controller.signal, false);
        } while (queued.current && !controller.signal.aborted);
      } finally {
        projection.clear(controller);
      }
    };
    void drain();
  }, [detailRevision, projection]);
  const moreJobs = (reset = false) => {
    if (!reset && (!jobMore || jobsBusy.current)) return;
    jobsBusy.current = true;
    setJobError("");
    void jobsRequest.run(
      (signal) => getJobs(id, reset ? null : jobNext, signal),
      {
        onSuccess: (p) => {
          setJobs((x) => (reset ? p.items : [...x, ...p.items]));
          setJobNext(p.next_cursor);
          setJobMore(p.has_more);
        },
        onError: (e) => setJobError((e as Error).message),
        onFinally: (_, current) => {
          if (current) jobsBusy.current = false;
        },
      },
    );
  };
  useEffect(() => {
    setJobs([]);
    setJobNext(null);
    setJobMore(true);
    setJobError("");
    if (tab === "jobs") moreJobs(true);
    return () => jobsRequest.abort();
  }, [id, tab, refresh]);
  const mobileNav = (
    <button
      className="btn mobile-nav"
      aria-label="切换任务"
      title="切换任务"
      aria-expanded={nav}
      onClick={({ currentTarget }) => onNav(currentTarget)}
    >
      <Menu aria-hidden="true" />
    </button>
  );
  if (!showDetail || !badge)
    return (
      <main className="detail">
        <div className="empty-state">
          {mobileNav}
          {error ? (
            <>
              <strong>无法读取 Flow</strong>
              <span>{error}</span>
              <button
                className="btn"
                aria-label="返回看板"
                title="返回看板"
                onClick={onBack}
              >
                <ArrowLeft aria-hidden="true" />
              </button>
            </>
          ) : (
            <p>正在读取 Flow…</p>
          )}
        </div>
      </main>
    );
  const detailCurrent =
    badge.lifecycle === flow.lifecycle &&
    badge.current_attempt_id === flow.current_attempt_id;
  const action = detailCurrent ? actionLabel(flow) : flowLabel(badge);
  const explanation = badge.finish_preview ?? freshFlow?.reason;
  return (
    <Tabs
      value={selectedTab}
      onValueChange={(value) => (location.hash = `flow/${id}/${value}`)}
      asChild
    >
      <PaneLayout
        className="detail"
        count={visiblePanes.length}
        width={detailWidth}
      >
        <header ref={head} className="detail-head">
          <h1 className="sr-only">{name(flow)}</h1>
          <div className="status-line">
            {mobileNav}

            <span className={`badge phase-${badge.phase}`}>
              <i className="dot" />
              {flowLabel(badge)}
            </span>
            {finishLabel(badge) && (
              <span className="finish-label">{finishLabel(badge)}</span>
            )}
            <div className="links">
              <a
                href={`https://github.com/${flow.repo}`}
                target="_blank"
                rel="noreferrer"
              >
                {flow.repo} ↗
              </a>
              {flow.issue_number !== null && flow.issue_url && (
                <a href={flow.issue_url} target="_blank" rel="noreferrer">
                  Issue #{flow.issue_number} ↗
                </a>
              )}
              {flow.issue_number === null && !flow.pr_number && (
                <span>Flow #{flow.id}</span>
              )}
              <span className="pr-and-diff">
                {flow.pr_url && (
                  <a href={flow.pr_url} target="_blank" rel="noreferrer">
                    PR #{flow.pr_number} ↗
                  </a>
                )}
                {!flow.history_only && freshFlow?.workspace_diff && (
                  <WorkspaceDiff
                    counts={liveCounts ?? freshFlow.workspace_diff}
                    onOpen={() => {
                      setDiffRead((n) => n + 1);
                      openFile(diffTab);
                    }}
                  />
                )}
              </span>
            </div>
            {freshFlow &&
              !flow.history_only &&
              badge.current_attempt_id === freshFlow.current_attempt_id && (
                <AgentUsage
                  key={freshFlow.current_attempt_id}
                  flow={freshFlow}
                />
              )}
          </div>
          {error && (
            <p role="alert" className="my-2 wrap-anywhere text-destructive">
              刷新 Flow 失败：{error}
            </p>
          )}
          {freshFlow?.scheduling_alert && (
            <div role="alert" className="my-2 wrap-anywhere text-destructive">
              Flow {freshFlow.id} 已等待{" "}
              {freshFlow.scheduling_alert.waiting_seconds}{" "}
              秒，全部工作区因循环等待被占用。
              {freshFlow.scheduling_alert.slots.map((slot) => (
                <div key={slot.holder}>
                  {slot.worker_id} / {slot.workspace}（配额{" "}
                  {slot.occupied ?? slot.limit}/{slot.limit}）由{" "}
                  <a href={`#flow/${slot.holder}/overview`}>
                    Flow {slot.holder}
                  </a>{" "}
                  绑定，正等待 Flow {slot.target}
                </div>
              ))}
            </div>
          )}
          <FileTabRow split={visiblePanes.length > 1} move={placeFile}>
            {visiblePanes.map((pane, column) => {
              const list = (
                <TabsList
                  key="primary"
                  data-file-column={column}
                  aria-label={column ? `文件栏 ${column}` : "Flow 详情"}
                >
                  {!column &&
                    flowTabs
                      .filter((t) => t.value !== "notes" || hasNotes)
                      .map(({ value, label }) => (
                        <TabsTrigger value={value} data-tab={value} key={value}>
                          {label}
                          {value === "notes" && ` ${notes.length}`}
                        </TabsTrigger>
                      ))}
                  {pane.files.map((file) => (
                    <FileTab
                      key={file.id}
                      file={file}
                      side={column !== 0}
                      duplicate={
                        file.name !== null &&
                        files.some(
                          (other) =>
                            other.id !== file.id && other.name === file.name,
                        )
                      }
                      select={() => openFile(file)}
                      close={() => placeFile(file.id)}
                    />
                  ))}
                </TabsList>
              );
              return column ? (
                <Tabs
                  key={column}
                  value={`file-${pane.active}`}
                  onValueChange={(value) =>
                    openFile(
                      pane.files.find((file) => `file-${file.id}` === value)!,
                    )
                  }
                >
                  {list}
                </Tabs>
              ) : (
                list
              );
            })}
          </FileTabRow>
        </header>
        <>
          <TabsContent className="primary-pane" value={selectedTab}>
            {hasNotes && (
              <NotesPanel
                active={selectedTab === "notes"}
                notes={notes}
                focus={focusNote}
                disabled={!canAnnotate || pending !== null}
                update={(next) => {
                  setNotes(next);
                  if (!next.some((n) => n.id === jump?.id)) setJump(undefined);
                  if (!next.length) openFlow(id);
                }}
                locate={(note) => {
                  setJump({ ...note });
                  openFile(note.file);
                }}
                submit={sendTask}
              />
            )}
            <div className="detail-viewport" hidden={selectedTab === "notes"}>
              <div className="detail-body" data-scroll-root ref={detail}>
                <section
                  className={activeFile ? "content file-content" : "content"}
                  ref={setMainFileHost}
                >
                  {!activeFile &&
                    (
                      {
                        notes: null,
                        overview: freshFlow && (
                          <>
                            {!flow.history_only && (
                              <section
                                className={`execution-summary phase-${flow.phase}`}
                              >
                                <span className="eyebrow">当前动作</span>
                                <h2>{action}</h2>
                                {detailCurrent &&
                                  explanation &&
                                  explanation !== action && (
                                    <p>{explanation}</p>
                                  )}
                                {detailCurrent && (
                                  <div className="next-step">
                                    <span>下一步条件</span>
                                    <p>{freshFlow.next_condition}</p>
                                  </div>
                                )}
                                <div className="round-actions">
                                  {(flow.lifecycle === "blocked" ||
                                    (flow.lifecycle === "queued" &&
                                      freshFlow.scheduling?.can_reassess)) && (
                                    <Button
                                      className="btn"
                                      disabled={pending !== null}
                                      onClick={() => void submit("retry")}
                                    >
                                      <RefreshCw aria-hidden="true" />
                                      {pending === "retry"
                                        ? "正在提交重试…"
                                        : "重试"}
                                    </Button>
                                  )}
                                  {flow.lifecycle === "archived" ? (
                                    <>
                                      <p id="resume-hint">
                                        重新开工将在同一 Flow
                                        开始新的执行，从待处理开始并使用新
                                        PR，保留历史记录；不会重试已结束的执行。
                                      </p>
                                      <AttemptAgentSelect
                                        value={reopenAgent}
                                        disabled={pending !== null}
                                        onChange={(agent) =>
                                          setReopenChoice({
                                            attempt: flow.current_attempt_id,
                                            agent,
                                          })
                                        }
                                      />
                                      <Button
                                        className="btn"
                                        aria-describedby="resume-hint"
                                        disabled={pending !== null}
                                        onClick={() => void submit("resume")}
                                      >
                                        <RefreshCw />
                                        {pending === "resume"
                                          ? "正在重新开工…"
                                          : "重新开工"}
                                      </Button>
                                    </>
                                  ) : flow.lifecycle === "finalizing" ? (
                                    <p>
                                      正在结束本次执行。停止确认、结果对账及收尾完成后才会归档。
                                    </p>
                                  ) : null}
                                  <ArchiveTree
                                    flow={flow}
                                    disabled={pending !== null}
                                    archiving={pending === "archive"}
                                    onArchive={(scope) =>
                                      submit("archive", scope)
                                    }
                                    onChanged={acceptDetail}
                                  />
                                </div>
                                {writeError && <p role="alert">{writeError}</p>}
                                {writeNotice && (
                                  <p role="status">{writeNotice}</p>
                                )}
                              </section>
                            )}
                            {freshFlow.task_content && (
                              <section
                                className="task-content"
                                aria-label="原始任务内容"
                              >
                                <h2 className="panel-title">原始任务内容</h2>
                                <OpenWorkerFile
                                  value={
                                    flow.history_only ? "history-only" : null
                                  }
                                >
                                  <ActivityMarkdown
                                    text={inputImageMarkdown(
                                      freshFlow.task_content,
                                      freshFlow.id,
                                    )}
                                    url={null}
                                  />
                                </OpenWorkerFile>
                              </section>
                            )}
                            <h2 className="panel-title">任务信息</h2>
                            <dl className="task-facts">
                              <dt>生命周期 / 阶段</dt>
                              <dd>
                                {flow.lifecycle} /{" "}
                                {phases.find(([p]) => p === flow.phase)?.[1]}
                              </dd>
                              <dt>开工时间</dt>
                              <dd>
                                {new Date(
                                  flow.attempt_started_at,
                                ).toLocaleString()}
                              </dd>
                              {flow.history_only && (
                                <>
                                  <dt>本轮编码 Agent</dt>
                                  <dd>
                                    {recordedAgent(
                                      freshFlow.current_attempt_coding_agent,
                                    )}
                                  </dd>
                                </>
                              )}
                              {flow.archive_reason && (
                                <>
                                  <dt>
                                    {flow.lifecycle === "archived"
                                      ? "归档结果"
                                      : "结束目标"}
                                  </dt>
                                  <dd>
                                    {archiveReasonLabels[flow.archive_reason]}
                                  </dd>
                                </>
                              )}
                              {flow.archive_summary && (
                                <>
                                  <dt>本次执行结论</dt>
                                  <dd className="round-summary">
                                    {flow.archive_summary}
                                  </dd>
                                </>
                              )}
                              <dt>Worker</dt>
                              <dd>
                                {flow.worker_id ?? "尚未绑定"}
                                {flow.worker_historical ? "（历史归属）" : ""}
                              </dd>
                              <dt>分支</dt>
                              <dd>{flow.branch ?? "尚未创建"}</dd>
                              <dt>修订轮数</dt>
                              <dd>{flow.revision_cycles}</dd>
                              <dt>创建</dt>
                              <dd>
                                {new Date(flow.created_at).toLocaleString()}
                              </dd>
                              <dt>更新</dt>
                              <dd>
                                {new Date(flow.updated_at).toLocaleString()}
                              </dd>
                              {flow.archived_at && (
                                <>
                                  <dt>归档时间</dt>
                                  <dd>
                                    {new Date(
                                      flow.archived_at,
                                    ).toLocaleString()}
                                  </dd>
                                </>
                              )}
                              <dt>当前状态版本</dt>
                              <dd>{flow.state_version}（与阅读快照独立）</dd>
                            </dl>
                            <h2 className="panel-title">数据来源</h2>
                            <SourceList sources={freshFlow.sources} />
                          </>
                        ),
                        conversation: null,
                        jobs: (
                          <>
                            <InferenceNotices
                              key={`${id}:${refresh}`}
                              id={id}
                            />
                            <h2 className="panel-title">任务执行</h2>
                            <div className="timeline">
                              <WindowList
                                count={jobs.length}
                                label="执行记录"
                                itemKey={(i) => jobs[i].id}
                              >
                                {(i) => (
                                  <article
                                    className="timeline-item"
                                    data-state={jobs[i].state}
                                  >
                                    <div className="job-top">
                                      <strong>
                                        {jobs[i].kind === "ask"
                                          ? `ask · 领取次数 ${jobs[i].attempt}`
                                          : `${jobs[i].kind} #${jobs[i].attempt}`}
                                      </strong>
                                      <span className="badge">
                                        {jobs[i].state}
                                      </span>
                                    </div>
                                    <time dateTime={jobs[i].created_at}>
                                      创建于{" "}
                                      {new Date(
                                        jobs[i].created_at,
                                      ).toLocaleString()}
                                    </time>
                                    <p>
                                      {jobs[i].worker_id ?? "无 Worker"}
                                      {jobs[i].error_code
                                        ? ` · ${jobs[i].error_code}`
                                        : ""}
                                    </p>
                                    {jobs[i].kind === "coding" && (
                                      <p>
                                        Attempt #{jobs[i].attempt_id} · 编码
                                        Agent：
                                        {recordedAgent(jobs[i].coding_agent)}
                                      </p>
                                    )}
                                  </article>
                                )}
                              </WindowList>
                            </div>
                            {jobError && (
                              <RetryButton
                                error={jobError}
                                onClick={() => moreJobs()}
                              />
                            )}
                            {jobMore && (
                              <button
                                className="btn"
                                aria-label="读取更多执行记录"
                                title="读取更多执行记录"
                                onClick={() => moreJobs()}
                              >
                                <ArrowDown aria-hidden="true" />
                              </button>
                            )}
                          </>
                        ),
                      } satisfies Record<typeof baseTab, ReactNode>
                    )[baseTab]}
                </section>
              </div>
            </div>
            {selectedTab === "conversation" && stepAttempt !== undefined && (
              <div ref={setStepHost} />
            )}
            {freshFlow && !flow.history_only && (
              <AgentTaskInput
                ref={draft}
                hidden={selectedTab !== "conversation"}
                busy={pending !== null}
                mode={
                  flow.lifecycle === "archived"
                    ? "archived"
                    : flow.lifecycle === "finalizing" ||
                        flow.archive_reason !== null
                      ? "finalizing"
                      : "active"
                }
                onSubmit={sendTask}
              >
                <span className="composer-agent" title="本轮编码后端（只读）">
                  {freshFlow.current_attempt_coding_agent
                    ? agentLabels[freshFlow.current_attempt_coding_agent]
                    : flow.lifecycle === "queued"
                      ? "待分配"
                      : "未记录"}
                </span>
              </AgentTaskInput>
            )}
          </TabsContent>
          {files.map((file) => {
            const index = visiblePanes.findIndex(
              (pane) => pane.active === file.id,
            );
            const target =
              file === activeFile
                ? mainFileHost
                : index !== -1
                  ? "inline"
                  : null;
            const inPane = (content: ReactNode) =>
              target && target !== "inline"
                ? createPortal(content, target)
                : content;
            return (
              <section
                key={file.id}
                className="file-pane"
                style={{ order: index }}
                hidden={index === -1}
                data-scroll-root
                role="tabpanel"
                id={`panel-file-${file.id}`}
                aria-labelledby={`tab-file-${file.id}`}
                tabIndex={0}
              >
                <Suspense
                  fallback={inPane(<p role="status">正在加载文件查看器…</p>)}
                >
                  {file.id === diffTab.id ? (
                    target &&
                    inPane(
                      <WorkspaceDiffViewer
                        key={diffRead}
                        reviewEntry={reviewEntry}
                        flowId={id}
                        reviewedPatches={reviewedPatches.current}
                        onCounts={setLiveCounts}
                        onQuote={
                          freshFlow &&
                          !flow.history_only &&
                          flow.lifecycle !== "archived" &&
                          pending === null
                            ? (quote) => {
                                if (!draft.current) return "输入框暂不可用。";
                                const error = draft.current.appendQuote(quote);
                                if (error) return error;
                                location.hash = `flow/${id}/conversation`;
                              }
                            : undefined
                        }
                      />,
                    )
                  ) : file.artifactId ? (
                    target &&
                    inPane(
                      <Artifact
                        flowId={id}
                        id={file.artifactId}
                        name={file.name ?? "应用"}
                      />,
                    )
                  ) : (
                    <FileViewerBoundary
                      fallback={inPane(
                        <p role="alert">
                          文件查看器打开失败，请保存草稿后刷新页面重试。
                        </p>,
                      )}
                    >
                      <FileViewer
                        annotations={
                          canAnnotate
                            ? {
                                notes,
                                disabled: pending !== null,
                                jump:
                                  jump?.file.id === file.id ? jump : undefined,
                                add: (note) =>
                                  setNotes((prev) => [...prev, note]),
                                show: (note) => {
                                  setFocusNote({ ...note });
                                  location.hash = `flow/${id}/notes`;
                                },
                              }
                            : undefined
                        }
                        linkId={file.id}
                        onOpen={openFile}
                        filename={file.name}
                        target={target}
                      />
                    </FileViewerBoundary>
                  )}
                </Suspense>
              </section>
            );
          })}
        </>
      </PaneLayout>
    </Tabs>
  );
}

/** Prefetch one page when its edge comes within four viewport heights. */
function useConversationPrefetch(
  root: React.RefObject<HTMLElement | null>,
  load: ReturnType<typeof useConversation>["load"],
  direction: "previous" | "next",
  boundary: string | null,
) {
  const sentinel = useRef<HTMLDivElement>(null);
  const automaticBoundary = useRef<string | null>(null);
  useEffect(() => {
    if (!boundary) return;
    const node = sentinel.current;
    const viewport = root.current;
    if (!node || !viewport) return;
    // Folded groups can absorb a whole page without adding display rows or moving the sentinel.
    if (automaticBoundary.current === boundary) return;
    let observer: IntersectionObserver | undefined;
    // Recalculate the reading runway when the reading viewport changes size.
    const resize = new ResizeObserver(() => {
      observer?.disconnect();
      observer = new IntersectionObserver(
        (entries) => {
          if (
            entries.some((entry) => entry.isIntersecting) &&
            automaticBoundary.current !== boundary &&
            load(direction)
          )
            automaticBoundary.current = boundary;
        },
        {
          root: viewport,
          rootMargin:
            direction === "previous"
              ? `${viewport.clientHeight * 4}px 0px 0px`
              : `0px 0px ${viewport.clientHeight * 4}px 0px`,
        },
      );
      observer.observe(node);
    });
    resize.observe(viewport);
    return () => {
      resize.disconnect();
      observer?.disconnect();
    };
  }, [load, root, direction, boundary]);
  return sentinel;
}

function Conversation({
  id,
  stepHost,
  stepAttempt,
  root,
  refresh,
  lastRefresh,
}: {
  id: number;
  stepHost: HTMLDivElement | null;
  stepAttempt?: number;
  root: React.RefObject<HTMLElement | null>;
  refresh: ActivityRefresh | null;
  lastRefresh: React.RefObject<ActivityRefresh>;
}) {
  const historyOnly = refresh === null;
  const { state, load, onRange, onLookBack, readProvenance, retry } =
    useConversation(id, refresh, lastRefresh, stepAttempt);
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const [jumping, setJumping] = useState(false);
  const previousCursor = state.pages[0]?.cursor;
  const ready = state.snapshot !== null && !state.busy && !state.error;
  const previous = useConversationPrefetch(
    root,
    load,
    "previous",
    ready && !jumping && previousCursor
      ? `${state.snapshot}:${previousCursor}`
      : null,
  );
  const sentinel = useConversationPrefetch(
    root,
    load,
    "next",
    ready && state.has_more ? `${state.snapshot}:${state.next_cursor}` : null,
  );
  useLayoutEffect(() => {
    const viewport = root.current;
    if (!jumping || !viewport || state.busy) return;
    if (state.error) {
      setJumping(false);
      return;
    }
    // A tail check can reveal more than one page of new replies.
    if (state.has_more) {
      load("latest");
      return;
    }
    // Virtual rows can change height after the initial jump.
    let frame: number;
    let settled = 0;
    const align = () => {
      if (
        viewport.scrollHeight - viewport.clientHeight - viewport.scrollTop >
        1
      ) {
        viewport.scrollTop = viewport.scrollHeight;
        settled = 0;
      } else if (++settled >= 2) {
        setJumping(false);
        return;
      }
      frame = requestAnimationFrame(align);
    };
    align();
    return () => cancelAnimationFrame(frame);
  }, [jumping, root, state.busy, state.error, state.has_more, load]);
  const rows = useMemo(
    () => buildConversationRows(state.records, expanded),
    [state.records, expanded],
  );
  const rowKey = useCallback((i: number) => rows[i].key, [rows]);
  const rowByKey = useMemo(
    () => new Map(rows.map((row) => [row.key, row])),
    [rows],
  );
  const visibleKeys = useRef<string[]>([]);
  const scrollingUp = useRef(false);
  useLayoutEffect(() => {
    const viewport = root.current;
    if (!viewport) return;
    // WindowList may adjust scrollTop after appending a page to keep a row in place.
    // Only user navigation after the new snapshot should invalidate visible old rows.
    scrollingUp.current = false;
    let navigating = false;
    let top = viewport.scrollTop;
    const direction = (up: boolean) => {
      scrollingUp.current = up;
      onLookBack(up ? visibleKeys.current : []);
    };
    const input = () => {
      navigating = true;
    };
    const wheel = (event: WheelEvent) => {
      input();
      direction(event.deltaY < 0);
    };
    const keydown = (event: KeyboardEvent) => {
      if (
        [
          "ArrowUp",
          "PageUp",
          "Home",
          "ArrowDown",
          "PageDown",
          "End",
          " ",
        ].includes(event.key)
      ) {
        input();
        direction(
          ["ArrowUp", "PageUp", "Home"].includes(event.key) ||
            (event.key === " " && event.shiftKey),
        );
      }
    };
    const scroll = () => {
      if (navigating && viewport.scrollTop !== top)
        direction(viewport.scrollTop < top);
      top = viewport.scrollTop;
    };
    viewport.addEventListener("wheel", wheel, { passive: true });
    viewport.addEventListener("pointerdown", input);
    viewport.addEventListener("keydown", keydown);
    viewport.addEventListener("scroll", scroll);
    return () => {
      viewport.removeEventListener("wheel", wheel);
      viewport.removeEventListener("pointerdown", input);
      viewport.removeEventListener("keydown", keydown);
      viewport.removeEventListener("scroll", scroll);
    };
  }, [root, onLookBack, state.snapshot, refresh]);
  const mountedRange = useCallback(
    (indexes: number[]) => {
      onRange(
        indexes.flatMap((index) => {
          const row = rows[index];
          return row.kind === "body" ? [state.records[row.rawIndex].key] : [];
        }),
      );
    },
    [rows, state.records, onRange],
  );
  const visibleRange = useCallback(
    (keys: readonly (string | number)[]) => {
      const members = new Map<string, string[]>();
      const summaries = new Set<string>();
      for (const key of keys) {
        const row = typeof key === "string" ? rowByKey.get(key) : undefined;
        const group = row?.kind === "summary" ? row.group.key : row?.groupKey;
        if (!row || !group) continue;
        const index = row.kind === "summary" ? row.group.first : row.rawIndex;
        const visible = members.get(group) ?? [];
        visible.push(state.records[index].key);
        members.set(group, visible);
        if (row.kind === "summary") summaries.add(group);
      }
      setExpanded((before) => {
        const next = new Set<string>();
        // A late visibility report must not reopen a group the user has just collapsed.
        for (const key of before) {
          const row = rowByKey.get(conversationRowKey("body", key));
          const group = row?.kind === "body" ? row.groupKey : null;
          const visible = group ? members.get(group) : undefined;
          if (!group || !visible) continue;
          visible.forEach((member) => next.add(member));
          if (summaries.has(group)) next.add(key);
        }
        if (
          before.size === next.size &&
          [...before].every((key) => next.has(key))
        )
          return before;
        return next;
      });
      visibleKeys.current = keys.flatMap((key) => {
        const row = typeof key === "string" && rowByKey.get(key);
        return row
          ? [
              state.records[
                row.kind === "summary" ? row.group.first : row.rawIndex
              ].key,
            ]
          : [];
      });
      if (scrollingUp.current) onLookBack(visibleKeys.current);
    },
    [rowByKey, state.records, onLookBack],
  );
  return (
    <>
      {stepHost &&
        state.checklist &&
        state.checklist.attempt === stepAttempt &&
        state.checklist.steps.length > 0 &&
        createPortal(<TaskProgress steps={state.checklist.steps} />, stepHost)}
      {!historyOnly && (
        <ConversationSources
          sources={state.sources}
          busy={state.busy}
          refresh={() => load("refresh")}
        />
      )}
      {Object.values(state.changes).some(Boolean) && (
        <p className="conversation-divider" role="status">
          快照更新：
          {Object.entries(state.changes)
            .filter(([, n]) => n)
            .map(([k, n]) => `${k} ${n}`)
            .join("，")}
        </p>
      )}
      {previousCursor && <div ref={previous} aria-hidden="true" />}
      <div className="conversation-stream">
        {state.snapshot !== null && (
          <WindowList
            count={rows.length}
            label="会话活动"
            itemKey={rowKey}
            onRange={mountedRange}
            onVisibleRange={visibleRange}
            reading={{
              key: `conversation:${id}`,
              resolve: (key) => {
                if (typeof key !== "string") return null;
                const rawKey = conversationRecordKey(key);
                const index = state.records.findIndex(
                  (entry) => entry.key === rawKey,
                );
                return (
                  rows.find(
                    (row) =>
                      row.kind === "summary" &&
                      row.group.first <= index &&
                      index <= row.group.last,
                  )?.key ?? null
                );
              },
            }}
            estimate={220}
          >
            {(i) => {
              const row = rows[i];
              if (row.kind === "summary") {
                const entry = state.records[row.group.first];
                return (
                  <ActivitySummary
                    entry={entry}
                    group={row.group}
                    expanded={row.expanded}
                    continuation={sameActivityGroup(
                      state.records[row.group.first - 1],
                      entry,
                    )}
                    onToggle={() =>
                      setExpanded((before) => {
                        const next = new Set(before);
                        if (row.expanded)
                          for (
                            let index = row.group.first;
                            index <= row.group.last;
                            index++
                          )
                            next.delete(state.records[index].key);
                        else next.add(entry.key);
                        return next;
                      })
                    }
                  />
                );
              }
              const identity = state.records[row.rawIndex];
              const e = state.items.get(identity.key);
              const provenance = conversationProvenanceRange(
                state.records,
                row.rawIndex,
              );
              return e ? (
                <ActivityView
                  key={`${e.key}-${e.version}`}
                  entry={e}
                  flowId={id}
                  snapshot={state.snapshot ?? 0}
                  continuation={sameActivityGroup(
                    state.records[row.rawIndex - 1],
                    identity,
                  )}
                  groupKey={row.groupKey}
                  pairedCallKey={row.pairedCallKey}
                  commandStatus={row.commandStatus}
                  provenance={
                    provenance
                      ? { ...provenance, read: readProvenance }
                      : undefined
                  }
                />
              ) : (
                <div className="history-placeholder">正在读取历史交互…</div>
              );
            }}
          </WindowList>
        )}
      </div>
      {state.error ? (
        <RetryButton
          error={state.error.message}
          onClick={() => {
            if (state.error?.mode === "latest") setJumping(true);
            retry();
          }}
        />
      ) : state.has_more ? (
        <div className="load-sentinel" role="status" ref={sentinel}>
          <button
            className="btn"
            aria-label={state.busy ? "正在加载更多交互…" : "读取更多交互"}
            title={state.busy ? "正在加载更多交互…" : "读取更多交互"}
            aria-disabled={state.busy}
            onClick={() => load()}
          >
            <ArrowDown aria-hidden="true" />
            {state.busy && "正在加载更多交互…"}
          </button>
        </div>
      ) : historyOnly ? (
        <p className="conversation-divider">已到保存记录末尾</p>
      ) : (
        <button
          className="refresh-boundary conversation-divider"
          disabled={state.busy}
          onClick={() => void load("tail")}
        >
          <RefreshCw aria-hidden="true" />
          {state.busy ? "正在检查更新…" : "已到当前本地快照末尾 · 点击刷新"}
        </button>
      )}
      {rows.length > 0 && !state.error && (
        <button
          type="button"
          className="btn jump-to-latest"
          aria-label="跳到最新回复"
          title="跳到最新回复"
          aria-busy={jumping}
          disabled={jumping}
          onClick={() => {
            setJumping(true);
            if (state.has_more || !historyOnly) load("latest");
          }}
        >
          {jumping ? (
            <LoaderCircle
              className="motion-safe:animate-spin"
              aria-hidden="true"
            />
          ) : (
            <ArrowDownToLine aria-hidden="true" />
          )}
        </button>
      )}
    </>
  );
}

export default function App() {
  const [current, setCurrent] = useState(route),
    [query, setQuery] = useState(
      new URL(location.href).searchParams.get("q") ?? "",
    ),
    [repos, setRepos] = useState<string[]>([]),
    [repoNext, setRepoNext] = useState<string | null>(null),
    [repoError, setRepoError] = useState(""),
    [refresh, setRefresh] = useState(0),
    [settingsRefresh, setSettingsRefresh] = useState(0),
    [boardStarted, setBoardStarted] = useState(!current.settings),
    [mobilePhase, setMobilePhase] = useState<Phase>("running"),
    [detailRevision, setDetailRevision] = useState(0),
    [usageSnapshot, setUsageSnapshot] = useState<UsageSnapshot>(emptyUsage),
    [boardRevision, setBoardRevision] = useState(0),
    [pages, setColumns] = useState(blank),
    [pageCounts, setCounts] = useState(
      Object.fromEntries(phases.map(([p]) => [p, 0])) as Record<Phase, number>,
    ),
    [firstPageTail, setFirstPageTail] = useState(0),
    [live, setLive] = useState(() => ({
      created: new Set<number>(),
      statuses: new Map<number, FlowStatus>(),
    })),
    [updates, setUpdates] = useState(new Map<number, FlowSummary>());
  const updateSummary = (summary: FlowSummary) => {
    setUpdates((old) =>
      (old.get(summary.id)?.state_version ?? -1) >= summary.state_version
        ? old
        : new Map(old).set(summary.id, summary),
    );
  };
  const { created, statuses } = live;
  const creating = useRef(false);
  // Keep page cursors and server snapshots intact, including pages arriving after the detail.
  const { columns, counts } = useMemo(() => {
    const columns = { ...pages },
      counts = { ...pageCounts };
    const search = parseSearch(query, []);
    const missing = new Set(created);
    const insert = (summary: FlowSummary) => {
      const dest = columns[summary.phase];
      columns[summary.phase] = {
        ...dest,
        items: [...dest.items, summary].sort((a, b) => b.id - a.id),
      };
      counts[summary.phase]++;
    };
    for (const [phase] of phases) {
      for (const row of pages[phase].items) {
        const status = statuses.get(row.id);
        // Only the first page establishes counts. A later page may already
        // contain the new ID by the time its creation is acknowledged.
        const isCreated = missing.delete(row.id);
        const added = isCreated && row.paginated && row.id >= firstPageTail;
        const detail = updates.get(row.id);
        const updated = applyStatus(
          detail &&
            (detail.state_version > row.state_version ||
              (isCreated && detail.state_version === row.state_version))
            ? detail
            : row,
          status,
        );
        if (!added && updated === row) continue;
        const visible = search.ok && matchesSearch(search.query, updated);
        const source = columns[phase];
        if (!added && visible && phase === updated.phase) {
          columns[phase] = {
            ...source,
            items: source.items.map((f) => (f.id === row.id ? updated : f)),
          };
          continue;
        }
        columns[phase] = {
          ...source,
          items: source.items.filter((f) => f.id !== row.id),
        };
        if (!added) counts[phase]--;
        if (visible) insert(updated);
      }
    }
    for (const id of missing) {
      const summary = updates.get(id);
      if (!summary) continue;
      // The mixed page is descending by ID. An overlapping snapshot can
      // already count a creation below its last row, before we load that page.
      if (
        id < firstPageTail &&
        search.ok &&
        matchesSearch(search.query, summary)
      )
        counts[summary.phase]--;
      const updated = applyStatus(summary, statuses.get(id));
      if (search.ok && matchesSearch(search.query, updated)) insert(updated);
    }
    return { columns, counts };
  }, [pages, pageCounts, updates, created, statuses, firstPageTail, query]);
  const loadedFlows = useMemo(
    () => phases.flatMap(([phase]) => columns[phase].items),
    [columns],
  );
  const lastBoardSync = useRef(0);
  const loadedIds = useRef(new Set<number>());
  const backgroundRead = useRef<AbortController | null>(null);
  const boardRequests = useRef(new Map<Phase | undefined, AbortController>());
  // Events for unrelated IDs are only needed until all pending reads and
  // creations have revealed which rows belong to this board.
  const discardUnmatchedStatuses = () => {
    if (creating.current || boardRequests.current.size) return;
    const loaded = loadedIds.current;
    setLive((prior) => {
      const statuses = new Map(prior.statuses);
      for (const id of statuses.keys()) {
        if (!loaded.has(id) && !prior.created.has(id)) statuses.delete(id);
      }
      return statuses.size === prior.statuses.size
        ? prior
        : { ...prior, statuses };
    });
  };
  useEffect(() => {
    const sync = () => {
      setCurrent(route());
      setQuery(new URL(location.href).searchParams.get("q") ?? "");
    };
    addEventListener("hashchange", sync);
    addEventListener("popstate", sync);
    return () => {
      removeEventListener("hashchange", sync);
      removeEventListener("popstate", sync);
    };
  }, []);
  useEffect(() => {
    if (!current.settings) setBoardStarted(true);
  }, [current.settings]);
  useAbortableEffect(
    (signal) => {
      if (!boardStarted) return;
      return getRepos(null, signal)
        .then((page) => {
          if (!signal.aborted) {
            setRepos(page.items);
            setRepoNext(page.next_cursor);
          }
        })
        .catch((e) => !signal.aborted && setRepoError(e.message));
    },
    [boardStarted],
  );
  const pendingConversation = useRef<number | null>(null);
  const [finishedJob, setFinishedJob] = useState<{ flowId: number } | null>(
    null,
  );
  useLayoutEffect(() => {
    pendingConversation.current = null;
    setFinishedJob(null);
  }, [current.id, current.tab]);
  const pendingDetail = useRef<number | null>(null);
  useEffect(() => {
    pendingDetail.current = null;
  }, [current.id]);
  const pendingBoard = useRef(new Set<number | undefined>());
  const load = (phase?: Phase, background = false) => {
    const requests = boardRequests.current;
    const cursor = phase && pages[phase].next;
    if (phase) {
      if (!cursor || requests.has(phase)) return;
      // A click on a visible cursor takes priority over a silent refresh.
      const active = requests.get(undefined);
      if (active) {
        if (active !== backgroundRead.current) return;
        active.abort();
        requests.delete(undefined);
      }
      setColumns((x) => ({
        ...x,
        [phase]: { ...x[phase], busy: true, error: "" },
      }));
    } else if (!background) {
      pendingBoard.current.clear();
      requests.forEach((controller) => controller.abort());
      requests.clear();
      setUpdates(new Map());
      setLive({ created: new Set(), statuses: new Map() });
      setFirstPageTail(0);
      setColumns(blank());
    }
    const c = new AbortController();
    requests.set(phase, c);
    if (!phase) backgroundRead.current = background ? c : null;
    // A stalled initial read or pagination must not block later reconciliation.
    const signal = AbortSignal.any([c.signal, AbortSignal.timeout(30_000)]);
    void getFlows(
      { q: query, phase, cursor: cursor ?? undefined, limit: 50 },
      signal,
    )
      .then(async (page) => {
        if (c.signal.aborted) return;
        const { items } = page;
        if (!phase) {
          const groups = blank();
          for (const item of items) groups[item.phase].items.push(item);
          for (const [p] of phases) {
            const group = groups[p];
            group.busy = false;
            if (group.items.length < page.counts[p])
              group.next = page.next_cursor;
          }
          // Rebuild expanded phases against the new cursor before swapping snapshots.
          const ids = new Set(items.map((item) => item.id));
          if (background) {
            await Promise.all(
              phases.map(async ([p]) => {
                const group = groups[p];
                while (group.extraPages < pages[p].extraPages && group.next) {
                  const extra = await getFlows(
                    { q: query, phase: p, cursor: group.next, limit: 50 },
                    signal,
                  );
                  for (const item of extra.items) {
                    if (ids.has(item.id)) continue;
                    ids.add(item.id);
                    group.items.push({ ...item, paginated: true });
                  }
                  group.extraPages++;
                  group.next = extra.next_cursor;
                }
              }),
            );
            if (signal.aborted) return;
          }
          lastBoardSync.current = Date.now();
          loadedIds.current = ids;
          setFirstPageTail(page.next_cursor ? (items.at(-1)?.id ?? 0) : 0);
          setCounts(page.counts);
          setColumns(groups);
          return;
        }
        // Preserve the original phase for count adjustments when a moved card
        // reappears below a cursor, including on concurrently loaded pages.
        const additional = items.filter((item) => {
          if (loadedIds.current.has(item.id)) {
            updateSummary(item);
            return false;
          }
          loadedIds.current.add(item.id);
          return true;
        });
        setColumns((x) => ({
          ...x,
          [phase]: {
            items: [
              ...x[phase].items,
              ...additional.map((item) => ({ ...item, paginated: true })),
            ],
            extraPages: x[phase].extraPages + 1,
            next: page.next_cursor,
            busy: false,
            error: "",
          },
        }));
      })
      .catch((e) => {
        if (c.signal.aborted || background) return;
        setColumns((x) =>
          phase
            ? { ...x, [phase]: { ...x[phase], busy: false, error: e.message } }
            : blank(e.message),
        );
      })
      .finally(() => {
        if (c.signal.aborted) return;
        requests.delete(phase);
        discardUnmatchedStatuses();
      });
  };
  const refreshBoard = useEffectEvent((ids: Set<number | undefined>) => {
    // A pending page or creation can reveal a previously unknown ID during
    // the batching window. Detail events and periodic reads remain unconditional.
    for (const id of ids) {
      if (
        id === undefined ||
        (!loadedIds.current.has(id) && !created.has(id))
      ) {
        load(undefined, true);
        return;
      }
    }
  });
  const openFlowId = useEffectEvent(() => current.id);
  const openConversationId = useEffectEvent(() =>
    current.tab === "conversation" ? current.id : null,
  );
  const isWaitingFor = useEffectEvent((id: number) => {
    const open = current.id === null ? undefined : updates.get(current.id);
    return (
      open?.action === "waiting_dependencies" && !!open.depends_on?.includes(id)
    );
  });
  useEffect(() => {
    if (!boardStarted) return;
    const invalidated = pendingBoard.current;
    let pending: number | undefined;
    const cancelPending = () => {
      window.clearTimeout(pending);
      pending = undefined;
    };
    // Use a fixed window so a continuous stream cannot postpone a refresh.
    const schedule = () => {
      if (pending !== undefined || document.hidden) return;
      pending = window.setTimeout(flush, 2000);
    };
    const refreshDetail = () => {
      pendingDetail.current = null;
      if (openFlowId() !== null) setDetailRevision((value) => value + 1);
    };
    const flush = () => {
      cancelPending();
      if (document.hidden) return;
      if (
        pendingDetail.current !== null &&
        pendingDetail.current === openFlowId()
      )
        refreshDetail();
      const flowId = pendingConversation.current;
      pendingConversation.current = null;
      if (flowId !== null && flowId === openConversationId())
        setFinishedJob({ flowId });
      if (!invalidated.size) return;
      if (boardRequests.current.size || creating.current) return schedule();
      refreshBoard(invalidated);
      invalidated.clear();
    };
    let connectedAt = Date.now();
    const reconcile = () => {
      if (document.hidden) return;
      // A fresh stream drops a stale replay cursor. Rate-limit retries even
      // during a prolonged outage, and include time spent in a sleeping tab.
      const now = Date.now();
      if (
        now - Math.max(connectedAt, lastBoardSync.current) >=
        2 * 60 * 60_000
      ) {
        connectedAt = now;
        events.close();
        events = connect(true);
      }
      invalidated.add(undefined);
      refreshDetail();
      flush();
    };
    const timer = window.setInterval(reconcile, 60_000);
    document.addEventListener("visibilitychange", reconcile);
    window.addEventListener("online", reconcile);
    const connect = (recovering = false) =>
      subscribeFlowEvents({
        openFlowId,
        isWaitingFor,
        refreshList: () => {
          invalidated.clear();
          if (recovering) {
            invalidated.add(undefined);
            return flush();
          }
          // A stream can fail after a detail or job event but before ready.
          if (
            pendingDetail.current === null &&
            pendingConversation.current === null
          )
            cancelPending();
          load();
        },
        invalidateList: (id) => {
          if (
            document.hidden ||
            (id !== undefined && loadedIds.current.has(id))
          )
            return;
          invalidated.add(id);
          schedule();
        },
        onJobFinished: (id) => {
          if (id !== openConversationId()) return;
          pendingConversation.current = id;
          schedule();
        },
        onUsage: setUsageSnapshot,
        refreshDetail: (reason) => {
          if (reason === "ready") return refreshDetail();
          pendingDetail.current = openFlowId();
          schedule();
        },
        applyStatus: (id, status) => {
          // Until a pending POST or page reveals its IDs, keep events for
          // unknown rows too. All projections read the same latest status.
          const track =
            creating.current ||
            boardRequests.current.size > 0 ||
            loadedIds.current.has(id);
          setLive((prior) => {
            if (
              (!track && !prior.created.has(id)) ||
              !supersedes(status, prior.statuses.get(id))
            )
              return prior;
            return {
              ...prior,
              statuses: new Map(prior.statuses).set(id, status),
            };
          });
        },
      });
    let events = connect();
    return () => {
      cancelPending();
      invalidated.clear();
      pendingDetail.current = null;
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", reconcile);
      window.removeEventListener("online", reconcile);
      events.close();
      boardRequests.current.forEach((controller) => controller.abort());
      boardRequests.current.clear();
    };
  }, [query, boardRevision, boardStarted]);
  const changeQuery = (value: string) => {
    // Hash navigation in the same action must already see the new query in the URL.
    const url = new URL(location.href);
    if (value) url.searchParams.set("q", value);
    else url.searchParams.delete("q");
    history.replaceState(null, "", url);
    setQuery(value);
  };
  const createDialog = useRef<HTMLDialogElement>(null);
  const searchDialog = useRef<HTMLDialogElement>(null);
  const board = !current.id && !current.settings;
  const moreRepos = (repoNext || repoError) && (
    <button
      className="btn"
      onClick={() => {
        setRepoError("");
        void getRepos(repoNext)
          .then((p) => {
            setRepos((x) => (repoNext ? [...x, ...p.items] : p.items));
            setRepoNext(p.next_cursor);
          })
          .catch((e) => setRepoError(e.message));
      }}
    >
      {repoError ? (
        <RefreshCw aria-hidden="true" />
      ) : (
        <ArrowDown aria-hidden="true" />
      )}
      <span>
        {repoError ? `仓库读取失败：${repoError}（重试）` : "更多仓库"}
      </span>
    </button>
  );
  const createAction = (
    <button
      type="button"
      className="btn ghost"
      aria-label="新建 Flow"
      title="新建 Flow"
      onClick={() => createDialog.current?.showModal()}
    >
      <Plus />
    </button>
  );
  const settingsAction = (
    <Button asChild className="btn ghost">
      <a
        href="#settings"
        aria-current={current.settings ? "page" : undefined}
        aria-label="设置"
        title="设置"
      >
        <Settings aria-hidden="true" />
      </a>
    </Button>
  );
  const actions = (
    <div
      className={board ? "bar-status" : "workspace-actions"}
      role="group"
      aria-label="工作空间操作"
    >
      {board ? settingsAction : createAction}
      {Boolean(current.id) && !current.settings && (
        <button
          className="btn ghost"
          onClick={() => searchDialog.current?.showModal()}
          aria-label="搜索任务"
          title={query ? `搜索任务 · ${query}` : "搜索任务"}
          data-filtered={Boolean(query) || undefined}
        >
          <Search />
        </button>
      )}
      {board ? createAction : settingsAction}
      <button
        className="btn ghost"
        aria-label="刷新当前视图"
        title="刷新当前视图"
        onClick={() => {
          if (current.settings) setSettingsRefresh((x) => x + 1);
          else {
            pendingDetail.current = null;
            if (current.id) setRefresh((x) => x + 1);
            load();
          }
        }}
      >
        <RefreshCw />
      </button>
    </div>
  );
  return (
    <UsageSnapshotContext value={usageSnapshot}>
      <CreateFlow
        dialog={createDialog}
        onSubmitting={(pending) => {
          creating.current = pending;
          if (!pending) discardUnmatchedStatuses();
        }}
        onCreated={({ id, summary }) => {
          setLive((prior) => ({
            ...prior,
            created: new Set(prior.created).add(id),
          }));
          if (summary) updateSummary(summary);
          openFlow(id);
        }}
        onVerify={() => {
          changeQuery("");
          setBoardRevision((x) => x + 1);
          location.hash = "board";
        }}
      />
      <header className="workspace-bar" hidden={!board}>
        <nav className="bar-path" aria-label="当前位置">
          <span>工作空间</span>
          <span>/</span>
          <strong>看板</strong>
        </nav>
        <div className="bar-filters">
          <SearchBox
            query={query}
            repos={repos}
            flows={loadedFlows}
            onQuery={changeQuery}
            onFlow={openFlow}
          />
          {moreRepos}
        </div>
        {board && actions}
      </header>
      {current.id && !current.settings && (
        <dialog
          ref={searchDialog}
          className="workspace-dialog search-dialog"
          aria-labelledby="flow-search-title"
          onClick={(event) => {
            if (event.target === event.currentTarget)
              event.currentTarget.close();
          }}
          onToggle={(event) => {
            if (event.newState === "open")
              event.currentTarget.querySelector("input")?.focus();
          }}
        >
          <SearchBox
            query={query}
            repos={repos}
            flows={loadedFlows}
            onClose={() => searchDialog.current?.close()}
            onQuery={changeQuery}
            onFlow={(id) => {
              searchDialog.current?.close();
              openFlow(id);
            }}
          />
          {moreRepos}
        </dialog>
      )}
      <SettingsPage
        actions={actions}
        active={current.settings}
        refresh={settingsRefresh}
        onBack={() => (location.hash = "board")}
      />
      {current.settings ? null : current.id ? (
        <ConversationJobFinished value={finishedJob}>
          <Detail
            actions={actions}
            id={current.id}
            summary={updates.get(current.id)}
            status={statuses.get(current.id)}
            tab={current.tab}
            columns={columns}
            counts={counts}
            load={load}
            refresh={refresh}
            detailRevision={detailRevision}
            onChanged={(detail) => updateSummary(flowSummary(detail))}
            onBack={() => (location.hash = "board")}
          />
        </ConversationJobFinished>
      ) : (
        <Board
          columns={columns}
          counts={counts}
          load={load}
          go={openFlow}
          mobile={mobilePhase}
          onMobile={setMobilePhase}
        />
      )}
    </UsageSnapshotContext>
  );
}
