import { commandEvent } from "./commandSessions";
import { latestChecklist, stepEvent, type Checklist } from "./taskSteps";
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import { useAbortableEffect } from "./hooks";
import { getActivity } from "./api";
import { jsonCacheBytes, SessionCache } from "./sessionCache";
import type {
  ActivityIdentity,
  ActivityItem,
  ActivityPage,
  ActivityProvenancePage,
  ActivityProvenanceRange,
  ReadActivityProvenance,
  SourceStatus,
} from "./types";

export const ACTIVITY_CACHE_ROWS = 240;
export const CONVERSATION_CACHE_FLOWS = 5;
export const ACTIVITY_PROVENANCE_ROWS = 20;
type Page = {
  cursor: string | null;
  snapshot: number;
  records: ActivityIdentity[];
  upper: ActivityIdentity;
};
type Load = "next" | "tail" | "refresh" | "latest" | "previous";
type Read = Load | "revisit" | "body";
/** One notification per batch, scoped to the active Flow across retained portals. */
export const ConversationJobFinished = createContext<{ flowId: number } | null>(
  null,
);
export type ActivityRefresh = { toolbar: number; inputs: number };

/** Pages retain their own version until revisited; only full items are evictable. */
export interface ConversationState {
  checklist?: Checklist;
  items: Map<string, ActivityItem>;
  records: ActivityIdentity[];
  pages: Page[];
  snapshot: number | null;
  total: number;
  next_cursor: string | null;
  has_more: boolean;
  sources: SourceStatus[];
  changes: Record<string, number>;
  busy: boolean;
  error: { message: string; cursor: string | null; mode: Read } | null;
}
const empty = (): ConversationState => ({
  items: new Map(),
  records: [],
  pages: [],
  snapshot: null,
  total: 0,
  next_cursor: null,
  has_more: true,
  sources: [],
  changes: {},
  busy: false,
  error: null,
});
const cache = new SessionCache<number, ConversationState>(
  CONVERSATION_CACHE_FLOWS,
  16 * 1024 * 1024,
  (id, state) =>
    jsonCacheBytes(id, {
      ...state,
      records: undefined,
      items: [...state.items],
    }),
);

const listeners = new Set<() => void>();
function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Hidden views must release their component state when the snapshot leaves the LRU. */
export function useConversationCached(id: number) {
  return useSyncExternalStore(subscribe, () => cache.has(id));
}

/** Project only the fields needed for grouping, provenance boundaries and logical navigation. */
export function activityIdentity(entry: ActivityItem): ActivityIdentity {
  const metadata: ActivityIdentity["metadata"] = {};
  for (const key of ["attempt_id", "call_id", "recipient"] as const)
    if (Object.hasOwn(entry.metadata, key)) metadata[key] = entry.metadata[key];
  return {
    key: entry.key,
    version: entry.version,
    attempt_id: entry.attempt_id,
    source: entry.source,
    kind: entry.kind,
    author: entry.author,
    occurred_at: entry.occurred_at,
    body_length: entry.body_length,
    parent_key: entry.parent_key,
    prior: entry.prior,
    deleted: entry.deleted,
    command: commandEvent(entry),
    step: stepEvent(entry),
    metadata,
  };
}

// Match PostgreSQL's timestamptz precision and bytewise UTF-8 tie breaker.
function comparePosition(a: ActivityIdentity, b: ActivityIdentity) {
  const millis = Date.parse(a.occurred_at) - Date.parse(b.occurred_at);
  if (millis) return millis;
  const micros = (time: string) =>
    Number((time.match(/\.(\d+)/)?.[1] ?? "").padEnd(6, "0").slice(3, 6));
  const fraction = micros(a.occurred_at) - micros(b.occurred_at);
  if (fraction || a.key === b.key) return fraction;
  const left = Array.from(a.key),
    right = Array.from(b.key);
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    const diff = left[i].codePointAt(0)! - right[i].codePointAt(0)!;
    if (diff) return diff;
  }
  return left.length - right.length;
}

/** Merge a tail, an earlier page or a revisited interval while keeping the live tail cursor. */
export function mergeActivityPage(
  before: ConversationState,
  page: ActivityPage,
  cursor: string | null,
  wanted: ReadonlySet<string>,
  target?: Page | "previous",
): ConversationState {
  const range = target === "previous" ? undefined : target;
  if (target && page.snapshot !== before.snapshot)
    throw new Error("交互快照不一致，请刷新后重试");
  if (page.has_more && (!page.next_cursor || page.next_cursor === cursor))
    throw new Error("交互分页未前进，请重试");
  if (!target && !page.items.length)
    return {
      ...before,
      snapshot: page.snapshot,
      total: page.total,
      next_cursor: page.next_cursor,
      has_more: page.has_more,
      sources: page.sources,
      changes: page.changes,
      busy: false,
      error: null,
    };
  if (target === "previous" && !page.items.length) {
    // Corrections moved every earlier record beyond the old boundary.
    const [first, ...rest] = before.pages;
    return {
      ...before,
      pages: [{ ...first, cursor: null }, ...rest],
      busy: false,
      error: null,
    };
  }
  const accepted = range
    ? page.items.filter((item) => comparePosition(item, range.upper) <= 0)
    : page.items;
  const identities = accepted.map(activityIdentity);
  const keys = new Set(identities.map((item) => item.key));
  const last = identities.at(-1);
  const split =
    range &&
    last &&
    page.has_more &&
    comparePosition(page.items.at(-1)!, range.upper) < 0;
  const replacement: Page[] = [
    {
      cursor,
      snapshot: page.snapshot,
      records: identities,
      upper: range && !split ? range.upper : last!,
    },
  ];
  if (split && last) {
    const remaining = range.records.filter(
      (item) => comparePosition(item, last) > 0 && !keys.has(item.key),
    );
    replacement.push({
      ...range,
      cursor: page.next_cursor,
      records: remaining,
    });
  }
  // A corrected occurrence time may move an old identity into the returned interval.
  const pages = before.pages.flatMap((old) => {
    if (old === range) return replacement;
    if (
      old.snapshot === page.snapshot ||
      !old.records.some((item) => keys.has(item.key))
    )
      return [old];
    const records = old.records.filter((item) => !keys.has(item.key));
    return [{ ...old, records }];
  });
  if (target === "previous") pages.unshift(...replacement);
  else if (!range) pages.push(...replacement);
  const items = new Map(before.items);
  if (range)
    for (const old of range.records) {
      if (!split || comparePosition(old, last!) <= 0) items.delete(old.key);
    }
  return {
    ...before,
    pages,
    records: pages.flatMap((p) => p.records),
    items: cacheBodies(items, accepted, wanted),
    snapshot: page.snapshot,
    total: page.total,
    next_cursor: target ? before.next_cursor : page.next_cursor,
    has_more: target ? before.has_more : page.has_more,
    sources: page.sources,
    changes: target ? before.changes : page.changes,
    busy: false,
    error: null,
  };
}

function cacheBodies(
  items: Map<string, ActivityItem>,
  loaded: ActivityItem[],
  wanted: ReadonlySet<string>,
) {
  for (const item of loaded) items.set(item.key, item);
  for (const key of items.keys()) {
    if (items.size <= ACTIVITY_CACHE_ROWS) break;
    if (!wanted.has(key)) items.delete(key);
  }
  return items;
}

async function pageBodies(flowId: number, range: Page, signal: AbortSignal) {
  const page = await getActivity(
    flowId,
    { cursor: range.cursor, snapshot: range.snapshot },
    signal,
  );
  signal.throwIfAborted();
  return range.records.map((record) => {
    const item = page.items.find(
      (i) => i.key === record.key && i.version === record.version,
    );
    if (!item || page.snapshot !== range.snapshot)
      throw new Error("交互快照不一致，请刷新后重试");
    return item;
  });
}

/** Read one metadata-only source page; archive reads neither pin nor populate the full-body cache. */
export async function readConversationProvenance(
  flowId: number,
  state: ConversationState,
  range: ActivityProvenanceRange,
  offset: number,
  signal: AbortSignal,
): Promise<ActivityProvenancePage> {
  const total = range.last - range.first + 1;
  if (
    state.snapshot === null ||
    !Number.isInteger(range.first) ||
    !Number.isInteger(range.last) ||
    range.first < 0 ||
    range.last >= state.records.length ||
    !Number.isInteger(offset) ||
    offset < 0 ||
    offset >= total
  )
    throw new Error("来源记录范围无效，请重新打开来源信息");
  const end = Math.min(
    range.first + offset + ACTIVITY_PROVENANCE_ROWS,
    range.last + 1,
  );
  const items: ActivityProvenancePage["items"] = [];
  let fetchedPosition: Page | undefined;
  let fetchedItems: ActivityItem[] = [];
  for (let index = range.first + offset; index < end; index++) {
    signal.throwIfAborted();
    const record = state.records[index];
    let item = state.items.get(record.key);
    if (!item) {
      const position = state.pages.find((page) =>
        page.records.includes(record),
      );
      if (!position) throw new Error("来源记录游标缺失，请刷新后重试");
      if (position !== fetchedPosition) {
        fetchedItems = await pageBodies(flowId, position, signal);
        fetchedPosition = position;
      }
      item = fetchedItems[position.records.indexOf(record)];
    }
    const {
      key,
      version,
      attempt_id,
      source,
      author,
      occurred_at,
      url,
      metadata,
    } = item;
    items.push({
      key,
      version,
      attempt_id,
      source,
      author,
      occurred_at,
      url,
      metadata,
    });
  }
  return {
    items,
    offset,
    total,
    next_offset: offset + items.length < total ? offset + items.length : null,
  };
}

/**
 * Keep read identities and opaque cursors after body eviction. WindowList owns all pixel restoration;
 * Mounted keys demand bodies; only keys the user scrolls back to demand a newer page.
 */
export function useConversation(
  flowId: number,
  refresh: ActivityRefresh | null,
  lastRefresh: React.RefObject<ActivityRefresh>,
  stepAttempt?: number,
) {
  const [state, setState] = useState(() => cache.get(flowId) ?? empty());
  const historyOnly = refresh === null;
  const toolbar = refresh?.toolbar,
    inputs = refresh?.inputs;
  const current = useRef(state),
    controller = useRef<AbortController | null>(null),
    wanted = useRef(new Set<string>()),
    revisit = useRef(new Set<string>());
  const pending = useRef<{ mode: Read; range?: Page } | null>(null);
  const put = (s: ConversationState) => {
    current.current = s;
    // Keep the completed snapshot during a pending read, without weighing its unchanged payload again.
    if (!s.busy) {
      cache.set(flowId, s);
      for (const listener of listeners) listener();
    }
    setState(s);
  };
  // Only the currently displayed coding attempt can publish into this Flow's composer.
  useAbortableEffect(
    async (signal) => {
      if (state.busy || stepAttempt === undefined) return;
      const { records, items, checklist } = current.current;
      const next = await latestChecklist(
        flowId,
        stepAttempt,
        records,
        items,
        checklist,
        signal,
      );
      const latest = current.current;
      if (
        !signal.aborted &&
        latest.records === records &&
        !latest.busy &&
        next !== checklist
      )
        put({ ...latest, checklist: next });
    },
    [flowId, stepAttempt, state.records, state.busy],
  );
  const read = useCallback(
    async (mode: Read, range?: Page) => {
      controller.current?.abort();
      const c = new AbortController();
      controller.current = c;
      pending.current = { mode, range };
      const before = current.current;
      // At a cached end, append new replies without discarding the reading window.
      const jumpToPage = mode === "latest" && before.has_more;
      const backward = jumpToPage || mode === "previous";
      let cursor = range ? range.cursor : before.next_cursor;
      if (jumpToPage) cursor = null;
      if (mode === "previous") cursor = before.pages[0].cursor;
      if (!range) revisit.current.clear();
      put({ ...before, busy: true, error: null });
      try {
        if (mode === "body" && range) {
          const loaded = await pageBodies(flowId, range, c.signal);
          if (!c.signal.aborted)
            put({
              ...before,
              busy: false,
              error: null,
              items: cacheBodies(new Map(before.items), loaded, wanted.current),
            });
          return;
        }
        const page = await getActivity(
          flowId,
          {
            cursor,
            backward: backward || undefined,
            snapshot:
              range || historyOnly || mode === "previous"
                ? (before.snapshot ?? undefined)
                : undefined,
            ...(mode === "refresh" && { refresh: true }),
            ...((mode === "refresh" ||
              mode === "tail" ||
              (mode === "latest" && !jumpToPage)) && {
              since: before.snapshot ?? undefined,
            }),
          },
          c.signal,
        );
        if (c.signal.aborted) return;
        // Replace the window on jump so skipped records never appear adjacent to the tail.
        put(
          mergeActivityPage(
            jumpToPage ? empty() : before,
            page,
            backward ? (page.previous_cursor ?? null) : cursor,
            wanted.current,
            mode === "previous" ? mode : range,
          ),
        );
      } catch (e) {
        if (!c.signal.aborted)
          put({
            ...before,
            busy: false,
            error: {
              message: e instanceof Error ? e.message : "读取交互失败",
              cursor,
              mode,
            },
          });
      }
    },
    [flowId, historyOnly],
  );
  const load = useCallback(
    (mode: Load = "next") => {
      const s = current.current;
      if ((s.busy && mode !== "latest") || (mode === "next" && !s.has_more))
        return false;
      void read(mode);
      return true;
    },
    [read],
  );
  const fillViewport = useCallback(() => {
    const s = current.current;
    if (s.busy || s.error) return;
    // A correction can move every old identity out of an interval. Keep its bounds and
    // revisit it with the nearest visible page rather than losing backfills in that gap.
    const visible = (p: Page | undefined) =>
      p?.records.some((i) => revisit.current.has(i.key));
    const stale =
      revisit.current.size &&
      s.pages.find((p, index) => {
        if (p.snapshot === s.snapshot) return false;
        if (p.records.length) return visible(p);
        let left = index - 1,
          right = index + 1;
        while (left >= 0 && !s.pages[left].records.length) left--;
        while (right < s.pages.length && !s.pages[right].records.length)
          right++;
        return visible(s.pages[left]) || visible(s.pages[right]);
      });
    if (stale) {
      void read("revisit", stale);
      return;
    }
    for (const key of wanted.current) {
      if (s.items.has(key)) continue;
      const page = s.pages.find((p) => p.records.some((i) => i.key === key));
      if (page) {
        void read("body", page);
        return;
      }
    }
  }, [read]);
  const onRange = useCallback(
    (keys: string[]) => {
      wanted.current = new Set(keys);
      fillViewport();
    },
    [fillViewport],
  );
  const onLookBack = useCallback(
    (keys: readonly string[]) => {
      revisit.current = new Set(keys);
      fillViewport();
    },
    [fillViewport],
  );
  const snapshot = state.snapshot;
  const readProvenance = useCallback<ReadActivityProvenance>(
    (range, offset, signal) => {
      const s = current.current;
      if (s.snapshot !== snapshot)
        return Promise.reject(new Error("来源快照已更新，请重新打开来源信息"));
      return readConversationProvenance(flowId, s, range, offset, signal);
    },
    [flowId, snapshot],
  );
  useEffect(fillViewport, [state, fillViewport]);
  const checkOnReturn = useRef(false);
  const syncDelay = useRef(2000);
  useEffect(() => {
    cache.get(flowId); // Promote retained sessions on reactivation too.
    checkOnReturn.current = false;
    syncDelay.current = 2000;
    // The detail owns this watermark: a send on another tab must refresh even a cached snapshot.
    // Don't consume it when a tab switch or StrictMode aborts the in-flight read.
    let mounted = true;
    if (
      toolbar !== undefined &&
      inputs !== undefined &&
      (lastRefresh.current.toolbar !== toolbar ||
        lastRefresh.current.inputs !== inputs)
    ) {
      void read(
        lastRefresh.current.toolbar !== toolbar ? "refresh" : "tail",
      ).then(() => {
        if (mounted) lastRefresh.current = { toolbar, inputs };
      });
    } else if (
      controller.current?.signal.aborted &&
      current.current.busy &&
      pending.current
    ) {
      checkOnReturn.current =
        !!pending.current.range || pending.current.mode === "previous";
      void read(pending.current.mode, pending.current.range);
    } else if (current.current.snapshot === null) void read("next");
    else {
      // A retained portal may already be restoring visible bodies. Queue a
      // live read behind it, preserving any error that needs a specific retry.
      const failed = current.current.error?.mode;
      checkOnReturn.current =
        failed !== "body" && failed !== "revisit" && failed !== "previous";
    }
    return () => {
      mounted = false;
      controller.current?.abort();
    };
  }, [read, toolbar, inputs, lastRefresh]);
  const job = useContext(ConversationJobFinished);
  const handled = useRef<typeof job>(null);
  useEffect(() => {
    if (historyOnly || current.current.busy || state.snapshot === null) return;
    const finished = job?.flowId === flowId && handled.current !== job;
    const immediate = finished || checkOnReturn.current;
    if (!immediate && state.error) return;

    const syncing = state.sources.some(
      ({ source, status }) =>
        source === "worker" && (status === "pending" || status === "syncing"),
    );
    if (immediate || !syncing || state.has_more) syncDelay.current = 2000;

    // At EOF a larger total can mean that records were inserted *before*
    // our cursor. Revisit stale intervals only when we own the whole window.
    const gap =
      !state.has_more &&
      !state.pages[0]?.cursor &&
      state.total > state.records.length
        ? state.pages.find((p) => p.snapshot !== state.snapshot)
        : undefined;
    if (!immediate && !state.has_more && !gap && !syncing) return;

    const check = () => {
      if (document.hidden) {
        document.addEventListener("visibilitychange", check, { once: true });
        return;
      }
      if (current.current.busy) return;
      if (immediate) {
        checkOnReturn.current = false;
        if (finished) handled.current = job;
        load("tail");
      } else if (state.has_more) load("next");
      else if (gap) void read("revisit", gap);
      else {
        syncDelay.current = Math.min(30000, syncDelay.current * 2);
        load("tail");
      }
    };
    // Near the edge the viewport prefetch wins. Otherwise fill in the
    // background, yielding between pages to visible content and navigation.
    let timer: number | undefined;
    // Let StrictMode's mount/cleanup pass finish before issuing a return check.
    let cancelled = false;
    if (immediate)
      queueMicrotask(() => {
        if (!cancelled) check();
      });
    else
      timer = window.setTimeout(
        check,
        state.has_more || gap ? 1000 : syncDelay.current,
      );
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", check);
    };
  }, [job, flowId, historyOnly, state, load, read]);
  return {
    state,
    load,
    onRange,
    onLookBack,
    readProvenance,
    retry: () => {
      const { error, busy } = current.current;
      if (error && !busy)
        void read(
          error.mode,
          error.mode === "body" || error.mode === "revisit"
            ? current.current.pages.find((p) => p.cursor === error.cursor)
            : undefined,
        );
    },
  };
}
