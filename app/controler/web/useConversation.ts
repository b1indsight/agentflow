import { commandEvent } from "./commandSessions";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, getActivity } from "./api";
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
export const CONVERSATION_CACHE_FLOWS = 4;
export const ACTIVITY_PROVENANCE_ROWS = 20;
type Page = {
  cursor: string | null;
  history_cursor?: string;
  snapshot: number;
  records: ActivityIdentity[];
  upper: ActivityIdentity;
};
type Load = "next" | "tail" | "refresh" | "latest" | "previous";
type Read = Load | "revisit" | "body";
export type ActivityRefresh = { toolbar: number; inputs: number };

/** Pages retain their own version until revisited; only full items are evictable. */
export interface ConversationState {
  // A retryable response has no authority to move either confirmed page boundary.
  preview?: ActivityPage;
  pending?: boolean;
  history_cursor?: string;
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

/** Project only the fields needed for grouping, provenance boundaries and logical navigation. */
export function activityIdentity(entry: ActivityItem): ActivityIdentity {
  const metadata: ActivityIdentity["metadata"] = {};
  for (const key of [
    "attempt_id",
    "session_id",
    "session_generation",
    "call_id",
    "slot",
  ] as const)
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
    metadata,
  };
}

// Match PostgreSQL's timestamptz precision and bytewise UTF-8 tie breaker.
function comparePosition(a: ActivityIdentity, b: ActivityIdentity) {
  const leftSlot = a.metadata.slot,
    rightSlot = b.metadata.slot;
  if (typeof leftSlot === "number" && typeof rightSlot === "number")
    return (
      leftSlot - rightSlot || (a.key === b.key ? 0 : a.key < b.key ? -1 : 1)
    );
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
      history_cursor: page.history_cursor,
      pending: page.history_pending,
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
      history_cursor: page.history_cursor,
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
      (old.snapshot === page.snapshot &&
        old.history_cursor === page.history_cursor) ||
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
    history_cursor: target ? before.history_cursor : page.history_cursor,
    pending: target ? before.pending : page.history_pending,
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

/** Provisional rows are visible, but never enter the confirmed paging history. */
function displayState(state: ConversationState): ConversationState {
  const page = state.preview;
  if (!page) return state;
  const records = new Map(state.records.map((row) => [row.key, row]));
  const items = new Map(state.items);
  for (const item of page.items) {
    records.set(item.key, activityIdentity(item));
    items.set(item.key, item);
  }
  return {
    ...state,
    items,
    records: [...records.values()].sort(comparePosition),
    snapshot: state.snapshot ?? page.snapshot,
    sources: page.sources,
  };
}

function pageBodies(page: ActivityPage, range: Page) {
  if (page.error) throw new Error("会话记录未完整读取");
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
        const page = await getActivity(
          flowId,
          {
            cursor: position.cursor,
            snapshot: position.snapshot,
            history_cursor: position.history_cursor,
          },
          signal,
        );
        signal.throwIfAborted();
        fetchedItems = pageBodies(page, position);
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
) {
  const [state, setState] = useState(() => cache.get(flowId) ?? empty());
  const display = useMemo(() => displayState(state), [state]);
  const historyOnly = refresh === null;
  const toolbar = refresh?.toolbar,
    inputs = refresh?.inputs;
  const current = useRef(state),
    controller = useRef<AbortController | null>(null),
    wanted = useRef(new Set<string>()),
    revisit = useRef(new Set<string>());
  const put = (s: ConversationState) => {
    current.current = s;
    // Keep the completed snapshot during a pending read, without weighing its unchanged payload again.
    if (!s.busy) cache.set(flowId, s);
    setState(s);
  };
  const read = useCallback(
    async (mode: Read, range?: Page) => {
      controller.current?.abort();
      const c = new AbortController();
      controller.current = c;
      const before = current.current;
      const confirmed = { ...before, preview: undefined };
      const backward = mode === "latest" || mode === "previous";
      let cursor = range ? range.cursor : before.next_cursor;
      if (mode === "latest") cursor = null;
      if (mode === "previous") cursor = before.pages[0].cursor;
      if (!range) revisit.current.clear();
      put({ ...before, busy: true, error: null });
      try {
        const pinned = before.preview?.retry_latest
          ? undefined
          : (before.preview?.snapshot ??
            (mode === "body"
              ? range?.snapshot
              : range || historyOnly || mode === "previous"
                ? (before.snapshot ?? undefined)
                : undefined));
        const page = await getActivity(
          flowId,
          {
            cursor,
            backward: backward || undefined,
            snapshot: pinned,
            history_cursor: before.preview?.retry_latest
              ? undefined
              : before.preview
                ? before.preview.history_cursor
                : mode === "body"
                  ? range?.history_cursor
                  : mode === "latest"
                    ? undefined
                    : before.history_cursor,
            ...(mode === "refresh" && { refresh: true }),
            ...((mode === "refresh" || mode === "tail") && {
              since: before.snapshot ?? undefined,
            }),
          },
          c.signal,
        );
        if (c.signal.aborted) return;
        if (pinned !== undefined && page.snapshot !== pinned)
          throw new Error("交互快照不一致，请刷新后重试");
        if (page.error) {
          const visible = new Map(
            before.preview?.items.map((item) => [item.key, item]),
          );
          for (const item of page.items) visible.set(item.key, item);
          put({
            ...before,
            busy: false,
            preview: { ...page, items: [...visible.values()] },
            error: { message: "会话记录未完整读取", cursor, mode },
          });
          return;
        }
        if (mode === "body" && range) {
          put({
            ...confirmed,
            busy: false,
            error: null,
            items: cacheBodies(
              new Map(before.items),
              pageBodies(page, range),
              wanted.current,
            ),
          });
          return;
        }
        if (page.changes.backfilled && !range)
          revisit.current = new Set(wanted.current);
        // Replace the window on jump so skipped records never appear adjacent to the tail.
        put(
          mergeActivityPage(
            mode === "latest" ? empty() : confirmed,
            page,
            backward ? (page.previous_cursor ?? null) : cursor,
            wanted.current,
            mode === "previous" ? mode : range,
          ),
        );
      } catch (e) {
        if (!c.signal.aborted && e instanceof ApiError && e.status === 409) {
          put({
            ...confirmed,
            busy: false,
            error: {
              mode: "latest",
              cursor: null,
              message: "会话记录已重建，请重新加载最新消息",
            },
          });
          return;
        }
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
      if (s.preview) return false;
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
        if (p.snapshot === s.snapshot && p.history_cursor === s.history_cursor)
          return false;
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
  const snapshot = display.snapshot;
  const readProvenance = useCallback<ReadActivityProvenance>(
    (range, offset, signal) => {
      const s = displayState(current.current);
      if (s.snapshot !== snapshot)
        return Promise.reject(new Error("来源快照已更新，请重新打开来源信息"));
      return readConversationProvenance(flowId, s, range, offset, signal);
    },
    [flowId, snapshot],
  );
  useEffect(fillViewport, [state, fillViewport]);
  useEffect(() => () => controller.current?.abort(), [flowId]);
  const partial = Boolean(state.preview);
  useEffect(() => {
    if (
      historyOnly ||
      !state.pending ||
      state.busy ||
      state.error ||
      state.has_more ||
      partial
    )
      return;
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible" && !current.current.busy)
        void read("tail");
    }, 3000);
    return () => window.clearInterval(timer);
  }, [
    read,
    historyOnly,
    state.pending,
    state.busy,
    state.error,
    state.has_more,
    partial,
  ]);
  useEffect(() => {
    // The detail owns this watermark: a send on another tab must refresh even a cached snapshot.
    // Don't consume it when a tab switch or StrictMode aborts the in-flight read.
    if (partial) return;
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
    } else if (current.current.snapshot === null) void read("next");
    return () => {
      mounted = false;
    };
  }, [read, toolbar, inputs, lastRefresh, partial]);
  return {
    state: display,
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
