import type { CommandEvent, CommandStatus } from "./commandSessions";
import type { StepEvent } from "./taskSteps";

export type Phase = "queued" | "running" | "review" | "blocked" | "archived";
export type FlowLifecycle = Phase | "finalizing";
export type ArchiveReason = "succeeded" | "abandoned";
export const codingAgents = ["codex", "amp", "agy"] as const;
export type CodingAgent = (typeof codingAgents)[number];
export const agentLabels = {
  codex: "Codex",
  amp: "Amp",
  agy: "Antigravity",
};
export interface UsageWindow {
  used_percent: number;
  window_minutes: number;
  resets_at: number | null;
}

export interface TokenUsage {
  input_tokens: number;
  cached_input_tokens: number;
  output_tokens: number;
  reasoning_output_tokens: number | null;
  total_tokens: number;
}

export interface UsageSnapshot {
  windows: ReadonlyMap<string, UsageWindow[]>;
  attempts: Readonly<
    Record<number, { quota_key: string; tokens?: TokenUsage | null }>
  >;
}

export interface WorkerAgent {
  name: string;
  worker_id: string;
  coding_agent: CodingAgent;
  allowed_coding_agents: CodingAgent[];
  default_coding_agent: CodingAgent | null;
}
export interface AgentModelSettings {
  model: string | null;
  effort: string | null;
  utility_model?: string | null;
  utility_effort?: string | null;
}
/** Server-global defaults for new Attempts and utility inference, guarded by a revision. */
export interface CodingModelSettings {
  models: Record<string, AgentModelSettings>;
  revision: number;
}
export interface CatalogModel {
  id: string;
  displayName: string;
  efforts: string[];
}
export type ModelCatalog = Record<
  CodingAgent,
  { status: "ok" | "partial" | "unavailable"; models: CatalogModel[] }
>;
export interface FlowSummary {
  scheduling_blocked?: boolean;
  scheduling?: { can_reassess?: boolean } | null;
  depends_on?: number[];
  id: number;
  history_only: boolean;
  repo: string;
  issue_number: number | null;
  issue_url: string | null;
  title: string | null;
  pr_number: number | null;
  pr_url: string | null;
  lifecycle: FlowLifecycle;
  phase: Phase;
  action: string;
  worker_id: string | null;
  worker_historical: boolean;
  revision_cycles: number;
  branch: string | null;
  created_at: string;
  updated_at: string;
  current_attempt_id: number;
  attempt_started_at: string;
  archive_reason: ArchiveReason | null;
  archive_summary: string | null;
  archived_at: string | null;
  state_version: number;
}
export interface SourceStatus {
  source: string;
  status: "pending" | "syncing" | "available" | "partial" | "unavailable";
  reason: string | null;
  last_success_at: string | null;
  limitations: string[];
}
export interface CancellationProgress {
  attempt_id: number;
  outcome: "cancelled" | "merged" | "closed" | "finished";
  stop:
    | "not_required"
    | "not_received"
    | "pending"
    | "stopped"
    | "confirmed"
    | "unknown";
  workspace: "unassigned" | "held" | "reclaiming" | "released" | "unknown";
  blockers: (
    | "worker_offline"
    | "ownership_unknown"
    | "waiting_exit"
    | "cleanup_failed"
    | "pending_result"
    | "remote_effect"
    | "execution_unsettled"
    | "binding_unknown"
  )[];
  observed_at: string | null;
  retry_after_seconds: number | null;
  last_cleanup_failed: boolean;
}

export interface FlowDetail extends FlowSummary {
  cancellation?: CancellationProgress | null;
  scheduling_alert?: {
    waiting_seconds: number;
    slots: {
      worker_id: string;
      workspace: string;
      holder: number;
      target: number;
      occupied?: number | null;
      limit: number;
    }[];
  } | null;
  current_attempt_coding_agent: CodingAgent | null;
  reason: string;
  next_condition: string;
  sources: SourceStatus[];
  task_content: string | null;
  workspace_diff: {
    added: number;
    deleted: number;
    modified: number;
  } | null;
}
export interface FlowTarget {
  repo: string;
  installation_id: number;
}
export interface FlowTargetPage {
  items: FlowTarget[];
  next_cursor: string | null;
  has_more: boolean;
}
export interface FlowPage {
  items: FlowSummary[];
  counts: Record<Phase, number>;
  next_cursor: string | null;
  has_more: boolean;
}
export type FlowStatus = Pick<
  FlowSummary,
  "current_attempt_id" | "updated_at" | "lifecycle" | "archive_reason"
>;
export interface RepositoryPage {
  items: string[];
  next_cursor: string | null;
  has_more: boolean;
}
export interface JobSummary {
  id: number;
  flow_id: number;
  attempt_id: number;
  coding_agent: CodingAgent | null;
  attempt: number;
  kind: string;
  state: string;
  worker_id: string | null;
  started_at: string | null;
  updated_at: string;
  created_at: string;
  finished_at: string | null;
  error_code:
    "preparation_error" | "execution_error" | "verification_error" | null;
}
export interface JobPage {
  items: JobSummary[];
  next_cursor: string | null;
  has_more: boolean;
}
/** A failed inference round, separate from coding jobs and the Flow lifecycle. */
export interface InferenceNotice {
  key: string;
  batch_id: number;
  occurred_at: string;
  updated_at: string;
  attempts: number;
  max_attempts: number;
  last_failure_code:
    | "unavailable"
    | "busy"
    | "connection_closed"
    | "rpc_timeout"
    | "execution_timeout"
    | "rate_limited"
    | "backend_unavailable"
    | "authentication"
    | "configuration"
    | "invalid_response"
    | "output_limit"
    | "backend_error"
    | "cancelled";
  last_worker_id: string | null;
  backend: string | null;
  stop_reason: "max_attempts" | "deadline" | "non_retryable" | "unavailable";
  elapsed_ms: number;
  historical: boolean;
  next_condition: string;
}
export interface InferenceNoticePage {
  items: InferenceNotice[];
  snapshot: number;
  next_cursor: string | null;
  has_more: boolean;
}
export interface ActivityItem {
  key: string;
  version: number;
  source: string;
  kind: string;
  attempt_id: number | null;
  occurred_at: string;
  updated_at: string;
  observed_at: string;
  author: string;
  title: string;
  body: string;
  body_length: number;
  url: string | null;
  parent_key: string | null;
  deleted: boolean;
  prior: boolean;
  previous_version: number | null;
  metadata: Record<string, unknown>;
}

/** Snapshot identity survives body eviction; ownership fields retain the API's values and missingness. */
export interface ActivityIdentity extends Pick<
  ActivityItem,
  | "key"
  | "version"
  | "source"
  | "kind"
  | "attempt_id"
  | "author"
  | "occurred_at"
  | "body_length"
  | "parent_key"
  | "prior"
  | "deleted"
> {
  command?: CommandEvent;
  step?: StepEvent;
  metadata: Partial<
    Pick<ActivityItem["metadata"], "attempt_id" | "call_id" | "recipient">
  >;
}

/** One continuous data-defined group, with inclusive raw-record bounds. */
export interface ConversationGroup {
  key: string;
  kind: "tool" | "operation";
  first: number;
  last: number;
  calls: number;
  results: number;
  snapshots?: number;
  commands?: Map<number, CommandStatus>;
}

/** Display keys are distinct from raw record keys, which still own body reading state. */
export type ConversationRow =
  | {
      kind: "summary";
      key: string;
      group: ConversationGroup;
      expanded: boolean;
    }
  | {
      kind: "body";
      key: string;
      rawIndex: number;
      groupKey: string | null;
      pairedCallKey: string | null;
      commandStatus?: CommandStatus;
    };

/** Inclusive identity-defined source span; fetching it never changes the body cache. */
export interface ActivityProvenanceRange {
  first: number;
  last: number;
}

/** Full source metadata is retained only for the selected, bounded provenance page. */
export type ActivityProvenanceItem = Pick<
  ActivityItem,
  | "attempt_id"
  | "key"
  | "version"
  | "source"
  | "author"
  | "occurred_at"
  | "url"
  | "metadata"
>;

export interface ActivityProvenancePage {
  items: ActivityProvenanceItem[];
  offset: number;
  total: number;
  next_offset: number | null;
}

/** Offset is relative to the source span, not the raw activity list. */
export type ReadActivityProvenance = (
  range: ActivityProvenanceRange,
  offset: number,
  signal: AbortSignal,
) => Promise<ActivityProvenancePage>;

export interface ActivityProvenanceSource extends ActivityProvenanceRange {
  read: ReadActivityProvenance;
}

export interface ActivityPage {
  previous_cursor?: string | null;
  items: ActivityItem[];
  snapshot: number;
  total: number;
  next_cursor: string | null;
  has_more: boolean;
  sources: SourceStatus[];
  changes: Record<string, number>;
}
export interface ContentPage {
  key: string;
  version: number;
  text: string;
  next_offset: number | null;
  total: number;
  previous_version: number | null;
}

export type ArchiveBatch = {
  results: {
    flow_id: number;
    attempt_id: number;
    lifecycle: FlowLifecycle;
    archive_reason: ArchiveReason | null;
  }[];
};
