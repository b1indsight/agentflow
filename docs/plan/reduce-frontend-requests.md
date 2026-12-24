# Reduce console background requests

**Goal**

Reduce browser API requests to at most one third of baseline in both sustained update and idle scenarios below. Keep visible status snapshots immediate. Measure all API requests started after initial loading, including cancelled requests. Report startup and manual reads separately. This target does not predict the ratio for arbitrary traffic, especially isolated events, user writes or conversation pagination.

## Plan

### Acceptance demo

Use the [console browser fixture](../../app/controler/web/e2e/console.spec.ts) with a controlled clock, a connected stream, one board page and Flow 42 open on the overview. Start just after ready and initial reads settle. Respond to reads before the next event. Replay identical inputs on both revisions.

```ts
for (let version = 10; version < 34; version++) {
  selected = { ...selected, state_version: version, reason: "Update " + version };
  await send("flow.detail.v1", { flow_id: 42, payload: {} });
  await page.clock.runFor(500);
}
await page.clock.runFor(2000);
```

- Today each notification can start a detail read and a board read after 400 ms. Expect 48 requests before and at most 12 after, with Update 33 visible and the board current. Repeat with only the board open, expecting 24 down to at most six. These are projections. Verify actual counts and require three times the new count to be no greater than baseline.
- In a separate nine-minute visible idle run including the final tick, expect 18 reads down to six with detail open, or nine down to three on the board alone.
- Switch flows mid-window and verify no stale result or unnecessary read for the new flow. Change a direct prerequisite while waiting and verify the reason updates even at equal version. Delay a response past another event and verify the final update survives. Check failed reads retain content and recover on the next refresh.

### Cross-module interface and behavior

[Event subscription](../../app/controler/web/api.ts) continues decoding events and matching dependencies. Distinguish immediate ready/recovery from queued detail invalidation in its callback contract. Keep HTTP and SSE payloads unchanged.

[App](../../app/controler/web/App.tsx) owns scheduling. Replace the 400 ms board window and immediate automatic detail revision increments with a fixed two-second window from the first invalidation. Refresh each affected resource once per window. Preserve loaded-ID filtering, pagination priority and immediate status application. Scope pending detail work to the open flow. Do not restart the timer on later events. Keep changes arriving during reads for a follow-up without starving slow responses.

Use three-minute visible reconciliation while connected. Retain one-minute fallback during stream errors and the two-hour recovery check. Defer hidden-tab invalidations until restoration. Ready, visibility restoration, online recovery, opening a flow and explicit refresh bypass batching and cover pending work for the resources they read. Preserve source sync semantics, drafts and stale-response guards. Update the [console read contract](../../app/controler/web/README.md#L97) and related browser scenarios. No server, storage or [conversation API](../architecture/conversation-api.md) changes.

### Rejected alternatives and reasons

Changing only the minute timer leaves event bursts untouched. A trailing debounce can postpone updates indefinitely under continuous traffic. Caching by version can hide changes in dependency reasons. The fixed window adds up to two seconds of scheduling delay for isolated notifications. A silently missed event on an apparently healthy stream may wait three minutes for reconciliation.
