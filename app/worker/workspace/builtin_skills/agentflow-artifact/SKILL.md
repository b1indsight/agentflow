---
name: agentflow-artifact
description: Create, test, register and embed self-contained HTML artifacts in AgentFlow replies. Use for requested artifacts or when interaction helps explain a result.
metadata:
  always_on: true
---
# Publish an AgentFlow artifact

Use an artifact for an interactive task such as exploring an architecture, changing simulation inputs or filtering data. Prefer a short explanation or Markdown table when interaction adds little. For visual defaults see the agentflow-style-guide skill.

## Build and check

1. Create one nonempty UTF-8 `.html` or `.htm` file, at most 2 MiB, inside the current workspace. For a reply-only demo, use an ignored scratch location. Keep requested repository changes in the normal delivery workflow.
2. Inline CSS, JavaScript, SVG and data. Use data URLs for embedded images, fonts or media. The preview is an isolated iframe with `sandbox="allow-scripts"`. Avoid network calls, CDNs, parent access, storage dependencies, form submissions and popup windows. Keep secrets and private inputs out of the file, including its source.
3. Give it a useful initial state. Rerunning or switching to source resets in-memory state. Test the interaction offline in a sandboxed frame when available, check file size and disclose any checks you could not run.

## Register and reply

Call the Flow tool `register_artifact` with a workspace-relative path, for example `{"path":"dist/demo.html"}`. Ordinary file registration gives a static preview. If the tool is unavailable or registration fails, report the issue and omit the embed until registration succeeds.

Use the exact returned `artifact_ref` as the Markdown destination in the user-facing reply. Replace the placeholder below with the entire value, including its single `artifact:` prefix. Put the plain link alone in its paragraph, outside code fences, lists and quotes.

```markdown
Select a node to inspect its dependencies.

[Dependency explorer](ARTIFACT_REF)
```

An inline link in a sentence opens the file pane on demand. A reference belongs to this Flow and points to a snapshot on its Worker. After editing, register again and use the new reference. Never invent an ID or reuse one from another Flow.
