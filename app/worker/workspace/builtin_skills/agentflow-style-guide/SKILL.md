---
name: agentflow-style-guide
description: Style interactive HTML artifacts for the AgentFlow conversation preview and expanded file pane. Apply when designing or reviewing an artifact UI.
metadata:
  always_on: true
---
# AgentFlow artifact style guide

Use the user's visual direction first. For an artifact that demonstrates an existing product, match that product. Otherwise use the following defaults. Keep these defaults scoped to the artifact, leaving unrelated project interfaces alone.

## Design for both views

- Start with the diagram, result or working control. The host already shows the title and provides source, rerun and expand actions. Avoid a second toolbar for those actions.
- The inline frame is at most 360 CSS pixels tall and may be shorter. Put the main interaction and its effect together near the top. Let secondary details scroll into view. The same document should use extra room when opened in the file pane.
- Lay out against the frame width. At phone widths wrap controls, shorten labels or reflow the diagram. Keep wide tables and dense diagrams scrollable within their region. Preserve readable text and visible focus outlines.

## Match the console

The sandbox has its own styles. Define the colors you use locally, for example:

```css
:root {
  --bg: #f5f7f9;
  --paper: #fff;
  --ink: #26333f;
  --line: #e2e8ee;
  --accent: #526f89;
  --wash: #edf2f6;
  --selected: #e1eaf2;
}
```

- Use white content surfaces, square controls, 1px separators and 8–16px spacing. Reserve mist blue for primary actions, selection and focus. Pair meaningful colors with text, icons or distinct line styles.
- Use system fonts, roughly 16px for body text, 14px for controls and 12–13px for secondary labels. Use monospace for code. Prefer inline SVG with a viewBox for diagrams. Label edges with their direction or purpose.
- Use native controls, accessible names for icon buttons, visible keyboard focus and distinct selected states. Let users pause animations and respect reduced motion.

Check a narrow preview and a wider pane with real labels and data. Exercise keyboard navigation and the primary interaction. Check that labels, controls and feedback remain visible after a state change.
