import { useLayoutEffect, useRef } from "react";

export const minPaneWidth = 480;

/** Keep the same text through the whole drag, even when a single long row wraps repeatedly. */
function captureReadingPositions(divider: HTMLElement) {
  const positions = [];
  for (const root of divider.parentElement!.querySelectorAll<HTMLElement>(
    "[data-scroll-root]",
  )) {
    if (!root.scrollTop || !root.clientWidth) continue;
    const rect = root.getBoundingClientRect();
    const x = rect.left + rect.width / 4;
    const toolbar = root.querySelector(".file-toolbar, .diff-review-controls");
    const toolbarBottom = toolbar?.getBoundingClientRect().bottom ?? rect.top;
    // Only the file currently pinned under the review controls obscures the reading line.
    const header = document
      .elementFromPoint(x, toolbarBottom + 1)
      ?.closest(".workspace-diff-header");
    const pinned = header && root.contains(header) ? header : toolbar;
    const top = pinned?.getBoundingClientRect().bottom ?? rect.top;
    const y = top + 10;
    const caret = document.caretPositionFromPoint?.(x, y);
    const target = document.elementFromPoint(x, y);
    if (!target || !root.contains(target)) continue;
    let anchor: Range | Element = target;
    if (
      caret &&
      caret.offsetNode instanceof Text &&
      root.contains(caret.offsetNode)
    ) {
      const range = document.createRange();
      range.setStart(caret.offsetNode, caret.offset);
      range.collapse(true);
      const line = range.getBoundingClientRect();
      // A hit in the line spacing can resolve to text whose glyphs start just below the point.
      if (line.top <= y + line.height / 2 && line.bottom >= top) anchor = range;
    }
    positions.push({
      root,
      anchor,
      pinned,
      offset: anchor.getBoundingClientRect().top - top,
      width: root.clientWidth,
    });
  }
  return positions;
}

/** Redistribute the space above the minimum between two adjacent tracks. */
export function PaneDivider({
  index,
  widths,
  onResize,
}: {
  index: number;
  widths: number[];
  onResize: (shares: number[]) => void;
}) {
  const drag = useRef<{ id: number; x: number; widths: number[] } | null>(null);

  const positions = useRef<ReturnType<typeof captureReadingPositions>>([]);
  useLayoutEffect(() => {
    for (const position of positions.current) {
      const { root, anchor, pinned, offset } = position;
      if (
        root.clientWidth === position.width ||
        !anchor.getClientRects().length
      )
        continue;
      position.width = root.clientWidth;
      // Wrapping a sticky filename moves the top of the readable area.
      const top =
        pinned?.getBoundingClientRect().bottom ??
        root.getBoundingClientRect().top;
      root.scrollTop += anchor.getBoundingClientRect().top - top - offset;
      root.dispatchEvent(new Event("paneresize"));
    }
    if (!drag.current) positions.current = [];
  }, [widths]);

  function resize(tracks: number[], delta: number) {
    const extra = tracks.map((width) => Math.max(0, width - minPaneWidth));
    const total = extra.reduce((sum, width) => sum + width, 0);
    if (!total) return;
    const shift = Math.max(-extra[index], Math.min(delta, extra[index + 1]));
    extra[index] += shift;
    extra[index + 1] -= shift;
    onResize(extra.map((width) => width / total));
  }
  return (
    <div
      className="pane-divider"
      style={{ gridColumn: `${index + 1} / span 1` }}
      role="separator"
      aria-orientation="vertical"
      aria-valuemin={minPaneWidth}
      aria-valuemax={Math.round(
        widths[index] + widths[index + 1] - minPaneWidth,
      )}
      aria-valuenow={Math.round(widths[index])}
      aria-valuetext={`${Math.round(widths[index])} 像素`}
      tabIndex={0}
      aria-label={`调整第 ${index + 1} 栏宽度`}
      onPointerDown={(event) => {
        if (!event.isPrimary || event.button !== 0 || drag.current) return;
        positions.current = captureReadingPositions(event.currentTarget);
        drag.current = {
          id: event.pointerId,
          x: event.clientX,
          widths,
        };
        event.currentTarget.setPointerCapture(event.pointerId);
      }}
      onPointerMove={(event) => {
        const start = drag.current;
        if (start?.id === event.pointerId)
          resize(start.widths, event.clientX - start.x);
      }}
      onLostPointerCapture={(event) => {
        if (drag.current?.id === event.pointerId) {
          drag.current = null;
          positions.current = [];
        }
      }}
      onKeyDown={(event) => {
        if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey)
          return;
        if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
        event.preventDefault();
        positions.current = captureReadingPositions(event.currentTarget);
        resize(widths, event.key === "ArrowLeft" ? -16 : 16);
      }}
    />
  );
}
