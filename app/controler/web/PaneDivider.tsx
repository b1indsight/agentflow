import { useRef } from "react";

export const minPaneWidth = 480;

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
        if (drag.current?.id === event.pointerId) drag.current = null;
      }}
      onKeyDown={(event) => {
        if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey)
          return;
        if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
        event.preventDefault();
        resize(widths, event.key === "ArrowLeft" ? -16 : 16);
      }}
    />
  );
}
