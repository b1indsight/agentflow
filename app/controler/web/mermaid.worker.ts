import { register, render } from "pele/core";
import flowchart from "pele/diagrams/flowchart";

register(flowchart);

self.onmessage = ({
  data,
}: MessageEvent<{ text: string; fontFamily: string }>) => {
  try {
    const { svg } = render(data.text, {
      fontFamily: data.fontFamily,
      responsive: false,
      images: false,
      links: false,
      limit: 50_000,
      maxEdges: 500,
    });
    self.postMessage(svg);
  } catch {
    // Parser and layout failures belong to this diagram, not the whole document.
    self.postMessage(null);
  }
};
