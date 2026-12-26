// Where the harness, the broker and its own tool run.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("The harness and the broker's own tool reach the broker container through the same port forward.", {
  nodes: {
    harness: [0, 0, "throughput harness"],
    forward: [1, 0, "port forward", "127.0.0.1 only"],
    broker: [2, 0, "broker container", "", MESSAGING],
    tool: [1, 1, "broker's own tool", "via host.docker.internal"],
  },
  edges: [["harness", "forward"], ["forward", "broker"], ["tool", "forward"]],
  zones: [["macOS host", "harness"], ["Docker Desktop VM", "forward", "broker", "tool"]],
});
