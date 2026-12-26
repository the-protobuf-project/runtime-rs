// How a run is judged.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A run holds when it completes, loses nothing, and delivers at least 95% of its target; anything else is missed.", {
  nodes: {
    publishing: [0, 0, "Publishing"],
    draining: [1, 0, "Draining"],
    failed: [1, 2, "Failed"],
    complete: [2, 0, "Complete"],
    timedOut: [2, 1, "TimedOut"],
    held: [3, 0, "Held", ["nothing lost or undecodable,", "at least 95% of the target"]],
    missed: [3, 1, "Missed", "below 95%, or not complete"],
  },
  edges: [
    ["publishing", "draining", "all published"],
    ["publishing", "failed", "publish error"],
    ["draining", "complete", "every sequence seen"],
    ["draining", "timedOut", "timeout"],
    ["complete", "held"],
    ["complete", "missed"],
    ["timedOut", "missed"],
    ["failed", "missed", "", { bend: "target" }],
  ],
});
