// A durable delivery: settled once, or lent again.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A delivery is lent until it is acknowledged; every other way out lends it again as the next attempt.", {
  nodes: {
    lent: [0, 1.5, "Lent", "attempt n"],
    settled: [1, 0, "Settled", "done"],
    returned: [1, 1, "Returned"],
    waiting: [1, 2, "Waiting"],
    abandoned: [1, 3, "Abandoned", ["dropped unsettled, or the", "process crashed"]],
    again: [2, 2, "Lent", "attempt n+1"],
  },
  edges: [
    ["", "lent", "consume"],
    ["lent", "settled", "ack()"],
    ["lent", "returned", "nak()"],
    ["lent", "waiting", "nak_after(delay)"],
    ["lent", "abandoned", "", { bend: "source" }],
    ["returned", "again", "at once", { bend: "target" }],
    ["waiting", "again", "after the delay"],
    ["abandoned", "again", "broker's own timeout", { bend: "target" }],
  ],
  foot: [
    "Only JetStream and Redis Streams can hold a redelivery back. Elsewhere nak_after returns the message at once",
    "and reports Unsupported.",
  ],
});
