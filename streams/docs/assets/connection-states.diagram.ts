// The life of a connection.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A lost connection comes back within the client's retry window, or fails.", {
  nodes: {
    connected: [0, 0, "Connected"],
    reconnecting: [1, 0, "Reconnecting", ["broker restarted", "or network lost"]],
    failed: [2, 0, "Failed"],
    closed: [0, 1, "Closed", "by its owner"],
  },
  edges: [
    ["", "connected", "connect"],
    ["connected", "reconnecting", "connection lost"],
    ["reconnecting", "failed", "gave up"],
    ["reconnecting", "connected", "back within the retry window", { via: "top" }],
    ["connected", "closed", "close"],
  ],
  rowGap: 44,
  foot: [
    "Durable consumers resume from the position the broker kept.",
    "Plain subscriptions may have missed messages.",
  ],
});
