// The life of a subscription.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A subscription is active before subscribe returns, and ends when it is dropped or the connection is lost.", {
  nodes: {
    attaching: [0, 0, "Attaching"],
    active: [1, 0, "Active", "messages are delivered"],
    refused: [1, 1, "Refused", ["unknown subject or", "unsupported option"]],
    released: [2, 0, "Released", "server-side state removed"],
    ended: [2, 1, "Ended"],
  },
  edges: [
    ["", "attaching", "subscribe"],
    ["attaching", "active", "broker confirmed"],
    ["attaching", "refused", "refused"],
    ["active", "released", "Subscription dropped"],
    ["active", "ended", "connection lost"],
  ],
  foot: ["It is active before subscribe returns, so a publish right after it is delivered."],
});
