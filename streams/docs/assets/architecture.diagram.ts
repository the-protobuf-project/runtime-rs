// Your code asks a provider for a stream, and the manager of that stream for what it can do.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("A provider binds a stream to a manager, which publishes and subscribes, and also offers what its broker can do.", {
  nodes: {
    app: [0, 2, "your code"],
    provider: [1, 2, "Streams", ["a provider: create, get,", "list, update, delete"], MESSAGING],
    manager: [2, 2, "Manager", "one stream", MESSAGING],
    publisher: [3, 0, "Publisher", "publish"],
    subscriber: [3, 1, "Subscriber", "subscribe"],
    durable: [3, 2, "Durable", "consume, ack, nak"],
    positioned: [3, 3, "Positioned", "consume_from"],
    batch: [3, 4, "Batch", "publish_batch"],
    client: [1, 5, "broker client", "you built and own it"],
    broker: [2, 5, "broker", "or server"],
  },
  edges: [
    ["app", "provider"],
    ["provider", "manager", "bind(stream id)"],
    ["manager", "publisher", "", { bend: "source" }],
    ["manager", "subscriber", "", { bend: "source" }],
    ["manager", "durable", "as_durable", { dash: true }],
    ["manager", "positioned", "as_positioned", { dash: true }],
    ["manager", "batch", "as_batch", { dash: true }],
    ["provider", "client"],
    ["client", "broker"],
  ],
  foot: ["Dashed: offered only where the broker can do it."],
});
