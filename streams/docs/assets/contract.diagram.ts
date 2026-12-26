// The traits and what each one promises.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("Streams binds a Manager, which publishes and subscribes, and may offer Durable, Positioned and Batch; the first two lend Deliveries.", {
  nodes: {
    streams: [0, 1, "Streams", ["create(Stream) Stream", "get(id) Stream", "bind(id) Manager", "update(id, Stream) Stream", "delete(id)", "list() Vec<Stream>", "close()"], MESSAGING],
    manager: [1, 1, "Manager", ["durable() Option<Durable>", "positioned() Option<Positioned>", "batch() Option<Batch>"], MESSAGING],
    publisher: [2, 0, "Publisher", ["publish(subject,", "Payload, Options) id"]],
    subscriber: [2, 1, "Subscriber", ["subscribe(subject,", "Options) Subscription"]],
    durable: [2, 2, "Durable", ["consume(subject, consumer,", "Options) Deliveries"]],
    positioned: [2, 3, "Positioned", ["consume_from(subject, consumer,", "Position, Options) Deliveries"]],
    batch: [2, 4, "Batch", ["publish_batch(subject,", "Vec<Payload>, Options) Vec<id>"]],
    delivery: [3, 2.5, "Delivery", ["message() Message", "attempt() u32", "ack(), nak()", "nak_after(Duration)", "can_delay_redelivery() bool", "max_redelivery_delay()", "Option<Duration>"]],
  },
  edges: [
    ["streams", "manager", "bind"],
    ["manager", "publisher", "", { bend: "source" }],
    ["manager", "subscriber", "", { bend: "source" }],
    ["manager", "durable", "", { bend: "source", dash: true }],
    ["manager", "positioned", "", { bend: "source", dash: true }],
    ["manager", "batch", "", { bend: "source", dash: true }],
    ["durable", "delivery", "lends", { bend: "target" }],
    ["positioned", "delivery", "lends", { bend: "target" }],
  ],
  foot: ["Solid: every manager. Dashed: an Option, present where the broker can do it."],
});
