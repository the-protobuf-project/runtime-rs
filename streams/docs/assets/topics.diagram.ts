// What a generated topic is made of, and what it gives.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("A static TopicSpec and a Manager make a Topic, which gives a typed publisher, subscriber and consumer.", {
  nodes: {
    spec: [0, 0, "TopicSpec<T>", ["static: subject, consumer, group,", "headers, header_fields, partition_key,", "expiry, retain, prefetch, batch"]],
    manager: [0, 2, "Arc<dyn Manager>", "", MESSAGING],
    topic: [1, 1, "Topic<T, C>"],
    publisher: [2, 0, "Publisher", ["publish, publish_with,", "publish_batch"]],
    subscriber: [2, 1, "Subscriber", ["subscribe,", "subscribe_with"]],
    consumer: [2, 2, "Consumer", ["consume,", "consume_from"]],
    sink: [3, 0, "BatchSink", "by BatchPolicy"],
    delivery: [3, 2, "Delivery<T>", ["message, raw, attempt,", "ack, nak, nak_after"]],
  },
  edges: [
    ["spec", "topic"],
    ["manager", "topic"],
    ["topic", "publisher"],
    ["topic", "subscriber"],
    ["topic", "consumer"],
    ["publisher", "sink"],
    ["consumer", "delivery"],
  ],
});
