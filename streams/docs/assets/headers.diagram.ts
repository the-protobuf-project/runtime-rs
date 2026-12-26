// Headers: merged, checked, and written the way each transport carries them.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("Stream and publish headers are merged and validated, then carried the way each transport can.", {
  nodes: {
    stream: [0, 3, "stream headers", "Stream::named(..).header(k, v)"],
    publish: [0, 4, "publish headers", "Options::default().header(k, v)"],
    merged: [1, 3.5, "merged", "a publish key wins"],
    validate: [2, 3.5, "validate"],
    kafka: [3, 0, "Kafka", "record headers"],
    nats: [3, 1, "NATS", "headers"],
    amqp: [3, 2, "RabbitMQ", "AMQP headers table"],
    redis: [3, 3, "Redis Streams", "entry fields h:key"],
    frame: [3, 4, "frame version 2", "Redis pub/sub, ZeroMQ"],
    mqtt: [3, 5, "MQTT 5 user properties", "MQTT, OPC UA PubSub"],
    refused: [3, 6, "refused", "OPC UA client/server"],
    invalid: [3, 7, "InvalidHeader", "StreamError"],
  },
  edges: [
    ["stream", "merged"],
    ["publish", "merged"],
    ["merged", "validate"],
    ["validate", "kafka", "", { bend: "source" }],
    ["validate", "nats", "", { bend: "source" }],
    ["validate", "amqp", "", { bend: "source" }],
    ["validate", "redis", "", { bend: "source" }],
    ["validate", "frame", "", { bend: "source" }],
    ["validate", "mqtt", "", { bend: "source" }],
    ["validate", "refused", "", { bend: "source" }],
    ["validate", "invalid", "invalid", { dash: true }],
  ],
  rowGap: 14,
});
