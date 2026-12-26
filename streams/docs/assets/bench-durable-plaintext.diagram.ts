// Unpaced durable, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced durable, plaintext, msg/s: the rate of each transport. Redis Streams is fastest.",
  "Unpaced durable, plaintext, msg/s",
  [
    ["NATS JetStream", 91506],
    ["Redis Streams", 196412],
    ["Kafka", 47320],
    ["RabbitMQ", 52898],
    ["MQTT", 83274],
  ],
);
