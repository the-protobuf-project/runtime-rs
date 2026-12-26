// Unpaced durable, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced durable, tls, production durability, msg/s: the rate of each transport. Redis Streams is fastest.",
  "Unpaced durable, tls, production durability, msg/s",
  [
    ["NATS JetStream", 81427],
    ["Redis Streams", 134635],
    ["Kafka", 34739],
    ["RabbitMQ", 51918],
    ["MQTT", 81778],
  ],
);
