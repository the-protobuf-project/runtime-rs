// Unpaced batch, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced batch, tls, production durability, msg/s: the rate of each transport. NATS core is fastest.",
  "Unpaced batch, tls, production durability, msg/s",
  [
    ["NATS core", 1467284],
    ["NATS JetStream", 124999],
    ["Redis pub/sub", 702615],
    ["Redis Streams", 478005],
    ["Kafka", 585783],
    ["RabbitMQ", 173770],
    ["MQTT", 111480],
    ["OPC UA client/server", 13640],
    ["OPC UA PubSub", 589328],
  ],
);
