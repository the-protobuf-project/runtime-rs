// Unpaced batch, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced batch, plaintext, msg/s: the rate of each transport. NATS core is fastest.",
  "Unpaced batch, plaintext, msg/s",
  [
    ["ZeroMQ", 69734],
    ["NATS core", 1323558],
    ["NATS JetStream", 124505],
    ["Redis pub/sub", 842237],
    ["Redis Streams", 604063],
    ["Kafka", 1118949],
    ["RabbitMQ", 171349],
    ["MQTT", 220965],
    ["OPC UA client/server", 15437],
    ["OPC UA PubSub", 598420],
  ],
);
