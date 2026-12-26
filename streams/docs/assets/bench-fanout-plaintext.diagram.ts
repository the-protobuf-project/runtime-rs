// Unpaced fanout, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced fanout, plaintext, msg/s: the rate of each transport. ZeroMQ is fastest.",
  "Unpaced fanout, plaintext, msg/s",
  [
    ["ZeroMQ", 633400],
    ["NATS core", 450359],
    ["NATS JetStream", 97964],
    ["Redis pub/sub", 174196],
    ["Redis Streams", 212857],
    ["Kafka", 69512],
    ["RabbitMQ", 97895],
    ["MQTT", 96232],
    ["OPC UA client/server", 15083],
    ["OPC UA PubSub", 70434],
  ],
);
