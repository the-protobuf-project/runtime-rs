// Unpaced fanout, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced fanout, tls, production durability, msg/s: the rate of each transport. NATS core is fastest.",
  "Unpaced fanout, tls, production durability, msg/s",
  [
    ["NATS core", 404669],
    ["NATS JetStream", 91627],
    ["Redis pub/sub", 75432],
    ["Redis Streams", 177259],
    ["Kafka", 53147],
    ["RabbitMQ", 94074],
    ["MQTT", 73652],
    ["OPC UA client/server", 13672],
    ["OPC UA PubSub", 82359],
  ],
);
