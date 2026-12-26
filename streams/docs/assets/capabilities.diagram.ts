// Which transport can do what.

import { matrix } from "../../../docs/assets/chart.ts";

export default matrix(
  "What each transport of a stream provider can do.",
  ["Publish and|subscribe","Durable|consumers","Replay","Batch","Headers","Expiry","Delayed|redelivery","Retained|last value"],
  [
    ["Kafka", ["Publish and subscribe","Durable consumers","Replay","Batch","Headers"]],
    ["NATS core", ["Publish and subscribe","Batch","Headers"]],
    ["NATS JetStream", ["Publish and subscribe","Durable consumers","Replay","Batch","Headers","Expiry","Delayed redelivery"]],
    ["RabbitMQ", ["Publish and subscribe","Durable consumers","Batch","Headers","Expiry"]],
    ["Redis pub/sub", ["Publish and subscribe","Batch","Headers"]],
    ["Redis Streams", ["Publish and subscribe","Durable consumers","Replay","Batch","Headers","Delayed redelivery"]],
    ["MQTT", ["Publish and subscribe","Durable consumers","Batch","Headers","Expiry","Retained last value"]],
    ["ZeroMQ", ["Publish and subscribe","Batch","Headers"]],
    ["OPC UA client/server", ["Publish and subscribe","Batch"]],
    ["OPC UA PubSub", ["Publish and subscribe","Batch","Headers","Expiry"]],
  ],
);
