// A value on its way through the broker, and back.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("A codec turns your value into a payload, a frame carries it through the broker, and the message decodes back into your value.", {
  nodes: {
    value: [0, 0, "your value"],
    opcua: [0, 2, "OPC UA DataValue"],
    payload: [1, 0, "Payload", "bytes and codec name"],
    v1: [2, 0, "runtime-go frame v1"],
    v2: [2, 1, "frame v2", ["with headers: Redis", "pub/sub and ZeroMQ"]],
    native: [2, 2, "native OPC UA value", "binary or Part 14 JSON"],
    broker: [3, 1, "broker", "", MESSAGING],
    message: [3, 3, "Message", ["id, subject, codec,", "headers, data"]],
    back: [2, 3, "your value"],
  },
  edges: [
    ["value", "payload", "codec"],
    ["payload", "v1"],
    ["payload", "v2"],
    ["opcua", "native", "OpcUaValue"],
    ["v1", "broker"],
    ["v2", "broker"],
    ["native", "broker"],
    ["broker", "message"],
    ["message", "back", "decode(codec)"],
  ],
  foot: ["The codec is Json, Protobuf or your own."],
});
