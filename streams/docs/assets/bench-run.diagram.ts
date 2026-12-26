// One benchmark run, from the generator to its result.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("One run: a generator paces the publishers, the consumers mark every sequence they decode, and the result counts what is missing.", {
  nodes: {
    generator: [0, 0, "generator", ["paced at the target,", "or unpaced"]],
    publishers: [1, 0, "publishers", ["256 single", "(512 MQTT, Kafka),", "32 batch of 500"]],
    broker: [2, 0, "broker", "10 subjects", MESSAGING],
    consumers: [3, 0, "consumers", ["subscribe, consume, or", "subscribe in a group"]],
    decode: [4, 0, "decode", ["protobuf; mark sequence", "in a bitmap"]],
    result: [5, 0, "result", ["delivered rate, p50,", "p99, lost, duplicates,", "undecodable"]],
  },
  edges: [["generator", "publishers"], ["publishers", "broker"], ["broker", "consumers"], ["consumers", "decode"], ["decode", "result"]],
});
