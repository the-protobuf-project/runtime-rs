// The order of the layers around a publisher.

import { MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("Logging is outermost, then telemetry, then retry, which keeps the same id on each attempt.", {
  nodes: {
    view: [0, 0, "typed view"],
    logging: [1, 0, "logging", "outermost"],
    telemetry: [2, 0, "telemetry"],
    retry: [3, 0, "retry", "same id each attempt"],
    publisher: [4, 0, "Publisher", "the provider's"],
    broker: [5, 0, "broker", "", MESSAGING],
  },
  edges: [["view", "logging"], ["logging", "telemetry"], ["telemetry", "retry"], ["retry", "publisher"], ["publisher", "broker"]],
});
