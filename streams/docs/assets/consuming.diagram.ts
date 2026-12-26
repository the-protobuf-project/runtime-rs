// A durable consumer: the work done, or worth retrying.

import { lanes } from "../../../docs/assets/layout.ts";

export default lanes("A delivery is settled by ack once the work is done, or returned by nak and delivered again.", ["your code", "Deliveries", "broker"], [
  [0, 1, "consume"],
  [1, 2, 'join as "billing"'],
  [2, 1, "message, attempt 1"],
  [1, 0, "Delivery"],
  [0, "do the work"],
  [0, "if it is done:"],
  [0, 1, "ack()"],
  [1, 2, "settle"],
  [0, "if it is worth retrying:"],
  [0, 1, "nak() or nak_after(5 s)", { dash: true }],
  [1, 2, "return for redelivery", { dash: true }],
  [2, 1, "message, attempt 2", { dash: true }],
]);
