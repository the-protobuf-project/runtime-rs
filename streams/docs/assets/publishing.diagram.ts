// A publish, from the call to the message id.

import { lanes } from "../../../docs/assets/layout.ts";

export default lanes("A publish is checked before it is sent, and returns the message id once the broker has acknowledged it.", ["your code", "Publisher", "broker"], [
  [0, 1, "publish"],
  [1, "check the subject is declared"],
  [1, "refuse options this"],
  [1, "backend cannot honour"],
  [1, "merge, validate headers"],
  [1, "frame the payload"],
  [1, 2, "send"],
  [2, 1, "acknowledgement"],
  [2, "acks=all, PubAck,"],
  [2, "confirm, PUBACK, reply"],
  [1, 0, "Ok(message id)"],
]);
