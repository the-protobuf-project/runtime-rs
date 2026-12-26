// What a backend does with a setting it may not support.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A setting that changes what a call means is honoured or refused; any other is ignored where it cannot be honoured.", {
  nodes: {
    setting: [0, 0, "a setting", "on Options"],
    means: [1, 0, "changes the call?", "what the call means"],
    can: [2, 0, "can honour it?", "the backend"],
    honoured: [3, 0, "honoured"],
    ignored: [1, 1, "ignored", ["where the backend", "cannot honour it"]],
    unsupported: [2, 1, "Unsupported", ["a StreamError that", "names the reason"]],
  },
  edges: [
    ["setting", "means"],
    ["means", "can", "yes"],
    ["can", "honoured", "yes"],
    ["means", "ignored", "no"],
    ["can", "unsupported", "no"],
  ],
  rowGap: 44,
  foot: ["Changes the call: ttl, group, expires, retain, id on a batch. Does not: prefetch, partition_key."],
});
