// The life of a stream.

import { flow } from "../../../docs/assets/layout.ts";

export default flow("A stream is declared by create, bound any number of times, and gone after delete.", {
  nodes: {
    declared: [0, 0, "Declared", ["subjects fixed at create;", "update(id, Stream) stays here"]],
    bound: [1, 0, "Bound", "any number of managers"],
    deleted: [2, 0, "Deleted", ["get, bind, update and", "delete return NotFound"]],
  },
  edges: [
    ["", "declared", "create(Stream)"],
    ["declared", "bound", "bind(id)"],
    ["bound", "deleted", "delete(id)"],
    ["declared", "deleted", "delete(id)", { via: "top" }],
    ["bound", "declared", "managers dropped", { via: "bottom" }],
  ],
  foot: ["A stream's headers are the defaults of what is published on it. get and list return it."],
});
