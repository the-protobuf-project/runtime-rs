// tpp-grpc: every call to a tonic service passes the same layers, whichever
// protocol it came in on.

import { AGENTS, box, boxWidth, type Hue, INK, line, MESSAGING, svg } from "./kit/diagram.ts";

const callers: Array<[name: string, note: string, hue: Hue]> = [
  ["gRPC", "HTTP/2, socket, pipe", INK],
  ["MCP", "a hosted tool", AGENTS],
  ["REST", "HTTP/1.1, HTTP/3", INK],
  ["WebSocket", "HTTP/1.1", INK],
  ["A2A", "SDK bindings, executor", AGENTS],
];
const gateway: [string, string] = ["gateway", "generated, transcode"];
const loopback: [string, string] = ["Loopback", "in-process"];
const layers: [string, string] = ["layers", "metadata, stream, message"];
const service: [string, string] = ["service", "tonic"];

const gap = 56;
const w1 = Math.max(...callers.map(([n, o]) => boxWidth(n, o)));
const w2 = boxWidth(...gateway);
const w3 = boxWidth(...loopback);
const w4 = boxWidth(...layers);
const w5 = boxWidth(...service);
const x1 = 20;
const x2 = x1 + w1 + gap;
const x3 = x2 + w2 + gap;
const x4 = x3 + w3 + gap;
const x5 = x4 + w4 + gap;

const row = (i: number): number => 48 + i * 76;
const gatewayY = (row(2) + row(3)) / 2;

export default svg(
  x5 + w5 + 20,
  row(4) + 48,
  "gRPC, MCP, REST and WebSocket calls all pass the same layers before they reach a tonic service.",
  callers.map(([name, note, hue], i) => box(x1, row(i) - 28, w1, hue, name, note)).join("") +
    line(x1 + w1, row(0), x4 - 2, row(0)) +
    line(x1 + w1, row(1), x3 - 2, row(1)) +
    line(x1 + w1, row(2), x2 - 2, gatewayY) +
    line(x1 + w1, row(3), x2 - 2, gatewayY) +
    box(x2, gatewayY - 28, w2, MESSAGING, ...gateway) +
    line(x2 + w2, gatewayY, x3 - 2, row(1)) +
    box(x3, row(1) - 28, w3, INK, ...loopback) +
    line(x3 + w3, row(1), x4 - 2, row(0)) +
    box(x4, row(0) - 28, w4, INK, ...layers) +
    line(x4 + w4, row(0), x5 - 2, row(0)) +
    box(x5, row(0) - 28, w5, MESSAGING, ...service),
);
