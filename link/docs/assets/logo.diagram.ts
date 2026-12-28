// The mark of Link: two lanes side by side. A request goes one way, and the reply comes back.

import { AGENTS, bar, DATA, logo, MESSAGING, SOURCE } from "./kit/diagram.ts";

const long = 138;
const short = 64;
const thick = 54;
const gap = 18;
const left = 128 - (long + gap + short) / 2;
const top = 128 - gap / 2 - thick;
const bottom = 128 + gap / 2;

export default logo(
  "Link",
  bar(left, top, long, thick, SOURCE, -45) +
    bar(left + long + gap, top, short, thick, AGENTS, -45) +
    bar(left, bottom, short, thick, DATA, -45) +
    bar(left + short + gap, bottom, long, thick, MESSAGING, -45),
);
