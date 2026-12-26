/** Charts from the diagram kit's colours and type: bars, and a matrix. */

import { MESSAGING, svg, text } from "./kit/diagram.ts";

const round = (value: number): number => Math.round(value * 10) / 10;

/** Draws a horizontal bar for each value, with the value at its end. */
export function bars(
  label: string,
  title: string,
  values: Array<[name: string, value: number]>,
  options: { format?: (value: number) => string; mark?: number } = {},
): string {
  const format = options.format ?? ((value: number) => value.toLocaleString("en-US"));
  const [start, full, step] = [190, 560, 30];
  const most = Math.max(options.mark ?? 0, ...values.map(([, value]) => value));
  const top = 56;
  const height = top + values.length * step + 14;
  const length = (value: number): number => round((value / most) * full);
  // A number that would sit on the line goes past it.
  const after = (value: number): number => Math.max(length(value), length(options.mark ?? 0)) + 8;
  const rows = values.map(([name, value], i) => {
    const y = top + i * step;
    return (
      text(start - 12, y + 14, name, "name", "end") +
      '<rect fill="' + MESSAGING + '" x="' + start + '" y="' + y + '" width="' + Math.max(1, length(value)) + '" height="18"/>' +
      text(start + after(value), y + 14, format(value), "label", "start")
    );
  });
  const mark =
    options.mark === undefined
      ? ""
      : '<path class="ln dash" d="M' + (start + length(options.mark)) + " " + (top - 8) + "V" + (height - 10) + '"/>';
  return svg(start + full + 90, height, label, text(20, 30, title, "note", "start") + rows.join("") + mark);
}

/** Draws which row has which column, a square for each. */
export function matrix(label: string, columns: string[], rows: Array<[name: string, has: string[]]>): string {
  const [start, cell, step] = [190, 104, 32];
  const top = 62;
  const width = start + columns.length * cell + 10;
  const head = columns.map((name, c) => {
    const words = name.split("|");
    return words.map((word, i) => text(start + c * cell + cell / 2, 28 + i * 16, word)).join("");
  });
  const body = rows.map(([name, has], r) => {
    const y = top + r * step;
    const unknown = has.filter((id) => !columns.some((column) => column.replace("|", " ") === id));
    if (unknown.length) throw new Error(name + " has an unknown column: " + unknown.join(", "));
    return (
      (r % 2 === 0 ? '<rect class="zone" style="stroke:none" x="10" y="' + y + '" width="' + (width - 20) + '" height="' + step + '"/>' : "") +
      text(24, y + 21, name, "name", "start") +
      columns
        .map((column, c) =>
          has.includes(column.replace("|", " "))
            ? '<rect fill="' + MESSAGING + '" x="' + (start + c * cell + cell / 2 - 7) + '" y="' + (y + 9) + '" width="14" height="14"/>'
            : "",
        )
        .join("")
    );
  });
  return svg(width, top + rows.length * step + 14, label, head.join("") + body.join(""));
}
