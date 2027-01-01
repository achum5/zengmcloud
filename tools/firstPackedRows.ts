// Made src/common/packedRow/firstRows.ts, once: the rows that every packed row
// of format 1 is told apart from. NOT TO BE RUN AGAIN FOR THAT FORMAT: with
// other first rows, no row packed so far could be read.
//
// Usage: node tools/firstPackedRows.ts rows.ndjson (a row a line)

import fs from "node:fs";
import { bytesToBase64 } from "../src/common/base64.ts";
import { startWriting, written } from "../src/common/packedRow/coder.ts";
import {
	tellFirst,
	tellLater,
	unlearn,
} from "../src/common/packedRow/values.ts";

const OUTPUT = "src/common/packedRow/firstRows.ts";

const [input] = process.argv.slice(2);
if (!input) {
	throw new Error("Usage: node tools/firstPackedRows.ts rows.ndjson");
}

unlearn();
const rows = fs
	.readFileSync(input, "utf8")
	.split("\n")
	.filter(Boolean)
	.map((text) => {
		startWriting();
		tellLater(tellFirst(JSON.parse(text)).later);
		return bytesToBase64(written(0));
	});

fs.writeFileSync(
	OUTPUT,
	`// The rows every packed row is told apart from (packRow.ts): a replay's first
// events, a pro game's box score and a college game's, from a league of random
// players. Made by tools/firstPackedRows.ts. NEVER TO BE CHANGED: no row packed
// so far could be read any more.
export const FIRST_ROWS = [
${rows.map((row) => `\t"${row}",`).join("\n")}
];
`,
);
console.log(rows.map((row) => row.length));
