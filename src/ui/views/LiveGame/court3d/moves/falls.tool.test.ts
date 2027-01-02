// A TOOL, not part of the game: men losing their feet, from game film, put
// into the game's language ahead (fallBake.ts) and written to falls.data.ts.
// The filmed men themselves - 19 joints a frame, where they were on the
// floor (feet, y up) - are kept in tools/court3d-falls/film.json.gz (joint
// numbers only, never film). "shoved", "seat", "back", "legsUp", "side",
// "sat", "caught" and "belly" are off the film of the 2025 NBA Cup final, a fall
// that is not seen whole joined to another man's getting up. Those who go down
// flat ("dive", "over", "flat"), the two
// of "pulls" and the end of "laps" (one pulls the other up), and "row" are put
// together from Carnegie Mellon University's motion capture library
// (mocap.cs.cmu.edu, funded by NSF EIA-0196217). Skipped unless asked for:
//
//   BAKE_FALLS=1 npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/moves/falls.tool.test.ts
//
// (BAKE_FALLS=seat,back: those alone, the rest kept as they are.)
import { expect, test } from "vitest";
import { fallOf } from "./fallBake.ts";
import { FALLS } from "./falls.data.ts";
import { packFall } from "./falls.ts";
import { measured, moveOf } from "./library.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const env =
	(
		globalThis as {
			process?: { env: Record<string, string | undefined> };
		}
	).process?.env ?? {};

// (Those who go down flat.)
const LAID = new Set([
	"dive",
	"over",
	"flat",
	"shoved",
	"seat",
	"back",
	"legsUp",
	"belly",
	"side",
	"sat",
]);

test.skipIf(!env.BAKE_FALLS)(
	"put the filmed falls into the game's language",
	{ timeout: 300_000 },
	async () => {
		const { readFileSync, writeFileSync } = await importNode("node:fs");
		const { gunzipSync } = await importNode("node:zlib");
		const film = JSON.parse(
			gunzipSync(readFileSync("tools/court3d-falls/film.json.gz")).toString(),
		) as Record<string, Record<string, [number, number, number]>[]>;
		const only = env.BAKE_FALLS === "1" ? [] : env.BAKE_FALLS!.split(",");
		const packed = Object.entries(film).map(([name, frames]) => {
			const kept = FALLS.find((f) => f.name === name);
			if (kept && only.length > 0 && !only.includes(name)) {
				return kept;
			}
			const { leg } = measured(frames);
			const m = moveOf(name, "fall", 29.97, frames, leg, 0.28);
			const { fall, off, slip } = fallOf(m, leg, LAID.has(name));
			console.log(name, "off by", off.toFixed(2), "slips", slip.toFixed(3));
			expect(off).toBeLessThan(0.8);
			// (Most of it the filmed man's own sliding, as much longer as our legs are
			// than his.)
			expect.soft(slip).toBeLessThan(0.055);
			return packFall(fall);
		});
		writeFileSync(
			"src/ui/views/LiveGame/court3d/moves/falls.data.ts",
			`// Written by falls.tool.test.ts: see falls.ts.\nexport const FALLS: {\n\tname: string;\n\tfps: number;\n\tat: number[];\n\trows: string;\n}[] = [\n${packed
				.map(
					(p) =>
						`\t{\n\t\tname: ${JSON.stringify(p.name)},\n\t\tfps: ${p.fps},\n\t\t// prettier-ignore\n\t\tat: [${p.at.join(", ")}],\n\t\trows:\n\t\t\t"${p.rows}",\n\t},`,
				)
				.join("\n")}\n];\n`,
		);
	},
);
