// A TOOL, not a check: THE TEST FLOOR (src/ui/views/LiveGame/court3d/floor)
// played from a real possession's start, written out as a game tape for
// nba/draw.py and the measures. Skipped unless asked:
//
//   FLOOR_START=/dir/start.json FLOOR_OUT=/dir/floor.json npx vitest run \
//     --project basketball tools/court3d-tape/floor.test.ts
//
// (A start comes from a real game's tracking: the spots, paces, who has it,
// who screens and who guards whom.)
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import {
	play,
	setUp,
	type Start,
	tape,
} from "../../src/ui/views/LiveGame/court3d/floor/floor.ts";

test.skipIf(!process.env.FLOOR_START)("the test floor", () => {
	const st = JSON.parse(
		readFileSync(process.env.FLOOR_START!, "utf8"),
	) as Start;
	const w = setUp(st, Number(process.env.FLOOR_SEED ?? 1));
	const frames = play(w, Number(process.env.FLOOR_MOST ?? 10));
	const out = tape(w, frames, "floor");
	writeFileSync(process.env.FLOOR_OUT!, JSON.stringify(out));
	console.log(w.over, w.notes.join("\n"), frames.length);
});
