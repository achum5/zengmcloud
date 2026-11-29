// A TOOL, not a check: THE TEST FLOOR (src/ui/views/LiveGame/court3d/floor)
// played from a real possession's start, written out as a game tape for
// nba/draw.py and the measures. Skipped unless asked:
//
//   FLOOR_START=/dir/start.json FLOOR_OUT=/dir/floor.json npx vitest run \
//     --project basketball tools/court3d-tape/floor.test.ts
//
// (A start comes from a real game's tracking: the spots, paces, who has it,
// who screens and who guards whom.) FLOOR_RESULT='{"t":5,"shooter":...,
// "kind":"mid","made":true}' has the coach play it to the engine's result.
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { stage } from "../../src/ui/views/LiveGame/court3d/floor/coach.ts";
import {
	play,
	setUp,
	type Start,
	tape,
} from "../../src/ui/views/LiveGame/court3d/floor/floor.ts";
import type { Result } from "../../src/ui/views/LiveGame/court3d/floor/world.ts";

test.skipIf(!process.env.FLOOR_START)("the test floor", () => {
	const st = JSON.parse(
		readFileSync(process.env.FLOOR_START!, "utf8"),
	) as Start;
	const seed = Number(process.env.FLOOR_SEED ?? 1);
	// With the engine's word on how it ends (FLOOR_RESULT, a Result as
	// JSON), the coach stages it to that; without, it plays out free.
	const result = process.env.FLOOR_RESULT
		? (JSON.parse(process.env.FLOOR_RESULT) as Result)
		: undefined;
	let w;
	let frames;
	if (result) {
		const staged = stage(st, seed, result);
		({ w, frames } = staged);
		w.notes.push(
			`tempo ${staged.tries.map((t) => `${t.goAt.toFixed(2)}->${t.shot.toFixed(2)}`).join(" ")}`,
		);
	} else {
		w = setUp(st, seed);
		frames = play(w, Number(process.env.FLOOR_MOST ?? 10));
	}
	const out = tape(w, frames, "floor");
	writeFileSync(process.env.FLOOR_OUT!, JSON.stringify(out));
});
