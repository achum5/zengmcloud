// A TOOL, not a check: the same game staged by two JavaScript engines - V8
// (Chrome, Android, node) and JavaScriptCore (Safari, every iPhone browser,
// bun) - staged to the bit the same, part by part, and the picture of it
// (drawn in each engine's own sines and cosines) the same to within an inch
// (a real game, 2026-12-01: 98% of it to the bit, and nowhere more than
// half an inch apart). Run after a change to the 3D staging or the shared
// math (see court3d/sameMath.ts); skipped unless asked (sameGame.test.ts
// checks a period of a real game this way wherever bun is installed):
//
//   SAME_ENGINES=node,bun SAME_GAME=/tmp/games/real_11.json \
//     npx vitest run --project basketball tools/court3d-tape/sameEngines.test.ts
//
// (A game from realGames.test.ts. SAME_POSSESSION=1: with the possession sim
// on. SAME_OUT=<dir>: where each engine's prints and picture go.)
import { tmpdir } from "node:os";
import process from "node:process";
import { assert, test } from "vitest";
import {
	bundleSameEngines,
	enginesApart,
	stageInEngines,
} from "./sameEnginesRun.ts";

const ENGINES = process.env.SAME_ENGINES?.split(",") ?? [];

test.skipIf(ENGINES.length < 2 || !process.env.SAME_GAME)(
	"the same game in every engine",
	async () => {
		const out = process.env.SAME_OUT ?? `${tmpdir()}/same-engines`;
		const script = await bundleSameEngines(out);
		const runs = await stageInEngines(ENGINES, script, process.env.SAME_GAME!, {
			out,
			possession: !!process.env.SAME_POSSESSION,
		});
		const [first, ...rest] = runs;
		for (const r of runs) {
			console.log(`${r.engine}: staged in ${(r.ms / 1000).toFixed(1)} s`);
		}
		for (const r of rest) {
			const { parted, worst, worstAt } = enginesApart(first!, r);
			console.log(
				`${first!.engine} vs ${r.engine}: ${parted.length} staged pieces apart; the picture at most ${worst.toExponential(2)} ft apart (${worstAt || "nowhere"})`,
			);
			assert.deepEqual(parted, [], `${first!.engine} vs ${r.engine}`);
			assert.isBelow(worst, 1 / 12, worstAt);
		}
	},
	1_800_000,
);
