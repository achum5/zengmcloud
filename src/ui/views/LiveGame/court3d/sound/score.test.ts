import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "../camera.ts";
import { COURT3D_SPEEDS } from "../setting.ts";
import { compile } from "../testGame.ts";
import { SoundScorer } from "./score.ts";

// The game's sounds put down over a stretch of it, played at `rate` times
// real time: how many of each, and their paces.
const heardAt = (rate: number) => {
	const { tl } = compile("sound", 60);
	const scorer = new SoundScorer({ playoffs: false, full: 1 });
	const cam = makeCamera({ x: 47, y: 25, width: 60 }, 1280, 720, MAIN_RIG);
	const kinds = new Map<string, number>();
	const paces = new Set<number>();
	for (let t = 0; t < tl.end; t += (1000 / 60) * rate) {
		const sc = scorer.frame(tl, t, rate, true, cam);
		for (const h of sc.heard.slice(0, sc.n)) {
			kinds.set(h.slot, (kinds.get(h.slot) ?? 0) + 1);
			paces.add(h.pace);
		}
	}
	return { kinds, paces };
};

describe("game sound at the viewer's speed", () => {
	test("every speed a viewer picks has the dribbles and the catches, at its pace", () => {
		const real = heardAt(1);
		for (const speed of COURT3D_SPEEDS) {
			const { kinds, paces } = speed === 1 ? real : heardAt(speed);
			for (const kind of ["dribble", "catch"]) {
				assert.isAbove(
					kinds.get(kind) ?? 0,
					(real.kinds.get(kind) ?? 0) * 0.9,
					`${kind} at ${speed}x`,
				);
			}
			assert.deepEqual([...paces], [speed], `${speed}x`);
		}
	}, 120_000);

	test("dead time run through fast: no dribbles", () => {
		const { kinds } = heardAt(3);
		assert.strictEqual(kinds.get("dribble") ?? 0, 0);
	}, 60_000);
});

describe("game sound on a device that takes a while to get it out", () => {
	test("each sound put down that much sooner, for the same moment", () => {
		const { tl } = compile("sound", 30);
		const cam = makeCamera({ x: 47, y: 25, width: 60 }, 1280, 720, MAIN_RIG);
		// (When each is to be heard, and how long before that it was put down:
		// ms.)
		const put = (late: number) => {
			const scorer = new SoundScorer({ playoffs: false, full: 1 });
			scorer.late = late;
			const at: number[] = [];
			let least = Infinity;
			for (let t = 0; t < tl.end; t += 1000 / 60) {
				const sc = scorer.frame(tl, t, 1, true, cam);
				for (const h of sc.heard.slice(0, sc.n)) {
					at.push(Math.round(t + h.after * 1000));
					if (t > 1000) {
						least = Math.min(least, h.after * 1000);
					}
				}
			}
			return { at: at.sort((a, b) => a - b), least };
		};
		const here = put(0);
		const earbuds = put(200);
		assert.isAbove(here.at.length, 20);
		assert.approximately(earbuds.at.length, here.at.length, 3);
		assert.isAbove(here.least, 100);
		assert.isAbove(earbuds.least, 300);
	}, 60_000);
});
