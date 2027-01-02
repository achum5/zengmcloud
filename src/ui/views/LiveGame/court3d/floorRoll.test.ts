import { assert, describe, test } from "vitest";
import type { CourtTimeline } from "./director.ts";
import { evalBall } from "./evaluate.ts";
import { ballDrawn } from "./ballTrue.ts";
import {
	hopsAlong,
	hopsDown,
	hopsUp,
	hopsWhen,
	liesAfter,
} from "./floorRoll.ts";
import { bodyOf } from "./poses.ts";
import { compile } from "./testGame.ts";

const SEG = { t0: 0, t1: 2000, hops: 2, h0: 1.5 };
const HIGH = 6;

describe("3D: a loose ball bounces along", () => {
	const { downs } = hopsDown(SEG, HIGH);

	test("down as often as it hops and once more, in the air between, each hop lower", () => {
		assert.lengthOf(downs, 3);
		for (const t of downs) {
			assert.closeTo(hopsUp(SEG, HIGH, t), 0, 1e-6);
		}
		const tops = [1, 2].map((k) =>
			hopsUp(SEG, HIGH, (downs[k - 1]! + downs[k]!) / 2),
		);
		assert.closeTo(tops[0]!, 1.5, 1e-6);
		assert.isBelow(tops[1]!, 1);
	});

	test("with too little time for it, it hops lower and is down in time", () => {
		const short = { ...SEG, t1: 1200 };
		const { downs: d, h0 } = hopsDown(short, HIGH);
		assert.isBelow(h0, 1.5);
		assert.closeTo(d[0]!, downs[0]!, 1e-6);
		assert.isAtMost(d.at(-1)!, 1200);
	});

	test("slower over the floor each time it is down, there by the end, and when it is so far on", () => {
		for (const lies of [true, false]) {
			const at = (ms: number) => hopsAlong(downs, 2000, lies, ms);
			assert.strictEqual(at(0), 0);
			assert.closeTo(at(2000), 1, 1e-9);
			const pace = [0, ...downs].map((t) => at(t + 50) - at(t));
			for (let k = 1; k < pace.length; k++) {
				assert.isBelow(pace[k]!, pace[k - 1]!);
				// (Never braked by more than the floor takes off it.)
				assert.isAbove(pace[k]!, pace[k - 1]! * (lies && k === 3 ? 0.6 : 0.79));
			}
			for (const share of [0, 0.2, 0.5, 0.8, 0.95]) {
				assert.closeTo(at(hopsWhen(downs, 2000, lies, share)), share, 1e-6);
			}
		}
	});

	test("the picture has it where the director does all the way", () => {
		const { tl } = compile("a", 4);
		const body = bodyOf();
		// (Off the iron at the pace and on the way it goes on at, down at the far line.)
		const from = { x: 78, y: 32, z: HIGH };
		const to = { x: 64, y: 52 };
		const way = { x: to.x - from.x, y: to.y - from.y };
		const before = hopsAlong(downs, 2000, true, 100) * 5;
		const loose: CourtTimeline = {
			...tl,
			tracks: new Map(),
			ball: [
				{
					kind: "fly",
					t0: 0,
					t1: 500,
					from: {
						x: from.x - way.x * before,
						y: from.y - way.y * before,
						z: 9,
					},
					to: from,
				},
				{
					kind: "bounce",
					...SEG,
					t0: 500,
					t1: 2500,
					from,
					to,
				},
				{ kind: "rest", t0: 2500, at: { ...to, z: 0.4 } },
			],
			fx: [],
			cuts: [],
			end: 5000,
		};
		assert.isTrue(liesAfter(loose.ball[2]));
		for (let t = 600; t < 2500; t += 50) {
			const a = evalBall(loose, t, () => body);
			const b = ballDrawn(loose, t, () => body);
			assert.isBelow(Math.hypot(a.x - b.x, a.y - b.y), 0.1, `${t}`);
		}
	});
});
