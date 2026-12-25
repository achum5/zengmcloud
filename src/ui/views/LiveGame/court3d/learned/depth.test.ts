// Defenders off the ball lean toward the rim no more than NBA ones (depth.ts).
import { beforeAll, expect, test } from "vitest";
import {
	DEPTH_BALL,
	DEPTH_FAST,
	DEPTH_IN,
	DEPTH_LOW,
	DEPTH_NEAR,
	DEPTH_READ_FROM,
	DEPTH_READ_IN,
	DEPTH_RIM,
	DEPTH_TILT,
	depthTilt,
	readTilt,
} from "./depth.ts";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";
import { placeRow } from "./place.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];
const RIM = [5.25, 25] as const;

test("against sinking, for it on a drive, and let be at the rim and by the ball", () => {
	for (const row of DEPTH_TILT) {
		expect(row.length).toBe(DEPTH_BALL.length);
	}
	const far = DEPTH_LOW + 5;
	expect(depthTilt(0, DEPTH_BALL[0]! - 1, far, 22, 20)).toBe(0);
	expect(depthTilt(0, 28, far, DEPTH_RIM - 1, 20)).toBe(0);
	expect(depthTilt(0, 28, far, 22, DEPTH_NEAR - 1)).toBe(0);
	expect(depthTilt(0, 28, far, 22, 20)).toBeGreaterThan(0);
	expect(depthTilt(DEPTH_IN, 18, far, 22, 20)).toBeLessThan(0);
	// (Past the arc: at a walk he stands up to it, run up at them he does not.)
	expect(depthTilt(DEPTH_IN, 28, far, 22, 20)).toBeGreaterThan(0);
	expect(depthTilt(DEPTH_FAST, 28, far, 22, 20)).toBeLessThan(0);
	// (The last man back held in.)
	expect(depthTilt(0, 18, DEPTH_LOW - 1, 22, 20)).toBeLessThan(
		depthTilt(0, 18, far, 22, 20),
	);
});

test("the shot seen coming: in toward the rim, more and more, from a second or two before", () => {
	expect(readTilt(DEPTH_READ_FROM + 1, 24)).toBe(0);
	const soon = readTilt(DEPTH_READ_FROM - 2, 24);
	expect(soon).toBeLessThan(0);
	const up = readTilt(0, 24);
	expect(up).toBeLessThan(soon);
	expect(readTilt(DEPTH_READ_FROM - DEPTH_READ_IN, 24)).toBe(up);
	// (The ball by the rim already: less.)
	expect(readTilt(0, 4)).toBeGreaterThan(up);
	expect(readTilt(0, 4)).toBeLessThan(0);
});

test("with the ball out past the arc they stand up at their men, not back at the rim", () => {
	// (How much nearer the rim than his place each man on one off the ball is,
	// ft; NBA defenders a tenth of a foot the other way.)
	// (36 seeds: 12 read .51 where 36 read .39.)
	const deep = (more: Partial<Nets["settings"]>) => {
		const nets = { ...N, settings: { ...N.settings, ...more } };
		let sum = 0;
		let n = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= 36; seed++) {
				const g = playLearned(nets, c.start, c.result, q * 37 + seed);
				for (let f = 15; f < g.frames.length; f += 3) {
					const { xy, mu, holder } = g.frames[f]!;
					if (holder < 0) {
						continue;
					}
					const at = (k: number) =>
						[xy[k * 2]! - RIM[0], xy[k * 2 + 1]! - RIM[1]] as const;
					const [bx, by] = at(holder);
					if (Math.hypot(bx, by) < 24) {
						continue;
					}
					for (const [i, man] of c.start.men.entries()) {
						const own = mu[i]!;
						if (man.off || own === holder || own < 0) {
							continue;
						}
						const [px, py] = at(own);
						const r = Math.hypot(px, py);
						if (r < DEPTH_RIM) {
							continue;
						}
						const [x, y] = at(i);
						const row = placeRow(px, py, bx, by);
						const a = row[0]! / 100;
						const b = row[1]! / 100;
						sum -=
							((x - a * px - b * bx) * px + (y - a * py - b * by) * py) / r;
						n += 1;
					}
				}
			}
		}
		return sum / n;
	};
	// (By the moves alone: his own next step, helpStep.ts, has its own say.)
	const moves = { guardW: 0, helpStepW: 0 };
	const before = deep({ ...moves, depthW: 0 });
	const now = deep({ ...moves, depthW: 1 });
	// (Less for it to do since the mates give the ball room - oneNear.ts: .24,
	// and they end .2 ft out from their places, NBA .1; it was .46 and .45.)
	// (.52 on these few plays since the man with it waits on his screens; in 8
	// whole games, against NBA defenders with the same man and ball, .13 ft too
	// deep before that and .04 with it.)
	expect(before - now).toBeGreaterThan(0.15);
	// (As they play, by his own next step too: -.39; -.56 before that.)
	expect(Math.abs(deep({}))).toBeLessThan(0.6);
}, 300_000);
