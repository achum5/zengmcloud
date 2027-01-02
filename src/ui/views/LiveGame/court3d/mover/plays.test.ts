import { assert, describe, test } from "vitest";
import type { CourtTimeline, Track } from "../director.ts";
import { swayAt } from "./plays.ts";

const act = { anim: "setShot", form: "jumper_line3", t0: 9200, t1: 10300 };
const tr = { pid: 7, acts: [act] } as unknown as Track;
const tl = {
	ball: [
		{ kind: "fly", t0: 4000, t1: 5000 },
		{ kind: "hold", pid: 7, style: "bounce", t0: 5000, t1: 8000 },
		{ kind: "hold", pid: 7, style: "hold", t0: 8000, t1: 10000 },
		{ kind: "fly", t0: 10000, t1: 11000 },
	],
} as unknown as CourtTimeline;
const at = (t: number) => swayAt(tl, tr, t, () => 10000);

describe("his weight at the line", () => {
	test("back over his feet as he stands there, onto his toes as it goes, and where he is staged before and after", () => {
		assert.equal(at(4000), 0);
		assert.isBelow(at(8800), -0.3);
		assert.closeTo(at(10000), 0, 1e-9);
		assert.isAbove(at(9800), at(9300));
		assert.equal(at(11600), 0);
		assert.equal(at(20000), 0);
	});
	test("never in a jerk", () => {
		for (let t = 4000; t < 12000; t += 10) {
			const a = (at(t + 10) - 2 * at(t) + at(t - 10)) / 0.0001;
			assert.isBelow(Math.abs(a), 20, String(t));
		}
	});
});
