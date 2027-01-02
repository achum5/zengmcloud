import { assert, describe, test } from "vitest";
import type { CourtTimeline, Track } from "../director.ts";
import { ANIMS, type AnimName } from "../poses.ts";
import { type TakeName, TAKES } from "../moves/falls.ts";
import { benchIn } from "./bench.ts";
import { clapsOf, contactCues, downsOf, intoSeatsHard } from "./contact.ts";
import { compileStepped } from "../testGame.ts";

describe("game sound: hands, bodies, the floor", () => {
	test("every way of clapping is heard, as his palms meet", () => {
		assert.deepEqual(clapsOf("clap").length, 1);
		assert.deepEqual(clapsOf("clapHard").length, 2);
		assert.deepEqual(clapsOf("clapCall").length, 2);
		for (const at of clapsOf("clapHard")) {
			assert.isTrue(Math.min(Math.abs(at - 0.26), Math.abs(at - 0.6)) < 0.05);
		}
		assert.deepEqual(clapsOf("run"), []);
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			for (const u of clapsOf(anim)) {
				assert.isTrue(u >= 0 && u < 1);
			}
		}
	});

	test("a fall is heard as whatever of him gets to the floor", () => {
		const on = (take: TakeName) =>
			downsOf({ t0: 0, t1: 3000, anim: "ready", fell: { take, yaw: 0 } }).map(
				(d) => d.on,
			);
		for (const take of ["down", "dive", "over", "flat"] as const) {
			assert.isTrue(take in TAKES);
			assert.include(on(take), "hips");
		}
		assert.include(on("hands"), "hand");
		assert.notInclude(on("hands"), "hips");
		assert.notInclude(on("reel"), "hips");
	});

	test("on his feet into the front row, not as hard as in their laps", () => {
		const hard = (take: "laps" | "row") =>
			intoSeatsHard(
				{
					tracks: new Map([
						[1, { acts: [{ t0: 0, t1: 900, fell: { take, yaw: 0 } }] }],
					]),
				} as unknown as CourtTimeline,
				{ pid: 1, there: 500 },
			);
		assert.isBelow(hard("row"), hard("laps"));
	});

	test("two men's hands: the one slap", () => {
		const man = (pid: number, x: number): Track =>
			({
				pid,
				team: 1,
				start: { x, y: 20 },
				moves: [],
				acts: [{ t0: 1000, t1: 1500, anim: "lowFive" }],
				arms: [],
				faces: [],
				looks: [],
				shown: [[0, true]],
			}) as unknown as Track;
		const tl = {
			tracks: new Map([
				[1, man(1, 40)],
				[2, man(2, 43)],
			]),
			ball: [],
			fx: [],
			beats: [],
			poss: [],
			end: 5000,
		} as unknown as CourtTimeline;
		const slaps = contactCues(tl).filter((c) => c.kind === "slap");
		assert.deepEqual(
			slaps.map((c) => c.t),
			[1250],
		);
	});
});

describe("game sound: the benches", () => {
	const { tl, players } = compileStepped("sound", 140);
	const roster = players.map(({ pid, team }) => ({ pid, team }));
	const heard = (step: number) => {
		const out = [];
		for (let t = 0; t < tl.end; t += step) {
			out.push(...benchIn(tl, roster, t, Math.min(tl.end, t + step)));
		}
		return out;
	};

	test("a break's chairs are picked up and set down, as often as each other", () => {
		const all = heard(120);
		const breaks = (tl.huddles ?? []).filter((h) => h.t0 > h.called);
		if (breaks.length > 0) {
			const chairs = all.filter((c) => c.kind === "chair");
			const down = chairs.filter((c) => c.hard > 0.3).length;
			assert.isAbove(down, 0);
			assert.isAtMost(Math.abs(chairs.length - 2 * down), down);
		}
		for (const c of all) {
			assert.isTrue(c.hard >= 0 && c.hard <= 1 && c.x !== undefined);
		}
	});

	test("the same whatever the frames it is asked for in", () => {
		const a = heard(120).map((c) => `${c.kind}${c.t.toFixed(3)}`);
		const b = heard(37).map((c) => `${c.kind}${c.t.toFixed(3)}`);
		assert.deepEqual(b.sort(), a.sort());
	});
});
