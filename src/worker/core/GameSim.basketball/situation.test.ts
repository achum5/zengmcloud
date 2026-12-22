import { afterEach, assert, beforeEach, describe, test } from "vitest";
import { getSituation } from "./situation.ts";
import { simRealGame } from "./realGameForTests.ts";
import { defaultGameAttributes } from "../../../common/defaultGameAttributes.ts";

// THE END OF A PERIOD (league setting smartLateGame), next to what NBA teams do
// (play-by-play, 2022-24).

const situation = getSituation({
	shotClock: 24,
	threePointers: true,
	twoFactor: 1,
	threeFactor: 1,
	ftp: 0.78,
});

const realRandom = Math.random;
beforeEach(() => {
	let a = 12345;
	Math.random = () => {
		a |= 0;
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
});
afterEach(() => {
	Math.random = realRandom;
});

// Seconds left when the shot goes up, for 500 possessions like this
const shots = (t: number, lead: number, last: boolean) => {
	const left: number[] = [];
	for (let i = 0; i < 500; i++) {
		const seconds = situation.shotTime({
			t,
			lead,
			last,
			soonest: 3,
			latest: Math.min(23, t - 0.1),
			mean: 12.6,
			sd: 5,
			fastBreak: undefined,
		});
		if (seconds !== undefined) {
			left.push(t - seconds);
		}
	}
	return left.sort((a, b) => a - b);
};
const median = (left: number[]) => left[Math.floor(left.length / 2)]!;
const share = (left: number[], ok: (x: number) => boolean) =>
	left.filter(ok).length / left.length;

describe("when the shot goes up", () => {
	test("the last one, with a second or two left", () => {
		for (const last of [false, true]) {
			const left = shots(18, 0, last);
			assert.isBelow(
				share(left, (x) => x > 5),
				0.2,
			);
			assert.approximately(median(left), 1.8, 1);
		}
	});

	test("two for one", () => {
		assert.isAbove(
			share(shots(38, 0, false), (x) => x >= 27),
			0.65,
		);
	});

	test("later the further ahead", () => {
		const taken = [-8, -4, 0, 5].map((lead) => median(shots(90, lead, true)));
		assert.deepStrictEqual(
			taken,
			[...taken].sort((a, b) => b - a),
		);
		assert.isAbove(taken[0]! - taken[3]!, 5);
	});

	test("sooner behind and later ahead with minutes to go, more as they run out", () => {
		const usual = 12.6;
		const taken = (t: number, lead: number) => t - median(shots(t, lead, true));
		assert.isBelow(taken(90, -8), usual - 2);
		assert.isAbove(taken(90, 8), usual + 2);
		assert.isAbove(taken(240, 8), usual + 1);
		assert.isBelow(taken(90, -8), taken(240, -8));
		// A basket behind there is no hurry yet
		assert.isAbove(taken(240, -2), usual - 0.5);
	});

	// NBA teams don't plan for a three for two
	test("as ever, with the end of the period far off", () => {
		assert.strictEqual(shots(721, -5, true).length, 0);
		assert.strictEqual(shots(60, 0, false).length, 0);
	});
});

describe("fouling to get the ball back", () => {
	// (the other team's lead, seconds left)
	test.each([
		[2, 15, 0.8, 1],
		[5, 34, 0.45, 0.75],
		[8, 45, 0.25, 0.55],
		// Up three, not to let them tie it
		[-3, 7, 0.15, 0.5],
	])("lead of %i, %i s left", (lead, t, min, max) => {
		assert.isAtLeast(situation.foul(t, lead), min);
		assert.isAtMost(situation.foul(t, lead), max);
	});

	test.each([
		[0, 10],
		[-1, 10],
		[-8, 10],
		[15, 20],
		[2, 60],
		[5, 200],
	])("not with a lead of %i, %i s left", (lead, t) => {
		assert.isBelow(situation.foul(t, lead), 0.05);
	});
});

test("threes when the score needs them", () => {
	assert.isAbove(situation.three(3, -3), 5);
	assert.isAbove(situation.three(30, -8), 1.6);
	assert.strictEqual(situation.three(5, 0), 1);
	assert.isBelow(situation.three(200, 5), 1.1);
});

test("timeouts late in close games", () => {
	// NBA: 29% with half a minute left, down a basket
	assert.approximately(situation.timeout(35, -2, false), 0.3, 0.12);
	assert.isAbove(
		situation.timeout(35, -2, false),
		situation.timeout(35, -2, true),
	);
	assert.isBelow(situation.timeout(240, -2, false), 0.05);
	assert.isBelow(situation.timeout(30, 15, false), 0.02);
	assert.isBelow(situation.timeout(30, -20, false), 0.02);
});

test("a free throw missed on purpose only with no time to get it back", () => {
	assert.isAbove(situation.missOnPurpose(3, -2), 0.5);
	assert.strictEqual(situation.missOnPurpose(3, -1), 0);
	assert.strictEqual(situation.missOnPurpose(3, -4), 0);
	assert.strictEqual(situation.missOnPurpose(20, -2), 0);
});

test("more of their own misses back as a close game runs out", () => {
	assert.isAbove(situation.crash(5, -2), 1.5);
	assert.isBelow(situation.crash(240, -2), 1.01);
	assert.isBelow(situation.crash(5, -20), 1.01);
});

test("the best man in close games", () => {
	assert.isAbove(situation.stars(20, 0), situation.stars(120, 0));
	assert.isAbove(situation.stars(120, 0), 0.4);
	assert.strictEqual(situation.stars(120, 12), 0);
});

test("off by default, and the game is another one with it on", async () => {
	assert.strictEqual(defaultGameAttributes.smartLateGame, false);
	const off = await simRealGame(3);
	const on = await simRealGame(3, { smartLateGame: true });
	assert.notDeepEqual(
		on.result.team.map((t: any) => t.stat.ptsQtrs),
		off.result.team.map((t: any) => t.stat.ptsQtrs),
	);
});
