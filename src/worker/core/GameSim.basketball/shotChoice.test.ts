import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "./realGameForTests.ts";
import {
	assistedOn,
	easier,
	liveSeconds,
	type Look,
	lookAt,
	type PickedShot,
	ranDown,
	threeOdds,
	twoFrom,
} from "./shotChoice.ts";

// THE SHOT FITS THE PLAY, AS IN THE NBA (play-by-play of 2023-24).

const realRandom = Math.random;
const seeded = (seed: number) => () => {
	seed = (seed + 0x6d2b79f5) | 0;
	let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
	t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
beforeAll(() => {
	Math.random = seeded(11);
});
afterAll(() => {
	Math.random = realRandom;
});

const won = (sinceWon: number | undefined, shotClock = 14): Look =>
	lookAt({ sinceWon, sinceOwnBoard: undefined, shotClock });
const SET = won(undefined);

const N = 10_000;
const twos = (
	look: Look,
	ratings = { atRim: 0.5, lowPost: 0.5, midRange: 0.5 },
) => {
	const shots = { atRim: 0, lowPost: 0, midRange: 0 };
	for (let i = 0; i < N; i++) {
		shots[twoFrom(look, ratings)] += 1 / N;
	}
	return shots;
};

describe("what the play gives", () => {
	test("running at nobody it is a layup, not a jumper", () => {
		const quick = twos(won(1.5));
		const set = twos(SET);
		assert.isAbove(quick.atRim, 0.85);
		assert.isBelow(quick.midRange, 0.02);
		assert.closeTo(set.atRim, 0.45, 0.1);
		assert.isAbove(set.midRange, 0.15);
	});

	test("threes: none on the run, the most just after, some off an own board", () => {
		assert.strictEqual(threeOdds(SET), 1);
		assert.isBelow(threeOdds(won(1)), 0.2);
		assert.isAbove(threeOdds(won(7)), 1.15);
		const loose = lookAt({
			sinceWon: undefined,
			sinceOwnBoard: 4,
			shotClock: 10,
		});
		assert.isAbove(threeOdds(loose), 2);
	});

	test("it has run out by the time the defense is back", () => {
		assert.deepEqual(won(12), SET);
	});

	test("late in the clock fewer get to the rim, and fewer go in", () => {
		const late = won(undefined, 1);
		assert.isBelow(twos(late).atRim, twos(SET).atRim - 0.05);
		assert.isBelow(easier(0.45, "midRange", late), 0.45);
		assert.strictEqual(easier(0.45, "midRange", SET), 0.45);
	});

	test("easier with nobody back, never a sure thing", () => {
		for (const shot of [
			"atRim",
			"lowPost",
			"midRange",
			"threePointer",
		] as PickedShot[]) {
			assert.isAbove(easier(0.6, shot, won(1)), 0.6);
			assert.isBelow(easier(0.6, shot, won(1)), 0.85);
		}
	});

	test("his own steal is his own basket; a man ahead is thrown it", () => {
		assert.isBelow(assistedOn(won(1), true), 0.15);
		assert.isAbove(assistedOn(won(1), false), 2);
		assert.strictEqual(assistedOn(SET, true), 1);
		assert.isAbove(ranDown(1, 23), 0.45);
		assert.isBelow(ranDown(8, 23), 0.01);
		assert.isAbove(ranDown(3, 45), 1.5 * ranDown(3, 10));
	});

	test("what he is good at is what he goes for", () => {
		const post = twos(SET, { atRim: 0.5, lowPost: 0.8, midRange: 0.2 });
		const jumper = twos(SET, { atRim: 0.5, lowPost: 0.2, midRange: 0.8 });
		assert.isAbove(post.lowPost, 2 * jumper.lowPost);
		assert.isAbove(jumper.midRange, 2 * post.midRange);
	});

	test("no sooner than he can have run there", () => {
		for (const feet of [5, 23, 47, 75]) {
			const pace = (88.75 - 8 - feet) / 23;
			for (let i = 0; i < 2000; i++) {
				assert.isAtLeast(liveSeconds("stl", 24, feet), Math.max(1, pace));
			}
		}
	});

	test("never later than there is time for", () => {
		for (const latest of [0.5, 2, 6, 24]) {
			for (let i = 0; i < 500; i++) {
				const seconds = liveSeconds(i % 2 ? "drb" : "stl", latest);
				assert.isAbove(seconds, 0);
				assert.isAtMost(seconds, latest);
			}
		}
	});
});

describe("whole games", () => {
	const GAMES = 40;
	const all: string[] = [];
	const quick: { type: string; his: boolean }[] = [];

	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			const { events } = await simRealGame(seed);
			let stl: { pid: number; clock: number } | undefined;
			for (const e of events as any[]) {
				if (e.type === "stat" || typeof e.clock !== "number") {
					continue;
				}
				if (/^fga/.test(e.type)) {
					all.push(e.type);
					if (stl && stl.clock - e.clock <= 4) {
						quick.push({ type: e.type, his: e.pid === stl.pid });
					}
				}
				stl = e.type === "stl" && !e.outOfBounds ? e : undefined;
			}
		}
	}, 60_000);

	test("shots from where the NBA's are", () => {
		const share = (type: RegExp) =>
			all.filter((x) => type.test(x)).length / all.length;
		// (How many of a game's shots are from there: under 4 ft, in the lane,
		// farther out, from three.)
		assert.closeTo(share(/AtRim|PutBack|TipIn/), 0.27, 0.05);
		assert.closeTo(share(/LowPost/), 0.17, 0.05);
		assert.closeTo(share(/MidRange/), 0.16, 0.05);
		assert.closeTo(share(/Tp/), 0.4, 0.06);
	});

	test("soon after a steal: at the rim, half of them by the thief", () => {
		const part = (is: (shot: (typeof quick)[number]) => boolean) =>
			quick.filter(is).length / quick.length;
		assert.isAbove(quick.length, 100);
		assert.isAbove(
			part(({ type }) => type === "fgaAtRim"),
			0.55,
		);
		assert.isBelow(
			part(({ type }) => type === "fgaMidRange"),
			0.06,
		);
		assert.closeTo(
			part(({ his }) => his),
			0.48,
			0.15,
		);
	});
});
