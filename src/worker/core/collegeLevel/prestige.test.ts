import { assert, test } from "vitest";
import { beatExpectations, nextPrestige, showings } from "./prestige.ts";

// Prestige moves with beating or missing expectations and back toward its
// history: teams rise and fall, big programs stay big.

test("a mid-major on a five-year run climbs about 10 points", () => {
	let p = 24;
	for (let i = 0; i < 5; i++) {
		// A top-40 team each season, where a program like his is usually
		// about 30th percentile.
		p = nextPrestige(p, 65 - (30 + 0.4 * (p - 24)), 24);
	}
	assert.isAbove(p, 33);
	assert.isBelow(p, 42);
});

test("it comes back toward its history", () => {
	let p = 50;
	for (let i = 0; i < 100; i++) {
		p = nextPrestige(p, 0, 24);
	}
	assert.closeTo(p, 24, 0.5);
});

test("one bad season costs a big program a few points", () => {
	const p = nextPrestige(85, -35, 85);
	assert.isAbove(p, 81);
	assert.isBelow(p, 84);
});

test("rate 0 keeps it at its history", () => {
	assert.strictEqual(nextPrestige(85, -40, 85, 0), 85);
});

test("the nth best team shows like the nth most prestigious program", () => {
	const schools = [
		{ sid: 0, prestige: 90 },
		{ sid: 1, prestige: 50 },
		{ sid: 2, prestige: 20, prestigeHistory: 10 },
	];
	const scores = new Map([
		[0, 1],
		[1, -1],
		[2, 3],
	]);
	const out = showings(scores, schools);
	assert.strictEqual(out.get(2), 90);
	assert.strictEqual(out.get(0), 50);
	assert.strictEqual(out.get(1), 10);
});

test("expectations: doing what programs like it do is no change", () => {
	// Showings regress toward the middle: big programs show a bit below
	// their prestige, small ones a bit above. On the line, no change.
	const schools = [0, 1, 2, 3, 4].map((sid) => ({
		sid,
		prestige: 10 + 20 * sid,
	}));
	const showing = new Map(schools.map((s) => [s.sid, 30 + 0.6 * s.prestige]));
	showing.set(2, showing.get(2)! + 10);
	const beat = beatExpectations(showing, schools);
	assert.isAbove(beat.get(2)!, 5);
	for (const sid of [0, 1, 3, 4]) {
		assert.isBelow(beat.get(sid)!, 0);
		assert.isAbove(beat.get(sid)!, -5);
	}
});
