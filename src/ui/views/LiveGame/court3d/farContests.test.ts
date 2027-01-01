import { assert, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { noFarBumps, noFarContests, noSwipesAtNothing } from "./farContests.ts";
import type { Pt } from "./geometry.ts";

// NOBODY GOES UP AT A SHOT FROM WAY OFF IT (see farContests.ts), to block it
// no more than to contest it - but whoever does get the ball got it.

const RIM = { x: 88.75, y: 25 };
const man = (pid: number, team: 0 | 1, at: Pt, acts: Act[]): Track => ({
	pid,
	team,
	start: at,
	moves: [],
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
// A dunk thrown down at 2000, him off the floor at 1650; one of theirs up at
// it at `at`, and the ball off his hand or not.
const upAt = (at: Pt, gets = false, late = 0, anim: Act["anim"] = "block") => {
	const up: Act = {
		t0: 1500 + late,
		t1: 2500 + late,
		anim,
		jump: [0.2, 0.8, 2],
	};
	const dunk: Act = { t0: 1400, t1: 2400, anim: "dunk", jump: [0.25, 0.9, 2] };
	const him = man(2, 1, at, [up]);
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 2000,
			t1: 2050,
			from: { pid: 1 },
			to: gets ? { pid: 2 } : { ...RIM, z: 10 },
		},
	];
	const tracks = [man(1, 0, { x: 86, y: 25 }, [dunk]), him];
	noFarContests({
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball,
	} as unknown as CourtTimeline);
	return him.acts;
};

test("nobody goes up to block a dunk from way off it", () => {
	assert.lengthOf(upAt({ x: 87, y: 28 }), 1);
	assert.lengthOf(upAt({ x: 80, y: 36 }), 0);
});

test("whoever gets to the ball keeps his block", () => {
	assert.lengthOf(upAt({ x: 87, y: 28 }, true), 1);
	assert.lengthOf(upAt({ x: 80, y: 36 }, true), 1);
});

test("no hand up at a shot that is gone", () => {
	const near = { x: 84, y: 28 };
	assert.lengthOf(upAt(near, false, 400, "contest"), 1);
	assert.lengthOf(upAt(near, false, 800, "contest"), 0);
});

test("nor at one that is blocked, from way off it", () => {
	const up: Act = { t0: 1500, t1: 2500, anim: "contest", jump: [0.2, 0.8, 1] };
	const near = man(2, 1, { x: 86, y: 28 }, [up]);
	const far = man(3, 1, { x: 76, y: 36 }, [{ ...up }]);
	const tracks = [man(1, 0, { x: 86, y: 25 }, []), near, far];
	const ball: BallSeg[] = [
		{
			kind: "fly",
			t0: 2000,
			t1: 2100,
			from: { pid: 1 },
			to: { pid: 2, hand: "near" },
		},
	];
	noFarContests({
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball,
	} as unknown as CourtTimeline);
	assert.lengthOf(near.acts, 1);
	assert.lengthOf(far.acts, 0);
});

test("chests bump only where they meet", () => {
	const bumped = (B: Pt) => {
		const up = (): Act => ({
			t0: 1000,
			t1: 1900,
			anim: "chestBump",
			jump: [0.25, 0.79, 0.5],
		});
		const tracks = [man(1, 0, { x: 50, y: 25 }, [up()]), man(2, 0, B, [up()])];
		noFarBumps({
			tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		} as unknown as CourtTimeline);
		return tracks.map((tr) => tr.acts.length);
	};
	assert.deepStrictEqual(bumped({ x: 52, y: 25.5 }), [1, 1]);
	assert.deepStrictEqual(bumped({ x: 60, y: 25 }), [0, 0]);
});

// Nor a hand at what is not there.
const swipes = (at: Pt, with_: Pt, look: Pt) => {
	const him = man(2, 1, at, [{ t0: 1000, t1: 1670, anim: "hack", look }]);
	const tracks = [man(1, 0, with_, []), him];
	noSwipesAtNothing({
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball: [{ kind: "hold", t0: 0, pid: 1, style: "hold" }],
	} as unknown as CourtTimeline);
	return him.acts;
};

test("nobody hacks at the air", () => {
	assert.lengthOf(
		swipes({ x: 80, y: 25 }, { x: 60, y: 25 }, { x: 60, y: 25 }),
		0,
	);
});

test("and he turns to the man he goes for", () => {
	const there = { x: 82, y: 25 };
	const near = swipes({ x: 80, y: 25 }, there, { x: 70, y: 25 });
	assert.lengthOf(near, 1);
	assert.closeTo(near[0]!.look!.x, there.x, 0.01);
	// (Looking at him already, as he was.)
	const was = { x: 81, y: 25 };
	assert.strictEqual(swipes({ x: 80, y: 25 }, there, was)[0]!.look, was);
});
