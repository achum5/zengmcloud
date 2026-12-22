import { assert, test } from "vitest";
import type { BallSeg, CourtTimeline } from "./director.ts";
import {
	beatClock,
	beatsAt,
	beatTime,
	bounceOf,
	crossSample,
	eachContact,
	lastT0,
	type CrossSegment,
} from "./dribbleClock.ts";
import { BALL_R, GRAVITY, moveBallAt } from "./evaluate.ts";
import { DOWN, MOVE_BALL } from "./poses.ts";

const timeline = (
	ball: BallSeg[],
	end = 1500,
): Pick<CourtTimeline, "ball" | "end" | "tracks"> => ({
	ball,
	end,
	tracks: new Map(),
});
const stationary = () => false;
const dribble: CrossSegment = {
	kind: "hold",
	pid: 7,
	style: "dribble",
	t0: 0,
	rate: 2,
};
const cross: CrossSegment = { ...dribble, style: "cross", rate: 4, hand: "L" };
const impacts = (tl: ReturnType<typeof timeline>) => {
	const times: number[] = [];
	eachContact(tl, stationary, (_, t) => times.push(t));
	return times;
};

test("sound, floor contact and hand changes agree in both directions", () => {
	for (const move of ["front", "back", "legs"] as const) {
		const seg = { ...cross, move };
		const tl = timeline([seg], 500);
		const times = impacts(tl);
		assert.lengthOf(times, 2);
		const { letGo, down } = MOVE_BALL[move];
		for (const k of [1, 0, 1]) {
			const t = times[k]!;
			const at = crossSample(tl, seg, t, stationary);
			assert.closeTo(at.ph, down, 1e-12);
			assert.equal(at.hand, k === 0 ? "R" : "L");
			assert.equal(crossSample(tl, seg, t - 0.01, stationary).hand, at.from);
			const p = moveBallAt(
				at.ph,
				letGo,
				down,
				{ f: 0, s: 0, u: BALL_R },
				() => ({ f: 1, s: 1, u: 3 }),
				at.from,
				at.to,
				250,
			);
			assert.closeTo(p.u, BALL_R, 1e-10);
		}
	}
});

test("on the move he takes it behind his back, and through his legs in step", () => {
	// Movement is supplied by the resolver, so the track only needs an identity.
	const track = {} as import("./director.ts").Track;
	let probes = 0;
	const moving = () => {
		probes++;
		return true;
	};
	const back = { ...cross, move: "back" as const };
	const tl = timeline([back], 250);
	tl.tracks.set(7, track);
	assert.equal(crossSample(tl, back, 110, moving).move, "back");
	eachContact(tl, moving, (_, t) => assert.equal(t, 125));
	assert.equal(probes, 1);
	// His right foot out in front from 110 ms on: down then, not before - and
	// with his feet together, or the other one in front, in front of him.
	for (const [apart, move] of [
		[-2, "legs"],
		[0, "front"],
		[2, "front"],
	] as const) {
		const legs = { ...cross, move: "legs" as const };
		const tl = timeline([legs], 250);
		tl.tracks.set(7, track);
		const feet = (_: unknown, t: number) => ({
			apart: t >= 110 ? apart : 0,
			f: 0.2,
			s: 0,
		});
		const got = crossSample(tl, legs, 5, moving, feet);
		assert.equal(got.move, move);
		if (move === "legs") {
			assert.isAtLeast(got.impact, 110);
			assert.deepEqual(got.gap, { f: 0.2, s: 0 });
			// (His keys' own time: on the floor at theirs, whenever it is.)
			const at = crossSample(tl, legs, got.impact, moving, feet);
			assert.closeTo(at.ph, MOVE_BALL.legs.down, 1e-9);
			assert.equal(at.hand, "R");
			assert.closeTo(
				crossSample(tl, legs, got.impact - 1e-6, moving, feet).ph,
				at.ph,
				1e-6,
			);
		}
	}
});

test("rate changes preserve beat boundaries, including a change at the floor", () => {
	const tl = timeline([
		dribble,
		{ ...dribble, t0: 100, rate: 4, floor: true },
		{ ...dribble, t0: 540, rate: 2, hand: "L" },
	]);
	const contacts = impacts(tl);
	assert.equal(contacts[0], 210);
	assert.closeTo(contacts[1]!, 460, 1e-9);
	for (const t of [...contacts].reverse()) {
		const beat = bounceOf(tl, lastT0(tl.ball, t), t);
		assert.closeTo(beat.ph, DOWN, 1e-7);
		assert.closeTo(beatTime(tl.ball, 0, beatsAt(tl.ball, 0, t)), t, 1e-8);
		assert.isFinite(beat.lift);
	}
	assert.deepEqual(impacts(tl), contacts);
});

test("a replay slice can share its first segment without sharing later tempo", () => {
	const original = timeline([dribble], 1000);
	const cut = timeline([dribble, { ...dribble, t0: 100, rate: 4 }], 1000);
	assert.deepEqual(impacts(original), [210, 710]);
	assert.lengthOf(impacts(cut), 3);
	assert.deepEqual(impacts(original), [210, 710]);
	assert.deepEqual(
		impacts(timeline([cross, { ...dribble, style: "hold", t0: 105 }], 200)),
		[],
	);
});

test("gravity affects flight height independently of sideways travel", () => {
	const at = (ms: number) =>
		moveBallAt(
			0.25,
			0.1,
			0.4,
			{ f: 0, s: 0, u: BALL_R },
			() => ({ f: 2, s: -2, u: 3 }),
			"R",
			"L",
			ms,
		);
	for (const ms of [250, 400, 500]) {
		const p = at(ms);
		assert.closeTo(p.f, 1, 1e-9);
		assert.closeTo(p.s, -1, 1e-9);
		assert.closeTo(
			p.u,
			(3 + BALL_R) / 2 + (GRAVITY * ((0.3 * ms) / 1000) ** 2) / 8,
			1e-9,
		);
	}
});

test("planning snapshots keep their beat until the director replans", () => {
	const list: BallSeg[] = [dribble];
	const original = beatClock(list, 0);
	list.push({ ...dribble, t0: 100, rate: 4 });
	const edited = beatClock(list, 0);
	assert.equal(original.timeAt(2), 1000);
	assert.equal(edited.timeAt(2), 750);
	assert.equal(edited.beatsAt(750), 2);
});
