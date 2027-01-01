import { assert, test } from "vitest";
import type { BallSeg, CourtTimeline } from "./director.ts";
import {
	beatClock,
	beatsAt,
	beatTime,
	bounceOf,
	crossSample,
	eachContact,
	type CrossSegment,
} from "./dribbleClock.ts";
import { lastT0 } from "./lastOf.ts";
import { DOWN, inHandOf } from "./bounce.ts";
import { MOVE_BALL } from "./poses.ts";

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
		const { inHand, down } = MOVE_BALL[move];
		assert.isBelow(inHand[0], down);
		assert.isAbove(inHand[1], down);
		for (const k of [1, 0, 1]) {
			const t = times[k]!;
			const at = crossSample(tl, seg, t, stationary);
			assert.closeTo(at.ph, down, 1e-12);
			assert.equal(at.hand, k === 0 ? "R" : "L");
			assert.equal(crossSample(tl, seg, t - 0.01, stationary).hand, at.from);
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

test("a bounce says when it is at the top, on the floor and in his hand", () => {
	const tl = timeline([dribble, { ...dribble, t0: 500, rate: 1 }], 3000);
	const quick = bounceOf(tl, 0, 100);
	assert.closeTo(quick.top, 0, 1e-6);
	assert.closeTo(quick.floor, 210, 1e-6);
	assert.closeTo(quick.next, 500, 1e-6);
	assert.deepEqual(quick.inHand, inHandOf(0.21, 0.29));
	// (A slower one: in the air as long as it falls, in his hand the rest.)
	const slow = bounceOf(tl, 1, 700);
	assert.closeTo(slow.next - slow.top, 1000, 1e-6);
	const held = ([off, on]: readonly [number, number]) => off + 1 - on;
	assert.isAbove(held(slow.inHand), held(quick.inHand));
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
