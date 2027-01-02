import type { Frame } from "./scene.ts";
import { BENCH_SAT, type BenchPose, underEase } from "./benchLife.ts";
import type { Blend } from "./evaluate.ts";
import { type Pt, standSpot } from "./geometry.ts";
import { ANIMS, type AnimName } from "./poses.ts";
import { hash01 } from "./hash01.ts";

// WHAT EVERYTHING ABOUT A MAN ON HIS BENCH SHARES (see scene.ts benchStates,
// benchRing.ts, slaps.ts).

// Up off the bench or sitting back down, a man gets there over a moment, not
// in a frame.
export const BENCH_EASE = 450;

// The players who are not in the game, up on their feet: his own way of
// standing there.
const STANDING: AnimName[] = ["ready", "crossed", "ready", "crouch"];
// (The game decided, nothing left in it to be tense about: see letUp.ts.)
const DECIDED: AnimName[] = ["easy", "crossed", "easy", "hips", "easy"];
export const standsHis = (pid: number, decided: boolean): AnimName =>
	decided
		? DECIDED[Math.floor(hash01(pid, 61) * DECIDED.length)]!
		: STANDING[Math.abs(pid) % STANDING.length]!;

const WALK = ANIMS.walk;
export const WALK_STRIDE = WALK.kind === "cycle" ? WALK.stride : 4.6;

// Turned from one way to another, the short way round, `u` of it.
export const turnTo = (a: number, b: number, u: number): number => {
	const d = Math.atan2(Math.sin(b - a), Math.cos(b - a));
	return a + d * Math.max(0, Math.min(1, u));
};

// Where a bench player is in his idle loop: the loop at its own pace on the
// wall clock, each man a little out of step with the next. It used to run
// every pose at 1.5 cycles a second of GAME time, whatever pace the pose was
// written for - so the whole bench rocked in its seats all night, and
// twitched at eight times that through every fast-forward.
export const benchPhase = (anim: AnimName, ms: number, pid: number): number => {
	const a = ANIMS[anim];
	const cyclesPerSecond = a.kind === "loop" ? a.fps / a.n : 0.25;
	return (ms / 1000) * cyclesPerSecond + ((Math.abs(pid) * 0.37) % 1);
};

// WHERE A MAN IS AT HIS CHAIR, by how much of him is sat in it (0 to 1, all
// he is easing out of counted): his hips in the seat, sat; out over his feet
// in front of it, stood - and on the way between them as he gets up or down,
// whatever has him up.
const satShare = (p: { anim: AnimName; from?: Blend }): number => {
	const own = BENCH_SAT.has(p.anim) ? 1 : 0;
	return p.from ? own + (satShare(p.from) - own) * p.from.w : own;
};
export const atChair = (
	seat: Pt,
	pose: { anim: AnimName; from?: Blend },
): Pt => {
	const up = standSpot(seat);
	const sat = satShare(pose);
	return {
		x: up.x + (seat.x - up.x) * sat,
		y: up.y + (seat.y - up.y) * sat,
	};
};
// ABOUT TO WALK OFF FROM IT, `left` ms from now: up on his feet first, over
// the last BENCH_EASE of it.
export const gettingUp = (pose: BenchPose, left: number): BenchPose => {
	if (left >= BENCH_EASE) {
		return pose;
	}
	const w = Math.max(0, left / BENCH_EASE);
	return underEase(
		{ anim: "easy", phase: 0 },
		{ ...pose, w: w * w * (3 - 2 * w) },
	);
};

// What the bench needs of a frame.
export type BenchFrame = Pick<Frame, "tl" | "roster" | "now"> & {
	moment: { t: number; lapse?: boolean };
};
