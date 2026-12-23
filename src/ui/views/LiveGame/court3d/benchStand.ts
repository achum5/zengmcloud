import type { Frame } from "./scene.ts";
import { ANIMS, type AnimName } from "./poses.ts";

// WHAT EVERYTHING ABOUT A MAN ON HIS BENCH SHARES (see scene.ts benchStates,
// benchRing.ts, slaps.ts).

// Up off the bench or sitting back down, a man gets there over a moment, not
// in a frame.
export const BENCH_EASE = 450;

// The players who are not in the game, up on their feet: his own way of
// standing there.
export const STANDING: AnimName[] = ["ready", "crossed", "ready", "crouch"];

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

// What the bench needs of a frame.
export type BenchFrame = Pick<Frame, "tl" | "roster" | "now"> & {
	moment: { t: number };
};
