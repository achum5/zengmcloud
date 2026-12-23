import { COURT_H, COURT_W, rimX, type Pt, type Pt3 } from "./geometry.ts";
import type { AnimName } from "./poses.ts";

// THE TWO CALLING IT, OUT ON THE FLOOR BEFORE THE GAME: stood side by side
// just in from the near sideline, a microphone each, talking it over to
// their camera, the home side warming up behind them. Where they stand and
// their camera, for the crew (see crew.ts) and the lead-in's look at them
// (leadIn.ts) alike; whose turn it is to talk.

export const HOST_PID = -51;
export const ANALYST_PID = -52;
export const THEIR_CAMERA_PID = -53;
export const ON_AIR = [HOST_PID, ANALYST_PID] as const;

// (Feet: the middle of the two, how far each is from it, and how far off
// their lens is - at their eyes. In the middle of the floor, where nobody
// warms up.)
const MID: Pt = { x: COURT_W / 2, y: 43 };
const APART = 1.45;
const OFF = 13;
const EYES = 5.3;

// Their lens looks past them at the basket the home side warms up at.
const placed = () => {
	const x = rimX(1) - MID.x;
	const y = COURT_H / 2 - MID.y;
	const d = Math.hypot(x, y);
	return { fx: x / d, fy: y / d };
};
export type OnAir = {
	host: Pt;
	analyst: Pt;
	// Their camera's lens, and who has it on his shoulder (beside it, out of
	// its picture).
	lens: Pt3;
	cameraman: Pt;
	// What it looks at: the middle of the two, at their eyes.
	mid: Pt3;
};
export const onAirSpots = (): OnAir => {
	const { fx, fy } = placed();
	// (Across the lens's picture, one either side of its middle.)
	const at = (k: number): Pt => ({
		x: MID.x - fy * APART * k,
		y: MID.y + fx * APART * k,
	});
	const lens = { x: MID.x - fx * OFF, y: MID.y - fy * OFF, z: EYES };
	return {
		host: at(-1),
		analyst: at(1),
		lens,
		cameraman: { x: lens.x - fx * 2.2, y: lens.y - fy * 2.2 },
		mid: { ...MID, z: EYES },
	};
};

// WHOSE TURN IT IS (ms): the host sets it up, the analyst goes on longer.
const HOST_MS = 4200;
const TURN_MS = 9600;
const EASE_MS = 420;
// Which of the two is talking at t, and how long he has been.
export const talkingAt = (t: number): { who: 0 | 1; since: number } => {
	const u = ((t % TURN_MS) + TURN_MS) % TURN_MS;
	return u < HOST_MS ? { who: 0, since: u } : { who: 1, since: u - HOST_MS };
};
// What each of them is doing: talking into his microphone, or listening, it
// lowered - and how much of the other he still is, just changed over.
export const micsAt = (
	who: 0 | 1,
	t: number,
): { anim: AnimName; was: AnimName; w: number } => {
	const turn = talkingAt(t);
	const up = turn.who === who;
	const u = Math.min(1, turn.since / EASE_MS);
	return {
		anim: up ? "mic" : "micLow",
		was: up ? "micLow" : "mic",
		w: 1 - u * u * (3 - 2 * u),
	};
};
