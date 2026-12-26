import { segmentAt, type KeySegment } from "./keyPlays.ts";

// WHAT THE KEY PLAYS AND THE CONDENSED GAME LEAVE OUT IS RUN THROUGH, up to
// BETWEEN_FAST times real time - not cut past on black: whoever is watching
// sees the game go on between one of them and the next, and how much of it (Alex,
// 2026-12-26). Part of how fast the game goes (see show.ts Show.fastAt), so two
// devices watching together are through it at the same moments. What is drawn of
// it: see lapse.ts.
export const BETWEEN_FAST = 100;
export type Through = "reel" | "condensed";

// Up to speed in this long and back down in this long (screen ms at 1x), each
// an even change in how many times faster a frame is than the last, eased. (The
// condensed game's, one every few seconds, quicker.)
const RAMPS: Record<Through, { up: number; down: number }> = {
	reel: { up: 300, down: 500 },
	condensed: { up: 150, down: 250 },
};
// From this fast on, times real time, nobody is worked out as he is (see
// lapse.ts).
export const LAPSE_FROM = 6;

// How far (game ms) a change of speed over `ms` of the screen's time gets, and
// how fast it is going at each distance into it.
const RAMP_BITS = 400;
type Ramp = { far: number[]; speed: number[] };
const rampOf = (ms: number): Ramp => {
	const far = [0];
	const speed = [1];
	for (let i = 1; i <= RAMP_BITS; i++) {
		const u = i / RAMP_BITS;
		speed.push(BETWEEN_FAST ** (u * u * (3 - 2 * u)));
		far.push(
			far[i - 1]! + ((speed[i - 1]! + speed[i]!) / 2) * (ms / RAMP_BITS),
		);
	}
	return { far, speed };
};
// `y` at `x`, `xs` ascending.
const along = (xs: number[], ys: number[], x: number): number => {
	let lo = 0;
	let hi = xs.length - 1;
	if (x >= xs[hi]!) {
		return ys[hi]!;
	}
	if (x <= xs[0]!) {
		return ys[0]!;
	}
	while (hi - lo > 1) {
		const mid = (lo + hi) >> 1;
		if (xs[mid]! <= x) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	const u = (x - xs[lo]!) / (xs[hi]! - xs[lo]!);
	return ys[lo]! + (ys[hi]! - ys[lo]!) * u;
};
const ramps: Record<Through, { up: Ramp; down: Ramp }> = {
	reel: { up: rampOf(RAMPS.reel.up), down: rampOf(RAMPS.reel.down) },
	condensed: {
		up: rampOf(RAMPS.condensed.up),
		down: rampOf(RAMPS.condensed.down),
	},
};
// How many times real time, so far on from the one play and so far from the
// next (game ms).
export const betweenSpeed = (
	kind: Through,
	since: number,
	left: number,
): number => {
	const { up, down } = ramps[kind];
	return Math.min(
		along(up.far, up.speed, since),
		along(down.far, down.speed, left),
	);
};
// How far before the next play (game ms) it is down to `speed`.
export const downTo = (kind: Through, speed: number): number => {
	const { down } = ramps[kind];
	return along(down.speed, down.far, speed);
};

// Where `t` is between two of them - none: in one. (Before the first, from the
// start of the game; after the last there is, on and on.)
export const betweenAt = (
	plan: KeySegment[],
	t: number,
): { from: number; to: number } | undefined => {
	const { at, next } = segmentAt(plan, t);
	if (at) {
		return undefined;
	}
	const k = next ? plan.indexOf(next) : plan.length;
	return { from: plan[k - 1]?.t1 ?? 0, to: next?.t0 ?? Infinity };
};
