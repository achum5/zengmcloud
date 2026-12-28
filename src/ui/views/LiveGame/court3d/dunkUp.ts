// HOW HE GOES UP FOR A DUNK: off one foot or both, how long he loads for it,
// how long from the floor to the rim and back down - each out of the man, how
// he comes in to it and what he does with it up there, not one jump for
// everybody. (Ours every one gathered 0.28 s, went up off both feet and had
// it down through the rim 0.5 s after he left the floor, at a sprint or from
// a standstill: hung there with it over his head, waiting for the rim.)
//
// NBA men, off film (a frame at a time): a man coming in to it at any pace
// goes up off the one foot out of a long last stride, his other knee driven
// up, and has it down 0.28 to 0.4 s after he leaves the floor - the ball at
// his chest as he goes up, over the rim only for the last 0.15 to 0.2 s of
// it. Stood under it, or pulled up on a jump stop, he goes up off both.
//
// Only numbers and plain arithmetic: every device stages the same one.

import { LOB_MET } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// How hard he is thrown up, and drawn back down (feet a second a second): a
// man as ours are has further to go to get his hand over the rim than an NBA
// man of his height, his arms short for it - and gets there, and down again,
// in about the time an NBA man does.
export const UP_G = 44;

export type DunkUpIn = {
	// Off the one foot, or both.
	one: boolean;
	// What he does with it up there: puts it straight in, or something first
	// - cocked back behind his head, pumped, swung round.
	show: boolean;
	// Thrown up to him: up there in time to take it out of the air.
	lob: boolean;
	// How fast he comes in to it (feet a second).
	pace: number;
	// How high he has to get up to get it over the rim (feet).
	needs: number;
	// Two draws, 0 to 1.
	draw: readonly [number, number];
};
export type DunkUp = {
	// On the floor going into it, and off it till it is down through the rim
	// (ms).
	loads: number;
	up: number;
};

const along = (x: number, a: number, b: number): number =>
	Math.min(1, Math.max(0, (x - a) / (b - a)));

// How long he loads (ms): one foot, his last long stride planted and gone
// over, quicker the faster he comes; both, down over the two of them.
const LOADS_ONE = 300;
const LOADS_PACE = 60;
const LOADS_TWO = 330;
const LOADS_BY = 20;
const PACE = [6, 17] as const;
// Up there longer: both feet, whatever he does with it, and to be there for a
// lob (ms).
const UP_TWO = 20;
const UP_SHOW = 70;
const UP_LOB = 60;
const UP_BY = 18;

export const dunkUp = (g: DunkUpIn): DunkUp => {
	const quick = along(g.pace, ...PACE);
	const [a, b] = g.draw;
	return {
		loads:
			(g.one ? LOADS_ONE - LOADS_PACE * quick : LOADS_TWO) +
			LOADS_BY * (2 * a - 1),
		up:
			1000 * Math.sqrt((2 * g.needs) / UP_G) +
			(g.one ? 0 : UP_TWO) +
			(g.show ? UP_SHOW : 0) +
			(g.lob ? UP_LOB : 0) +
			UP_BY * (2 * b - 1),
	};
};

// OFF ONE FOOT OR BOTH. The faster a man comes in to it, the likelier off the
// one: at a walk or stood there never, at a sprint nearly always - and some men
// are two-foot jumpers, some one-foot, all their lives (`own`, 0 to 1).
// Half of them go off the one at ONE_AT feet a second, a man's own way of it
// worth ONE_OWN either way, all of them ONE_BY past it; and never at a walk.
const ONE_AT = 9.5;
const ONE_OWN = 3;
const ONE_BY = 4;
const ONE_WALK = [3, 6] as const;
export const offOneFoot = (pace: number, own: number, draw: number): boolean =>
	draw <
	along(pace, ...ONE_WALK) *
		along(pace + ONE_OWN * (2 * own - 1), ONE_AT - ONE_BY, ONE_AT + ONE_BY);
// (This man's, gathered at t.)
export const goesOffOne = (pid: number, t: number, pace: number): boolean =>
	offOneFoot(pace, hash01(pid, 9139), hash01(pid * 53 + 23, Math.round(t)));

// A LOB IS IN HIS HANDS this far through his move, up in the air for it (see
// LOB_UP_N in poses.ts: off the floor at 0.16, thrown down at 0.445) - and an
// act whose clock was laid out for a dunk of his own, with it there `u` of the
// way through the act instead.
const LOB_OFF = 0.16;
const LOB_SLAM = 0.445;
export const meetsLob = (
	clock: readonly (readonly [number, number])[] | undefined,
	u: number,
): [number, number][] => {
	const keys: readonly (readonly [number, number])[] = clock ?? [
		[0, 0],
		[LOB_OFF, LOB_OFF],
		[LOB_SLAM, LOB_SLAM],
		[1, 1],
	];
	return [
		...keys.filter(([a, p]) => p <= LOB_OFF && a < u),
		[u, LOB_MET] as const,
		...keys.filter(([a, p]) => p >= LOB_SLAM && a > u),
	].map(([a, p]) => [a, p]);
};

// A SHOT BEGUN AT `start` IS OFF HIS HANDS BY THEN (ms): soon after, or up for
// it - a dunk, his two strides into a layup - however long that takes him,
// before he is done with it.
const LET_GO_BY = 800;
export const letGoBy = (
	acts: readonly { t0: number; t1: number; rim?: unknown; jump?: unknown }[],
	start: number,
): number => {
	let by = start + LET_GO_BY;
	for (const a of acts) {
		if (
			(a.rim !== undefined || (a.jump && a.t0 <= start + LET_GO_BY)) &&
			a.t0 <= by &&
			a.t1 > start
		) {
			by = Math.max(by, a.t1);
		}
	}
	return by;
};
