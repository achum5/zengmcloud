// THE BALL IN HIS HANDS, HIM STOOD WITH IT: WHERE IT GOES. A man holding it
// live never leaves it where it is. He has it at his hip, brings it across
// him, up by his chin, over his head to look for a man, down past his knees
// as if to go - in 81 NBA games it sat still in a stood man's hands a sixth
// of the time, and was as often at his chest or over it as down at his hip.
//
// So it goes as it went in one of theirs: two hundred of them, a second and a
// half to five seconds each (ballWayFilm.ts) - how high it was and how far to
// a side of him. His hands go with it (see poses.ts carryAt), and the rest of
// him: down over it held low, up on his feet with it over his head.
//
// All of that is for the man on him: to keep it from him, to get him going, to
// see over him. With NOBODY ON HIM - taking it out after a basket, 25 ft of
// floor to the nearest of theirs - he just carries it: at his belt or his
// chest, hardly moving it. Those go as it went in ways of their own.

import { BALL_WAYS, EASY_WAYS } from "./ballWayFilm.ts";

// (Feet: how high off the floor, how far to his left.)
export type BallPlace = { u: number; s: number };

const EVERY = 100;
// (Never fewer of them to pick from than this.)
const LEAST = 16;
// Whose ways: a man's near the rim, further out, or nobody on him.
export type Held = "near" | "far" | "easy";
let ways: Record<Held, Uint8Array[]> | undefined;
const waysOf = () => {
	if (!ways) {
		ways = { near: [], far: [], easy: [] };
		for (const film of [BALL_WAYS, EASY_WAYS]) {
			const bytes = Uint8Array.from(atob(film), (c) => c.charCodeAt(0));
			for (let i = 0; i < bytes.length;) {
				const near = bytes[i]! >= 128;
				const n = bytes[i]! & 127;
				ways[film === EASY_WAYS ? "easy" : near ? "near" : "far"].push(
					bytes.subarray(i + 1, i + 1 + n * 2),
				);
				i += 1 + n * 2;
			}
		}
	}
	return ways;
};

const place = (at: Uint8Array, k: number, what: 0 | 1): number => {
	// (Held longer than he did: back the way it came, and on again.)
	const n = at.length / 2;
	const round = 2 * (n - 1);
	const i = ((k % round) + round) % round;
	const v = at[2 * (i < n ? i : round - i) + what]!;
	return what === 0 ? 1.5 + v * 0.03 : v * 0.02 - 2.4;
};
const between = (at: Uint8Array, x: number, what: 0 | 1): number => {
	const k = Math.floor(x);
	const f = x - k;
	const a = place(at, k - 1, what);
	const b = place(at, k, what);
	const c = place(at, k + 1, what);
	const d = place(at, k + 2, what);
	return (
		b +
		0.5 *
			f *
			(c - a + f * (2 * a - 5 * b + 4 * c - d + f * (3 * (b - c) + d - a)))
	);
};

// Where it is `ms` into a hold of `long`, held so: as it was in
// the hands of one man who held it that long, if any did (`pick`, 0 to 1:
// which).
export const ballWay = (
	pick: number,
	ms: number,
	long: number,
	held: Held,
): BallPlace => {
	const list = waysOf()[held];
	// (Shortest first.)
	const n = long / EVERY + 1;
	let from = 0;
	while (from < list.length - LEAST && list[from]!.length / 2 < n) {
		from += 1;
	}
	const at = list[from + Math.floor(pick * (list.length - from))]!;
	const x = Math.max(0, ms) / EVERY;
	return { u: between(at, x, 0), s: between(at, x, 1) };
};
