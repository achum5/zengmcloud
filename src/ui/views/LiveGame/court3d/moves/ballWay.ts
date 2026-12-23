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

import { BALL_WAYS } from "./ballWayFilm.ts";

// (Feet: how high off the floor, how far to his left.)
export type BallPlace = { u: number; s: number };

const EVERY = 100;
// (Never fewer of them to pick from than this.)
const LEAST = 16;
let ways: { near: Uint8Array[]; far: Uint8Array[] } | undefined;
const waysOf = () => {
	if (!ways) {
		const bytes = Uint8Array.from(atob(BALL_WAYS), (c) => c.charCodeAt(0));
		ways = { near: [], far: [] };
		for (let i = 0; i < bytes.length;) {
			const near = bytes[i]! >= 128;
			const n = bytes[i]! & 127;
			ways[near ? "near" : "far"].push(bytes.subarray(i + 1, i + 1 + n * 2));
			i += 1 + n * 2;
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

// Where it is `ms` into a hold of `long`, near the rim or not: as it was in
// the hands of one man who held it that long, if any did (`pick`, 0 to 1:
// which).
export const ballWay = (
	pick: number,
	ms: number,
	long: number,
	near: boolean,
): BallPlace => {
	const list = waysOf()[near ? "near" : "far"];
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
