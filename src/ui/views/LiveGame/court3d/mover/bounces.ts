import { hash01 } from "../hash01.ts";
import { TOPS } from "./dribbleFilm.ts";

// WHERE HIS HAND HAS IT AT THE TOP OF A BOUNCE of his dribble, when he moves by himself:
// where real men's do (see dribbleFilm.ts), of all of them one going much as he does -
// as quick, that way off the way he faces, as long a bounce, as high, and over into the
// other hand or not. What his arms do between is his own: down with it, after it as it
// goes, back up to it as it comes.

export type Bounced = {
	// In his left at the top of it, and into the other hand next.
	left: boolean;
	over: boolean;
	// Behind his back.
	behind?: boolean;
	// Top to top (s), and how high the ball is there (feet, a typical man's).
	gap: number;
	high: number;
	// Where he is to have it there, over the floor from his hips (feet, a typical
	// man's, as the floor lies) - off the man on him, if anybody is.
	off?: { x: number; y: number };
};
const ROW = 7;
// (How much one is like another: feet a second ahead and to the side, tenths of a foot
// up, twentieths of a second. And no two bounces of his are the same man's.)
const LIKE = { ahead: 4, side: 3, high: 2.5, gap: 2.5 } as const;
const OTHER = 2;
// (And how far from where he is to have it, feet.)
const PLACE = 0.35;
// (Behind his back is like nothing but another behind the back.)
const BEHIND = 100;
const ANY = 1.5;
// (His wrist over the middle of the ball, his palm on it.)
export const WRIST_OVER = 0.42;
// Out from him, film's way of the floor and the size of a typical man (see men.ts): he
// faces `face`, going (vx, vy) feet a second.
export const topAt = (
	{ left, over, behind, gap, high, off: from }: Bounced,
	face: number,
	vx: number,
	vy: number,
	seed: number,
): { dx: number; dy: number } => {
	const cos = Math.cos(face);
	const sin = Math.sin(face);
	const to = left ? 1 : -1;
	const ahead = vx * cos + vy * sin;
	const side = (vy * cos - vx * sin) * to;
	const up = (high + WRIST_OVER) * 10;
	const long = gap * 20;
	const across = behind ? 2 : over ? 1 : 0;
	const place = from && !behind ? 1 / (10 * PLACE) : 0;
	const out = place && 10 * (from!.x * cos + from!.y * sin);
	const wide = place && 10 * (from!.y * cos - from!.x * sin) * to;
	let best = Infinity;
	let row = 0;
	for (let i = 0; i < TOPS.length; i += ROW) {
		const off =
			((ahead - TOPS[i + 3]!) / LIKE.ahead) ** 2 +
			((side - TOPS[i + 4]!) / LIKE.side) ** 2 +
			((up - TOPS[i + 2]!) / LIKE.high) ** 2 +
			((long - TOPS[i + 5]!) / LIKE.gap) ** 2 +
			((out - TOPS[i]!) * place) ** 2 +
			((wide - TOPS[i + 1]!) * place) ** 2 +
			(TOPS[i + 6] === across
				? 0
				: behind || TOPS[i + 6] === 2
					? BEHIND
					: OTHER) +
			ANY * hash01(seed, i);
		if (off < best) {
			best = off;
			row = i;
		}
	}
	const f = TOPS[row]! / 10;
	const s = (TOPS[row + 1]! / 10) * to;
	return { dx: f * cos - s * sin, dy: f * sin + s * cos };
};
