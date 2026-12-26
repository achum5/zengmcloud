import { type FilmChain, FILM_MS, addFilm, bendAt } from "./chain.ts";
import {
	AT,
	BALL,
	BALL_MIRROR,
	BEATS,
	BOARD_HAS,
	type FilmLib,
	isPass,
	FREE_FROM,
	FREE_PER,
	isFree,
	isShot,
	SHOT_FROM,
	SPOT,
} from "./library.ts";

// THE BALL IN TIME WITH THE MAN ON FILM. On his dribble he goes by film of men
// on theirs (see choose.ts), and his arms are that same man's - but the ball he
// has keeps the game's own beat, a little off the film's. So his arms are read
// off the same film a little sooner or later: by the bounce, on the floor for
// him as it was for the man on film, never more than half a bounce from where
// the rest of him is.

// (Both arms' numbers, together in library.ts SAID.)
export const ARMS_FROM = AT.shN;
export const ARMS_TO = AT.elbowF + 1;
export type FilmHands = {
	// How much of them is the film's, and what it says, as much as that is; and
	// where the ball comes down, off his hips, forward and out to its own side.
	w: number;
	arms: Float64Array;
	spot: [number, number];
};
export const newHands = (): FilmHands => ({
	w: 0,
	arms: new Float64Array(ARMS_TO),
	spot: [0, 0],
});
// His own ball: how many times it has been on the floor at `t` (and how much
// of the way to the next), and the hand that has it from each to the one after.
export type OnBeats = {
	beatsAt: (t: number) => number;
	handAfter: (beat: number) => number;
};
// A stretch of the chain, as its ball goes: the first frame of it looked at, how
// many times the ball was on the floor by each - and how many less that is than
// his own.
export type FilmBeats = { from: number; on: Float64Array; less: number };
// (So many frames either side of what is used of it.)
const ROUND = 10;
// (From one stretch's arms to the next over this many frames either side; and
// from the film's to not, as the ball is on the floor, over this much of a
// bounce either side.)
const OVER = 3;
const HAND_OVER = 0.15;
const HELD_IN = 4;
const ease = (x: number) => {
	const u = Math.max(0, Math.min(1, x));
	return u * u * (3 - 2 * u);
};
const beatsOf = (
	lib: FilmLib,
	ch: FilmChain,
	i: number,
	his: OnBeats,
): FilmBeats | undefined => {
	const film = ch.film[i]!;
	const first = film >= lib.n ? film - lib.n : film;
	if (lib.down[first]! >> 4 === 0) {
		return undefined;
	}
	const long = (ch.at[i + 1] ?? ch.n) - ch.at[i]!;
	const end = lib.end[first]!;
	let from = first;
	while (from > 0 && first - from < ROUND && lib.end[from - 1] === end) {
		from--;
	}
	const to = Math.min(end, first + long + ROUND);
	const on = new Float64Array(to - from + 1);
	on[0] = lib.beat[from]! / 256;
	for (let j = 1; j < on.length; j++) {
		on[j] =
			on[j - 1]! +
			((lib.beat[from + j]! - lib.beat[from + j - 1]! + 256) % 256) / 256;
	}
	const mid = (long - 1) >> 1;
	const at = ch.t0 + (ch.at[i]! + mid) * FILM_MS;
	return {
		from,
		on,
		less: Math.round(his.beatsAt(at) - on[first + mid - from]!),
	};
};
// (Which frame of it, and how far on to the next, has the ball `beats` on. In
// his hands before the first bounce of it, or once he has picked it up after
// the last, the ball counts no further on however long he has it so: the frame
// he puts it down, and the one he takes it up in - his arms never from the one
// to the other end of that in a moment.)
const frameAt = ({ on }: FilmBeats, beats: number): number => {
	const last = on.length - 1;
	let a = 0;
	let b = last;
	while (a < last && on[a + 1]! === on[0]!) {
		a++;
	}
	while (b > a && on[b - 1]! === on[last]!) {
		b--;
	}
	if (beats <= on[a]!) {
		return a;
	}
	if (beats >= on[b]!) {
		return b;
	}
	while (b - a > 1) {
		const m = (a + b) >> 1;
		if (on[m]! <= beats) {
			a = m;
		} else {
			b = m;
		}
	}
	return a + (beats - on[a]!) / Math.max(1e-6, on[b]! - on[a]!);
};
export const handsOnFilm = (
	lib: FilmLib,
	ch: FilmChain,
	t: number,
	his: OnBeats,
	kept: Map<number, FilmBeats | undefined>,
	out: FilmHands,
): void => {
	out.w = 0;
	out.arms.fill(0);
	out.spot[0] = 0;
	out.spot[1] = 0;
	const x = (t - ch.t0) / FILM_MS;
	const beats = his.beatsAt(t);
	const k = Math.floor(beats);
	const side = his.handAfter(k) === BALL.left ? 1 : -1;
	for (let i = 0; i < ch.at.length; i++) {
		const till = ch.at[i + 1] ?? Infinity;
		if (i > 0 && x <= ch.at[i]! - OVER) {
			break;
		}
		if (x >= till + OVER) {
			continue;
		}
		const w =
			(i === 0 ? 1 : ease((x - ch.at[i]! + OVER) / (2 * OVER))) -
			ease((x - till + OVER) / (2 * OVER));
		if (w <= 0) {
			continue;
		}
		let f = kept.get(i);
		if (!f && !kept.has(i)) {
			f = beatsOf(lib, ch, i, his);
			kept.set(i, f);
		}
		if (!f) {
			continue;
		}
		const { from, on, less } = f;
		const mir = ch.film[i]! >= lib.n;
		// (In the hand he has it in - and not past the end of the film.)
		const has = (beat: number): number => {
			const b = beat + 0.5 - less;
			if (b < on[0]! - 0.25 || b > on.at(-1)! + 0.25) {
				return 0;
			}
			const hand = lib.down[from + Math.round(frameAt(f, b))]! >> 4;
			return (mir ? BALL_MIRROR[hand as 0 | 1 | 2] : hand) ===
				his.handAfter(beat)
				? 1
				: 0;
		};
		const u = beats - k;
		const now = has(k);
		const by =
			u < HAND_OVER
				? now + (has(k - 1) - now) * (1 - ease(0.5 + u / HAND_OVER / 2))
				: u > 1 - HAND_OVER
					? now + (has(k + 1) - now) * ease(0.5 + (u - 1) / HAND_OVER / 2)
					: now;
		const c = w * by;
		if (c <= 0) {
			continue;
		}
		const at = frameAt(f, beats - less);
		addFilm(
			lib,
			mir ? from + lib.n : from,
			at,
			ARMS_FROM,
			ARMS_TO,
			c,
			out.arms,
		);
		const j = Math.min(from + Math.round(at), lib.end[from]!) * 2;
		out.w += c;
		out.spot[0] += c * lib.spot[j]! * SPOT;
		out.spot[1] += c * lib.spot[j + 1]! * SPOT * (mir ? -side : side);
	}
};

// HOLDING IT: how much of the film he goes by at `t` is of a man with the ball
// in his hands (0 to 1) - from the one to the other over the frames either
// side, as it is from one stretch to the next.
// (Up in his jump shot, or a pass, till he lets it go; once one has come; and a
// board, once he has it.)
const has = (lib: FilmLib, j: number): boolean => {
	const what = lib.down[j]! >> 4;
	const beat = (lib.beat[j]! * BEATS) / 256;
	return (
		what === BALL.held ||
		(what === BALL.board && beat >= BOARD_HAS) ||
		(isFree(what) && beat * FREE_PER < FREE_FROM) ||
		((isShot(what) || isPass(what)) &&
			beat < SHOT_FROM !== (what === BALL.comes))
	);
};
export const heldOnFilm = (lib: FilmLib, ch: FilmChain, t: number): number => {
	const x = (t - ch.t0) / FILM_MS;
	let held = 0;
	for (let i = 0; i < ch.at.length; i++) {
		const till = ch.at[i + 1] ?? Infinity;
		if (i > 0 && x <= ch.at[i]! - OVER) {
			break;
		}
		if (x >= till + OVER) {
			continue;
		}
		const w =
			(i === 0 ? 1 : ease((x - ch.at[i]! + OVER) / (2 * OVER))) -
			ease((x - till + OVER) / (2 * OVER));
		if (w <= 0) {
			continue;
		}
		const film = ch.film[i]!;
		const first = film >= lib.n ? film - lib.n : film;
		const end = lib.end[first]!;
		const at = first + x - ch.at[i]! + bendAt(ch, x);
		// (A straight line up over HELD_IN frames, as it comes into his hands:
		// each frame's as much as it is of those round about then.)
		const lo = at - HELD_IN / 2;
		const hi = at + HELD_IN / 2;
		let sum = 0;
		for (let j = Math.round(lo); j <= Math.round(hi); j++) {
			// (The first of his there is, before it; the last, after it.)
			const on = j < 0 || lib.end[j] !== end ? (j < first ? first : end) : j;
			if (has(lib, on)) {
				sum += Math.min(hi, j + 0.5) - Math.max(lo, j - 0.5);
			}
		}
		held += (w * sum) / HELD_IN;
	}
	return ease(held);
};
