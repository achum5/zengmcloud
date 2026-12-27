import { addFilm, chainAt, FILM_MS, type FilmChain, READS } from "./chain.ts";
import {
	AT,
	BALL,
	bareOf,
	BEATS,
	FACE,
	type FilmLib,
	SHOT_FROM,
} from "./library.ts";

// HIS ARMS ON A PASS, OR A CATCH, ARE A REAL MAN'S. How a man throws it and
// how he takes it goes by where to and from where, how high, by which hand and
// out of what - hardly by what his legs are at just then. So what film there is
// of men doing it is looked through for his arms by themselves, whichever film
// his legs and his trunk are on (see chain.ts), and laid over that for the
// moment of it: every pass and catch of his is one that a man really made.

// One of them on film: the frame he lets it go at, or has it at, into the
// library (`n` more: its mirror image), and how much film there is before that
// and after; which way it goes from him or comes from, round from the way he
// faces (radians, to his left); how high his hands are then and how fast he is
// going (a typical man's feet); which one hand of his it is, if not both - and
// what he had been doing with the ball.
export type PassFilm = {
	film: number;
	at: number;
	before: number;
	after: number;
	line: number;
	high: number;
	pace: number;
	one: "L" | "R" | undefined;
	from: number;
};
// (As the library has those: see tools/court3d-film.)
const PACE = 0.25;
const HIGH = 0.5;
const MOST = [11, 9] as const;
const LEAST = [5, 4] as const;
const known = new WeakMap<FilmLib, [PassFilm[], PassFilm[]]>();
export const passFilms = (lib: FilmLib, comes: boolean): PassFilm[] => {
	let all = known.get(lib);
	if (!all) {
		all = [[], []];
		known.set(lib, all);
		const { n, down, beat, end, spot, face } = lib;
		for (let j = 0; j < n; j++) {
			const kind = down[j]! >> 4;
			if (kind !== BALL.comes && kind !== BALL.goes) {
				continue;
			}
			// (The frame nearest it, of those of one pass.)
			const off = SHOT_FROM - (beat[j]! * BEATS) / 256;
			if (off <= -0.5 || off > 0.5) {
				continue;
			}
			let before = 0;
			while (before < MOST[0] && j > before && end[j - before - 1] === end[j]) {
				before++;
			}
			const after = Math.min(MOST[1], end[j]! - j);
			if (before < LEAST[0] || after < LEAST[1]) {
				continue;
			}
			const was =
				before >= MOST[0] ? bareOf(down[j - MOST[0]]! >> 4) : BALL.none;
			const says = spot[2 * j + 1]!;
			const hand = (says % 3) - 1;
			const line = FACE * face[j]!;
			for (const mir of [false, true]) {
				const right = mir ? -hand : hand;
				all[kind === BALL.comes ? 0 : 1]!.push({
					film: mir ? j + n : j,
					at: off,
					before,
					after,
					line: mir ? -line : line,
					high: Math.floor(says / 3) * HIGH,
					pace: spot[2 * j]! * PACE,
					one: right > 0 ? "R" : right < 0 ? "L" : undefined,
					from:
						mir && was === BALL.right
							? BALL.left
							: mir && was === BALL.left
								? BALL.right
								: was,
				});
			}
		}
	}
	return all[comes ? 0 : 1]!;
};

// His arms, and how far his chest is round over his hips: none of the rest.
export const PASS_SAYS = [
	AT.twist,
	AT.shN,
	AT.elN,
	AT.abN,
	AT.wrN,
	AT.shF,
	AT.elF,
	AT.abF,
	AT.wrF,
	AT.elbowN,
	AT.elbowF,
];
const PASS_A = Math.min(...PASS_SAYS);
const PASS_B = Math.max(...PASS_SAYS) + 1;
const ONE = new Float64Array(READS);

// What a pass of his is like, as told above (from so high to so high: anywhere
// in that) - `any`, 0 to 1, his own for each of them: of two that suit him as
// well, not always the same one.
export type PassTold = {
	line: number;
	high: readonly [number, number];
	pace: number;
	from: number;
	any: number;
};
// (What each of those counts: a radian round, squared; a foot up or down,
// squared; 10 feet a second, squared; off his dribble in the other hand, or
// off none; caught in one hand, what most men seldom do; 60 degrees of a
// shoulder or an elbow between that film and the one he is on, squared, where
// he goes over to it and back. Further round than the last of them, radians, it
// is none of his.)
export const PASS_COST = {
	line: 4,
	high: 3,
	pace: 1.5,
	hand: 1.5,
	other: 0.5,
	alone: 1,
	any: 0.6,
	join: 0.25,
};
const ROUND = [0.5, 0.5] as const;
// (Nor any further up or down than this from where his should be, feet: one
// over a man's head is not thrown off the chest.)
const FAR_OFF = 0.5;
// (His chest further round to it than that man's was, or less, for it to go
// where his does: so far at most, radians - and a radian of that, squared.)
const TURNS = 0.45;
const TURNED = 1;
const BENDS = [AT.shN, AT.elN, AT.abN, AT.shF, AT.elF, AT.abF];
const smooth = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
const TWO_PI = 2 * Math.PI;
const wrap = (a: number) => a - TWO_PI * Math.round(a / TWO_PI);
const dribbled = (ball: number) => ball === BALL.right || ball === BALL.left;
export const passFor = (
	lib: FilmLib,
	ch: FilmChain,
	at: number,
	comes: boolean,
	his: PassTold,
): Pick<ChainPass, "film" | "turn" | "w"> | undefined => {
	const C = PASS_COST;
	// (His arms on the film he is on, so many frames from it.)
	const on = new Map<number, Float64Array>();
	const between = (p: PassFilm, x: number): number => {
		let arms = on.get(x);
		if (!arms) {
			chainAt(lib, ch, ch.t0 + (at + x) * FILM_MS, ONE, PASS_A, PASS_B);
			arms = Float64Array.from(BENDS, (k) => ONE[k]!);
			on.set(x, arms);
		}
		ONE.fill(0, PASS_A, PASS_B);
		addFilm(lib, p.film - p.before, p.before + x, PASS_A, PASS_B, 1, ONE);
		let sum = 0;
		for (const [i, k] of BENDS.entries()) {
			const d = (ONE[k]! - arms[i]!) / 60;
			sum += d * d;
		}
		return sum;
	};
	let best: PassFilm | undefined;
	let least = Infinity;
	for (const [i, p] of passFilms(lib, comes).entries()) {
		const off = Math.abs(wrap(his.line - p.line));
		const line = Math.max(0, off - TURNS);
		const turned = off - line;
		const high = Math.max(0, his.high[0] - p.high, p.high - his.high[1]);
		if (high > FAR_OFF) {
			continue;
		}
		const pace = (p.pace - his.pace) / 10;
		// (Anything, the same whenever it is asked: how far on it is round and
		// round, by a step no round number of which is whole.)
		const any = his.any * 7 + i * 0.618_034;
		let cost =
			C.line * line * line +
			TURNED * turned * turned +
			C.high * high * high +
			C.pace * pace * pace +
			(comes
				? p.one
					? C.alone
					: 0
				: p.from === his.from
					? 0
					: dribbled(p.from) && dribbled(his.from)
						? C.hand
						: C.other) +
			C.any * (any - Math.floor(any));
		if (cost < least) {
			cost += C.join * (between(p, -p.before) + between(p, p.after));
		}
		if (cost < least) {
			least = cost;
			best = p;
		}
	}
	if (!best) {
		return undefined;
	}
	const off = wrap(his.line - best.line);
	const turn = Math.max(-TURNS, Math.min(TURNS, off));
	const w = 1 - smooth((Math.abs(off - turn) - ROUND[0]) / ROUND[1]);
	return w > 0 ? { film: best, turn: (turn * 180) / Math.PI, w } : undefined;
};

// (Over so many frames into it and out of it: his arms are up and out on it, and
// down by him or on the ball either side - real men bring them there no quicker.
// What film there is after it stops mostly a third of a second on: he slows to a
// stop on the last STOPS frames of that, his arms on their way down by then.)
const EASE = 4;
const INTO = 8;
const OUT_OF = 9;
const LONGER = 5;
const STOPS = 2;
const filmOn = (p: PassFilm, x: number): number => {
	const u = Math.min(2 * STOPS, x - p.after + STOPS);
	return u <= 0 ? x : p.after - STOPS + u - (u * u) / (4 * STOPS);
};
// (As far round as his chest goes over his hips, degrees.)
const TWIST = 45;
const FREE = 18;
// (As much further over than that man as his arms make up for, degrees.)
const UPRIGHT = 30;
// How much that pass has his arms, `x` frames of film on from it.
export const passShare = (p: PassFilm, x: number): number =>
	smooth((x + p.before) / Math.min(INTO, p.before)) *
	smooth((p.after + LONGER - x) / OUT_OF);
// (`till`: over by then, whatever film there is - into his shot, on film of one
// that has his arms from there on. `turn`: his chest so much further round to
// his left than that man's, degrees.)
export type ChainPass = {
	at: number;
	comes: boolean;
	till: number;
	w: number;
	film: PassFilm;
	turn: number;
};
const SUM = new Float64Array(READS);
// All of his near the moment `t`, laid over what the film he is on says then
// (`says`): how much of his arms are, and the hand the nearest of them is by.
export const passesOver = (
	lib: FilmLib,
	ch: FilmChain,
	passes: ChainPass[],
	t: number,
	says: Float64Array,
): { w: number; one: "L" | "R" | undefined } | undefined => {
	const x = (t - ch.t0) / FILM_MS;
	let sum = 0;
	let own = 1;
	let not = 1;
	let most = 0;
	let one: "L" | "R" | undefined;
	for (const { at, till, comes, turn, w: all, film: p } of passes) {
		// (With nothing in his hands - before he has it, or once it has gone - his
		// arms are the film's he is on, whether or not that pass goes on so far.)
		const on = x - at;
		const share = passShare(p, on);
		const free =
			comes === on < 0 ? smooth((FREE - Math.abs(on)) / EASE) : share;
		const his = all * Math.max(share, free);
		if (his <= 0) {
			continue;
		}
		not *= 1 - his;
		if (his > most) {
			most = his;
			one = p.one;
		}
		const w = all * share * smooth((till - x) / EASE);
		if (w <= 0) {
			continue;
		}
		if (sum === 0) {
			SUM.fill(0, PASS_A, PASS_B);
		}
		ONE.fill(0, PASS_A, PASS_B);
		ONE[AT.lean] = 0;
		const from = p.film - p.before;
		const by = p.before + p.at + filmOn(p, on);
		addFilm(lib, from, by, PASS_A, PASS_B, 1, ONE);
		addFilm(lib, from, by, AT.lean, AT.lean + 1, 1, ONE);
		ONE[AT.twist] = Math.max(-TWIST, Math.min(TWIST, ONE[AT.twist]! + turn));
		// (An arm held up as high as that man's, however far over he is himself -
		// one down by him goes with his chest.)
		const over = says[AT.lean]! - ONE[AT.lean]!;
		const up = Math.max(-UPRIGHT, Math.min(UPRIGHT, over));
		for (const k of [AT.shN, AT.shF]) {
			ONE[k] = ONE[k]! + up * smooth(ONE[k]! / 90);
		}
		for (const k of PASS_SAYS) {
			SUM[k] = SUM[k]! + ONE[k]! * w;
		}
		sum += w;
		own *= 1 - w;
	}
	if (sum > 0) {
		for (const k of PASS_SAYS) {
			says[k] = says[k]! + (SUM[k]! / sum - says[k]!) * (1 - own);
		}
	}
	return most > 0 ? { w: 1 - not, one } : undefined;
};
