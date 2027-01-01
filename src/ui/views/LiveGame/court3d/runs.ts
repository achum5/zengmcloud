import type { Move, Track } from "./director.ts";
import type { RunKept } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import type { RunShape } from "./motion.ts";
import { type Shelf, takeDown } from "./shelf.ts";

// A MAN'S RUNS, PACKED. A staged game is mostly its runs: the learned plays
// lay one for every man every tenth of a second, 120,000 and more in a game,
// each run an object and its end another (a real game, 2026-12-13: 248,000
// of the 286,000 things the page held for it). On a phone past its share of
// memory, Safari goes through everything the page holds every time it
// clears away what the frames threw away - four to seven times a second
// (Alex's iPhone 16 Pro Max, 2026-12-13) - and nothing in the 3D could make
// that less often. So a staged game leaves the director with each man's
// runs as numbers laid end to end in typed arrays: sent from the staging
// worker without a copy (their memory handed over, not cloned), held so on
// the page (and, as the 3D comes off the page, by whatever draws it), and
// read where they lie.
//
// Only what is being shown is made into runs again - those of the men round
// now, a stretch at a time (see CHUNK) - and let go of once the picture has
// been elsewhere a while (see sweepRuns). Each is the very run the director
// laid, number for number, so the game is the same to the bit.
//
// The director lays and changes runs as lists (Track's `moves`), and so do
// the warm-ups and the rest staged on the page: a track packed has `runs`,
// its `moves` empty. Everything that reads a staged game's runs reads them
// here, whichever it has.

// EACH NUMBER HELD ONCE. A man's run begins, nearly always, when and where
// his last one ended and as fast as he was going then (a real game: 94 runs
// in 100) - so only how each run ends is kept, and how it begins is read off
// the end of the one before. One that begins any other way (JOINED not in its
// `bits`) has its own beginning kept apart (`odd`).
//
// How a run ends, RUN_ENDS numbers: when, where, how fast (none said: see
// `bits`) - and, the same way round, how an odd one begins.
const RUN_ENDS = 4;
const T = 0;
const X = 1;
const Y = 2;
const V = 3;
// What else it says, a byte a run.
const FACE_LEFT = 1;
const FACE_RIGHT = 2;
const HAS_V0 = 4;
const HAS_V1 = 8;
const STEADY = 16;
const JOINED = 32;

// One part's runs for one man, in the order he runs them.
export type RunCols = {
	n: number;
	ends: Float64Array;
	// Those that don't begin as the one before ends: which, in order, and
	// how each does (RUN_ENDS numbers).
	odd: Uint32Array;
	begins: Float64Array;
	// Each run's anim: which of `names`.
	anims: Uint16Array;
	names: string[];
	bits: Uint8Array;
	// His strides as each run begins, as they come in once the part is
	// staged (see starts.ts and Move's legs).
	legs?: StrideCols;
	// (On the page: the stretches of them made again and kept, by CHUNK.)
	made?: (Chunk | undefined)[];
	// (His numbers put by, the play far from them: see putBy.ts.)
	away?: Shelf;
};

// HIS STRIDES AS EACH RUN BEGINS, PACKED (see Move's strides): the stride he
// is at and each leg's length, right, left - NaN, a run with none. A foot up
// as it begins goes on over from the stride it has now (evaluate.ts's
// `carry` - all of them, in a staged game): where it is in its swing, said,
// is its length, and where from, said, is -1 - a bit each a leg, in `up`. A
// man with any other has all STRIDES_PER_RUN numbers kept of each, and no
// `up`.
export const STRIDES_PER_RUN = 7;
const STRIDES_SHORT = 3;
// (Its swing said, and where from: the right leg's, and LEFT up, the left's.)
const SAID_UP = 1;
const SAID_FROM = 2;
const LEFT = 2;
export type StrideCols = {
	n: number;
	nums: Float64Array;
	up?: Uint8Array;
	away?: Shelf;
};
export const packStrides = (moves: readonly Move[]): StrideCols => {
	const n = moves.length;
	const said = (x: number | undefined): x is number =>
		x !== undefined && !Number.isNaN(x);
	const short = moves.every(
		({ strides: s }) =>
			!s ||
			(!Number.isNaN(s[0]!) &&
				(!said(s[3]) || Object.is(s[3], s[1])) &&
				(!said(s[4]) || s[4] === -1) &&
				(!said(s[5]) || Object.is(s[5], s[2])) &&
				(!said(s[6]) || s[6] === -1)),
	);
	const per = short ? STRIDES_SHORT : STRIDES_PER_RUN;
	const nums = new Float64Array(n * per).fill(Number.NaN);
	const up = short ? new Uint8Array(n) : undefined;
	moves.forEach(({ strides: s }, k) => {
		if (!s) {
			return;
		}
		for (let j = 0; j < Math.min(per, s.length); j++) {
			nums[k * per + j] = s[j]!;
		}
		if (up) {
			up[k] =
				(said(s[3]) ? SAID_UP : 0) |
				(said(s[4]) ? SAID_FROM : 0) |
				(said(s[5]) ? SAID_UP << LEFT : 0) |
				(said(s[6]) ? SAID_FROM << LEFT : 0);
		}
	});
	return { n, nums, ...(up ? { up } : {}) };
};
const strided = (legs: StrideCols, k: number): boolean => {
	if (legs.away !== undefined) {
		takeDown(legs.away);
	}
	return !Number.isNaN(
		legs.nums[k * (legs.up ? STRIDES_SHORT : STRIDES_PER_RUN)]!,
	);
};
// Run k's, STRIDES_PER_RUN numbers into `out` (NaN for what isn't said).
export const stridesInto = (
	legs: StrideCols,
	k: number,
	out: Float64Array,
): void => {
	if (legs.away !== undefined) {
		takeDown(legs.away);
	}
	const { nums, up } = legs;
	if (!up) {
		for (let j = 0; j < STRIDES_PER_RUN; j++) {
			out[j] = nums[k * STRIDES_PER_RUN + j]!;
		}
		return;
	}
	const o = k * STRIDES_SHORT;
	const b = up[k]!;
	out[0] = nums[o]!;
	out[1] = nums[o + 1]!;
	out[2] = nums[o + 2]!;
	out[3] = b & SAID_UP ? out[1]! : Number.NaN;
	out[4] = b & SAID_FROM ? -1 : Number.NaN;
	out[5] = b & (SAID_UP << LEFT) ? out[2]! : Number.NaN;
	out[6] = b & (SAID_FROM << LEFT) ? -1 : Number.NaN;
};
// A man's runs through the game so far: a stretch of each part's (runs lo
// to hi of its own), the first of each `at` in the whole - and when that one
// begins, when the last of them does and is over, once asked (`begins`, `last`,
// `till`): found without the rest of them to hand.
export type RunPiece = {
	cols: RunCols;
	lo: number;
	hi: number;
	at: number;
	begins?: number;
	last?: number;
	till?: number;
};
// (`hint`: the piece last looked in - mostly the one looked in next. `last`:
// the run last found begun by a moment, and `begun`, when each piece's first
// begins - see runBefore.)
export type PackedRuns = {
	n: number;
	pieces: RunPiece[];
	hint: number;
	last?: number;
	begun?: Float64Array;
};

// What a run may say: a run that says anything else - or a man whose runs
// go back in time - is left as it was laid.
const KEYS = new Set([
	"t0",
	"t1",
	"from",
	"to",
	"anim",
	"face",
	"v0",
	"v1",
	"steady",
]);
const isPt = (p: unknown): p is Pt => {
	if (typeof p !== "object" || p === null) {
		return false;
	}
	const keys = Object.keys(p);
	return (
		keys.length === 2 &&
		keys[0] === "x" &&
		keys[1] === "y" &&
		typeof (p as Pt).x === "number" &&
		typeof (p as Pt).y === "number"
	);
};
const packable = (moves: readonly Move[]): boolean => {
	let last = -Infinity;
	for (const mv of moves) {
		for (const key of Object.keys(mv)) {
			if (!KEYS.has(key)) {
				return false;
			}
		}
		if (
			typeof mv.t0 !== "number" ||
			typeof mv.t1 !== "number" ||
			!(mv.t0 >= last) ||
			!isPt(mv.from) ||
			!isPt(mv.to) ||
			typeof mv.anim !== "string" ||
			(mv.face !== undefined && mv.face !== 1 && mv.face !== -1) ||
			(mv.v0 !== undefined && typeof mv.v0 !== "number") ||
			(mv.v1 !== undefined && typeof mv.v1 !== "number") ||
			(mv.steady !== undefined && mv.steady !== true)
		) {
			return false;
		}
		last = mv.t0;
	}
	return true;
};

// A man's runs, as the director laid them, packed - or undefined, left as
// they are (see KEYS).
export const packRuns = (moves: readonly Move[]): RunCols | undefined => {
	if (!packable(moves)) {
		return undefined;
	}
	const n = moves.length;
	const ends = new Float64Array(n * RUN_ENDS);
	const anims = new Uint16Array(n);
	const bits = new Uint8Array(n);
	const names: string[] = [];
	const nameAt = new Map<string, number>();
	const odd: number[] = [];
	const begins: number[] = [];
	moves.forEach((mv, k) => {
		const o = k * RUN_ENDS;
		ends[o + T] = mv.t1;
		ends[o + X] = mv.to.x;
		ends[o + Y] = mv.to.y;
		let b = 0;
		if (mv.v0 !== undefined) {
			b |= HAS_V0;
		}
		if (mv.v1 !== undefined) {
			ends[o + V] = mv.v1;
			b |= HAS_V1;
		}
		const was = o - RUN_ENDS;
		if (
			k > 0 &&
			Object.is(mv.t0, ends[was + T]) &&
			Object.is(mv.from.x, ends[was + X]) &&
			Object.is(mv.from.y, ends[was + Y]) &&
			(mv.v0 === undefined || Object.is(mv.v0, ends[was + V]))
		) {
			b |= JOINED;
		} else {
			odd.push(k);
			begins.push(mv.t0, mv.from.x, mv.from.y, mv.v0 ?? 0);
		}
		if (mv.face === 1) {
			b |= FACE_LEFT;
		} else if (mv.face === -1) {
			b |= FACE_RIGHT;
		}
		if (mv.steady) {
			b |= STEADY;
		}
		bits[k] = b;
		let a = nameAt.get(mv.anim);
		if (a === undefined) {
			a = names.length;
			names.push(mv.anim);
			nameAt.set(mv.anim, a);
		}
		anims[k] = a;
	});
	return {
		n,
		ends,
		odd: Uint32Array.from(odd),
		begins: Float64Array.from(begins),
		anims,
		names,
		bits,
	};
};
// How run i of them begins (`which`: T, X, Y or V), read where it lies.
const beginOf = (cols: RunCols, i: number, which: number): number => {
	if (cols.bits[i]! & JOINED) {
		return cols.ends[(i - 1) * RUN_ENDS + which]!;
	}
	const { odd } = cols;
	let lo = 0;
	let hi = odd.length - 1;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (odd[mid]! < i) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return cols.begins[lo * RUN_ENDS + which]!;
};
const pieceBegins = (p: RunPiece): number =>
	(p.begins ??= p.lo < p.hi ? beginOf(taken(p), p.lo, T) : Number.NaN);
const pieceLast = (p: RunPiece): number =>
	(p.last ??= p.lo < p.hi ? beginOf(taken(p), p.hi - 1, T) : Number.NaN);
const pieceTill = (p: RunPiece): number =>
	(p.till ??=
		p.lo < p.hi ? taken(p).ends[(p.hi - 1) * RUN_ENDS + T]! : Number.NaN);
// (All of every piece of his, found while they are all to hand: see putBy.ts.)
export const piecesSeen = (tr: Track): void => {
	for (const p of tr.runs?.pieces ?? []) {
		pieceBegins(p);
		pieceLast(p);
		pieceTill(p);
	}
};
// From when till when his runs are looked at, where he is over [a, b] asked
// for: from the last piece of them begun by a, to the first begun after b.
export const runsRound = (
	tr: Track,
	a: number,
	b: number,
): [number, number] => {
	let from = a;
	for (const t of tr.runs ? begunOf(tr.runs) : []) {
		if (t <= a) {
			from = t;
		} else if (t > b) {
			return [from, t];
		}
	}
	return [from, b];
};
// (Its part's, to be read: taken down, if they are put by - see putBy.ts.)
const taken = ({ cols }: RunPiece): RunCols => {
	if (cols.away !== undefined) {
		takeDown(cols.away);
	}
	return cols;
};
// (When each of his pieces begins.)
const begunOf = (runs: PackedRuns): Float64Array =>
	(runs.begun ??= Float64Array.from(runs.pieces, pieceBegins));
export const piecesOf = (cols: RunCols): PackedRuns => ({
	n: cols.n,
	pieces: [{ cols, lo: 0, hi: cols.n, at: 0 }],
	hint: 0,
});

// A STAGED GAME AS IT GOES TO THE PAGE: each man's runs packed, as
// RunCols's own memory - to be handed over, not copied (`transfer`). The
// game itself as it was: the worker goes on to work out what comes after
// it from that (see starts.ts).
export const packedForPage = <T extends { tracks: Map<number, Track> }>(
	tl: T,
): { value: T; transfer: ArrayBuffer[] } => {
	const transfer: ArrayBuffer[] = [];
	const tracks = new Map<number, Track>();
	for (const [pid, tr] of tl.tracks) {
		const cols = tr.runs ? undefined : packRuns(tr.moves);
		if (!cols) {
			tracks.set(pid, tr);
			continue;
		}
		for (const a of [cols.ends, cols.odd, cols.begins, cols.anims, cols.bits]) {
			transfer.push(a.buffer as ArrayBuffer);
		}
		tracks.set(pid, { ...tr, moves: [], runs: piecesOf(cols) });
	}
	return { value: { ...tl, tracks }, transfer };
};

// HOW MANY RUNS HE HAS, AND EACH'S TIMES, read where they lie.
export const runCount = (tr: Track): number => tr.runs?.n ?? tr.moves.length;
// (The piece run k is in, and where in its part's: lastAt.)
let lastAt = 0;
const pieceAt = (runs: PackedRuns, k: number): RunPiece => {
	const ps = runs.pieces;
	let p = ps[runs.hint]!;
	if (k < p.at || k >= p.at + p.hi - p.lo) {
		let lo = 0;
		let hi = ps.length - 1;
		while (lo < hi) {
			const mid = (lo + hi + 1) >> 1;
			if (ps[mid]!.at <= k) {
				lo = mid;
			} else {
				hi = mid - 1;
			}
		}
		runs.hint = lo;
		p = ps[lo]!;
	}
	lastAt = p.lo + k - p.at;
	return p;
};
const pieceOf = (runs: PackedRuns, k: number): RunPiece => {
	const p = pieceAt(runs, k);
	if (p.cols.away !== undefined) {
		takeDown(p.cols.away);
	}
	return p;
};
const beginAt = (runs: PackedRuns, k: number, which: number): number =>
	beginOf(pieceOf(runs, k).cols, lastAt, which);
const endAt = (runs: PackedRuns, k: number, which: number): number =>
	pieceOf(runs, k).cols.ends[lastAt * RUN_ENDS + which]!;
// (When the first of a part's begins, the last of them, and when that one is
// over: known without the rest to hand.)
const t0At = (runs: PackedRuns, k: number): number => {
	const p = pieceAt(runs, k);
	if (p.cols.away !== undefined) {
		if (lastAt === p.lo) {
			return pieceBegins(p);
		}
		if (lastAt === p.hi - 1) {
			return pieceLast(p);
		}
		takeDown(p.cols.away);
	}
	return beginOf(p.cols, lastAt, T);
};
const t1At = (runs: PackedRuns, k: number): number => {
	const p = pieceAt(runs, k);
	if (p.cols.away !== undefined) {
		if (lastAt === p.hi - 1) {
			return pieceTill(p);
		}
		takeDown(p.cols.away);
	}
	return p.cols.ends[lastAt * RUN_ENDS + T]!;
};
export const runT0 = (tr: Track, k: number): number =>
	tr.runs ? t0At(tr.runs, k) : tr.moves[k]!.t0;
export const runT1 = (tr: Track, k: number): number =>
	tr.runs ? t1At(tr.runs, k) : tr.moves[k]!.t1;
export const runFromX = (tr: Track, k: number): number =>
	tr.runs ? beginAt(tr.runs, k, X) : tr.moves[k]!.from.x;
export const runFromY = (tr: Track, k: number): number =>
	tr.runs ? beginAt(tr.runs, k, Y) : tr.moves[k]!.from.y;
export const runToX = (tr: Track, k: number): number =>
	tr.runs ? endAt(tr.runs, k, X) : tr.moves[k]!.to.x;
export const runToY = (tr: Track, k: number): number =>
	tr.runs ? endAt(tr.runs, k, Y) : tr.moves[k]!.to.y;
// The last of his runs begun by t (-1: none), as found by halves - the very
// one a list of them is found to have (see evaluate.ts's lastT0).
// (Not packed, as he is while staged: the one found the time he was asked
// before looked at first - that one, or either side of it, if it is the one
// found by halves, as in his runs in time order it is the only one it can
// be. Asked of every man many times a frame, each a little after or before
// the last, the halving was a good part of finding where he is. Kept on him
// out of sight: not sent on, not copied with him.
//
// What is kept on him so - this, and evaluate.ts's runOf's - is all in one
// place on him, put there whole the first time he is asked of: were each put
// on him as it came to be wanted, men would be laid out in memory in as many
// ways as there are orders to want them in, and all that reads a man
// compiled again for each new one.)
const SEEN = Symbol("seen");
export type RunSeen = {
	k: number;
	mv: Move | undefined;
	prev: Move | undefined;
	next: Move | undefined;
	t0: number;
	t1: number;
	got: RunKept | undefined;
};
export const SEEN_RUNS = 4;
// (A man looked at while nobody's runs change - see evaluate.ts's
// whileStill: which such while, the last of his runs found in it (which run
// each is, -1 none), and where he was at the last moments asked - each in the
// slot its moment falls in, NaN none - and how fast he goes, the same way: see
// watchPace. Only so many of any of it: nothing let go of is kept long for
// this. As many as the looks a beat takes either side of it reach over - a
// second and a half - and so a beat asks of moments others already have.)
export const STILL_RUNS = 32;
export const STILL_PLACES = 256;
// (One of his runs with all that placing him on it takes worked out - see
// evaluate.ts's legOf -: when it goes and how fast at either end, where from
// and to, which way and how far, how he goes along it, whether it is only a
// creep. And of the corner off it onto the next: how long either side of the
// join he takes coming round it - 0 none, -1 not worked out yet - and how the
// way he goes swings.)
export type StillLeg = {
	s0: number;
	s1: number;
	v0: number;
	v1: number;
	fx: number;
	fy: number;
	tx: number;
	ty: number;
	ux: number;
	uy: number;
	L: number;
	shape: RunShape | undefined;
	creeps: boolean;
	round: number;
	swingX: number;
	swingY: number;
};
export type StillSeen = {
	of: number;
	ks: Int32Array;
	runs: (RunKept["run"] | undefined)[];
	// (Which run each of `legs` is of, -1 none.)
	legKs: Int32Array;
	legs: StillLeg[];
	// (The run he was found on last, and from when till when it is that one.)
	k: number;
	kFrom: number;
	kTill: number;
	at: Float64Array;
	x: Float64Array;
	y: Float64Array;
	on: (RunKept["run"] | undefined)[];
	paceAt: Float64Array;
	pace: Float64Array;
};
type Seen = {
	// What is found of him while nobody moves (none yet).
	still: StillSeen | undefined;
	// The last found by runBefore (-1: none yet).
	run: number;
	// The last SEEN_RUNS of runOf's, by his run.
	runs: RunSeen[];
};
export const seenOn = (tr: Track): Seen => {
	let seen = (tr as { [SEEN]?: Seen })[SEEN];
	if (seen === undefined) {
		seen = {
			still: undefined,
			run: -1,
			runs: Array.from({ length: SEEN_RUNS }, () => ({
				k: -1,
				mv: undefined,
				prev: undefined,
				next: undefined,
				t0: Number.NaN,
				t1: Number.NaN,
				got: undefined,
			})),
		};
		Object.defineProperty(tr, SEEN, { value: seen });
	}
	return seen;
};
const isRunAt = (moves: readonly Move[], h: number, t: number): boolean =>
	h >= 0 &&
	h < moves.length &&
	moves[h]!.t0 <= t &&
	(h + 1 === moves.length || moves[h + 1]!.t0 > t);
const isPieceAt = (p: RunPiece, i: number, t: number): boolean =>
	i >= p.lo &&
	i < p.hi &&
	beginOf(p.cols, i, T) <= t &&
	(i + 1 === p.hi || beginOf(p.cols, i + 1, T) > t);
export const runBefore = (tr: Track, t: number): number => {
	const runs = tr.runs;
	if (!runs) {
		const moves = tr.moves;
		const seen = seenOn(tr);
		const h = seen.run;
		if (h >= 0) {
			if (isRunAt(moves, h, t)) {
				return h;
			}
			if (isRunAt(moves, h + 1, t)) {
				seen.run = h + 1;
				return h + 1;
			}
			if (isRunAt(moves, h - 1, t)) {
				seen.run = h - 1;
				return h - 1;
			}
		}
		let lo = 0;
		let hi = moves.length - 1;
		let ans = -1;
		while (lo <= hi) {
			const mid = (lo + hi) >> 1;
			if (moves[mid]!.t0 <= t) {
				ans = mid;
				lo = mid + 1;
			} else {
				hi = mid - 1;
			}
		}
		if (ans >= 0) {
			seen.run = ans;
		}
		return ans;
	}
	// (Packed, his runs go on in time - see packable - and so do the pieces
	// of them: the last piece begun by t, then in it, where they lie. As
	// above, the one found last looked at first, and those either side of it:
	// asked of every man hundreds of times a frame, looked for from the last
	// piece back through each of them, it took longer the more of the game
	// was in - by a whole game's forty parts, a third of working out a
	// frame.)
	const n = runs.pieces.length;
	if (n === 0) {
		return -1;
	}
	let j = 0;
	if (n > 1) {
		const begun = begunOf(runs);
		const h = runs.hint;
		if ((h === 0 || begun[h]! <= t) && (h + 1 === n || begun[h + 1]! > t)) {
			j = h;
		} else {
			let hi = n - 1;
			while (j < hi) {
				const mid = (j + hi + 1) >> 1;
				if (begun[mid]! <= t) {
					j = mid;
				} else {
					hi = mid - 1;
				}
			}
			runs.hint = j;
		}
	}
	const p = runs.pieces[j]!;
	// (None of them by then; or all: he has done no more since - both without the
	// rest of his there to hand, see putBy.ts.)
	if (t < pieceBegins(p)) {
		return -1;
	}
	if (t >= pieceLast(p)) {
		runs.last = p.at + p.hi - p.lo - 1;
		return runs.last;
	}
	const cols = taken(p);
	const was = (runs.last ?? -1) - p.at + p.lo;
	let ans = -1;
	if (isPieceAt(p, was, t)) {
		ans = was;
	} else if (isPieceAt(p, was + 1, t)) {
		ans = was + 1;
	} else if (isPieceAt(p, was - 1, t)) {
		ans = was - 1;
	} else {
		let lo = p.lo;
		let hi = p.hi - 1;
		while (lo <= hi) {
			const mid = (lo + hi) >> 1;
			if (beginOf(cols, mid, T) <= t) {
				ans = mid;
				lo = mid + 1;
			} else {
				hi = mid - 1;
			}
		}
	}
	if (ans < 0) {
		return -1;
	}
	runs.last = p.at + ans - p.lo;
	return runs.last;
};

// RUNS MADE AGAIN, A STRETCH AT A TIME: CHUNK of a part's runs, each as the
// director laid it (the same numbers, the same keys), kept while it is
// looked at. The same run is the same object as long as it is kept, from
// the part or from the game so far it is in.
const CHUNK = 64;
type Chunk = { moves: Move[]; used: number; cols: RunCols; at: number };
const kept = new Set<Chunk>();
// (Counted in sweeps: see sweepRuns.)
let now = 0;
const makeChunk = (cols: RunCols, c: number): Chunk => {
	const moves: Move[] = [];
	const lo = c * CHUNK;
	const hi = Math.min(cols.n, lo + CHUNK);
	const { ends, anims, names, bits, legs } = cols;
	let prev: Pt | undefined;
	for (let i = lo; i < hi; i++) {
		const o = i * RUN_ENDS;
		const fx = beginOf(cols, i, X);
		const fy = beginOf(cols, i, Y);
		// (Begun where the run before ends, the same spot - see director.ts's
		// sharedJoins.)
		const from =
			prev && Object.is(prev.x, fx) && Object.is(prev.y, fy)
				? prev
				: { x: fx, y: fy };
		const to = { x: ends[o + X]!, y: ends[o + Y]! };
		const mv: Move = {
			t0: beginOf(cols, i, T),
			t1: ends[o + T]!,
			from,
			to,
			anim: names[anims[i]!]! as Move["anim"],
		};
		const b = bits[i]!;
		if (b & FACE_LEFT) {
			mv.face = 1;
		} else if (b & FACE_RIGHT) {
			mv.face = -1;
		}
		if (b & HAS_V0) {
			mv.v0 = beginOf(cols, i, V);
		}
		if (b & HAS_V1) {
			mv.v1 = ends[o + V]!;
		}
		if (b & STEADY) {
			mv.steady = true;
		}
		legsOn(mv, legs, i);
		moves.push(mv);
		prev = to;
	}
	return { moves, used: now, cols, at: c };
};
// (Run i's strides on it, if it has any.)
export const legsOn = (mv: Move, legs: StrideCols | undefined, i: number) => {
	if (legs && strided(legs, i)) {
		mv.legs = legs;
		mv.leg = i;
	}
};

// His run k, made again if it isn't kept (or as the director laid it, a
// track not packed).
export const runMove = (tr: Track, k: number): Move => {
	const runs = tr.runs;
	if (!runs) {
		return tr.moves[k]!;
	}
	const { cols } = pieceOf(runs, k);
	const i = lastAt;
	const c = (i / CHUNK) | 0;
	const made = (cols.made ??= []);
	let chunk = made[c];
	if (chunk === undefined) {
		chunk = makeChunk(cols, c);
		made[c] = chunk;
		kept.add(chunk);
	}
	chunk.used = now;
	return chunk.moves[i - c * CHUNK]!;
};
// (Run k, or undefined past either end - as a list's moves[k] is.)
export const runMoveOr = (tr: Track, k: number): Move | undefined =>
	k >= 0 && k < runCount(tr) ? runMove(tr, k) : undefined;

// LET GO OF WHAT ISN'T LOOKED AT: once a frame, between frames (see
// scene.ts's momentAt) - never while a frame is worked out, so a run is the
// same object all through it. A stretch not looked at for KEEP_SWEEPS frames
// (a second at 60 frames a second) is let go of; looked at again (played
// back, a key play cut back to), it is made again, the same.
const KEEP_SWEEPS = 60;
// ... or a few frames, with more of them made than a moment of the game
// looks at (the men round it, a few seconds either way): a part of the game
// just in is gone through from end to end, every man's runs of it made on
// the way, and there they all were for as long as the picture took to draw
// KEEP_SWEEPS frames (41,000 runs, some 10 MB, in WebKit on a slow machine,
// 2026-12-26).
const KEEP_MOST = 128;
const KEEP_SWEEPS_MOST = 4;
export const sweepRuns = (): void => {
	now += 1;
	const keep = kept.size > KEEP_MOST ? KEEP_SWEEPS_MOST : KEEP_SWEEPS;
	for (const chunk of kept) {
		if (now - chunk.used > keep) {
			kept.delete(chunk);
			chunk.cols.made![chunk.at] = undefined;
		}
	}
};
// (How many of a game's runs lie packed: for the 3D log.)
export const runsPacked = (tl: { tracks: Map<number, Track> }): number => {
	let n = 0;
	for (const tr of tl.tracks.values()) {
		n += tr.runs?.n ?? 0;
	}
	return n;
};
// (How many runs are made and kept now: for the 3D log and the tests.)
export const runsKept = (): number => {
	let n = 0;
	for (const chunk of kept) {
		n += chunk.moves.length;
	}
	return n;
};

// HIS STRIDES IN (see starts.ts): on his part's runs as they lie, and on
// any made already.
export const legsIn = (cols: RunCols, legs: StrideCols): void => {
	cols.legs = legs;
	for (const chunk of cols.made ?? []) {
		chunk?.moves.forEach((mv, j) => {
			legsOn(mv, legs, chunk.at * CHUNK + j);
		});
	}
};

// The first of his runs begun at c or after (his runs going on in time, as
// a packed man's do: see packable).
export const runFrom = (tr: Track, c: number): number => {
	let lo = 0;
	let hi = runCount(tr);
	// (Packed: in the last piece begun before c, or the first after it.)
	if (tr.runs && hi > 0) {
		const begun = begunOf(tr.runs);
		let j = begun.length - 1;
		while (j >= 0 && !(begun[j]! < c)) {
			j -= 1;
		}
		if (j < 0) {
			return 0;
		}
		const p = tr.runs.pieces[j]!;
		lo = p.at;
		hi = p.at + p.hi - p.lo;
		if (pieceLast(p) < c) {
			return hi;
		}
	}
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (runT0(tr, mid) < c) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo;
};

// A MAN'S RUNS IN THE GAME SO FAR AND IN THE PART PUT ON THE END OF IT (see
// parts.ts's mergeCourt): those of the game so far begun before `c`, then
// the part's from `c` on - nothing copied, each a stretch of its part's.
export const joinedRuns = (a: Track, b: Track, c: number): PackedRuns => {
	const pieces: RunPiece[] = [];
	let n = 0;
	const add = (runs: PackedRuns, from: number, to: number) => {
		for (const p of runs.pieces) {
			const lo = Math.max(from, p.at);
			const hi = Math.min(to, p.at + p.hi - p.lo);
			if (lo < hi) {
				pieces.push({
					cols: p.cols,
					lo: p.lo + lo - p.at,
					hi: p.lo + hi - p.at,
					at: n,
					begins: lo === p.at ? pieceBegins(p) : undefined,
					last: hi === p.at + p.hi - p.lo ? pieceLast(p) : undefined,
					till: hi === p.at + p.hi - p.lo ? pieceTill(p) : undefined,
				});
				n += hi - lo;
			}
		}
	};
	add(a.runs!, 0, runFrom(a, c));
	add(b.runs!, runFrom(b, c), b.runs!.n);
	return { n, pieces, hint: 0 };
};
// The two to join, both packed: as they are, or the one laid on the page
// (staged here, the worker not to be had) packed as the other is.
// Undefined: neither is packed, or one can't be.
export const bothPacked = (a: Track, b: Track): [Track, Track] | undefined => {
	if (!a.runs && !b.runs) {
		return undefined;
	}
	const packed = (tr: Track): Track | undefined => {
		if (tr.runs) {
			return tr;
		}
		const cols = packRuns(tr.moves);
		return cols && { ...tr, moves: [], runs: piecesOf(cols) };
	};
	const pa = packed(a);
	const pb = packed(b);
	return pa && pb ? [pa, pb] : undefined;
};
// His runs as a list, whichever he has.
export const movesOf = (tr: Track): Move[] =>
	tr.runs
		? Array.from({ length: tr.runs.n }, (_, k) => runMove(tr, k))
		: tr.moves;
