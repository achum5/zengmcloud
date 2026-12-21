import type { Move, Track } from "./director.ts";
import type { RunKept } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";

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

// Each run's numbers, RUN_NUMS of them: when it starts and ends, where from
// and where to, how fast he is going at each end (none said: see `bits`).
export const RUN_NUMS = 8;
const T0 = 0;
const T1 = 1;
const FX = 2;
const FY = 3;
const TX = 4;
const TY = 5;
const V0 = 6;
const V1 = 7;
// What else it says, a byte a run.
const FACE_LEFT = 1;
const FACE_RIGHT = 2;
const HAS_V0 = 4;
const HAS_V1 = 8;
const STEADY = 16;

// One part's runs for one man, in the order he runs them.
export type RunCols = {
	n: number;
	nums: Float64Array;
	// Each run's anim: which of `names`.
	anims: Uint16Array;
	names: string[];
	bits: Uint8Array;
	// His strides as each run begins, as they come in once the part is
	// staged (see starts.ts and Move's legs): STRIDES_PER_RUN a run, NaN for
	// none.
	legs?: Float64Array;
	// (On the page: the stretches of them made again and kept, by CHUNK.)
	made?: (Chunk | undefined)[];
};
// (A run's strides as they come in to the page, NaN where there are none:
// see Move's strides.)
export const STRIDES_PER_RUN = 7;
// A man's runs through the game so far: a stretch of each part's (runs lo
// to hi of its own), the first of each `at` in the whole.
export type RunPiece = { cols: RunCols; lo: number; hi: number; at: number };
// (`hint`: the piece last looked in - mostly the one looked in next.)
export type PackedRuns = { n: number; pieces: RunPiece[]; hint: number };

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
	const nums = new Float64Array(n * RUN_NUMS);
	const anims = new Uint16Array(n);
	const bits = new Uint8Array(n);
	const names: string[] = [];
	const nameAt = new Map<string, number>();
	moves.forEach((mv, k) => {
		const o = k * RUN_NUMS;
		nums[o + T0] = mv.t0;
		nums[o + T1] = mv.t1;
		nums[o + FX] = mv.from.x;
		nums[o + FY] = mv.from.y;
		nums[o + TX] = mv.to.x;
		nums[o + TY] = mv.to.y;
		let b = 0;
		if (mv.v0 !== undefined) {
			nums[o + V0] = mv.v0;
			b |= HAS_V0;
		}
		if (mv.v1 !== undefined) {
			nums[o + V1] = mv.v1;
			b |= HAS_V1;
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
	return { n, nums, anims, names, bits };
};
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
		for (const a of [cols.nums, cols.anims, cols.bits]) {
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
const pieceOf = (runs: PackedRuns, k: number): RunPiece => {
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
const numOf = (runs: PackedRuns, k: number, which: number): number =>
	pieceOf(runs, k).cols.nums[lastAt * RUN_NUMS + which]!;
export const runT0 = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, T0) : tr.moves[k]!.t0;
export const runT1 = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, T1) : tr.moves[k]!.t1;
export const runFromX = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, FX) : tr.moves[k]!.from.x;
export const runFromY = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, FY) : tr.moves[k]!.from.y;
export const runToX = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, TX) : tr.moves[k]!.to.x;
export const runToY = (tr: Track, k: number): number =>
	tr.runs ? numOf(tr.runs, k, TY) : tr.moves[k]!.to.y;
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
type Seen = {
	// The last found by runBefore (-1: none yet).
	run: number;
	// The last SEEN_RUNS of runOf's, by his run.
	runs: RunSeen[];
};
export const seenOn = (tr: Track): Seen => {
	let seen = (tr as { [SEEN]?: Seen })[SEEN];
	if (seen === undefined) {
		seen = {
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
	// of them: the last piece begun by t, then in it, where they lie.)
	const ps = runs.pieces;
	let j = ps.length - 1;
	if (j < 0) {
		return -1;
	}
	while (j > 0 && ps[j]!.cols.nums[ps[j]!.lo * RUN_NUMS + T0]! > t) {
		j -= 1;
	}
	const p = ps[j]!;
	const nums = p.cols.nums;
	let lo = p.lo;
	let hi = p.hi - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (nums[mid * RUN_NUMS + T0]! <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans < 0 ? -1 : p.at + ans - p.lo;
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
	const { nums, anims, names, bits, legs } = cols;
	let prev: Pt | undefined;
	for (let i = lo; i < hi; i++) {
		const o = i * RUN_NUMS;
		const fx = nums[o + FX]!;
		const fy = nums[o + FY]!;
		// (Begun where the run before ends, the same spot - see director.ts's
		// sharedJoins.)
		const from =
			prev && Object.is(prev.x, fx) && Object.is(prev.y, fy)
				? prev
				: { x: fx, y: fy };
		const to = { x: nums[o + TX]!, y: nums[o + TY]! };
		const mv: Move = {
			t0: nums[o + T0]!,
			t1: nums[o + T1]!,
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
			mv.v0 = nums[o + V0]!;
		}
		if (b & HAS_V1) {
			mv.v1 = nums[o + V1]!;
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
const legsOn = (mv: Move, legs: Float64Array | undefined, i: number) => {
	const o = i * STRIDES_PER_RUN;
	if (legs && !Number.isNaN(legs[o]!)) {
		mv.legs = legs;
		mv.leg = o;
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
export const sweepRuns = (): void => {
	now += 1;
	for (const chunk of kept) {
		if (now - chunk.used > KEEP_SWEEPS) {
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
export const legsIn = (cols: RunCols, legs: Float64Array): void => {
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
