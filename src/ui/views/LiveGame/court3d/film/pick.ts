import { PICK_WASM } from "./pick.wasm.ts";

// THE FILM LOOKED THROUGH: choose.ts's sums, for a man's whole stretch in one
// go. Of everything it takes to plan his steps this is what is done over and
// over - some twenty thousand frames of film, a few hundred of them looked at
// for each half dozen of his - and it is asked of every man of every game as it
// is staged, by a builder begun afresh: written as JavaScript, the browser spent
// as long making it quick as it then took. Here it is in WebAssembly, eight
// numbers at a time (pick.wat), ready as it comes; plainly below where a browser
// has none, to the very same choices (pick.test.ts checks the one by the other):
// all that is weighed up is weighed in whole numbers, and what is not is worked
// out in the same order.
//
// All of it is in one memory, the film's own numbers with it: held once.

// (The film's numbers are told to a quarter of one of the head's `qf`: a sixteenth
// of its square is one of what everything here costs.)
export const FINER = 4;
// (So many of what sums up a path, and of what one frame sits next to another
// by: a row of eight and two over, and two rows of eight. And so many numbers
// of his path each is made of.)
export const KF = 10;
export const KQ = 16;
export const WIDE = 26;
// (So many ways he may face, a degree and a half each: see library.ts FACE.)
export const ROUND = 240;
// (Frames of film a beat: see choose.ts BEAT. Of his path's own either side.)
const BEAT = 2;
const PAD = 15;
const LOOKS = [-15, -10, -6, -3, 3, 6, 10, 15];
const FACINGS = 24;
const HZ = 15;
// (How he has the ball: see library.ts BALL - room for so many ways of it.)
export const ROOM = 32;
const BEATS = 16;
const COMES = 6;
// HOW EACH FRAME OF FILM HAS THE BALL, in one byte: which of those it is, and how
// far on in it by so many BEATS, where that says anything (see library.ts codeOf).
// Nothing in his hands, and what he does without it, before WITH; then all with
// it whose way he faces is told off the hoop; from OTHER on the rest.
export const WITH = 16;
export const OTHER = 128;
// (And of a group of like frames: whether it is one of those told off the hoop.)
export const OFF_HOOP = 128;
const TOP = 0x7f_ff_ff_ff;
// (Room for so many ways at once, and so many of those gone on from: a beam of
// WAYS less the most found. And so many changes of film a beat.)
const WAYS = 128;
const GOES_ON = 8;
const SHOWN = 8;
const CHANGES = 48;

// WHAT IT GOES BY, in order: numbers (float64), as choose.ts puts them there.
export const GOES_BY = [
	// (A whole number of cost, in cost; what a frame next to another costs.)
	"unit",
	"apart",
	"change",
	"aloft",
	"never",
	"fine",
	// (Facing round another way as the film changes, a step of ROUND squared.)
	"turn",
	// (To whole numbers: the path's, how low he is, how much that counts.)
	"says",
	"low",
	"lowBy",
	"told",
	"line",
	// (One of ROUND, radians.)
	"face",
] as const;
type GoesBy = Record<(typeof GOES_BY)[number], number>;
// (And whole ones.)
export const COUNTS = [
	"n",
	"groups",
	"beam",
	"from",
	"most",
	"near",
	"each",
	"lean",
	"dear",
	"again",
	"beside",
] as const;
type Counts = Record<(typeof COUNTS)[number], number>;

// WHERE EACH THING IS, in bytes (pick.wat has them too). First what is of the
// same size for any film; then the film's own, and his path's, wherever they
// come to be - each told in WHERE.
export const AT = {
	where: 0,
	by: 128,
	counts: 256,
	// (What each beat off costs, by which way it does: 1 round and round, from 2
	// on by so much squared.)
	beats: 320,
	// (About to leave the floor, or up off it: from so far on to so far.)
	aloft: 384,
	// (What film of a man with the ball so counts for one with it so, and which
	// way each beat off it does: none 0.)
	other: 896,
	kind: 4992,
	// (Worked out for him as he is now: the same by the beat of the film's, as
	// filmed and in a mirror, and the least of each.)
	costs: 6016,
	kinds: 8064,
	// (Which way round each is in a mirror; how a path is summed up.)
	signs: 8320,
	signsQ: 8352,
	mirror: 8384,
	// (Each way of having it, at each beat of it, as it is told in a byte.)
	codes: 8416,
	sums: 8928,
	// (His path so: as filmed, in a mirror; and again told off the hoop.)
	path: 10_176,
	// (The ways of getting this far, and the next: the frame each is on, its
	// last change of film, what it has cost.)
	ways: 10_304,
	segs: 11_328,
	cost: 12_352,
	// (The film that goes his way best, how far; the nearest groups, how far.)
	found: 14_400,
	far: 14_784,
	nearest: 15_168,
	nearestBy: 15_232,
	// (The best few a beat on, as filmed and in a mirror; how each faces.)
	on: 15_296,
	faces: 15_808,
	// (Each look either side: how far, and what each it tells is by.)
	looks: 15_872,
	// (What film each of the best few has only just shown: from which to which.)
	shown: 16_064,
	end: 16_576,
} as const;
const FILM = [
	"film",
	"next",
	"order",
	"place",
	"of",
	"left",
	"start",
	"group",
	"centers",
	"own",
] as const;
const PATHS = [
	"x",
	"y",
	"yaw",
	"goal",
	"told",
	"line",
	"hoopF",
	"hoopS",
	"low",
	"lowBy",
	"beat",
] as const;
const WHERE = [...FILM, ...PATHS, "ball", "turns", "lean", "seg"] as const;
type Where = Record<(typeof WHERE)[number], number>;
const rooms = <K extends string>(from: number, sizes: Record<K, number>) => {
	let end = from;
	const out = {} as Record<K, number>;
	for (const k in sizes) {
		out[k] = end;
		end = Math.ceil((end + sizes[k]) / 16) * 16;
	}
	return { at: out, end };
};

export type PickFrom = {
	n: number;
	kc: number;
	men: number;
	// Each: ten of how its path goes, the ball, how far over he is, how he faces,
	// what it costs to go by, how low he is (16 bits) - in the order looked through.
	film: Uint8Array;
	next: Int8Array;
	order: Uint16Array;
	place: Uint16Array;
	of: Uint16Array;
	left: Uint8Array;
	start: Int32Array;
	group: Uint8Array;
	centers: number[][];
	W: number[][];
	sgF: number[];
	sgQ: number[];
	mirror: readonly number[];
	codes: Uint8Array;
};
export type PickPath = {
	n: number;
	ball: Uint8Array;
	lean: Uint8Array;
	own?: Int32Array;
} & Record<(typeof PATHS)[number], Float32Array | Float64Array>;

export type Picker = ReturnType<typeof pickerOf>;
let module: WebAssembly.Module | null | undefined;
type Kernel = {
	mem: () => ArrayBuffer;
	grow: (bytes: number) => void;
	run: (n: number, beats: number) => number;
};
// (Undefined if this browser can't: SIMD, phones since 2021, Safari since 16.4.)
const kernel = (): Kernel | undefined => {
	if (module === undefined) {
		try {
			module = new WebAssembly.Module(
				Uint8Array.from(atob(PICK_WASM), (c) => c.charCodeAt(0)),
			);
		} catch {
			module = null;
		}
	}
	if (!module) {
		return undefined;
	}
	const e = new WebAssembly.Instance(module).exports as unknown as {
		mem: WebAssembly.Memory;
		run: (n: number, beats: number) => number;
	};
	return {
		mem: () => e.mem.buffer,
		grow: (bytes) => {
			const more = Math.ceil((bytes - e.mem.buffer.byteLength) / 65_536);
			if (more > 0) {
				e.mem.grow(more);
			}
		},
		run: e.run,
	};
};
const plainly = (): Kernel => {
	let mem = new ArrayBuffer(0);
	return {
		mem: () => mem,
		grow: (bytes) => {
			if (bytes > mem.byteLength) {
				const more = new ArrayBuffer(Math.ceil(bytes / 65_536) * 65_536);
				new Uint8Array(more).set(new Uint8Array(mem));
				mem = more;
			}
		},
		run: (n, beats) => runPlain(mem, n, beats),
	};
};

export const pickerOf = (from: PickFrom, simd = true) => {
	const { n, kc } = from;
	const { at: R, end } = rooms(AT.end, {
		film: 16 * n,
		next: KQ * n,
		order: 2 * n,
		place: 2 * n,
		of: 2 * n,
		left: n,
		start: 4 * (kc + 1),
		group: kc,
		centers: 32 * kc,
		own: 4 * from.men,
	});
	const k = (simd ? kernel() : undefined) ?? plainly();
	k.grow(end);
	const buf = k.mem();
	new Uint8Array(buf, R.film, 16 * n).set(from.film);
	new Int8Array(buf, R.next, KQ * n).set(from.next);
	new Uint16Array(buf, R.order, n).set(from.order);
	new Uint16Array(buf, R.place, n).set(from.place);
	new Uint16Array(buf, R.of, n).set(from.of);
	new Uint8Array(buf, R.left, n).set(from.left);
	new Int32Array(buf, R.start, kc + 1).set(from.start);
	new Uint8Array(buf, R.group, kc).set(from.group);
	const centers = new Int16Array(buf, R.centers, 16 * kc);
	for (const [g, c] of from.centers.entries()) {
		for (const [i, v] of c.entries()) {
			centers[g * 16 + i] = Math.floor(v * FINER + 0.5);
		}
	}
	const sums = new Float32Array(buf, AT.sums, 12 * WIDE);
	for (const [i, row] of from.W.entries()) {
		for (const [c, v] of row.entries()) {
			sums[c * 12 + i] = v;
		}
	}
	new Int16Array(buf, AT.signs, KF).set(from.sgF);
	new Int16Array(buf, AT.signsQ, KQ).set(from.sgQ);
	// (Those that are nothing yet: each its own.)
	new Uint8Array(buf, AT.mirror, ROOM).set(
		Uint8Array.from({ length: ROOM }, (_, k) => from.mirror[k] ?? k),
	);
	new Uint8Array(buf, AT.codes, ROOM * BEATS).set(from.codes);
	const looks = new Float64Array(buf, AT.looks, 3 * LOOKS.length);
	for (const [i, l] of LOOKS.entries()) {
		const by = Math.abs(l) / HZ;
		const far = by > 0.7;
		looks[3 * i] = l;
		looks[3 * i + 1] = (far ? 0.7 : 1) / by;
		looks[3 * i + 2] = 6 * (far ? 0.4 : 0.6);
	}
	return {
		// What everything costs: as choose.ts has it.
		prices(
			by: GoesBy,
			counts: Omit<Counts, "n" | "groups">,
			other: Int32Array,
			kind: Uint8Array,
			beats: number[],
			aloft: number[],
		) {
			const b = k.mem();
			new Float64Array(b, AT.by, GOES_BY.length).set(GOES_BY.map((q) => by[q]));
			const all: Counts = { ...counts, n, groups: kc };
			new Int32Array(b, AT.counts, COUNTS.length).set(
				COUNTS.map((q) => all[q]),
			);
			new Int32Array(b, AT.other, ROOM * ROOM).set(other);
			new Uint8Array(b, AT.kind, ROOM * ROOM).set(kind);
			new Float64Array(b, AT.beats, beats.length).set(beats);
			new Float64Array(b, AT.aloft, 2 * ROOM).set(aloft);
		},
		// The film to carry him: from which frame of his each stretch of it, and
		// which of the library's it is there (n more for its mirror image).
		run(p: PickPath): { at: number[]; film: number[]; cost: number } {
			const beats = Math.max(1, Math.ceil(p.n / BEAT));
			const m = p.n + 2 * PAD;
			const sizes = {} as Record<Exclude<keyof Where, keyof typeof R>, number>;
			for (const q of PATHS) {
				sizes[q] = 4 * m;
			}
			sizes.ball = m;
			// (The cosine and the sine of the way he is told to face, and to the hoop.)
			sizes.turns = 16 * beats;
			sizes.lean = FACINGS * beats;
			// (Each change of film kept: when, to which frame, from which before it.)
			sizes.seg = 6 * CHANGES * (beats + 2);
			const { at: P, end: to } = rooms(end, sizes);
			k.grow(to);
			const b = k.mem();
			for (const q of PATHS) {
				new Float32Array(b, P[q], m).set(p[q]);
			}
			new Uint8Array(b, P.ball, m).set(p.ball);
			new Uint8Array(b, P.lean, FACINGS * beats).set(
				p.lean.subarray(0, FACINGS * beats),
			);
			const own = new Int32Array(b, R.own, from.men);
			if (p.own) {
				own.set(p.own);
			} else {
				own.fill(0);
			}
			const turns = new Float32Array(b, P.turns, 4 * beats);
			for (let i = 0; i < beats; i++) {
				const at = Math.min(p.n - 1, i * BEAT) + PAD;
				turns[i * 4] = Math.cos(p.yaw[at]!);
				turns[i * 4 + 1] = Math.sin(p.yaw[at]!);
				if (p.ball[at]! > 0) {
					turns[i * 4 + 2] = Math.cos(p.goal[at]!);
					turns[i * 4 + 3] = Math.sin(p.goal[at]!);
				}
			}
			const where: Where = { ...R, ...P };
			new Int32Array(b, AT.where, WHERE.length).set(WHERE.map((q) => where[q]));
			const s = k.run(p.n, beats);
			const cost = new Float64Array(b, AT.cost, 1)[0]!;
			const seg = new Uint16Array(b, P.seg, 3 * CHANGES * (beats + 2));
			const at: number[] = [];
			const film: number[] = [];
			for (let i = s; i !== 0xff_ff; i = seg[3 * i + 2]!) {
				at.push(seg[3 * i]!);
				film.push(seg[3 * i + 1]!);
			}
			at.reverse();
			film.reverse();
			// (Over to the very frame it would have been on at: no change at all.)
			let kept = 0;
			for (let i = 0; i < at.length; i++) {
				if (i === 0 || film[i] !== film[kept - 1]! + at[i]! - at[kept - 1]!) {
					at[kept] = at[i]!;
					film[kept] = film[i]!;
					kept++;
				}
			}
			at.length = film.length = kept;
			return { at, film, cost: cost / p.n };
		},
	};
};

// Each step of it as pick.wat has it, one number after another.
const top = (x: number) => Math.max(-TOP - 1, Math.min(TOP, Math.trunc(x))) | 0;
const near = (x: number) => Math.floor(x + 0.5);
const runPlain = (mem: ArrayBuffer, n: number, beats: number): number => {
	const f64 = new Float64Array(mem);
	const f32 = new Float32Array(mem);
	const i32 = new Int32Array(mem);
	const i16 = new Int16Array(mem);
	const u16 = new Uint16Array(mem);
	const i8 = new Int8Array(mem);
	const u8 = new Uint8Array(mem);
	const W = Object.fromEntries(
		WHERE.map((q, i) => [q, i32[AT.where / 4 + i]!]),
	) as Where;
	const by = Object.fromEntries(
		GOES_BY.map((q, i) => [q, f64[AT.by / 8 + i]!]),
	) as GoesBy;
	const C = Object.fromEntries(
		COUNTS.map((q, i) => [q, i32[AT.counts / 4 + i]!]),
	) as Counts;
	const N = C.n;
	const never = top(by.never / by.unit);
	// His path at the frame `at`, told off the way `off` has it there.
	const says = (
		at: number,
		off: number,
		turn: number,
		to: number,
		hoop: boolean,
	) => {
		const sum = new Float32Array(12);
		let col = AT.sums / 4;
		const add = (v: number) => {
			const w = Math.fround(v);
			for (let i = 0; i < 12; i++) {
				sum[i] = sum[i]! + Math.fround(f32[col + i]! * w);
			}
			col += 12;
		};
		const x = f32[W.x / 4 + at]!;
		const y = f32[W.y / 4 + at]!;
		const th = f32[off / 4 + at]!;
		const c = f32[turn / 4]!;
		const s = f32[turn / 4 + 1]!;
		for (let l = 0; l < LOOKS.length; l++) {
			const row = AT.looks / 8 + 3 * l;
			const then = at + f64[row]!;
			const dx = f32[W.x / 4 + then]! - x;
			const dy = f32[W.y / 4 + then]! - y;
			add((dx * c + dy * s) * f64[row + 1]!);
			add((dy * c - dx * s) * f64[row + 1]!);
			add((f32[off / 4 + then]! - th) * f64[row + 2]!);
		}
		if (hoop) {
			add(f32[W.hoopF / 4 + at]!);
			add(f32[W.hoopS / 4 + at]!);
		}
		const by32 = Math.fround(by.says);
		for (let i = 0; i < 16; i++) {
			const v = i < 12 ? Math.fround(Math.fround(sum[i]! * by32) + 0.5) : 0;
			const w = Math.max(-8191, Math.min(8191, Math.floor(v)));
			i16[to / 2 + i] = w;
			i16[to / 2 + 16 + i] = w * i16[AT.signs / 2 + i]!;
		}
	};
	// What having the ball as he does counts for each way of having it.
	const table = (has: number, beat: number) => {
		for (let k = 0; k < ROOM; k++) {
			const other = i32[AT.other / 4 + has * ROOM + k]!;
			const way = u8[AT.kind + has * ROOM + k]!;
			const mir = u8[AT.mirror + k]!;
			let nearest = TOP;
			for (let u = 0; u < BEATS; u++) {
				const off = Math.abs((u + 0.5) / BEATS - beat);
				const each = f64[AT.beats / 8 + way]!;
				const more =
					way === 0
						? 0
						: way === 1
							? each * Math.min(off, 1 - off)
							: each * off * off;
				const cost = other + top(near(more / by.unit));
				i32[AT.costs / 4 + u8[AT.codes + k * BEATS + u]!] = cost;
				i32[AT.costs / 4 + 256 + u8[AT.codes + mir * BEATS + u]!] = cost;
				nearest = Math.min(nearest, cost);
			}
			i32[AT.kinds / 4 + k] = nearest;
			i32[AT.kinds / 4 + ROOM + mir] = nearest;
		}
	};
	// (Him as he is now: how low and how much that counts, the row his room to
	// lean is in; the way to the hoop, and a pass's, from how he is told to face
	// - steps of ROUND - and how much each counts.)
	let low = 0;
	let lowBy = 0;
	let room = 0;
	let goal = 0;
	let line = 0;
	let told = 0;
	let lineBy = 0;
	const round = (a: number) => ((a % ROUND) + ROUND) % ROUND;
	const off2 = (a: number) => {
		const d = Math.min(a, ROUND - a);
		return d * d;
	};
	const dot = (row: number, at: number, bytes: boolean): number => {
		let d = 0;
		for (let i = 0; i < 16; i++) {
			const e =
				i16[row / 2 + i]! -
				(bytes ? (i < KF ? i8[at + i]! * FINER : 0) : i16[at / 2 + i]!);
			d += e * e;
		}
		return d;
	};
	// How far the `j`th film frame (as they are looked through) goes from the
	// way he goes.
	const fits = (j: number, mir: number): number => {
		const at = W.film + 16 * j;
		const ball = u8[at + 10]!;
		let d =
			i32[AT.costs / 4 + mir * 256 + ball]! +
			((u8[at + 13]! * C.dear) >> 8) +
			i32[W.own / 4 + u16[W.of / 2 + j]!]!;
		if (d >= never) {
			return d;
		}
		let way = 0;
		let row = mir;
		const face = mir ? -i8[at + 12]! : i8[at + 12]!;
		if (ball >= OTHER) {
			if (lineBy > 0) {
				d += (off2(round(line + face)) * lineBy) >> 8;
			}
		} else if (ball >= WITH) {
			const a = round(goal + face);
			d += (off2(a) * told) >> 8;
			way = (FACINGS - Math.floor((a + 5) / 10)) % FACINGS;
			row += 2;
		}
		if (lowBy > 0) {
			const e = Math.max(-1023, Math.min(1023, low - i16[at / 2 + 7]!));
			d += (e * e * lowBy) >> 12;
		}
		const over = i8[at + 11]! - u8[room + way]!;
		if (over > 0) {
			d += (over * over * C.lean) >> 4;
		}
		return d + dot(AT.path + 32 * row, at, true);
	};
	const FOUND = AT.found / 4;
	const FAR = AT.far / 4;
	// THE FILM THAT GOES HIS WAY BEST: the `most` nearest of the groups he is
	// among - the furthest of them on top (a heap), out as a nearer one comes.
	const look = (under: number): number => {
		const G = AT.nearest / 4;
		const D = AT.nearestBy / 4;
		const last = C.near - 1;
		i32.fill(TOP, D, D + C.near);
		for (let x = 0; x < 2; x++) {
			for (let g = 0; g < C.groups; g++) {
				const kind = u8[W.group + g]!;
				let d = i32[AT.kinds / 4 + x * ROOM + (kind & (ROOM - 1))]!;
				if (d >= never) {
					continue;
				}
				const row = x + (kind & OFF_HOOP ? 2 : 0);
				d += dot(AT.path + 32 * row, W.centers + 32 * g, false);
				if (d >= i32[D + last]!) {
					continue;
				}
				let r = last;
				while (r > 0 && i32[D + r - 1]! > d) {
					i32[D + r] = i32[D + r - 1]!;
					i32[G + r] = i32[G + r - 1]!;
					r--;
				}
				i32[D + r] = d;
				i32[G + r] = x * C.groups + g;
			}
		}
		let m = 0;
		for (let r = 0; r < C.near && i32[D + r]! < TOP; r++) {
			const mir = i32[G + r]! >= C.groups ? 1 : 0;
			const g = i32[G + r]! - mir * C.groups;
			const to = i32[W.start / 4 + g + 1]!;
			for (let j = i32[W.start / 4 + g]!; j < to; j++) {
				const d = fits(j, mir);
				let i: number;
				if (m < C.most) {
					if (d >= under) {
						continue;
					}
					i = m++;
					while (i > 0) {
						const u = (i - 1) >> 1;
						if (i32[FAR + u]! >= d) {
							break;
						}
						i32[FAR + i] = i32[FAR + u]!;
						i32[FOUND + i] = i32[FOUND + u]!;
						i = u;
					}
				} else {
					if (d >= i32[FAR]!) {
						continue;
					}
					i = 0;
					for (;;) {
						let c = 2 * i + 1;
						if (c >= m) {
							break;
						}
						if (c + 1 < m && i32[FAR + c + 1]! > i32[FAR + c]!) {
							c++;
						}
						if (i32[FAR + c]! <= d) {
							break;
						}
						i32[FAR + i] = i32[FAR + c]!;
						i32[FOUND + i] = i32[FOUND + c]!;
						i = c;
					}
				}
				i32[FAR + i] = d;
				i32[FOUND + i] = u16[W.order / 2 + j]! + mir * N;
			}
		}
		return m;
	};
	// (How far round from the way he is told to face the film `w` has him.)
	const facing = (own: number, mir: number): number => {
		const at = W.film + 16 * u16[W.place / 2 + own]!;
		const ball = u8[at + 10]!;
		return ball < WITH || ball >= OTHER
			? 0
			: round(goal + (mir ? -i8[at + 12]! : i8[at + 12]!));
	};
	// (The two rows of ways, one after the other: this beat's, and the next's.)
	let now = 0;
	const IDX = AT.ways / 4;
	const SEG = AT.segs / 4;
	const COST = AT.cost / 8;
	const least = (count: number, row: number): number => {
		const k = Math.min(count, C.beam);
		for (let a = 0; a < k; a++) {
			let b = a;
			for (let x = a + 1; x < count; x++) {
				if (f64[COST + row + x]! < f64[COST + row + b]!) {
					b = x;
				}
			}
			if (b !== a) {
				for (const [r, o] of [
					[f64, COST],
					[i32, IDX],
					[i32, SEG],
				] as const) {
					const t = r[o + row + a]!;
					r[o + row + a] = r[o + row + b]!;
					r[o + row + b] = t;
				}
			}
		}
		return k;
	};
	let segs = 0;
	const keep = (at: number, film: number, from: number): number => {
		u16[W.seg / 2 + 3 * segs] = at;
		u16[W.seg / 2 + 3 * segs + 1] = film;
		u16[W.seg / 2 + 3 * segs + 2] = from;
		return segs++;
	};
	// (What film the `i`th way has shown in the last `again` frames: from which to
	// which, eight stretches of it at most.)
	const shown = (i: number, seg: number, then: number) => {
		const since = then - C.again;
		for (let k = 0; k < SHOWN; k++) {
			const o = AT.shown / 4 + 2 * (SHOWN * i + k);
			if (seg === 0xff_ff || then < since) {
				i32[o] = 1;
				i32[o + 1] = 0;
				continue;
			}
			const at = u16[W.seg / 2 + 3 * seg]!;
			const film = u16[W.seg / 2 + 3 * seg + 1]!;
			i32[o] = film + Math.max(at, since) - at - C.beside;
			i32[o + 1] = film + then - at + C.beside;
			then = at;
			seg = u16[W.seg / 2 + 3 * seg + 2]!;
		}
	};
	const again = (i: number, w: number): boolean => {
		for (let k = 0; k < SHOWN; k++) {
			const o = AT.shown / 4 + 2 * (SHOWN * i + k);
			if (w >= i32[o]! && w <= i32[o + 1]!) {
				return true;
			}
		}
		return false;
	};
	let count = 0;
	let was = -1;
	for (let b = 0; b < beats; b++) {
		const then = Math.min(n - 1, b * BEAT);
		const at = then + PAD;
		const turn = W.turns + 16 * b;
		says(at, W.yaw, turn, AT.path, true);
		low = near(f32[W.low / 4 + at]! * by.low);
		const lb = f32[W.lowBy / 4 + at]!;
		lowBy = Math.min(2000, near(lb * lb * by.lowBy));
		room = W.lean + FACINGS * b;
		const has = u8[W.ball + at]!;
		const beat = f32[W.beat / 4 + at]!;
		let turns = 0;
		if (has > 0) {
			says(at, W.goal, turn + 8, AT.path + 64, false);
			const yaw = f32[W.yaw / 4 + at]!;
			const free = f32[W.told / 4 + at]!;
			goal = round(near((f32[W.goal / 4 + at]! - yaw) / by.face));
			line = round(near((f32[W.line / 4 + at]! - yaw) / by.face));
			told = near(free * by.told);
			lineBy = has === COMES || has === COMES + 1 ? near(by.line) : 0;
			turns = by.turn * (1 - free);
		}
		if (has !== 0 || was !== 0) {
			was = has;
			table(has, beat);
		}
		const change =
			by.change +
			(beat > f64[AT.aloft / 8 + 2 * has]! &&
			beat < f64[AT.aloft / 8 + 2 * has + 1]!
				? by.aloft
				: 0);
		const to = WAYS - now;
		if (b === 0) {
			count = look(TOP);
			for (let i = 0; i < count; i++) {
				i32[IDX + to + i] = i32[FOUND + i]!;
				f64[COST + to + i] = i32[FAR + i]! * by.unit;
				i32[SEG + to + i] = keep(0, i32[FOUND + i]!, 0xff_ff);
			}
			count = least(count, to);
			now = to;
			continue;
		}
		// (On in the film each is on.)
		let alive = 0;
		let best = 1e9;
		let worst = 0;
		let well = 0;
		for (let i = 0; i < count; i++) {
			const w = i32[IDX + now + i]!;
			const mir = w >= N ? 1 : 0;
			const own = w - mir * N;
			if (u8[W.left + own]! < BEAT + 1) {
				continue;
			}
			const u = fits(u16[W.place / 2 + own + BEAT]!, mir) * by.unit;
			const c = f64[COST + now + i]! + u;
			i32[IDX + to + alive] = w + BEAT;
			f64[COST + to + alive] = c;
			i32[SEG + to + alive] = i32[SEG + now + i]!;
			worst = Math.max(worst, c);
			if (c < best) {
				best = c;
				well = u;
			}
			alive++;
		}
		let made = alive;
		if (
			alive === 0 ||
			well >= by.never ||
			(b % C.each === 0 && (well > by.fine || b % (2 * C.each) === 0))
		) {
			// (Or over to other film, from the best few.)
			const from = Math.min(C.from, count);
			for (let i = 0; i < from; i++) {
				const w = i32[IDX + now + i]!;
				const mir = w >= N ? 1 : 0;
				const own = w - mir * N;
				const j = own + Math.min(BEAT, u8[W.left + own]!);
				shown(i, i32[SEG + now + i]!, then);
				for (let k = 0; k < KQ; k++) {
					const v = i8[W.next + j * KQ + k]!;
					i16[AT.on / 2 + mir * GOES_ON * KQ + i * KQ + k] = v;
					i16[AT.on / 2 + (1 - mir) * GOES_ON * KQ + i * KQ + k] =
						v * i16[AT.signsQ / 2 + k]!;
				}
				i32[AT.faces / 4 + i] = has > 0 ? facing(j, mir) : 0;
			}
			// (Enough of them on already: only film that could still be among the
			// best few, come to from the best of them.)
			const m = look(
				alive < C.beam
					? TOP
					: top((worst - f64[COST + now]! - change) / by.unit),
			);
			for (let c = 0; c < m; c++) {
				const w = i32[FOUND + c]!;
				const mir = w >= N ? 1 : 0;
				const own = w - mir * N;
				const faces = has > 0 ? facing(own, mir) : 0;
				let least = 1e9;
				let which = 0;
				for (let i = 0; i < from; i++) {
					let d = 0;
					for (let k = 0; k < KQ; k++) {
						const e =
							i16[AT.on / 2 + mir * GOES_ON * KQ + i * KQ + k]! -
							i8[W.next + own * KQ + k]!;
						d += e * e;
					}
					const so =
						f64[COST + now + i]! +
						change +
						turns * off2(round(faces - i32[AT.faces / 4 + i]!)) +
						d * by.apart;
					// (None it has only just shown.)
					if (so < least && !again(i, w)) {
						least = so;
						which = i;
					}
				}
				i32[IDX + to + made] = w;
				f64[COST + to + made] = least + i32[FAR + c]! * by.unit;
				i32[SEG + to + made] = -1 - which;
				made++;
			}
		}
		count = least(made, to);
		for (let i = 0; i < count; i++) {
			const s = i32[SEG + to + i]!;
			if (s < 0) {
				i32[SEG + to + i] = keep(
					then,
					i32[IDX + to + i]!,
					i32[SEG + now - 1 - s]!,
				);
			}
		}
		now = to;
	}
	const s = i32[SEG + now]!;
	f64[COST] = f64[COST + now]!;
	return s;
};
