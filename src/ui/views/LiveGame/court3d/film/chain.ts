import type { FootStep } from "../possession/footsteps.ts";
import { goesX, goesY } from "../possession/legRoom.ts";
import {
	AT,
	BALL,
	BEATS,
	FACE,
	FILM_HZ,
	type FilmLib,
	FOOT_N,
	isLeap,
	FREE_FROM,
	FREE_PER,
	isFree,
	isShot,
	LEAP_DOWN,
	LEAP_FROM,
	SAID_MIRROR,
	SAID_N,
	SAID_SIGN,
	SHOT_FROM,
} from "./library.ts";

// A MAN GOING AS FILMED MEN DID: stretches of film one after another (see
// choose.ts), each run into the next, over the very path and the very turns the
// game has him on. What is kept of it is only which film when: how he carries
// himself and where his feet are is read off the film at any moment, the same
// whenever it is asked for - and his feet come down where his steps have them
// (see stepsOn), and stay there.

export const FILM_MS = 1000 / FILM_HZ;
// All that is read at a moment: how he carries himself (see library.ts SAID),
// then each foot.
export const READS = SAID_N + 2 * FOOT_N;
export const FEET_AT = SAID_N;

export type FilmChain = {
	// His from `from` till `to` (ms). `n` frames of film from t0 on: some more
	// of it either side, for him to ease into it and out of.
	from: number;
	to: number;
	t0: number;
	n: number;
	// How long his legs are, next to a typical man's.
	size: number;
	// The stretches: from which of those frames each, and which frame of the
	// library it is there.
	at: number[];
	film: number[];
	// (Where the film runs a little ahead of that or behind, so that he leaves
	// the floor, lets go of his shot and comes down as he does in the game: how
	// much, frames, at each of these - eased from one to the next.)
	bend?: [at: number, by: number][];
	// (How far off the game's path he is at every GIVE_EACH of its frames: x, y,
	// GIVE_ONE of a foot each - see givesOver.)
	give?: Int16Array;
	// (How far round from the way he is told to face he faces, at each of its
	// frames, TURN_ONE of a radian each: none anywhere, not there - see
	// turnsOver.)
	turn?: Int16Array;
};
// How far ahead of his frames the film is at the frame `x`.
export const bendAt = (ch: FilmChain, x: number): number => {
	const { bend } = ch;
	if (!bend) {
		return 0;
	}
	for (let i = 1; i < bend.length; i++) {
		const [b, to] = bend[i]!;
		if (x < b) {
			const [a, from] = bend[i - 1]!;
			if (x <= a) {
				return 0;
			}
			const u = (x - a) / (b - a);
			return from + (to - from) * u * u * (3 - 2 * u);
		}
	}
	return 0;
};

// How far on in the film of its `s`th stretch he is at the frame `x`.
export const onFilm = (ch: FilmChain, s: number, x: number): number =>
	x - ch.at[s]! + bendAt(ch, x);

// The film changes over this many frames either side: a trunk, heavy, over more
// of them than arms and legs (come over as quick as they do, how far he leans
// jolts - more than any man's on film).
export const SEAM = { limbs: 2.5, trunk: 6, faces: 6 };
const TWO_PI = 2 * Math.PI;
const TRUNK = new Uint8Array(READS);
for (const k of ["lean", "twist", "tilt", "sideBend", "hipTilt"] as const) {
	TRUNK[AT[k]] = 1;
}
// (How much of what is between the two of them is his, `by` frames past it.)
const seamAt = (by: number, over: number): number => {
	const d = Math.abs(by) / over;
	return d >= 1
		? 0
		: 0.5 * (1 - d) * (1 - d) * (1 + 2 * d) * (by >= 0 ? 1 : -1);
};
const wrap = (a: number) => a - TWO_PI * Math.round(a / TWO_PI);
// (Which of them go round: each foot's way, and each knee's off it.)
const ROUND = new Uint8Array(READS);
ROUND[AT.kneeOutN] = 1;
ROUND[AT.kneeOutF] = 1;
ROUND[FEET_AT + 4] = 1;
ROUND[FEET_AT + FOOT_N + 4] = 1;
// (A mirror image's numbers: whose each is, and which way round.)
const FROM = new Uint8Array(READS);
const SIGN = new Int8Array(READS);
for (let i = 0; i < SAID_N; i++) {
	FROM[i] = SAID_MIRROR[i]!;
	SIGN[i] = SAID_SIGN[i]!;
}
for (const foot of [0, 1]) {
	for (let k = 0; k < FOOT_N; k++) {
		FROM[FEET_AT + foot * FOOT_N + k] = FEET_AT + (1 - foot) * FOOT_N + k;
		SIGN[FEET_AT + foot * FOOT_N + k] = k === 1 || k === 4 ? -1 : 1;
	}
}

// (How much one of each is.)
const scales = new WeakMap<FilmLib, Float64Array>();
const scaleOf = (lib: FilmLib): Float64Array => {
	let s = scales.get(lib);
	if (!s) {
		s = Float64Array.from({ length: READS }, (_, k) =>
			k < SAID_N ? lib.head.say[k]! : lib.head.foot[(k - SAID_N) % FOOT_N]!,
		);
		scales.set(lib, s);
	}
	return s;
};
// (How much of each of the four frames round a moment.)
const W4 = new Float64Array(4);
// The library's frame `film`, `u` frames on (as far as a few past the end of
// its stretch: on as it was going), the numbers from `a` up to `b` of it, on
// the curve through the frames - into `out`, all of it `w` times over, on top
// of what is there.
export const addFilm = (
	lib: FilmLib,
	film: number,
	u: number,
	a: number,
	b: number,
	w: number,
	out: Float64Array,
): void => {
	const mir = film >= lib.n;
	const first = mir ? film - lib.n : film;
	const end = lib.end[first]!;
	let j = first + Math.floor(u);
	let f = u - Math.floor(u);
	if (j < first && (j < 0 || lib.end[j] !== end)) {
		// (No film before the start of it.)
		j = first;
		f = 0;
	}
	// (The four frames from here on - those past the end as it was going there.)
	const base = Math.min(j, end) - 1;
	W4.fill(0);
	const put = (i: number, c: number) => {
		if (i <= end) {
			W4[i - base] = W4[i - base]! + c;
		} else {
			W4[end - base] = W4[end - base]! + c * (1 + i - end);
			W4[end - 1 - base] = W4[end - 1 - base]! - c * (i - end);
		}
	};
	if (f === 0) {
		put(j, w);
	} else {
		const starts = j === 0 || lib.end[Math.min(j - 1, end)] !== end;
		put(starts ? j : j - 1, ((2 - f) * f - 1) * f * 0.5 * w);
		put(j, ((3 * f - 5) * f * f + 2) * 0.5 * w);
		put(j + 1, ((4 - 3 * f) * f + 1) * f * 0.5 * w);
		put(j + 2, (f - 1) * f * f * 0.5 * w);
	}
	const scale = scaleOf(lib);
	const { say, foot } = lib;
	const { mid } = lib.head;
	const says = Math.min(b, SAID_N);
	for (let k = a; k < says; k++) {
		out[k] = out[k]! + (mir ? mid[FROM[k]!]! * SIGN[k]! : mid[k]!) * w;
	}
	for (let r = 0; r < 4; r++) {
		const c = W4[r]!;
		if (c === 0) {
			continue;
		}
		const s0 = (base + r) * SAID_N;
		const f0 = (base + r) * 2 * FOOT_N - SAID_N;
		if (mir) {
			for (let k = a; k < says; k++) {
				const q = FROM[k]!;
				out[k] = out[k]! + say[s0 + q]! * scale[q]! * SIGN[k]! * c;
			}
			for (let k = Math.max(a, SAID_N); k < b; k++) {
				const q = FROM[k]!;
				out[k] = out[k]! + foot[f0 + q]! * scale[q]! * SIGN[k]! * c;
			}
		} else {
			for (let k = a; k < says; k++) {
				out[k] = out[k]! + say[s0 + k]! * scale[k]! * c;
			}
			for (let k = Math.max(a, SAID_N); k < b; k++) {
				out[k] = out[k]! + foot[f0 + k]! * scale[k]! * c;
			}
		}
	}
};
const OLD = new Float64Array(READS);
const NEW = new Float64Array(READS);
// How he is at `t`: the numbers from `a` up to `b` (all of them), into `out`.
export const chainAt = (
	lib: FilmLib,
	ch: FilmChain,
	t: number,
	out: Float64Array,
	a = 0,
	b = READS,
): void => {
	const x = Math.max(0, Math.min(ch.n - 1, (t - ch.t0) / FILM_MS));
	const { at, film } = ch;
	let i = 0;
	for (let n = at.length; n - i > 1;) {
		const mid = (i + n) >> 1;
		if (at[mid]! > x) {
			n = mid;
		} else {
			i = mid;
		}
	}
	out.fill(0, a, b);
	addFilm(lib, film[i]!, onFilm(ch, i, x), a, b, 1, out);
	// (Where the film changes, near by: the two of them brought together over
	// it, half of what is between them each.)
	for (let s = Math.max(1, i - 3); s < at.length; s++) {
		const by = x - at[s]!;
		if (by <= -SEAM.trunk) {
			break;
		}
		if (by >= SEAM.trunk) {
			continue;
		}
		const w = seamAt(by, SEAM.limbs);
		const slow = seamAt(by, SEAM.trunk);
		OLD.fill(0, a, b);
		NEW.fill(0, a, b);
		addFilm(lib, film[s - 1]!, onFilm(ch, s - 1, at[s]!), a, b, 1, OLD);
		addFilm(lib, film[s]!, onFilm(ch, s, at[s]!), a, b, 1, NEW);
		for (let k = a; k < b; k++) {
			const gap = OLD[k]! - NEW[k]!;
			out[k] = out[k]! + (ROUND[k] ? wrap(gap) : gap) * (TRUNK[k] ? slow : w);
		}
	}
};

// WHICH WAY HE FACES ON HIS DRIBBLE, at the frame `x` of it (radians, as the
// game turns): so far round from the way to the hoop he goes at (`goal`, there)
// as the man on film is - or, film of a man without the ball, as he is told to
// (`told`) - come round from the one film to the next as they change.
const faceOf = (
	lib: FilmLib,
	film: number,
	u: number,
	x: number,
	goal: (x: number) => number,
	told: (x: number) => number,
): number => {
	const mir = film >= lib.n;
	const first = mir ? film - lib.n : film;
	const j = Math.min(first + u, lib.end[first]!);
	const has = lib.down[j]! >> 4;
	return has === BALL.none || has >= BALL.comes
		? told(x)
		: goal(x) + (mir ? FACE : -FACE) * lib.face[j]!;
};
export const facesAt = (
	lib: FilmLib,
	ch: FilmChain,
	x: number,
	goal: (x: number) => number,
	told: (x: number) => number,
): number => {
	const { at, film } = ch;
	let i = at.length - 1;
	while (i > 0 && at[i]! > x) {
		i--;
	}
	let yaw = faceOf(lib, film[i]!, x - at[i]!, x, goal, told);
	for (let s = Math.max(1, i - 3); s < at.length; s++) {
		const by = x - at[s]!;
		if (by <= -SEAM.faces) {
			break;
		}
		if (by < SEAM.faces) {
			const on = at[s]!;
			const gap = wrap(
				faceOf(lib, film[s - 1]!, on - at[s - 1]!, on, goal, told) -
					faceOf(lib, film[s]!, 0, on, goal, told),
			);
			yaw += gap * seamAt(by, SEAM.faces);
		}
	}
	return yaw;
};

// HIS JUMP SHOT ON FILM: where along it - frames of the library, and parts of
// one - he leaves the floor, lets go of the ball and is down again, the frame
// `film` one of it.
export const shotOn = (
	lib: FilmLib,
	film: number,
): { off: number; go: number; land: number } | undefined => {
	const j = film >= lib.n ? film - lib.n : film;
	const { down, beat, end } = lib;
	if (!isShot(down[j]! >> 4)) {
		return undefined;
	}
	const last = end[j]!;
	const go = j + SHOT_FROM - (beat[j]! * BEATS) / 256;
	// (Up, by half frames, round about then.)
	const up = (h: number) => {
		const i = h >> 1;
		return (
			i >= 0 && end[i] === last && (down[i]! & (h & 1 ? 0b1010 : 0b0101)) === 0
		);
	};
	const mid = Math.round(go * 2);
	let on = mid;
	for (let by = 0; by < 8 && !up(on); by++) {
		on = mid + (by & 1 ? by >> 1 : -(by >> 1));
	}
	if (!up(on)) {
		return undefined;
	}
	let a = on;
	while (up(a - 1)) {
		a--;
	}
	let b = on;
	while (up(b + 1)) {
		b++;
	}
	return { off: (a - 0.5) / 2, go, land: (b + 0.5) / 2 };
};
// The film run so that he does each of those as he does in the game (`when`:
// frames of the chain).
const BEND_IN = 5;
const BEND_OUT = 6;
const BEND_MOST = 3;
type Bend = [at: number, by: number];
// (The film on then - as filmed, not its mirror image - and how far on in it.)
const filmThen = (
	lib: FilmLib,
	ch: FilmChain,
	x: number,
): { j: number; on: number; mir: boolean } => {
	const { at, film } = ch;
	let i = at.length - 1;
	while (i > 0 && at[i]! > x) {
		i--;
	}
	const mir = film[i]! >= lib.n;
	const first = film[i]! - (mir ? lib.n : 0);
	const on = first + x - at[i]!;
	return {
		j: Math.max(first, Math.min(Math.round(on), lib.end[first]!)),
		on,
		mir,
	};
};
const keep = (v: number, most: number) => Math.max(-most, Math.min(most, v));
export const shotBends = (
	lib: FilmLib,
	ch: FilmChain,
	when: { off: number; go: number; land: number },
): Bend[] => {
	const by = (x: number, what: "off" | "go" | "land"): number | undefined => {
		const { j, on } = filmThen(lib, ch, x);
		const shot = shotOn(lib, j);
		return shot && shot[what] - on;
	};
	const go = by(when.go, "go");
	if (go === undefined) {
		return [];
	}
	const mid = keep(go, BEND_MOST);
	// (Never held up or hurried along more than half as much again between two
	// of them.)
	const off =
		mid + keep((by(when.off, "off") ?? mid) - mid, (when.go - when.off) / 3);
	const land =
		mid + keep((by(when.land, "land") ?? mid) - mid, (when.land - when.go) / 3);
	return [
		[when.off, off],
		[when.go, mid],
		[when.land, land],
	];
};
// (His free throw: as he lets it go.)
export const freeBends = (lib: FilmLib, ch: FilmChain, go: number): Bend[] => {
	const { j, on } = filmThen(lib, ch, go);
	return isFree(lib.down[j]! >> 4)
		? [
				[
					go,
					keep(
						j + FREE_FROM - (lib.beat[j]! * BEATS * FREE_PER) / 256 - on,
						BEND_MOST,
					),
				],
			]
		: [];
};
// (Up in any other jump: off the floor, and down again.)
const leapOn = (
	lib: FilmLib,
	film: number,
): { off: number; land: number } | undefined => {
	const { down, beat, end } = lib;
	if (!isLeap(down[film]! >> 4)) {
		return undefined;
	}
	const on = (j: number) => (beat[j]! * BEATS) / 256;
	const near = (j: number) =>
		j >= 0 && end[j] === end[film] && isLeap(down[j]! >> 4);
	let a = film;
	while (on(a) > LEAP_FROM && near(a - 1) && on(a - 1) < on(a)) {
		a--;
	}
	while (on(a) <= LEAP_FROM && near(a + 1) && on(a + 1) <= LEAP_FROM) {
		a++;
	}
	let b = a;
	while (on(b) < LEAP_DOWN && near(b + 1) && on(b + 1) > on(b)) {
		b++;
	}
	return on(a) <= LEAP_FROM && on(b) > LEAP_DOWN - 1
		? { off: a + LEAP_FROM - on(a), land: b - on(b) + LEAP_DOWN }
		: undefined;
};
export const leapBends = (
	lib: FilmLib,
	ch: FilmChain,
	when: { off: number; land: number },
): Bend[] => {
	const there = filmThen(lib, ch, (when.off + when.land) / 2);
	const leap = leapOn(lib, there.j);
	if (!leap) {
		return [];
	}
	// (Where that film is as he leaves the floor and as he is back on it, him
	// going on in it as filmed.)
	const by = there.on - (when.off + when.land) / 2;
	const off = keep(leap.off - by - when.off, BEND_MOST);
	const land = keep(leap.land - by - when.land, BEND_MOST);
	const most = (when.land - when.off) / 3;
	const mid = (off + land) / 2;
	return [
		[when.off, mid + keep(off - mid, most / 2)],
		[when.land, mid + keep(land - mid, most / 2)],
	];
};
// (And a pass into his hands, or out of them - on film of one: how far off that
// film's own it is.)
export const passOn = (
	lib: FilmLib,
	ch: FilmChain,
	x: number,
	comes: boolean,
): number | undefined => {
	const { j, on } = filmThen(lib, ch, x);
	return lib.down[j]! >> 4 === (comes ? BALL.comes : BALL.goes)
		? keep(j + SHOT_FROM - (lib.beat[j]! * BEATS) / 256 - on, BEND_MOST)
		: undefined;
};
// (All of them, one after the other: back as filmed between two far enough
// apart, straight on from the one to the other if not.)
export const bendThrough = (all: Bend[]): Bend[] => {
	const out: Bend[] = [];
	const sorted = all.toSorted((a, b) => a[0] - b[0]);
	for (const [i, [at, by]] of sorted.entries()) {
		const was = sorted[i - 1];
		if (was && at - was[0] < BEND_IN + BEND_OUT) {
			if (at - was[0] >= 1) {
				const last = out.at(-1)![1];
				out.push([at, last + keep(by - last, (at - was[0]) / 3)]);
			}
			continue;
		}
		if (was) {
			out.push([was[0] + BEND_OUT, 0]);
		}
		out.push([at - BEND_IN, 0], [at, by]);
	}
	const last = sorted.at(-1);
	if (last) {
		out.push([last[0] + BEND_OUT, 0]);
	}
	return out;
};

// Where he is at a moment: over the floor, and the way he faces.
export type Placed = { x: number; y: number; yaw: number };
// A foot at a moment, over the floor.
export type FootSpot = {
	x: number;
	y: number;
	yaw: number;
	lift: number;
	roll: number;
};
// THE GIVE IN HIS PATH. The game's path is the one he goes; the man on film went
// one much like it, never the very same: a little sooner off, a little longer
// about a turn. Held to the game's to the inch, his feet - that stay where they
// are put - would trail off behind his hips and be yanked after them. So he goes
// as the film does from moment to moment, and comes back to the game's path over
// the next second or so: never more than inches off it, `most` at the most,
// and less the more his very place matters (`firm`, at each frame: 1 as a rule).
export const GIVE = { most: 0.55, back: 0.09 };
export const GIVE_EACH = 2;
const GIVE_ONE = 1 / 256;
const GIVE_TOP = 511;
// (So many of them, for so many frames.)
export const givesLong = (n: number): number =>
	Math.floor((n + GIVE_EACH - 2) / GIVE_EACH) + 1;
export const givesOver = (
	lib: FilmLib,
	ch: FilmChain,
	// (Where the game has him at a frame of it, one before the first and one
	// after the last too.)
	him: (x: number, out: Placed) => void,
	firm: (x: number) => number,
): Int16Array => {
	const { n, at, film, size } = ch;
	const by = new Float64Array(2 * n);
	const was: Placed = { x: 0, y: 0, yaw: 0 };
	const here: Placed = { x: 0, y: 0, yaw: 0 };
	const next: Placed = { x: 0, y: 0, yaw: 0 };
	const { go } = lib;
	// (How far the film `s` goes at the frame `x`: forward, to his left.)
	const goes = (s: number, x: number): number => {
		const mir = film[s]! >= lib.n;
		const j = mir ? film[s]! - lib.n : film[s]!;
		const q = Math.max(0, Math.min(lib.end[j]!, j + x - at[s]!));
		const k = lib.end[q] === lib.end[j] ? q : j;
		goes.left = go[2 * k + 1]! * (mir ? -1 : 1);
		return go[2 * k]!;
	};
	goes.left = 0;
	him(-1, was);
	him(0, here);
	let s = 0;
	for (let x = 0; x < n; x++) {
		him(x + 1, next);
		while (s + 1 < at.length && at[s + 1]! <= x) {
			s++;
		}
		let f = goes(s, x);
		let l = goes.left;
		for (const [o, w] of [
			[s - 1, x - at[s]!],
			[s + 1, (at[s + 1] ?? Infinity) - x - 1],
		] as const) {
			// (The film changing: the two of them brought together over it.)
			const share = w < 2 && at[o] !== undefined ? 0.5 - (w + 0.5) / 5 : 0;
			if (share > 0) {
				const a = goes(o, x);
				f += (a - f) * share;
				l += (goes.left - l) * share;
			}
		}
		const k = lib.head.go * size;
		const c = Math.cos(here.yaw);
		const sn = Math.sin(here.yaw);
		by[2 * x] = (f * c + l * sn) * k - (next.x - was.x) / 2;
		by[2 * x + 1] = (f * sn - l * c) * k - (next.y - was.y) / 2;
		was.x = here.x;
		was.y = here.y;
		here.x = next.x;
		here.y = next.y;
		here.yaw = next.yaw;
	}
	// (All of it at once, a row for each frame: as near to going as the film does
	// from each to the next as leaves him near enough. Twice more, held firmer
	// wherever that was too far off.)
	const out = new Float64Array(2 * n);
	const hold = Float64Array.from(
		{ length: n },
		(_, x) => GIVE.back * GIVE.back * firm(x),
	);
	const c = new Float64Array(n);
	const d = new Float64Array(2 * n);
	const most = GIVE.most * size;
	for (let round = 0; round < 3; round++) {
		for (let x = 0; x < n; x++) {
			const first = x === 0 ? 0 : 1;
			const last = x === n - 1 ? 0 : 1;
			const m = first + last + hold[x]! + (first ? c[x - 1]! : 0);
			c[x] = -last / m;
			for (const k of [0, 1]) {
				const i = 2 * x + k;
				const b =
					(first ? (by[i - 2]! + by[i]!) / 2 : 0) -
					(last ? (by[i]! + by[i + 2]!) / 2 : 0);
				d[i] = (b + (first ? d[i - 2]! : 0)) / m;
			}
		}
		let far = false;
		for (let x = n - 1; x >= 0; x--) {
			for (const k of [0, 1]) {
				const i = 2 * x + k;
				out[i] = d[i]! - (x === n - 1 ? 0 : c[x]! * out[i + 2]!);
			}
			const off = Math.sqrt(
				out[2 * x]! * out[2 * x]! + out[2 * x + 1]! * out[2 * x + 1]!,
			);
			if (off > most) {
				far = true;
				hold[x] = hold[x]! * (off / most) * (off / most) * 1.5;
			}
		}
		if (!far) {
			break;
		}
	}
	return Int16Array.from({ length: 2 * givesLong(n) }, (_, i) => {
		const v = out[2 * Math.min(n - 1, (i >> 1) * GIVE_EACH) + (i & 1)]!;
		return Math.max(-GIVE_TOP, Math.min(GIVE_TOP, Math.round(v / GIVE_ONE)));
	});
};
// (Off it at `t`: into `out`, on top of what is there.)
export const addGive = (
	ch: FilmChain,
	t: number,
	out: { x: number; y: number },
): void => {
	const { give, n } = ch;
	if (!give) {
		return;
	}
	const x = Math.max(0, Math.min(n - 1, (t - ch.t0) / FILM_MS)) / GIVE_EACH;
	const i = Math.floor(x);
	const f = x - i;
	const last = give.length / 2 - 1;
	const at = (j: number, k: number) =>
		give[2 * Math.max(0, Math.min(last, j)) + k]! * GIVE_ONE;
	const curve = (k: number) => {
		const b = at(i, k);
		if (f === 0) {
			return b;
		}
		const a = at(i - 1, k);
		const c = at(i + 1, k);
		const d = at(i + 2, k);
		return (
			b +
			0.5 *
				f *
				(c - a + f * (2 * a - 5 * b + 4 * c - d + f * (3 * (b - c) + d - a)))
		);
	};
	out.x += curve(0);
	out.y += curve(1);
};

// (Two parts' film, the one on from the other at `at`: over from the one's to
// the other's round about then.)
const GIVE_OVER = 200;
export const givesJoined = (
	a: FilmChain,
	b: FilmChain,
	at: number,
	{ t0, n }: FilmChain,
): Int16Array => {
	const out = new Int16Array(2 * givesLong(n));
	const one = { x: 0, y: 0 };
	const two = { x: 0, y: 0 };
	for (let i = 0; i < out.length; i += 2) {
		const t = t0 + (i / 2) * GIVE_EACH * FILM_MS;
		one.x = one.y = two.x = two.y = 0;
		addGive(a, t, one);
		addGive(b, t, two);
		const w = smooth((t - at + GIVE_OVER) / (2 * GIVE_OVER));
		out[i] = Math.round((one.x + (two.x - one.x) * w) / GIVE_ONE);
		out[i + 1] = Math.round((one.y + (two.y - one.y) * w) / GIVE_ONE);
	}
	return out;
};
// (Kept with the game: four numbers of them in one.)
const GIVE_WIDE = 2 * (GIVE_TOP + 1);
export const givesPacked = ({ give }: FilmChain): number[] => {
	const out: number[] = [];
	for (let i = 0; give && i < give.length; i += 4) {
		let v = 0;
		for (let k = 3; k >= 0; k--) {
			v = v * GIVE_WIDE + (give[i + k] ?? 0) + GIVE_TOP + 1;
		}
		out.push(v);
	}
	return out;
};
export const givesRead = (
	a: Float64Array,
	from: number,
	n: number,
): Int16Array => {
	const out = new Int16Array(2 * givesLong(n));
	for (let i = 0; i < out.length; i += 4) {
		let v = a[from + i / 4]!;
		for (let k = 0; k < 4 && i + k < out.length; k++) {
			const rest = Math.floor(v / GIVE_WIDE);
			out[i + k] = v - rest * GIVE_WIDE - GIVE_TOP - 1;
			v = rest;
		}
	}
	return out;
};

// HOW FAR ROUND FROM THE WAY HE IS TOLD HE FACES, on his dribble: as the man on
// film does (`gap`, radians, his at each frame) wherever he is `free` to - 0 to
// 1, at a frame before the first and one after the last too. He comes round to
// that as he is let, and is back as he was told by the time he has to be: over
// TURN_EASE of his frames at the least, and never faster than TURN_TOP - the shorter
// way round, whichever that is about half way into it.
const TURN_ONE = 1 / 4096;
const TURN_EASE = 4;
const TURN_TOP = 7 / FILM_HZ;
export const turnsOver = (
	n: number,
	free: (x: number) => number,
	gap: (x: number) => number,
	// (The way he is told to: how fast he is turned already.)
	told: (x: number) => number,
): Int16Array | undefined => {
	let out: Int16Array | undefined;
	for (let a = 0; a < n; a++) {
		if (free(a) <= 0) {
			continue;
		}
		let b = a;
		while (b + 1 < n && free(b + 1) > 0) {
			b++;
		}
		// (His all the way round, from the one frame to the next.)
		const by = new Float64Array(b - a + 1);
		for (let x = a; x <= b; x++) {
			const g = gap(x);
			by[x - a] = x === a ? g : by[x - a - 1]! + wrap(g - by[x - a - 1]!);
		}
		// (Into it, and out: how far round he has to come, and over how long.)
		const over = (from: number, way: 1 | -1) => {
			const g = by[from + way * Math.min(TURN_EASE, (b - a) >> 1) - a]!;
			const far = wrap(g);
			const on = Math.max(a, Math.min(b, from + 2 * way * TURN_EASE));
			const all = Math.max(
				Math.abs(far),
				Math.abs(far + told(on) - told(from)),
			);
			return {
				off: far - g,
				long: Math.max(TURN_EASE, (1.5 * all) / TURN_TOP),
			};
		};
		const into = a > 0 || free(-1) <= 0 ? over(a, 1) : undefined;
		const back = b < n - 1 || free(n) <= 0 ? over(b, -1) : undefined;
		const much = (x: number) =>
			free(x) *
			(into ? smooth((x - a) / into.long) : 1) *
			(back ? smooth((b - x) / back.long) : 1);
		// (From the one way round to the other somewhere he faces all as the man on
		// film does: the same there. Nowhere, and it is the one way for all of it.)
		let till = b;
		let one = into ?? back;
		if (into && back) {
			const mid = (a + b) >> 1;
			till = -1;
			for (let x = a; x < b; x++) {
				if (
					Math.abs(x - mid) < Math.abs(till - mid) &&
					much(x) === 1 &&
					much(x + 1) === 1
				) {
					till = x;
				}
			}
			if (till < 0) {
				const g = by[mid - a]!;
				one = { off: wrap(g) - g, long: 0 };
				till = b;
			}
		}
		out ??= new Int16Array(n);
		for (let x = a; x <= b; x++) {
			const off = (x <= till ? one : back)?.off ?? 0;
			out[x] = Math.round((much(x) * (by[x - a]! + off)) / TURN_ONE);
		}
		a = b;
	}
	return out;
};
// (At `t`, on the curve through them.)
export const turnedAt = ({ turn, t0, n }: FilmChain, t: number): number => {
	if (!turn) {
		return 0;
	}
	const x = Math.max(0, Math.min(n - 1, (t - t0) / FILM_MS));
	const i = Math.floor(x);
	const f = x - i;
	const at = (j: number) => turn[Math.max(0, Math.min(n - 1, j))]! * TURN_ONE;
	const b = at(i);
	if (f === 0) {
		return b;
	}
	const a = b + wrap(at(i - 1) - b);
	const c = b + wrap(at(i + 1) - b);
	const d = c + wrap(at(i + 2) - c);
	return (
		b +
		0.5 *
			f *
			(c - a + f * (2 * a - 5 * b + 4 * c - d + f * (3 * (b - c) + d - a)))
	);
};
// (Two parts' film, the one on from the other: as givesJoined does.)
export const turnsJoined = (
	a: FilmChain,
	b: FilmChain,
	at: number,
	{ t0, n }: FilmChain,
): Int16Array | undefined =>
	a.turn || b.turn
		? Int16Array.from({ length: n }, (_, i) => {
				const t = t0 + i * FILM_MS;
				const one = turnedAt(a, t);
				const w = smooth((t - at + GIVE_OVER) / (2 * GIVE_OVER));
				return Math.round((one + wrap(turnedAt(b, t) - one) * w) / TURN_ONE);
			})
		: undefined;
// (Kept with the game: each while of them there are - from which frame, how
// many, and three of them to a number. How many whiles first.)
const TURN_WIDE = 65536;
export const turnsPacked = ({ turn }: FilmChain): number[] => {
	const out = [0];
	for (let a = 0; turn && a < turn.length; a++) {
		if (turn[a] === 0) {
			continue;
		}
		let b = a + 1;
		while (b < turn.length && turn[b] !== 0) {
			b++;
		}
		out[0]! += 1;
		out.push(a * TURN_WIDE + b - a);
		for (let i = a; i < b; i += 3) {
			let v = 0;
			for (let k = 2; k >= 0; k--) {
				v = v * TURN_WIDE + (i + k < b ? turn[i + k]! : 0) + TURN_WIDE / 2;
			}
			out.push(v);
		}
		a = b;
	}
	return out;
};
// (How many numbers of it: turnsRead.long.)
export const turnsRead = (
	a: Float64Array,
	from: number,
	n: number,
): Int16Array | undefined => {
	let j = from + 1;
	const out = a[from]! > 0 ? new Int16Array(n) : undefined;
	for (let whiles = a[from]!; whiles > 0; whiles--) {
		const at = Math.floor(a[j]! / TURN_WIDE);
		const many = a[j]! % TURN_WIDE;
		j++;
		for (let i = 0; i < many; i += 3, j++) {
			let v = a[j]!;
			for (let k = 0; k < 3 && i + k < many; k++) {
				const rest = Math.floor(v / TURN_WIDE);
				out![at + i + k] = v - rest * TURN_WIDE - TURN_WIDE / 2;
				v = rest;
			}
		}
	}
	turnsRead.long = j - from;
	return out;
};
turnsRead.long = 0;

const READ = new Float64Array(READS);
// Where the film alone has that foot at `t`, him there.
export const filmFoot = (
	lib: FilmLib,
	ch: FilmChain,
	foot: 0 | 1,
	t: number,
	him: Placed,
	out: FootSpot,
): void => {
	const a = FEET_AT + foot * FOOT_N;
	chainAt(lib, ch, t, READ, a, a + FOOT_N);
	footOver(READ, foot, him, ch.size, out);
};
// (`up`: how far off the floor he is, in a jump. His feet hang down under where
// they would stand then, legs all but straight - never further than the floor.
// Held up at it, he was sat in the air on bent knees.)
export const footOver = (
	reads: Float64Array,
	foot: 0 | 1,
	him: Placed,
	size: number,
	out: FootSpot,
	up = 0,
): void => {
	const a = FEET_AT + foot * FOOT_N;
	const f = reads[a]! * size;
	const s = reads[a + 1]! * size;
	const c = Math.cos(him.yaw);
	const sn = Math.sin(him.yaw);
	// (His left, as the game has it.)
	out.x = him.x + f * c + s * sn;
	out.y = him.y + f * sn - s * c;
	out.lift = Math.max(-up, reads[a + 2]! * size);
	out.roll = reads[a + 3]!;
	out.yaw = him.yaw - reads[a + 4]!;
};

// A STEP LOST GOING FROM ONE STRETCH OF FILM TO ANOTHER: down in the one a
// moment after it is left, up in the other by then. Nobody on the run is off
// both his feet longer than ALOFT half frames (a quarter of a second): the foot
// there that is low and slowest over the floor - in the air, one goes twice as
// fast as he does - is down, for up to LANDS half frames either side of that.
const ALOFT = 7;
const LANDS = 2;
const LATE = 3;
const LOW = 0.5;
const SLOW = 0.8;
const EASY_PACE = 5 / (FILM_HZ * 2);
const stepsMissed = (
	downs: readonly [Uint8Array, Uint8Array],
	leaps: Uint8Array,
	// (Him then, and that foot: his place and its, how high it is.)
	at: (half: number, foot: 0 | 1, out: Float64Array) => void,
): void => {
	const now = new Float64Array(5);
	// (Each half frame of it: him, and each foot and how high it is.)
	const kept: Float64Array[] = [];
	const spotAt = (h: number, foot: 0 | 1): Float64Array => {
		let k = kept[h];
		if (!k) {
			k = kept[h] = new Float64Array(8).fill(Number.NaN);
		}
		if (Number.isNaN(k[2 + foot * 3]!)) {
			at(h, foot, now);
			k[0] = now[0]!;
			k[1] = now[1]!;
			k.set(now.subarray(2), 2 + foot * 3);
		}
		return k;
	};
	// How fast that foot goes over the floor, to how fast he does.
	const slowAt = (h: number, foot: 0 | 1): number => {
		const a = spotAt(h - 1, foot);
		const b = spotAt(h + 1, foot);
		const o = 2 + foot * 3;
		if (a[o + 2]! > LOW && b[o + 2]! > LOW) {
			return Infinity;
		}
		const x = b[0]! - a[0]!;
		const y = b[1]! - a[1]!;
		const fx = b[o]! - a[o]!;
		const fy = b[o + 1]! - a[o + 1]!;
		return (
			Math.sqrt(fx * fx + fy * fy) /
			Math.max(2 * EASY_PACE, Math.sqrt(x * x + y * y))
		);
	};
	const [r, l] = downs;
	const halves = r.length;
	let i = 0;
	while (i < halves) {
		let j = i;
		let leapt = false;
		while (j < halves && r[j] === 0 && l[j] === 0) {
			leapt ||= leaps[j] === 1;
			j++;
		}
		if (leapt || i === 0 || j === halves || j - i <= ALOFT) {
			i = j + 1;
			continue;
		}
		// (Off one foot and onto the other, neither has a step missing: only up a
		// little soon, or down a little late. One down again after itself on the
		// run, thrown back under him, was a hop no man does.)
		const off = r[i - 1] === l[i - 1] ? -1 : r[i - 1] === 1 ? 0 : 1;
		const onto = r[j] === l[j] ? -1 : r[j] === 1 ? 0 : 1;
		if (off >= 0 && onto >= 0 && off !== onto) {
			let a = i;
			let b = j;
			while (b - a > ALOFT && a - i < LATE && slowAt(a, off as 0 | 1) < SLOW) {
				a++;
			}
			while (
				b - a > ALOFT &&
				j - b < LATE &&
				slowAt(b - 1, onto as 0 | 1) < SLOW
			) {
				b--;
			}
			downs[off as 0 | 1].fill(1, i, a);
			downs[onto as 0 | 1].fill(1, b, j);
			i = j + 1;
			continue;
		}
		let foot: 0 | 1 = 0;
		let on = -1;
		let slow = SLOW;
		for (let h = i + 2; h < j - 2; h++) {
			for (const f of off >= 0 && off === onto
				? ([(1 - off) as 0 | 1] as const)
				: ([0, 1] as const)) {
				const v = slowAt(h, f);
				if (v < slow) {
					slow = v;
					foot = f;
					on = h;
				}
			}
		}
		if (on < 0) {
			i = j + 1;
			continue;
		}
		let a = on;
		let b = on;
		while (on - a < LANDS && a - 1 > i && slowAt(a - 1, foot) < SLOW) {
			a--;
		}
		while (b - on < LANDS && b + 2 < j && slowAt(b + 1, foot) < SLOW) {
			b++;
		}
		downs[foot].fill(1, a, Math.max(b, a + 1) + 1);
		// (And what is left of it either side of that, from the start again.)
	}
};

// HIS STEPS: when each foot is down as filmed, and where - the one spot it is
// put on, held through all its time down. Told by half frames.
// (Up, or down, for no more than this many of them between two of the other:
// neither.)
const BLINK = 2;
const tidy = (d: Uint8Array): void => {
	for (const v of [0, 1]) {
		let i = 0;
		while (i < d.length) {
			let j = i;
			while (j < d.length && d[j] === d[i]) {
				j++;
			}
			if (d[i] === v && j - i <= BLINK && i > 0 && j < d.length) {
				d.fill(1 - v, i, j);
			}
			i = j;
		}
	}
};
// NOR IS A FOOT LEFT BEHIND. As filmed it stays where it is put; under a man
// going a little quicker than that one did, or drifting where that one stood, it
// would be further and further from under him. Down for as long as it is within
// `off` of itself (typical feet) as filmed, and turned no more than `turn`, and
// then up: a step on its way sooner, a man stood where he is with small steps
// after himself, a foot at a time.
export const STAYS = {
	off: 0.8,
	// (Or, his weight going over it, as long as his hips are no further off it -
	// 1 man in 20 stood on film has them so far off a foot -
	// than this, or than so much more than they are as filmed: so far on, all told.)
	reach: 1.7,
	more: 0.35,
	far: 2.4,
	// (And no further than his leg goes, up on his toes, his hips let down so
	// much for it: see oneDown.)
	down: 0.1,
	// (Nor drawn out to so much more of its length than that man's was, its heel
	// so much further up: see notDrawn.)
	drawn: 0.06,
	heel: 0.15,
	turn: 1.2,
	// (Up on its toes, less flat on the floor than so much: that far. And at
	// least so long down, half frames; a step after himself so long, looked for
	// so far back; and a stand from so long on.)
	toes: 0.9,
	flat: 0.3,
	least: 3,
	step: 6,
	look: 14,
	long: 15,
};
const SWINGS = {
	// (No step at all: so near, so soon after, so low, so little turned.)
	near: 0.25,
	blink: 6,
	low: 0.12,
	turn: 0.3,
	// (At least so long up, half frames, and no quicker than so fast past his own
	// hips, feet a second.)
	least: 4,
	pace: 14,
	// (One not on film goes as high as half of film's own do - so high and for so
	// far, no more than that - and film's own never under half of that.)
	up: 0.1,
	by: 0.025,
	high: 0.2,
};
type Stand = {
	a: number;
	b: number;
	x: number;
	y: number;
	yaw: number;
};
export const stepsOn = (
	lib: FilmLib,
	ch: FilmChain,
	// (Where he is at each half frame of it.)
	him: (half: number, out: Placed) => void,
	// (Whether he is up off the floor then, in a jump of the game's: neither foot
	// down on it before he is, whenever that man on film came down.)
	flies?: (half: number) => boolean,
): [FootStep[], FootStep[]] => {
	const { n, at, film } = ch;
	const halves = n * 2;
	const downs = [new Uint8Array(halves), new Uint8Array(halves)] as const;
	// (Up in his jump shot, or any other jump.)
	const leaps = new Uint8Array(halves);
	for (const [s, a] of at.entries()) {
		const to = at[s + 1] ?? n;
		const mir = film[s]! >= lib.n;
		const j = mir ? film[s]! - lib.n : film[s]!;
		const end = lib.end[j]!;
		for (let h = a * 2; h < to * 2; h++) {
			const on = Math.round(2 * onFilm(ch, s, h / 2));
			const q = Math.max(0, Math.min(end, j + (on >> 1)));
			const bits = lib.down[lib.end[q] === end ? q : j]!;
			leaps[h] = isShot(bits >> 4) || isLeap(bits >> 4) ? 1 : 0;
			for (const foot of [0, 1] as const) {
				const b = (mir ? 1 - foot : foot) * 2 + (on & 1);
				downs[foot][h] = (bits >> b) & 1;
			}
		}
	}
	const here: Placed = { x: 0, y: 0, yaw: 0 };
	const spot: FootSpot = { x: 0, y: 0, yaw: 0, lift: 0, roll: 0 };
	tidy(downs[0]);
	tidy(downs[1]);
	for (let h = 0; flies && h < halves; h++) {
		if (flies(h)) {
			leaps[h] = 1;
			downs[0][h] = 0;
			downs[1][h] = 0;
		}
	}
	stepsMissed(downs, leaps, (h, foot, out) => {
		him(h, here);
		filmFoot(lib, ch, foot, ch.t0 + (h * FILM_MS) / 2, here, spot);
		out[0] = here.x;
		out[1] = here.y;
		out[2] = spot.x;
		out[3] = spot.y;
		out[4] = spot.lift;
	});
	// (Whether that man had a foot on the floor then - see oneDown.)
	const stood = new Uint8Array(halves);
	for (let h = 0; h < halves; h++) {
		stood[h] = downs[0][h]! | downs[1][h]!;
	}
	// (Each foot at each half frame as filmed, him there: read once.)
	const W = 7;
	const spots = [new Float64Array(halves * W), new Float64Array(halves * W)];
	spots[0]!.fill(Number.NaN);
	spots[1]!.fill(Number.NaN);
	const X = 0;
	const Y = 1;
	const YAW = 2;
	const UP = 3;
	const FLAT = 4;
	const HX = 5;
	const HY = 6;
	const spotOf = (foot: 0 | 1, h: number): Float64Array => {
		const at = spots[foot]!;
		if (Number.isNaN(at[h * W]!)) {
			him(h, here);
			filmFoot(lib, ch, foot, ch.t0 + (h * FILM_MS) / 2, here, spot);
			const up = (spot.roll * 55) / 15;
			at[h * W + HX] = here.x;
			at[h * W + HY] = here.y;
			at[h * W + X] = spot.x;
			at[h * W + Y] = spot.y;
			at[h * W + YAW] = spot.yaw;
			at[h * W + UP] = spot.lift;
			// (Where it is flat on the floor counts for most.)
			at[h * W + FLAT] = 1 / (1 + up * up * (1 + up * up)) + 0.05;
		}
		return at;
	};
	const { size } = ch;
	// (Whether his hips are too far off a foot put at (x, y) for it to stay there.)
	const over = (at: Float64Array, h: number, x: number, y: number): boolean => {
		const i = h * W;
		const dx = at[i + HX]! - x;
		const dy = at[i + HY]! - y;
		const fx = at[i + HX]! - at[i + X]!;
		const fy = at[i + HY]! - at[i + Y]!;
		return (
			Math.sqrt(dx * dx + dy * dy) >
			Math.max(
				STAYS.reach * size,
				Math.sqrt(fx * fx + fy * fy) + STAYS.more * size,
			)
		);
	};
	// (How far on from `a`, `to` at the most, that foot stays in about the one
	// place as filmed.)
	const stays = (foot: 0 | 1, a: number, to: number): number => {
		let x0 = Infinity;
		let x1 = -Infinity;
		let y0 = Infinity;
		let y1 = -Infinity;
		let r0 = 0;
		let r1 = 0;
		let first = Number.NaN;
		for (let h = a; h < to; h++) {
			const at = spotOf(foot, h);
			const most =
				(at[h * W + FLAT]! < STAYS.flat ? STAYS.toes : STAYS.off) * size;
			x0 = Math.min(x0, at[h * W + X]!);
			x1 = Math.max(x1, at[h * W + X]!);
			y0 = Math.min(y0, at[h * W + Y]!);
			y1 = Math.max(y1, at[h * W + Y]!);
			if (Number.isNaN(first)) {
				first = at[h * W + YAW]!;
			}
			const r = wrap(at[h * W + YAW]! - first);
			r0 = Math.min(r0, r);
			r1 = Math.max(r1, r);
			const dx = x1 - x0;
			const dy = y1 - y0;
			if (
				r1 - r0 > STAYS.turn ||
				(dx * dx + dy * dy > most * most &&
					(dx * dx + dy * dy > STAYS.far * STAYS.far * size * size ||
						over(at, a, (x0 + x1) / 2, (y0 + y1) / 2) ||
						over(at, h, (x0 + x1) / 2, (y0 + y1) / 2)))
			) {
				return h;
			}
		}
		return to;
	};
	const one = (foot: 0 | 1): Stand[] => {
		const d = downs[foot];
		const o = downs[1 - foot]!;
		const out: Stand[] = [];
		const put = (a: number, b: number) => {
			let w = 0;
			let x = 0;
			let y = 0;
			let turned = 0;
			const at = spotOf(foot, a);
			const first = at[a * W + YAW]!;
			for (let h = a; h < b; h++) {
				spotOf(foot, h);
				const k = at[h * W + FLAT]!;
				w += k;
				x += at[h * W + X]! * k;
				y += at[h * W + Y]! * k;
				turned += wrap(at[h * W + YAW]! - first) * k;
			}
			out.push({ a, b, x: x / w, y: y / w, yaw: first + turned / w });
		};
		let i = 0;
		while (i < halves) {
			let j = i;
			while (j < halves && d[j] === d[i]) {
				j++;
			}
			if (d[i] !== 1) {
				i = j;
				continue;
			}
			const till = stays(foot, i, j);
			if (till === j) {
				put(i, j);
			} else if (j - i < STAYS.long) {
				// (A step of a man going on, longer down than he can be over it: as
				// much of it as it stays in, the flattest of it - up sooner, or down
				// later.)
				let best = 0;
				let from = i;
				let to = till;
				for (let a = i; a < j; a++) {
					const b = stays(foot, a, j);
					let sum = 0;
					for (let h = a; h < b; h++) {
						sum += spotOf(foot, h)[h * W + FLAT]!;
					}
					if (sum > best) {
						best = sum;
						from = a;
						to = b;
					}
					if (b === j) {
						break;
					}
				}
				while (to - from < STAYS.least && (from > i || to < j)) {
					if (to < j) {
						to++;
					} else {
						from--;
					}
				}
				d.fill(0, i, from);
				d.fill(0, to, j);
				put(from, to);
			} else {
				// (Stood as filmed, but going on, or round, as he does: small steps
				// after himself, the other foot on the floor through each.)
				let a = i;
				for (;;) {
					const b = stays(foot, a, j);
					if (b === j) {
						put(a, j);
						break;
					}
					let e = Math.max(b, a + STAYS.least);
					for (let q = e; q > Math.max(a + STAYS.least, e - STAYS.look); q--) {
						let on = true;
						for (let h = q - 1; h <= q + STAYS.step && on; h++) {
							on = h < 0 || h >= halves || o[h] === 1;
						}
						if (on) {
							e = q;
							break;
						}
					}
					put(a, Math.min(e, j));
					if (j - e < STAYS.step + STAYS.least) {
						d.fill(0, Math.min(e, j), j);
						break;
					}
					d.fill(0, e, e + STAYS.step);
					a = e + STAYS.step;
				}
			}
			i = j;
		}
		return out;
	};
	// (Never over from one step to the next quicker than a leg swings; nor up at
	// all for next to nothing.)
	const from: Placed = { x: 0, y: 0, yaw: 0 };
	// (How long that foot is on its way from where it was to there, half frames.)
	const swing = (s: Stand, n: Stand, a: number, b: number): number => {
		him(a, from);
		him(b, here);
		const x = n.x - s.x - (here.x - from.x);
		const y = n.y - s.y - (here.y - from.y);
		return Math.max(
			SWINGS.least,
			(Math.sqrt(x * x + y * y) * 2 * FILM_HZ) / (SWINGS.pace * size),
		);
	};
	const swung = (foot: 0 | 1, all: Stand[]): Stand[] => {
		const out: Stand[] = [];
		for (const n of all) {
			const s = out.at(-1);
			if (s) {
				const far = Math.sqrt(
					(n.x - s.x) * (n.x - s.x) + (n.y - s.y) * (n.y - s.y),
				);
				let peak = 0;
				for (let h = s.b; h < n.a; h++) {
					peak = Math.max(peak, spotOf(foot, h)[h * W + UP]!);
				}
				if (
					far < SWINGS.near * size &&
					n.a - s.b <= SWINGS.blink &&
					peak < SWINGS.low * size &&
					Math.abs(wrap(n.yaw - s.yaw)) < SWINGS.turn
				) {
					const k = (n.b - n.a) / (n.b - n.a + s.b - s.a);
					s.x += (n.x - s.x) * k;
					s.y += (n.y - s.y) * k;
					s.yaw += wrap(n.yaw - s.yaw) * k;
					s.b = n.b;
					continue;
				}
				while (n.a - s.b < swing(s, n, s.b, n.a)) {
					const sHas = s.b - s.a - STAYS.least;
					const nHas = n.b - n.a - STAYS.least;
					if (sHas <= 0 && nHas <= 0) {
						break;
					}
					if (sHas >= nHas) {
						s.b--;
					} else {
						n.a++;
					}
				}
			}
			out.push(n);
		}
		return out;
	};
	// ONE FOOT ON THE FLOOR. Each foot by itself cut short like that, over to
	// other film or held back by how quick a leg is, he would be off both of them
	// more than the man on film was: gliding, his legs hung under him. Wherever
	// that man had a foot down, one of his is - the one he is coming off kept down
	// longer, or the one he is coming on to down sooner, as far as his leg goes.
	const oneDown = (all: readonly [Stand[], Stand[]]): void => {
		const ends = (foot: 0 | 1, h: number): number =>
			all[foot].findLastIndex((q) => q.a < h);
		// (How far off him it is then, over how far it may be: none if too far, or
		// with too little left for it to get there.)
		const costs = (foot: 0 | 1, i: number, a: number, b: number): number => {
			const list = all[foot];
			const s = list[i]!;
			const was = list[i - 1];
			const next = list[i + 1];
			if (
				a < 0 ||
				b > halves ||
				(was && a < s.a && a - was.b < swing(was, s, was.b, a)) ||
				(next && b > s.b && next.a - b < swing(s, next, b, next.a))
			) {
				return Infinity;
			}
			let most = 0;
			for (const h of [a, b - 1]) {
				const t = ch.t0 + (h * FILM_MS) / 2;
				him(h, here);
				chainAt(lib, ch, t, FULL);
				footOver(FULL, foot, here, size, spot);
				legTo(
					FULL,
					{ foot, x: s.x, y: s.y, yaw: s.yaw },
					here,
					size,
					spot.roll,
				);
				if (legTo.sink > STAYS.down || legTo.long > STAYS.drawn) {
					return Infinity;
				}
				most = Math.max(most, legTo.sink + legTo.heel * 0.1);
			}
			return most;
		};
		let h = 0;
		const down = (at: number): boolean => {
			for (const foot of [0, 1] as const) {
				const s = all[foot][ends(foot, at + 1)];
				if (s && at < s.b) {
					return true;
				}
			}
			return false;
		};
		while (h < halves) {
			if (down(h)) {
				h++;
				continue;
			}
			let u = h;
			let v = h;
			let need = 0;
			let flies = false;
			while (v < halves && !down(v)) {
				need += stood[v]!;
				flies ||= leaps[v] === 1;
				v++;
			}
			h = v;
			if (flies || u === 0 || v === halves) {
				continue;
			}
			while (need > 0 && u < v) {
				let best = Infinity;
				let on: Stand | undefined;
				let a = 0;
				let b = 0;
				for (const foot of [0, 1] as const) {
					const i = ends(foot, u);
					const s = all[foot][i];
					const n = all[foot][i + 1];
					if (s) {
						// (Down till then already, or through all of this one.)
						const to = s.b === u ? u + 1 : v;
						const c = costs(foot, i, s.a, to) + (s.b === u ? 0 : 0.2);
						if (c < best) {
							best = c;
							on = s;
							a = s.a;
							b = to;
						}
					}
					if (n) {
						const to = n.a === v ? v - 1 : u;
						const c = costs(foot, i + 1, to, n.b) + (n.a === v ? 0 : 0.2);
						if (c < best) {
							best = c;
							on = n;
							a = to;
							b = n.b;
						}
					}
				}
				if (!on) {
					break;
				}
				on.a = a;
				on.b = b;
				need--;
				while (u < v && down(u)) {
					u++;
				}
				while (v > u && down(v - 1)) {
					v--;
				}
			}
		}
	};
	const stepped = (foot: 0 | 1, all: readonly Stand[]): FootStep[] => {
		const steps: FootStep[] = [];
		for (const [i, { a, b, x, y, yaw }] of all.entries()) {
			const s = all[i - 1];
			let up = 0;
			if (s) {
				let peak = 0;
				for (let h = s.b; h < a; h++) {
					peak = Math.max(peak, spotOf(foot, h)[h * W + UP]!);
				}
				const far = Math.sqrt((x - s.x) * (x - s.x) + (y - s.y) * (y - s.y));
				up = Math.max(
					0,
					Math.min(SWINGS.high, SWINGS.up + SWINGS.by * (far / size)) * size -
						2 * peak,
				);
			}
			steps.push({
				foot,
				t0: ch.t0 + (a * FILM_MS) / 2,
				t1: ch.t0 + ((b - 1) * FILM_MS) / 2,
				x,
				y,
				yaw,
				...(up ? { up } : {}),
			});
		}
		return steps;
	};
	// THE FOOT LEFT BEHIND HIM comes up before its leg is drawn out dead straight
	// after him - he goes further to a step than that man did - for his knee to be
	// stopped short by it, and let go.
	const notDrawn = (foot: 0 | 1, all: readonly Stand[]): void => {
		for (const s of all) {
			while (s.b < halves && s.b - s.a > STAYS.least) {
				him(s.b - 1, here);
				chainAt(lib, ch, ch.t0 + ((s.b - 1) * FILM_MS) / 2, FULL);
				footOver(FULL, foot, here, size, spot);
				legTo(
					FULL,
					{ foot, x: s.x, y: s.y, yaw: s.yaw },
					here,
					size,
					spot.roll,
				);
				if (legTo.long <= STAYS.drawn) {
					break;
				}
				s.b--;
			}
		}
	};
	const all = [swung(0, one(0)), swung(1, one(1))] as const;
	oneDown(all);
	notDrawn(0, all[0]);
	notDrawn(1, all[1]);
	return [stepped(0, all[0]), stepped(1, all[1])];
};

// WHAT HIS LEGS TAKE TO GET TO WHERE HIS FEET ARE PUT. A foot down further off
// than his leg reaches as filmed: up onto its toes as far as that takes, and
// then his hips down for the rest - worked out for each step as it comes down,
// halfway and as it comes up, and eased between, in before it is down and out
// again after: so neither his heel nor his hips are thrown up or down in a
// frame. (A typical man's feet; his leg, near straight.)
export const LEG = 3.05;
// (As straight as film has it there, no straighter than this.)
const STRAIGHT = [0.975, 0.994] as const;
export const HIP_OUT = 0.37;
export const TOE = 0.73;
const HEEL = 0.3;
const HIGH = 0.2;
const TOES_MOST = 1.1;
const SINK_MOST = 0.6;
const RAD55 = (55 * Math.PI) / 180;
const RAD = Math.PI / 180;
// Where his ankle is off the spot his foot is put on, up on its toes so far or
// back on its heel (`roll`): how far ahead of it, how high (a typical man's).
export const ankleOff = (roll: number): void => {
	const a = Math.max(0, roll) * RAD55;
	const b = Math.min(0, roll) * RAD55;
	const ca = Math.cos(a);
	const sa = Math.sin(a);
	const cb = Math.cos(b);
	const sb = Math.sin(b);
	ankleOff.over = TOE * (1 - ca) + HIGH * sa + HEEL * (cb - 1) + HIGH * sb;
	ankleOff.high =
		0.25 + TOE * sa + HIGH * (ca - 1) - HEEL * sb + HIGH * (cb - 1);
};
ankleOff.over = 0;
ankleOff.high = 0.25;
type Off = [
	x: number,
	y: number,
	yaw: number,
	lift: number,
	vx: number,
	vy: number,
	vYaw: number,
];
// (How fast, over this long, ms - and no more than so fast.)
const OFF_OVER = 20;
const OFF_FASTEST = 12;
export type StepFit = {
	// How far from where the film has it the foot is put as it comes down, and as
	// it comes up: over the floor (x, y), which way it points, how high - and how
	// fast the first three of those are changing then (a second).
	in: Off;
	out: Off;
	// How much further up on its toes, and how much further down his hips - as it
	// comes down, halfway, as it comes up.
	heel: [number, number, number];
	sink: [number, number, number];
};
// HIS LEG TO A FOOT PUT DOWN SOMEWHERE, him there with his body as `reads` has
// it: how much further up on its toes than `roll` it has to be to get there, and
// how much further down his hips where that isn't enough. `long`: how much
// more of its length that leg is drawn out to than that man's then, its heel up a
// little further.
const legTo = (
	reads: Float64Array,
	s: { foot: 0 | 1; x: number; y: number; yaw: number },
	him: Placed,
	size: number,
	roll: number,
): void => {
	legTo.heel = 0;
	legTo.sink = 0;
	const side = s.foot === 0 ? 1 : -1;
	// (Off the top of that leg, in his size.)
	const c = Math.cos(him.yaw);
	const sn = Math.sin(him.yaw);
	const f = reads[AT.swayF]!;
	const l = reads[AT.swayS]!;
	const legs = him.yaw - reads[AT.legs]! * RAD;
	const rootX =
		him.x + (f * c + l * sn - side * HIP_OUT * Math.sin(legs)) * size;
	const rootY =
		him.y + (f * sn - l * c + side * HIP_OUT * Math.cos(legs)) * size;
	const dx = (s.x - rootX) / size;
	const dy = (s.y - rootY) / size;
	const ux = Math.cos(s.yaw);
	const uy = Math.sin(s.yaw);
	const hips = reads[AT.hips]!;
	const knee = reads[s.foot === 0 ? AT.kneeN : AT.kneeF]! * RAD;
	const reaches =
		LEG * Math.max(STRAIGHT[0], Math.min(STRAIGHT[1], Math.cos(knee / 2)));
	let flat = 0;
	let high = 0;
	const short = (up: number): number => {
		ankleOff(up);
		high = ankleOff.high;
		const x = dx + ankleOff.over * ux;
		const y = dy + ankleOff.over * uy;
		flat = x * x + y * y;
		return Math.sqrt(flat + (high - hips) * (high - hips)) - reaches;
	};
	legTo.long =
		(short(Math.min(TOES_MOST, Math.max(roll, 0) + STAYS.heel)) + reaches) /
			LEG -
		Math.cos(knee / 2);
	let off = short(roll);
	if (off <= 0) {
		return;
	}
	let best = roll;
	for (let up = 0.05; up <= 1.0001; up += 0.05) {
		const to = Math.min(TOES_MOST, Math.max(roll, 0) + up);
		const d = short(to);
		if (d < off - 1e-4) {
			best = to;
			off = d;
		}
		if (off <= 0) {
			break;
		}
	}
	legTo.heel = best - roll;
	short(best);
	legTo.sink = Math.max(
		0,
		Math.min(
			SINK_MOST,
			hips - (high + Math.sqrt(Math.max(0.2, reaches * reaches - flat))),
		),
	);
};
legTo.heel = 0;
legTo.sink = 0;
legTo.long = 0;
const FULL = new Float64Array(READS);
export const fitStep = (
	lib: FilmLib,
	ch: FilmChain,
	s: FootStep,
	him: (t: number, out: Placed) => void,
): StepFit => {
	const end = ch.t0 + (ch.n - 1) * FILM_MS;
	const t0 = Math.max(ch.t0, Math.min(end, s.t0));
	const t1 = Math.max(t0, Math.min(end, s.t1));
	const fit: StepFit = {
		in: [0, 0, 0, 0, 0, 0, 0],
		out: [0, 0, 0, 0, 0, 0, 0],
		heel: [0, 0, 0],
		sink: [0, 0, 0],
	};
	const here: Placed = { x: 0, y: 0, yaw: 0 };
	const spot: FootSpot = { x: 0, y: 0, yaw: 0, lift: 0, roll: 0 };
	const there: Placed = { x: 0, y: 0, yaw: 0 };
	const near: FootSpot = { x: 0, y: 0, yaw: 0, lift: 0, roll: 0 };
	for (const i of [0, 1, 2] as const) {
		const t = i === 0 ? t0 : i === 1 ? (t0 + t1) / 2 : t1;
		him(t, here);
		chainAt(lib, ch, t, FULL);
		footOver(FULL, s.foot, here, ch.size, spot);
		if (i !== 1) {
			const by = i === 0 ? fit.in : fit.out;
			by[0] = s.x - spot.x;
			by[1] = s.y - spot.y;
			by[2] = wrap(s.yaw - spot.yaw);
			by[3] = -spot.lift;
			// (Stood on it, it is the film's own foot that goes, under a man going
			// another way than he was: carried on from there, not all at once.)
			const over = i === 0 ? OFF_OVER : -OFF_OVER;
			him(t + over, there);
			filmFoot(lib, ch, s.foot, t + over, there, near);
			const fast = (d: number) =>
				Math.max(-OFF_FASTEST, Math.min(OFF_FASTEST, (-d * 1000) / over));
			by[4] = fast(near.x - spot.x);
			by[5] = fast(near.y - spot.y);
			by[6] = fast(wrap(near.yaw - spot.yaw));
		}
		legTo(FULL, s, here, ch.size, spot.roll);
		fit.heel[i] = legTo.heel;
		fit.sink[i] = legTo.sink;
	}
	return fit;
};
const smooth = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
// (Over so long, ms, before it is down and after.)
export const HEEL_MS = 170;
export const SINK_MS = 220;
// (Each of the three of them eased in and out over that long at least: a step
// down for a tenth of a second has all three at once, near enough.)
const STANDS_LONG = 1e5;
const through = (
	v: readonly [number, number, number],
	s: FootStep,
	t: number,
	ease: number,
): number => {
	const half = Math.min(STANDS_LONG, s.t1 - s.t0) / 2;
	// (Before it and after it only so long, however long he stands on it: up on
	// his toes half a second ahead of where he stops for good.)
	const over = t < s.t0 || t > s.t1 ? ease : Math.max(ease, half);
	let sum = 0;
	let all = 0;
	for (const [i, by] of v.entries()) {
		const b = smooth(1 - Math.abs(t - s.t0 - i * half) / over);
		const b4 = b * b * b * b;
		all += b4;
		sum += b4 * by * by * by * by;
	}
	if (sum <= 0) {
		return 0;
	}
	return Math.sqrt(
		Math.sqrt(sum / (t > s.t0 && t < s.t1 ? Math.min(1, all) : 1)),
	);
};

// His foot at `t` on his steps: put where they have it while it is down, and
// swung between as the film has it, over from the one spot to the next. `sink`:
// how much further down his hips are for it.
// (So much of its way through is it off the spot it was left on, or over to the
// next: this long at the least, ms. And how fast it was going, over so long: no
// foot trails after him, its leg drawn out dead straight.)
const SWUNG_OFF = 0.4;
const SWUNG_LEAST = 130;
const SWUNG_ON = 90;
export type FootDone = FootSpot & { down: boolean; sink: number };
export const footOnSteps = (
	lib: FilmLib,
	ch: FilmChain,
	steps: readonly FootStep[],
	i: number,
	t: number,
	him: Placed,
	reads: Float64Array,
	foot: 0 | 1,
	fitOf: (s: FootStep) => StepFit,
	out: FootDone,
	up = 0,
): void => {
	footOver(reads, foot, him, ch.size, out, up);
	const s = steps[i];
	const n = steps[i + 1];
	out.down = false;
	out.sink = 0;
	const was = s && fitOf(s);
	const next = n && fitOf(n);
	if (s && t <= s.t1) {
		out.down = true;
		out.x = s.x;
		out.y = s.y;
		out.yaw = s.yaw;
		out.lift = 0;
	} else {
		const ms = s && n ? Math.max(1, n.t0 - s.t1) : 1;
		const u = s && n ? Math.min(1, (t - s.t1) / ms) : s ? 0 : 1;
		const a = was?.out ?? next?.in;
		const b = next?.in ?? was?.out;
		if (a && b) {
			// (From the one to the other, setting off and coming in as fast as each
			// was changing: so a foot leaves the floor from rest and comes down to it.
			// Soon where the film has it, off the spot it was left on behind him -
			// its leg not drawn out straight after him and let go - and only then
			// over to the next.)
			const p = u * u * (3 - 2 * u);
			const own =
				s && n ? Math.min(1, Math.max(SWUNG_OFF, SWUNG_LEAST / ms)) : 1;
			const v = Math.min(1, u / own);
			const w = Math.max(0, 1 - (1 - u) / own);
			const pa = 1 - v * v * (3 - 2 * v);
			const pb = w * w * (3 - 2 * w);
			// (How fast it was going, gone sooner still.)
			const c = Math.min(SWUNG_ON, ms * own);
			const va = s && n ? Math.min(1, (t - s.t1) / c) : 1;
			const vb = s && n ? Math.min(1, (n.t0 - t) / c) : 1;
			const ka = (va * (1 - va) * (1 - va) * c) / 1000;
			const kb = (-vb * (1 - vb) * (1 - vb) * c) / 1000;
			out.x += a[0] * pa + b[0] * pb + a[4] * ka + b[4] * kb;
			out.y += a[1] * pa + b[1] * pb + a[5] * ka + b[5] * kb;
			out.yaw += a[2] * pa + wrap(b[2]) * pb + a[6] * ka + b[6] * kb;
			out.lift = Math.max(-up, out.lift + a[3] * pa + b[3] * pb);
			// (Up off the floor for it, that foot stood as filmed: see stepsOn.)
			if (n?.up !== undefined && s) {
				const w = u * (1 - u);
				out.lift += n.up * 16 * w * w;
				out.roll += (n.up / ch.size) * 6.75 * w * (1 - u);
			}
			// (And round whoever is by him: see beside.ts.)
			if (n?.round !== undefined && s) {
				const w = Math.sin(Math.PI * p);
				out.x += goesX(n.round) * w;
				out.y += goesY(n.round) * w;
			}
		}
	}
	let heel = 0;
	if (s) {
		heel = through(was!.heel, s, t, HEEL_MS);
		out.sink = through(was!.sink, s, t, SINK_MS);
	}
	if (n) {
		heel = Math.max(heel, through(next!.heel, n, t, HEEL_MS));
		out.sink = Math.max(out.sink, through(next!.sink, n, t, SINK_MS));
	}
	out.roll += heel;
};
