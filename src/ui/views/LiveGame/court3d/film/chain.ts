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
	isShot,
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
	addFilm(lib, film[i]!, x - at[i]! + bendAt(ch, x), a, b, 1, out);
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
		const bent = bendAt(ch, at[s]!);
		addFilm(lib, film[s - 1]!, at[s]! - at[s - 1]! + bent, a, b, 1, OLD);
		addFilm(lib, film[s]!, bent, a, b, 1, NEW);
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
	{ at, film }: FilmChain,
	x: number,
): { j: number; on: number; mir: boolean } => {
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
export const footOver = (
	reads: Float64Array,
	foot: 0 | 1,
	him: Placed,
	size: number,
	out: FootSpot,
): void => {
	const a = FEET_AT + foot * FOOT_N;
	const f = reads[a]! * size;
	const s = reads[a + 1]! * size;
	const c = Math.cos(him.yaw);
	const sn = Math.sin(him.yaw);
	// (His left, as the game has it.)
	out.x = him.x + f * c + s * sn;
	out.y = him.y + f * sn - s * c;
	out.lift = Math.max(0, reads[a + 2]!) * size;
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
		let foot: 0 | 1 = 0;
		let on = -1;
		let slow = SLOW;
		for (let h = i + 2; h < j - 2; h++) {
			for (const f of [0, 1] as const) {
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
export const stepsOn = (
	lib: FilmLib,
	ch: FilmChain,
	// (Where he is at each half frame of it.)
	him: (half: number, out: Placed) => void,
): [FootStep[], FootStep[]] => {
	const { n, at, film } = ch;
	const halves = n * 2;
	const downs = [new Uint8Array(halves), new Uint8Array(halves)] as const;
	// (Up in his jump shot.)
	const leaps = new Uint8Array(halves);
	for (const [s, a] of at.entries()) {
		const to = at[s + 1] ?? n;
		const mir = film[s]! >= lib.n;
		const j = mir ? film[s]! - lib.n : film[s]!;
		const end = lib.end[j]!;
		for (let h = a * 2; h < to * 2; h++) {
			const on = h - a * 2 + Math.round(2 * bendAt(ch, h / 2));
			const q = Math.max(0, Math.min(end, j + (on >> 1)));
			const bits = lib.down[lib.end[q] === end ? q : j]!;
			leaps[h] = isShot(bits >> 4) ? 1 : 0;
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
	stepsMissed(downs, leaps, (h, foot, out) => {
		him(h, here);
		filmFoot(lib, ch, foot, ch.t0 + (h * FILM_MS) / 2, here, spot);
		out[0] = here.x;
		out[1] = here.y;
		out[2] = spot.x;
		out[3] = spot.y;
		out[4] = spot.lift;
	});
	const one = (foot: 0 | 1): FootStep[] => {
		const d = downs[foot];
		const out: FootStep[] = [];
		let i = 0;
		while (i < halves) {
			let j = i;
			while (j < halves && d[j] === d[i]) {
				j++;
			}
			if (d[i] === 1) {
				// (Where it is flat on the floor counts for most.)
				let w = 0;
				let x = 0;
				let y = 0;
				let turned = 0;
				let first = 0;
				for (let h = i; h < j; h++) {
					him(h, here);
					filmFoot(lib, ch, foot, ch.t0 + (h * FILM_MS) / 2, here, spot);
					const up = (spot.roll * 55) / 15;
					const k = 1 / (1 + up * up * (1 + up * up)) + 0.05;
					if (h === i) {
						first = spot.yaw;
					}
					w += k;
					x += spot.x * k;
					y += spot.y * k;
					turned += wrap(spot.yaw - first) * k;
				}
				out.push({
					foot,
					t0: ch.t0 + (i * FILM_MS) / 2,
					t1: ch.t0 + ((j - 1) * FILM_MS) / 2,
					x: x / w,
					y: y / w,
					yaw: first + turned / w,
				});
			}
			i = j;
		}
		return out;
	};
	return [one(0), one(1)];
};

// WHAT HIS LEGS TAKE TO GET TO WHERE HIS FEET ARE PUT. A foot down further off
// than his leg reaches as filmed: up onto its toes as far as that takes, and
// then his hips down for the rest - worked out for each step as it comes down,
// halfway and as it comes up, and eased between, in before it is down and out
// again after: so neither his heel nor his hips are thrown up or down in a
// frame. (A typical man's feet; his leg, near straight.)
export const LEG = 3.05;
const REACHES = LEG * 0.988;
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
	const side = s.foot === 0 ? 1 : -1;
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
		// (Off the top of that leg, in his size.)
		const c = Math.cos(here.yaw);
		const sn = Math.sin(here.yaw);
		const f = FULL[AT.swayF]!;
		const l = FULL[AT.swayS]!;
		const legs = here.yaw - FULL[AT.legs]! * RAD;
		const rootX =
			here.x + (f * c + l * sn - side * HIP_OUT * Math.sin(legs)) * ch.size;
		const rootY =
			here.y + (f * sn - l * c + side * HIP_OUT * Math.cos(legs)) * ch.size;
		const dx = (s.x - rootX) / ch.size;
		const dy = (s.y - rootY) / ch.size;
		const ux = Math.cos(s.yaw);
		const uy = Math.sin(s.yaw);
		const hips = FULL[AT.hips]!;
		let flat = 0;
		let high = 0;
		const short = (roll: number): number => {
			ankleOff(roll);
			high = ankleOff.high;
			const x = dx + ankleOff.over * ux;
			const y = dy + ankleOff.over * uy;
			flat = x * x + y * y;
			return Math.sqrt(flat + (high - hips) * (high - hips)) - REACHES;
		};
		const roll = spot.roll;
		let off = short(roll);
		if (off > 0) {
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
			fit.heel[i] = best - roll;
			short(best);
			fit.sink[i] = Math.max(
				0,
				Math.min(
					SINK_MOST,
					hips - (high + Math.sqrt(Math.max(0.2, REACHES * REACHES - flat))),
				),
			);
		}
	}
	return fit;
};
const smooth = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
// (Over so long, ms, before it is down and after.)
export const HEEL_MS = 130;
export const SINK_MS = 220;
const through = (
	v: readonly [number, number, number],
	s: FootStep,
	t: number,
	ease: number,
): number => {
	if (t <= s.t0) {
		return v[0] * smooth(1 - (s.t0 - t) / ease);
	}
	if (t >= s.t1) {
		return v[2] * smooth(1 - (t - s.t1) / ease);
	}
	const u = (t - s.t0) / Math.max(1, s.t1 - s.t0);
	return u < 0.5
		? v[0] + (v[1] - v[0]) * smooth(u * 2)
		: v[1] + (v[2] - v[1]) * smooth(u * 2 - 1);
};

// His foot at `t` on his steps: put where they have it while it is down, and
// swung between as the film has it, over from the one spot to the next. `sink`:
// how much further down his hips are for it.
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
): void => {
	footOver(reads, foot, him, ch.size, out);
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
			// was changing: so a foot leaves the floor from rest and comes down to it.)
			const p = u * u * (3 - 2 * u);
			const k = s && n ? ms / 1000 : 0;
			const ka = u * (1 - u) * (1 - u) * k;
			const kb = -u * u * (1 - u) * k;
			out.x += a[0] + (b[0] - a[0]) * p + a[4] * ka + b[4] * kb;
			out.y += a[1] + (b[1] - a[1]) * p + a[5] * ka + b[5] * kb;
			out.yaw += a[2] + wrap(b[2] - a[2]) * p + a[6] * ka + b[6] * kb;
			out.lift = Math.max(0, out.lift + a[3] + (b[3] - a[3]) * p);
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
