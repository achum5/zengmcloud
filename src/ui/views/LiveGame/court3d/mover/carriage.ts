import {
	ABDUCTED,
	byPace,
	FULL,
	HIS_OWN,
	LONGER,
	LONGER_GUARDING,
	readLow,
	readOut,
	readOver,
	straightOn,
	swungAhead,
	swungBent,
	swungRound,
} from "../moves/reader.ts";
import { facingOf } from "./body.ts";

// HOW HE CARRIES HIMSELF. The network's men are the ones a reader saw on film, and that
// reader has a lean to it, the same for everybody (see moves/reader.ts, which puts
// right all that comes off that film). The network, made small, has made more of it: a man just walking up the floor went 17 degrees over on
// knees bent 50, his feet a foot and a half apart and his arms in no time with them.
//
// So what it makes is read back here to how men are, by men with markers on them in a
// laboratory (the court's own library, see moves/library.ts: walking, jogging, running,
// with a ball) - as it is shown, never as it is told him to go on from: he goes on being
// the network's own man (see mover.ts Stretch). Where he goes, when each foot comes down
// and when, what his hands are at, all of that stays his.

// Of a man on his way straight on, by how quick (see moves/reader.ts): how far in front
// of him or across his forearm goes (degrees); how much further back and how much taller
// he goes than the network has him, over the reader's own.
const OUT = [7, 7, 3, -5, -7, -8] as const;
const LEANS = [6, 6, 5, 4, 3, 2] as const;
const TALLER = [0.035, 0.04, 0.05, 0.05, 0.045, 0.035] as const;
// (Stood about with nothing in his hands and nobody to guard: this much more, if he
// isn't down already for something.)
const AT_EASE = 0.045;
const DOWN_FOR_IT = 0.8;
// How much of his feet's way out to the sides goes, straight on, and of his toes'.
const NARROWER = 0.62;
const TOES_IN = 0.4;
// (Stood about, or going no way in particular: how much they hang, and how.)
const HANGS = 0.6;
const HANGING = [0, 20, 9] as const;
// (Into it and out of it, a frame.)
const TURNS = 0.12;
const RISES = 0.05;
const REACHES = 0.6;
const EASES = 6;
const RAD = Math.PI / 180;

export type Carriage = {
	// How much he is on his way straight on, how free each hand is, how much of his
	// hands' place is told, how much taller he stands, how far his left hand and his
	// right go over where he has them (feet).
	on: number;
	free: [number, number];
	kept: number;
	up: number;
	off: Float64Array;
};
export const newCarriage = (): Carriage => ({
	on: 0,
	free: [0, 0],
	kept: 0,
	up: 0,
	off: new Float64Array(6),
});
// What there is to know of him at a frame: his way there (feet a second), whether he is
// on the man with the ball, how free his left and right hands are to swing, how much
// they are where they were told to be and how far that is off where he has them (his
// left, his right), and how much of all this there is to be (not next
// to the game's own man).
export type Carries = {
	vx: number;
	vy: number;
	guards: boolean;
	free: readonly [number, number];
	kept: number;
	off: Float64Array;
	all: number;
	// As much of the reader's lean as there is to put right: none, of one taught by men
	// with markers on them (see net.ts Net.asMen).
	read: number;
};

const step = (v: number): number => {
	const x = Math.max(0, Math.min(1, v));
	return x * x * (3 - 2 * x);
};
const to = (from: number, at: number, most: number): number =>
	from + Math.max(-most, Math.min(most, at - from));

// (His points over his hips: see body.ts.)
const UPPER = [0, 1, 2, 3, 4, 5, 16, 17, 18, 19, 20] as const;
const ARMS = [
	[0, 2, 4, 18],
	[1, 3, 5, 19],
] as const;
const LEGS = [
	[6, 8, 10, 12, 14],
	[7, 9, 11, 13, 15],
] as const;
export const UPPER_ARM = 1.0056;
export const FOREARM = 0.9272;
const HAND = 0.288;

// (An arm of his as it is worked out - its two bones, the way each goes: ahead, out to
// its side, down -, his wrists as he came. Written over: nothing made for a frame.)
const UPPER_WAY = new Float64Array(3);
const FORE_WAY = new Float64Array(3);
const WRISTS = new Float64Array(6);
// (So far, `w`, of the way to `a` ahead and `o` out, degrees.)
const mixWay = (v: Float64Array, w: number, a: number, o: number): void => {
	const to0 = Math.sin(a * RAD) * Math.cos(o * RAD);
	const to1 = Math.sin(o * RAD);
	const to2 = Math.cos(a * RAD) * Math.cos(o * RAD);
	v[0] = v[0]! * (1 - w) + to0 * w;
	v[1] = v[1]! * (1 - w) + to1 * w;
	v[2] = v[2]! * (1 - w) + to2 * w;
	const n = Math.max(1e-6, Math.hypot(v[0], v[1], v[2]));
	v[0] = v[0] / n;
	v[1] = v[1] / n;
	v[2] = v[2] / n;
};

// One frame of him, `X` at `at`: put right in place, `is` what he was in the one before
// and is after it. `down`: his left foot and his right.
export const carried = (
	X: Float64Array,
	at: number,
	{ vx, vy, guards, free, kept, off, all, read }: Carries,
	down: readonly [boolean, boolean],
	is: Carriage,
): void => {
	const p = (k: number, c: number) => X[at + k * 3 + c]!;
	const hx = (p(6, 0) + p(7, 0)) / 2;
	const hy = (p(6, 1) + p(7, 1)) / 2;
	const hz = (p(6, 2) + p(7, 2)) / 2;
	const face = facingOf(X, at);
	const ax = Math.cos(face);
	const ay = Math.sin(face);
	const pace = Math.sqrt(vx * vx + vy * vy);
	const along = pace > 0.5 ? (vx * ax + vy * ay) / pace : 0;
	is.on = to(is.on, guards ? 0 : straightOn(pace, along), TURNS);
	is.kept = to(is.kept, kept, 2 * TURNS);
	for (let c = 0; c < 6; c++) {
		is.off[c] = to(is.off[c]!, off[c]! * all, REACHES);
	}
	const on = is.on * read;
	for (let c = 0; c < 6; c++) {
		WRISTS[c] = X[at + 12 + c]! + is.off[c]!;
	}

	// Up off his knees: his legs, the one he stands on, as long as they are.
	let up = Infinity;
	const ease = guards
		? 0
		: (1 - is.on) *
			(1 - step((pace - 1.5) / 3)) *
			Math.min(free[0], free[1]) *
			read;
	const leg = (a: number, b: number) =>
		Math.sqrt(
			(p(a, 0) - p(b, 0)) ** 2 +
				(p(a, 1) - p(b, 1)) ** 2 +
				(p(a, 2) - p(b, 2)) ** 2,
		);
	for (let s = 0; s < 2; s++) {
		if (!down[s]) {
			continue;
		}
		const [hip, knee, ank] = LEGS[s]!;
		const long = leg(hip, knee) + leg(knee, ank);
		const flat = Math.sqrt(
			(p(hip, 0) - p(ank, 0)) ** 2 + (p(hip, 1) - p(ank, 1)) ** 2,
		);
		const z = p(hip, 2) - p(ank, 2);
		const straight = Math.sqrt(flat * flat + z * z) / (FULL * long);
		const more =
			(guards ? LONGER_GUARDING : LONGER) +
			on * byPace(TALLER, pace) +
			AT_EASE * ease * step((straight - DOWN_FOR_IT) / 0.1);
		up = Math.min(up, readLow(flat, z, long, more));
	}
	// (Off the floor, as he left it.)
	if (up < Infinity) {
		is.up = to(is.up, Math.max(0, up) * read, RISES);
	}

	// His feet under him, and straight on.
	if (on > 0) {
		const wx = vx / pace;
		const wy = vy / pace;
		for (let s = 0; s < 2; s++) {
			const [, knee, ank, toe, heel] = LEGS[s]!;
			const side = s === 0 ? 1 : -1;
			const off = (p(ank, 0) - hx) * -wy + (p(ank, 1) - hy) * wx;
			const more = -off * NARROWER * on;
			for (const k of [ank, toe, heel]) {
				X[at + k * 3] = p(k, 0) - wy * more;
				X[at + k * 3 + 1] = p(k, 1) + wx * more;
			}
			X[at + knee * 3] = p(knee, 0) - wy * more * 0.5;
			X[at + knee * 3 + 1] = p(knee, 1) + wx * more * 0.5;
			const fx = p(toe, 0) - p(heel, 0);
			const fy = p(toe, 1) - p(heel, 1);
			const out = Math.atan2((fy * wx - fx * wy) * side, fx * wx + fy * wy);
			if (Math.abs(out) < 1.2) {
				const t = -out * TOES_IN * on * side;
				const [c, z] = [Math.cos(t), Math.sin(t)];
				for (const k of [toe, heel]) {
					const x = p(k, 0) - p(ank, 0);
					const y = p(k, 1) - p(ank, 1);
					X[at + k * 3] = p(ank, 0) + x * c - y * z;
					X[at + k * 3 + 1] = p(ank, 1) + x * z + y * c;
				}
			}
		}
	}

	// Up straight: all of him over his hips back about the line across them, and his
	// shoulders round only as far as his stride takes them.
	const ux = (p(0, 0) + p(1, 0)) / 2 - hx;
	const uy = (p(0, 1) + p(1, 1)) / 2 - hy;
	const uz = (p(0, 2) + p(1, 2)) / 2 - hz;
	const lean = Math.atan2(ux * ax + uy * ay, uz) / RAD;
	const back = readOver(lean, on * byPace(LEANS, pace)) * read * RAD;
	const [bc, bs] = [Math.cos(back), Math.sin(back)];
	// (His feet apart along his way, his right ahead: his left arm goes ahead with it.)
	const apart =
		pace > 0.5
			? ((p(11, 0) - p(10, 0)) * vx + (p(11, 1) - p(10, 1)) * vy) / pace
			: 0;
	const sx = p(0, 0) - p(1, 0);
	const sy = p(0, 1) - p(1, 1);
	const bx = p(6, 0) - p(7, 0);
	const byy = p(6, 1) - p(7, 1);
	const twist = Math.atan2(bx * sy - byy * sx, bx * sx + byy * sy);
	// (Left shoulder ahead is round to the right: less than none.)
	const round =
		(swungRound(pace, apart) * RAD - twist) *
		on *
		(1 - HIS_OWN) *
		(1 - is.kept) *
		step((1.1 - Math.abs(twist)) / 0.5);
	const [rc, rs] = [Math.cos(round), Math.sin(round)];
	for (const k of UPPER) {
		const x = p(k, 0) - hx;
		const y = p(k, 1) - hy;
		const z = p(k, 2) - hz;
		const f = x * ax + y * ay;
		const g = f * bc - z * bs;
		const nx = x + ax * (g - f);
		const ny = y + ay * (g - f);
		X[at + k * 3] = hx + nx * rc - ny * rs;
		X[at + k * 3 + 1] = hy + nx * rs + ny * rc;
		X[at + k * 3 + 2] = hz + z * bc + f * bs + is.up;
	}
	for (const k of [6, 7]) {
		X[at + k * 3 + 2] = p(k, 2) + is.up;
	}
	for (const k of [8, 9]) {
		X[at + k * 3 + 2] = p(k, 2) + is.up / 2;
	}

	// His arms: in time with his legs, the other one's, his elbows by him - or, his hands
	// told where to be, there.
	const tx = p(0, 0) - p(1, 0);
	const ty = p(0, 1) - p(1, 1);
	const tl = Math.max(1e-6, Math.sqrt(tx * tx + ty * ty));
	const [lx, ly] = [tx / tl, ty / tl];
	const [fx, fy] = [ly, -lx];
	// (The way from `b` to `a`, ahead, out to that side and down, into `v`.)
	const unit = (
		v: Float64Array,
		a: number,
		b: number,
		side: 1 | -1,
	): Float64Array => {
		const x = p(a, 0) - p(b, 0);
		const y = p(a, 1) - p(b, 1);
		const z = p(a, 2) - p(b, 2);
		const n = Math.max(1e-6, Math.hypot(x, y, z));
		v[0] = (x * fx + y * fy) / n;
		v[1] = (side * (x * lx + y * ly)) / n;
		v[2] = -z / n;
		return v;
	};
	const put = (
		k: number,
		off: number,
		v: Float64Array,
		l: number,
		side: 1 | -1,
	): void => {
		X[at + k * 3] = p(off, 0) + (v[0]! * fx + side * v[1]! * lx) * l;
		X[at + k * 3 + 1] = p(off, 1) + (v[0]! * fy + side * v[1]! * ly) * l;
		X[at + k * 3 + 2] = p(off, 2) - v[2]! * l;
	};
	for (let s = 0; s < 2; s++) {
		const [sho, elb, wri, hand] = ARMS[s]!;
		const side = s === 0 ? 1 : -1;
		is.free[s] = to(is.free[s]!, free[s]!, TURNS);
		const upper = unit(UPPER_WAY, elb, sho, side);
		const fore = unit(FORE_WAY, wri, elb, side);
		const hangs = step((upper[2]! - 0.3) / 0.4) * (1 - is.kept);
		// (His elbow in to him, wherever he goes.)
		if (!guards) {
			const out = Math.atan2(upper[1]!, upper[2]!);
			const less = -readOut(out / RAD) * RAD * hangs * read;
			const c = Math.cos(less);
			const z = Math.sin(less);
			const u = upper[1]!;
			upper[1] = u * c + upper[2]! * z;
			upper[2] = upper[2]! * c - u * z;
			const o = fore[1]!;
			fore[1] = o * c + fore[2]! * z;
			fore[2] = fore[2]! * c - o * z;
		}
		// (Below: so far of the way to his arm so far ahead, bent and out, degrees, and
		// his forearm out.)
		if (!guards) {
			// (Not a hand he has up.)
			const [ahead, bent, out] = HANGING;
			const w =
				HANGS *
				(1 - is.on) *
				read *
				is.free[s]! *
				hangs *
				step((fore[2]! + 0.1) / 0.5);
			mixWay(upper, w, ahead, out);
			mixWay(fore, w, ahead + bent, out);
		}
		const w = on * is.free[s]! * (1 - HIS_OWN) * step((upper[2]! + 0.2) / 0.6);
		if (w > 0) {
			const goes = apart * side;
			const ahead = swungAhead(pace, goes);
			mixWay(upper, w, ahead, ABDUCTED);
			mixWay(fore, w, ahead + swungBent(pace, goes), byPace(OUT, pace));
		}
		put(elb, sho, upper, UPPER_ARM, side);
		put(wri, elb, fore, FOREARM, side);
		put(hand, wri, fore, HAND, side);
		if (is.kept > 0) {
			// (Where his wrist was, his elbow the side it is on.)
			const d = [0, 1, 2].map(
				(c) =>
					p(wri, c) + (WRISTS[s * 3 + c]! - p(wri, c)) * is.kept - p(sho, c),
			) as [number, number, number];
			const far = Math.max(1e-6, Math.hypot(...d));
			const go = Math.min(far, 0.985 * (UPPER_ARM + FOREARM));
			const u = d.map((v) => v / far);
			const e = [0, 1, 2].map((c) => p(elb, c) - p(sho, c));
			const q = e[0]! * u[0]! + e[1]! * u[1]! + e[2]! * u[2]!;
			const n = e.map((v, c) => v - q * u[c]!);
			const nl = Math.max(1e-6, Math.hypot(...n));
			const l = (UPPER_ARM ** 2 - FOREARM ** 2 + go * go) / (2 * go);
			const h = Math.sqrt(Math.max(0, UPPER_ARM ** 2 - l * l));
			for (let c = 0; c < 3; c++) {
				X[at + elb * 3 + c] = p(sho, c) + u[c]! * l + (n[c]! / nl) * h;
				X[at + wri * 3 + c] = p(sho, c) + u[c]! * go;
			}
			for (let c = 0; c < 3; c++) {
				X[at + hand * 3 + c] =
					p(wri, c) + ((p(wri, c) - p(elb, c)) / FOREARM) * HAND;
			}
		}
	}
};
export const easedIn = (frames: number): number => step(frames / EASES);
