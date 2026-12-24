import { ownDraw, ownTime } from "./ownTime.ts";
import type { AnimName, Pose } from "./poses.ts";

// STOOD EASY, THE BALL DEAD. A whistle, a free throw, a man walking over to
// the table: nobody has anything to do, and nobody is still. A man stands
// with his hands on his hips, or bent over with them on his knees, or just
// lets them hang - for four seconds, or for ten - and all the while his
// weight goes from one leg to the other, he breathes, he looks round, and
// every few seconds a hand goes off and does some small thing: down his
// shorts, over his face, at the front of his jersey, at the man next to him.
//
// So it is not one picture after another, each held till the next. It is what
// his hands and his trunk are doing, on top of him stood there as he stands
// (his feet, his weight, how high he rides: see evaluate.ts goingAs):
// - a WAY of standing (hips, knees, his collar...), his hands going to it,
//   settling in it, and coming away from it again;
// - over that, now and then, a small THING he does with a hand or two, and
//   back to where it was;
// - and a LOOK at one thing and then another.
// Each has a way in, a middle that never stops, and a way out; the next
// begins as it leaves off, his hands going straight from the one to the
// other. (The 2025 Cup final, whistles and free throws, by eye: a man on the
// lane bent over stays so some ten seconds, his head up and down; a man on
// his feet does something else with his hands every two or three.)
//
// All of it his own: what, when and how, from who he is and when it began
// (see ownTime.ts) - the same on every device, whatever is asked first.

// WAYS OF STANDING, and the small things.
type Way = "hang" | "hips" | "hip" | "knees" | "head" | "collar" | "clasp";
type Thing =
	| "wipe"
	| "shorts"
	| "face"
	| "chin"
	| "hair"
	| "shake"
	| "neck"
	| "belly"
	| "rub"
	| "tell"
	| "stretch";
type Kind = Way | Thing;

// WHAT AN ACT OF HIS BY THIS NAME IS, given him to do somewhere he only stands
// about in it: the same way of standing, or the same small thing, done so.
const ACTS: Partial<Record<AnimName, Kind>> = {
	hips: "hips",
	crouch: "knees",
	stretch: "stretch",
	shakeOut: "shake",
	shortsTug: "shorts",
};
export const easesIn = (anim: AnimName): boolean => ACTS[anim] !== undefined;

// ---- what it does to him ---------------------------------------------------

// Each arm: how much of it there is, then its angles, and where the hand is
// put (see Pose) - his right's, then his left's.
const ARM = ["sh", "el", "ab", "wr", "onHip", "onKnee", "onHead", "face"];
type Of = "N" | "F";
const NAMES = (["N", "F"] as const).map((s: Of) =>
	ARM.map((k) => `${k}${s}` as keyof Pose),
);
// (Not of what he does here, but of what he may come to it from: let go of.)
const LETS_GO = (["N", "F"] as const).map((s: Of) =>
	["elbow", "fold", "tee", "flex", "heart"].map(
		(k) => `${k}${s}` as keyof Pose,
	),
);
const PER = ARM.length + 1;
// Then his trunk, on top of how he stands: over, round, to a side (degrees),
// his head down; how far down in his legs he goes for it and his hips back
// over his heels (feet). And his hands together: how much, how far out, up
// and apart; and how high up his face a hand is.
const LEAN = 2 * PER;
const TWIST = LEAN + 1;
const TILT = LEAN + 2;
const NOD = LEAN + 3;
const SINK = LEAN + 4;
const BACK = LEAN + 5;
const TOGETHER = LEAN + 6;
const OUT = LEAN + 7;
const UP = LEAN + 8;
const APART = LEAN + 9;
const FACE_HI = LEAN + 10;
// (Bent right over: how much of him, and how far - not on top of anything.)
const BENT = LEAN + 11;
const OVER = LEAN + 12;
const SIZE = LEAN + 13;
export type AtEase = Float32Array;

// (One kind's own, before it is laid on what is there.)
const NOW = new Float32Array(SIZE);
const arm = (
	side: 0 | 1,
	sh: number,
	el: number,
	ab: number,
	wr = 0,
	hip = 0,
	knee = 0,
	head = 0,
	face = 0,
): void => {
	const o = side * PER;
	NOW[o] = 1;
	NOW[o + 1] = sh;
	NOW[o + 2] = el;
	NOW[o + 3] = ab;
	NOW[o + 4] = wr;
	NOW[o + 5] = hip;
	NOW[o + 6] = knee;
	NOW[o + 7] = head;
	NOW[o + 8] = face;
};
const trunk = (lean: number, twist = 0, tilt = 0, nod = 0): void => {
	NOW[LEAN] = lean;
	NOW[TWIST] = twist;
	NOW[TILT] = tilt;
	NOW[NOD] = nod;
};

const smooth = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * u * (u * (6 * u - 15) + 10);
};
// HE NEVER QUITE HOLDS IT. A number about 0, to 1 either way: held a while,
// then gone over to another, `ms` or so each - as a man shifts his grip, or his
// weight, and settles again - and a little of it always going.
const shifts = (seed: number, t: number, k: number, ms: number): number => {
	const at = t / ms + ownDraw(seed, k, 1);
	const i = Math.floor(at);
	const a = 2 * ownDraw(seed + i, k, 2) - 1;
	const b = 2 * ownDraw(seed + i + 1, k, 2) - 1;
	return (
		a +
		(b - a) * smooth((at - i - 0.55) / 0.45) +
		0.16 * Math.sin(at * 5.1 + k) +
		0.08 * Math.sin(at * 11.7 + 2 * k)
	);
};

// How each goes at `ms` into it, `u` of the way through; `side`, the hand that
// does it (0 his right); `seed`, this once.
const shape = (
	kind: Kind,
	side: 0 | 1,
	seed: number,
	ms: number,
	u: number,
	t: number,
): void => {
	NOW.fill(0);
	const own = (k: number) => ownDraw(seed, k, 9);
	const a = shifts(seed, t, 1, 2100);
	const b = shifts(seed, t, 2, 2700);
	const other = (1 - side) as 0 | 1;
	switch (kind) {
		case "hang":
			trunk(0.8 * a, 2.5 * b, 0.8 * a, 2 * b);
			return;
		case "hips": {
			// (Set on his hips further round or further forward, once and for
			// all of it; an elbow let back and brought on again.)
			const set = 10 * own(1) - 5;
			arm(0, -8 + set + 4 * a, 58 + 5 * b, 28 + 5 * a, 0, 1);
			arm(1, -8 + set + 4 * b, 58 + 5 * a, 28 + 5 * b, 0, 1);
			trunk(3 * own(2) - 2 + 2.5 * a, 4 * b, 1.6 * a, 8 * own(3) + 5 * b);
			return;
		}
		case "hip":
			arm(side, -8 + 5 * a, 58 + 5 * b, 28 + 6 * a, 0, 1);
			trunk(
				2 * a,
				(side ? -1 : 1) * (3 + 3 * b),
				(side ? -1 : 1) * (2 + 1.5 * a),
				4 * own(3) + 4 * b,
			);
			return;
		case "knees": {
			// (Bent right over on all but straight legs, his head hung between
			// his arms or up to see what is going on.)
			const over = 50 + 10 * own(1);
			const blown = Math.sin((t / 1000) * (2.6 + own(5))) * 2;
			arm(0, 14, 6 + 8 * Math.max(0, a), 10 + 3 * b, 0, 0, 1);
			arm(1, 14, 6 + 8 * Math.max(0, b), 10 + 3 * a, 0, 0, 1);
			trunk(0, 3 * b, 3 * a, -22 + 24 * smooth(b + 0.5));
			NOW[BENT] = 1;
			NOW[OVER] = over + 4 * a - blown;
			NOW[SINK] = 0.14 + 0.05 * own(2) + 0.03 * a;
			NOW[BACK] = 0.5;
			return;
		}
		case "head":
			arm(0, 120, 100, 30 + 5 * a, 0, 0, 0, 1);
			arm(1, 120, 100, 30 + 5 * b, 0, 0, 0, 1);
			trunk(-5 + 2 * a, 3 * b, 1.5 * a, -4 + 4 * b);
			return;
		case "collar": {
			// (A thumb in the neck of his jersey - or both.)
			const both = own(1) < 0.45;
			arm(side, 30 + 4 * a, 128 + 4 * b, -4 + 3 * a, 14);
			if (both) {
				arm(other, 30 + 4 * b, 127 + 4 * a, -4 + 3 * b, 14);
			}
			trunk(1.5 * a, 3 * b, a, 5 + 5 * b);
			return;
		}
		case "clasp":
			arm(0, 30, 74, -6);
			arm(1, 30, 74, -6);
			NOW[TOGETHER] = 1;
			NOW[OUT] = 0.66 + 0.05 * a;
			NOW[UP] = -0.72 + 0.12 * b;
			NOW[APART] = 0.03 + 0.03 * Math.max(0, Math.sin(ms / 240) * b);
			trunk(2 + 2 * a, 3 * b, a, 5 + 5 * b);
			return;
		case "wipe": {
			// Down the front of his shorts, and again: one hand, or both.
			const n = 2 + Math.floor(1.6 * own(2));
			const down = 0.5 - 0.5 * Math.cos(2 * Math.PI * n * u);
			const one = (s: 0 | 1, k: number) =>
				arm(s, 5 + 9 * down, 34 - 20 * down + k, 1 + 3 * own(3), -12);
			one(side, 0);
			if (own(1) < 0.6) {
				one(other, 4);
			}
			trunk(5 + 4 * down, 0, 0, 12);
			return;
		}
		case "shorts": {
			// A fistful at each hip, hiked up, and once more.
			const hike = Math.sin(Math.PI * Math.min(1, 2 * u)) ** 2;
			const more = 0.6 * Math.sin(Math.PI * Math.max(0, 2 * u - 1)) ** 2;
			const up = hike + more;
			arm(0, -5 - 5 * up, 34 + 24 * up, 20 + 9 * up, 14, 0.74 + 0.26 * up);
			arm(1, -5 - 4 * up, 34 + 22 * up, 20 + 8 * up, 14, 0.74 + 0.26 * up);
			trunk(5 - 4 * up, 0, 4 * (hike - more), 8);
			return;
		}
		case "face": {
			// The sweat off his brow, and down his face.
			arm(side, 70, 120, 6, 0, 0, 0, 0, 1);
			NOW[FACE_HI] = 0.95 - 0.85 * smooth((u - 0.32) / 0.4);
			trunk(6, (side ? -1 : 1) * -4, 0, 14 - 6 * u);
			return;
		}
		case "chin":
			arm(side, 60, 120, 6, 0, 0, 0, 0, 0.92 + 0.08 * Math.sin(ms / 130));
			NOW[FACE_HI] = 0.06 + 0.08 * Math.sin(ms / 170);
			trunk(2, 0, (side ? -1 : 1) * 2, 5);
			return;
		case "hair":
			arm(side, 124, 104, 26, 0, 0, 0, 0.88 + 0.12 * Math.sin(ms / 95));
			trunk(2, 0, (side ? -1 : 1) * -3, 6);
			return;
		case "shake": {
			// Hung loose and shaken: one arm, then the other after it.
			const go = (s: 0 | 1, late: number) => {
				const on = Math.sin(Math.PI * Math.min(1, Math.max(0, u - late) * 1.5));
				const w = ms / 1000 + s * 0.05;
				arm(
					s,
					4 + 5 * on * Math.sin(w * 21),
					16 + 8 * on * Math.sin(w * 21 + 1.2),
					10 + 6 * on,
					18 * on * Math.sin(w * 21 + 2.2),
				);
			};
			go(side, 0);
			go(other, 0.33);
			trunk(2, 0, 2 * Math.sin(ms / 210), 3);
			return;
		}
		case "neck": {
			// His head rolled round on his neck, his shoulders with it.
			const w = 2 * Math.PI * u;
			trunk(
				2 - 3 * Math.cos(w),
				3 * Math.sin(w),
				(side ? -1 : 1) * 6 * Math.sin(w),
				9 - 13 * Math.cos(w + 0.6),
			);
			return;
		}
		case "belly": {
			// The front of his jersey plucked off him, twice.
			const out = Math.sin(2 * Math.PI * u) ** 2;
			arm(side, 6 + 14 * out, 84 - 8 * out, -16, -8);
			trunk(3, (side ? -1 : 1) * 2, 0, 10);
			return;
		}
		case "rub":
			arm(0, 32, 76, -6);
			arm(1, 32, 76, -6);
			NOW[TOGETHER] = 1;
			NOW[OUT] = 0.7 + 0.03 * Math.sin(ms / 120);
			NOW[UP] = -0.62;
			NOW[APART] = 0.04 + 0.04 * Math.sin(ms / 95);
			trunk(4, 3 * Math.sin(ms / 190), 0, 10);
			return;
		case "tell": {
			// Something to say to the man by him, his hand saying it with him:
			// open, in front of his belt, up on the words he leans on.
			const say = Math.max(0, Math.sin(ms / (190 + 60 * own(1)) + own(2)));
			const wide = 22 * own(3);
			arm(
				side,
				20 + 16 * say + 6 * a,
				82 - 14 * say,
				wide - 4 + 8 * say,
				18 * say,
			);
			trunk(3 + 2 * say, (side ? 1 : -1) * 4 * say, 0, 4 * say - 1);
			return;
		}
		case "stretch": {
			// Both arms up over his head, slowly, as far as they go, over to one
			// side and to the other.
			const high = smooth(u / 0.35) * smooth((1 - u) / 0.3);
			const over = Math.sin(2 * Math.PI * (u - 0.12)) * high * (side ? -1 : 1);
			arm(0, 110 + 58 * high, 70 - 50 * high, 8 + 8 * (1 - high));
			arm(1, 110 + 56 * high, 72 - 50 * high, 8 + 8 * (1 - high));
			trunk(-4 * high, 2 * over, 9 * over, -7 * high);
			return;
		}
	}
};

// `w` of what is in NOW laid over what is in `out`: the angles of an arm
// already away somewhere going from there.
const lay = (out: AtEase, w: number): void => {
	for (let side = 0; side < 2; side++) {
		const o = side * PER;
		const mine = w * NOW[o]!;
		if (mine <= 0) {
			continue;
		}
		const was = out[o]!;
		// (Of both of them: never nothing, however little there is of it yet.)
		const all = was + mine * (1 - was);
		for (let i = 1; i < PER; i++) {
			out[o + i] = (out[o + i]! * was * (1 - mine) + NOW[o + i]! * mine) / all;
		}
		out[o] = all;
	}
	// (His hands apart again as either goes off to something else.)
	const taken = Math.max(NOW[0]!, NOW[PER]!) * w;
	const was = out[TOGETHER]! * (1 - taken);
	const now = NOW[TOGETHER]! * w;
	const all = was + now;
	if (all > 0) {
		for (const k of [OUT, UP, APART]) {
			out[k] = (out[k]! * was + NOW[k]! * now) / all;
		}
	}
	out[TOGETHER] = all;
	if (NOW[8]! > 0 || NOW[PER + 8]! > 0) {
		out[FACE_HI] = NOW[FACE_HI]!;
	}
};
const lean = (out: AtEase, w: number, of: number): void => {
	for (let k = LEAN; k < TOGETHER; k++) {
		out[k] = out[k]! * (1 - of * w) + NOW[k]! * w;
	}
	const was = out[BENT]! * (1 - of * w);
	const all = was + NOW[BENT]! * w;
	if (all > 0) {
		out[OVER] = (out[OVER]! * was + NOW[OVER]! * (all - was)) / all;
	}
	out[BENT] = all;
};

// HIM, WITH IT. (`p` is nobody else's: a new one.)
export const easedPose = <P extends Pose>(p: P, e: AtEase): P => {
	const out: Pose = { ...p };
	for (let side = 0; side < 2; side++) {
		const o = side * PER;
		const w = e[o]!;
		if (w <= 0) {
			continue;
		}
		const names = NAMES[side]!;
		for (let i = 0; i < names.length; i++) {
			const k = names[i]!;
			out[k] += (e[o + 1 + i]! - out[k]) * w;
		}
		for (const k of LETS_GO[side]!) {
			out[k] -= out[k] * w;
		}
	}
	const bent = e[BENT]!;
	out.lean += (e[OVER]! - out.lean) * bent + e[LEAN]! * (1 - bent);
	out.twist += e[TWIST]!;
	out.tilt += e[TILT]!;
	out.nod += e[NOD]!;
	const both = e[TOGETHER]!;
	if (both > 0) {
		out.clasp = Math.max(out.clasp, both);
		out.claspOut = e[OUT]!;
		out.claspUp = e[UP]!;
		out.claspApart = e[APART]!;
	}
	if (e[8]! > 0 || e[PER + 8]! > 0) {
		out.faceHi = e[FACE_HI]!;
	}
	return out as P;
};
// How far down in his legs he is for it, and his hips back (feet); how much
// of his arms it has.
export const easedSink = (e: AtEase): number => e[SINK]!;
export const easedBack = (e: AtEase): number => e[BACK]!;
export const easedArms = (e: AtEase): number => Math.max(e[0]!, e[PER]!);
// (His face in his hand: he looks at nothing round him.)
export const easedFace = (e: AtEase): number =>
	Math.min(1, e[0]! * e[8]! + e[PER]! * e[PER + 8]!);

// ---- when ------------------------------------------------------------------

// What he has to do at a moment, and till when: stood there; on his way
// somewhere; or busy with something else (an act of his own, by name, that
// began at `t0`; the ball).
export type Free = {
	is: "stands" | "walks" | "busy";
	t0: number;
	t1: number;
	act?: AnimName;
	// Stood, and going on from `t1` into something he may stand in just the
	// same, till this.
	on?: { way: Way; t1: number };
};
type Bit = {
	kind: Kind;
	t0: number;
	t1: number;
	in: number;
	out: number;
	side: 0 | 1;
	seed: number;
	thing: boolean;
};
// WHAT HE LOOKS AT: whatever is going on (the ball); a man near him; his own
// bench; the board up over the middle; the floor.
type LooksAt = "play" | "man" | "bench" | "board" | "floor";
export type Look = {
	at: LooksAt;
	t0: number;
	far: number; // (The man it is, once seen who: his pid, or null for nobody.)
	who?: number | null;
};

export type Ease = {
	since: number;
	until: number;
	at: number;
	k: number;
	last: Way | undefined;
	bits: Bit[];
	looks: Look[];
	looked: number;
};

// Of his ways of standing, how often each - fresh, and as much more run
// ragged - and how long (ms).
const WAYS: [Way, number, number, number, number][] = [
	["hang", 34, -12, 2200, 7000],
	["hips", 27, 4, 3000, 11000],
	["hip", 14, -6, 2400, 7000],
	["knees", 8, 30, 3800, 12000],
	["head", 2, 9, 1900, 4600],
	["collar", 8, 2, 2200, 6500],
	["clasp", 7, -4, 2000, 6000],
];
// And the small things: how often each, and how long.
const THINGS: [Thing, number, number, number][] = [
	["wipe", 20, 1100, 2100],
	["shorts", 11, 1000, 1700],
	["face", 14, 1300, 2100],
	["chin", 9, 1300, 3000],
	["hair", 7, 1000, 2000],
	["shake", 9, 1200, 2000],
	["neck", 10, 1700, 2700],
	["belly", 11, 1000, 1700],
	["rub", 9, 1100, 2200],
	["tell", 18, 1300, 3400],
	["stretch", 1.6, 3000, 4000],
];
// (Bent over his knees, or his hands on his head, only a hand to his face.)
const BENT_DOES: ReadonlySet<Kind> = new Set<Kind>(["face", "chin"]);
// How long between two of those (ms).
const BETWEEN = [700, 5200] as const;
// How long a hand takes to where it is going, a way of standing taken up and
// one of those small things done (ms); up off his knees, longer.
const GOES = [650, 1200] as const;
const REACHES = [460, 800] as const;
const BENDS = 1.35;
// Not worth it for less than this (ms).
const LEAST = 1500;
// (Something he goes on into this near, he stands so for it already.)
const LASTS = 6000;
// Walking, his hands on his hips: this often, and so much more worn down.
const WALKS_HIPS = 0.14;
const WALKS_TIRED = 0.36;
const KEEPS = 0.65;
// How long he looks at each thing (ms), and how often at each.
const LOOKS = [650, 3400] as const;
const LOOK_AT: [LooksAt, number][] = [
	["play", 48],
	["man", 26],
	["floor", 14],
	["bench", 7],
	["board", 5],
];
const LOOK_OVER = 420;

const pick = <T>(
	of: readonly (readonly [T, ...number[]])[],
	u: number,
	w: (x: readonly [T, ...number[]]) => number,
): T => {
	let all = 0;
	for (const x of of) {
		all += w(x);
	}
	let left = u * all;
	for (const x of of) {
		left -= w(x);
		if (left <= 0) {
			return x[0];
		}
	}
	return of[0]![0];
};

export const easeFrom = (since: number, until: number): Ease => ({
	since,
	until,
	at: since,
	k: 0,
	last: undefined,
	bits: [],
	looks: [{ at: "play", t0: -Infinity, far: 0 }],
	looked: since,
});

// Worked out as far as `to`, from where it had got to: the same however it
// is asked. `free`: what he has to do at a moment (see Free). `tired`: 0 to
// 1. `near`: whether there is a man by him then to say something to.
const planned = (
	e: Ease,
	pid: number,
	to: number,
	free: (t: number) => Free,
	tired: number,
	near: (t: number) => boolean,
): void => {
	const draw = () => ownDraw(pid, e.since, e.k++);
	const span = (least: number, most: number) =>
		ownTime(pid, e.since, least, most, e.k++);
	const bit = (
		kind: Kind,
		t0: number,
		t1: number,
		thing: boolean,
		most = Infinity,
	): Bit => {
		const slow = kind === "knees" ? BENDS : 1;
		const [a, b] = thing ? REACHES : GOES;
		const cap = Math.min(most, (t1 - t0) * 0.45);
		const x: Bit = {
			kind,
			t0,
			t1,
			in: Math.min(cap, (a + (b - a) * draw()) * slow),
			out: Math.min(cap, (a + (b - a) * draw()) * slow),
			side: draw() < 0.66 ? 0 : 1,
			seed: Math.round(draw() * 1e6),
			thing,
		};
		e.bits.push(x);
		return x;
	};
	// (The small things of so long, over a way of standing.)
	const things = (of: Way, t0: number, t1: number, walks = false) => {
		let at = t0 + span(...BETWEEN);
		let was: Thing | undefined;
		while (at < t1 - 1000) {
			const talks = near(at);
			const kind = pick(THINGS, draw(), ([x, w]) =>
				x === was ||
				((of === "knees" || of === "head") && !BENT_DOES.has(x)) ||
				(walks && (x === "stretch" || x === "shorts")) ||
				(x === "tell" && !talks) ||
				(of === "clasp" && x === "rub")
					? 0
					: w!,
			);
			const [, , least, most] = THINGS.find((x) => x[0] === kind)!;
			const end = at + span(least, most);
			if (end > t1 - 250) {
				break;
			}
			bit(kind, at, end, true);
			was = kind;
			at = end + span(...BETWEEN) * (of === "knees" ? 1.8 : 1);
		}
	};
	while (e.at < to && e.at < e.until) {
		const now = free(e.at);
		const t1 = Math.min(now.t1, e.until);
		if (now.is === "busy") {
			const kind = now.act && ACTS[now.act];
			if (kind) {
				const way = WAYS.some((x) => x[0] === kind);
				bit(kind, now.t0, t1, !way);
				if (way) {
					e.last = kind as Way;
					things(e.last, now.t0, t1);
				}
			}
			e.at = Math.max(t1, e.at + 1);
			continue;
		}
		if (t1 - e.at < LEAST) {
			e.at = Math.max(t1, e.at + 1);
			continue;
		}
		if (now.is === "walks") {
			const hips =
				draw() < (e.last === "hips" ? KEEPS : WALKS_HIPS + WALKS_TIRED * tired);
			e.last = hips ? "hips" : "hang";
			bit(e.last, e.at, t1, false);
			things(e.last, e.at, t1, true);
			e.at = t1;
			continue;
		}
		const keeps = e.last === "hips" && draw() < KEEPS;
		const of: Way =
			now.on && t1 - e.at < LASTS
				? now.on.way
				: keeps
					? "hips"
					: pick(WAYS, draw(), ([x, w, more]) =>
							x === e.last ? 0 : Math.max(0, w! + more! * tired),
						);
		const [, , , least, most] = WAYS.find((x) => x[0] === of)!;
		let end = e.at + span(least, most);
		if (t1 - end < LEAST) {
			end = t1;
		}
		if (end === t1 && now.on?.way === of) {
			end = now.on.t1;
		}
		const x = bit(of, e.at, end, false);
		things(of, x.t0 + x.in, end - x.out);
		e.last = of;
		// (The next begins as it leaves off.)
		e.at = end < t1 ? end - x.out * 0.75 : t1;
	}
};
const looksOn = (e: Ease, pid: number, to: number): void => {
	while (e.looked < to && e.looked < e.until) {
		const n = e.looks.length;
		const was = e.looks[n - 1]!.at;
		const u = ownDraw(pid, e.since, 5000 + 3 * n);
		const at = pick(LOOK_AT, u, ([x, w]) => (x === was ? 0 : w!));
		e.looks.push({
			at,
			t0: e.looked,
			far: ownDraw(pid, e.since, 5001 + 3 * n),
		});
		e.looked += ownTime(pid, e.since, ...LOOKS, 5002 + 3 * n);
	}
};

// How he is at `t`, if there is anything of it (see AtEase).
const AHEAD = 1500;
export const easeAt = (
	e: Ease,
	pid: number,
	t: number,
	free: (t: number) => Free,
	tired: number,
	near: (t: number) => boolean,
): AtEase | undefined => {
	planned(e, pid, t + AHEAD, free, tired, near);
	let out: AtEase | undefined;
	// (In the order they were begun: a way of standing, what he does over it,
	// the next way.)
	for (const pass of [false, true]) {
		for (const b of e.bits) {
			if (b.thing !== pass || t <= b.t0 || t >= b.t1) {
				continue;
			}
			const w = smooth((t - b.t0) / b.in) * smooth((b.t1 - t) / b.out);
			if (w <= 0) {
				continue;
			}
			out ??= new Float32Array(SIZE);
			shape(b.kind, b.side, b.seed, t - b.t0, (t - b.t0) / (b.t1 - b.t0), t);
			lay(out, w);
			// (A small thing on top of how he leans in the way he stands; bent
			// over his knees, none of it to speak of.)
			if (b.thing && out[BENT]! > 0.2) {
				NOW[LEAN] = NOW[LEAN]! * 0.3;
				NOW[NOD] = 0;
			}
			lean(out, w, b.thing ? 0 : 1);
		}
	}
	return out;
};
// What he looks at at `t`: the one thing and the next, and how far he has
// gone over from the one to the other; `far`, a number of its own from 0 to
// 1, for which of several men, say.
export const looksAt = (
	e: Ease,
	pid: number,
	t: number,
): { from: Look; to: Look; u: number } => {
	looksOn(e, pid, t + 1);
	let i = e.looks.length - 1;
	while (i > 0 && e.looks[i]!.t0 > t) {
		i--;
	}
	const to = e.looks[i]!;
	return {
		from: e.looks[Math.max(0, i - 1)]!,
		to,
		u: smooth((t - to.t0) / LOOK_OVER),
	};
};
