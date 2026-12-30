import type { Bumped } from "../moves/bumped.ts";
import { AT, type JointName } from "../moves/library.ts";
import { LEG } from "./body.ts";

// HIT AS HE GOES UP, a man who moves by himself: what the hit changes in him (see
// moves/bumped.ts), put on his own joints as they are just then. His chest over on his
// hips and what is above it with it, his thighs, his knees and his feet out to their
// sides on his own legs, no further than a leg goes; the arm he shoots with, once up,
// pointed as it was; the other one off the ball as he is let.

const RAD = Math.PI / 180;
// (Thigh back and ahead, his knee's bend, degrees; a foot in and out, feet.)
const THIGH_GOES = [-55, 100] as const;
const KNEE_GOES = [0, 125] as const;
const OUT_GOES = [-0.8, 1.7] as const;
// (His arm is up from so far off straight down, wholly over so much more.)
const AIM_FROM = 50;
const AIM_IN = 50;

type V = [side: number, up: number, on: number];
const get = (j: Float32Array, n: JointName): V => {
	const k = AT[n] * 3;
	return [j[k]!, j[k + 1]!, j[k + 2]!];
};
const put = (j: Float32Array, n: JointName, v: V) => {
	j.set(v, AT[n] * 3);
};
const plus = (a: V, b: V): V => [a[0] + b[0], a[1] + b[1], a[2] + b[2]];
const less = (a: V, b: V): V => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const dot = (a: V, b: V) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
const long = (a: V) => Math.sqrt(dot(a, a));
// What hangs down, swung on ahead that far (degrees); and out to his left.
const ahead = ([s, u, f]: V, by: number): V => {
	const c = Math.cos(by * RAD);
	const n = Math.sin(by * RAD);
	return [s, u * c + f * n, f * c - u * n];
};
const toLeft = ([s, u, f]: V, by: number): V => {
	const c = Math.cos(by * RAD);
	const n = Math.sin(by * RAD);
	return [s * c - u * n, u * c + s * n, f];
};
const further = (own: number, by: number, [least, most]: readonly number[]) =>
	by *
	Math.max(
		0,
		Math.min(1, by > 0 ? (most! - own) / most! : (own - least!) / -least! || 0),
	);
// `b` bent on `a` by that much more, the way it is bent.
const bentBy = (a: V, b: V, by: number): V => {
	const la = long(a) || 1;
	const lb = long(b);
	const on = dot(a, b) / la;
	const off: V = [
		b[0] - (a[0] / la) * on,
		b[1] - (a[1] / la) * on,
		b[2] - (a[2] / la) * on,
	];
	const lo = long(off);
	if (lo < 1e-4 * lb) {
		return b;
	}
	const is = Math.max(0, Math.atan2(lo, on) + by * RAD);
	const c = (Math.cos(is) * lb) / la;
	const n = (Math.sin(is) * lb) / lo;
	return [a[0] * c + off[0] * n, a[1] * c + off[1] * n, a[2] * c + off[2] * n];
};
const SPINE = ["lowerback", "thorax", "head"] as const satisfies JointName[];

export const hitSelf = (
	j0: Float32Array,
	{ lean, tilt, legs, arm }: Bumped,
	free: number,
	right: boolean,
): Float32Array => {
	const j = new Float32Array(j0);
	const [lh, rh] = [get(j, "lhipjoint"), get(j, "rhipjoint")];
	const mid: V = [
		(lh[0] + rh[0]) / 2,
		(lh[1] + rh[1]) / 2,
		(lh[2] + rh[2]) / 2,
	];
	const over = (v: V) => toLeft(ahead(v, -lean), -tilt);
	for (const n of SPINE) {
		put(j, n, plus(mid, over(less(get(j, n), mid))));
	}
	for (const l of ["l", "r"] as const) {
		const sh = get(j, `${l}clavicle`);
		const el = get(j, `${l}humerus`);
		const wr = get(j, `${l}radius`);
		const ha = get(j, `${l}fingers`);
		const at = plus(mid, over(less(sh, mid)));
		let upper = less(el, sh);
		let fore = less(wr, el);
		let hand = less(ha, wr);
		const shoots = (l === "r") === right;
		const off = Math.atan2(Math.hypot(upper[0], upper[2]), -upper[1]) / RAD;
		const aims = shoots
			? Math.max(0, Math.min(1, (off - AIM_FROM) / AIM_IN))
			: 0;
		const w = 1 - aims * aims * (3 - 2 * aims);
		const goes = (v: V) => toLeft(ahead(v, -lean * w), -tilt * w);
		upper = goes(upper);
		fore = goes(fore);
		hand = goes(hand);
		if (!shoots && free > 0) {
			const out = arm[1] * free * (l === "l" ? 1 : -1);
			const swung = (v: V) => toLeft(ahead(v, arm[0] * free), out);
			upper = swung(upper);
			fore = bentBy(upper, swung(fore), arm[2] * free);
			hand = swung(hand);
		}
		put(j, `${l}clavicle`, at);
		put(j, `${l}humerus`, plus(at, upper));
		put(j, `${l}radius`, plus(plus(at, upper), fore));
		put(j, `${l}fingers`, plus(plus(plus(at, upper), fore), hand));
	}
	for (const l of ["r", "l"] as const) {
		const [thigh, knee, wide] = legs[l === "r" ? 0 : 1];
		if (thigh === 0 && knee === 0 && wide === 0) {
			continue;
		}
		const hip = l === "r" ? rh : lh;
		const kn = get(j, `${l}femur`);
		const an = get(j, `${l}tibia`);
		const to = get(j, `${l}toes`);
		const side = l === "l" ? 1 : -1;
		let up = less(kn, hip);
		let low = less(an, kn);
		let foot = less(to, an);
		const own = Math.atan2(up[2], -up[1]) / RAD;
		const bend =
			Math.atan2(
				long([
					up[1] * low[2] - up[2] * low[1],
					up[2] * low[0] - up[0] * low[2],
					up[0] * low[1] - up[1] * low[0],
				]),
				dot(up, low),
			) / RAD;
		const by = further(own, thigh, THIGH_GOES);
		const more = further(bend, knee, KNEE_GOES);
		const leg = long(up) + long(low);
		const at = (an[0] - hip[0]) * side * LEG;
		const out =
			(Math.asin(
				Math.max(-0.7, Math.min(0.7, further(at, wide, OUT_GOES) / LEG / leg)),
			) /
				RAD) *
			side;
		const swung = (v: V) => toLeft(ahead(v, by), out);
		const folded = (v: V) => toLeft(ahead(v, by - more), out);
		up = swung(up);
		low = folded(low);
		foot = folded(foot);
		put(j, `${l}femur`, plus(hip, up));
		put(j, `${l}tibia`, plus(plus(hip, up), low));
		put(j, `${l}toes`, plus(plus(plus(hip, up), low), foot));
	}
	return j;
};
