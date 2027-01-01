import { SKIN } from "./bodyShape.ts";
import { HAND_META } from "./handMesh.meta.ts";
import type { F3, Posed } from "./meshBody.ts";
import type { V3 } from "./poses.ts";
import type { HandGrip } from "./sculpt.ts";

// HIS FINGERS AND THUMB, POSED: the bones of the hand made in Blender (see
// tools/court3d-body/hand.py), each turned at its joints as the way he holds
// his hand has them (see sculpt.ts HandGrip) - and on a ball, each joint
// bent as far as lays it on the ball.
//
// Worked out in his right hand's own frame (heights: along it from his
// wrist, out of his palm, to his thumb's side), each bone carried by the one
// before it, out from his palm - and his left the same hand mirrored. Each
// finger bends at its knuckle (and turns out from his hand's middle there)
// and at its two joints; his thumb swings across his palm and out of it
// where it leaves his wrist (turning its pad to his fingers as it does),
// and bends at its knuckle and its joint.

// Each bone at rest: where it starts, and along it, out of its palm side and
// to its thumb's side (a 3 x 3, those as its columns) - and how long it is.
type M3 = number[];
const cross3 = (a: readonly number[], b: readonly number[]) => [
	a[1]! * b[2]! - a[2]! * b[1]!,
	a[2]! * b[0]! - a[0]! * b[2]!,
	a[0]! * b[1]! - a[1]! * b[0]!,
];
const REST_H: number[][] = HAND_META.rest.map((r) => [...r.h]);
const REST_M: M3[] = HAND_META.rest.map((r) => {
	const s = cross3(r.a, r.f);
	return [r.a[0], r.f[0], s[0]!, r.a[1], r.f[1], s[1]!, r.a[2], r.f[2], s[2]!];
});
// (Row-major: m[r * 3 + c].)
const mul = (a: M3, b: M3): M3 => {
	const o = new Array<number>(9);
	for (let r = 0; r < 3; r++) {
		for (let c = 0; c < 3; c++) {
			o[r * 3 + c] =
				a[r * 3]! * b[c]! +
				a[r * 3 + 1]! * b[3 + c]! +
				a[r * 3 + 2]! * b[6 + c]!;
		}
	}
	return o;
};
const tr = (a: M3): M3 => [
	a[0]!,
	a[3]!,
	a[6]!,
	a[1]!,
	a[4]!,
	a[7]!,
	a[2]!,
	a[5]!,
	a[8]!,
];
const apply = (m: M3, v: readonly number[]) => [
	m[0]! * v[0]! + m[1]! * v[1]! + m[2]! * v[2]!,
	m[3]! * v[0]! + m[4]! * v[1]! + m[5]! * v[2]!,
	m[6]! * v[0]! + m[7]! * v[1]! + m[8]! * v[2]!,
];
const I3: M3 = [1, 0, 0, 0, 1, 0, 0, 0, 1];
// Each bone as its parent has it at rest (the first of each chain, as the
// hand has it): its turn from it, and where it starts in it.
const FROM_PARENT = REST_M.map((m, b) =>
	b % 3 === 0 ? m : mul(tr(REST_M[b - 1]!), m),
);
const AT_PARENT = REST_H.map((h, b) =>
	b % 3 === 0
		? h
		: apply(tr(REST_M[b - 1]!), [
				h[0]! - REST_H[b - 1]![0]!,
				h[1]! - REST_H[b - 1]![1]!,
				h[2]! - REST_H[b - 1]![2]!,
			]),
);
const LEN = HAND_META.rest.map((_, b) => {
	const next = b % 3 === 2 ? undefined : REST_H[b + 1]!;
	const c = Object.values(HAND_META.chains)[Math.floor(b / 3)]!.joints;
	const e = next ?? c[3]!;
	const h = REST_H[b]!;
	return Math.hypot(e[0]! - h[0]!, e[1]! - h[1]!, e[2]! - h[2]!);
});

// HOW HE HOLDS HIS HAND: each finger's bend at its knuckle and two joints
// (radians, from straight: index, middle, ring, little), how far apart his
// fingers are (of how far they are at rest), and his thumb - across his
// palm and out of it where it leaves his wrist, turned (its pad toward his
// fingers: less than 0), bent at its knuckle and its joint.
type Thumb = {
	across: number;
	out: number;
	turn: number;
	bend: [number, number];
};
type Held = {
	fingers: (i: number) => readonly [number, number, number];
	apart: number;
	thumb: Thumb;
};
// (And what only his own fingers show, held round what is in his hand: a
// camera's grip, its lens under it or over it, a microphone's handle.)
export type FingerGrip =
	| HandGrip
	| "shutter"
	| "cradle"
	| "drape"
	| "mic"
	| "inHands"
	| "pinch";
const FIST = [1.5, 1.8, 1.15] as const;
const STRAIGHT = [0.02, 0.04, 0.02] as const;
// (His thumb over his fingers' middle bones, in a fist.)
const THUMB_IN: Thumb = {
	across: 0.14,
	out: 0.43,
	turn: -0.43,
	bend: [0.32, 1.08],
};
const THUMB_EASY: Thumb = {
	across: 0.12,
	out: -0.08,
	turn: 0,
	bend: [0.15, 0.2],
};
// (Spread round a ball.)
const THUMB_ROUND: Thumb = {
	across: 0,
	out: 0.25,
	turn: -0.3,
	bend: [0.1, 0.15],
};
// (Out of the way of a ball going up off his fingers.)
const THUMB_OFF: Thumb = { across: 0, out: 0.05, turn: 0, bend: [0.05, 0.05] };
export const HELD: Record<FingerGrip, Held> = {
	// (Open, not stretched out: nobody's fingers are straight at rest.)
	open: {
		fingers: (i) => [0.12 + 0.03 * i, 0.22 + 0.03 * i, 0.14],
		apart: 1.2,
		thumb: { across: 0, out: 0.05, turn: 0, bend: [0.05, 0.05] },
	},
	relaxed: {
		fingers: (i) => [0.24 + 0.06 * i, 0.5 + 0.08 * i, 0.32 + 0.05 * i],
		apart: 0.7,
		thumb: THUMB_EASY,
	},
	// Laid flat on something - his chest, his face - or pressed to the
	// other: his fingers together, all but straight, his thumb along them.
	flat: {
		fingers: (i) => [0.06 + 0.02 * i, 0.1, 0.06],
		apart: 0.35,
		thumb: { across: 0.08, out: -0.05, turn: 0, bend: [0.1, 0.1] },
	},
	fist: { fingers: () => FIST, apart: 0.25, thumb: THUMB_IN },
	point: {
		fingers: (i) => (i === 0 ? STRAIGHT : FIST),
		apart: 0.4,
		thumb: THUMB_IN,
	},
	two: {
		fingers: (i) => (i < 2 ? STRAIGHT : FIST),
		apart: 0.8,
		thumb: THUMB_IN,
	},
	three: {
		fingers: (i) => (i < 3 ? STRAIGHT : FIST),
		apart: 0.6,
		thumb: THUMB_IN,
	},
	ball: { fingers: () => [0.2, 0.35, 0.25], apart: 1.9, thumb: THUMB_ROUND },
	target: { fingers: () => [0.14, 0.26, 0.16], apart: 1.8, thumb: THUMB_ROUND },
	dribble: { fingers: () => [0.18, 0.3, 0.2], apart: 1.7, thumb: THUMB_ROUND },
	splay: {
		fingers: () => [-0.08, 0.03, 0.02],
		apart: 2.2,
		thumb: { across: -0.15, out: 0.35, turn: 0, bend: [-0.1, -0.1] },
	},
	clasp: {
		fingers: (i) => [0.5 + 0.05 * i, 0.8, 0.55],
		apart: 0.5,
		thumb: { across: 0.25, out: 0.1, turn: 0, bend: [0.2, 0.3] },
	},
	hook: {
		fingers: () => [0.75, 1.05, 0.7],
		apart: 0.5,
		thumb: { across: 0.3, out: 0, turn: 0, bend: [0.4, 0.5] },
	},
	// A camera's grip: three fingers round it, his first on the button over
	// it, his thumb up its back.
	shutter: {
		fingers: (i) =>
			i === 0 ? [0.55, 0.8, 0.45] : [1.15 + 0.04 * i, 1.35, 0.9],
		apart: 0.35,
		thumb: { across: 0.05, out: 0.3, turn: -0.2, bend: [0.2, 0.3] },
	},
	// A long lens in his palm, his fingers up round it and his thumb round
	// the other side.
	cradle: {
		fingers: (i) => [0.55 + 0.05 * i, 0.75, 0.5],
		apart: 0.6,
		thumb: { across: 0.05, out: 0.45, turn: -0.35, bend: [0.25, 0.35] },
	},
	// Laid over the top of it, his fingers down its side.
	drape: {
		fingers: (i) => [0.32 + 0.04 * i, 0.5, 0.32],
		apart: 0.9,
		thumb: THUMB_EASY,
	},
	// Something held up in both hands to look at - his phone, his cards
	// (see inHands.ts): laid along his fingers behind it, all but straight
	// under it, his thumb up over its face.
	inHands: {
		fingers: (i) => [0.1 + 0.04 * i, 0.14, 0.08],
		apart: 0.4,
		thumb: { across: -0.05, out: 0.5, turn: -0.25, bend: [0.1, 0.25] },
	},
	// A corner of cloth between his thumb and the side of his first finger,
	// the rest folded in behind it (see hungHold.ts).
	pinch: {
		fingers: (i) => [0.95 + 0.12 * i, 1.2 + 0.1 * i, 0.55 + 0.1 * i],
		apart: 0.3,
		thumb: { across: 0.16, out: 0.3, turn: -0.35, bend: [0.2, 0.35] },
	},
	// Round a microphone's handle, his thumb up it.
	mic: {
		fingers: (i) => [1.1 + 0.05 * i, 1.3, 0.85],
		apart: 0.3,
		thumb: { across: 0.1, out: 0.35, turn: -0.3, bend: [0.1, 0.1] },
	},
};
// How far each joint bends on a ball, at most each way (knuckle, then its
// two joints; his thumb's).
const ON_BALL = [
	[-0.35, 1.6],
	[-0.05, 1.9],
	[-0.15, 1.3],
] as const;
const THUMB_ON_BALL = [-0.3, 1.2] as const;
// (And where his thumb leaves his hand: off his palm, out of the ball's
// way, or in toward it.)
const THUMB_ROOT_ON_BALL = [-0.7, 0.4] as const;
// The bend that lays a bone - starting at `h`, its frame `m` before it
// bends - on a ball round `c` (r out from its middle: the ball's radius and
// the finger's thickness): the first it touches it at, bending in, as a
// finger closing on a ball does - along its length, if it meets it there
// (laid along the ball, as the next bone goes on round it from its end),
// or at its end if that gets there first; along the ball's surface, if it
// starts on it. Its bend as held, if it never meets it.
const onto = (
	h: ArrayLike<number>,
	m: ArrayLike<number>,
	l: number,
	c: ArrayLike<number>,
	r: number,
	lo: number,
	hi: number,
	held: number,
) => {
	const d0 = c[0]! - h[0]!;
	const d1 = c[1]! - h[1]!;
	const d2 = c[2]! - h[2]!;
	const du = d0 * m[0]! + d1 * m[3]! + d2 * m[6]!;
	const dv = d0 * m[1]! + d1 * m[4]! + d2 * m[7]!;
	const rho = Math.hypot(du, dv);
	const dd = d0 * d0 + d1 * d1 + d2 * d2;
	// (The ball as the circle it cuts across the way this bone bends: how
	// far round it is out of that.)
	const re2 = r * r - Math.max(0, dd - rho * rho);
	ontoRaw = Number.NaN;
	if (rho < 1e-9 || re2 <= 0) {
		return held;
	}
	const re = Math.sqrt(re2);
	const al = Math.atan2(dv, du);
	let t: number;
	if (rho <= re) {
		// (At it already: along its surface, on round it.)
		t = al - Math.PI / 2;
	} else if (Math.sqrt(rho * rho - re2) <= l) {
		// (Touching it first somewhere along its length: laid along it.)
		t = al - Math.asin(re / rho);
	} else {
		const k = (l * l + dd - r * r) / (2 * l);
		if (Math.abs(k) > rho) {
			return held;
		}
		const w = Math.acos(k / rho);
		t = al - w;
		if (ontoFar && t < lo - 0.3 && al + w <= hi + 0.3) {
			t = al + w;
		}
		// (From far off it - his hand coming off it - not curled right round
		// to touch it: held as his hand has it, the further off it the
		// more.)
		const x = Math.min(
			1,
			Math.max(0, (Math.sqrt(dd) - r - REACH_NEAR) / REACH_FADE),
		);
		t += (held - t) * x * x * (3 - 2 * x);
	}
	ontoRaw = t;
	return Math.min(hi, Math.max(lo, t));
};
// (The bend onto gave, before it was kept to how far the joint goes: under
// how far it goes back, the bone before it bends that much less - see
// poseFingers. NaN: nothing to lay it on.)
let ontoRaw = Number.NaN;
// (Whether, its end in the ball however far back it goes, it may curl on
// round to where it comes out of it - not for a finger's two outer bones,
// whose knuckle bends less instead: see poseFingers.)
let ontoFar = true;
// (A bone that starts so far off the ball - heights - is curled all the
// way onto it; one so much further off, not at all.)
const REACH_NEAR = 0.012;
const REACH_FADE = 0.008;

// How far into a ball round `c` (r out from its middle) a bone - starting
// at `h`, its frame `m` before it bends, so long - is, bent `t`: how far
// short of r its nearest point is (0: not in it).
const inBall = (
	h: ArrayLike<number>,
	m: ArrayLike<number>,
	l: number,
	c: ArrayLike<number>,
	r: number,
	t: number,
) => {
	const co = Math.cos(t);
	const si = Math.sin(t);
	const x = m[0]! * co + m[1]! * si;
	const y = m[3]! * co + m[4]! * si;
	const z = m[6]! * co + m[7]! * si;
	const d0 = c[0]! - h[0]!;
	const d1 = c[1]! - h[1]!;
	const d2 = c[2]! - h[2]!;
	const along = Math.min(l, Math.max(0, d0 * x + d1 * y + d2 * z));
	const e0 = d0 - x * along;
	const e1 = d1 - y * along;
	const e2 = d2 - z * along;
	return Math.max(0, r - Math.hypot(e0, e1, e2));
};
// The bend nearest `t` - one way or the other, as far as the joint goes -
// that keeps a bone out of a ball it is by and not holding: `t`, if it is
// out of it already; the one furthest out of it, if none is.
const OFF_STEP = 0.06;
const offBall = (
	h: ArrayLike<number>,
	m: ArrayLike<number>,
	l: number,
	c: ArrayLike<number>,
	r: number,
	lim: readonly [number, number],
	t: number,
) => {
	if (inBall(h, m, l, c, r, t) <= 0) {
		return t;
	}
	let best = t;
	let least = Infinity;
	for (let i = 1; i * OFF_STEP <= lim[1] - lim[0]; i++) {
		// (Round and round, for every finger: no list made to go by.)
		for (let sg = -1; sg < 2; sg += 2) {
			const u = t + sg * i * OFF_STEP;
			if (u < lim[0] || u > lim[1]) {
				continue;
			}
			const d = inBall(h, m, l, c, r, u);
			if (d <= 0) {
				// (Back toward where it was, till it just touches.)
				let a = u - sg * OFF_STEP;
				let b = u;
				for (let j = 0; j < 4; j++) {
					const mid = (a + b) / 2;
					if (inBall(h, m, l, c, r, mid) > 0) {
						a = mid;
					} else {
						b = mid;
					}
				}
				return b;
			}
			if (d < least) {
				least = d;
				best = u;
			}
		}
	}
	return best;
};

// WHAT HIS HAND IS DOING, from sculpt.ts: how he holds it - and the ball
// it is on, if it is (where its middle is, feet, as his skeleton has it,
// and its radius).
// (`near`: a ball his hand is by, not on - his fingers only kept out of
// it, not laid round it.)
export type FingersOn = {
	grip: FingerGrip;
	ball?: V3;
	ballR?: number;
	near?: boolean;
	// (Coming onto it or off it: that much on it, 0 to 1 - all, not given.)
	on?: number;
	// (Rolling up off the ends of a shooter's fingers: his thumb only kept
	// out of it.)
	rolling?: boolean;
	// Or somebody's body his hand is on or by - another man's, his own: they
	// are kept out of it, lying on it. The skin nearest a point (feet, as his
	// skeleton has it), into SKIN - false, none near it (see bodyShape.ts
	// skinOf, ownBody.ts skinOfHim).
	skin?: (f: number, s: number, u: number) => boolean;
};
// HIS SKIN UNDER A FINGER, as the ball that is level with it under the
// finger's knuckle and as far round from there as it is under its tip (feet;
// all but flat, or hollow, a ball that big): each finger its own, into BALL,
// the right hand's frame, heights - its radius; 0, none of him near it.
const SKIN_R = [0.12, 2.5] as const;
// (And this much off it, feet: his jersey, his shorts.)
const CLOTH = 0.02;
const FINGERS = Object.values(HAND_META.chains).map(({ joints }, c) => [
	joints[c === 0 ? 1 : 0]!,
	joints[3]!,
]);
// (What of it is at a place on his hand.)
const skinAt = (
	{ h, a, f, s }: F3,
	mz: number,
	H: number,
	skin: NonNullable<FingersOn["skin"]>,
	p: readonly number[],
) => {
	const x = p[0]! * H;
	const y = p[1]! * H;
	const z = p[2]! * H * mz;
	return skin(
		h.f + a.f * x + f.f * y + s.f * z,
		h.s + a.s * x + f.s * y + s.s * z,
		h.u + a.u * x + f.u * y + s.u * z,
	);
};
const skinBall = (
	hand: F3,
	mz: number,
	H: number,
	skin: NonNullable<FingersOn["skin"]>,
	c: number,
): number => {
	const { h, a, f, s } = hand;
	const [knuckle, tip] = FINGERS[c]!;
	if (!skinAt(hand, mz, H, skin, knuckle!)) {
		return 0;
	}
	const { f: kf, s: ks, u: ku, nf, ns, nu } = SKIN;
	let r: number = SKIN_R[1];
	if (skinAt(hand, mz, H, skin, tip!)) {
		const x = SKIN.f - kf;
		const y = SKIN.s - ks;
		const z = SKIN.u - ku;
		const falls = -(x * nf + y * ns + z * nu);
		if (falls > 1e-3) {
			r = Math.max(
				SKIN_R[0],
				Math.min(r, (x * x + y * y + z * z) / (2 * falls)),
			);
		}
	}
	const df = kf - nf * r - h.f;
	const ds = ks - ns * r - h.s;
	const du = ku - nu * r - h.u;
	BALL[0] = (df * a.f + ds * a.s + du * a.u) / H;
	BALL[1] = (df * f.f + ds * f.s + du * f.u) / H;
	BALL[2] = ((df * s.f + ds * s.s + du * s.u) / H) * mz;
	return (r + CLOTH) / H;
};
const RIGHT = HAND_META.bones.length;
// (Every man's fingers, every frame: worked out in these, made once.)
type Laid = { h: Float64Array[]; m: Float64Array[] };
const newLaid = (): Laid => ({
	h: REST_H.map(() => new Float64Array(3)),
	m: REST_M.map(() => new Float64Array(9)),
});
const LAID = newLaid();
// (Nothing at it for them to go round or keep out of, a hand's fingers go by
// how it is held alone, in the hand's own frame: worked out the once, each way
// of holding it - most hands, most of the time.)
const LAID_FREE = new Map<Held, Laid>();
const FROM = FROM_PARENT.map((m) => Float64Array.from(m));
const AT = AT_PARENT.map((h) => Float64Array.from(h));
const ABOUT_Y = new Float64Array(9);
const ABOUT_X = new Float64Array(9);
const ABOUT_A = new Float64Array(9);
const T1 = new Float64Array(9);
const T2 = new Float64Array(9);
const BENT = new Float64Array(9);
const SPREAD = new Float64Array(9);
const BALL = new Float64Array(3);
const ID = new Float64Array(I3);
const ZERO = new Float64Array(3);
// (How much less each bone of a finger is bent on the ball than it would
// be laid on it: see poseFingers.)
const EASED = new Float64Array(3);
type F = Float64Array;
// (Into `o`, which is neither: a x b.)
const mulTo = (a: F | M3, b: F | M3, o: F) => {
	for (let r = 0; r < 3; r++) {
		const a0 = a[r * 3]!;
		const a1 = a[r * 3 + 1]!;
		const a2 = a[r * 3 + 2]!;
		o[r * 3] = a0 * b[0]! + a1 * b[3]! + a2 * b[6]!;
		o[r * 3 + 1] = a0 * b[1]! + a1 * b[4]! + a2 * b[7]!;
		o[r * 3 + 2] = a0 * b[2]! + a1 * b[5]! + a2 * b[8]!;
	}
	return o;
};
const aboutTo = (x: number, y: number, z: number, t: number, o: F) => {
	const c = Math.cos(t);
	const s = Math.sin(t);
	const C = 1 - c;
	o[0] = c + x * x * C;
	o[1] = x * y * C - z * s;
	o[2] = x * z * C + y * s;
	o[3] = y * x * C + z * s;
	o[4] = c + y * y * C;
	o[5] = y * z * C - x * s;
	o[6] = z * x * C - y * s;
	o[7] = z * y * C + x * s;
	o[8] = c + z * z * C;
	return o;
};
const bentTo = (t: number, o: F) => {
	const c = Math.cos(t);
	const s = Math.sin(t);
	o[0] = c;
	o[1] = -s;
	o[2] = 0;
	o[3] = s;
	o[4] = c;
	o[5] = 0;
	o[6] = 0;
	o[7] = 0;
	o[8] = 1;
	return o;
};
const turnedOutTo = (t: number, o: F) => {
	const c = Math.cos(t);
	const s = Math.sin(t);
	o[0] = c;
	o[1] = 0;
	o[2] = -s;
	o[3] = 0;
	o[4] = 1;
	o[5] = 0;
	o[6] = s;
	o[7] = 0;
	o[8] = c;
	return o;
};
// His fingers and thumb, posed onto his hand as posed (`hand`: his wrist,
// feet; along his hand, out of his palm, a x f) - `left` his left, the
// right hand mirrored - for a man H feet tall: into `out` from `at`, in
// HAND_META's order.
export const poseFingers = (
	hand: F3,
	left: boolean,
	H: number,
	on: FingersOn | undefined,
	out: Posed[],
	at: number,
): void => {
	const held = HELD[on?.grip ?? "relaxed"];
	const mz = left ? -1 : 1;
	// The ball in the right hand's frame (heights).
	let ball: F | undefined;
	let ballR = 0;
	if (on?.ball && on.ballR) {
		const df = on.ball.f - hand.h.f;
		const ds = on.ball.s - hand.h.s;
		const du = on.ball.u - hand.h.u;
		const { a, f, s } = hand;
		ball = BALL;
		ball[0] = (df * a.f + ds * a.s + du * a.u) / H;
		ball[1] = (df * f.f + ds * f.s + du * f.u) / H;
		ball[2] = ((df * s.f + ds * s.s + du * s.u) / H) * mz;
		ballR = on.ballR / H;
	}
	const near = on?.near === true || on?.skin !== undefined;
	const laid = on?.on ?? 1;
	const rb = HAND_META.restBend;
	const ends = HAND_META.ends;
	const skin = ball ? undefined : on?.skin;
	const free = !ball && !skin;
	let laidOut = free ? LAID_FREE.get(held) : LAID;
	const known = free && laidOut !== undefined;
	if (!laidOut) {
		laidOut = newLaid();
		LAID_FREE.set(held, laidOut);
	}
	const { h: atH, m: atM } = laidOut;
	for (let c = known ? 5 : 0; c < 5; c++) {
		if (skin) {
			ballR = skinBall(hand, mz, H, skin, c);
			ball = ballR > 0 ? BALL : undefined;
		}
		const bends = c === 0 ? undefined : held.fingers(c - 1);
		EASED[0] = 0;
		EASED[1] = 0;
		EASED[2] = 0;
		let tries = 0;
		for (let k = 0; k < 3; k++) {
			const b = c * 3 + k;
			const hp: F = k === 0 ? ZERO : atH[b - 1]!;
			const mp: F = k === 0 ? ID : atM[b - 1]!;
			const h = atH[b]!;
			const m = atM[b]!;
			const o = AT[b]!;
			h[0] = hp[0]! + mp[0]! * o[0]! + mp[1]! * o[1]! + mp[2]! * o[2]!;
			h[1] = hp[1]! + mp[3]! * o[0]! + mp[4]! * o[1]! + mp[5]! * o[2]!;
			h[2] = hp[2]! + mp[6]! * o[0]! + mp[7]! * o[1]! + mp[8]! * o[2]!;
			// (Its frame before it bends, in T1.)
			mulTo(mp, FROM[b]!, T1);
			let bend: number;
			if (c === 0) {
				const t = on?.rolling ? THUMB_OFF : held.thumb;
				if (k === 0) {
					// (Across his palm about its normal, out of it about his hand,
					// turned about itself.)
					mulTo(
						aboutTo(0, 1, 0, t.across, ABOUT_Y),
						aboutTo(1, 0, 0, -t.out, ABOUT_X),
						T2,
					);
					mulTo(T2, aboutTo(T1[0]!, T1[3]!, T1[6]!, t.turn, ABOUT_A), m);
					mulTo(m, T1, T2);
					T1.set(T2);
					bend = 0;
				} else {
					bend = t.bend[k - 1]!;
				}
			} else {
				bend = bends![k]! - rb[k]!;
				if (k === 0) {
					mulTo(
						T1,
						turnedOutTo(HAND_META.spread[c - 1]! * (held.apart - 1), SPREAD),
						T2,
					);
					T1.set(T2);
				}
			}
			if (ball) {
				const lim =
					c > 0 ? ON_BALL[k]! : k === 0 ? THUMB_ROOT_ON_BALL : THUMB_ON_BALL;
				if (near || (c === 0 && on?.rolling)) {
					// (Only kept out of it.)
					bend = offBall(h, T1, LEN[b]!, ball, ballR + ends[c]![k]!, lim, bend);
					mulTo(T1, bentTo(bend, BENT), m);
					continue;
				}
				ontoFar = c === 0 || k === 0;
				const loose = bend;
				bend = onto(
					h,
					T1,
					LEN[b]!,
					ball,
					ballR + ends[c]![k]!,
					lim[0],
					lim[1],
					bend,
				);
				// Laid on the ball, this bone would have to go back further than
				// it goes: the one before it bends that much less - lies further
				// off the ball - and it is laid again from there.
				if (c > 0 && k > 0 && ontoRaw < lim[0] && tries < 8) {
					EASED[k - 1] = EASED[k - 1]! + lim[0] - ontoRaw;
					tries++;
					k -= 2;
					continue;
				}
				bend = Math.max(lim[0], bend - EASED[k]!);
				if (laid < 1) {
					bend = loose + (bend - loose) * laid;
				}
			}
			mulTo(T1, bentTo(bend, BENT), m);
		}
	}
	// Onto his hand as posed: into this hand's own bones, made once and
	// written over each time (on a phone the page's own time goes on
	// clearing away what each frame made - his fingers six little things a
	// bone, thirty bones a man, every man every frame). Read before the
	// next man's are posed - his rig's every use is (see sculpt.ts meshRig).
	const ha = hand.a;
	const hf = hand.f;
	const hs = hand.s;
	const kept = FINGERS_POSED[left ? 1 : 0]!;
	for (let b = 0; b < RIGHT; b++) {
		const h = atH[b]!;
		const m = atM[b]!;
		const x = h[0]!;
		const y = h[1]!;
		const z = h[2]!;
		const o = kept[b]!;
		const { a, f } = o.fr;
		a.f = ha.f * m[0]! + hf.f * m[3]! + hs.f * m[6]! * mz;
		a.s = ha.s * m[0]! + hf.s * m[3]! + hs.s * m[6]! * mz;
		a.u = ha.u * m[0]! + hf.u * m[3]! + hs.u * m[6]! * mz;
		f.f = ha.f * m[1]! + hf.f * m[4]! + hs.f * m[7]! * mz;
		f.s = ha.s * m[1]! + hf.s * m[4]! + hs.s * m[7]! * mz;
		f.u = ha.u * m[1]! + hf.u * m[4]! + hs.u * m[7]! * mz;
		const hh = o.fr.h;
		hh.f = hand.h.f + (ha.f * x + hf.f * y + hs.f * z * mz) * H;
		hh.s = hand.h.s + (ha.s * x + hf.s * y + hs.s * z * mz) * H;
		hh.u = hand.h.u + (ha.u * x + hf.u * y + hs.u * z * mz) * H;
		const ss = o.fr.s;
		ss.f = a.s * f.u - a.u * f.s;
		ss.s = a.u * f.f - a.f * f.u;
		ss.u = a.f * f.s - a.s * f.f;
		out[at + b] = o;
	}
};
// (Each hand's bones as last posed: see poseFingers.)
const FINGERS_POSED: Posed[][] = [0, 1].map(() =>
	Array.from({ length: RIGHT }, () => ({
		fr: {
			h: { f: 0, s: 0, u: 0 },
			a: { f: 0, s: 0, u: 0 },
			f: { f: 0, s: 0, u: 0 },
			s: { f: 0, s: 0, u: 0 },
		},
		ax: 1,
		rad: 1,
	})),
);

// Each of his fingers' bones at rest, in his frame (heights): his hand's at
// rest (`hand`) carrying the right hand's, mirrored for his left.
export const fingersAtRest = (hand: F3, left: boolean): F3[] => {
	const mz = left ? -1 : 1;
	const toward = (x: number, y: number, z: number): V3 => ({
		f: hand.a.f * x + hand.f.f * y + hand.s.f * z * mz,
		s: hand.a.s * x + hand.f.s * y + hand.s.s * z * mz,
		u: hand.a.u * x + hand.f.u * y + hand.s.u * z * mz,
	});
	return REST_H.map((h, b) => {
		const m = REST_M[b]!;
		const p = toward(h[0]!, h[1]!, h[2]!);
		const a = toward(m[0]!, m[3]!, m[6]!);
		const f = toward(m[1]!, m[4]!, m[7]!);
		return {
			h: { f: hand.h.f + p.f, s: hand.h.s + p.s, u: hand.h.u + p.u },
			a,
			f,
			s: {
				f: a.s * f.u - a.u * f.s,
				s: a.u * f.f - a.f * f.u,
				u: a.f * f.s - a.s * f.f,
			},
		};
	});
};
