import { SKIN } from "./bodyShape.ts";
import { type Neck, neckOf, newNeck } from "./neck.ts";
import type { Body, Limb, Skeleton, V3 } from "./poses.ts";

// A MAN IS SOLID TO HIMSELF. His arms go wherever a pose, a film's move, a
// blend of two of them or another man's shove takes them - and none of those
// knows how big his head is, or how thick he is through the chest: a running
// man's hands came up through his cheeks, a hand on his hip went into it to
// the wrist, a man stood at ease had both hands in his shorts (an hour of
// staged games, 12-23: a hand in his own head 3 seconds of every minute on
// the screen, over all ten men; in his own hips and thighs, 100).
//
// So, last of all that is done to an arm (see handsOff.ts: eased through the
// steps round a frame, a man on the floor of a game, and then as he is drawn,
// his head turned as it is - every man there is, see sculpt.ts build): whatever
// of it is inside him comes out of him, by the nearest way out there is on that
// arm's side of him, each bone its own length, his shoulder where it is, his
// wrist and his elbow each taking its share. Nothing about which move it is,
// and nothing kept from a frame to the next: the same pose, the same arm; a
// pose that changes a little, an arm that does.
//
// HIS SHAPE is his body's as it is made and drawn, measured off it (feet, on a
// man of 7.06 - the mesh he was made at; his own build scales it).

// His head: how far out from its middle his skin is, every way - his nose and
// chin out in front, the back of his skull, narrow across - shares of his
// head's radius, by how much that way goes forward (f) and up (a) his skull:
// terms f^i a^j (his two sides the same). (615 points of the average head as
// sculpted: .034 of its radius off, root mean square - a fifth of an inch.)
const HEAD_AT = { f: 0.02, a: -0.25 } as const;
const HEAD_OUT = [
	[0.602, -0.001, 0.253, 0.063, -0.016],
	[-0.038, 0.086, 0.186, -0.376],
	[0.152, 0.027, 0.486],
	[0.032, -0.231],
	[0.03],
] as const;
// (His hair, over that: feet.)
const HAIR = 0.02;
export const headOut = (f: number, a: number): number => {
	let sum = 0;
	let fi = 1;
	for (const row of HEAD_OUT) {
		let aj = fi;
		for (const c of row) {
			sum += c * aj;
			aj *= a;
		}
		fi *= f;
	}
	return sum;
};

// The rest of him: round a line up his trunk, down each thigh, down each
// shin, so far out to its sides, in front and behind at each place along it
// (shares of the way from one end of it to the other).
type Round = readonly (readonly [
	at: number,
	side: number,
	front: number,
	back: number,
])[];
const TRUNK: Round = [
	[-0.12, 0.56, 0.44, 0.38],
	[0, 0.72, 0.47, 0.41],
	[0.3, 0.655, 0.45, 0.42],
	[0.6, 0.775, 0.5, 0.51],
	[0.85, 0.755, 0.46, 0.51],
	[1, 0.77, 0.41, 0.4],
	[1.085, 0.7, 0.32, 0.32],
	[1.17, 0.5, 0.27, 0.29],
	[1.23, 0.34, 0.25, 0.29],
];
// (His shorts with it, down to their hem: loose, they give that much to a
// hand laid on them.)
const THIGH: Round = [
	[0, 0.34, 0.42, 0.38],
	[0.5, 0.36, 0.45, 0.36],
	[0.86, 0.36, 0.44, 0.36],
	[1, 0.21, 0.27, 0.22],
];
const SHIN: Round = [
	[0, 0.2, 0.24, 0.2],
	[0.4, 0.2, 0.16, 0.24],
	[1, 0.12, 0.12, 0.14],
];
// (Past either end of it: a round end this far out.)
const ENDS = { trunk: 0.12, thigh: 0.24, shin: 0.14 } as const;
const MADE_AT = 7.062;

// HIS ARM, place by place: how far along it - to 1 his upper arm, to 2 his
// forearm, to 3 his hand - and how far off him the middle of it stays there:
// his head, his trunk (flesh on flesh, it gives), his legs.
const ALONG: readonly (readonly [
	at: number,
	head: number,
	trunk: number,
	leg: number,
])[] = [
	[0.75, 0.16, 0.03, 0.12],
	[1, 0.15, 0.06, 0.13],
	[1.3, 0.16, 0.09, 0.14],
	[1.65, 0.14, 0.09, 0.12],
	[2, 0.1, 0.1, 0.1],
	[2.35, 0.11, 0.12, 0.13],
	[2.7, 0.13, 0.13, 0.17],
	[3, 0.1, 0.1, 0.14],
];
// (Coming up to him, it slows onto him over this much each side of touching.)
const SOFT = 0.04;
// (Deep in him, there is no nearest way out: that arm's own side of him, and
// the front of him, this much of it.)
const OWN_SIDE = 1.1;
const FRONT = 0.35;
// (An arm on its way by: that arm's side by this much of it.)
const BY_SIDE = 4;
const GOES = 4;
// (No more of it to do than this: feet.)
const DONE = 3e-3;
// (An arm folds to within this of flat: its forearm on its upper arm.)
const FOLD = 0.12;

// HIM, SOLID, AS HE IS POSED: worked out into one kept for it (newSolid), no
// garbage left behind - every man, every frame.
type Rod = {
	// Where it starts, the way it goes (one long), how long.
	of: number;
	os: number;
	ou: number;
	af: number;
	as: number;
	au: number;
	L: number;
	// His left across it, at its start and at its end.
	s0f: number;
	s0s: number;
	s0u: number;
	s1f: number;
	s1s: number;
	s1u: number;
	round: Float64Array;
	// (His own build against that shape's: to the sides, in front and behind.)
	kw: number;
	kd: number;
	end: number;
	// (Its middle, and all of it in this far of that.)
	mf: number;
	ms: number;
	mu: number;
	far: number;
	// (The most of that shape to his sides, and in front or behind: how far off
	// its line any of it is, at the most.)
	wide: number;
	deep: number;
	most: number;
	leg: boolean;
};
export type Solid = {
	b: Body;
	sk: Skeleton;
	look: number;
	bow: number;
	k: number;
	// (His head only if something is up by it: `headed`.) The middle of it, the
	// way he faces, his left, up his skull, and its radius.
	headed: boolean;
	h: V3;
	neck: Neck;
	hr: number;
	rods: readonly Rod[];
};

const v = (f: number, s: number, u: number): V3 => ({ f, s, u });
const flat = (round: Round) => Float64Array.from(round.flat());
const TRUNK_ROUND = flat(TRUNK);
const THIGH_ROUND = flat(THIGH);
const SHIN_ROUND = flat(SHIN);
const newRod = (round: Float64Array, leg: boolean): Rod => ({
	of: 0,
	os: 0,
	ou: 0,
	af: 0,
	as: 0,
	au: 0,
	L: 0,
	s0f: 0,
	s0s: 0,
	s0u: 0,
	s1f: 0,
	s1s: 0,
	s1u: 0,
	round,
	kw: 1,
	kd: 1,
	end: 0,
	mf: 0,
	ms: 0,
	mu: 0,
	far: 0,
	wide: round.reduce((x, y, i) => (i % 4 === 1 ? Math.max(x, y) : x), 0),
	deep: round.reduce((x, y, i) => (i % 4 > 1 ? Math.max(x, y) : x), 0),
	most: 0,
	leg,
});
export const newSolid = (): Solid => ({
	b: undefined as unknown as Body,
	sk: undefined as unknown as Skeleton,
	look: 0,
	bow: 0,
	k: 1,
	headed: false,
	h: v(0, 0, 0),
	neck: newNeck(),
	hr: 0,
	rods: [
		newRod(TRUNK_ROUND, false),
		newRod(THIGH_ROUND, true),
		newRod(SHIN_ROUND, true),
		newRod(THIGH_ROUND, true),
		newRod(SHIN_ROUND, true),
	],
});
const rodInto = (
	r: Rod,
	o: V3,
	to: V3,
	// (To his left, there and at the end of it: any length.)
	s0f: number,
	s0s: number,
	s0u: number,
	s1f: number,
	s1s: number,
	s1u: number,
	kw: number,
	kd: number,
	end: number,
) => {
	const f = to.f - o.f;
	const s = to.s - o.s;
	const u = to.u - o.u;
	const L = Math.sqrt(f * f + s * s + u * u) || 1e-6;
	const af = f / L;
	const as = s / L;
	const au = u / L;
	r.of = o.f;
	r.os = o.s;
	r.ou = o.u;
	r.af = af;
	r.as = as;
	r.au = au;
	r.L = L;
	// (Each with none of the way it goes in it, one long.)
	const k0 = s0f * af + s0s * as + s0u * au;
	s0f -= af * k0;
	s0s -= as * k0;
	s0u -= au * k0;
	const n0 = Math.sqrt(s0f * s0f + s0s * s0s + s0u * s0u) || 1e-6;
	r.s0f = s0f / n0;
	r.s0s = s0s / n0;
	r.s0u = s0u / n0;
	const k1 = s1f * af + s1s * as + s1u * au;
	s1f -= af * k1;
	s1s -= as * k1;
	s1u -= au * k1;
	const n1 = Math.sqrt(s1f * s1f + s1s * s1s + s1u * s1u) || 1e-6;
	r.s1f = s1f / n1;
	r.s1s = s1s / n1;
	r.s1u = s1u / n1;
	r.kw = kw;
	r.kd = kd;
	r.end = end;
	r.mf = o.f + f / 2;
	r.ms = o.s + s / 2;
	r.mu = o.u + u / 2;
	r.far = L * 0.78 + Math.max(kw, kd) * 0.8;
	r.most = Math.max(r.wide * kw, r.deep * kd);
};

// `look`, `bow`: his head turned on his shoulders, bowed (see neck.ts neckOf).
export const solidInto = (
	S: Solid,
	b: Body,
	sk: Skeleton,
	look: number,
	bow: number,
): Solid => {
	S.b = b;
	S.sk = sk;
	S.look = look;
	S.bow = bow;
	S.headed = false;
	S.hr = b.headR;
	const k = b.H / MADE_AT;
	S.k = k;
	const wide = (b.shoulderW * 0.6 + b.depth * 0.42) / 0.726;
	const deep = b.depth / 0.724;
	const leg = b.thighR / 0.327;
	const { rods } = S;
	const { legR, legL, armR, armL } = sk;
	const hf = legL.root.f - legR.root.f;
	const hs = legL.root.s - legR.root.s;
	const hu = legL.root.u - legR.root.u;
	rodInto(
		rods[0]!,
		sk.pelvis,
		sk.chest,
		hf,
		hs,
		hu,
		armL.root.f - armR.root.f,
		armL.root.s - armR.root.s,
		armL.root.u - armR.root.u,
		wide,
		deep,
		ENDS.trunk * k,
	);
	for (let i = 0; i < 2; i++) {
		const l = i ? legL : legR;
		const at = 1 + i * 2;
		const { root, mid, end } = l;
		const thigh = ENDS.thigh * k;
		rodInto(rods[at]!, root, mid, hf, hs, hu, hf, hs, hu, leg, leg, thigh);
		rodInto(
			rods[at + 1]!,
			mid,
			end,
			hf,
			hs,
			hu,
			hf,
			hs,
			hu,
			k,
			k,
			ENDS.shin * k,
		);
	}
	return S;
};
const withHead = (S: Solid) => {
	const { b, neck, h } = S;
	neckOf(S.sk, b.H, b.headR, S.look, S.bow, neck);
	const { f, a } = neck.skull;
	const m = neck.middle;
	const x = HEAD_AT.f * b.headR;
	const y = HEAD_AT.a * b.headR;
	h.f = m.f + f.f * x + a.f * y;
	h.s = m.s + f.s * x + a.s * y;
	h.u = m.u + f.u * x + a.u * y;
	S.headed = true;
};

// So far off him (feet: less than none, in him) is kept at that: nothing in
// him, what is well off him where it is, and eased from the one to the other.
const kept = (gap: number, soft: number) =>
	gap >= soft
		? gap
		: gap <= -soft
			? 0
			: ((gap + soft) * (gap + soft)) / (4 * soft);

// How far a place at (f, s, u) goes to be `off` him: into OUT; false, it is
// off him already. `side`: to his left (more than none) or his right as well,
// `front`: out in front of him, the deeper in him it is the more.
const OUT = { f: 0, s: 0, u: 0 };
const outOfHead = (
	S: Solid,
	f: number,
	s: number,
	u: number,
	off: number,
	side: number,
	front: number,
	soft: number,
): boolean => {
	const df = f - S.h.f;
	const ds = s - S.h.s;
	const du = u - S.h.u;
	const far = S.hr * 1.15 + off + soft;
	const d2 = df * df + ds * ds + du * du;
	if (d2 >= far * far) {
		return false;
	}
	const { f: hf, s: hs, a: ha } = S.neck.skull;
	const d = Math.sqrt(d2) || 1e-6;
	let x = df * hf.f + ds * hf.s + du * hf.u;
	let y = df * hs.f + ds * hs.s + du * hs.u;
	let z = df * ha.f + ds * ha.s + du * ha.u;
	const R = headOut(x / d, z / d) * S.hr + HAIR + off;
	if (d >= R + soft) {
		return false;
	}
	const deep = Math.max(0, 1 - d / R);
	// (That arm's side of his body, however far round he looks.)
	x += (side * hf.s + front) * deep * R;
	y += side * hs.s * deep * R;
	const n = Math.sqrt(x * x + y * y + z * z) || 1e-6;
	x /= n;
	y /= n;
	z /= n;
	const to = headOut(x, z) * S.hr + HAIR + off + kept(d - R, soft);
	OUT.f = S.h.f + (hf.f * x + hs.f * y + ha.f * z) * to - f;
	OUT.s = S.h.s + (hf.s * x + hs.s * y + ha.s * z) * to - s;
	OUT.u = S.h.u + (hf.u * x + hs.u * y + ha.u * z) * to - u;
	return true;
};
const outOfRod = (
	r: Rod,
	f: number,
	s: number,
	u: number,
	off: number,
	side: number,
	front: number,
	soft: number,
): boolean => {
	// (Nowhere near it.)
	const nf = f - r.mf;
	const ns = s - r.ms;
	const nu = u - r.mu;
	const far = r.far + off + soft;
	if (nf * nf + ns * ns + nu * nu >= far * far) {
		return false;
	}
	const df = f - r.of;
	const ds = s - r.os;
	const du = u - r.ou;
	const along = df * r.af + ds * r.as + du * r.au;
	const by = r.most + off + soft;
	if (df * df + ds * ds + du * du - along * along >= by * by) {
		return false;
	}
	const { round } = r;
	const last = round.length - 4;
	const t = Math.max(round[0]!, Math.min(round[last]!, along / r.L));
	let i = 4;
	while (i < last && t > round[i]!) {
		i += 4;
	}
	const w = (t - round[i - 4]!) / (round[i]! - round[i - 4]!);
	// Off its line there: past the end of it, to his left, in front.
	const past = along - t * r.L;
	const turn = Math.max(0, Math.min(1, t));
	let sf = r.s0f + (r.s1f - r.s0f) * turn;
	let ss = r.s0s + (r.s1s - r.s0s) * turn;
	let su = r.s0u + (r.s1u - r.s0u) * turn;
	const sn = Math.sqrt(sf * sf + ss * ss + su * su) || 1e-6;
	sf /= sn;
	ss /= sn;
	su /= sn;
	// (In front of him is the other way round from a line going down his leg than
	// from one going up his trunk.)
	const way = r.leg ? -1 : 1;
	const ff = (ss * r.au - su * r.as) * way;
	const fs = (su * r.af - sf * r.au) * way;
	const fu = (sf * r.as - ss * r.af) * way;
	const left = df * sf + ds * ss + du * su;
	const ahead = df * ff + ds * fs + du * fu;
	const wide = (round[i - 3]! * (1 - w) + round[i + 1]! * w) * r.kw + off;
	const long =
		(ahead > 0
			? round[i - 2]! * (1 - w) + round[i + 2]! * w
			: round[i - 1]! * (1 - w) + round[i + 3]! * w) *
			r.kd +
		off;
	const end = r.end + off;
	const x0 = left / wide;
	const y0 = ahead / long;
	const z0 = past / end;
	const g2 = x0 * x0 + y0 * y0 + z0 * z0;
	const d = Math.sqrt(left * left + ahead * ahead + past * past);
	const g = Math.sqrt(g2);
	// (How far out his skin is, that way.)
	const R = g > 1e-6 ? d / g : wide;
	if (d >= R + soft) {
		return false;
	}
	// (Straight on out from where it is - not round to it from the middle - the
	// way it is off his line, and to that arm's side.)
	const deep = Math.max(0, 1 - g);
	const ahead0 = (round[i - 2]! * (1 - w) + round[i + 2]! * w) * r.kd + off;
	let x = left + side * deep * wide;
	let y = ahead + front * deep * ahead0;
	const n = Math.sqrt(x * x + y * y + past * past) || 1e-6;
	x /= n;
	y /= n;
	const z = past / n;
	const deepIn = kept(d - R, soft);
	let go = deepIn - (d - R);
	if (g < 1) {
		const out =
			y > 0
				? ahead0
				: (round[i - 1]! * (1 - w) + round[i + 3]! * w) * r.kd + off;
		const x1 = x / wide;
		const y1 = y / out;
		const z1 = z / end;
		const y2 = ahead / out;
		const p = x1 * x1 + y1 * y1 + z1 * z1;
		const q = x0 * x1 + y2 * y1 + z0 * z1;
		const c = x0 * x0 + y2 * y2 + z0 * z0 - 1;
		go = Math.max(0, (Math.sqrt(Math.max(0, q * q - p * c)) - q) / p) + deepIn;
	}
	const gx = x * go;
	const gy = y * go;
	const gz = z * go;
	OUT.f = sf * gx + ff * gy + r.af * gz;
	OUT.s = ss * gx + fs * gy + r.as * gz;
	OUT.u = su * gx + fu * gy + r.au * gz;
	return true;
};

// HIS ARM, OUT OF HIM: where its elbow and its wrist go, into CLEARED (his
// hand goes with his wrist, turned as it was) - false, it is out of him
// already. `free`: how far his hand is let be moved (0, it is on something:
// his elbow alone goes round it). `room`: kept that much further off him
// (feet), and `by` (to 1) out to that arm's side more than by the nearest
// way, as an arm on its way by is: wherever it is as it goes by him, that is
// out of him. `head`: out of his head alone.
export const CLEARED = { mf: 0, ms: 0, mu: 0, ef: 0, es: 0, eu: 0 };
const PLACES = ALONG.length;
const AT = Float64Array.from(ALONG, ([k]) => k);
const OFF_HEAD = Float64Array.from(ALONG, ([, x]) => x);
const OFF_TRUNK = Float64Array.from(ALONG, ([, , x]) => x);
const OFF_LEG = Float64Array.from(ALONG, ([, , , x]) => x);
// (How much of a move there his elbow and his wrist each carry, how much of
// his hand it is out along.)
const ELBOW = AT.map((k) => (k < 1 ? k : k < 2 ? 2 - k : 0));
const WRIST = AT.map((k) => (k <= 1 ? 0 : k < 2 ? k - 1 : 1));
const HAND = AT.map((k) => (k > 2 ? k - 2 : 0));
// (Nothing of his arm this near the middle of his head, feet: it is nowhere
// near it.)
const BY_HEAD = 1.2;
export const clearsHim = (
	S: Solid,
	arm: Limb,
	side: 1 | -1,
	free = 1,
	room = 0,
	by = 0,
	head = false,
): boolean => {
	const { root, mid, end } = arm;
	const tip = arm.tip ?? end;
	const rf = root.f;
	const rs = root.s;
	const ru = root.u;
	let mf = mid.f;
	let ms = mid.s;
	let mu = mid.u;
	let ef = end.f;
	let es = end.s;
	let eu = end.u;
	// (His hand off his wrist.)
	const hf = tip.f - ef;
	const hs = tip.s - es;
	const hu = tip.u - eu;
	const { rods, k: scale } = S;
	const soft = SOFT * scale;
	// What of him is by it at all: all of it from his elbow on in so far of the
	// middle of his forearm.
	const cf = (mf + ef) / 2;
	const cs = (ms + es) / 2;
	const cu = (mu + eu) / 2;
	const half = Math.sqrt((mf - ef) ** 2 + (ms - es) ** 2 + (mu - eu) ** 2) / 2;
	const reach = half + Math.sqrt(hf * hf + hs * hs + hu * hu) + 0.35 + room;
	let near = 0;
	for (let i = head ? 5 : 0; i < 5; i++) {
		const r = rods[i]!;
		const far = r.far + reach;
		const d2 = (cf - r.mf) ** 2 + (cs - r.ms) ** 2 + (cu - r.mu) ** 2;
		if (d2 < far * far) {
			near |= 1 << i;
		}
	}
	const at = S.sk.head;
	const toHead = BY_HEAD * scale;
	const hd = toHead * toHead;
	const up =
		(mf - at.f) ** 2 + (ms - at.s) ** 2 + (mu - at.u) ** 2 < hd ||
		(ef - at.f) ** 2 + (es - at.s) ** 2 + (eu - at.u) ** 2 < hd ||
		(tip.f - at.f) ** 2 + (tip.s - at.s) ** 2 + (tip.u - at.u) ** 2 < hd;
	if (near === 0 && !up) {
		return false;
	}
	if (up && !S.headed) {
		withHead(S);
	}
	let A = 0;
	let B = 0;
	let moved = false;
	const headSide = side * OWN_SIDE;
	const toSide = side * (OWN_SIDE + (BY_SIDE - OWN_SIDE) * by);
	const toFront = FRONT * (1 - by);
	for (let go = 0; go < GOES; go++) {
		let most = 0;
		for (let i = 0; i < PLACES; i++) {
			const wm = ELBOW[i]!;
			const we = WRIST[i]!;
			const wh = HAND[i]!;
			const wr = AT[i]! < 1 ? 1 - AT[i]! : 0;
			const share = wm * wm + we * we * free;
			if (share < 1e-6) {
				continue;
			}
			const f = rf * wr + mf * wm + ef * we + hf * wh;
			const s = rs * wr + ms * wm + es * we + hs * wh;
			const u = ru * wr + mu * wm + eu * we + hu * wh;
			let gf = 0;
			let gs = 0;
			let gu = 0;
			if (
				up &&
				outOfHead(S, f, s, u, OFF_HEAD[i]! * scale, headSide, FRONT, soft)
			) {
				gf = OUT.f;
				gs = OUT.s;
				gu = OUT.u;
			}
			for (let j = 0; j < 5; j++) {
				if (!(near & (1 << j))) {
					continue;
				}
				const r = rods[j]!;
				const off = (r.leg ? OFF_LEG[i]! : OFF_TRUNK[i]!) * scale + room;
				// (Nowhere near it, as most are: seen here already. Every number handed on is
				// put away in the memory first.)
				const nf = f + gf - r.mf;
				const ns = s + gs - r.ms;
				const nu = u + gu - r.mu;
				const far = r.far + off + soft;
				if (nf * nf + ns * ns + nu * nu >= far * far) {
					continue;
				}
				const df = f + gf - r.of;
				const ds = s + gs - r.os;
				const du = u + gu - r.ou;
				const along = df * r.af + ds * r.as + du * r.au;
				const line = r.most + off + soft;
				if (df * df + ds * ds + du * du - along * along >= line * line) {
					continue;
				}
				if (outOfRod(r, f + gf, s + gs, u + gu, off, toSide, toFront, soft)) {
					gf += OUT.f;
					gs += OUT.s;
					gu += OUT.u;
				}
			}
			if (gf === 0 && gs === 0 && gu === 0) {
				continue;
			}
			most = Math.max(most, Math.abs(gf), Math.abs(gs), Math.abs(gu));
			const pm = wm / share;
			const pe = (we * free) / share;
			mf += gf * pm;
			ms += gs * pm;
			mu += gu * pm;
			ef += gf * pe;
			es += gs * pe;
			eu += gu * pe;
		}
		if (most < DONE) {
			break;
		}
		if (!moved) {
			moved = true;
			A = Math.sqrt((mid.f - rf) ** 2 + (mid.s - rs) ** 2 + (mid.u - ru) ** 2);
			B = half * 2;
		}
		// Each bone its own length again: his hand no further from his shoulder
		// than his arm reaches nor nearer than it folds, his elbow between them
		// on the side it is.
		let wf = ef - rf;
		let ws = es - rs;
		let wu = eu - ru;
		const d0 = Math.sqrt(wf * wf + ws * ws + wu * wu) || 1e-6;
		wf /= d0;
		ws /= d0;
		wu /= d0;
		const least = Math.abs(A - B) + FOLD * Math.min(A, B);
		const d = Math.max(least, Math.min((A + B) * 0.9995, d0));
		if (free > 0) {
			ef = rf + wf * d;
			es = rs + ws * d;
			eu = ru + wu * d;
		}
		const x = (d * d + A * A - B * B) / (2 * d);
		const h = Math.sqrt(Math.max(0, A * A - x * x));
		const kx = (mf - rf) * wf + (ms - rs) * ws + (mu - ru) * wu;
		const of = mf - rf - wf * kx;
		const os = ms - rs - ws * kx;
		const ou = mu - ru - wu * kx;
		const o = Math.sqrt(of * of + os * os + ou * ou) || 1e-6;
		mf = rf + wf * x + (of / o) * h;
		ms = rs + ws * x + (os / o) * h;
		mu = ru + wu * x + (ou / o) * h;
	}
	if (moved) {
		CLEARED.mf = mf;
		CLEARED.ms = ms;
		CLEARED.mu = mu;
		CLEARED.ef = ef;
		CLEARED.es = es;
		CLEARED.eu = eu;
	}
	return moved;
};
// HIS OWN SKIN, FOR HIS FINGERS (see handRig.ts poseFingers): what of him is
// this near (feet) a place - the middle of his palm: a bit for each part of him;
// none, nothing.
export const partsBy = (S: Solid, { f, s, u }: V3, near: number): number => {
	let by = 0;
	for (let i = 0; i < 5; i++) {
		if (outOfRod(S.rods[i]!, f, s, u, near, 0, 0, 0)) {
			by |= 1 << i;
		}
	}
	const { head } = S.sk;
	const x = f - head.f;
	const y = s - head.s;
	const z = u - head.u;
	const far = S.hr * 1.4 + near;
	if (x * x + y * y + z * z < far * far) {
		if (!S.headed) {
			withHead(S);
		}
		if (outOfHead(S, f, s, u, near, 0, 0, 0)) {
			by |= 1 << 5;
		}
	}
	return by;
};
// And the nearest of those parts to a point: into SKIN (see bodyShape.ts) -
// false, none of him this near it (feet). `side`: whose arm it is.
export const skinOfHim = (
	S: Solid,
	by: number,
	f: number,
	s: number,
	u: number,
	near: number,
	side: 1 | -1,
): boolean => {
	let least = Infinity;
	for (let i = 0; i < 6; i++) {
		if (
			!(by & (1 << i)) ||
			!(i < 5
				? outOfRod(S.rods[i]!, f, s, u, near, side * OWN_SIDE, FRONT, 0)
				: outOfHead(S, f, s, u, near, side * OWN_SIDE, FRONT, 0))
		) {
			continue;
		}
		const d = Math.sqrt(OUT.f * OUT.f + OUT.s * OUT.s + OUT.u * OUT.u) || 1e-9;
		const gap = near - d;
		if (gap < least) {
			least = gap;
			SKIN.nf = OUT.f / d;
			SKIN.ns = OUT.s / d;
			SKIN.nu = OUT.u / d;
			SKIN.f = f - SKIN.nf * gap;
			SKIN.s = s - SKIN.ns * gap;
			SKIN.u = u - SKIN.nu * gap;
		}
	}
	return least < Infinity;
};

// That arm so (itself, if it is out of him already).
export const armClear = (
	S: Solid,
	arm: Limb,
	side: 1 | -1,
	free = 1,
	room = 0,
	by = 0,
): Limb => {
	if (!clearsHim(S, arm, side, free, room, by)) {
		return arm;
	}
	const c = CLEARED;
	const { end, tip } = arm;
	return {
		...arm,
		mid: v(c.mf, c.ms, c.mu),
		end: v(c.ef, c.es, c.eu),
		...(tip
			? {
					tip: v(
						c.ef + tip.f - end.f,
						c.es + tip.s - end.s,
						c.eu + tip.u - end.u,
					),
				}
			: {}),
	};
};

// THE BALL HE HAS, AND HIS HANDS ON IT, OUT OF HIM: how far they all go (the
// one way, the ball in his hands as it was): his head, his trunk, and the ball
// out of his legs - his hands on it go with it. `arms`: those on it, and how
// much each is. (A ball gives him this much, feet - his shorts more, a ball let
// rest on his legs - and goes out in front of him sooner than to a side.)
const BALL_OFF = 0.36;
const BALL_LEG = 0.32;
const BALL_FRONT = 1.2;
const HELD: readonly number[] = [4, 5, 6, 7];
export const heldClear = (
	S: Solid,
	ball: V3,
	arms: readonly (readonly [arm: Limb, side: 1 | -1, on: number])[],
): V3 | undefined => {
	const soft = SOFT * S.k;
	const by = v(0, 0, 0);
	const out = (
		p: V3,
		offHead: number,
		offTrunk: number,
		// (Under none: not kept off them.)
		offLeg: number,
		side: number,
		front: number,
		on: number,
	): number => {
		let most = 0;
		if (
			outOfHead(
				S,
				p.f + by.f,
				p.s + by.s,
				p.u + by.u,
				offHead,
				side,
				front,
				soft,
			)
		) {
			by.f += OUT.f * on;
			by.s += OUT.s * on;
			by.u += OUT.u * on;
			most = Math.max(Math.abs(OUT.f), Math.abs(OUT.s), Math.abs(OUT.u));
		}
		for (let i = 0; i < (offLeg < 0 ? 1 : 5); i++) {
			if (
				outOfRod(
					S.rods[i]!,
					p.f + by.f,
					p.s + by.s,
					p.u + by.u,
					i === 0 ? offTrunk : offLeg,
					side,
					front,
					soft,
				)
			) {
				by.f += OUT.f * on;
				by.s += OUT.s * on;
				by.u += OUT.u * on;
				most = Math.max(
					most,
					Math.abs(OUT.f),
					Math.abs(OUT.s),
					Math.abs(OUT.u),
				);
			}
		}
		return most * on;
	};
	if (!S.headed) {
		withHead(S);
	}
	let moved = false;
	for (let go = 0; go < GOES; go++) {
		let most = out(ball, BALL_OFF, BALL_OFF, BALL_LEG, 0, BALL_FRONT, 1);
		for (const [arm, side, on] of arms) {
			const tip = arm.tip ?? arm.end;
			for (const i of HELD) {
				const [k, offHead, offTrunk] = ALONG[i]!;
				const w = k - 2;
				const p = v(
					arm.end.f + (tip.f - arm.end.f) * w,
					arm.end.s + (tip.s - arm.end.s) * w,
					arm.end.u + (tip.u - arm.end.u) * w,
				);
				most = Math.max(
					most,
					out(
						p,
						offHead * S.k,
						offTrunk * S.k,
						-1,
						side * OWN_SIDE,
						BALL_FRONT,
						on,
					),
				);
			}
		}
		if (most < DONE) {
			break;
		}
		moved = true;
	}
	return moved ? by : undefined;
};
