import type { Skeleton, V3 } from "./poses.ts";
import { newTrunk, trunkOf, type Trunk } from "./trunk.ts";

// HIS NECK, AS A MAN'S IS. His skeleton says where his head is over his
// shoulders (see poses.ts trunkOf); his skull and the seven bones under it are
// worked out here, once, for all that is drawn of them - his head (gpu/
// heads3d.ts), his neck's skin (meshBody.ts poseBones), a head drawn flat
// (figure.ts headOf).
//
// As it is in people:
// - The skull rocks on the top bone of the neck, on two knobs under it (the
//   occipital condyles): 8 mm behind his ear holes and 20 under them, not at
//   the middle of his head. Nodding, his face goes forward and down round
//   those, and the back of his head up.
// - Most of a head's turn is the top two bones' (C1 on C2): 39 of the 77
//   degrees each way, the rest shared out down the neck to his shoulders
//   (Iai et al. 1993, Bogduk & Mercer 2000). So the skin low on his neck
//   hardly goes round with his head, and that under his jaw all but does.
// - A neck goes so far and no further: chin to his chest some 50 degrees, back
//   some 60, round some 80, over to a shoulder some 45 (young men's norms).

// (All at rest, in heights, in his neck's own frame - from where it comes out
// of his shoulders toward the middle of his head: along it, forward.)
// Where it starts to bend, the first bone under it; where his skull sits.
export const NECK_FOOT = { up: 0.02, fwd: -0.0055 } as const;
export const SKULL_ON = { up: 0.1124, fwd: -0.0055 } as const;
// How far along it, of the way between the two, each of its two pieces is
// taken from; how much of his head's turn it has; how much it goes the way his
// neck leaves his shoulders, straight on up to his skull, and the way it goes
// into that.
export const NECK_PIECES = {
	neck1: { at: 0.163, turn: 0.1, ways: [0.6, 0.4, 0] },
	neck2: { at: 0.423, turn: 0.45, ways: [0, 0.7, 0.3] },
} as const;
// The middle of his head over where it sits, and in front of it, standing
// straight (its radii).
const MIDDLE = { up: 0.218, fwd: 0.087 } as const;
// His neck leans that much at rest (as the body was made: see
// bodyMesh.meta.ts).
const LEANS = { c: 0.9977, s: 0.0673 } as const;

// How much of the way to level his head is held whatever his neck does (his
// eyes on the play, not on the floor as he leans into it): as NBA men hold
// theirs, off a game's film - his face goes down some 3 to 5 degrees for
// every 10 his trunk goes over. Not a man lying down: past so far over
// (degrees, from one to the other) his head lies as he does.
const HEAD_LEVEL = 0.7;
const LYING = [55, 85] as const;
// How far it is tipped down, bowed right over (degrees - see figure.ts bowOf).
const HEAD_BOW = 42;
// As far as a head goes on a man's shoulders (degrees): his chin down, his
// head back, over to either side, round.
export const NECK_MOST = { down: 52, back: 62, over: 42, round: 78 } as const;
// (Slower and slower to it over the last of it, never stopped short.)
const EASES = 0.75;

// (From his shoulders to the middle of his head, at rest, in heights; his
// head's radius, as his body was made for.)
const REST_LONG = 0.12829;
const HEAD_MADE = 0.072;
// HOW THICK HIS NECK IS, of as he was made: 17 inches round on a man of 6'6"
// (a pro's own is 16 or so, under a head that is not a quarter bigger than
// life), where he was made with close to 20. Half way down into his shoulders,
// it is half way to theirs.
const NECK_ROUND = 0.863;

const RAD = Math.PI / 180;
// (No further than `most`, eased up to it.)
const within = (x: number, most: number) => {
	const from = most * EASES;
	const a = Math.abs(x);
	return a <= from
		? x
		: Math.sign(x) *
				(from + (most - from) * Math.tanh((a - from) / (most - from)));
};
const smooth = (x: number) => {
	const c = Math.min(1, Math.max(0, x));
	return c * c * (3 - 2 * c);
};
const newV = (): V3 => ({ f: 0, s: 0, u: 0 });
const set = (o: V3, f: number, s: number, u: number): V3 => {
	o.f = f;
	o.s = s;
	o.u = u;
	return o;
};
const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
// (The unit of (f, s, u) into `o`: or `or`, if it has none.)
const unitInto = (o: V3, f: number, s: number, u: number, or: V3): V3 => {
	const l = Math.sqrt(f * f + s * s + u * u);
	return l > 1e-9 ? set(o, f / l, s / l, u / l) : set(o, or.f, or.s, or.u);
};
// (`v` with none of `a` left in it, one long.)
const squareInto = (o: V3, v: V3, a: V3, or: V3): V3 => {
	const k = dot(v, a);
	return unitInto(o, v.f - a.f * k, v.s - a.s * k, v.u - a.u * k, or);
};
const crossInto = (o: V3, a: V3, b: V3): V3 =>
	set(o, a.s * b.u - a.u * b.s, a.u * b.f - a.f * b.u, a.f * b.s - a.s * b.f);

// A piece of him as posed: along it, forward, his left.
export type Axes = { a: V3; f: V3; s: V3 };
// (So far along it and forward of it from `from`, into `o`.)
const offInto = (o: V3, from: V3, x: Axes, up: number, fwd: number): V3 =>
	set(
		o,
		from.f + x.a.f * up + x.f.f * fwd,
		from.s + x.a.s * up + x.f.s * fwd,
		from.u + x.a.u * up + x.f.u * fwd,
	);
const newAxes = (): Axes => ({ a: newV(), f: newV(), s: newV() });
// HIS NECK AND HIS SKULL AS THEY ARE, in his own frame (feet).
export type Neck = {
	// His ribs' (see trunk.ts), his neck's line off his shoulders (as his skeleton has it).
	chest: Axes;
	line: Axes;
	// Its foot, and where his skull sits on it.
	foot: V3;
	top: V3;
	// How his skull lies, upright its own way up; the middle of his head.
	skull: Axes;
	middle: V3;
};
export const newNeck = (): Neck => ({
	chest: newAxes(),
	line: newAxes(),
	foot: newV(),
	top: newV(),
	skull: newAxes(),
	middle: newV(),
});
const UP: V3 = { f: 0, s: 0, u: 1 };
const FORWARD: V3 = { f: 1, s: 0, u: 0 };
const LEFT: V3 = { f: 0, s: 1, u: 0 };
const tmp = newV();
const TRUNK = newTrunk();

// Into `out`: his skeleton `sk`, his height, his head's radius (feet); his
// head turned `look` on his shoulders (degrees, his right +); `bow`: bowed (to
// 1) or tipped back (to -1).
export const neckOf = (
	sk: Skeleton,
	H: number,
	headR: number,
	look: number,
	bow: number,
	out: Neck = newNeck(),
	// (His back, if it is worked out already: see trunk.ts.)
	trunk: Trunk = trunkOf(sk, H, TRUNK),
): Neck => {
	const { chest, line, skull } = out;
	const C = sk.chest;
	const ribs = trunk.chest;
	set(chest.a, ribs.a.f, ribs.a.s, ribs.a.u);
	set(chest.f, ribs.f.f, ribs.f.s, ribs.f.u);
	set(chest.s, ribs.s.f, ribs.s.s, ribs.s.u);
	// His neck's line, and forward and his left on it: his shoulders' own,
	// swung onto it.
	const long = Math.hypot(sk.head.f - C.f, sk.head.s - C.s, sk.head.u - C.u);
	unitInto(line.a, sk.head.f - C.f, sk.head.s - C.s, sk.head.u - C.u, chest.a);
	squareInto(line.s, chest.s, line.a, LEFT);
	crossInto(line.f, line.s, line.a);
	const k = long / REST_LONG;
	// (Its foot goes with his shoulders, leaning off them as at rest.)
	offInto(
		out.foot,
		C,
		chest,
		LEANS.c * NECK_FOOT.up * k - LEANS.s * NECK_FOOT.fwd * H,
		LEANS.s * NECK_FOOT.up * k + LEANS.c * NECK_FOOT.fwd * H,
	);
	offInto(out.top, C, line, SKULL_ON.up * k, SKULL_ON.fwd * H);

	// His head: up as his neck is, most of the way to level - lying down, as
	// he lies - turned, bowed the way it faces.
	const over = Math.acos(Math.max(-1, Math.min(1, chest.a.u))) / RAD;
	const level =
		HEAD_LEVEL * (1 - smooth((over - LYING[0]) / (LYING[1] - LYING[0])));
	const th = within(look, NECK_MOST.round) * RAD;
	const c = Math.cos(th);
	const sn = Math.sin(th);
	// (To his right, as the degrees go up.)
	const ff = line.f.f * c - line.s.f * sn;
	const fs = line.f.s * c - line.s.s * sn;
	const fu = line.f.u * c - line.s.u * sn;
	const a = unitInto(
		skull.a,
		line.a.f + (UP.f - line.a.f) * level,
		line.a.s + (UP.s - line.a.s) * level,
		line.a.u + (UP.u - line.a.u) * level,
		UP,
	);
	const f = squareInto(skull.f, set(tmp, ff, fs, fu), a, FORWARD);
	const tip = Math.max(-1, Math.min(1, bow)) * HEAD_BOW * RAD;
	if (tip !== 0) {
		const ct = Math.cos(tip);
		const st = Math.sin(tip);
		set(a, a.f * ct + f.f * st, a.s * ct + f.s * st, a.u * ct + f.u * st);
	}
	// No further than a neck goes, off his shoulders.
	const af = dot(a, chest.f);
	const as = dot(a, chest.s);
	const aa = dot(a, chest.a);
	const p = Math.atan2(af, aa) / RAD;
	const q = Math.asin(Math.max(-1, Math.min(1, as))) / RAD;
	const p1 = within(p, p > 0 ? NECK_MOST.down : NECK_MOST.back) * RAD;
	const q1 = within(q, NECK_MOST.over) * RAD;
	const inF = Math.sin(p1) * Math.cos(q1);
	const inS = Math.sin(q1);
	const inA = Math.cos(p1) * Math.cos(q1);
	set(
		a,
		chest.f.f * inF + chest.s.f * inS + chest.a.f * inA,
		chest.f.s * inF + chest.s.s * inS + chest.a.s * inA,
		chest.f.u * inF + chest.s.u * inS + chest.a.u * inA,
	);
	squareInto(skull.f, set(tmp, ff, fs, fu), a, FORWARD);
	crossInto(skull.s, a, skull.f);
	offInto(out.middle, out.top, skull, MIDDLE.up * headR, MIDDLE.fwd * headR);
	return out;
};

// (Where the back of his neck is, up at his skull - as it is whatever
// `jaw` leaves of the front of it.)
const NAPE = -0.03;
// HIS NECK'S SKIN, HELD BY ITS PIECES (see meshBody.ts poseBones): one low on
// it, all but his shoulders' own; one up under his jaw, between the two; and
// his skull, the skin round the top of it going with his head and nothing else
// - each along the curve from his shoulders' way into his skull's, turned its
// share of his head's turn. Each written over: where its rest frame's foot is
// now, its ways, how much longer and thicker than made. `girth`: his own neck's, 1 as made; `tilt`: his face up (radians)
// with his eyes, past what `neck` has (see faceLife.ts headTilt); `jaw`: how
// much of it goes on in under his jaw (see figure.ts underJaw).
type Piece = { fr: Axes & { h: V3 }; ax: number; rad: number };
const from0 = newV();
const from1 = newV();
const chord = newV();
const at = newV();
const turnedF = newV();
export const neckPieces = (
	neck: Neck,
	H: number,
	headR: number,
	girth: number,
	look: number,
	tilt: number,
	low: Piece,
	high: Piece,
	head: Piece,
	jaw = 1,
): void => {
	const { chest, skull, foot, top } = neck;
	// His skull.
	const big = headR / (HEAD_MADE * H);
	const c = LEANS.c * Math.cos(tilt) + LEANS.s * Math.sin(tilt);
	const s = LEANS.s * Math.cos(tilt) - LEANS.c * Math.sin(tilt);
	const k = head.fr;
	set(
		k.a,
		skull.a.f * c + skull.f.f * s,
		skull.a.s * c + skull.f.s * s,
		skull.a.u * c + skull.f.u * s,
	);
	set(
		k.f,
		skull.f.f * c - skull.a.f * s,
		skull.f.s * c - skull.a.s * s,
		skull.f.u * c - skull.a.u * s,
	);
	set(k.s, skull.s.f, skull.s.s, skull.s.u);
	offInto(
		k.h,
		top,
		k,
		-SKULL_ON.up * H * big,
		(NAPE * (1 - jaw) - SKULL_ON.fwd) * H * big,
	);
	head.ax = big;
	head.rad = big * jaw;
	// Up from his shoulders: the way his neck leaves them, and the way it goes
	// into his skull, each as long as it is.
	const { a: ca, f: cf } = chest;
	set(
		from0,
		ca.f * LEANS.c + cf.f * LEANS.s,
		ca.s * LEANS.c + cf.s * LEANS.s,
		ca.u * LEANS.c + cf.u * LEANS.s,
	);
	set(from1, k.a.f, k.a.s, k.a.u);
	const df = top.f - foot.f;
	const ds = top.s - foot.s;
	const du = top.u - foot.u;
	const L = Math.sqrt(df * df + ds * ds + du * du);
	unitInto(chord, df, ds, du, from0);
	const th = within(look, NECK_MOST.round) * RAD;
	// (Half as much thicker, on a man so much broader.)
	const thick = (NECK_ROUND * (girth + jaw)) / 2;
	bend(low, NECK_PIECES.neck1, neck, L, H, th, (girth + thick) / 2);
	bend(high, NECK_PIECES.neck2, neck, L, H, th, thick);
	const back = (NAPE * (1 - jaw) * H) / 2;
	high.fr.h.f += high.fr.f.f * back;
	high.fr.h.s += high.fr.f.s * back;
	high.fr.h.u += high.fr.f.u * back;
};
// (One of the two along it: on a curve through both its ends, the way it goes
// at each - from0, from1 - its own way so much of each of those and of the
// straight line between, `L` long.)
const bend = (
	piece: Piece,
	{ at: t, turn, ways }: (typeof NECK_PIECES)["neck1" | "neck2"],
	{ chest, foot, top }: Neck,
	L: number,
	H: number,
	th: number,
	thick: number,
) => {
	const w = t * t * (3 - 2 * t);
	const m0 = t * (1 - t) * (1 - t) * L;
	const m1 = -t * t * (1 - t) * L;
	set(
		at,
		foot.f + (top.f - foot.f) * w + from0.f * m0 + from1.f * m1,
		foot.s + (top.s - foot.s) * w + from0.s * m0 + from1.s * m1,
		foot.u + (top.u - foot.u) * w + from0.u * m0 + from1.u * m1,
	);
	const x = piece.fr;
	const [w0, wc, w1] = ways;
	unitInto(
		x.a,
		from0.f * w0 + chord.f * wc + from1.f * w1,
		from0.s * w0 + chord.s * wc + from1.s * w1,
		from0.u * w0 + chord.u * wc + from1.u * w1,
		from0,
	);
	const c = Math.cos(th * turn);
	const sn = Math.sin(th * turn);
	const { f: cf, s: cs } = chest;
	set(
		turnedF,
		cf.f * c - cs.f * sn,
		cf.s * c - cs.s * sn,
		cf.u * c - cs.u * sn,
	);
	squareInto(x.f, turnedF, x.a, cf);
	crossInto(x.s, x.a, x.f);
	const long = L / ((SKULL_ON.up - NECK_FOOT.up) * H);
	piece.ax = long;
	piece.rad = thick;
	offInto(
		x.h,
		at,
		x,
		-(NECK_FOOT.up + (SKULL_ON.up - NECK_FOOT.up) * t) * H * long,
		-SKULL_ON.fwd * H * thick,
	);
};
