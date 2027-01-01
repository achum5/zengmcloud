import type { Limb, Skeleton, V3 } from "./poses.ts";

// HIS SPINE AND HIS SHOULDERS, AS A MAN'S ARE. His skeleton says where his
// hips and the top of his back are, and where his hands go (see poses.ts):
// what is between them - how his pelvis lies, how his back bends from there
// up to his shoulders, where his shoulder blades have his shoulders - is
// worked out here, once, for all that is drawn of him (see meshBody.ts
// poseBones). Not where his hips, his back's top, his feet or his hands are:
// those are the game's.
//
// As it is in people:
// - Bending, a man bends his back first and his hips after: of the first 30
//   degrees his trunk comes down on his thighs his lower back has two thirds,
//   of the next 30 under half, of the next under a third (Esola et al. 1996).
//   Sat down, his pelvis rolls back under him the same way. Most of it is
//   his lower back's; his ribs, all but a box, bend some 20 degrees in all
//   (Borkowski et al. 2016, Pan et al. 2018).
// - Turning, it is the other way round: his lower back's bones turn a degree
//   and a half each of 45 (Fujii et al. 2007), his ribs' have the rest.
// - Over to a side, his lower back has about two thirds - and running, his
//   ribs go back the other way on it: his hips' line and his shoulders' tip
//   against each other every step, his back an S between them (see `both`).
// - A raised arm is not his arm's alone: his collarbone comes up and back,
//   his shoulder blade turns up under it 40 degrees or so, and his shoulder
//   with them - up and in, more and more past the first 30 degrees
//   (Ludewig et al. 2009, pins in the bones); reaching out in front of him,
//   it comes forward round his ribs; his elbow back behind him, it goes back.

const RAD = Math.PI / 180;

// Where up his back - of the way from between his hip joints to the top of
// it, at his neck's foot - each piece of him is (see tools/court3d-body
// weights.py: what each holds), and of all his back's bend, turn and lean to
// a side from his pelvis up, how much there is by there: of the lean his
// lower back has and the one his ribs have on it, too (`low`, `high`). (His
// back starts to bend above his pelvis: SACRUM.)
const SACRUM = 0.17;
export const SPINE = [
	{
		piece: "spine1",
		at: 0.27,
		bend: 0.23,
		turn: 0.05,
		over: 0.22,
		low: 0.45,
		high: 0,
	},
	{
		piece: "spine2",
		at: 0.5,
		bend: 0.78,
		turn: 0.17,
		over: 0.67,
		low: 1,
		high: 0,
	},
	{
		piece: "spine3",
		at: 0.71,
		bend: 0.88,
		turn: 0.5,
		over: 0.82,
		low: 1,
		high: 0.35,
	},
	{
		piece: "spine4",
		at: 0.86,
		bend: 0.96,
		turn: 0.8,
		over: 0.93,
		low: 1,
		high: 0.75,
	},
] as const;
const N = SPINE.length;
// (How much of a bend the line from one end of it to the other has: the rest
// is on past that, at its top.)
const lineHas = (by: "bend" | "over" | "low" | "high") => {
	let sum = 0;
	let t = SACRUM;
	let w = 0;
	for (const p of [...SPINE, { at: 1, bend: 1, over: 1, low: 1, high: 1 }]) {
		sum += ((p.at - t) * (w + p[by])) / 2;
		t = p.at;
		w = p[by];
	}
	return sum;
};
const BEND_LINE = lineHas("bend");
const OVER_LINE = lineHas("over");
const LOW_LINE = lineHas("low");
const HIGH_LINE = lineHas("high");

// How much his back bends (degrees), his trunk so far down on his thighs -
// 30 degrees apart, from straight up: as measured, all of it, a man touching
// his toes; and how much of that he lets go in play, his chest held up: 428
// looks at pros on film (their spines as a body model has them, 2026-12-22)
// bend 8, 15, 20, 26 and 28 of them, their trunks 22, 37, 52, 67 and 85 down.
const BENDS = [0, 23, 40, 50, 57, 62, 66] as const;
export const HELD_UP = 0.57;
// (Of his two legs, one up and one back - running, a knee driven up - the
// one back keeps his pelvis where it is: this much its say.)
const LEG_BACK_SAYS = 0.75;
// Leant back past straight, half his back's and half his hips', to so far.
const BACK_SHARE = 0.5;
const BACK_MOST = 22;
// Over to a side: how much more it bends than the line of it, to so far.
const OVER_MORE = 1.3;
const OVER_MOST = 32;
// (Told both his hips' line and his shoulders' - see Pose.lines - neither
// part of it goes further than this, whatever they ask.)
const EACH_MOST = 22;

// HIS SHOULDERS' OWN WAY (heights; how far up, off the same looks): up, his
// arm all the way up; back, that arm out to his side - less of it, out in
// front; forward, his hand reaching out ahead as far as it goes, or across
// him; back, his elbow behind him; and in toward his neck as it goes up.
const GIRDLE = {
	up: 0.052,
	upFrom: 0,
	upTo: 170 * RAD,
	back: 0.024,
	frontLess: 0.8,
	reach: 0.034,
	reachFrom: 0.8,
	reachTo: 1.02,
	across: 0.018,
	behind: 0.028,
	in: 0.007,
} as const;
// (How far his arm is up, 0 to 1, for as far as his shoulder goes with it - `down`: how
// much of the way his upper arm points is down his trunk, 1 to -1 - and how far that
// has his shoulder up, heights.)
const armUp = (down: number): number =>
	smooth(
		(Math.acos(Math.max(-1, Math.min(1, down))) - GIRDLE.upFrom) /
			(GIRDLE.upTo - GIRDLE.upFrom),
	);
export const shoulderRise = (down: number): number => GIRDLE.up * armUp(down);
// (Where his shoulders are on his trunk, not up with his arms: see Skeleton.risen.)
export const shouldersSet = (
	sk: Pick<Skeleton, "pelvis" | "chest" | "armL" | "armR" | "risen">,
): readonly [R: V3, L: V3] => {
	const [r, l] = [sk.armR.root, sk.armL.root];
	if (!sk.risen) {
		return [r, l];
	}
	const [p, c] = [sk.pelvis, sk.chest];
	const [f, s, u] = [c.f - p.f, c.s - p.s, c.u - p.u];
	const long = Math.hypot(f, s, u) || 1;
	const down = (v: V3, by: number): V3 => ({
		f: v.f - (f * by) / long,
		s: v.s - (s * by) / long,
		u: v.u - (u * by) / long,
	});
	return [down(r, sk.risen[0]), down(l, sk.risen[1])];
};
// (His elbow bent no more by it than this past what his pose has - and an arm
// held out straight stays straight: no more again than it was.)
const ELBOW_GIVES = 12 * RAD;
// (An arm drawn out past its own length - thrown up over his head, see
// poses.ts stretchOf - past all his shoulder gives: so much of the rest is
// his shoulder's too.)
const SHOULDER_TAKES = 0.75;

// HIS ARMS OUTSIDE HIM. His hand where the game has it - on a ball at his far
// hip, say - his elbow can be anywhere round the line from his shoulder to it;
// but not in his ribs or his stomach, as a pose, a hold or one on its way to
// another can have it. His trunk as an oval, up him from his hips (0) to his
// neck (1): so deep and so wide (heights); points along his arm, of the way
// down his upper arm (to 1) and on down his forearm (to 2), each so thick - no
// more than a soft arm on a soft side gives. (None of it up where his arm is
// on him: from, to.)
const OVAL = { deep: 0.049, wide: 0.079, ahead: 0.003, top: [0.82, 0.94] };
const ON_ARM = [
	[0.55, 0.012],
	[0.8, 0.011],
	[1, 0.011],
	[1.3, 0.01],
	[1.6, 0.008],
	[1.85, 0.006],
] as const;

const newV = (): V3 => ({ f: 0, s: 0, u: 0 });
const set = (o: V3, f: number, s: number, u: number): V3 => {
	o.f = f;
	o.s = s;
	o.u = u;
	return o;
};
const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
const unitInto = (o: V3, f: number, s: number, u: number, or: V3): V3 => {
	const l = Math.sqrt(f * f + s * s + u * u);
	return l > 1e-9 ? set(o, f / l, s / l, u / l) : set(o, or.f, or.s, or.u);
};
const crossInto = (o: V3, a: V3, b: V3): V3 =>
	set(o, a.s * b.u - a.u * b.s, a.u * b.f - a.f * b.u, a.f * b.s - a.s * b.f);
// (`v` with none of `a` left in it, one long.)
const squareInto = (o: V3, v: V3, a: V3, or: V3): V3 => {
	const k = dot(v, a);
	return unitInto(o, v.f - a.f * k, v.s - a.s * k, v.u - a.u * k, or);
};
const smooth = (x: number) => {
	const c = Math.min(1, Math.max(0, x));
	return c * c * (3 - 2 * c);
};
// (No further than `most`, slower and slower to it.)
const within = (x: number, most: number) => {
	const from = most * 0.6;
	const a = Math.abs(x);
	return a <= from
		? x
		: Math.sign(x) *
				(from + (most - from) * Math.tanh((a - from) / (most - from)));
};
const UP: V3 = { f: 0, s: 0, u: 1 };
const FORWARD: V3 = { f: 1, s: 0, u: 0 };
const LEFT: V3 = { f: 0, s: 1, u: 0 };

// A piece of him as posed: along it, forward, his left; and where on his
// spine's line it is.
export type Piece = { a: V3; f: V3; s: V3; h: V3 };
const newPiece = (): Piece => ({ a: newV(), f: newV(), s: newV(), h: newV() });
export type Trunk = {
	pelvis: Piece;
	spine: Piece[];
	chest: Piece;
	// How far his back is bent forward and over to his left, and turned
	// (radians): his chest's from his pelvis's.
	bend: number;
	over: number;
	turn: number;
	// How much longer his spine is than made, all along it (1, as made).
	long: number;
	// The line from his hips to its top; and that, square to his shoulders:
	// what they and his arms go round with, onto his chest as it is.
	line: V3;
	block: V3;
};
export const newTrunk = (): Trunk => ({
	pelvis: newPiece(),
	spine: SPINE.map(newPiece),
	chest: newPiece(),
	bend: 0,
	over: 0,
	turn: 0,
	long: 1,
	line: newV(),
	block: newV(),
});

const forward = newV();
const upright = newV();
const left = newV();
const sum = newV();
const tmp = newV();
const across = newV();

// How far down on his thighs his trunk is (degrees): each leg's, the one
// further back having most of the say.
const onThighs = (sk: Pick<Skeleton, "legL" | "legR">): number => {
	const one = ({ root, mid }: Limb) => {
		set(tmp, mid.f - root.f, mid.s - root.s, mid.u - root.u);
		return Math.atan2(dot(tmp, forward), -dot(tmp, upright)) / RAD;
	};
	const r = one(sk.legR);
	const l = one(sk.legL);
	return Math.min(r, l) * LEG_BACK_SAYS + Math.max(r, l) * (1 - LEG_BACK_SAYS);
};
export const bendsBy = (down: number): number => {
	if (down <= 0) {
		return Math.max(-BACK_MOST, down * BACK_SHARE);
	}
	const x = Math.min(BENDS.length - 1.001, down / 30);
	const i = Math.floor(x);
	return (BENDS[i]! + (BENDS[i + 1]! - BENDS[i]!) * (x - i)) * HELD_UP;
};

// (A way of his spine so far forward and over from his pelvis's own, in his
// pelvis's frame: into `p`; and its forward and left, his pelvis's carried
// there the short way, then turned round it.)
const pieceAt = (
	p: Piece,
	from: Piece,
	bend: number,
	over: number,
	turn: number,
) => {
	const co = Math.cos(over);
	const x = Math.sin(bend) * co;
	const y = Math.sin(over);
	const z = Math.cos(bend) * co;
	const { a, f, s } = from;
	set(
		p.a,
		a.f * z + f.f * x + s.f * y,
		a.s * z + f.s * x + s.s * y,
		a.u * z + f.u * x + s.u * y,
	);
	// (`f` and `s` swung from `a` to there: Rodrigues, in his pelvis's frame,
	// round (-y, x) in (f, s).)
	const k = 1 / (1 + z);
	const ff = 1 - x * x * k;
	const fs = -x * y * k;
	const ss = 1 - y * y * k;
	const c = Math.cos(turn);
	const n = Math.sin(turn);
	const f0 = ff * c + fs * n;
	const f1 = fs * c + ss * n;
	const f2 = -x * c - y * n;
	set(
		p.f,
		f.f * f0 + s.f * f1 + a.f * f2,
		f.s * f0 + s.s * f1 + a.s * f2,
		f.u * f0 + s.u * f1 + a.u * f2,
	);
	crossInto(p.s, p.a, p.f);
};

// HIS BACK, FROM HIS HIPS TO HIS NECK, into `out`: his skeleton `sk`, his
// back `torso` long as made (feet).
export const trunkOf = (
	sk: Pick<
		Skeleton,
		"pelvis" | "chest" | "legL" | "legR" | "armL" | "armR" | "lines" | "risen"
	>,
	torso: number,
	out: Trunk = newTrunk(),
): Trunk => {
	const { pelvis, chest, spine, line, block } = out;
	const lines = sk.lines ?? 0;
	const P = sk.pelvis;
	const C = sk.chest;
	const df = C.f - P.f;
	const ds = C.s - P.s;
	const du = C.u - P.u;
	const L = Math.sqrt(df * df + ds * ds + du * du);
	unitInto(line, df, ds, du, UP);
	// His hips' own way across, and the line of his back as it goes straight
	// up from them and over to a side.
	const lr = sk.legL.root;
	const rr = sk.legR.root;
	unitInto(left, lr.f - rr.f, lr.s - rr.s, lr.u - rr.u, LEFT);
	const side = Math.asin(Math.max(-1, Math.min(1, dot(line, left))));
	squareInto(upright, line, left, UP);
	crossInto(forward, left, upright);
	const bend = bendsBy(onThighs(sk)) * RAD;
	const worked = within((side / RAD) * OVER_MORE, OVER_MOST) * RAD;
	// His pelvis: rolled back off that line as much as his back's bend has
	// him, tipped to the side what his back doesn't have - or, told how the
	// line across his hips lies, lying on it.
	const back = -bend * BEND_LINE;
	const tips = (side - worked * OVER_LINE) * (1 - lines);
	const cb = Math.cos(back);
	const sb = Math.sin(back);
	set(
		tmp,
		upright.f * cb + forward.f * sb,
		upright.s * cb + forward.s * sb,
		upright.u * cb + forward.u * sb,
	);
	const ct = Math.cos(tips);
	const st = Math.sin(tips);
	set(
		pelvis.a,
		tmp.f * ct + left.f * st,
		tmp.s * ct + left.s * st,
		tmp.u * ct + left.u * st,
	);
	squareInto(pelvis.s, left, pelvis.a, LEFT);
	crossInto(pelvis.f, pelvis.s, pelvis.a);
	set(pelvis.h, P.f, P.s, P.u);
	// His shoulders' line; and his back over to a side as far as his ribs are
	// square to it, told how it lies.
	const [ra, la] = shouldersSet(sk);
	unitInto(across, la.f - ra.f, la.s - ra.s, la.u - ra.u, left);
	squareInto(block, line, across, UP);
	let over = worked;
	let low = 0;
	let high = 0;
	if (lines > 0) {
		const c = Math.cos(bend);
		const n = Math.sin(bend);
		const square = Math.atan2(
			-(c * dot(pelvis.a, across) + n * dot(pelvis.f, across)),
			Math.max(0.2, dot(pelvis.s, across)),
		);
		// (Both of these: `low` and `high` to the top of him come to it, and
		// to the line of his back between them.)
		const want =
			(side - tips - square * HIGH_LINE) / (LOW_LINE - HIGH_LINE) / RAD;
		low = within(want, EACH_MOST) * RAD * lines;
		high = within(square / RAD - want, EACH_MOST) * RAD * lines;
		over = worked * (1 - lines) + square * lines;
	}
	// His ribs at its top, first as if not turned: then how far round his
	// shoulders have them.
	pieceAt(chest, pelvis, bend, over, 0);
	turnedBy(sum, squareInto(sum, across, block, left), block, chest.a);
	const turn = Math.atan2(-dot(sum, chest.f), dot(sum, chest.s));
	pieceAt(chest, pelvis, bend, over, turn);
	set(chest.h, C.f, C.s, C.u);
	out.bend = bend;
	out.over = over;
	out.turn = turn;
	// Up it, each piece bent, over and turned its share - along the line of
	// it: from his pelvis up, the way it goes there; what that misses its top
	// by, a little at a time.
	set(sum, pelvis.a.f * SACRUM, pelvis.a.s * SACRUM, pelvis.a.u * SACRUM);
	let was: V3 = pelvis.a;
	let t = SACRUM;
	for (let i = 0; i <= N; i++) {
		const p = i < N ? spine[i]! : chest;
		const at = i < N ? SPINE[i]!.at : 1;
		if (i < N) {
			const S = SPINE[i]!;
			pieceAt(
				p,
				pelvis,
				bend * S.bend,
				worked * (1 - lines) * S.over + low * S.low + high * S.high,
				turn * S.turn,
			);
		}
		const w = (at - t) / 2;
		sum.f += (was.f + p.a.f) * w;
		sum.s += (was.s + p.a.s) * w;
		sum.u += (was.u + p.a.u) * w;
		if (i < N) {
			set(p.h, sum.f, sum.s, sum.u);
		}
		was = p.a;
		t = at;
	}
	const k = L / Math.max(1e-6, Math.sqrt(dot(sum, sum)));
	const mf = df - sum.f * k;
	const ms = ds - sum.s * k;
	const mu = du - sum.u * k;
	for (let i = 0; i < N; i++) {
		const { h } = spine[i]!;
		const { at } = SPINE[i]!;
		set(
			h,
			P.f + h.f * k + mf * at,
			P.s + h.s * k + ms * at,
			P.u + h.u * k + mu * at,
		);
	}
	out.long = k / torso;
	return out;
};

// (`v` turned as `a` is onto `b`, the short way, into `o` - which may be
// `v`.)
const turnedBy = (o: V3, v: V3, a: V3, b: V3): V3 => {
	const c = dot(a, b);
	if (c > 1 - 1e-12 || c < -1 + 1e-6) {
		return set(o, v.f, v.s, v.u);
	}
	const xf = a.s * b.u - a.u * b.s;
	const xs = a.u * b.f - a.f * b.u;
	const xu = a.f * b.s - a.s * b.f;
	const k = (xf * v.f + xs * v.s + xu * v.u) / (1 + c);
	return set(
		o,
		v.f * c + xs * v.u - xu * v.s + xf * k,
		v.s * c + xu * v.f - xf * v.u + xs * k,
		v.u * c + xf * v.s - xs * v.f + xu * k,
	);
};

const hangs = newV();
const reach = newV();
const goes = newV();
const elbow = newV();
// HIS ARM ON HIS SHOULDER BLADE, into `out`: his shoulder where his ribs
// have it, and his collarbone and his shoulder blade as his arm is raised -
// his hand where it is, his elbow bent to it on the side it was. `upper` and
// `fore`: how long his arm is (feet); `side`: 1 his left, -1 his right; `risen`: how far
// up his skeleton has that shoulder already (feet: see Skeleton.risen).
export const armOnBlade = (
	l: Limb,
	trunk: Trunk,
	C: V3,
	side: 1 | -1,
	H: number,
	upper: number,
	fore: number,
	out: Limb,
	risen = 0,
): Limb => {
	const { chest } = trunk;
	const root = out.root;
	// His shoulder, his ribs over it as they are.
	set(tmp, l.root.f - C.f, l.root.s - C.s, l.root.u - C.u);
	turnedBy(tmp, tmp, trunk.block, chest.a);
	set(root, C.f + tmp.f, C.s + tmp.s, C.u + tmp.u);
	// How his arm goes from it, off his ribs: how far up from hanging, out in
	// front, out to his own side.
	const a0 = Math.sqrt(
		(l.mid.f - l.root.f) ** 2 +
			(l.mid.s - l.root.s) ** 2 +
			(l.mid.u - l.root.u) ** 2,
	);
	const b0 = Math.sqrt(
		(l.end.f - l.mid.f) ** 2 +
			(l.end.s - l.mid.s) ** 2 +
			(l.end.u - l.mid.u) ** 2,
	);
	unitInto(
		hangs,
		l.mid.f - l.root.f,
		l.mid.s - l.root.s,
		l.mid.u - l.root.u,
		UP,
	);
	const over = Math.max(0, a0 + b0 - (upper + fore));
	const A = a0 - (over * a0) / (a0 + b0);
	const B = b0 - (over * b0) / (a0 + b0);
	const down = -dot(hangs, chest.a);
	const ahead = dot(hangs, chest.f);
	const out1 = dot(hangs, chest.s) * side;
	const up = armUp(down);
	set(reach, l.end.f - root.f, l.end.s - root.s, l.end.u - root.u);
	const far = Math.sqrt(dot(reach, reach));
	const inv = far > 1e-6 ? 1 / far : 0;
	const reaches =
		smooth(
			(far / (A + B) - GIRDLE.reachFrom) / (GIRDLE.reachTo - GIRDLE.reachFrom),
		) *
		Math.max(0, dot(reach, chest.f) * inv) *
		(1 - up);
	const across = Math.max(0, -out1) * Math.max(0, ahead);
	const front = Math.max(0, ahead) / Math.max(1e-6, Math.hypot(ahead, out1));
	const fwd =
		GIRDLE.reach * reaches +
		GIRDLE.across * across -
		GIRDLE.behind * Math.max(0, -ahead) -
		GIRDLE.back * up * (1 - GIRDLE.frontLess * front);
	const rise = GIRDLE.up * up - risen / H;
	const inTo = -GIRDLE.in * up * side;
	set(
		goes,
		(chest.f.f * fwd + chest.a.f * rise + chest.s.f * inTo) * H,
		(chest.f.s * fwd + chest.a.s * rise + chest.s.s * inTo) * H,
		(chest.f.u * fwd + chest.a.u * rise + chest.s.u * inTo) * H,
	);
	// As far that way as it goes with his elbow bent little more than it was.
	set(
		tmp,
		(l.mid.f - l.root.f) / a0,
		(l.mid.s - l.root.s) / a0,
		(l.mid.u - l.root.u) / a0,
	);
	const bent = Math.acos(
		Math.max(
			-1,
			Math.min(
				1,
				((l.end.f - l.mid.f) * tmp.f +
					(l.end.s - l.mid.s) * tmp.s +
					(l.end.u - l.mid.u) * tmp.u) /
					b0,
			),
		),
	);
	const least =
		A * A +
		B * B +
		2 * A * B * Math.cos(Math.min(Math.PI, bent + Math.min(bent, ELBOW_GIVES)));
	const gg = dot(goes, goes);
	if (gg > 1e-12) {
		const rg = dot(reach, goes);
		const over2 = far * far - least;
		// (|reach - k goes|^2 = least, the first of the two.)
		const d = rg * rg - gg * over2;
		let k = 1;
		if (over2 <= 0) {
			k = rg > 0 ? 0 : 1;
		} else if (d > 0 && rg > 0) {
			k = Math.min(1, (rg - Math.sqrt(d)) / gg);
		}
		root.f += goes.f * k;
		root.s += goes.s * k;
		root.u += goes.u * k;
	}
	// What it still wants for: some of it his shoulder's.
	set(reach, l.end.f - root.f, l.end.s - root.s, l.end.u - root.u);
	let D = Math.sqrt(dot(reach, reach));
	const own = upper + fore;
	const k0 = D > 1e-6 ? 1 / D : 0;
	reach.f *= k0;
	reach.s *= k0;
	reach.u *= k0;
	const short = D - own;
	let A1 = A;
	let B1 = B;
	if (short > 0) {
		const by = short * SHOULDER_TAKES;
		root.f += reach.f * by;
		root.s += reach.s * by;
		root.u += reach.u * by;
		D -= by;
		const longer = (D * 1.0001) / own;
		A1 = upper * longer;
		B1 = fore * longer;
	}
	// His elbow, on the side it was.
	D = Math.max(Math.abs(A1 - B1) + 1e-6, Math.min(A1 + B1, D));
	const along = (A1 * A1 - B1 * B1 + D * D) / (2 * D);
	const off = Math.sqrt(Math.max(0, A1 * A1 - along * along));
	set(elbow, l.mid.f - l.root.f, l.mid.s - l.root.s, l.mid.u - l.root.u);
	// (Off the straight line from his shoulder to his hand, as his pose had
	// them.)
	unitInto(
		tmp,
		l.end.f - l.root.f,
		l.end.s - l.root.s,
		l.end.u - l.root.u,
		reach,
	);
	const kk = dot(elbow, tmp);
	set(elbow, elbow.f - tmp.f * kk, elbow.s - tmp.s * kk, elbow.u - tmp.u * kk);
	squareInto(tmp, elbow, reach, squareInto(goes, UP, reach, FORWARD));
	set(out.end, l.end.f, l.end.s, l.end.u);
	outside(out, trunk, H, along, off);
	return out;
};
// (How far outside his trunk a point of him is, of the oval of it there: less
// than none, in it.)
const offTrunk = (
	trunk: Trunk,
	H: number,
	f: number,
	s: number,
	u: number,
	thick: number,
): number => {
	const { pelvis, chest, spine, line } = trunk;
	const f0 = f - pelvis.h.f;
	const s0 = s - pelvis.h.s;
	const u0 = u - pelvis.h.u;
	const long =
		(chest.h.f - pelvis.h.f) * line.f +
		(chest.h.s - pelvis.h.s) * line.s +
		(chest.h.u - pelvis.h.u) * line.u;
	const t = (f0 * line.f + s0 * line.s + u0 * line.u) / long;
	if (t < 0 || t > OVAL.top[1]!) {
		return 1;
	}
	let i = 0;
	while (i < N && SPINE[i]!.at < t) {
		i += 1;
	}
	const a = i > 0 ? spine[i - 1]! : pelvis;
	const b = i < N ? spine[i]! : chest;
	const ta = i > 0 ? SPINE[i - 1]!.at : 0;
	const w = (t - ta) / ((i < N ? SPINE[i]!.at : 1) - ta);
	const df = f - (a.h.f + (b.h.f - a.h.f) * w);
	const ds = s - (a.h.s + (b.h.s - a.h.s) * w);
	const du = u - (a.h.u + (b.h.u - a.h.u) * w);
	const at = w < 0.5 ? a : b;
	OFF.f = (df * at.f.f + ds * at.f.s + du * at.f.u) / H - OVAL.ahead;
	OFF.s = (df * at.s.f + ds * at.s.s + du * at.s.u) / H;
	OFF.at = at;
	const e =
		Math.hypot(OFF.f / (OVAL.deep + thick), OFF.s / (OVAL.wide + thick)) - 1;
	return e < 0
		? e * (1 - smooth((t - OVAL.top[0]!) / (OVAL.top[1]! - OVAL.top[0]!)))
		: e;
};
const OFF = { f: 0, s: 0, at: newPiece() };
const mid0 = newV();
const round = newV();
// His elbow `along` the way from his shoulder to his hand and `off` it the way
// `tmp` goes, into `arm` - or as little further round as has his arm outside
// him: toward the way straight off him from there.
const outside = (
	arm: Limb,
	trunk: Trunk,
	H: number,
	along: number,
	off: number,
) => {
	const { root, mid, end } = arm;
	const put = (by: number) => {
		const c = Math.cos(by);
		const n = Math.sin(by);
		set(
			mid,
			mid0.f + (tmp.f * c + round.f * n) * off,
			mid0.s + (tmp.s * c + round.s * n) * off,
			mid0.u + (tmp.u * c + round.u * n) * off,
		);
	};
	const clear = () => {
		let least = 1;
		for (let i = 0; i < ON_ARM.length; i++) {
			const { 0: at, 1: thick } = ON_ARM[i]!;
			const a = at <= 1 ? root : mid;
			const b = at <= 1 ? mid : end;
			const k = at <= 1 ? at : at - 1;
			least = Math.min(
				least,
				offTrunk(
					trunk,
					H,
					a.f + (b.f - a.f) * k,
					a.s + (b.s - a.s) * k,
					a.u + (b.u - a.u) * k,
					thick,
				),
			);
		}
		return least;
	};
	set(
		mid0,
		root.f + reach.f * along,
		root.s + reach.s * along,
		root.u + reach.u * along,
	);
	put(0);
	if (off < 1e-6 || clear() >= 0) {
		return;
	}
	// (Straight off him: out from the middle of him there, and the side of him
	// his hand is on.)
	crossInto(round, reach, tmp);
	offTrunk(trunk, H, end.f, end.s, end.u, 0);
	const ahead = OFF.f;
	offTrunk(trunk, H, mid0.f, mid0.s, mid0.u, 0);
	const f = (OFF.f + ahead) / (OVAL.deep * OVAL.deep);
	const s = OFF.s / (OVAL.wide * OVAL.wide);
	const { at } = OFF;
	const outF = at.f.f * f + at.s.f * s;
	const outS = at.f.s * f + at.s.s * s;
	const outU = at.f.u * f + at.s.u * s;
	const far = Math.atan2(
		outF * round.f + outS * round.s + outU * round.u,
		outF * tmp.f + outS * tmp.s + outU * tmp.u,
	);
	let lo = 0;
	let hi = 1;
	for (let k = 1; k <= 6; k++) {
		put((far * k) / 6);
		if (clear() >= 0) {
			lo = (k - 1) / 6;
			hi = k / 6;
			break;
		}
		lo = 1;
	}
	for (let k = 0; k < 5 && lo < hi; k++) {
		const m = (lo + hi) / 2;
		put(far * m);
		if (clear() >= 0) {
			hi = m;
		} else {
			lo = m;
		}
	}
	put(far * hi);
};
export const newArm = (): Limb => ({ root: newV(), mid: newV(), end: newV() });
