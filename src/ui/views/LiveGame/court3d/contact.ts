import { ARM_MID, elbowFrame, type Limb, type V3 } from "./poses.ts";

// HANDS THAT TOUCH THINGS, AS SOLID THINGS DO. A hand on the ball meets it
// at its surface: never sunk into it, never held off it in the air. Where
// the ball is, the game says (it leaves his fingers where the shot says it
// does); so it is the hand that is put on it - his palm brought onto the
// ball's surface, along the way his palm faces, his elbow bending to carry
// it there, each bone of his arm its own length - and then his fingers are
// laid round it (see handRig.ts poseFingers).
//
// His palm, to the ball, is these points of his hand (see
// tools/court3d-body/hand.py): those of the hand's surface on its palm side
// that move only with his hand, not with his fingers - its heel, the pads
// under his knuckles, the ball of his thumb - in his right hand's own frame
// (heights: along it from his wrist, out of his palm, to his thumb's side;
// his left's the same, mirrored). Checked against the hand as baked by
// contact.test.ts.
export const PALM: readonly (readonly [number, number, number])[] = [
	[-0.0005, 0.0024, -0.0176],
	[0.0008, 0.0135, -0.0108],
	[0.0009, 0.0158, 0.006],
	[0.0011, 0.0168, 0.0021],
	[0.0011, 0.0158, -0.0062],
	[0.0011, 0.0071, 0.0166],
	[0.0011, 0.0168, -0.0019],
	[0.0062, 0.0011, -0.019],
	[0.0063, 0.0081, -0.0171],
	[0.0072, 0.0143, 0.0089],
	[0.0087, 0.0061, 0.0211],
	[0.0101, 0.0128, 0.0173],
	[0.0106, -0.0009, 0.0212],
	[0.0135, 0.0083, -0.0182],
	[0.0135, 0.0015, -0.0199],
	[0.0136, 0.0134, -0.0034],
	[0.0136, 0.0138, 0.0008],
	[0.0136, 0.0114, -0.0128],
	[0.0146, 0.0139, 0.0081],
	[0.0161, 0.0146, 0.0111],
	[0.0184, -0.0003, 0.0219],
	[0.0207, 0.0085, -0.0185],
	[0.0207, 0.0124, -0.0035],
	[0.0207, 0.0021, -0.02],
	[0.0208, 0.0119, -0.0081],
	[0.0208, 0.0125, 0.0007],
	[0.0272, 0.011, -0.0037],
	[0.0273, 0.0026, -0.02],
	[0.0273, 0.0084, -0.0185],
	[0.0274, 0.011, -0.0086],
	[0.0275, 0.0108, 0.0006],
	[0.0308, -0.0013, 0.0208],
	[0.0333, 0.0081, -0.0185],
	[0.0339, 0.0104, -0.014],
	[0.0346, 0.0099, -0.0042],
	[0.0349, 0.01, 0.0005],
	[0.035, 0.0084, 0.0097],
	[0.0368, 0.0028, 0.0203],
	[0.0399, 0.0072, -0.0185],
	[0.0411, 0.0099, -0.0144],
	[0.0414, 0.0061, 0.0181],
	[0.0419, 0.0079, 0.0142],
	[0.043, 0.0088, 0.01],
	[0.043, 0.0094, -0.0046],
	[0.044, 0.0094, 0.0003],
	[0.0461, -0.002, -0.0186],
	[0.0468, 0.0067, -0.0193],
	[0.0496, 0.01, -0.0155],
	[0.0497, 0.0092, 0.0157],
	[0.053, 0.0096, -0.0052],
	[0.0533, 0.0095, 0.0055],
	[0.0546, 0.0016, 0.0226],
	[0.0572, 0.0081, -0.0001],
];

// How far his hand at `wrist` - pointed along `a`, its palm facing `f` (at
// right angles to `a`), `mz` -1 for his left - must go along `n` (a way
// out of the ball, unit: back off it the way his palm faces from, for a
// hand on it) for none of his palm to be in the ball (center `c`, radius
// `r`): the least such distance (feet). Under 0, how far it is off the
// ball, that way. (A point of his palm that going that way never meets the
// ball - off to the side of it, or out past it already - has no say.)
export const palmClear = (
	wrist: V3,
	a: V3,
	f: V3,
	mz: number,
	H: number,
	c: V3,
	r: number,
	n: V3 = { f: -f.f, s: -f.s, u: -f.u },
): number => {
	// (His thumb's side: a x f.)
	const sf = (a.s * f.u - a.u * f.s) * mz;
	const ss = (a.u * f.f - a.f * f.u) * mz;
	const su = (a.f * f.s - a.s * f.f) * mz;
	let most = -Infinity;
	for (const p of PALM) {
		const x = p[0] * H;
		const y = p[1] * H;
		const z = p[2] * H;
		// (From the ball's middle to this point of him.)
		const df = wrist.f + a.f * x + f.f * y + sf * z - c.f;
		const ds = wrist.s + a.s * x + f.s * y + ss * z - c.s;
		const du = wrist.u + a.u * x + f.u * y + su * z - c.u;
		// Gone t along n, it is on the ball's surface at two t's: in the
		// ball between them, off it either side.
		const dn = df * n.f + ds * n.s + du * n.u;
		const disc = dn * dn - (df * df + ds * ds + du * du - r * r);
		if (disc < 0) {
			continue;
		}
		const root = Math.sqrt(disc);
		if (-dn - root >= 0) {
			// (Off it now, and only going on would take it in.)
			continue;
		}
		const t = -dn + root;
		if (t > most) {
			most = t;
		}
	}
	return most;
};

// How far a rod - from `a` to `b`, `rad` thick (his forearm up to his
// wrist) - must go along `n` to be out of the ball: 0 if it is out of it.
const segGap = (a: V3, b: V3, cf: number, cs: number, cu: number) => {
	const ef = b.f - a.f;
	const es = b.s - a.s;
	const eu = b.u - a.u;
	const ee = ef * ef + es * es + eu * eu;
	const df = cf - a.f;
	const ds = cs - a.s;
	const du = cu - a.u;
	const k =
		ee > 1e-12
			? Math.min(1, Math.max(0, (df * ef + ds * es + du * eu) / ee))
			: 0;
	return Math.hypot(df - ef * k, ds - es * k, du - eu * k);
};
export const rodClear = (
	a: V3,
	b: V3,
	rad: number,
	c: V3,
	r: number,
	n: V3,
): number => {
	const need = r + rad;
	if (segGap(a, b, c.f, c.s, c.u) >= need) {
		return 0;
	}
	// (Gone t along n: the ball as far back the other way from it.)
	let lo = 0;
	let hi = need * 2;
	for (let i = 0; i < 12; i++) {
		const t = (lo + hi) / 2;
		if (segGap(a, b, c.f - n.f * t, c.s - n.s * t, c.u - n.u * t) >= need) {
			hi = t;
		} else {
			lo = t;
		}
	}
	return hi;
};

// HIS ARM CARRIED SO HIS HAND GOES `by` (feet, his frame): his shoulder
// where it is, his upper arm and forearm each its own length, his elbow
// bent as it must be for his wrist to get there - out the same side it was
// bent before - and his hand turned as it was. (An arm the court has
// stretched past its own length - see trunk.ts armOnBlade - or that this
// takes past it is straight, stretched evenly along it.)
// (How much, feet - see armMoved.)
const POLE = 0.03;
// (An elbow less than this far off that line, feet, as he had it - an arm all
// but straight, brought in - is bent that way the more the nearer the line it
// is: a hair to the one side of it or the other of a dribbler's straight arm
// threw his elbow a foot across.)
const POLE_NEAR = 0.3;
// (His elbow as it was round the line from his shoulder to his wrist, told alike
// wherever that line goes - see poses.ts elbowFrame - is there round the line it is on
// now: a hand brought in a long way with the elbow only kept on the side it was, that
// side was the line itself on the way and his elbow went over it in one frame. Straight
// in behind his back, where that is told no way: the side it was.)
const ROUND_FROM = 0.15;
const ROUND_ALL = 0.5;
const carriedRound = (
	{ root, end }: Limb,
	to: V3,
	side: number,
	f: number,
	s: number,
	u: number,
): readonly [number, number, number] => {
	const kf = end.f - root.f;
	const ks = end.s - root.s;
	const ku = end.u - root.u;
	const d = Math.hypot(kf, ks, ku);
	if (d < 1e-6) {
		return [f, s, u];
	}
	const was = { f: kf / d, s: ks / d, u: ku / d };
	const ahead = (k: V3) => 1 + ARM_MID.f * k.f + side * ARM_MID.s * k.s;
	const w = Math.max(
		0,
		Math.min(
			1,
			(Math.min(ahead(was), ahead(to)) - ROUND_FROM) / (ROUND_ALL - ROUND_FROM),
		),
	);
	if (w === 0) {
		return [f, s, u];
	}
	const a = elbowFrame(was, side);
	const b = elbowFrame(to, side);
	const x = a.from.f * f + a.from.s * s + a.from.u * u;
	const y = a.cross.f * f + a.cross.s * s + a.cross.u * u;
	return [
		f + (b.from.f * x + b.cross.f * y - f) * w,
		s + (b.from.s * x + b.cross.s * y - s) * w,
		u + (b.from.u * x + b.cross.u * y - u) * w,
	];
};
export const armMoved = (l: Limb, by: V3): Limb => {
	const { root } = l;
	const A = Math.hypot(l.mid.f - root.f, l.mid.s - root.s, l.mid.u - root.u);
	const B = Math.hypot(l.end.f - l.mid.f, l.end.s - l.mid.s, l.end.u - l.mid.u);
	let rf = l.end.f + by.f - root.f;
	let rs = l.end.s + by.s - root.s;
	let ru = l.end.u + by.u - root.u;
	let d = Math.hypot(rf, rs, ru);
	// (No further than his arm is long: it was drawn out twice its length after a ball
	// gone from him, and back in a frame.)
	if (d > A + B) {
		const k = (A + B) / d;
		rf *= k;
		rs *= k;
		ru *= k;
		d = A + B;
	}
	const end = { f: root.f + rf, s: root.s + rs, u: root.u + ru };
	const tip = l.tip
		? {
				f: l.tip.f - l.end.f + end.f,
				s: l.tip.s - l.end.s + end.s,
				u: l.tip.u - l.end.u + end.u,
			}
		: undefined;
	if (d < 1e-6) {
		return { ...l, end, ...(tip ? { tip } : {}) };
	}
	if (d >= A + B - 1e-6) {
		const k = A / (A + B);
		const mid = {
			f: l.root.f + rf * k,
			s: l.root.s + rs * k,
			u: l.root.u + ru * k,
		};
		return tip ? { root: l.root, mid, end, tip } : { root: l.root, mid, end };
	}
	// (Along the line from his shoulder to his wrist, and out from it the
	// way his elbow was.)
	const uf = rf / d;
	const us = rs / d;
	const uu = ru / d;
	const along = (A * A - B * B + d * d) / (2 * d);
	const h = Math.sqrt(Math.max(0, A * A - along * along));
	// (An arm all but straight has no way of its own for its elbow to go:
	// back, out to its side and down, as an elbow bends - a little of that
	// with any arm, so one swung through straight bends the same way all
	// the way through, its elbow not thrown round the line from one frame
	// to the next.)
	const side = l.root.s < 0 ? -1 : 1;
	const [mf, ms, mu] = carriedRound(
		l,
		{ f: uf, s: us, u: uu },
		side,
		l.mid.f - l.root.f,
		l.mid.s - l.root.s,
		l.mid.u - l.root.u,
	);
	let of = mf - POLE;
	let os = ms + side * POLE * 0.6;
	let ou = mu - POLE * 0.5;
	const k = of * uf + os * us + ou * uu;
	of -= uf * k;
	os -= us * k;
	ou -= uu * k;
	let n = Math.hypot(of, os, ou);
	if (n < POLE_NEAR) {
		const w = POLE_NEAR - n;
		const out = side * 0.6;
		const m = out * us - uf - 0.5 * uu;
		of -= w * (1 + uf * m);
		os += w * (out - us * m);
		ou -= w * (0.5 + uu * m);
		n = Math.hypot(of, os, ou);
	}
	if (n < 1e-6) {
		return armMoved({ ...l, mid: { ...l.mid, u: l.mid.u - 0.01 } }, by);
	}
	const mid = {
		f: l.root.f + uf * along + (of / n) * h,
		s: l.root.s + us * along + (os / n) * h,
		u: l.root.u + uu * along + (ou / n) * h,
	};
	return tip ? { root: l.root, mid, end, tip } : { root: l.root, mid, end };
};
