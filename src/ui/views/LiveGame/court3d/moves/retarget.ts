// REAL MOVEMENT ON ONE OF OUR MEN. A captured frame (his joints in his own
// frame, legs - see library.ts) put onto a Body: each bone pointing the way
// the captured man's did, as long as ours is; his hips as high off the
// floor, for his legs, as the captured man's were; his trunk leant, tipped
// and turned as his was (see turnUpper).

import {
	type Body,
	type Limb,
	type Skeleton,
	TOE_JOINT,
	turnUpper,
	type V3,
} from "../poses.ts";
import { AT, type JointName } from "./library.ts";

export type Carried = {
	sk: Skeleton;
	// Degrees, as a Pose has them.
	lean: number;
	twist: number;
	tilt: number;
};

const DEG = 180 / Math.PI;

// His trunk as the captured man's (degrees, as a Pose has them): leant
// forward, tipped to his side, his shoulders turned on his hips (see
// turnUpper) - whatever his size. Up from between his hips to between his
// shoulders: the capture's own spine bends most low down, so the bottom of
// it alone leans him over far further than he is.
const mid = (j: Float32Array, a: JointName, b: JointName): V3 => {
	const p = AT[a] * 3;
	const q = AT[b] * 3;
	return {
		f: (j[p + 2]! + j[q + 2]!) / 2,
		s: (j[p]! + j[q]!) / 2,
		u: (j[p + 1]! + j[q + 1]!) / 2,
	};
};
export const trunkOf = (j: Float32Array) => {
	const lh = AT.lhipjoint * 3;
	const rh = AT.rhipjoint * 3;
	const la = AT.lclavicle * 3;
	const ra = AT.rclavicle * 3;
	// (Asked of every man of every picture: numbers, nothing made to hold them.)
	const df0 = (j[la + 2]! + j[ra + 2]!) / 2 - (j[lh + 2]! + j[rh + 2]!) / 2;
	const ds0 = (j[la]! + j[ra]!) / 2 - (j[lh]! + j[rh]!) / 2;
	const du0 = (j[la + 1]! + j[ra + 1]!) / 2 - (j[lh + 1]! + j[rh + 1]!) / 2;
	const n = Math.hypot(df0, ds0, du0) || 1;
	const lean = Math.asin(Math.max(-1, Math.min(1, df0 / n))) * DEG;
	const tilt = Math.atan2(ds0 / n, du0 / n) * DEG;
	// (Across his shoulders: untipped, then square to his leant spine.)
	const s = j[la]! - j[ra]!;
	const u = j[la + 1]! - j[ra + 1]!;
	const tr = -tilt / DEG;
	const vs = s * Math.cos(tr) + u * Math.sin(tr);
	const vu = -s * Math.sin(tr) + u * Math.cos(tr);
	const df = Math.sin(lean / DEG);
	const du = Math.cos(lean / DEG);
	const twist = Math.atan2((j[la + 2]! - j[ra + 2]!) * -du + vu * df, vs) * DEG;
	return { lean, twist, tilt };
};

// His legs (right, left) into `r` and `l`: from his hips - where the
// captured man's were in his frame, across them the way his were, as wide
// as ours - to his ankles where that man's were, his bones as long as ours
// (see HIS FEET WHERE HIS WERE); then down on the floor, his lower ankle as
// high off it as the captured man's was, his hips with it. Between his hips,
// into `pelvis`.
const at3 = (j: Float32Array, n: JointName, L: number, up: number, o: V3) => {
	const k = AT[n] * 3;
	o.f = j[k + 2]! * L;
	o.s = j[k]! * L;
	o.u = up + j[k + 1]! * L;
	return o;
};
const A = { f: 0, s: 0, u: 0 };
const Z = { f: 0, s: 0, u: 0 };
const wayOf = (j: Float32Array, from: JointName, to: JointName, o: V3) => {
	at3(j, from, 1, 0, A);
	at3(j, to, 1, 0, Z);
	const f = Z.f - A.f;
	const s = Z.s - A.s;
	const u = Z.u - A.u;
	const n = Math.hypot(f, s, u) || 1;
	o.f = f / n;
	o.s = s / n;
	o.u = u / n;
	return o;
};
const D1 = { f: 0, s: 0, u: 0 };
// (His joints down a leg and down an arm, a side.)
const LEG_JOINTS = {
	l: ["lhipjoint", "lfemur", "ltibia", "ltoes"],
	r: ["rhipjoint", "rfemur", "rtibia", "rtoes"],
} as const;
const ARM_JOINTS = {
	l: ["lclavicle", "lhumerus", "lradius", "lfingers"],
	r: ["rclavicle", "rhumerus", "rradius", "rfingers"],
} as const;
const LH = { f: 0, s: 0, u: 0 };
const RH = { f: 0, s: 0, u: 0 };
// HIS FEET WHERE HIS WERE. A leg as long as the other man's all told, but not his
// thigh as long as his thigh and his shin as his shin, nor his hips as wide: each
// bone laid the way that man's lay, his ankle came out somewhere else for every
// bend of his knee, and a foot he stood on crept about under him as he sank and
// rose. So his ankle goes where that man's was, off the middle of his hips, and his
// knee out the same way as his, as far as his own bones have it.
// (Never quite straight.)
const LEG_STRAIGHT = 0.9995;
export const legsInto = (
	b: Body,
	j: Float32Array,
	r: Limb,
	l: Limb,
	pelvis: V3,
) => {
	const L = b.thigh + b.shin;
	at3(j, "lhipjoint", L, b.ankleH, LH);
	at3(j, "rhipjoint", L, b.ankleH, RH);
	pelvis.f = (LH.f + RH.f) / 2;
	pelvis.s = (LH.s + RH.s) / 2;
	pelvis.u = (LH.u + RH.u) / 2;
	// (Across his hips, to his left.)
	wayOf(j, "rhipjoint", "lhipjoint", D1);
	const af = D1.f;
	const as = D1.s;
	const au = D1.u;
	const leg = (s: "l" | "r", side: 1 | -1, o: Limb) => {
		const R = o.root;
		const [hip, femur, tibia, toes] = LEG_JOINTS[s];
		R.f = pelvis.f + side * b.hipW * af;
		R.s = pelvis.s + side * b.hipW * as;
		R.u = pelvis.u + side * b.hipW * au;
		// (To where his ankle was, off his hips, his leg as long as that one's.)
		at3(j, tibia, L, b.ankleH, o.end);
		let uf = o.end.f - R.f;
		let us = o.end.s - R.s;
		let uu = o.end.u - R.u;
		const far = Math.sqrt(uf * uf + us * us + uu * uu) || 1e-6;
		uf /= far;
		us /= far;
		uu /= far;
		const d = Math.max(
			Math.abs(b.thigh - b.shin) + 1e-3,
			Math.min(L * LEG_STRAIGHT, far),
		);
		if (d !== far) {
			o.end.f = R.f + uf * d;
			o.end.s = R.s + us * d;
			o.end.u = R.u + uu * d;
		}
		// (His knee out from that line the way it was.)
		wayOf(j, hip, femur, D1);
		const on = D1.f * uf + D1.s * us + D1.u * uu;
		let kf = D1.f - uf * on;
		let ks = D1.s - us * on;
		let ku = D1.u - uu * on;
		const kl = Math.sqrt(kf * kf + ks * ks + ku * ku);
		if (kl > 1e-5) {
			kf /= kl;
			ks /= kl;
			ku /= kl;
		} else {
			kf = 1;
			ks = 0;
			ku = 0;
		}
		const down = (b.thigh * b.thigh - b.shin * b.shin + d * d) / (2 * d);
		const out = Math.sqrt(Math.max(0, b.thigh * b.thigh - down * down));
		o.mid.f = R.f + uf * down + kf * out;
		o.mid.s = R.s + us * down + ks * out;
		o.mid.u = R.u + uu * down + ku * out;
		wayOf(j, tibia, toes, D1);
		const t = o.tip!;
		t.f = o.end.f + D1.f * b.foot * TOE_JOINT;
		t.s = o.end.s + D1.s * b.foot * TOE_JOINT;
		t.u = o.end.u + D1.u * b.foot * TOE_JOINT;
	};
	leg("r", -1, r);
	leg("l", 1, l);
	const k = Math.min(j[AT.ltibia * 3 + 1]!, j[AT.rtibia * 3 + 1]!);
	const drop = b.ankleH + k * L - Math.min(r.end.u, l.end.u);
	for (const o of [r, l]) {
		o.root.u += drop;
		o.mid.u += drop;
		o.end.u += drop;
		o.tip!.u += drop;
	}
	pelvis.u += drop;
};
const limb = (): Limb => ({
	root: { f: 0, s: 0, u: 0 },
	mid: { f: 0, s: 0, u: 0 },
	end: { f: 0, s: 0, u: 0 },
	tip: { f: 0, s: 0, u: 0 },
});

export const carriedOn = (b: Body, j: Float32Array): Carried => {
	const along = (p: V3, d: V3, l: number): V3 => ({
		f: p.f + d.f * l,
		s: p.s + d.s * l,
		u: p.u + d.u * l,
	});
	const legR = limb();
	const legL = limb();
	const pelvis = { f: 0, s: 0, u: 0 };
	legsInto(b, j, legR, legL, pelvis);
	const { lean, twist, tilt } = trunkOf(j);
	const df = Math.sin(lean / DEG);
	const du = Math.cos(lean / DEG);
	const turn = turnUpper({ lean, twist, tilt, sideBend: 0 }, pelvis, b.torso);
	const chest0 = {
		f: pelvis.f + df * b.torso,
		s: pelvis.s,
		u: pelvis.u + du * b.torso,
	};
	const chest = turn(chest0);
	const armOf = (s: "l" | "r", side: 1 | -1): Limb => {
		const root = turn({
			f: chest0.f,
			s: chest0.s + side * b.shoulderW,
			u: chest0.u - b.shoulderDrop,
		});
		const [clavicle, humerus, radius, fingers] = ARM_JOINTS[s];
		const elbow = along(root, wayOf(j, clavicle, humerus, D1), b.upper);
		const wrist = along(elbow, wayOf(j, humerus, radius, D1), b.fore);
		const tip = along(wrist, wayOf(j, radius, fingers, D1), b.handR * 2.2);
		return { root, mid: elbow, end: wrist, tip };
	};
	// (His head the way it goes from between his shoulders.)
	const sh = mid(j, "lclavicle", "rclavicle");
	const hd = mid(j, "head", "head");
	const hn = Math.hypot(hd.f - sh.f, hd.s - sh.s, hd.u - sh.u) || 1;
	const head = along(
		chest,
		{ f: (hd.f - sh.f) / hn, s: (hd.s - sh.s) / hn, u: (hd.u - sh.u) / hn },
		b.neck + b.headR,
	);
	return {
		sk: {
			pelvis,
			chest,
			head,
			legR,
			legL,
			armR: armOf("r", -1),
			armL: armOf("l", 1),
		},
		lean,
		twist,
		tilt,
	};
};

// The leg reaching from its hip to `to` (his frame), its knee bent in the
// plane it was in.
export const reach = (l: Limb, to: V3, thigh: number, shin: number): Limb => {
	const R = l.root;
	const d0 = { f: to.f - R.f, s: to.s - R.s, u: to.u - R.u };
	const n = Math.hypot(d0.f, d0.s, d0.u) || 1;
	const d = Math.min(
		thigh + shin - 1e-3,
		Math.max(Math.abs(thigh - shin) + 1e-3, n),
	);
	const u = { f: d0.f / n, s: d0.s / n, u: d0.u / n };
	const k = { f: l.mid.f - R.f, s: l.mid.s - R.s, u: l.mid.u - R.u };
	const ku = k.f * u.f + k.s * u.s + k.u * u.u;
	let v = { f: k.f - u.f * ku, s: k.s - u.s * ku, u: k.u - u.u * ku };
	const vn = Math.hypot(v.f, v.s, v.u);
	v =
		vn > 1e-6
			? { f: v.f / vn, s: v.s / vn, u: v.u / vn }
			: { f: 1, s: 0, u: 0 };
	const cosA = (thigh * thigh + d * d - shin * shin) / (2 * thigh * d);
	const A = Math.acos(Math.max(-1, Math.min(1, cosA)));
	const mid = {
		f: R.f + thigh * (Math.cos(A) * u.f + Math.sin(A) * v.f),
		s: R.s + thigh * (Math.cos(A) * u.s + Math.sin(A) * v.s),
		u: R.u + thigh * (Math.cos(A) * u.u + Math.sin(A) * v.u),
	};
	const end = { f: R.f + u.f * d, s: R.s + u.s * d, u: R.u + u.u * d };
	const tip = l.tip && {
		f: l.tip.f + (end.f - l.end.f),
		s: l.tip.s + (end.s - l.end.s),
		u: l.tip.u + (end.u - l.end.u),
	};
	return { root: R, mid, end, ...(tip ? { tip } : {}) };
};
