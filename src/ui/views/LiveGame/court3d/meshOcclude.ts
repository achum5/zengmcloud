import {
	boneIndex,
	type Mesh,
	MESH_BONES,
	MESH_KINDS,
	type Posed,
	restJoint,
	restOf,
} from "./meshBody.ts";

// HIS OWN SHADE ON HIM, AS HE IS POSED: an arm down his side takes the
// light off his ribs, his legs off each other, his head off his shoulders,
// the legs of his shorts off his thighs under them - and gives it back as
// they come apart. A render works that out a ray at a time; here each part
// of him is stood in for by a round-ended rod (his trunk two side by side,
// his head a ball), and each point of him asks each rod how much of the
// light it takes (see occludedAt, and gpu/men.ts VERT, which does the same
// on the card): of the light from all round him, and of the lights over
// him. Set against rays cast through him in the game's own poses, and its
// numbers fitted to them (tools/court3d-body/occluded.py, occluded_fit.py).
//
// What stays put on him whatever he does - where his sock goes into his
// shoe, under its laces, the folds of his uniform - is baked into the mesh
// instead (tools/court3d-body/shade.py: Mesh.shade), reckoned without what
// the rods account for.

const BONES: readonly string[] = MESH_BONES;

// The parts of him: which pieces each is (a point is of a part when its
// pieces hold PART_HOLD of it - and, of his shorts, when it is one of
// theirs: see partsOf), so not shaded by it.
// (shade.py has the same parts in the same order and the same rule: keep
// them alike.)
export const PART_HOLD = 0.15;
const TRUNK = /^(pelvis|spine\d|chest|neck\d|shoulder[LR])$/;
export const PARTS: readonly { name: string; of: RegExp }[] = [
	{ name: "trunkR", of: TRUNK },
	{ name: "trunkL", of: TRUNK },
	{ name: "head", of: /^head$/ },
	{ name: "upperR", of: /^(upperR|shoulderR)$/ },
	{ name: "upperL", of: /^(upperL|shoulderL)$/ },
	{ name: "foreR", of: /^(foreR|handR|(thumb|index|middle|ring|little)\dR)$/ },
	{ name: "foreL", of: /^(foreL|handL|(thumb|index|middle|ring|little)\dL)$/ },
	{ name: "handR", of: /^(handR|(thumb|index|middle|ring|little)\dR)$/ },
	{ name: "handL", of: /^(handL|(thumb|index|middle|ring|little)\dL)$/ },
	{ name: "thighR", of: /^thighR$/ },
	{ name: "thighL", of: /^thighL$/ },
	{ name: "shinR", of: /^shinR$/ },
	{ name: "shinL", of: /^shinL$/ },
	{ name: "footR", of: /^footR$/ },
	{ name: "footL", of: /^footL$/ },
	{ name: "shortsR", of: /^thighR$/ },
	{ name: "shortsL", of: /^thighL$/ },
];
export const CAPSULES = PARTS.length;
const PART = Object.fromEntries(PARTS.map((p, k) => [p.name, k])) as Record<
	string,
	number
>;
const SHORTS_BITS = (1 << PART.shortsR!) | (1 << PART.shortsL!);
const PART_OF = PARTS.map(({ of }) => BONES.map((b) => of.test(b)));
const SHORTS_KIND = MESH_KINDS.map((k) => k.startsWith("shorts"));

// THE NUMBERS (fitted: see occluded_fit.py, which has them by these names).
// Of the light from all round a point, a part takes so much (`gN`) of the
// share of the sky it fills (the square of the sine of the angle it
// fills), by how far round toward the point's normal it is - still counted
// so far (`hN`) past its horizon. Of the lights over him - a disc so wide
// (`spread`, radians) round the way to the key light: rows of lamps, not
// one - a part takes so much (`gK`) of what a ball `wK` times as thick
// would cover.
// (Against the rays over 39 poses, every point of him: the light from all
// round, r 0.80, mean miss 0.06 of it where no shade at all misses 0.12;
// the lights over him, r 0.75, 0.12 where none misses 0.23.)
export const OCCLUDE = {
	gN: 0.685,
	hN: 1.04,
	gK: 0.69,
	wK: 0.88,
	spread: (36 * Math.PI) / 180,
} as const;

// The parts as rods: each from one point to another (each held in a
// piece's frame, as his mesh's points are - see meshBody.ts), so thick at
// each end.
export type Capsules = {
	// Each end: the piece that holds it, and where in its frame (heights).
	bone: Uint8Array;
	local: Float32Array;
	// How thick at each end (heights), and whether it goes with the piece's
	// girth (his limbs do; his head, hands and feet are no thicker on a
	// bigger man than they are longer).
	r: Float32Array;
	girth: Uint8Array;
};
// (Two points and how thick at each, a part - see placeCapsules.)
export const CAPSULE_FLOATS = 8;

// His hand, a rod so thick (of its length) from so far along it to so far.
const HAND_R = 0.2;
const HAND_SPAN = [0.15, 0.8] as const;
// His trunk: from so far up it to so far, of the way from his hips to his
// chest - each end fitted to the points of him within so far of it.
const TRUNK_SPAN = [0, 0.9] as const;
const TRUNK_BAND = 0.2;
// His shoe: from behind his ankle to short of its toe (of the way from his
// ankle to his toe joint).
const SHOE_SPAN = [-0.15, 0.85] as const;
// His bare thigh so much thicker at his hip than it is by his knee.
const THIGH_TAPER = 1.3;

const mean = (xs: number[], or: number) =>
	xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : or;
const quantile = (xs: number[], q: number, or: number) => {
	if (!xs.length) {
		return or;
	}
	const s = [...xs].sort((a, b) => a - b);
	return s[
		Math.min(s.length - 1, Math.max(0, Math.round(q * (s.length - 1))))
	]!;
};

// The parts each point of the mesh is of, a bit each (never his shorts':
// see partsOf).
const heldBy = new WeakMap<Mesh, Uint32Array>();
const heldOf = (m: Mesh) => {
	let held = heldBy.get(m);
	if (!held) {
		held = new Uint32Array(m.n);
		for (let i = 0; i < m.n; i++) {
			let bits = 0;
			for (let k = 0; k < CAPSULES; k++) {
				let w = 0;
				for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
					if (PART_OF[k]![m.bone[j]!]) {
						w += m.weight[j]!;
					}
				}
				if (w >= PART_HOLD) {
					bits |= 1 << k;
				}
			}
			held[i] = bits & ~SHORTS_BITS;
		}
		heldBy.set(m, held);
	}
	return held;
};
// The parts point `i` of the mesh is of, as a corner of a face of kind
// `kind` (see MESH_KINDS): of his shorts only as a point of theirs - his
// bare thigh under their hem is not, and is shaded by them.
export const partsOf = (m: Mesh, i: number, kind: number): number => {
	const held = heldOf(m)[i]!;
	if (!SHORTS_KIND[kind]) {
		return held;
	}
	const side = MESH_KINDS[kind]!.endsWith("L") ? "L" : "R";
	return held | (1 << PART[`shorts${side}`]!);
};
// The parts a face of him is (face `t` of `faces`): a face of his shorts,
// his shorts'; any other, the parts of the piece that holds most of most
// of its corners. (What the rays of occluded.py and shade.py take a face
// to be: a point is shaded by a face here only if it is of none of its
// parts.)
export const faceParts = (
	m: Mesh,
	faces: { tris: Uint16Array; kind: Uint8Array },
	t: number,
): number => {
	const kind = faces.kind[t]!;
	if (SHORTS_KIND[kind]) {
		return 1 << PART[`shorts${MESH_KINDS[kind]!.endsWith("L") ? "L" : "R"}`]!;
	}
	const most = [0, 1, 2].map((c) => {
		const i = faces.tris[t * 3 + c]!;
		let w = -1;
		let b = 0;
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			if (m.weight[j]! > w) {
				w = m.weight[j]!;
				b = m.bone[j]!;
			}
		}
		return b;
	});
	const b = most[1] === most[2] ? most[1]! : most[0]!;
	let bits = 0;
	for (let k = 0; k < CAPSULES; k++) {
		if (PART_OF[k]![b]) {
			bits |= 1 << k;
		}
	}
	return bits & ~SHORTS_BITS;
};

const made = new WeakMap<Float32Array, Capsules>();
// The parts, fitted to the mesh as it is at rest - with its points where
// `LOCAL` has them (see meshBody.ts meshLocals: his shorts as long as his
// season's, or his `trousers` - the legs of his shorts then no part of
// their own: they hang smooth over them, no hem to shade his thigh): once
// each.
export const capsulesOf = (
	m: Mesh,
	LOCAL: Float32Array = m.local,
	trousers = false,
): Capsules => {
	const had = made.get(LOCAL);
	if (had) {
		return had;
	}
	const n = CAPSULES;
	const c: Capsules = {
		bone: new Uint8Array(n * 2),
		local: new Float32Array(n * 6),
		r: new Float32Array(n * 2),
		girth: new Uint8Array(n),
	};
	// Each of the body's own points: the piece that holds most of it (and
	// where in that piece), where it is at rest (heights), whether it is one
	// of his shorts'.
	const most = new Uint8Array(m.nBare);
	const at = new Uint32Array(m.nBare);
	const rest = new Float32Array(m.nBare * 3);
	for (let i = 0; i < m.nBare; i++) {
		let w = -1;
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const k = m.weight[j]!;
			if (k > w) {
				w = k;
				most[i] = m.bone[j]!;
				at[i] = j;
			}
			const R = restOf(m.bone[j]!);
			const l0 = LOCAL[j * 3]!;
			const l1 = LOCAL[j * 3 + 1]!;
			const l2 = LOCAL[j * 3 + 2]!;
			rest[i * 3]! += k * (R.h.f + R.a.f * l0 + R.f.f * l1 + R.s.f * l2);
			rest[i * 3 + 1]! += k * (R.h.s + R.a.s * l0 + R.f.s * l1 + R.s.s * l2);
			rest[i * 3 + 2]! += k * (R.h.u + R.a.u * l0 + R.f.u * l1 + R.s.u * l2);
		}
	}
	const shorts = new Uint8Array(m.nBare);
	for (let t = 0; t < m.kind.length; t++) {
		if (SHORTS_KIND[m.kind[t]!]) {
			for (let k = 0; k < 3; k++) {
				shorts[m.tris[t * 3 + k]!] = 1;
			}
		}
	}
	const set = (
		k: number,
		end: 0 | 1,
		bone: number,
		l: readonly [number, number, number],
		r: number,
	) => {
		c.bone[k * 2 + end] = bone;
		c.local.set(l, (k * 2 + end) * 3);
		c.r[k * 2 + end] = r;
	};
	const len = (from: string, to: string) => {
		const a = restJoint(from, 1);
		const b = restJoint(to, 1);
		return Math.hypot(b.f - a.f, b.s - a.s, b.u - a.u);
	};
	// The points a piece holds most of: how far along it each is (of its
	// length `L`) and how far out from its middle (heights).
	const round = (b: number, L: number, want: (i: number) => boolean) => {
		const out: { t: number; rho: number }[] = [];
		for (let i = 0; i < m.nBare; i++) {
			if (most[i] === b && want(i)) {
				const j = at[i]! * 3;
				out.push({
					t: LOCAL[j]! / L,
					rho: Math.hypot(LOCAL[j + 1]!, LOCAL[j + 2]!),
				});
			}
		}
		return out;
	};
	const within = (pts: { t: number; rho: number }[], t0: number, t1: number) =>
		pts.filter((p) => p.t > t0 && p.t < t1).map((p) => p.rho);
	// A limb's piece, joint to joint: as thick at each end as the body's
	// own points round it there are from its middle.
	const limb = (
		k: number,
		name: string,
		from: string,
		to: string,
		span: readonly [number, number] = [0, 1],
	) => {
		const b = boneIndex(name);
		const L = len(from, to);
		const pts = round(b, L, () => true);
		const near = within(pts, 0.08, 0.4);
		const far = within(pts, 0.6, 0.92);
		const all = mean([...near, ...far], 0.03);
		set(k, 0, b, [span[0] * L, 0, 0], mean(near, all));
		set(k, 1, b, [span[1] * L, 0, 0], mean(far, all));
		c.girth[k] = 1;
	};
	const pelvis = boneIndex("pelvis");
	const chest = boneIndex("chest");
	for (const [k, { name }] of PARTS.entries()) {
		const s = name.slice(-1);
		if (name.startsWith("trunk")) {
			// His trunk two rods side by side, as deep as he is front to back
			// and so far apart as makes them as wide as he is - at his hips and
			// at his chest.
			const L = len("pelvis", "chest");
			const low = restJoint("pelvis", 1);
			const ends = TRUNK_SPAN.map((t0) => {
				const fwd: number[] = [];
				const side: number[] = [];
				for (let i = 0; i < m.nBare; i++) {
					// (None of his arms: they hang by his hips as he is made.)
					if (m.arm[i]! > 127) {
						continue;
					}
					if (Math.abs((rest[i * 3 + 2]! - low.u) / L - t0) < TRUNK_BAND) {
						fwd.push(rest[i * 3]! - low.f);
						side.push(Math.abs(rest[i * 3 + 1]! - low.s));
					}
				}
				const front = quantile(fwd, 0.93, 0.05);
				const back = quantile(fwd, 0.07, -0.05);
				const r = (front - back) / 2;
				const wide = quantile(side, 0.93, 0.1);
				return {
					l0: t0 * L,
					mid: (front + back) / 2,
					out: Math.max(0, wide - r),
					r,
				};
			});
			const sign = s === "L" ? 1 : -1;
			for (const [e, end] of ends.entries()) {
				set(
					k,
					e as 0 | 1,
					e === 0 ? pelvis : chest,
					[end.l0, end.mid, sign * end.out],
					end.r,
				);
			}
			c.girth[k] = 1;
		} else if (name === "head") {
			// (A ball where his head is, as big as it: see placeCapsules.)
			const b = boneIndex("head");
			set(k, 0, b, [0, 0, 0], 1);
			set(k, 1, b, [0, 0, 0], 1);
		} else if (name.startsWith("upper")) {
			limb(k, name, `shoulder${s}`, `elbow${s}`);
		} else if (name.startsWith("fore")) {
			limb(k, name, `elbow${s}`, `wrist${s}`);
		} else if (name.startsWith("hand")) {
			const b = boneIndex(name);
			const L = len(`wrist${s}`, `handTip${s}`);
			set(k, 0, b, [L * HAND_SPAN[0], 0, 0], L * HAND_R);
			set(k, 1, b, [L * HAND_SPAN[1], 0, 0], L * HAND_R);
		} else if (name.startsWith("thigh") || name.startsWith("shorts")) {
			// His bare thigh, as thick as it is by his knee and thicker at his
			// hip; the leg of his shorts round it, from his hip to short of its
			// hem (by how thick it is there: a rod's end is round).
			const b = boneIndex(`thigh${s}`);
			const L = len(`hip${s}`, `knee${s}`);
			const bare = round(b, L, (i) => !shorts[i]);
			const leg = round(b, L, (i) => shorts[i] === 1);
			const hem = leg.reduce((t, p) => Math.max(t, p.t), 0);
			const thick = mean(within(bare, Math.max(0.55, hem), 0.95), 0.035);
			if (name.startsWith("thigh")) {
				set(k, 0, b, [0, 0, 0], thick * THIGH_TAPER);
				set(k, 1, b, [L, 0, 0], thick);
			} else {
				const all = mean(
					leg.map((p) => p.rho),
					thick * THIGH_TAPER,
				);
				const top = mean(within(leg, 0.08, 0.4), all);
				const low = mean(within(leg, hem - 0.2, hem + 0.01), all);
				const end = Math.max(0.05, hem - (0.5 * low) / L);
				set(k, 0, b, [0, 0, 0], trousers ? 0 : top);
				set(k, 1, b, [end * L, 0, 0], trousers ? 0 : low);
			}
			c.girth[k] = 1;
		} else if (name.startsWith("shin")) {
			limb(k, name, `knee${s}`, `ankle${s}`);
		} else {
			limb(k, name, `ankle${s}`, `toe${s}`, SHOE_SPAN);
			c.girth[k] = 0;
		}
	}
	made.set(LOCAL, c);
	return c;
};

// The parts where he has them, posed (his frame, feet): for each, one end
// and how thick there, the other end and how thick there (CAPSULE_FLOATS)
// - into `out`. `headR`: his head's radius (feet).
const HEAD_K = PART.head!;
const HEAD_REST = (() => {
	const R = restOf(boneIndex("head"));
	const up = restJoint("head", 1);
	return Math.hypot(up.f - R.h.f, up.s - R.h.s, up.u - R.h.u);
})();
// (His neck's piece stops so far short of where his head is, head radii:
// see meshBody.ts NECK_UNDER.)
const HEAD_UP = 0.2;
export const placeCapsules = (
	c: Capsules,
	bones: readonly Posed[],
	H: number,
	headR: number,
	out: Float32Array,
) => {
	for (let i = 0; i < CAPSULES * 2; i++) {
		const k = i >> 1;
		const { fr, ax, rad } = bones[c.bone[i]!]!;
		let l0 = c.local[i * 3]! * ax * H;
		const l1 = c.local[i * 3 + 1]! * rad * H;
		const l2 = c.local[i * 3 + 2]! * rad * H;
		let r = c.r[i]! * (c.girth[k] ? rad : 1) * H;
		if (k === HEAD_K) {
			l0 = HEAD_REST * ax * H + headR * HEAD_UP;
			r = headR;
		}
		const o = i * 4;
		out[o] = fr.h.f + fr.a.f * l0 + fr.f.f * l1 + fr.s.f * l2;
		out[o + 1] = fr.h.s + fr.a.s * l0 + fr.f.s * l1 + fr.s.s * l2;
		out[o + 2] = fr.h.u + fr.a.u * l0 + fr.f.u * l1 + fr.s.u * l2;
		out[o + 3] = r;
	}
	return out;
};

// THE WAY TO THE KEY LIGHT, in the frame the camera's ways are given in:
// over him, toward the camera and to its left (as meshGl.ts realLit has
// it) - `toward` the camera and to its `right`, `up`.
export const KEY_TOWARD = 0.35;
export const KEY_LEFT = 0.4;
export const keyWay = (
	toward: readonly [number, number, number],
	right: readonly [number, number, number],
	up: readonly [number, number, number],
	out: Float32Array | number[] = [0, 0, 0],
) => {
	const flat = (v: readonly [number, number, number]) => {
		const d = v[0] * up[0] + v[1] * up[1] + v[2] * up[2];
		const x = v[0] - up[0] * d;
		const y = v[1] - up[1] * d;
		const z = v[2] - up[2] * d;
		const l = Math.hypot(x, y, z);
		return l > 1e-4 ? [x / l, y / l, z / l] : [0, 0, 0];
	};
	const hv = flat(toward);
	const side = flat(right);
	let l = 0;
	for (let k = 0; k < 3; k++) {
		out[k] = up[k]! + hv[k]! * KEY_TOWARD - side[k]! * KEY_LEFT;
		l += out[k]! * out[k]!;
	}
	l = Math.sqrt(l) || 1;
	for (let k = 0; k < 3; k++) {
		out[k]! /= l;
	}
	return out;
};

// HOW MUCH OF THE LIGHT A POINT OF HIM KEEPS, for the rest of him: `p`
// where it is and `n` its normal (his frame, feet), `key` the way to the
// key light, `caps` his parts as placed, `of` the parts it is itself of
// (see partsOf). Of the light from all round it, and of the lights over
// him (1: all of it). What gpu/men.ts VERT does on the card - kept alike.
export const occludedAt = (
	p: readonly [number, number, number],
	n: readonly [number, number, number],
	key: readonly [number, number, number] | Float32Array | number[],
	caps: Float32Array,
	of: number,
): [number, number] => {
	const { gN, hN, gK, wK, spread } = OCCLUDE;
	const cs = Math.cos(spread);
	const ss = Math.sin(spread);
	let round = 1;
	let over = 1;
	for (let k = 0; k < CAPSULES; k++) {
		if ((of >> k) & 1) {
			continue;
		}
		const o = k * CAPSULE_FLOATS;
		const bax = caps[o + 4]! - caps[o]!;
		const bay = caps[o + 5]! - caps[o + 1]!;
		const baz = caps[o + 6]! - caps[o + 2]!;
		const pax = p[0] - caps[o]!;
		const pay = p[1] - caps[o + 1]!;
		const paz = p[2] - caps[o + 2]!;
		const c2 = Math.max(bax * bax + bay * bay + baz * baz, 1e-6);
		const e = pax * bax + pay * bay + paz * baz;
		const h = Math.min(1, Math.max(0, e / c2));
		// The light from all round: the part where it is nearest him.
		{
			const dx = bax * h - pax;
			const dy = bay * h - pay;
			const dz = baz * h - paz;
			const l = Math.max(Math.hypot(dx, dy, dz), 1e-6);
			const r = caps[o + 3]! + (caps[o + 7]! - caps[o + 3]!) * h;
			const x = Math.min(1, r / l);
			const cosN = (n[0] * dx + n[1] * dy + n[2] * dz) / l;
			const facing = Math.min(1, Math.max(0, (cosN + hN * x) / (1 + hN * x)));
			round *= 1 - Math.min(1, gN * x * x * facing);
		}
		// The lights over him: the part where it comes nearest the way to
		// them - the angle it fills there, and the lights' disc, by their
		// cosines (no trigonometry on the card).
		{
			const b = bax * key[0]! + bay * key[1]! + baz * key[2]!;
			const d0 = pax * key[0]! + pay * key[1]! + paz * key[2]!;
			const den = c2 - b * b;
			let s = den > 1e-6 ? Math.min(1, Math.max(0, (e - b * d0) / den)) : h;
			if (s * b - d0 < 0) {
				s = h;
			}
			const dx = bax * s - pax;
			const dy = bay * s - pay;
			const dz = baz * s - paz;
			const l = Math.max(Math.hypot(dx, dy, dz), 1e-6);
			const r = caps[o + 3]! + (caps[o + 7]! - caps[o + 3]!) * s;
			const x = Math.min(1, (r * wK) / l);
			const ca = Math.sqrt(1 - x * x);
			const ct = (key[0]! * dx + key[1]! * dy + key[2]! * dz) / l;
			const u = Math.min(
				1,
				Math.max(0, (ca * cs + x * ss - ct) / (2 * x * ss + 1e-6)),
			);
			const full = Math.min(1, (1 - ca) / (1 - cs));
			over *= 1 - Math.min(1, gK * full * (1 - u * u * (3 - 2 * u)));
		}
	}
	return [round, over];
};

// (The parts a point of his hand is of - 0 his right, 1 his left: his
// hands are sculpted over him on the card, no points of his mesh, see
// sculpt.ts MESH_KEEPS.)
export const HAND_OF = [
	(1 << PART.handR!) | (1 << PART.foreR!),
	(1 << PART.handL!) | (1 << PART.foreL!),
] as const;

// (The parts a point of his head with depth is of: see gpu/heads3d.ts.)
export const HEAD_OF = 1 << PART.head!;

// The same, for the card (gpu/men.ts VERT): `cap(k, e)` each part's end
// there - where it is, and how thick.
const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
export const OCCLUDED_GLSL = `
vec2 occluded(vec3 p, vec3 n, vec3 key, int of) {
	float sky = 1.0;
	float lamp = 1.0;
	for (int k = 0; k < ${CAPSULES}; k++) {
		if (((of >> k) & 1) == 1) {
			continue;
		}
		vec4 a = cap(k, 0);
		vec4 b = cap(k, 1);
		vec3 ba = b.xyz - a.xyz;
		vec3 pa = p - a.xyz;
		float c2 = max(dot(ba, ba), 1e-6);
		float e = dot(pa, ba);
		float h = clamp(e / c2, 0.0, 1.0);
		vec3 d = ba * h - pa;
		float l = max(length(d), 1e-6);
		float x = min(1.0, mix(a.w, b.w, h) / l);
		float facing = clamp(
			(dot(n, d) / l + ${f(OCCLUDE.hN)} * x) / (1.0 + ${f(OCCLUDE.hN)} * x), 0.0, 1.0);
		sky *= 1.0 - min(1.0, ${f(OCCLUDE.gN)} * x * x * facing);
		float bk = dot(ba, key);
		float d0 = dot(pa, key);
		float den = c2 - bk * bk;
		float s = den > 1e-6 ? clamp((e - bk * d0) / den, 0.0, 1.0) : h;
		if (s * bk - d0 < 0.0) {
			s = h;
		}
		d = ba * s - pa;
		l = max(length(d), 1e-6);
		x = min(1.0, mix(a.w, b.w, s) * ${f(OCCLUDE.wK)} / l);
		float ca = sqrt(1.0 - x * x);
		float u = clamp(
			(ca * ${f(Math.cos(OCCLUDE.spread))} + x * ${f(Math.sin(OCCLUDE.spread))} - dot(key, d) / l)
				/ (2.0 * x * ${f(Math.sin(OCCLUDE.spread))} + 1e-6),
			0.0, 1.0);
		float full = min(1.0, (1.0 - ca) * ${f(1 / (1 - Math.cos(OCCLUDE.spread)))});
		lamp *= 1.0 - min(1.0, ${f(OCCLUDE.gK)} * full * (1.0 - u * u * (3.0 - 2.0 * u)));
	}
	return vec2(sky, lamp);
}
`;
// (The same at half precision - each part's ends, the point and where the
// light comes from as near as they are, the rest worked out in half the
// bits: for a test of the card, see gpu/bench.ts. Where the light runs
// along a part, as near as the rest: a half's bits too few to tell
// which point of it is nearest the light's way.)
export const OCCLUDED_HALF_GLSL = `
vec2 occludedHalf(vec3 p, vec3 n, vec3 key, int of) {
	mediump float sky = 1.0;
	mediump float lamp = 1.0;
	mediump vec3 nh = n;
	mediump vec3 kh = key;
	for (int k = 0; k < ${CAPSULES}; k++) {
		if (((of >> k) & 1) == 1) {
			continue;
		}
		vec4 a = cap(k, 0);
		vec4 b = cap(k, 1);
		vec3 baF = b.xyz - a.xyz;
		vec3 paF = p - a.xyz;
		mediump vec3 ba = baF;
		mediump vec3 pa = paF;
		mediump float ra = a.w;
		mediump float rb = b.w;
		mediump float c2 = max(dot(ba, ba), 1e-4);
		mediump float e = dot(pa, ba);
		mediump float h = clamp(e / c2, 0.0, 1.0);
		mediump vec3 d = ba * h - pa;
		mediump float l = max(length(d), 1e-3);
		mediump float x = min(1.0, mix(ra, rb, h) / l);
		mediump float facing = clamp(
			(dot(nh, d) / l + ${f(OCCLUDE.hN)} * x) / (1.0 + ${f(OCCLUDE.hN)} * x), 0.0, 1.0);
		sky *= 1.0 - min(1.0, ${f(OCCLUDE.gN)} * x * x * facing);
		float c2F = max(dot(baF, baF), 1e-6);
		float bk = dot(baF, key);
		float d0 = dot(paF, key);
		float den = c2F - bk * bk;
		float sF = den > 1e-6 ? clamp((dot(paF, baF) - bk * d0) / den, 0.0, 1.0) : float(h);
		if (sF * bk - d0 < 0.0) {
			sF = h;
		}
		mediump float s = sF;
		d = ba * s - pa;
		l = max(length(d), 1e-3);
		x = min(1.0, mix(ra, rb, s) * ${f(OCCLUDE.wK)} / l);
		mediump float ca = sqrt(1.0 - x * x);
		mediump float u = clamp(
			(ca * ${f(Math.cos(OCCLUDE.spread))} + x * ${f(Math.sin(OCCLUDE.spread))} - dot(kh, d) / l)
				/ (2.0 * x * ${f(Math.sin(OCCLUDE.spread))} + 1e-3),
			0.0, 1.0);
		mediump float full = min(1.0, (1.0 - ca) * ${f(1 / (1 - Math.cos(OCCLUDE.spread)))});
		lamp *= 1.0 - min(1.0, ${f(OCCLUDE.gK)} * full * (1.0 - u * u * (3.0 - 2.0 * u)));
	}
	return vec2(sky, lamp);
}
`;
