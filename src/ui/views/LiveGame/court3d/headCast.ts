import {
	BEARD_POINT,
	beardStyle,
	BROWS_ID,
	type HeadBeard,
} from "./beard3d.ts";
import {
	CARD_FILES,
	CARD_POINT,
	cardsAtlas,
	cardsCombed,
	cardsThin,
	scalpAt,
	scalpUnder,
	type HairCards,
} from "./hairCards.ts";
import {
	HEAD_POINT,
	PART3D,
	PIC_CLOTH,
	PIC_HAIR,
	PIC_LIP,
	PIC_SKIN,
	type HeadDeep,
} from "./headGeo.ts";
import { WEAR_POINT, type WearMesh } from "./headWear.ts";
import { scalpShadeAt, stubbleAt } from "./stubble.ts";

// HIS HEAD SEEN SMALL, CAST FROM HIS OWN: what is seen of it from every way
// round - his face, his ears, his hair, his beard - as one skin with one
// small picture on it. His head as made is a mesh of him, one for each ear
// and each part of his face, his hair in hundreds of cards, his beard in
// layers: each drawn on its own, most of it under the rest or thinner than a
// pixel at the size heads are from the broadcast's camera (half of them under
// 8 px round, one in a hundred over 16) - half of what a head cost the card
// was his hair, a third his skin's close-up work, and a phone held it all for
// some seventy people a game. So from the middle of his head, every way out:
// how far out the last of him is there, which way it faces, and its color -
// all of his head there is to see at that size, some 20 KB of it, every
// head's points in the same order so that all of them are drawn at once (see
// gpu/headCasts.ts). Who comes close is drawn with his head as made.

// (His skin's points: so many round him and down him - the round's last its
// first again - and his picture's pixels.)
export const CAST = {
	across: 40,
	down: 24,
	pic: { w: 64, h: 48 },
	// (Each point's place, whole numbers of so many to a faces.js unit.)
	unit: 48,
} as const;
export const CAST_POINTS = (CAST.across + 1) * (CAST.down + 1);
// (How round his face - the front of him - has more of the points and the
// picture than his back: so much of an even share at the back's cost.)
const FRONT = 0.55;
// (Looked at so many times as finely as the picture is, each way.)
const FINE = 2;
// (Where a cast's point is is of the furthest out round it more than the
// rest - a mean of them to their twelfth power: his hair's outline its
// locks', not the gaps' between them.)
const OUT_POWER = 12;

export type HeadCast = {
	// Each point: where it is (CAST.unit), which way it faces (an
	// octahedron's two bytes in one number) - four numbers.
	points: Int16Array<ArrayBuffer>;
	// His color there (RGB), and how much of it is skin (the rest hair and
	// cloth).
	pic: Uint8Array<ArrayBuffer>;
	// (How far it reaches from the middle of his face - faces.js units.)
	reach: number;
};

// THE LOCKS OF HAIR ON HIS CARDS, SMALL: each picture of them (see
// hairCards.ts cardsAtlas) at the size a cast needs - how lit a lock is
// there, how much of it is hair (tools/hair/small.py).
export type Locks = { w: number; h: number; px: Uint8Array };
export const LOCKS_URL = "/img/hair/cards/small.bin?v=1";
export const parseLocks = (b: ArrayBuffer): Map<string, Locks> => {
	const v = new DataView(b);
	const out = new Map<string, Locks>();
	if (v.getUint32(0, true) !== 0x4b434f4c) {
		return out;
	}
	const n = v.getUint32(4, true);
	let at = 8 + n * 12;
	for (let i = 0; i < n; i++) {
		const o = 8 + i * 12;
		let name = "";
		for (let k = 0; k < 8 && v.getUint8(o + k) !== 0; k++) {
			name += String.fromCodePoint(v.getUint8(o + k));
		}
		const w = v.getUint16(o + 8, true);
		const h = v.getUint16(o + 10, true);
		out.set(name, { w, h, px: new Uint8Array(b, at, w * h * 2) });
		at += w * h * 2;
	}
	return out;
};
let locks: Promise<Map<string, Locks>> | undefined;
export const loadLocks = (): Promise<Map<string, Locks>> => {
	locks ??= fetch(LOCKS_URL)
		.then((r) => (r.ok ? r.arrayBuffer() : Promise.reject(new Error())))
		.then(parseLocks)
		.catch(() => {
			locks = undefined;
			return new Map<string, Locks>();
		});
	return locks;
};

const clamp01 = (v: number) => Math.max(0, Math.min(1, v));
const sm = (a: number, b: number, x: number) => {
	const t = clamp01((x - a) / (b - a));
	return t * t * (3 - 2 * t);
};

// THE WAYS ROUND: across the picture (0 - 1: his back, his left, his front
// at a half, his right, his back again) and down it (his crown to under his
// jaw).
const roundAt = (u: number) => {
	const s = u * 2 - 1;
	return Math.PI * (FRONT * s + (1 - FRONT) * s * s * s);
};
// (And back: where across the picture so far round is - looked up.)
const BACK_N = 1024;
const backOf = (() => {
	const t = new Float32Array(BACK_N + 1);
	let u = 0;
	for (let i = 0; i <= BACK_N; i++) {
		const a = (i / BACK_N) * 2 * Math.PI - Math.PI;
		for (let k = 0; k < 30; k++) {
			const s = u * 2 - 1;
			const f = roundAt(u) - a;
			const d = 2 * Math.PI * (FRONT + 3 * (1 - FRONT) * s * s);
			const step = f / d;
			u = clamp01(u - step);
			if (Math.abs(step) < 1e-6) {
				break;
			}
		}
		t[i] = u;
	}
	return t;
})();
const acrossOf = (a: number) =>
	backOf[Math.round((a / (2 * Math.PI) + 0.5) * BACK_N)]!;

const S = { w: CAST.pic.w * FINE, h: CAST.pic.h * FINE };
// (Each look's way out from the middle of him.)
const WAYS = (() => {
	const d = new Float32Array(S.w * S.h * 3);
	for (let j = 0; j < S.h; j++) {
		const f = (Math.PI * (j + 0.5)) / S.h;
		for (let i = 0; i < S.w; i++) {
			const a = roundAt((i + 0.5) / S.w);
			const o = (j * S.w + i) * 3;
			d[o] = Math.sin(f) * Math.sin(a);
			d[o + 1] = -Math.cos(f);
			d[o + 2] = Math.sin(f) * Math.cos(a);
		}
	}
	return d;
})();

// WHAT IS PAINTED at a look at one of his faces: its corners' shares there
// (b0, b1, b2) - its color into `ink` (RGB 0 - 255, how much is skin, which
// way it faces), false where there is nothing of it.
type Ink = Float32Array;
type Paint = (
	a: number,
	b: number,
	c: number,
	ba: number,
	bb: number,
	bc: number,
	ink: Ink,
	look: number,
) => boolean;

type Seen = {
	r: Float32Array;
	// (RGB, skin; the way it faces.)
	ink: Float32Array;
};
const INK = 7;

// Every one of these faces, looked at from the middle of him (C): the
// furthest out of all of them kept at each look.
const look = (
	seen: Seen,
	C: readonly [number, number, number],
	xyz: Float32Array,
	idx: ArrayLike<number>,
	paint: Paint,
) => {
	const n = xyz.length / 3;
	const across = new Float32Array(n);
	const down = new Float32Array(n);
	for (let i = 0; i < n; i++) {
		const x = xyz[i * 3]! - C[0];
		const y = xyz[i * 3 + 1]! - C[1];
		const z = xyz[i * 3 + 2]! - C[2];
		across[i] = acrossOf(Math.atan2(x, z)) * S.w;
		down[i] = (Math.atan2(Math.hypot(x, z), -y) / Math.PI) * S.h;
	}
	const ink = new Float32Array(INK);
	for (let t = 0; t + 2 < idx.length; t += 3) {
		const a = idx[t]!;
		const b = idx[t + 1]!;
		const c = idx[t + 2]!;
		let ua = across[a]!;
		let ub = across[b]!;
		let uc = across[c]!;
		// (Over his back, where the picture's ends meet.)
		const half = S.w / 2;
		if (Math.max(ua, ub, uc) - Math.min(ua, ub, uc) > half) {
			ua += ua < half ? S.w : 0;
			ub += ub < half ? S.w : 0;
			uc += uc < half ? S.w : 0;
		}
		let u0 = Math.floor(Math.min(ua, ub, uc) - 1);
		let u1 = Math.ceil(Math.max(ua, ub, uc) + 1);
		const v0 = Math.max(
			0,
			Math.floor(Math.min(down[a]!, down[b]!, down[c]!) - 1),
		);
		const v1 = Math.min(
			S.h - 1,
			Math.ceil(Math.max(down[a]!, down[b]!, down[c]!) + 1),
		);
		// (Over his crown, or under him: all the way round.)
		if (u1 - u0 > half || v0 < 2 || v1 > S.h - 3) {
			u0 = 0;
			u1 = S.w - 1;
		}
		const ax = xyz[a * 3]! - C[0];
		const ay = xyz[a * 3 + 1]! - C[1];
		const az = xyz[a * 3 + 2]! - C[2];
		const e1x = xyz[b * 3]! - C[0] - ax;
		const e1y = xyz[b * 3 + 1]! - C[1] - ay;
		const e1z = xyz[b * 3 + 2]! - C[2] - az;
		const e2x = xyz[c * 3]! - C[0] - ax;
		const e2y = xyz[c * 3 + 1]! - C[1] - ay;
		const e2z = xyz[c * 3 + 2]! - C[2] - az;
		// (Where the way out d meets it: Moller and Trumbore's, from the
		// middle of him - what of it is the same every way worked out once.)
		const qx = -ay * e1z + az * e1y;
		const qy = -az * e1x + ax * e1z;
		const qz = -ax * e1y + ay * e1x;
		const far = e2x * qx + e2y * qy + e2z * qz;
		// (The furthest of it out: nothing of it seen past what is further.)
		const top = Math.sqrt(
			Math.max(
				ax * ax + ay * ay + az * az,
				(ax + e1x) ** 2 + (ay + e1y) ** 2 + (az + e1z) ** 2,
				(ax + e2x) ** 2 + (ay + e2y) ** 2 + (az + e2z) ** 2,
			),
		);
		for (let j = v0; j <= v1; j++) {
			for (let i0 = u0; i0 <= u1; i0++) {
				const i = i0 < 0 ? i0 + S.w : i0 >= S.w ? i0 - S.w : i0;
				const o = j * S.w + i;
				if (seen.r[o]! >= top) {
					continue;
				}
				const dx = WAYS[o * 3]!;
				const dy = WAYS[o * 3 + 1]!;
				const dz = WAYS[o * 3 + 2]!;
				const px = dy * e2z - dz * e2y;
				const py = dz * e2x - dx * e2z;
				const pz = dx * e2y - dy * e2x;
				const det = e1x * px + e1y * py + e1z * pz;
				if (Math.abs(det) < 1e-9) {
					continue;
				}
				const inv = 1 / det;
				const bb = -(ax * px + ay * py + az * pz) * inv;
				if (bb < 0 || bb > 1) {
					continue;
				}
				const bc = (dx * qx + dy * qy + dz * qz) * inv;
				if (bc < 0 || bb + bc > 1) {
					continue;
				}
				const r = far * inv;
				if (r <= seen.r[o]!) {
					continue;
				}
				if (paint(a, b, c, 1 - bb - bc, bb, bc, ink, o)) {
					seen.r[o] = r;
					for (let k = 0; k < INK; k++) {
						seen.ink[o * INK + k] = ink[k]!;
					}
				}
			}
		}
	}
};

// (A picture read between its pixels, at uv: into `out`.)
const reader = (w: number, h: number, data: ArrayLike<number>, per: number) => {
	return (u: number, v: number, out: Float32Array) => {
		const x = Math.max(0, Math.min(w - 1, u * w - 0.5));
		const y = Math.max(0, Math.min(h - 1, v * h - 0.5));
		const i = Math.min(w - 2, Math.floor(x));
		const j = Math.min(h - 2, Math.floor(y));
		const fx = x - i;
		const fy = y - j;
		const o = (j * w + i) * per;
		for (let k = 0; k < per; k++) {
			out[k] =
				(data[o + k]! * (1 - fx) + data[o + per + k]! * fx) * (1 - fy) +
				(data[o + w * per + k]! * (1 - fx) +
					data[o + w * per + per + k]! * fx) *
					fy;
		}
	};
};
// (Of so many looks beside each other, those that see something so thin or
// so sparse - a fade, the edge of a beard: as many of them as there is of
// it.)
const SOME = [0.125, 0.625, 0.875, 0.375];
const some = (o: number) => SOME[(((o / S.w) | 0) & 1) * 2 + ((o % S.w) & 1)]!;

// (See gpu/heads3d.ts FRAG, whose colors these are - before the light.)
const FACE_SIDE = [0.35, 0.75] as const;
const PART_INK = [0.3, 0.65] as const;
const WHITE = [214, 206, 194] as const;
const EYE_SKIN = 0.12;
const PUPIL = 0.32;
const MAT_SKIN = (PIC_SKIN + PIC_HAIR) / 2;
const MAT_HAIR = (PIC_HAIR + PIC_CLOTH) / 2;
const SKIN_SHARE = [0.45, 1.12, 0.45, 0.02] as const;

const headPaint = (deep: HeadDeep, P: Float32Array): Paint => {
	const read = reader(deep.pic.w, deep.pic.h, deep.pic.data, 4);
	const s = (deep.pic.w - 1) * 4;
	const skin = [
		deep.pic.data[s]!,
		deep.pic.data[s + 1]!,
		deep.pic.data[s + 2]!,
	] as const;
	const t = new Float32Array(4);
	const t2 = new Float32Array(4);
	const hair = deep.grown?.color;
	const roots = hair
		? scalpUnder(deep.cards?.id, [hair[0] / 255, hair[1] / 255, hair[2] / 255])
		: 0;
	const bare = deep.cards ? (CARD_FILES[deep.cards.id]?.bare ?? 0) : 0;
	const scalp = deep.cards?.src?.scalp;
	return (a, b, c, ba, bb, bc, ink) => {
		const at = (k: number) =>
			P[a * HEAD_POINT + k]! * ba +
			P[b * HEAD_POINT + k]! * bb +
			P[c * HEAD_POINT + k]! * bc;
		const back = at(10);
		const face = at(5);
		ink[4] = at(3);
		ink[5] = at(4);
		ink[6] = face;
		const u = at(6);
		const v = at(7);
		const u2 = at(8);
		const v2 = at(9);
		// (An eyeball: its white, his iris on the front of it.)
		if (Math.abs(back - PART3D.ball) < 0.1) {
			const x = at(0);
			const y = at(1);
			const e = (deep.eyes ?? []).reduce<
				NonNullable<HeadDeep["eyes"]>[number] | undefined
			>(
				(m, q) =>
					!m || Math.hypot(q.x - x, q.y - y) < Math.hypot(m.x - x, m.y - y)
						? q
						: m,
				undefined,
			);
			const d = e ? Math.hypot(x - e.x, y - e.y) / Math.min(e.iris, e.r) : 9;
			const lid = 1 - clamp01(u2);
			for (let k = 0; k < 3; k++) {
				const white = WHITE[k]! + (skin[k]! - WHITE[k]!) * EYE_SKIN;
				const iris = e?.c?.[k] ?? 30;
				ink[k] =
					(d < PUPIL ? 9 : d < 1 ? iris * (1 - 0.5 * sm(0.75, 1, d)) : white) *
					lid;
			}
			ink[3] = 0;
			return true;
		}
		// (An ear, a part of his face: his skin, the drawing's lines on it,
		// darker down in it.)
		if (back < -0.5) {
			let dim = clamp01(u2);
			if (Math.abs(back + 1) < 0.1) {
				read(u, v, t);
				dim = clamp01(1 - t[1]! / Math.max(skin[1], 5));
				t[0] = skin[0];
				t[1] = skin[1];
				t[2] = skin[2];
			} else {
				read(u, v, t);
				const drawn = v2 > 0.5 ? 1 : sm(PART_INK[0], PART_INK[1], face);
				for (let k = 0; k < 3; k++) {
					t[k] = skin[k]! + (t[k]! - skin[k]!) * drawn;
				}
			}
			const deepIn = (1 - 0.6 * sm(0.5, 0.74, dim)) * (1 - dim) ** 0.9;
			ink[0] = t[0]! * (1 + 0.3 * dim) * deepIn;
			ink[1] = t[1]! * deepIn;
			ink[2] = t[2]! * (1 - 0.12 * dim) * deepIn;
			ink[3] = 1;
			return true;
		}
		// (His head: his face's drawing in front, the sides of his head, the
		// back of it.)
		const front = sm(FACE_SIDE[0], FACE_SIDE[1], face);
		const behind = back >= 0.5 ? 1 : 0;
		const round = Math.max(back - behind, 0);
		read(u2, v2 + 0.5, t);
		// (His skin, where stubble may be: not his hair, a band, his lips.)
		let bearded = sm(0.6 * 255, 0.95 * 255, t[3]!);
		if (front > 0) {
			read(u, v, t2);
			bearded += (sm(PIC_LIP, 255, t2[3]!) - bearded) * front;
			for (let k = 0; k < 4; k++) {
				t[k] = t[k]! + (t2[k]! - t[k]!) * front;
			}
		}
		if (round > 0) {
			read(u2, v2, t2);
			for (let k = 0; k < 4; k++) {
				t[k] = t[k]! + (t2[k]! - t[k]!) * round;
			}
		}
		let isSkin = 0;
		const onHead = t[3]! > MAT_HAIR ? 1 : 0;
		if (t[3]! > MAT_SKIN) {
			const r = t[0]! / Math.max(skin[0], 5);
			const g = t[1]! / Math.max(skin[1], 5);
			const l = t[2]! / Math.max(skin[2], 5);
			const lo = Math.min(r, g, l);
			const hi = Math.max(r, g, l);
			isSkin =
				lo > SKIN_SHARE[0] &&
				hi < SKIN_SHARE[1] &&
				hi - lo < SKIN_SHARE[2] &&
				r >= g - SKIN_SHARE[3]
					? 1
					: 0;
		}
		let grows = 0;
		if (t[3]! > MAT_HAIR && hair && scalp) {
			// (Under his cards his scalp, dark with the roots of them.)
			grows = sm(
				0.03,
				0.6,
				scalpAt(
					scalp,
					at(0) - scalp.C[0]!,
					at(1) - scalp.C[1]!,
					at(2) - scalp.C[2]!,
				)[1],
			);
			for (let k = 0; k < 3; k++) {
				const under = hair[k]! * roots;
				t[k] =
					t[k]! + (under + (skin[k]! * 0.88 - under) * bare - t[k]!) * grows;
			}
			isSkin = grows * (1 - bare) > 0.5 ? 0 : isSkin;
		}
		// (His stubble: see stubble.ts.)
		if (deep.stubble?.scalp && onHead) {
			const shade =
				1 -
				scalpShadeAt(deep.stubble, at(0), at(1), at(2)) *
					(1 - grows) *
					(1 - deep.stubble.scalp.left);
			for (let k = 0; k < 3; k++) {
				t[k] = t[k]! * shade;
			}
		}
		if (deep.stubble && bearded > 0) {
			const covered =
				bearded *
				stubbleAt(deep.stubble, at(0), at(1), at(2), at(4)) *
				(1 - grows);
			for (let k = 0; k < 3; k++) {
				t[k] = t[k]! * (1 - covered * (1 - deep.stubble.left[k]!));
			}
		}
		ink[0] = t[0]!;
		ink[1] = t[1]!;
		ink[2] = t[2]!;
		ink[3] = isSkin;
		return true;
	};
};

// His hair's cards (see gpu/hairCards.ts FRAG).
const cardsLook = (
	seen: Seen,
	C: readonly [number, number, number],
	cards: HairCards,
	grown: NonNullable<HeadDeep["grown"]>,
	all: Map<string, Locks>,
) => {
	const L = cards.lods[0]!;
	const n = L.points.byteLength / CARD_POINT;
	const f = new Float32Array(
		L.points.buffer,
		L.points.byteOffset,
		L.points.byteLength / 4,
	);
	const u32 = new Uint32Array(f.buffer, f.byteOffset, f.length);
	const i16 = new Int16Array(f.buffer, f.byteOffset, f.length * 2);
	const per = CARD_POINT / 4;
	const xyz = new Float32Array(n * 3);
	const out = new Float32Array(n * 3);
	const ten = (v: number) => (((v & 0x3ff) << 22) >> 22) / 511;
	for (let i = 0; i < n; i++) {
		xyz.set(f.subarray(i * per, i * per + 3), i * 3);
		const w = u32[i * per + 5]!;
		out[i * 3] = ten(w);
		out[i * 3 + 1] = ten(w >>> 10);
		out[i * 3 + 2] = ten(w >>> 20);
	}
	const atlas = cardsAtlas(cards.id);
	const pic = all.get(atlas.name);
	const read = pic && reader(pic.w, pic.h, pic.px, 2);
	const shift = atlas.both && grown.coil > 0.5 ? 0.5 : 0;
	const thin = cardsThin(cards.id);
	const combed = cardsCombed(cards.id);
	const [hr, hg, hb] = grown.color;
	const fair = sm(0.25, 0.7, (hr * 0.3 + hg * 0.59 + hb * 0.11) / 255);
	const t = new Float32Array(2);
	look(seen, C, xyz, L.idx, (a, b, c, ba, bb, bc, ink, o) => {
		const at = (k: number) =>
			(i16[a * per * 2 + 12 + k]! * ba +
				i16[b * per * 2 + 12 + k]! * bb +
				i16[c * per * 2 + 12 + k]! * bc) /
			32767;
		const long = at(2) * 2;
		const dens = at(3) * 2;
		if (read) {
			read(at(0) + shift, at(1), t);
		} else {
			t[0] = 100;
			t[1] = 200;
		}
		const most =
			(thin ? sm(0.06, 0.95, dens) : 1) * (combed ? sm(0.04, 0.35, dens) : 1);
		if (sm(0.12, 0.7, t[1]! / 255) * most <= some(o)) {
			return false;
		}
		const deep =
			long > 1.15
				? 0.55 + 0.2 * fair + (0.45 - 0.2 * fair) * sm(1.2, 1.9, long)
				: 0.7 + 0.15 * fair + (0.3 - 0.15 * fair) * sm(0.1, 1, long);
		const own = Math.min(1.6, (t[0]! / 255) * 2.5);
		const one = Math.min(own, 1);
		const ao = deep * (0.45 + 0.55 * one);
		const k =
			(0.4 + 0.4 * one) * (1 + Math.max(own - 1, 0) * 0.6) * (0.25 + 0.75 * ao);
		ink[0] = hr * k;
		ink[1] = hg * k;
		ink[2] = hb * k;
		ink[3] = 0;
		for (let q = 0; q < 3; q++) {
			ink[4 + q] =
				out[a * 3 + q]! * ba + out[b * 3 + q]! * bb + out[c * 3 + q]! * bc;
		}
		return true;
	});
};

// His beard, or his brows (see gpu/beard3d.ts): at his skin, and as far out
// as its hairs reach.
const beardLook = (
	seen: Seen,
	C: readonly [number, number, number],
	B: HeadBeard,
) => {
	const L = B.lods[0];
	if (!L || L.idx.length === 0) {
		return;
	}
	const brows = B.id === BROWS_ID;
	const style = brows ? undefined : beardStyle(B);
	const len = style?.len ?? 3;
	const hang = style?.hang?.len ?? 0;
	const read = reader(B.chart.w, B.chart.h, B.chart.data, 2);
	const P = L.points;
	const n = P.length / BEARD_POINT;
	const [hr, hg, hb] = B.color;
	const t = new Float32Array(2);
	const uvOf = (x: number, y: number) =>
		read(
			(x - B.chart.x0) / (B.chart.w * B.chart.step),
			(y - B.chart.y0) / (B.chart.h * B.chart.step),
			t,
		);
	const xyz = new Float32Array(n * 3);
	for (const h of brows ? [0.4] : hang > 0 ? [0, 0.35, 0.7, 1] : [0, 0.6]) {
		for (let i = 0; i < n; i++) {
			const o = i * BEARD_POINT;
			uvOf(P[o + 6]!, P[o + 7]!);
			const much = 0.7 + h * len * (0.4 + 0.6 * sm(0.05, 0.7, t[0]! / 255));
			xyz[i * 3] = P[o]! + P[o + 3]! * much;
			xyz[i * 3 + 1] =
				P[o + 1]! +
				P[o + 4]! * much +
				(brows ? 0 : h * hang * (t[1]! / 255) + h * h * len * 0.5);
			xyz[i * 3 + 2] = P[o + 2]! + P[o + 5]! * much;
		}
		look(seen, C, xyz, L.idx, (a, b, c, ba, bb, bc, ink, o) => {
			const at = (k: number) =>
				P[a * BEARD_POINT + k]! * ba +
				P[b * BEARD_POINT + k]! * bb +
				P[c * BEARD_POINT + k]! * bc;
			uvOf(at(6), at(7));
			const d = t[0]! / 255;
			const hung = !brows && hang > 0 ? sm(0.05, 0.4, t[1]! / 255) : 0;
			const much = brows
				? 0.75 * sm(0.05, 0.6, d)
				: h === 0
					? clamp01((d - 0.2) * 2.4)
					: sm(0.04, 0.7, d) *
						sm(h - 0.12, h + 0.12, 0.6 * d + (0.8 - 0.6 * d) * hung);
			if (much <= some(o)) {
				return false;
			}
			const k = brows ? 0.6 : 0.55 + 0.35 * h;
			ink[0] = hr * k;
			ink[1] = hg * k;
			ink[2] = hb * k;
			ink[3] = 0;
			ink[4] = at(3);
			ink[5] = at(4);
			ink[6] = at(5);
			return true;
		});
	}
};

// What he wears on his head (see headWear.ts): all of it not seen through.
const wearLook = (
	seen: Seen,
	C: readonly [number, number, number],
	W: WearMesh,
) => {
	const per = WEAR_POINT / 4;
	const P = new Float32Array(W.points.buffer);
	const N = new Int8Array(W.points.buffer);
	look(
		seen,
		C,
		xyzOf(P, per),
		W.idx.subarray(0, W.solid),
		(a, b, c, ba, bb, bc, ink) => {
			const at = (from: ArrayLike<number>, k: number) =>
				from[a * WEAR_POINT + k]! * ba +
				from[b * WEAR_POINT + k]! * bb +
				from[c * WEAR_POINT + k]! * bc;
			for (let k = 0; k < 3; k++) {
				ink[k] = at(W.points, 16 + k);
				ink[4 + k] = at(N, 12 + k) / 127;
			}
			ink[3] = 0;
			return true;
		},
	);
};
const xyzOf = (P: Float32Array, per: number) => {
	const n = P.length / per;
	const out = new Float32Array(n * 3);
	for (let i = 0; i < n; i++) {
		out[i * 3] = P[i * per]!;
		out[i * 3 + 1] = P[i * per + 1]!;
		out[i * 3 + 2] = P[i * per + 2]!;
	}
	return out;
};

// (Which way it faces, in one number: the way out as a point on an
// octahedron laid flat, a byte each way.)
export const wayIn = (x: number, y: number, z: number) => {
	const l = Math.abs(x) + Math.abs(y) + Math.abs(z) || 1;
	let u = x / l;
	let v = y / l;
	if (z < 0) {
		const u0 = u;
		u = (1 - Math.abs(v)) * (u0 < 0 ? -1 : 1);
		v = (1 - Math.abs(u0)) * (v < 0 ? -1 : 1);
	}
	const b = (k: number) => Math.round(clamp01(k * 0.5 + 0.5) * 255);
	return ((b(u) << 8) | b(v)) - 32768;
};

// THE LAST OF HIM FAR OUT PAST HIS SKIN - long hair hanging down past his jaw:
// between a point out on it and one on his jaw his one skin runs from the one
// to the other, and is his hair's inside, not his jaw's skin drawn out over
// it in stripes. So where his one skin runs out so steeply (so far, from one
// of its points to the next), and what was seen is his skin, any further in
// than that is there, it is as the nearest of what is out there.
const STEEP = 50;
const OVER = 6;
const hairOver = (seen: Seen, outs: Float32Array) => {
	const wide = CAST.across + 1;
	const left: number[] = [];
	const over = new Uint8Array(S.w * S.h);
	for (let j = 0; j < S.h; j++) {
		const y = ((j + 0.5) / S.h) * CAST.down;
		const j0 = Math.floor(y);
		for (let i = 0; i < S.w; i++) {
			const o = j * S.w + i;
			if (seen.ink[o * INK + 3]! < 0.5) {
				continue;
			}
			const x = ((i + 0.5) / S.w) * CAST.across;
			const i0 = Math.floor(x);
			const at = j0 * wide + i0;
			const a = outs[at]!;
			const b = outs[at + 1]!;
			const c = outs[at + wide]!;
			const d = outs[at + wide + 1]!;
			if (Math.max(a, b, c, d) - Math.min(a, b, c, d) < STEEP) {
				continue;
			}
			const top = a + (b - a) * (x - i0);
			const low = c + (d - c) * (x - i0);
			if (top + (low - top) * (y - j0) - seen.r[o]! > OVER) {
				over[o] = 1;
				left.push(o);
			}
		}
	}
	// (From its edge in: each next to one that is not his skin, or is done.)
	let todo = left;
	while (todo.length > 0) {
		const done: [number, number][] = [];
		const rest: number[] = [];
		for (const o of todo) {
			const i = o % S.w;
			const near = [
				o - i + ((i + 1) % S.w),
				o - i + ((i + S.w - 1) % S.w),
				o - S.w,
				o + S.w,
			].find(
				(q) =>
					q >= 0 &&
					q < over.length &&
					over[q] !== 1 &&
					seen.ink[q * INK + 3]! < 0.5,
			);
			if (near === undefined) {
				rest.push(o);
			} else {
				done.push([o, near]);
			}
		}
		if (done.length === 0) {
			break;
		}
		for (const [o, near] of done) {
			over[o] = 0;
			seen.ink.copyWithin(o * INK, near * INK, near * INK + INK);
		}
		todo = rest;
	}
};

export const castHead = (
	deep: HeadDeep,
	all: Map<string, Locks>,
): HeadCast | undefined => {
	const m = deep.meshes[0];
	if (!m || m.points.length === 0) {
		return;
	}
	const P = m.points;
	// (The middle of him.)
	let y0 = Infinity;
	let y1 = -Infinity;
	let z0 = Infinity;
	let z1 = -Infinity;
	for (let i = 0; i < P.length; i += HEAD_POINT) {
		y0 = Math.min(y0, P[i + 1]!);
		y1 = Math.max(y1, P[i + 1]!);
		z0 = Math.min(z0, P[i + 2]!);
		z1 = Math.max(z1, P[i + 2]!);
	}
	const C = [0, (y0 + y1) / 2, (z0 + z1) / 2] as const;
	const n = S.w * S.h;
	const seen: Seen = { r: new Float32Array(n), ink: new Float32Array(n * INK) };
	const { ears } = m;
	// (The furthest out of him first: what is under it is never painted.)
	if (deep.cards && deep.grown) {
		cardsLook(seen, C, deep.cards, deep.grown, all);
	}
	for (const b of [deep.beard, deep.brows]) {
		if (b) {
			beardLook(seen, C, b);
		}
	}
	if (deep.wear) {
		wearLook(seen, C, deep.wear.lods[0]!);
	}
	look(seen, C, xyzOf(P, HEAD_POINT), m.idx, headPaint(deep, P));
	look(
		seen,
		C,
		xyzOf(ears.points, HEAD_POINT),
		ears.idx,
		headPaint(deep, ears.points),
	);
	// (Nothing seen there - under him, where his neck is: as beside it.)
	for (let pass = 0; pass < S.h; pass++) {
		let left = 0;
		const was = seen.r.slice();
		for (let j = 0; j < S.h; j++) {
			for (let i = 0; i < S.w; i++) {
				const o = j * S.w + i;
				if (was[o]! > 0) {
					continue;
				}
				const near = [
					j * S.w + ((i + 1) % S.w),
					j * S.w + ((i + S.w - 1) % S.w),
					Math.max(0, j - 1) * S.w + i,
					Math.min(S.h - 1, j + 1) * S.w + i,
				].find((q) => was[q]! > 0);
				if (near === undefined) {
					left += 1;
					continue;
				}
				seen.r[o] = was[near]!;
				seen.ink.copyWithin(o * INK, near * INK, near * INK + INK);
			}
		}
		if (left === 0) {
			break;
		}
	}
	// (His skin's points: each as far out as he is round about it.)
	const powered = new Float64Array(n);
	for (let o = 0; o < n; o++) {
		powered[o] = seen.r[o]! ** OUT_POWER;
	}
	const points = new Int16Array(CAST_POINTS * 4);
	const outs = new Float32Array(CAST_POINTS);
	const cw = S.w / CAST.across;
	const ch = S.h / CAST.down;
	let reach = 0;
	for (let j = 0; j <= CAST.down; j++) {
		for (let i = 0; i <= CAST.across; i++) {
			let r = 0;
			let ws = 0;
			let nx = 0;
			let ny = 0;
			let nz = 0;
			const pole = j === 0 || j === CAST.down;
			const [i0, i1] = pole
				? [0, S.w]
				: [Math.round((i - 0.5) * cw), Math.round((i + 0.5) * cw)];
			const j0 = Math.max(0, Math.round((j - 0.5) * ch));
			const j1 = Math.min(S.h, Math.round((j + 0.5) * ch));
			for (let y = j0; y < j1; y++) {
				for (let x = i0; x < i1; x++) {
					const o = y * S.w + ((x + S.w) % S.w);
					r += powered[o]!;
					ws += 1;
					nx += seen.ink[o * INK + 4]!;
					ny += seen.ink[o * INK + 5]!;
					nz += seen.ink[o * INK + 6]!;
				}
			}
			r = (r / ws) ** (1 / OUT_POWER);
			outs[j * (CAST.across + 1) + i] = r;
			const f = (Math.PI * j) / CAST.down;
			const a = roundAt(i / CAST.across);
			const x = C[0] + Math.sin(f) * Math.sin(a) * r;
			const y = C[1] - Math.cos(f) * r;
			const z = C[2] + Math.sin(f) * Math.cos(a) * r;
			reach = Math.max(reach, Math.hypot(x, y, z));
			const o = (j * (CAST.across + 1) + i) * 4;
			const put = (v: number) =>
				Math.max(-32767, Math.min(32767, Math.round(v * CAST.unit)));
			points[o] = put(x);
			points[o + 1] = put(y);
			points[o + 2] = put(z);
			points[o + 3] = wayIn(nx, ny, nz);
		}
	}
	hairOver(seen, outs);
	const { w, h } = CAST.pic;
	const pic = new Uint8Array(w * h * 4);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const o = (j * w + i) * 4;
			for (let k = 0; k < 4; k++) {
				let s = 0;
				for (let y = 0; y < FINE; y++) {
					for (let x = 0; x < FINE; x++) {
						s += seen.ink[((j * FINE + y) * S.w + i * FINE + x) * INK + k]!;
					}
				}
				pic[o + k] = Math.round(
					Math.min(255, (s / FINE ** 2) * (k === 3 ? 255 : 1)),
				);
			}
		}
	}
	return { points, pic, reach };
};

// HIS HEAD WITH ONLY ITS CAST KEPT: what there is of it but the heavy of it
// - its picture, its meshes, his hair and his beard: those from `close`
// once he is close.
export const castOf = (deep: HeadDeep): HeadDeep => ({
	pic: { w: deep.pic.w, h: deep.pic.h, data: new Uint8ClampedArray(0) },
	bump: { w: deep.bump.w, h: deep.bump.h, data: new Uint8Array(0) },
	meshes: [],
	reach: deep.cast ? Math.max(deep.reach, deep.cast.reach) : deep.reach,
	...(deep.eyes && { eyes: deep.eyes }),
	...(deep.first !== undefined && { first: deep.first }),
	...(deep.rig && { rig: deep.rig }),
	...(deep.size && { size: deep.size }),
	...(deep.beardTop && { beardTop: deep.beardTop }),
	...(deep.cast && { cast: deep.cast }),
});
// AND THE HEAVY OF IT LET GO OF THERE AND THEN (once it is kept on the
// device: see headStore.ts): some half a MB a head, a few heads a second on a
// phone, not held till its browser next clears up.
export const letGoWhole = (deep: HeadDeep) => {
	const all: ArrayBufferView[] = [deep.pic.data, deep.bump.data];
	for (const { points, idx, ears } of deep.meshes) {
		all.push(points, idx, ears.points, ears.idx);
	}
	for (const hair of [deep.cards, deep.beard, deep.brows]) {
		for (const { points, idx } of hair?.lods ?? []) {
			all.push(points, idx);
		}
	}
	for (const { points, idx } of deep.wear?.lods ?? []) {
		all.push(points, idx);
	}
	for (const { buffer } of all) {
		// (Where the browser can: Safari from 17.4.)
		if (buffer instanceof ArrayBuffer && "transfer" in buffer) {
			buffer.transfer(0);
		}
	}
};
