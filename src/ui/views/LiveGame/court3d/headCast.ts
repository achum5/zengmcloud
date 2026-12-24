import {
	BEARD_POINT,
	beardStyle,
	BROWS_ID,
	type HeadBeard,
} from "./beard3d.ts";
import {
	CAST,
	CAST_POINTS,
	clamp01,
	FINE,
	INK,
	look,
	looksThere,
	type Paint,
	reader,
	roundAt,
	S,
	type Seen,
	sm,
	some,
	spread,
} from "./castLook.ts";
import { cutLook, type CutCast } from "./hairCasts.ts";
import {
	HEAD_POINT,
	PART3D,
	PIC_CLOTH,
	PIC_HAIR,
	PIC_LIP,
	PIC_SKIN,
	type HeadDeep,
	type HeadField,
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

// (Where a cast's point is is of the furthest out round it more than the
// rest - a mean of them to their twelfth power: his hair's outline its
// locks', not the gaps' between them.)
const OUT_POWER = 12;

export { CAST, CAST_POINTS };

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
		// (His stubble: see stubble.ts.)
		if (deep.stubble?.scalp && onHead) {
			const shade =
				1 -
				scalpShadeAt(deep.stubble, at(0), at(1), at(2)) *
					(1 - deep.stubble.scalp.left);
			for (let k = 0; k < 3; k++) {
				t[k] = t[k]! * shade;
			}
		}
		if (deep.stubble && bearded > 0) {
			const covered =
				bearded * stubbleAt(deep.stubble, at(0), at(1), at(2), at(4));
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
export const xyzOf = (P: Float32Array, per: number) => {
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

// (The middle of him.)
export const middleOf = (P: Float32Array) => {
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
	return [0, (y0 + y1) / 2, (z0 + z1) / 2] as const;
};
// (Nothing seen there - under him, where his neck is, or right over him,
// between two of his faces: as beside it, up him or down.)
export const filledIn = ({ r, ink, on }: Seen) => {
	const as = (o: number, near: number) => {
		if (r[o]! > 0 || r[near]! <= 0) {
			return;
		}
		r[o] = r[near]!;
		ink.copyWithin(o * INK, near * INK, near * INK + INK);
		if (on) {
			on.by[o] = on.by[near]!;
			on.at.copyWithin(o * 2, near * 2, near * 2 + 2);
		}
	};
	for (let o = S.w; o < r.length; o++) {
		as(o, o - S.w);
	}
	for (let o = r.length - S.w - 1; o >= 0; o--) {
		as(o, o + S.w);
	}
};

export const castHead = (
	deep: HeadDeep,
	// (His hair, ready made - see hairCasts.ts - and what of him it grows on.)
	hair?: { cut: CutCast; field: HeadField },
): HeadCast | undefined => {
	const m = deep.meshes[0];
	if (!m || m.points.length === 0) {
		return;
	}
	const P = m.points;
	const { ears } = m;
	const C = middleOf(P);
	const n = S.w * S.h;
	const seen: Seen = {
		r: new Float32Array(n),
		ink: new Float32Array(n * INK),
		on: { by: new Int32Array(n).fill(-1), at: new Float32Array(n * 2) },
	};
	const { by, at } = seen.on!;
	look(seen, C, xyzOf(P, HEAD_POINT), m.idx, undefined);
	spread(seen);
	filledIn(seen);
	// (His skin alone, how far out and which way it faces: what his hair
	// stands off.)
	const skin = hair && seen.r.slice();
	const faces = hair && new Float32Array(n);
	if (faces) {
		for (let o = 0; o < n; o++) {
			const t = by[o]!;
			if (t >= 0) {
				const b = at[o * 2]!;
				const c = at[o * 2 + 1]!;
				faces[o] =
					P[m.idx[t]! * HEAD_POINT + 5]! * (1 - b - c) +
					P[m.idx[t + 1]! * HEAD_POINT + 5]! * b +
					P[m.idx[t + 2]! * HEAD_POINT + 5]! * c;
			}
		}
	}
	look(
		seen,
		C,
		xyzOf(ears.points, HEAD_POINT),
		ears.idx,
		undefined,
		m.idx.length,
	);
	for (const b of [deep.beard, deep.brows]) {
		if (b) {
			beardLook(seen, C, b);
		}
	}
	if (deep.wear) {
		wearLook(seen, C, deep.wear.lods[0]!);
	}
	spread(seen);
	const on =
		hair && cutLook(seen, C, skin!, faces!, hair.cut, hair.field, ears.points);
	// (And painted, now all of him has been looked at: his skin where it is the
	// last of him, dark with his hair's roots, and his hair over it.)
	const onHead = headPaint(deep, P);
	const onEar = headPaint(deep, ears.points);
	const ink = new Float32Array(INK);
	for (let o = 0; o < n; o++) {
		const t = by[o]!;
		const much = on ? on.much[o]! : 0;
		if (t >= 0 && much < 1 && looksThere(o)) {
			const b = at[o * 2]!;
			const c = at[o * 2 + 1]!;
			const e = t - m.idx.length;
			const I = e < 0 ? m.idx : ears.idx;
			const f = e < 0 ? t : e;
			(e < 0 ? onHead : onEar)(
				I[f]!,
				I[f + 1]!,
				I[f + 2]!,
				1 - b - c,
				b,
				c,
				ink,
				o,
			);
			const roots = on && e < 0 ? on.scalp[o]! : 0;
			if (roots > 0) {
				for (let k = 0; k < 3; k++) {
					ink[k] = ink[k]! + (on!.under[k]! - ink[k]!) * roots;
				}
				ink[3] = ink[3]! * (1 - roots);
			}
			seen.ink.set(ink, o * INK);
		}
		if (much > 0) {
			for (let k = 0; k < INK; k++) {
				const was = seen.ink[o * INK + k]!;
				seen.ink[o * INK + k] = was + (on!.ink[o * INK + k]! - was) * much;
			}
		}
	}
	spread(seen);
	// (His skin's points: each as far out as he is round about it.)
	const powered = new Float64Array(n);
	for (let o = 0; o < n; o++) {
		const two = seen.r[o]! ** 2;
		const four = two * two;
		powered[o] = four * four * four;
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
