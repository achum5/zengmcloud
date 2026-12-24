// HOW A HEAD IS LOOKED AT TO BE CAST SMALL (see headCast.ts): from the middle
// of him, every way out.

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
export const FINE = 2;
export const clamp01 = (v: number) => Math.max(0, Math.min(1, v));
export const sm = (a: number, b: number, x: number) => {
	const t = clamp01((x - a) / (b - a));
	return t * t * (3 - 2 * t);
};

// THE WAYS ROUND: across the picture (0 - 1: his back, his left, his front
// at a half, his right, his back again) and down it (his crown to under his
// jaw).
export const roundAt = (u: number) => {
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

export const S = { w: CAST.pic.w * FINE, h: CAST.pic.h * FINE };
// (But only at his face: the sides and the back of him, his crown and under
// his jaw, nothing drawn on them as fine as that, one look to a pixel of his
// picture, the first of its four - that far round from straight ahead, from
// so far down the picture to so far.)
const AT_FACE = { round: 1.9, from: 0.2, to: 0.86 };
const FOR_ALL = 1;
const NOT = 2;
const WHICH = (() => {
	const t = new Uint8Array(S.w * S.h);
	for (let j = 0; j < S.h; j++) {
		const down = (Math.floor(j / FINE) + 0.5) / CAST.pic.h;
		for (let i = 0; i < S.w; i++) {
			const round = roundAt((Math.floor(i / FINE) + 0.5) / CAST.pic.w);
			if (
				Math.abs(round) > AT_FACE.round ||
				down < AT_FACE.from ||
				down > AT_FACE.to
			) {
				t[j * S.w + i] = j % FINE === 0 && i % FINE === 0 ? FOR_ALL : NOT;
			}
		}
	}
	return t;
})();
export const looksThere = (o: number) => WHICH[o] !== NOT;
// (Each look's way out from the middle of him.)
export const WAYS = (() => {
	const d = new Float32Array(S.w * S.h * 3);
	for (let j = 0; j < S.h; j++) {
		for (let i = 0; i < S.w; i++) {
			const mid = WHICH[j * S.w + i] === FOR_ALL ? FINE / 2 : 0.5;
			const f = (Math.PI * (j + mid)) / S.h;
			const a = roundAt((i + mid) / S.w);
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
export type Ink = Float32Array;
export type Paint = (
	a: number,
	b: number,
	c: number,
	ba: number,
	bb: number,
	bc: number,
	ink: Ink,
	look: number,
) => boolean;

export type Seen = {
	r: Float32Array;
	// (RGB, skin; the way it faces.)
	ink: Float32Array;
	// (What is painted once all of him has been looked at - only where it is
	// the last of him: which of his faces, and where on it.)
	on?: { by: Int32Array; at: Float32Array };
};
export const INK = 7;

// Every one of these faces, looked at from the middle of him (C): the
// furthest out of all of them kept at each look.
export const look = (
	seen: Seen,
	C: readonly [number, number, number],
	xyz: Float32Array,
	idx: ArrayLike<number>,
	// (Or none: painted after, faces numbered from `from` - see `on`.)
	paint: Paint | undefined,
	from = 0,
	// (Every look, his sides' and his back's as fine as his face's.)
	every = false,
) => {
	const { on } = seen;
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
				if (seen.r[o]! >= top || (WHICH[o] === NOT && !every)) {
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
				if (!paint) {
					seen.r[o] = r;
					on!.by[o] = from + t;
					on!.at[o * 2] = bb;
					on!.at[o * 2 + 1] = bc;
				} else if (paint(a, b, c, 1 - bb - bc, bb, bc, ink, o)) {
					seen.r[o] = r;
					if (on) {
						on.by[o] = -1;
					}
					for (let k = 0; k < INK; k++) {
						seen.ink[o * INK + k] = ink[k]!;
					}
				}
			}
		}
	}
};

// (A picture read between its pixels, at uv: into `out`.)
export const reader = (
	w: number,
	h: number,
	data: ArrayLike<number>,
	per: number,
) => {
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
export const some = (o: number) =>
	WHICH[o] === FOR_ALL
		? 0.5
		: SOME[(((o / S.w) | 0) & 1) * 2 + ((o % S.w) & 1)]!;
// (What was seen at one look of a pixel's: at all four of them.)
export const spread = ({ r, ink, on }: Seen) => {
	for (let o = 0; o < r.length; o++) {
		if (WHICH[o] !== FOR_ALL) {
			continue;
		}
		for (let k = 1; k < 4; k++) {
			const to = o + (k & 1) + (k >> 1) * S.w;
			r[to] = r[o]!;
			ink.copyWithin(to * INK, o * INK, o * INK + INK);
			if (on) {
				on.by[to] = on.by[o]!;
				on.at.copyWithin(to * 2, o * 2, o * 2 + 2);
			}
		}
	}
};
