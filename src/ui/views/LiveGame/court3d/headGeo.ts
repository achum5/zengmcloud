// HIS HEAD WITH DEPTH, MADE FROM HIS OWN FACE'S DRAWING (a trial - see
// gpu/look.ts `head3d`): faces.js's drawing of him kept as the front of his
// head, so from in front he is the face he always was; the outline of his
// head and hair blown up into a shape with a front and a back - deep where
// it is far in from its edge, round at the edge - so an afro, a high top,
// a bun, a headband all stand off his head as they are drawn; and the back
// of his head his hair down to his nape, or his skin. Made once a face
// (see faces.ts headDeep), from the drawing's layers as plain pixels.

// THE LAYERS: `w` by `h` pixels each, `scale` of them to one of faces.js's
// units, the first at (x0, y0) of its 400 x 600 box. `pic`: all of him as
// drawn (RGBA, not premultiplied); the rest how much of each is there, a
// byte a pixel - his head (his skin), his ears, his hair in front of his
// head, his hair behind it, and what he wears round it (a headband).
export type HeadLayers = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	pic: Uint8ClampedArray;
	head: Uint8Array;
	ear: Uint8Array;
	hair: Uint8Array;
	hairBg: Uint8Array;
	band: Uint8Array;
};
export type HeadTone = {
	// (0 - 255 each.)
	skin: readonly [number, number, number];
	hair: readonly [number, number, number];
	bald: boolean;
	// Hanging down past his neck.
	long: boolean;
};

// A point of it, in floats: where it is (faces.js units from the middle of
// his face: across the drawing, down it, and toward whoever looks at it);
// which way it faces; where on the picture its color is (0 - 1: the
// drawing's own there - at his edge, a little way in from it), where the
// back of his head's is, and how much of that it takes (the front of him
// none).
export const HEAD_POINT = 11;
export type HeadMesh = {
	// How big its cells (faces.js units).
	cell: number;
	points: Float32Array;
	idx: Uint16Array;
};
export type HeadDeep = {
	// The picture its points are colored from: the drawing, and the back of
	// his head beside it (RGBA, all of it solid).
	pic: { w: number; h: number; data: Uint8ClampedArray };
	// The finest first.
	meshes: HeadMesh[];
	// How far it reaches from the middle of his face (faces.js units).
	reach: number;
};

// The middle of his face in faces.js's box (see faces.ts).
export const HEAD_MID = { x: 200, y: 300 };
// How deep his head is in front of its middle, and how far in from its
// edge it is as deep as it gets (faces.js units: his head is 400 of them,
// crown to chin); the back of it as deep as his head and hair are wide,
// between so much.
const D_FRONT = 118;
const RISE = 92;
const D_BACK = [128, 190] as const;
// (His hair as far forward as his face over his forehead, well back of it
// by his cheeks: so much of D_FRONT, from so far down the drawing to so
// far.)
const HAIR_FWD = { y0: 170, y1: 400, at0: 1.02, at1: 0.42 };
// (The back of him drawn in under his skull to his nape.)
const TUCK = { y0: 370, y1: 470, at1: 0.3 };
// His ears: thin, set back of the middle of his head.
const EAR = { front: 5, back: 26, rise: 7 };
// What is drawn past his head, his hair and his ears (a beard under his
// chin, the arms of his glasses): thin.
const THIN = { deep: 8, rise: 6 };
// Its drawn outline is not painted down the side of his head: near his
// edge each point takes its color from so far in.
const COLOR_IN = 9;
// The back of his head takes the front's color at his edge, its own from
// so far in.
const BACK_IN = 34;
// His hair comes down the back of his head to here (hanging long, to
// here), lower in the middle than by his ears by so much.
const NAPE = { short: 455, long: 640, dip: 45, across: 110 };
// (A band round his head: a row of it across so much of him.)
const BAND_ACROSS = 0.5;
// How big a cell of each mesh, the finest first (faces.js units).
export const HEAD_CELLS = [8, 14, 24] as const;

const clamp01 = (t: number) => (t < 0 ? 0 : t > 1 ? 1 : t);
const prof = (t: number) => {
	const u = 1 - clamp01(t);
	return Math.sqrt(Math.max(0, 1 - u * u));
};
const ramp = (v: number, v0: number, v1: number, a0: number, a1: number) =>
	a0 + (a1 - a0) * clamp01((v - v0) / (v1 - v0));

// How far each pixel that is `in` is from the nearest that is not (pixels;
// 0 where it is not): Felzenszwalb and Huttenlocher's, a pass down the
// columns and one along the rows.
const INF = 1e20;
export const distances = (
	inside: ArrayLike<number>,
	w: number,
	h: number,
): Float32Array => {
	const n = Math.max(w, h);
	const f = new Float64Array(n);
	const d = new Float64Array(n);
	const v = new Int32Array(n);
	const z = new Float64Array(n + 1);
	const out = new Float32Array(w * h);
	const line = (len: number) => {
		let k = 0;
		v[0] = 0;
		z[0] = -INF;
		z[1] = INF;
		for (let q = 1; q < len; q++) {
			let s: number;
			for (;;) {
				const p = v[k]!;
				s = (f[q]! + q * q - (f[p]! + p * p)) / (2 * q - 2 * p);
				if (s > z[k]!) {
					break;
				}
				k--;
			}
			k++;
			v[k] = q;
			z[k] = s;
			z[k + 1] = INF;
		}
		k = 0;
		for (let q = 0; q < len; q++) {
			while (z[k + 1]! < q) {
				k++;
			}
			const p = v[k]!;
			d[q] = (q - p) * (q - p) + f[p]!;
		}
	};
	const sq = new Float64Array(w * h);
	for (let x = 0; x < w; x++) {
		for (let y = 0; y < h; y++) {
			f[y] = inside[y * w + x] ? INF : 0;
		}
		line(h);
		for (let y = 0; y < h; y++) {
			sq[y * w + x] = d[y]!;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			f[x] = sq[y * w + x]!;
		}
		line(w);
		for (let x = 0; x < w; x++) {
			// (Nothing but him in the picture: as deep in as it is big.)
			out[y * w + x] = Math.sqrt(Math.min(d[x]!, n * n));
		}
	}
	return out;
};

// A picture's numbers softened: each the mean of those round it, the
// nearer the more (`sigma` pixels).
const softened = (
	src: Float32Array,
	w: number,
	h: number,
	sigma: number,
): Float32Array => {
	const r = Math.max(1, Math.ceil(sigma * 3));
	const kern = new Float32Array(r * 2 + 1);
	let sum = 0;
	for (let i = -r; i <= r; i++) {
		const k = Math.exp((-i * i) / (2 * sigma * sigma));
		kern[i + r] = k;
		sum += k;
	}
	for (let i = 0; i < kern.length; i++) {
		kern[i]! /= sum;
	}
	const mid = new Float32Array(w * h);
	const out = new Float32Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const xx = x + i < 0 ? 0 : x + i >= w ? w - 1 : x + i;
				a += src[y * w + xx]! * kern[i + r]!;
			}
			mid[y * w + x] = a;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const yy = y + i < 0 ? 0 : y + i >= h ? h - 1 : y + i;
				a += mid[yy * w + x]! * kern[i + r]!;
			}
			out[y * w + x] = a;
		}
	}
	return out;
};

// THE SHAPE OF HIM, a number a pixel - of the layers at half their size
// (his shape is smooth: worked out as fine as his drawing is, it is the
// same shape, four times the work): how far forward the front of him is
// there and how far back the back of him; how far in from his edge (under
// 0, outside him) and which way is in. And the picture his points are
// colored from.
type Field = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	all: Uint8Array;
	zf: Float32Array;
	zb: Float32Array;
	sdf: Float32Array;
	gx: Float32Array;
	gy: Float32Array;
	// The picture: the front of him its left (the layers' own pixels), the
	// back of him beside it, from `backAt` across, at half the size.
	pic: HeadDeep["pic"];
	picScale: number;
	backAt: number;
};
const SOLID = 128;
const ROUND = [1, 0, -1, 0, 0, 1, 0, -1] as const;
// (So much of nothing kept round him, pixels: his edge an edge on every
// side - his long hair's too, cut off at the foot of the drawing.)
const PAD = 4;
const MASKS = ["head", "ear", "hair", "hairBg", "band"] as const;
// The layers cut down to him (an even number of pixels each way).
const cut = (L: HeadLayers): HeadLayers | undefined => {
	const { w, h } = L;
	let bx0 = w;
	let by0 = h;
	let bx1 = -1;
	let by1 = -1;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const i = y * w + x;
			if (
				L.pic[i * 4 + 3]! >= SOLID ||
				L.head[i]! >= SOLID ||
				L.ear[i]! >= SOLID ||
				L.hair[i]! >= SOLID ||
				L.hairBg[i]! >= SOLID
			) {
				bx0 = Math.min(bx0, x);
				bx1 = Math.max(bx1, x);
				by0 = Math.min(by0, y);
				by1 = Math.max(by1, y);
			}
		}
	}
	if (bx1 < bx0) {
		return;
	}
	const len = bx1 - bx0 + 1;
	const cw = (len + PAD * 2 + 1) & ~1;
	const ch = (by1 - by0 + 1 + PAD * 2 + 1) & ~1;
	const C: HeadLayers = {
		w: cw,
		h: ch,
		x0: L.x0 + (bx0 - PAD) / L.scale,
		y0: L.y0 + (by0 - PAD) / L.scale,
		scale: L.scale,
		pic: new Uint8ClampedArray(cw * ch * 4),
		head: new Uint8Array(cw * ch),
		ear: new Uint8Array(cw * ch),
		hair: new Uint8Array(cw * ch),
		hairBg: new Uint8Array(cw * ch),
		band: new Uint8Array(cw * ch),
	};
	for (let y = by0; y <= by1; y++) {
		const from = y * w + bx0;
		const to = (y - by0 + PAD) * cw + PAD;
		C.pic.set(L.pic.subarray(from * 4, (from + len) * 4), to * 4);
		for (const k of MASKS) {
			C[k].set(L[k].subarray(from, from + len), to);
		}
	}
	return C;
};
const field = (whole: HeadLayers, tone: HeadTone): Field | undefined => {
	const L = cut(whole);
	if (!L) {
		return;
	}
	const w = L.w / 2;
	const h = L.h / 2;
	const scale = L.scale / 2;
	const n = w * h;
	const px = 1 / scale;
	// (Each of the half-size pixels: there if most of its four are.)
	const most = (a: ArrayLike<number>, x: number, y: number, step: number) => {
		const i = (y * 2 * L.w + x * 2) * step + step - 1;
		return (
			a[i]! + a[i + step]! + a[i + L.w * step]! + a[i + L.w * step + step]! >=
			SOLID * 4
		);
	};
	const head = new Uint8Array(n);
	const ear = new Uint8Array(n);
	const hairOn = new Float32Array(n);
	const vol = new Uint8Array(n);
	const all = new Uint8Array(n);
	const out = new Uint8Array(n);
	const band = new Uint8Array(n);
	let i = 0;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++, i++) {
			const hd = most(L.head, x, y, 1);
			const hr = most(L.hair, x, y, 1);
			const v = hd || hr || most(L.hairBg, x, y, 1);
			const e = !hd && most(L.ear, x, y, 1);
			head[i] = hd ? 1 : 0;
			ear[i] = e ? 1 : 0;
			hairOn[i] = hr && hd ? 1 : 0;
			vol[i] = v ? 1 : 0;
			all[i] = v || e || most(L.pic, x, y, 4) ? 1 : 0;
			out[i] = 1 - all[i]!;
			band[i] = most(L.band, x, y, 1) ? 1 : 0;
		}
	}
	// (Pixels to faces.js units; an edge between two pixels, not at the
	// middle of the first outside.)
	const units = (d: Float32Array) => {
		for (let k = 0; k < n; k++) {
			d[k] = Math.max(0, d[k]! - 0.5) * px;
		}
		return d;
	};
	const dHead = units(distances(head, w, h));
	const dVol = units(distances(vol, w, h));
	const dEar = units(distances(ear, w, h));
	const dAll = units(distances(all, w, h));
	const dOut = units(distances(out, w, h));
	let inR = 0;
	for (let k = 0; k < n; k++) {
		inR = Math.max(inR, dVol[k]!);
	}
	const back = Math.min(D_BACK[1], Math.max(D_BACK[0], 1.05 * inR));
	// (His hair over his forehead, a little off it.)
	const bangs = softened(hairOn, w, h, 3 * scale);
	let zf: Float32Array = new Float32Array(n);
	let zb: Float32Array = new Float32Array(n);
	const raw = new Float32Array(n);
	i = 0;
	for (let y = 0; y < h; y++) {
		const Y = L.y0 + (y + 0.5) * px;
		const fwd = ramp(Y, HAIR_FWD.y0, HAIR_FWD.y1, HAIR_FWD.at0, HAIR_FWD.at1);
		const tuck = ramp(Y, TUCK.y0, TUCK.y1, 1, TUCK.at1);
		for (let x = 0; x < w; x++, i++) {
			if (!all[i]) {
				raw[i] = -dOut[i]!;
				continue;
			}
			raw[i] = dAll[i]!;
			const X = L.x0 + (x + 0.5) * px;
			if (vol[i]) {
				// (A head is rounder than a pillow: some of its depth by how far
				// from its middle, the rest by how far in from its edge.)
				const bx = (X - HEAD_MID.x) / 160;
				const by = (Y - HEAD_MID.y) / 235;
				const ball = Math.sqrt(Math.max(0, 1 - bx * bx - by * by));
				let skull = 0;
				if (head[i]) {
					// (His nose, under the drawn one.)
					const nx = (X - HEAD_MID.x) / 13;
					const ny = (Y - 332) / (Y < 352 ? 20 : 9);
					skull =
						D_FRONT * (0.72 * prof(dHead[i]! / RISE) + 0.28 * ball) +
						15 * Math.exp(-nx * nx - ny * ny) +
						bangs[i]! * 7;
				}
				const round = prof(dVol[i]! / RISE);
				zf[i] = Math.max(skull, D_FRONT * fwd * round);
				zb[i] = -back * round * (0.75 + 0.25 * ball) * tuck;
			} else if (ear[i]) {
				const e = prof(dEar[i]! / EAR.rise);
				zf[i] = EAR.front * e;
				zb[i] = -EAR.back * e;
			} else {
				const t = THIN.deep * prof(dAll[i]! / THIN.rise);
				zf[i] = t;
				zb[i] = -t;
			}
		}
	}
	zf = softened(zf, w, h, 2.2 * scale);
	zb = softened(zb, w, h, 2.2 * scale);
	const sdf = softened(raw, w, h, 2 * scale);
	const gx = new Float32Array(n);
	const gy = new Float32Array(n);
	i = 0;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++, i++) {
			const dx = sdf[x + 1 < w ? i + 1 : i]! - sdf[x > 0 ? i - 1 : i]!;
			const dy = sdf[y + 1 < h ? i + w : i]! - sdf[y > 0 ? i - w : i]!;
			const l = Math.hypot(dx, dy) || 1;
			gx[i] = dx / l;
			gy[i] = dy / l;
		}
	}

	// THE PICTURE: the drawing of him, his colors carried out past his edge
	// (so nothing of him is ever colored from the nothing round him); and
	// the back of his head beside it.
	const fw = L.w;
	const backAt = fw + 2;
	const pw = backAt + w;
	const ph = L.h;
	const data = new Uint8ClampedArray(pw * ph * 4);
	const known = new Uint8Array(fw * ph);
	let todo: number[] = [];
	for (let y = 0; y < ph; y++) {
		for (let x = 0; x < fw; x++) {
			const s = (y * fw + x) * 4;
			const o = (y * pw + x) * 4;
			// (Not its soft edge, half nothing.)
			if (L.pic[s + 3]! >= 250) {
				data[o] = L.pic[s]!;
				data[o + 1] = L.pic[s + 1]!;
				data[o + 2] = L.pic[s + 2]!;
				known[y * fw + x] = 1;
			} else {
				todo.push(y * fw + x);
			}
			data[o + 3] = 255;
		}
	}
	for (let pass = 0; pass < 8 && todo.length > 0; pass++) {
		const got: number[] = [];
		const left: number[] = [];
		for (const at of todo) {
			const x = at % fw;
			const y = (at - x) / fw;
			let r = 0;
			let g = 0;
			let b = 0;
			let k = 0;
			for (let e = 0; e < 4; e++) {
				const xx = x + ROUND[e * 2]!;
				const yy = y + ROUND[e * 2 + 1]!;
				if (xx >= 0 && yy >= 0 && xx < fw && yy < ph && known[yy * fw + xx]) {
					const o = (yy * pw + xx) * 4;
					r += data[o]!;
					g += data[o + 1]!;
					b += data[o + 2]!;
					k++;
				}
			}
			if (k > 0) {
				got.push(at, r / k, g / k, b / k);
			} else {
				left.push(at);
			}
		}
		// (Not from one another in the same pass.)
		for (let k = 0; k < got.length; k += 4) {
			const at = got[k]!;
			const x = at % fw;
			const o = (((at - x) / fw) * pw + x) * 4;
			data[o] = got[k + 1]!;
			data[o + 1] = got[k + 2]!;
			data[o + 2] = got[k + 3]!;
			known[at] = 1;
		}
		todo = left;
	}
	// The back of his head: his hair down to his nape (none, bald), his
	// skin; and what he wears round his head going on round the back of it
	// - each row of it that reaches both sides of him.
	const nape = tone.long ? NAPE.long : NAPE.short;
	const drawn = (x: number, y: number) => {
		const s = ((y * 2 + 1) * fw + x * 2) * 4;
		return [L.pic[s]!, L.pic[s + 1]!, L.pic[s + 2]!] as const;
	};
	for (let y = 0; y < h; y++) {
		const Y = L.y0 + (y + 0.5) * px;
		let l = -1;
		let r = -1;
		for (let x = 0; x < w; x++) {
			if (all[y * w + x]) {
				if (l < 0) {
					l = x;
				}
				r = x;
			}
		}
		// (A row of it: across at least half of him there - not a stripe on
		// his glasses' arm.)
		let round: (readonly [number, number, number])[] | undefined;
		if (l >= 0) {
			let bl = -1;
			let br = -1;
			for (let x = l; x <= r; x++) {
				if (band[y * w + x]) {
					if (bl < 0) {
						bl = x;
					}
					br = x;
				}
			}
			if (bl >= 0 && br - bl >= BAND_ACROSS * (r - l) && br - bl >= 4) {
				round = [drawn(bl + 1, y), drawn(br - 1, y)];
			}
		}
		for (let x = 0; x < w; x++) {
			const k = y * w + x;
			const o = (y * pw + backAt + x) * 4;
			let c: readonly number[] = tone.skin;
			if (round) {
				const u = clamp01((x - l) / Math.max(1, r - l));
				c = [0, 1, 2].map((e) => round[0]![e]! * (1 - u) + round[1]![e]! * u);
			} else if (!tone.bald) {
				const X = L.x0 + (x + 0.5) * px;
				const side = clamp01(Math.abs(X - HEAD_MID.x) / NAPE.across);
				if (Y < nape - NAPE.dip * side * side && (vol[k] || !all[k])) {
					c = tone.hair;
				}
			}
			data[o] = c[0]!;
			data[o + 1] = c[1]!;
			data[o + 2] = c[2]!;
			data[o + 3] = 255;
		}
	}
	// (Under the back of him, and between the two, more of the same:
	// nothing dark beside either when the picture is drawn small.)
	for (let y = 0; y < ph; y++) {
		for (let x = fw; x < pw; x++) {
			if (x >= backAt && y < h) {
				continue;
			}
			const o = (y * pw + x) * 4;
			const s = x < backAt ? (y * pw + fw - 1) * 4 : ((h - 1) * pw + x) * 4;
			data[o] = data[s]!;
			data[o + 1] = data[s + 1]!;
			data[o + 2] = data[s + 2]!;
			data[o + 3] = 255;
		}
	}
	return {
		w,
		h,
		x0: L.x0,
		y0: L.y0,
		scale,
		all,
		zf,
		zb,
		sdf,
		gx,
		gy,
		pic: { w: pw, h: ph, data },
		picScale: L.scale,
		backAt,
	};
};

// A MESH OF HIM: a point each corner of a grid of cells laid over the
// drawing, a face each cell that is his - once for the front of him, once
// for the back, meeting round his edge (the corners there moved onto it:
// left where the grid has them, each a little in or out of it by its own
// amount, they are a ripple down the side of his head).
const mesh = (F: Field, cell: number): HeadMesh => {
	const { w, h, scale, all, zf, zb, sdf, gx, gy, pic, picScale, backAt } = F;
	const px = 1 / scale;
	const cols = Math.ceil((w * px) / cell);
	const rows = Math.ceil((h * px) / cell);
	// (A number of the field where a point is, between its pixels.)
	const at = (f: ArrayLike<number>, X: number, Y: number) => {
		const fx = Math.min(w - 1, Math.max(0, (X - F.x0) * scale - 0.5));
		const fy = Math.min(h - 1, Math.max(0, (Y - F.y0) * scale - 0.5));
		const x0 = Math.floor(fx);
		const y0 = Math.floor(fy);
		const x1 = Math.min(w - 1, x0 + 1);
		const y1 = Math.min(h - 1, y0 + 1);
		const tx = fx - x0;
		const ty = fy - y0;
		return (
			(f[y0 * w + x0]! * (1 - tx) + f[y0 * w + x1]! * tx) * (1 - ty) +
			(f[y1 * w + x0]! * (1 - tx) + f[y1 * w + x1]! * tx) * ty
		);
	};
	const inside = new Uint8Array(cols * rows);
	for (let cy = 0; cy < rows; cy++) {
		for (let cx = 0; cx < cols; cx++) {
			let k = 0;
			for (let j = 0; j < 4; j++) {
				for (let i = 0; i < 4; i++) {
					const x = Math.floor((cx + (i + 0.5) / 4) * cell * scale);
					const y = Math.floor((cy + (j + 0.5) / 4) * cell * scale);
					if (x < w && y < h && all[y * w + x]) {
						k++;
					}
				}
			}
			inside[cy * cols + cx] = k > 8 ? 1 : 0;
		}
	}
	const isIn = (cx: number, cy: number) =>
		cx >= 0 &&
		cy >= 0 &&
		cx < cols &&
		cy < rows &&
		inside[cy * cols + cx] === 1;
	// (A corner: one of his if a cell round it is; at his edge if one is
	// not - or if it is outside him all the same, in a nick in his outline
	// finer than the cells: the front of him and the back of him would
	// both lie flat there, one on the other.)
	const nw = cols + 1;
	const index = new Int32Array(nw * (rows + 1)).fill(-1);
	const nodes: { x: number; y: number; edge: boolean }[] = [];
	for (let ny = 0; ny <= rows; ny++) {
		for (let nx = 0; nx <= cols; nx++) {
			const k =
				Number(isIn(nx - 1, ny - 1)) +
				Number(isIn(nx, ny - 1)) +
				Number(isIn(nx - 1, ny)) +
				Number(isIn(nx, ny));
			if (k > 0) {
				index[ny * nw + nx] = nodes.length;
				const x = F.x0 + nx * cell;
				const y = F.y0 + ny * cell;
				nodes.push({ x, y, edge: k < 4 || at(sdf, x, y) <= 0 });
			}
		}
	}
	const n = nodes.length;
	const points = new Float32Array(n * 2 * HEAD_POINT);
	const fu = (X: number) => ((X - F.x0) * picScale) / pic.w;
	const fv = (Y: number) => ((Y - F.y0) * picScale) / pic.h;
	const bu = (X: number) => (backAt + (X - F.x0) * scale) / pic.w;
	const bv = (Y: number) => ((Y - F.y0) * scale) / pic.h;
	for (let i = 0; i < n; i++) {
		const nd = nodes[i]!;
		let { x, y } = nd;
		let ix = at(gx, x, y);
		let iy = at(gy, x, y);
		const il = Math.hypot(ix, iy) || 1;
		ix /= il;
		iy /= il;
		let d = at(sdf, x, y);
		if (nd.edge) {
			x -= ix * d;
			y -= iy * d;
			d = 0;
		}
		// (Its color from a little way in from his edge - and the back of
		// his head's, at his edge, from the same place.)
		const inBy = Math.max(0, COLOR_IN - d);
		const rimBy = COLOR_IN - d;
		const t = clamp01(d / BACK_IN);
		for (let side = 0; side < 2; side++) {
			const o = (i + side * n) * HEAD_POINT;
			points[o] = x - HEAD_MID.x;
			points[o + 1] = y - HEAD_MID.y;
			points[o + 2] = nd.edge ? 0 : at(side ? zb : zf, x, y);
			points[o + 6] = fu(x + ix * (side ? rimBy : inBy));
			points[o + 7] = fv(y + iy * (side ? rimBy : inBy));
			points[o + 8] = bu(x);
			points[o + 9] = bv(y);
			points[o + 10] = side ? t * t * (3 - 2 * t) : 0;
		}
	}
	const idx: number[] = [];
	const P = (i: number, k: number) => points[i * HEAD_POINT + k]!;
	const tri = (a: number, b: number, c: number) => {
		idx.push(a, b, c);
		const ux = P(b, 0) - P(a, 0);
		const uy = P(b, 1) - P(a, 1);
		const uz = P(b, 2) - P(a, 2);
		const vx = P(c, 0) - P(a, 0);
		const vy = P(c, 1) - P(a, 1);
		const vz = P(c, 2) - P(a, 2);
		const nx = uy * vz - uz * vy;
		const ny = uz * vx - ux * vz;
		const nz = ux * vy - uy * vx;
		for (const p of [a, b, c]) {
			points[p * HEAD_POINT + 3]! += nx;
			points[p * HEAD_POINT + 4]! += ny;
			points[p * HEAD_POINT + 5]! += nz;
		}
	};
	const far2 = (a: number, b: number) =>
		(P(a, 0) - P(b, 0)) ** 2 +
		(P(a, 1) - P(b, 1)) ** 2 +
		(P(a, 2) - P(b, 2)) ** 2;
	for (let cy = 0; cy < rows; cy++) {
		for (let cx = 0; cx < cols; cx++) {
			if (!isIn(cx, cy)) {
				continue;
			}
			const a0 = index[cy * nw + cx]!;
			const b0 = index[cy * nw + cx + 1]!;
			const c0 = index[(cy + 1) * nw + cx + 1]!;
			const d0 = index[(cy + 1) * nw + cx]!;
			// (A cell all of it at his edge - an ear, a lock of his hair - is
			// a sheet: drawn once, seen from both sides.)
			const sheet =
				nodes[a0]!.edge &&
				nodes[b0]!.edge &&
				nodes[c0]!.edge &&
				nodes[d0]!.edge;
			for (let side = 0; side < (sheet ? 1 : 2); side++) {
				const a = a0 + side * n;
				const b = b0 + side * n;
				const c = c0 + side * n;
				const d = d0 + side * n;
				// (Split across its shorter way; the back of him the other way
				// round, facing back.)
				if (far2(a, c) <= far2(b, d)) {
					if (side === 0) {
						tri(a, b, c);
						tri(a, c, d);
					} else {
						tri(c, b, a);
						tri(d, c, a);
					}
				} else if (side === 0) {
					tri(a, b, d);
					tri(b, c, d);
				} else {
					tri(d, b, a);
					tri(d, c, b);
				}
			}
		}
	}
	// Which way each point faces: as the faces round it do - round his edge,
	// the front of him and the back of him as one.
	for (let i = 0; i < n; i++) {
		const f = i * HEAD_POINT;
		const b = (i + n) * HEAD_POINT;
		if (nodes[i]!.edge) {
			const sx = points[f + 3]! + points[b + 3]!;
			const sy = points[f + 4]! + points[b + 4]!;
			const sz = points[f + 5]! + points[b + 5]!;
			if (Math.hypot(sx, sy, sz) > 1e-9) {
				points[f + 3] = points[b + 3] = sx;
				points[f + 4] = points[b + 4] = sy;
				points[f + 5] = points[b + 5] = sz;
			}
		}
		for (const o of [f, b]) {
			const l = Math.hypot(points[o + 3]!, points[o + 4]!, points[o + 5]!);
			if (l > 0) {
				points[o + 3]! /= l;
				points[o + 4]! /= l;
				points[o + 5]! /= l;
			} else {
				points[o + 5] = o === f ? 1 : -1;
			}
		}
	}
	return { cell, points, idx: new Uint16Array(idx) };
};

// His head from his layers: his shape (`headField`), then the meshes of it
// and its picture (`headMeshes`) - two pieces of work, for two gaps between
// frames; or all at once.
export type HeadField = Field;
export const headField = field;
export const headMeshes = (
	F: HeadField,
	cells: readonly number[] = HEAD_CELLS,
): HeadDeep => {
	const meshes = cells.map((cell) => mesh(F, cell));
	let reach = 0;
	const { points } = meshes[0]!;
	for (let i = 0; i < points.length; i += HEAD_POINT) {
		reach = Math.max(
			reach,
			Math.hypot(points[i]!, points[i + 1]!, points[i + 2]!),
		);
	}
	return { pic: F.pic, meshes, reach };
};
export const headDeep = (
	L: HeadLayers,
	tone: HeadTone,
	cells: readonly number[] = HEAD_CELLS,
): HeadDeep | undefined => {
	const F = field(L, tone);
	return F ? headMeshes(F, cells) : undefined;
};
