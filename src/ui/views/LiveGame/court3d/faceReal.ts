// HIS EYES, REAL ONES, ON A HEAD BUILT ROUND HIS DRAWING (see headGeo.ts
// CARTOON): no ink on his face, but an eyeball in his head and lids of his
// own skin over it - each eye as faces.js draws it (where, how wide, turned
// how, its corners, how open, rounder over its top or flatter, where it
// tilts), made a man's: open as a man's eye is (so much of his eye's width,
// more for an eye drawn rounder - faces.js's eyes are open half again as
// wide as a man's), its iris and the ball of it a man's for an eye so wide,
// his upper lid down over the top of his iris, the crease over it, his lashes
// a dark line along his lid's edge.
//
// From his eyes' own picture (see faceLayers.ts EYE_OPEN): each eye's
// opening as drawn, its line and all - wherever faces.js puts it, turned,
// mirrored, as it draws it.

import { HEAD_MID, HEAD_POINT } from "./headGeo.ts";

// A PICTURE OF ONE OF HIS PARTS BY ITSELF (see headGeo.ts HeadLayers): how
// much of it there is at each pixel, `scale` pixels to a unit of faces.js's,
// the first at (x0, y0) of its 400 x 600 box.
export type FaceMask = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	a: Uint8Array;
};
const alphaAt = (m: FaceMask) => (X: number, Y: number) => {
	const fx = (X - m.x0) * m.scale - 0.5;
	const fy = (Y - m.y0) * m.scale - 0.5;
	const x0 = Math.floor(fx);
	const y0 = Math.floor(fy);
	const tx = fx - x0;
	const ty = fy - y0;
	const px = (x: number, y: number) =>
		x < 0 || y < 0 || x >= m.w || y >= m.h ? 0 : m.a[y * m.w + x]! / 255;
	return (
		(px(x0, y0) * (1 - tx) + px(x0 + 1, y0) * tx) * (1 - ty) +
		(px(x0, y0 + 1) * (1 - tx) + px(x0 + 1, y0 + 1) * tx) * ty
	);
};
const clamp01 = (t: number) => (t < 0 ? 0 : t > 1 ? 1 : t);
const smooth = (t: number) => {
	const u = clamp01(t);
	return u * u * (3 - 2 * u);
};
const mix = (a: number, b: number, t: number) => a + (b - a) * t;

// HIS EYE AS DRAWN: which side of him (-1: the drawing's left), its corners
// (faces.js units, in its box: the inner, by his nose; the outer), and how
// far its opening reaches over the line between them and under it at
// EYE_ALONG + 1 points along it, inner to outer; his pupil as drawn, where
// and how big round.
export type DrawnEye = {
	s: -1 | 1;
	inner: readonly [number, number];
	outer: readonly [number, number];
	up: Float32Array;
	low: Float32Array;
	pupil?: { x: number; y: number; r: number };
};
export const EYE_ALONG = 24;
// (Its line - faces.js's, 5 wide - so much of it the eye's own: what is
// seen of it from across the room, its edge; not all of it.)
const EYE_LINE = 1.5;
const EYE_MID = 200;

// (The box round where a mask is drawn - its pixels of `a` at least half
// there - columns then rows, both ends in; none, empty.)
const boxOf = (a: Uint8Array, w: number, h: number) => {
	let x0 = w;
	let x1 = -1;
	let y0 = h;
	let y1 = -1;
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			if (a[y * w + x]! >= 128) {
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x);
				y0 = Math.min(y0, y);
				y1 = Math.max(y1, y);
			}
		}
	}
	return { x0, x1, y0, y1 };
};
export const drawnEyesOf = (m: FaceMask, pupils?: Uint8Array): DrawnEye[] => {
	const at = alphaAt(m);
	const out: DrawnEye[] = [];
	const px = 1 / m.scale;
	// (Looked for only where they are drawn.)
	const b = boxOf(m.a, m.w, m.h);
	const pb = pupils && boxOf(pupils, m.w, m.h);
	for (const s of [-1, 1] as const) {
		let n = 0;
		let lo = Infinity;
		let hi = -Infinity;
		for (let y = b.y0; y <= b.y1; y++) {
			for (let x = b.x0; x <= b.x1; x++) {
				if (m.a[y * m.w + x]! < 128) {
					continue;
				}
				const X = m.x0 + (x + 0.5) * px;
				if ((X - EYE_MID) * s <= 0) {
					continue;
				}
				n++;
				lo = Math.min(lo, X);
				hi = Math.max(hi, X);
			}
		}
		if (n < 12) {
			continue;
		}
		// (Each corner where it reaches furthest in, or out - and how high
		// there, the middle of what of it is that far.)
		const cornerAt = (X0: number): [number, number] => {
			let sy = 0;
			let sw = 0;
			let sx = 0;
			for (let y = b.y0; y <= b.y1; y++) {
				for (let x = b.x0; x <= b.x1; x++) {
					const a = m.a[y * m.w + x]!;
					const X = m.x0 + (x + 0.5) * px;
					if (a < 128 || Math.abs(X - X0) > 2.5 * px) {
						continue;
					}
					const k = (a / 255) * (1 - Math.abs(X - X0) / (3 * px));
					sy += k * (m.y0 + (y + 0.5) * px);
					sx += k * X;
					sw += k;
				}
			}
			const out = X0 > (lo + hi) / 2 ? hi + px / 2 : lo - px / 2;
			return [mix(sx / sw, out, 0.6), sy / sw];
		};
		const inner = cornerAt(s < 0 ? hi : lo);
		const outer = cornerAt(s < 0 ? lo : hi);
		const W = Math.hypot(outer[0] - inner[0], outer[1] - inner[1]);
		if (W < 6) {
			continue;
		}
		const ex = (outer[0] - inner[0]) / W;
		const ey = (outer[1] - inner[1]) / W;
		// (Up the drawing, square to the line between its corners.)
		let ux = ey;
		let uy = -ex;
		if (uy > 0) {
			ux = -ux;
			uy = -uy;
		}
		const up = new Float32Array(EYE_ALONG + 1);
		const low = new Float32Array(EYE_ALONG + 1);
		const step = 0.25;
		for (let i = 0; i <= EYE_ALONG; i++) {
			const t = i / EYE_ALONG;
			const PX = inner[0] + t * W * ex;
			const PY = inner[1] + t * W * ey;
			for (const [arr, k] of [
				[up, 1],
				[low, -1],
			] as const) {
				let far = 0;
				let was = at(PX, PY);
				for (let v = step; v < W; v += step) {
					const now = at(PX + ux * v * k, PY + uy * v * k);
					if (was >= 0.5 && now < 0.5) {
						far = v - step + (step * (was - 0.5)) / (was - now);
					}
					was = now;
				}
				arr[i] = far;
			}
		}
		let pupil: DrawnEye["pupil"];
		if (pupils && pb) {
			let sx = 0;
			let sy = 0;
			let sw = 0;
			for (let y = pb.y0; y <= pb.y1; y++) {
				for (let x = pb.x0; x <= pb.x1; x++) {
					const a = pupils[y * m.w + x]!;
					const X = m.x0 + (x + 0.5) * px;
					if (a < 128 || (X - EYE_MID) * s <= 0) {
						continue;
					}
					sx += X;
					sy += m.y0 + (y + 0.5) * px;
					sw++;
				}
			}
			if (sw > 0) {
				pupil = { x: sx / sw, y: sy / sw, r: Math.sqrt(sw / Math.PI) * px };
			}
		}
		out.push({ s, inner, outer, up, low, ...(pupil && { pupil }) });
	}
	return out;
};

// A MAN'S EYE FOR ONE AS DRAWN (Farkas; Bergeron): open so much of how wide
// it is - a man's 9-10 mm of 30, his eye's height as drawn (of its width)
// read as from so little to so much of that (so faces.js's round, staring
// eyes are a man's wide-open ones, its narrow ones a man's narrow ones); his
// upper lid so much of it (over the line between his corners; a man's two
// thirds of it), as drawn so much; each lid's edge as drawn so much, a
// man's the rest - his upper lid's highest a little in of the middle of it,
// his lower lid's lowest a little out of it, each so full; his iris so
// much of his eye's width across (11.7 mm of 30), so much of it under his
// upper lid (1.5 mm), a little in toward his nose; his eyeball so big
// round (12 mm).
const EYE_MAN = {
	open: { least: 0.19, most: 0.43, at: -0.02, per: 0.74 },
	upShare: { man: 0.66, drawn: 0.7, least: 0.5, most: 0.84 },
	drawn: 0.8,
	upPeak: { at: 0.42, full: 0.8 },
	lowPeak: { at: 0.6, full: 1.05 },
	iris: 0.195,
	tuck: 0.3,
	toNose: 0.02,
	ball: 0.4,
};
// HIS EYE: which side; its corners (faces.js units, in its box); his lids'
// edges, so far over and under the line between them (EYE_ALONG + 1 points
// along it, inner to outer); how big round his iris is, where its middle
// is (along, over the line - faces.js units), how big round his eyeball.
export type RealEye = {
	s: -1 | 1;
	inner: readonly [number, number];
	outer: readonly [number, number];
	up: Float32Array;
	low: Float32Array;
	iris: number;
	irisAt: readonly [number, number];
	ball: number;
};
// (A lid's edge as a man's is shaped: 0 at its corners, its highest -
// 1 - so far along it, so full.)
const lidCurve = (t: number, peak: number, full: number) => {
	if (t <= 0 || t >= 1) {
		return 0;
	}
	const u = t ** (Math.log(0.5) / Math.log(peak));
	return Math.sin(Math.PI * u) ** full;
};
// (Along a lid's edge, at so far along its corners' line - between its
// points.)
export const lidAt = (arr: Float32Array, t: number) => {
	const f = clamp01(t) * EYE_ALONG;
	const i = Math.min(EYE_ALONG - 1, Math.floor(f));
	return mix(arr[i]!, arr[i + 1]!, f - i);
};
export const realEyeOf = (d: DrawnEye): RealEye => {
	const M = EYE_MAN;
	const W0 = Math.hypot(d.outer[0] - d.inner[0], d.outer[1] - d.inner[1]);
	// (Its line's own: in from its edge.)
	const ex = (d.outer[0] - d.inner[0]) / W0;
	const ey = (d.outer[1] - d.inner[1]) / W0;
	const inner = [
		d.inner[0] + ex * EYE_LINE,
		d.inner[1] + ey * EYE_LINE,
	] as const;
	const outer = [
		d.outer[0] - ex * EYE_LINE,
		d.outer[1] - ey * EYE_LINE,
	] as const;
	const W = W0 - 2 * EYE_LINE;
	const shown = (a: Float32Array) => a.map((v) => Math.max(0, v - EYE_LINE));
	const up0 = shown(d.up);
	const low0 = shown(d.low);
	let upMost = 0;
	let lowMost = 0;
	for (let i = 0; i <= EYE_ALONG; i++) {
		upMost = Math.max(upMost, up0[i]!);
		lowMost = Math.max(lowMost, low0[i]!);
	}
	const tall = upMost + lowMost;
	const open =
		W *
		Math.min(
			M.open.most,
			Math.max(M.open.least, M.open.at + (M.open.per * tall) / Math.max(1, W)),
		);
	const share = Math.min(
		M.upShare.most,
		Math.max(
			M.upShare.least,
			mix(
				M.upShare.man,
				tall > 0 ? upMost / tall : M.upShare.man,
				M.upShare.drawn,
			),
		),
	);
	const up = new Float32Array(EYE_ALONG + 1);
	const low = new Float32Array(EYE_ALONG + 1);
	for (let i = 0; i <= EYE_ALONG; i++) {
		const t = i / EYE_ALONG;
		const du = upMost > 0 ? up0[i]! / upMost : 0;
		const dl = lowMost > 0 ? low0[i]! / lowMost : 0;
		// (As drawn, only between its corners: none at them.)
		const ends = smooth(Math.min(t, 1 - t) / 0.12);
		up[i] =
			open *
			share *
			mix(lidCurve(t, M.upPeak.at, M.upPeak.full), du * ends, M.drawn);
		low[i] =
			open *
			(1 - share) *
			mix(lidCurve(t, M.lowPeak.at, M.lowPeak.full), dl * ends, M.drawn);
	}
	// (Smoothed along: no steps of the drawing's pixels in it.)
	for (const arr of [up, low]) {
		const was = arr.slice();
		for (let i = 1; i < EYE_ALONG; i++) {
			arr[i] = (was[i - 1]! + 2 * was[i]! + was[i + 1]!) / 4;
		}
		arr[0] = 0;
		arr[EYE_ALONG] = 0;
	}
	const iris = M.iris * W;
	const along = 0.5 - M.toNose;
	const over = lidAt(up, along) + M.tuck * iris - iris;
	return {
		s: d.s,
		inner,
		outer,
		up,
		low,
		iris,
		irisAt: [along, over],
		ball: M.ball * W,
	};
};

// HIS EYE IN HIS HEAD (his head's own units: across from the middle of his
// face, down it, toward whoever looks at him): his eyeball's middle and how
// big round, his iris on it; the front of his cornea so far out of his face
// there (as faces.js units, out of his face's own shape at his iris: a
// man's cornea about level with his face round his eye, his eye in its
// socket - see headGeo.ts RELIEF.eyes) - no corner of his eye deeper than
// so far back of it; how thick his lids at their edge (a man's 2 mm), so
// far round their edge from its back - on his eyeball - to its front, with
// his lashes; the crease over his upper lid so far over its edge (of his
// eye's width), so deep, so wide, so dark; his lids so far out round his
// eye from their edge (of his eye's width: over it, under it), then into
// his face over so much more, then their foot under it over so much more,
// standing off it so much - so much less out from his eye's corners (over
// so much of its width in from them: not out over his nose); the shape of
// his face under it all so far behind them, and so far round them (so his
// head's own mesh, coarser, is never seen through them).
const EYE3 = {
	apexOut: 6,
	deepest: 14,
	lid: 2.8,
	edge: 0.6,
	crease: { at: 0.2, deep: 1.1, wide: 1.6, dark: 0.22 },
	lids: { up: 0.18, low: 0.06 },
	into: { up: 0.26, low: 0.16 },
	foot: { up: 0.06, low: 0.06 },
	corner: { k: 0.35, over: 0.25 },
	off: 0.5,
	behind: 3,
	deep: { by: 14, in: 3, out: 6 },
	margin: 8,
};
type EyeOn = typeof EYE3;
// ON A REAL MAN'S FACE (see manHead.ts: his socket, his lids and the fold
// over them are its own): only his lids' edges and his lashes, up to the
// fold and into it - and his eyeball no further out than its.
const EYE3_MAN: EyeOn = {
	apexOut: 2.2,
	deepest: 12,
	lid: 2,
	edge: 0.6,
	crease: { at: 0.1, deep: 0.8, wide: 1.1, dark: 0.3 },
	lids: { up: 0.08, low: 0.025 },
	into: { up: 0.09, low: 0.075 },
	foot: { up: 0.045, low: 0.045 },
	corner: { k: 0.45, over: 0.2 },
	off: 0.4,
	behind: 2.6,
	deep: { by: 12, in: 3, out: 4 },
	margin: 7,
};
// HOW DARK HIS EYE IS (0 none - 1 black): his lashes along his upper lid's
// edge, so far out from it, fewer to its corners; his lower lid's; the
// edge of his lids between, toward his eyeball, wet and shaded; his
// eyeball shaded under his upper lid (so dark at it, less and less over so
// much of his eye's width down from it), over his lower lid (so dark, over
// so much) and into its corners (so dark, over so much of its width); the
// pink at its inner corner (his caruncle) over so much of its width, at
// its outer corner so much of that.
const EYE_DARK = {
	lash: { up: 0.9, low: 0.34, out: 3.2 },
	edge: { up: 0.42, low: 0.18 },
	ball: {
		under: 0.4,
		upOver: 0.14,
		over: 0.12,
		lowOver: 0.07,
		corners: 0.2,
		cornersOver: 0.14,
		base: 0.06,
	},
	pink: { inner: 0.1, outer: 0.35 },
};

export type EyeSolid = {
	// (His head's units.)
	c: readonly [number, number, number];
	r: number;
	iris: number;
	apex: number;
	on: EyeOn;
};
// (How far ahead of his eyeball's middle the front of his cornea is - see
// headGeo.ts corneaAhead - for an eye with no depth to it more than a
// man's.)
const corneaFront = (r: number, iris: number) => {
	const ir = Math.min(iris, r * 0.9);
	const rc = Math.max(r * 0.65, ir * 1.08);
	return Math.sqrt(r * r - ir * ir) - Math.sqrt(rc * rc - ir * ir) + rc;
};
// (In his eye's frame: along the line between its corners, over it.)
export const frameOf = (e: RealEye) => {
	const W = Math.hypot(e.outer[0] - e.inner[0], e.outer[1] - e.inner[1]);
	const ex = (e.outer[0] - e.inner[0]) / W;
	const ey = (e.outer[1] - e.inner[1]) / W;
	let ux = ey;
	let uy = -ex;
	if (uy > 0) {
		ux = -ux;
		uy = -uy;
	}
	const P = (t: number, v: number): [number, number] => [
		e.inner[0] + t * W * ex + v * ux,
		e.inner[1] + t * W * ey + v * uy,
	];
	return { W, ex, ey, ux, uy, P };
};
export const eyeSolidOf = (
	e: RealEye,
	faceAt: (X: number, Y: number) => number,
	// (On a real man's face: see EYE3_MAN.)
	man = false,
): EyeSolid => {
	const on = man ? EYE3_MAN : EYE3;
	const { P } = frameOf(e);
	const [X, Y] = P(e.irisAt[0], e.irisAt[1]);
	const apex = faceAt(X, Y) + on.apexOut;
	return {
		c: [X - HEAD_MID.x, Y - HEAD_MID.y, apex - corneaFront(e.ball, e.iris)],
		r: e.ball,
		iris: e.iris,
		apex,
		on,
	};
};
// (His eyeball's front at (X, Y) - faces.js units in its box - on his
// cornea where it stands out of it; past its edge seen from in front, back
// round it - no deeper than his eye's corners go.)
const ballAt = (b: EyeSolid, X: number, Y: number, cornea: boolean) => {
	const dx = X - HEAD_MID.x - b.c[0];
	const dy = Y - HEAD_MID.y - b.c[1];
	const q = (dx * dx + dy * dy) / (b.r * b.r);
	let z =
		q <= 1
			? b.c[2] + b.r * Math.sqrt(1 - q)
			: b.c[2] - b.r * (Math.sqrt(q) - 1) * 1.5;
	if (cornea) {
		const ir = Math.min(b.iris, b.r * 0.9);
		const rc = Math.max(b.r * 0.65, ir * 1.08);
		const cz =
			b.c[2] + Math.sqrt(b.r * b.r - ir * ir) - Math.sqrt(rc * rc - ir * ir);
		const qc = dx * dx + dy * dy;
		if (qc < rc * rc) {
			z = Math.max(z, cz + Math.sqrt(rc * rc - qc));
		}
	}
	return Math.max(z, b.apex - b.on.deepest);
};

// HIS EYE'S OPENING AS A LOOP (faces.js units): his upper lid's edge inner
// to outer, his lower lid's back - `n` points round it, closer together
// toward its corners; how much each is of his upper lid (1; his lower 0,
// half at his corners), how far along his eye.
const loopOf = (e: RealEye, n: number) => {
	const { P } = frameOf(e);
	const half = Math.max(2, Math.round(n / 2));
	const xs: number[] = [];
	const ys: number[] = [];
	const upper: number[] = [];
	const along: number[] = [];
	for (let i = 0; i <= half; i++) {
		const t = (1 - Math.cos((Math.PI * i) / half)) / 2;
		const [x, y] = P(t, lidAt(e.up, t));
		xs.push(x);
		ys.push(y);
		upper.push(0.5 + 0.5 * smooth(Math.min(t, 1 - t) / 0.14));
		along.push(t);
	}
	for (let i = half - 1; i >= 1; i--) {
		const t = (1 - Math.cos((Math.PI * i) / half)) / 2;
		const [x, y] = P(t, -lidAt(e.low, t));
		xs.push(x);
		ys.push(y);
		upper.push(0.5 - 0.5 * smooth(Math.min(t, 1 - t) / 0.14));
		along.push(t);
	}
	return { xs, ys, upper, along, n: xs.length };
};

// HIS EYE'S OWN MESH, a level of detail of it: his eyeball through its
// opening (rings in from under his lids' edges to the middle of it) and his
// lids round it (rings out from their edges, into his face) - each point as
// his head's are (see headGeo.ts HEAD_POINT: his eyeball's painted as one -
// see gpu/heads3d.ts - his lids his picture's color there), in his head's
// units; and what his face under it must be no nearer than (see `under`).
export type FaceMesh = { points: Float32Array; idx: Uint16Array };
const EYE_LODS = [
	{
		round: 56,
		rings: [0, 0.6, 1.4, 2.6],
		out: [0.1, 0.22, 0.36, 0.5, 0.63, 0.75, 0.86, 0.94, 1],
		ball: [1.12, 1, 0.78, 0.55, 0.3],
	},
	{
		round: 30,
		rings: [0, 0.6, 2.6],
		out: [0.2, 0.45, 0.7, 0.88, 1],
		ball: [1.12, 1, 0.6, 0.3],
	},
	{ round: 16, rings: [0, 0.6, 2.6], out: [0.4, 0.8, 1], ball: [1.12, 1, 0.5] },
	// (On a head a few pixels across, his eye two or three: the lash line round
	// his eyeball, no more of it than can be seen. A hundred faces an eye more
	// than that were a sixth of all of such a head's.)
	{ round: 8, rings: [0.6, 2.6], out: [1], ball: [1.12] },
] as const;
type EyeAt = {
	z: number;
	dark: number;
	// (How much it is his face's, not his lid's: lit as his face is there.)
	face: number;
};
// (Far out from his lids' edge, of his eye's width: so much of his upper
// lid's, the rest his lower's; so far along his eye.)
const outOf = (E: EyeOn, W: number, k: number, t: number) => {
	const c = E.corner;
	const near = mix(c.k, 1, smooth(Math.min(t, 1 - t) / c.over)) * W;
	const lid = mix(E.lids.low, E.lids.up, k) * near;
	const into = mix(E.into.low, E.into.up, k) * near;
	const foot = mix(E.foot.low, E.foot.up, k) * near;
	return { lid, into, foot, all: lid + into + foot, near };
};
// (His lid at (X, Y), so far out from its edge - so much of his upper lid's
// - and so far along his eye; on his face's own shape there, `face`.)
const lidAt3 = (
	b: EyeSolid,
	W: number,
	X: number,
	Y: number,
	s: number,
	k: number,
	t: number,
	face: number,
	sink: number,
): EyeAt => {
	const o = outOf(b.on, W, k, t);
	const g = ballAt(b, X, Y, true);
	let z = g + mix(0.3, b.on.lid, smooth(s / b.on.edge));
	const crease = b.on.crease.at * o.near;
	const ck =
		k *
		k *
		smooth(Math.min(t, 1 - t) / b.on.corner.over) *
		gauss((s - crease) / (b.on.crease.wide * 2));
	z -= b.on.crease.deep * ck;
	const into = smooth((s - o.lid) / o.into);
	z = mix(z, face + b.on.off, into);
	if (s > o.lid + o.into) {
		z =
			face +
			b.on.off -
			(b.on.off + sink) * smooth((s - o.lid - o.into) / o.foot);
	}
	const ends = 0.45 + 0.55 * smooth(Math.min(t, 1 - t) / 0.2);
	const lash = mix(EYE_DARK.lash.low, EYE_DARK.lash.up * ends, k * k);
	const edgeDark = mix(EYE_DARK.edge.low, EYE_DARK.edge.up, k);
	let dark = 0;
	if (s < b.on.edge) {
		dark = mix(edgeDark, lash, smooth(s / b.on.edge));
	} else {
		dark = lash * (1 - smooth((s - b.on.edge) / EYE_DARK.lash.out));
	}
	dark = 1 - (1 - dark) * (1 - b.on.crease.dark * ck);
	return { z, dark, face: into };
};
const gauss = (v: number) => Math.exp(-v * v);

// (A lid's point lit as his face is, so much - see gpu/heads3d.ts: its
// paint 1 and so much more.)
export const LID_FACE = 0.49;
export const eyeMesh = (
	e: RealEye,
	b: EyeSolid,
	lod: number,
	faceAt: (X: number, Y: number) => number,
	uvAt: (X: number, Y: number) => readonly [number, number],
	sink: number,
	back: number,
	ballBack: number,
): FaceMesh => {
	const L = EYE_LODS[Math.min(lod, EYE_LODS.length - 1)]!;
	const { W, P } = frameOf(e);
	const loop = loopOf(e, L.round);
	const K = loop.n;
	// (Outward from it at each of its points: square to it, and toward
	// further out the way out from the middle of his eye - so its rings
	// never cross.)
	const [mx, my] = P(0.5, (lidAt(e.up, 0.5) - lidAt(e.low, 0.5)) / 2);
	const nx: number[] = [];
	const ny: number[] = [];
	const rx: number[] = [];
	const ry: number[] = [];
	let area = 0;
	for (let k = 0; k < K; k++) {
		const a = (k + 1) % K;
		area += loop.xs[k]! * loop.ys[a]! - loop.xs[a]! * loop.ys[k]!;
	}
	const turn = area > 0 ? 1 : -1;
	for (let k = 0; k < K; k++) {
		const a = (k + K - 1) % K;
		const c = (k + 1) % K;
		const tx = loop.xs[c]! - loop.xs[a]!;
		const ty = loop.ys[c]! - loop.ys[a]!;
		const l = Math.hypot(tx, ty) || 1;
		// (Out of the loop: its inside to the left going round it, or right.)
		nx.push((ty / l) * turn);
		ny.push((-tx / l) * turn);
		const qx = loop.xs[k]! - mx;
		const qy = loop.ys[k]! - my;
		const ql = Math.hypot(qx, qy) || 1;
		rx.push(qx / ql);
		ry.push(qy / ql);
	}
	const pts: number[] = [];
	const idx: number[] = [];
	const push = (
		X: number,
		Y: number,
		z: number,
		dark: number,
		paint: number,
		kind = back,
	) => {
		const [u, v] = uvAt(X, Y);
		pts.push(
			X - HEAD_MID.x,
			Y - HEAD_MID.y,
			z,
			0,
			0,
			1,
			u,
			v,
			dark,
			paint,
			kind,
		);
	};
	// HIS LIDS: a ring each so far out from their edge.
	const rings: number[][] = [];
	for (let k = 0; k < K; k++) {
		const up = loop.upper[k]!;
		const o = outOf(b.on, W, up, loop.along[k]!);
		const ring: number[] = [];
		const last = L.rings.at(-1)!;
		const ss = [...L.rings, ...L.out.map((f) => last + (o.all - last) * f)];
		for (const s of ss) {
			const turnOut = smooth(s / (o.lid + o.into)) * 0.7;
			let dx = mix(nx[k]!, rx[k]!, turnOut);
			let dy = mix(ny[k]!, ry[k]!, turnOut);
			const dl = Math.hypot(dx, dy) || 1;
			dx /= dl;
			dy /= dl;
			const X = loop.xs[k]! + dx * s;
			const Y = loop.ys[k]! + dy * s;
			const at = lidAt3(b, W, X, Y, s, up, loop.along[k]!, faceAt(X, Y), sink);
			ring.push(pts.length / HEAD_POINT);
			push(X, Y, at.z, at.dark, 1 + LID_FACE * at.face);
		}
		rings.push(ring);
	}
	const J = rings[0]!.length;
	for (let k = 0; k < K; k++) {
		const a = rings[k]!;
		const c = rings[(k + 1) % K]!;
		for (let j = 0; j + 1 < J; j++) {
			idx.push(a[j]!, c[j]!, c[j + 1]!, a[j]!, c[j + 1]!, a[j + 1]!);
		}
	}
	// HIS EYEBALL through its opening: rings in from under its edge (so
	// much of the way out to it: past it, under his lids) to its middle.
	const ballRings: number[][] = [];
	const { ex, ey, ux, uy } = frameOf(e);
	const ball0 = pts.length / HEAD_POINT;
	// (Where it is: so far along his eye, so far over the line between its
	// corners - shaded under his lids, so much over so far from each, and
	// into its corners; pink into them.)
	const D = EYE_DARK.ball;
	const ballPush = (X: number, Y: number, under = 0) => {
		const dx = X - e.inner[0];
		const dy = Y - e.inner[1];
		const t = clamp01((dx * ex + dy * ey) / W);
		const v = dx * ux + dy * uy;
		const fromUp = (lidAt(e.up, t) - v) / (D.upOver * W);
		const fromLow = (v + lidAt(e.low, t)) / (D.lowOver * W);
		const shade =
			D.base +
			D.under * (1 - smooth(fromUp)) +
			D.over * (1 - smooth(fromLow)) +
			D.corners * (1 - smooth(Math.min(t, 1 - t) / D.cornersOver));
		const P = EYE_DARK.pink;
		const pink = Math.max(
			gauss(t / P.inner),
			P.outer * gauss((1 - t) / (P.inner * 0.6)),
		);
		push(
			X,
			Y,
			ballAt(b, X, Y, true) - under,
			Math.min(0.85, shade),
			2 + Math.min(0.9, pink),
			ballBack,
		);
	};
	for (let k = 0; k < K; k++) {
		const ring: number[] = [];
		for (const f of L.ball) {
			ring.push(pts.length / HEAD_POINT);
			// (Under his lids, past its opening: back, out of the way of them
			// however coarse.)
			ballPush(
				mx + (loop.xs[k]! - mx) * f,
				my + (loop.ys[k]! - my) * f,
				f > 1 ? b.on.lid * 1.5 : 0,
			);
		}
		ballRings.push(ring);
	}
	const mid = pts.length / HEAD_POINT;
	ballPush(mx, my);
	const B = L.ball.length;
	for (let k = 0; k < K; k++) {
		const a = ballRings[k]!;
		const c = ballRings[(k + 1) % K]!;
		for (let j = 0; j + 1 < B; j++) {
			idx.push(a[j]!, c[j]!, c[j + 1]!, a[j]!, c[j + 1]!, a[j + 1]!);
		}
		idx.push(a[B - 1]!, c[B - 1]!, mid);
	}
	const points = new Float32Array(pts);
	normalsOf(points, idx);
	// (Where a lid has come into his face, facing as his face does there: no
	// edge round it, whatever light falls on it.)
	for (let i = 0; i < ball0; i++) {
		const o = i * HEAD_POINT;
		const k = clamp01((points[o + 9]! - 1) / LID_FACE);
		if (k <= 0) {
			continue;
		}
		const X = points[o]! + HEAD_MID.x;
		const Y = points[o + 1]! + HEAD_MID.y;
		const fx = (faceAt(X + 2, Y) - faceAt(X - 2, Y)) / 4;
		const fy = (faceAt(X, Y + 2) - faceAt(X, Y - 2)) / 4;
		const f = Math.hypot(fx, fy, 1);
		const nx = mix(points[o + 3]!, -fx / f, k);
		const ny = mix(points[o + 4]!, -fy / f, k);
		const nz = mix(points[o + 5]!, 1 / f, k);
		const l = Math.hypot(nx, ny, nz) || 1;
		points[o + 3] = nx / l;
		points[o + 4] = ny / l;
		points[o + 5] = nz / l;
	}
	// (His eyeball's facing its own, round: no creases of its mesh in it.)
	for (let i = ball0; i < points.length / HEAD_POINT; i++) {
		const o = i * HEAD_POINT;
		const nx = points[o]! - b.c[0];
		const ny = points[o + 1]! - b.c[1];
		const nz = Math.max(0, points[o + 2]! - b.c[2]);
		const l = Math.hypot(nx, ny, nz) || 1;
		points[o + 3] = nx / l;
		points[o + 4] = ny / l;
		points[o + 5] = nz / l;
	}
	return { points, idx: new Uint16Array(idx) };
};

// (Each point facing as the faces round it do, out of his face - toward
// whoever looks at him; each face turned to face so.)
const normalsOf = (points: Float32Array, idx: number[]) => {
	const n = points.length / HEAD_POINT;
	const acc = new Float32Array(n * 3);
	for (let t = 0; t < idx.length; t += 3) {
		const a = idx[t]!;
		const b = idx[t + 1]!;
		const c = idx[t + 2]!;
		const P = (i: number, k: number) => points[i * HEAD_POINT + k]!;
		const ux = P(b, 0) - P(a, 0);
		const uy = P(b, 1) - P(a, 1);
		const uz = P(b, 2) - P(a, 2);
		const vx = P(c, 0) - P(a, 0);
		const vy = P(c, 1) - P(a, 1);
		const vz = P(c, 2) - P(a, 2);
		let cx = uy * vz - uz * vy;
		let cy = uz * vx - ux * vz;
		let cz = ux * vy - uy * vx;
		if (cz < 0) {
			cx = -cx;
			cy = -cy;
			cz = -cz;
			idx[t + 1] = c;
			idx[t + 2] = b;
		}
		for (const v of [a, b, c]) {
			acc[v * 3] += cx;
			acc[v * 3 + 1] += cy;
			acc[v * 3 + 2] += cz;
		}
	}
	for (let i = 0; i < n; i++) {
		const l = Math.hypot(acc[i * 3]!, acc[i * 3 + 1]!, acc[i * 3 + 2]!) || 1;
		points[i * HEAD_POINT + 3] = acc[i * 3]! / l;
		points[i * HEAD_POINT + 4] = acc[i * 3 + 1]! / l;
		points[i * HEAD_POINT + 5] = acc[i * 3 + 2]! / l;
	}
};

// HOW NEAR HIS FACE'S OWN SHAPE MAY COME round his eye (faces.js units, out
// of his face, at (X, Y) in its box): behind his eye - its opening, its
// lids - by b.on.behind (out in his lids, away from their edges, deeper:
// his head's mesh is flat across its cells, his lids curve), then less and
// less over b.on.margin round them, his face as it is past that. (So the coarser mesh of his head is never
// seen through them.) Only in its box (`x0` - `y1`); undefined: as it is.
export const eyeUnderOf = (e: RealEye, b: EyeSolid) => {
	const { W } = frameOf(e);
	const loop = loopOf(e, 40);
	const pad = outOf(b.on, W, 1, 0.5).all + b.on.margin;
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (let k = 0; k < loop.n; k++) {
		x0 = Math.min(x0, loop.xs[k]! - pad);
		x1 = Math.max(x1, loop.xs[k]! + pad);
		y0 = Math.min(y0, loop.ys[k]! - pad);
		y1 = Math.max(y1, loop.ys[k]! + pad);
	}
	const at = (X: number, Y: number, face: number): number | undefined => {
		if (X < x0 || X > x1 || Y < y0 || Y > y1) {
			return;
		}
		// (Nearest point of its opening, and whether inside it.)
		let best = Infinity;
		let bk = 0;
		let inside = false;
		for (let k = 0, j = loop.n - 1; k < loop.n; j = k++) {
			const xk = loop.xs[k]!;
			const yk = loop.ys[k]!;
			const xj = loop.xs[j]!;
			const yj = loop.ys[j]!;
			if (yk > Y !== yj > Y && X < ((xj - xk) * (Y - yk)) / (yj - yk) + xk) {
				inside = !inside;
			}
			// (To the segment from j to k.)
			const sx = xk - xj;
			const sy = yk - yj;
			const t = clamp01(
				((X - xj) * sx + (Y - yj) * sy) / (sx * sx + sy * sy || 1),
			);
			const d = Math.hypot(X - (xj + t * sx), Y - (yj + t * sy));
			if (d < best) {
				best = d;
				bk = t < 0.5 ? j : k;
			}
		}
		const D = b.on.deep;
		if (inside) {
			return (
				ballAt(b, X, Y, false) - mix(b.on.behind, D.by, smooth(best / D.in))
			);
		}
		const k = loop.upper[bk]!;
		const t = loop.along[bk]!;
		const o = outOf(b.on, W, k, t);
		if (best >= o.all + b.on.margin) {
			return;
		}
		if (best <= o.all) {
			const lid = lidAt3(b, W, X, Y, best, k, t, face, 0);
			const out = Math.min(D.out, o.all / 2);
			const deep =
				smooth(best / D.in) * (1 - smooth((best - o.all + out) / out));
			return Math.min(face, lid.z) - mix(b.on.behind, D.by, deep);
		}
		return face - b.on.behind * (1 - smooth((best - o.all) / b.on.margin));
	};
	return { x0, y0, x1, y1, at };
};

// HIS IRIS'S COLOR (0 - 255, as on his picture: as a photo shows it - see
// gpu/heads3d.ts): dark brown for nearly every man of dark skin, more often
// lighter for a man of lighter skin (and fairer hair) - blue, grey, green,
// hazel - picked for him from what faces.js has of his face (his own every
// time).
const IRISES = {
	darkBrown: [34, 22, 15],
	brown: [58, 37, 23],
	hazel: [84, 62, 35],
	green: [72, 82, 50],
	grey: [88, 100, 106],
	blue: [58, 88, 120],
} as const;
type Iris = keyof typeof IRISES;
const IRIS_ODDS: { upTo: number; odds: [Iris, number][] }[] = [
	{
		upTo: 0.42,
		odds: [
			["darkBrown", 0.88],
			["brown", 0.12],
		],
	},
	{
		upTo: 0.62,
		odds: [
			["darkBrown", 0.45],
			["brown", 0.4],
			["hazel", 0.15],
		],
	},
	{
		upTo: 2,
		odds: [
			["brown", 0.3],
			["darkBrown", 0.1],
			["hazel", 0.17],
			["green", 0.11],
			["grey", 0.1],
			["blue", 0.22],
		],
	},
];
export const irisOf = (
	skin: readonly number[],
	hair: readonly number[],
	seed: string,
): readonly [number, number, number] => {
	const luma = (c: readonly number[]) =>
		(0.3 * c[0]! + 0.59 * c[1]! + 0.11 * c[2]!) / 255;
	// (Fair hair: as if his skin were lighter.)
	const light = luma(skin) + Math.max(0, luma(hair) - 0.35) * 0.3;
	let h = 2166136261;
	for (let i = 0; i < seed.length; i++) {
		h ^= seed.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	let r = ((h >>> 0) % 10000) / 10000;
	const band = IRIS_ODDS.find((b) => light <= b.upTo) ?? IRIS_ODDS.at(-1)!;
	for (const [name, p] of band.odds) {
		r -= p;
		if (r < 0) {
			return IRISES[name];
		}
	}
	return IRISES[band.odds[0]![0]];
};

// HIS MOUTH SHUT, AT REST, AS FACES.JS DRAWS IT (its mouth by itself -
// which part of it each pixel is, see headGeo.ts MOUTH_PART): the line
// between his lips where his mouth would close - open, so far down from
// the top of its opening (his upper lip stays, his jaw comes up); drawn as
// a line, its middle - from corner to corner as wide as drawn, curved so
// much as drawn (a smile's corners up; a smirk's level, as a man's are at
// rest); as a line of its own (MOUTH_PART.line) - so his
// lips are made round it (see headGeo.ts paintMouth) - and how wide half
// of it is (faces.js units: as drawn, so much of the way to a man's - his
// mouth so much as wide as his pupils are apart, Farkas's 50 mm of 63 -
// past its corners as drawn), his lips so tall over it and under it (of
// its width: a man's 7 mm and 9 of 50), their color his skin's times so
// much, so much of it.
export const MOUTH_REST = {
	shut: 0.25,
	// (Shut, a smile still a smile: the line between his lips curved as the
	// middle of his mouth is, open, this far down it; so much of that curve
	// kept, no more than so much of his mouth's width.)
	smile: 0.55,
	curve: 1,
	most: 0.17,
	line: 2,
	man: 0.79,
	// (Smiling, further: a smile, shut, pulls his mouth wide and his lips
	// thinner: all of that where it curves so much of its width, `wide`.)
	toMan: [0.5, 0.8] as const,
	wide: 0.16,
	thin: 0.15,
	upper: 0.13,
	lower: 0.16,
	full: [0.55, 1.6] as const,
	lip: [0.86, 0.6, 0.6] as const,
	tint: 0.8,
	// (A smile drawn with its middle so far under its corners, of its width:
	// all of his own grin - see ShutMouth `at`.)
	grin: 0.12,
};
export type ShutMouth = {
	parts: Uint8Array;
	half: number;
	upper: number;
	lower: number;
	full: number;
	lip: readonly [number, number, number];
	tint: number;
	// The line between his lips (faces.js units, in its box): its middle,
	// how far down it goes across it (a tilt), and how far its middle sags
	// below the line between its corners (a smile's corners up: over 0) -
	// see faceRig.ts slit. And his smile as drawn: how far its middle sags
	// under its corners as drawn, of its width (none, or turned down: 0),
	// and drawn open on his teeth (see faceRig.ts `grin`).
	at: {
		x: number;
		y: number;
		tilt: number;
		bow: number;
		grin: number;
		teeth: boolean;
	};
};
// (How far across each line drawn in it goes, at each pixel of it.)
const linesAcross = (parts: Uint8Array, w: number, h: number) => {
	const out = new Uint16Array(w * h);
	const seen = new Uint8Array(w * h);
	for (let from = 0; from < w * h; from++) {
		if (seen[from] || parts[from] !== 4) {
			continue;
		}
		const line = [from];
		seen[from] = 1;
		let a = w;
		let b = 0;
		for (let i = 0; i < line.length; i++) {
			const x = line[i]! % w;
			const y = (line[i]! - x) / w;
			a = Math.min(a, x);
			b = Math.max(b, x);
			for (let yy = Math.max(0, y - 1); yy <= Math.min(h - 1, y + 1); yy++) {
				for (let xx = Math.max(0, x - 1); xx <= Math.min(w - 1, x + 1); xx++) {
					const k = yy * w + xx;
					if (!seen[k] && parts[k] === 4) {
						seen[k] = 1;
						line.push(k);
					}
				}
			}
		}
		for (const k of line) {
			out[k] = b - a + 1;
		}
	}
	return out;
};
export const closedMouthOf = (
	m: {
		w: number;
		h: number;
		scale: number;
		parts: Uint8Array;
		// (Where its first pixel is, faces.js units: the line's middle said
		// there - see ShutMouth `at`.)
		x0?: number;
		y0?: number;
	},
	// (How far apart his pupils are, faces.js units.)
	pupils?: number,
	// (His lips so many times as tall as most: his mouth drawn taller.)
	full = 1,
): ShutMouth | undefined => {
	const { w, h } = m;
	// (Teeth, inside: its opening; a line drawn: 4 - see MOUTH_PART.)
	const opening = (p: number) => p === 2 || p === 3;
	let open = false;
	for (let k = 0; k < w * h; k++) {
		if (opening(m.parts[k]!)) {
			open = true;
			break;
		}
	}
	const across = open ? undefined : linesAcross(m.parts, w, h);
	const at = new Float32Array(w).fill(Number.NaN);
	// (How much further down the line his mouth's own curve is there.)
	const under = new Float32Array(w);
	for (let x = 0; x < w; x++) {
		let top = -1;
		let bot = -1;
		const runs: number[] = [];
		const wide: number[] = [];
		for (let y = 0; y < h; y++) {
			const p = m.parts[y * w + x]!;
			if (open ? opening(p) : p === 4) {
				if (open) {
					if (top < 0) {
						top = y;
					}
					bot = y + 1;
				} else {
					let e = y;
					while (e + 1 < h && m.parts[(e + 1) * w + x] === 4) {
						e++;
					}
					runs.push((y + e + 1) / 2);
					wide.push(across![y * w + x]!);
					y = e;
				}
			}
		}
		if (open && top >= 0) {
			at[x] = top + MOUTH_REST.shut * (bot - top);
			under[x] = (MOUTH_REST.smile - MOUTH_REST.shut) * (bot - top);
		} else if (runs.length > 0) {
			// (Lines drawn round a shut mouth's lips: the middle one - or, one of
			// them too thin here to be seen, small as it is drawn, the one that
			// goes furthest across.)
			const mid = Math.floor(runs.length / 2);
			at[x] =
				runs[
					runs.length % 2 === 1
						? mid
						: wide[mid - 1]! > wide[mid]!
							? mid - 1
							: mid
				]!;
		}
	}
	let xa = -1;
	let xb = -1;
	for (let x = 0; x < w; x++) {
		if (!Number.isNaN(at[x]!)) {
			xa = xa < 0 ? x : xa;
			xb = x;
		}
	}
	if (xa < 0 || xb - xa < 4) {
		return;
	}
	// (Gaps filled, smoothed along.)
	let last = at[xa]!;
	for (let x = xa; x <= xb; x++) {
		if (Number.isNaN(at[x]!)) {
			at[x] = last;
		}
		last = at[x]!;
	}
	const was = at.slice();
	for (let x = xa + 1; x < xb; x++) {
		at[x] = (was[x - 1]! + 2 * was[x]! + was[x + 1]!) / 4;
	}
	// (Level, the one half of it as the other: a mouth drawn to one side is a
	// smirk, a look of his now and then - see faceLooks.ts -, not how his
	// mouth rests.)
	for (let x = xa, y = xb; x < y; x++, y--) {
		at[x] = at[y] = (at[x]! + at[y]!) / 2;
		under[x] = under[y] = (under[x]! + under[y]!) / 2;
	}
	const parts = new Uint8Array(w * h);
	const ya = at[xa]!;
	const yb = at[xb]!;
	const drawnHalf = (xb - xa + 1) / 2;
	const mid = (xa + xb + 1) / 2;
	const chordAt = (u: number) => ya + ((yb - ya) * (u - xa)) / (xb - xa);
	const xm = Math.max(xa, Math.min(xb, Math.round(mid - 0.5)));
	const sag = at[xm]! - chordAt(xm);
	const curve = sag + (under[xm] ?? 0);
	const smiling = clamp01(curve / (MOUTH_REST.wide * 2 * drawnHalf));
	const half = pupils
		? mix(
				drawnHalf,
				(MOUTH_REST.man * pupils * m.scale) / 2,
				mix(MOUTH_REST.toMan[0], MOUTH_REST.toMan[1], smiling),
			)
		: drawnHalf;
	const thick = Math.max(1, MOUTH_REST.line * m.scale);
	const x0 = Math.max(0, Math.floor(mid - half));
	const x1 = Math.min(w - 1, Math.ceil(mid + half) - 1);
	// (Its middle as laid: the drawn one's sag kept so much - see `curve`.)
	const most = MOUTH_REST.most * 2 * half;
	const bow = most * Math.tanh((MOUTH_REST.curve * curve) / most);
	const own = Math.abs(curve) > 0.5 ? bow / curve : 0;
	for (let x = x0; x <= x1; x++) {
		// (Where drawn, as drawn; past its corners, on the way it goes.)
		const u = mid + ((x + 0.5 - mid) * drawnHalf) / half - 0.5;
		const xi = Math.max(xa, Math.min(xb, Math.round(u)));
		const y = chordAt(u) + (at[xi]! + under[xi]! - chordAt(xi)) * own;
		const y0 = Math.max(0, Math.floor(y - thick / 2));
		const y1 = Math.min(h - 1, Math.ceil(y + thick / 2) - 1);
		for (let yy = y0; yy <= y1; yy++) {
			parts[yy * w + x] = 4;
		}
	}
	const H = half / m.scale;
	const fuller = Math.max(
		MOUTH_REST.full[0],
		Math.min(MOUTH_REST.full[1], full),
	);
	const tall = 2 * H * (1 - MOUTH_REST.thin * smiling) * fuller;
	return {
		parts,
		half: H,
		upper: MOUTH_REST.upper * tall,
		lower: MOUTH_REST.lower * tall,
		full: fuller,
		lip: MOUTH_REST.lip,
		tint: MOUTH_REST.tint,
		at: {
			x: (m.x0 ?? 0) + mid / m.scale,
			y: (m.y0 ?? 0) + (chordAt(mid - 0.5) + bow) / m.scale,
			tilt: (yb - ya) / (xb - xa),
			bow: bow / m.scale,
			grin: Math.max(0, Math.min(1, sag / (MOUTH_REST.grin * 2 * drawnHalf))),
			teeth: open,
		},
	};
};
