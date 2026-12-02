// HIS HEAD SCULPTED: a real man's head (MakeHuman's base mesh, CC0 - see
// tools/heads/sculpt.py, which bakes it), shaped to his face as faces.js
// draws it - his eyes where drawn and as wide, his brows, his nose, his
// mouth, his head's outline - each only as far as a man's can be (a long
// nose drawn a little longer than a man's, not as long as drawn); his skin,
// his brows and his beard on it as drawn, real eyeballs in it, his lips his
// own. In place of his drawing blown up into a head (see headGeo.ts field),
// where `HEAD_SCULPT` has it.
import {
	beardRound,
	HEAD_POINT,
	type HeadDeep,
	type HeadLayers,
	type HeadMesh,
	type HeadNose,
	type HeadTone,
	IRIS,
	NOSE_AVERAGE,
	PIC_BEARD,
	PIC_HAIR,
	PIC_SKIN,
	paintBeard,
	paintBrows,
	softened,
} from "./headGeo.ts";

// The heads with depth sculpted (off, his drawing blown up - see headGeo.ts
// field). Only with them on at all (gpu/look.ts `head3d`, off till the
// owner has seen these).
export const HEAD_SCULPT = { on: true };

// THE BAKED HEAD (see tools/heads/sculpt.py): its points (dm: across - his
// left +, up, forward); its meshes, fine to plain, each its triangles (the
// last `ears` of them his ears); how much each point is his lips (0 - 255),
// and which are his ears; where on it each landmark is; his eyeballs; and
// the targets he is still bent by (each so many of its points, moved so
// far).
type ProfKey =
	| "nasion"
	| "tip"
	| "sub"
	| "ul"
	| "stomion"
	| "ll"
	| "fold"
	| "pog"
	| "menton"
	| "crown";
type Opening = {
	inner: readonly [number, number];
	outer: readonly [number, number];
	top: number;
	bot: number;
	cx: number;
	cy: number;
};
export type SculptBase = {
	v: Float32Array;
	lods: { t: Uint16Array; ears: number }[];
	lip: Uint8Array;
	ear: Uint8Array;
	// How much each point is the edge of a lid (his lashes along it).
	lash: Uint8Array;
	prof: Record<ProfKey, number>;
	// (Each side: the drawing's left first - his right.)
	mouth: readonly [readonly number[], readonly number[]];
	alar: readonly [readonly number[], readonly number[]];
	// The opening of each eye, seen from in front.
	eyes: readonly Opening[];
	balls: readonly { c: readonly [number, number, number]; r: number }[];
	targets: Record<string, { i: Uint16Array; d: Float32Array }>;
};
type Meta = {
	nV: number;
	lods: { n: number; ears: number }[];
	prof: Record<ProfKey, number>;
	mouth: SculptBase["mouth"];
	alar: SculptBase["alar"];
	eyes: SculptBase["eyes"];
	balls: SculptBase["balls"];
	targets: Record<string, number>;
};

export const parseSculpt = (buf: ArrayBuffer): SculptBase => {
	const head = new Uint8Array(buf, 0, 8);
	if (String.fromCharCode(...head.subarray(0, 4)) !== "HSB1") {
		throw new Error("not a sculpted head");
	}
	const n = new DataView(buf).getUint32(4, true);
	const meta = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 8, n)),
	) as Meta;
	let o = 8 + n;
	// (Each block on a 4-byte boundary.)
	const take = (bytes: number) => {
		const b = buf.slice(o, o + bytes);
		o += bytes + ((4 - (bytes % 4)) % 4);
		if (b.byteLength !== bytes) {
			throw new Error("sculpted head cut short");
		}
		return b;
	};
	const v = new Float32Array(take(meta.nV * 12));
	const lods = meta.lods.map((l) => ({
		t: new Uint16Array(take(l.n * 6)),
		ears: l.ears,
	}));
	const lip = new Uint8Array(take(meta.nV));
	const ear = new Uint8Array(take(meta.nV));
	const lash = new Uint8Array(take(meta.nV));
	const targets: SculptBase["targets"] = {};
	for (const [k, m] of Object.entries(meta.targets)) {
		const i = new Uint16Array(take(m * 2));
		targets[k] = { i, d: new Float32Array(take(m * 12)) };
	}
	return {
		v,
		lods,
		lip,
		ear,
		lash,
		prof: meta.prof,
		mouth: meta.mouth,
		alar: meta.alar,
		eyes: meta.eyes,
		balls: meta.balls,
		targets,
	};
};

// The file (bump `v` when it is made again: the browser keeps the old one
// otherwise) - fetched once, when first wanted (in the heads' worker, or on
// the page).
export const SCULPT_FILE = { url: "/img/heads/sculpt.bin", v: 2 };
let loading: Promise<SculptBase | undefined> | undefined;
export const loadSculpt = (): Promise<SculptBase | undefined> => {
	if (!loading) {
		const mine = (async () => {
			try {
				const r = await fetch(`${SCULPT_FILE.url}?v=${SCULPT_FILE.v}`);
				return r.ok ? parseSculpt(await r.arrayBuffer()) : undefined;
			} catch {
				return undefined;
			}
		})();
		loading = mine;
		// (Not had: asked for again, next time.)
		void mine.then((got) => {
			if (!got && loading === mine) {
				loading = undefined;
			}
		});
	}
	return loading;
};

// WHERE HIS FEATURES ARE DRAWN (faces.js units, down the drawing): his
// head's crown and chin, its outline each row; each eye's corners, top,
// bottom; his brows; his mouth's corners and middle; his nose.
export type DrawnMarks = {
	top: number;
	chin: number;
	outline: { Y: number; left: number; right: number }[];
	eyes: {
		inner: [number, number];
		outer: [number, number];
		top: number;
		bot: number;
		cx: number;
		cy: number;
	}[];
	brows: [number, number][];
	mouth?: { left: [number, number]; right: [number, number]; cy: number };
	nose: HeadNose;
};

export const drawnMarks = (
	L: HeadLayers,
	nose: HeadNose,
): DrawnMarks | undefined => {
	const k = 1 / L.scale;
	const X = (px: number) => L.x0 + (px + 0.5) * k;
	const Y = (py: number) => L.y0 + (py + 0.5) * k;
	const { w, h } = L;
	const mid = Math.round((200 - L.x0) / k - 0.5);
	let top = -1;
	let chin = -1;
	const outline: DrawnMarks["outline"] = [];
	for (let y = 0; y < h; y++) {
		let l = -1;
		let r = -1;
		for (let x = 0; x < w; x++) {
			if (L.head[y * w + x]! >= 128) {
				if (l < 0) {
					l = x;
				}
				r = x;
			}
		}
		if (l >= 0) {
			if (top < 0) {
				top = y;
			}
			outline.push({ Y: Y(y), left: X(l), right: X(r) });
		}
		if (L.head[y * w + mid]! >= 128) {
			chin = y;
		}
	}
	if (top < 0 || chin < 0) {
		return undefined;
	}
	// (Each side of him: the drawing's left first.)
	const sides = (mask: Uint8Array | undefined, thr: number) => {
		const out = [0, 1].map(() => ({ xs: [] as number[], ys: [] as number[] }));
		if (!mask) {
			return out;
		}
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++) {
				if (mask[y * w + x]! >= thr) {
					const s = out[x < mid ? 0 : 1]!;
					s.xs.push(x);
					s.ys.push(y);
				}
			}
		}
		return out;
	};
	const mean = (a: number[]) => a.reduce((s, v) => s + v, 0) / a.length;
	const at = (xs: number[], ys: number[], x: number) =>
		mean(ys.filter((_, i) => xs[i] === x));
	const eyes: DrawnMarks["eyes"] = [];
	for (const [s, { xs, ys }] of sides(L.eyes, 77).entries()) {
		if (!xs.length) {
			return undefined;
		}
		const x0 = Math.min(...xs);
		const x1 = Math.max(...xs);
		const a: [number, number] = [X(x0), Y(at(xs, ys, x0))];
		const b: [number, number] = [X(x1), Y(at(xs, ys, x1))];
		eyes.push({
			inner: s === 0 ? b : a,
			outer: s === 0 ? a : b,
			top: Y(Math.min(...ys)),
			bot: Y(Math.max(...ys)),
			cx: X(mean(xs)),
			cy: Y(mean(ys)),
		});
	}
	const brows: [number, number][] = [];
	for (const { xs, ys } of sides(L.brows, 77)) {
		if (xs.length) {
			brows.push([X(mean(xs)), Y(mean(ys))]);
		}
	}
	let mouth: DrawnMarks["mouth"];
	if (L.mouth) {
		const xs: number[] = [];
		const ys: number[] = [];
		for (let y = 0; y < h; y++) {
			for (let x = 0; x < w; x++) {
				if (L.mouth[y * w + x]! > 0) {
					xs.push(x);
					ys.push(y);
				}
			}
		}
		if (xs.length) {
			const x0 = Math.min(...xs);
			const x1 = Math.max(...xs);
			mouth = {
				left: [X(x0), Y(at(xs, ys, x0))],
				right: [X(x1), Y(at(xs, ys, x1))],
				cy: Y(mean(ys)),
			};
		}
	}
	return { top: Y(top), chin: Y(chin), outline, eyes, brows, mouth, nose };
};

// A thin-plate spline from points to points (2D), held to its points so
// tightly (`reg`).
export const thinPlate = (
	src: readonly (readonly [number, number])[],
	dst: readonly (readonly [number, number])[],
	reg = 1e-3,
) => {
	const n = src.length;
	const N = n + 3;
	const K = (r2: number) => (r2 > 0 ? 0.5 * r2 * Math.log(r2) : 0);
	const A = new Float64Array(N * N);
	const bx = new Float64Array(N);
	const by = new Float64Array(N);
	for (let i = 0; i < n; i++) {
		for (let j = 0; j < n; j++) {
			const dx = src[i]![0] - src[j]![0];
			const dy = src[i]![1] - src[j]![1];
			A[i * N + j] = K(dx * dx + dy * dy) + (i === j ? reg : 0);
		}
		const p = [1, src[i]![0], src[i]![1]];
		for (let k = 0; k < 3; k++) {
			A[i * N + n + k] = p[k]!;
			A[(n + k) * N + i] = p[k]!;
		}
		bx[i] = dst[i]![0];
		by[i] = dst[i]![1];
	}
	const [wx, wy] = solve2(A, bx, by, N);
	return (x: number, y: number): [number, number] => {
		let ox = wx[n]! + wx[n + 1]! * x + wx[n + 2]! * y;
		let oy = wy[n]! + wy[n + 1]! * x + wy[n + 2]! * y;
		for (let i = 0; i < n; i++) {
			const dx = x - src[i]![0];
			const dy = y - src[i]![1];
			const k = K(dx * dx + dy * dy);
			ox += wx[i]! * k;
			oy += wy[i]! * k;
		}
		return [ox, oy];
	};
};
// (Gaussian elimination, partial pivoting: two right-hand sides at once.)
const solve2 = (
	A: Float64Array,
	b1: Float64Array,
	b2: Float64Array,
	N: number,
): [Float64Array, Float64Array] => {
	for (let c = 0; c < N; c++) {
		let p = c;
		for (let r = c + 1; r < N; r++) {
			if (Math.abs(A[r * N + c]!) > Math.abs(A[p * N + c]!)) {
				p = r;
			}
		}
		if (p !== c) {
			for (let k = 0; k < N; k++) {
				const t = A[c * N + k]!;
				A[c * N + k] = A[p * N + k]!;
				A[p * N + k] = t;
			}
			[b1[c], b1[p]] = [b1[p]!, b1[c]!];
			[b2[c], b2[p]] = [b2[p]!, b2[c]!];
		}
		const d = A[c * N + c]! || 1e-12;
		for (let r = c + 1; r < N; r++) {
			const f = A[r * N + c]! / d;
			if (f === 0) {
				continue;
			}
			for (let k = c; k < N; k++) {
				A[r * N + k]! -= f * A[c * N + k]!;
			}
			b1[r]! -= f * b1[c]!;
			b2[r]! -= f * b2[c]!;
		}
	}
	const x1 = new Float64Array(N);
	const x2 = new Float64Array(N);
	for (let r = N - 1; r >= 0; r--) {
		let s1 = b1[r]!;
		let s2 = b2[r]!;
		for (let k = r + 1; k < N; k++) {
			s1 -= A[r * N + k]! * x1[k]!;
			s2 -= A[r * N + k]! * x2[k]!;
		}
		x1[r] = s1 / (A[r * N + r]! || 1e-12);
		x2[r] = s2 / (A[r * N + r]! || 1e-12);
	}
	return [x1, x2];
};

// HOW FAR EACH OF HIS FEATURES GOES TO ITS DRAWING (see sculptFit): his
// eyes' corners all the way, how open they are so much (as a power of how
// much more open drawn than a man's are); his brows so much; his mouth's
// width so much wider, so much narrower (a narrow mouth's lips crowded into
// a pout); his nose as long as a man's and so much of how much longer
// or shorter than faces.js's average one his drawn one is (its foot 392
// down the drawing), standing out of his face so much further (dm) as his
// nose is bigger than most (see HeadNose `big`, `out`); the shape of his
// nose as faces.js's has it (see `shape`); his head's outline so much, from
// none so far down from his crown to all of that by his eyes.
export const SCULPT = {
	eyeOpen: 0.65,
	brows: 0.5,
	mouthWide: 0.5,
	mouthNarrow: 0.25,
	nose: { k: 0.35, avgFoot: 392, wings: 0.5, wingsAt: 0.85, out: 0.12 },
	// HIS NOSE'S SHAPE (see HeadNose, faces.ts NOSES), a man's bent by it:
	// each of its targets (the base's, MakeHuman's) all the way for a nose
	// so far from an average one, at the most so much of the way - a hump
	// down it, its tip turned up or down, how round its tip, how flared its
	// wings, how wide its bridge.
	shape: [
		{
			of: "hump",
			stem: "nose-hump",
			up: "incr",
			down: "decr",
			full: 0.45,
			most: 0.9,
		},
		{
			of: "up",
			stem: "nose-point",
			up: "up",
			down: "down",
			full: 0.3,
			most: 0.8,
		},
		{
			of: "tip",
			stem: "nose-point-width",
			up: "incr",
			down: "decr",
			full: 4,
			most: 0.7,
		},
		{
			of: "flare",
			stem: "nose-flaring",
			up: "incr",
			down: "decr",
			full: 0.45,
			most: 0.7,
		},
		{
			of: "bridge",
			stem: "nose-width1",
			up: "incr",
			down: "decr",
			full: 4,
			most: 0.6,
		},
		{
			of: "bridge",
			stem: "nose-width2",
			up: "incr",
			down: "decr",
			full: 4,
			most: 0.6,
		},
	] as const,
	// His mouth's corners up as they are drawn up from its middle (a smile),
	// or down - all the way for so much (faces.js units), at the most so
	// much of the way (down, less: a mouth drawn closed sags at its corners,
	// a man's at rest hardly).
	smile: { full: 10, most: 0.7, down: 0.3 },
	outline: { most: 0.8, from: 0.33, rows: 17 },
	browOver: 0.13,
	// (Well away from his face - round him and down his neck - he is the
	// man's head only scaled: so far out, and down his neck so far.)
	ring: { r: 1.7, n: 24 },
	neck: [0.15, 0.25, 0.3] as const,
	reg: 1e-3,
	// His eyeball as much bigger as his eye is drawn wider than a man's -
	// so much bigger at the most (filling its corners).
	ballMost: 1.35,
	// His neck from under his chin (so far under it) down into his body's
	// (see sculpt.ts: so big round, its middle so far behind his ear canal,
	// faces.js units) - not a man's neck round it, wider.
	neckIn: { under: 12, r: 80, z: -28 },
};

// HOW BIG HIS HEAD IS ON HIM: so much of his drawing's head - a man's head
// on his body, not the drawing's big one (see gpu/heads3d.ts headPose) -
// smaller toward the foot of his neck, which stays as big round as his
// body's neck, where it is.
export const HEAD_SIZE = 0.72;

// His head shaped to his drawing: its points in his meshes' frame (faces.js
// units: across, down, forward of his ear canal), his eyeballs (the middle
// of each, how big round).
export const sculptFit = (base: SculptBase, d: DrawnMarks, earSize = 1) => {
	const v = new Float32Array(base.v);
	const bend = (name: string, w: number) => {
		const t = base.targets[name];
		if (!t || w === 0) {
			return;
		}
		for (let k = 0; k < t.i.length; k++) {
			for (let c = 0; c < 3; c++) {
				v[t.i[k]! * 3 + c]! += w * t.d[k * 3 + c]!;
			}
		}
	};
	// (His ears as big as drawn: faces.js's ear size, a man's ear scaled.)
	const e = Math.min(1, Math.abs(earSize - 1) * 2);
	for (const s of ["r", "l"]) {
		bend(`${s}-ear-scale-${earSize >= 1 ? "incr" : "decr"}`, e);
	}
	// (His nose standing out as far as a man's, as much further as it is
	// bigger.)
	const n = d.nose;
	const N = SCULPT.nose;
	const big = Math.sqrt(Math.max(0, n.big * n.out)) - 1;
	const deep = base.targets[`nose-scale-depth-${big >= 0 ? "incr" : "decr"}`];
	if (deep) {
		let tipZ = 0;
		for (let k = 0; k < deep.i.length; k++) {
			tipZ = Math.max(tipZ, Math.abs(deep.d[k * 3 + 2]!));
		}
		if (tipZ > 0) {
			bend(
				`nose-scale-depth-${big >= 0 ? "incr" : "decr"}`,
				Math.min(1, (Math.abs(big) * N.out) / tipZ),
			);
		}
	}
	// (Each way from an average nose - see NOSE_AVERAGE - a target either
	// way.)
	const either = (
		stem: string,
		up: string,
		down: string,
		w: number,
		most: number,
	) => {
		const k = Math.min(most, Math.abs(w));
		bend(`${stem}-${w >= 0 ? up : down}`, k);
	};
	for (const b of SCULPT.shape) {
		either(
			b.stem,
			b.up,
			b.down,
			(n[b.of] - NOSE_AVERAGE[b.of]) / b.full,
			b.most,
		);
	}
	if (d.mouth) {
		const smile = d.mouth.cy - (d.mouth.left[1] + d.mouth.right[1]) / 2;
		either(
			"mouth-angles",
			"up",
			"down",
			smile / SCULPT.smile.full,
			smile >= 0 ? SCULPT.smile.most : SCULPT.smile.down,
		);
	}
	const P = (i: number): [number, number, number] => [
		v[i * 3]!,
		v[i * 3 + 1]!,
		v[i * 3 + 2]!,
	];
	const avg = (ids: readonly number[]): [number, number] => {
		let x = 0;
		let y = 0;
		for (const i of ids) {
			x += v[i * 3]!;
			y += v[i * 3 + 1]!;
		}
		return [x / ids.length, y / ids.length];
	};
	// The drawing's frame, up the drawing: (X - 200, 300 - Y).
	const D = (X: number, Y: number): [number, number] => [X - 200, 300 - Y];
	// 1. Scale and shift: his eyes and chin where drawn.
	const eyeMh = (base.eyes[0]!.cy + base.eyes[1]!.cy) / 2;
	const eyeD = (d.eyes[0]!.cy + d.eyes[1]!.cy) / 2;
	const menton = P(base.prof.menton);
	const s = (d.chin - eyeD) / (eyeMh - menton[1]);
	const ty =
		(D(200, d.chin)[1] - menton[1] * s + D(200, eyeD)[1] - eyeMh * s) / 2;
	const sim = (x: number, y: number): [number, number] => [x * s, y * s + ty];
	const src: [number, number][] = [];
	const dst: [number, number][] = [];
	const pair = (
		a: readonly [number, number],
		b: readonly [number, number],
		k = 1,
	) => {
		const g = sim(a[0], a[1]);
		src.push([a[0], a[1]]);
		dst.push([g[0] + k * (b[0] - g[0]), g[1] + k * (b[1] - g[1])]);
	};
	// (Where on his drawing each of these is: so that what is drawn on him
	// - his brows, his beard - goes where its feature went.)
	const marks: { at: [number, number]; drawn: readonly [number, number] }[] =
		[];
	const mark = (a: readonly [number, number], X: number, Y: number) => {
		marks.push({ at: [a[0], a[1]], drawn: [X, Y] });
	};
	pair([0, menton[1]], D(200, d.chin));
	mark([0, menton[1]], 200, d.chin);
	// 2. Each feature, as far as a man's can be.
	const wider: number[] = [];
	for (let i = 0; i < 2; i++) {
		const o = base.eyes[i]!;
		const de = d.eyes[i]!;
		pair(o.inner, D(...de.inner));
		pair(o.outer, D(...de.outer));
		mark(o.inner, ...de.inner);
		mark(o.outer, ...de.outer);
		wider.push(
			Math.abs(de.outer[0] - de.inner[0]) /
				Math.max(1e-6, Math.abs(o.outer[0] - o.inner[0]) * s),
		);
		const mh = (o.top - o.bot) * s;
		const open = mh * ((de.bot - de.top) / mh) ** SCULPT.eyeOpen;
		const cy = (de.top + de.bot) / 2;
		const cx = (de.inner[0] + de.outer[0]) / 2;
		pair([o.cx, o.top], D(cx, cy - open / 2));
		pair([o.cx, o.bot], D(cx, cy + open / 2));
		mark([o.cx, o.top], cx, de.top);
		mark([o.cx, o.bot], cx, de.bot);
		const brow = d.brows.reduce<[number, number] | undefined>(
			(b, c) => (!b || Math.abs(c[0] - cx) < Math.abs(b[0] - cx) ? c : b),
			undefined,
		);
		if (brow) {
			pair([o.cx, o.top + SCULPT.browOver], D(...brow), SCULPT.brows);
			mark([o.cx, o.top + SCULPT.browOver], ...brow);
		}
	}
	const eyeUp = D(200, eyeD)[1];
	const chinUp = D(200, d.chin)[1];
	const sub = P(base.prof.sub);
	const ratioMh = (sim(0, eyeMh)[1] - sim(0, sub[1])[1]) / (eyeUp - chinUp);
	const drawn = (n.foot - eyeD) / (d.chin - eyeD);
	const avgDrawn = (N.avgFoot - eyeD) / (d.chin - eyeD);
	const subUp = eyeUp - (ratioMh + N.k * (drawn - avgDrawn)) * (eyeUp - chinUp);
	const shift = subUp - sim(0, sub[1])[1];
	for (const i of [base.prof.tip, base.prof.sub]) {
		const p = P(i);
		const g = sim(p[0], p[1]);
		src.push([p[0], p[1]]);
		dst.push([g[0], g[1] + shift]);
	}
	for (const [j, sg] of [
		[0, -1],
		[1, 1],
	] as const) {
		const a = avg(base.alar[j]!);
		const g = sim(a[0], a[1]);
		const wx = (sg * n.wide * N.wingsAt) / 2;
		src.push(a);
		dst.push([g[0] + N.wings * (wx - g[0]), g[1] + shift]);
	}
	// His mouth as far down from his nose to his chin as a man's (faces.js
	// puts every mouth in the same place, however long his nose: as drawn,
	// a short nose's upper lip would be half as long again as a man's);
	// its corners as wide as drawn, so much (up or down as drawn by the
	// mouth's angles, above).
	const st = P(base.prof.stomion);
	const stMh = sim(0, st[1])[1];
	const subMh = sim(0, sub[1])[1];
	const stUp = subUp - ((subMh - stMh) / (subMh - chinUp)) * (subUp - chinUp);
	mark([sub[0], sub[1]], 200, n.foot);
	if (d.mouth) {
		src.push([0, st[1]]);
		dst.push([0, stUp]);
		mark([0, st[1]], 200, d.mouth.cy);
		for (const [j, c] of [
			[0, d.mouth.left],
			[1, d.mouth.right],
		] as const) {
			const a = avg(base.mouth[j]!);
			const g = sim(a[0], a[1]);
			src.push(a);
			mark(a, ...c);
			dst.push([
				g[0] +
					(Math.abs(D(...c)[0]) >= Math.abs(g[0])
						? SCULPT.mouthWide
						: SCULPT.mouthNarrow) *
						(D(...c)[0] - g[0]),
				stUp + (g[1] - stMh),
			]);
		}
	}
	// 3. His head's outline, from his temples down - the front of him, not
	// his neck behind his jaw.
	const nV = v.length / 3;
	const mouthY = 300 - stUp;
	const yd = [d.top, eyeD, mouthY, d.chin];
	const ym = [P(base.prof.crown)[1], eyeMh, P(base.prof.stomion)[1], menton[1]];
	const interp = (Y: number) => {
		for (let i = 0; i < 3; i++) {
			if (Y <= yd[i + 1]! || i === 2) {
				const t = (Y - yd[i]!) / (yd[i + 1]! - yd[i]!);
				return ym[i]! + t * (ym[i + 1]! - ym[i]!);
			}
		}
		return ym[3]!;
	};
	const O = SCULPT.outline;
	const from = d.top + O.from * (d.chin - d.top);
	const band = (y: number, front: boolean) => {
		let lo = Infinity;
		let hi = -Infinity;
		for (let i = 0; i < nV; i++) {
			if (
				base.ear[i] ||
				Math.abs(v[i * 3 + 1]! - y) > 0.02 ||
				(front && v[i * 3 + 2]! <= 0.75)
			) {
				continue;
			}
			lo = Math.min(lo, v[i * 3]!);
			hi = Math.max(hi, v[i * 3]!);
		}
		return lo <= hi ? [lo, hi] : undefined;
	};
	for (let r = 0; r < O.rows; r++) {
		const Y =
			from + (r / (O.rows - 1)) * (d.top + 0.95 * (d.chin - d.top) - from);
		const y = interp(Y);
		const b = band(y, Y > mouthY - 25);
		const row = d.outline.reduce((a, c) =>
			Math.abs(c.Y - Y) < Math.abs(a.Y - Y) ? c : a,
		);
		if (!b) {
			continue;
		}
		const k = O.most * Math.min(1, Math.max(0, (Y - from) / (eyeD - from)));
		pair([b[0]!, y], D(row.left, Y), k);
		pair([b[1]!, y], D(row.right, Y), k);
		mark([b[0]!, y], row.left, Y);
		mark([b[1]!, y], row.right, Y);
	}
	// 4. His neck a man's, and all round him well away from his face.
	for (const dy of SCULPT.neck) {
		const y = menton[1] - dy;
		const b = band(y, false);
		if (b) {
			pair([b[0]!, y], [0, 0], 0);
			pair([b[1]!, y], [0, 0], 0);
		}
	}
	const cy0 = (P(base.prof.crown)[1] + menton[1]) / 2;
	for (let i = 0; i < SCULPT.ring.n; i++) {
		const a = (i / SCULPT.ring.n) * 2 * Math.PI;
		const p: [number, number] = [
			SCULPT.ring.r * Math.cos(a),
			cy0 + SCULPT.ring.r * Math.sin(a),
		];
		pair(p, [0, 0], 0);
	}
	const off = thinPlate(
		src,
		dst.map((q, i) => {
			const g = sim(src[i]![0], src[i]![1]);
			return [q[0] - g[0], q[1] - g[1]];
		}),
		SCULPT.reg,
	);
	// (Forward of his ear canal: his ears' middle, front to back.)
	let ez = 0;
	let en = 0;
	for (let i = 0; i < nV; i++) {
		if (base.ear[i]) {
			ez += v[i * 3 + 2]!;
			en++;
		}
	}
	const z0 = ez / Math.max(1, en);
	const warp = (
		x: number,
		y: number,
		z: number,
		out: Float32Array,
		o: number,
	) => {
		const g = sim(x, y);
		const w = off(x, y);
		out[o] = g[0] + w[0];
		out[o + 1] = -(g[1] + w[1]);
		out[o + 2] = (z - z0) * s;
	};
	const points = new Float32Array(nV * 3);
	for (let i = 0; i < nV; i++) {
		warp(v[i * 3]!, v[i * 3 + 1]!, v[i * 3 + 2]!, points, i * 3);
	}
	// (His neck into his body's, its foot as big round as that.)
	const Ni = SCULPT.neckIn;
	const chinY = d.chin - 300 + Ni.under;
	let foot = -Infinity;
	for (let i = 0; i < nV; i++) {
		foot = Math.max(foot, points[i * 3 + 1]!);
	}
	let fx = 0;
	let fz = 0;
	let fr = 0;
	let fn = 0;
	for (let i = 0; i < nV; i++) {
		if (points[i * 3 + 1]! > foot - 4) {
			fx += points[i * 3]!;
			fz += points[i * 3 + 2]!;
			fn++;
		}
	}
	fx /= Math.max(1, fn);
	fz /= Math.max(1, fn);
	for (let i = 0; i < nV; i++) {
		if (points[i * 3 + 1]! > foot - 4) {
			fr += Math.hypot(points[i * 3]! - fx, points[i * 3 + 2]! - fz);
		}
	}
	fr /= Math.max(1, fn);
	if (foot > chinY && fr > 0) {
		for (let i = 0; i < nV; i++) {
			const y = points[i * 3 + 1]!;
			if (y <= chinY) {
				continue;
			}
			const u = Math.min(1, (y - chinY) / (foot - chinY));
			const t = u * u * (3 - 2 * u);
			const x = points[i * 3]!;
			const z = points[i * 3 + 2]!;
			const k = Ni.r / HEAD_SIZE / fr;
			points[i * 3] = x + t * ((x - fx) * k - x);
			points[i * 3 + 2] = z + t * (Ni.z + (z - fz) * k - z);
		}
	}
	// His eyeballs, each where the middle of it goes - as much bigger as his
	// eye is drawn wider, its front where it was.
	const balls = base.balls.map((b, i) => {
		const c = new Float32Array(3);
		warp(b.c[0], b.c[1], b.c[2], c, 0);
		const r = b.r * s;
		const k = Math.min(SCULPT.ballMost, Math.max(1, wider[i] ?? 1));
		return { x: c[0]!, y: c[1]!, z: c[2]! - (k - 1) * r, r: r * k, k };
	});
	// (Each, where it went - faces.js units, down the drawing.)
	const moved = marks.map(({ at, drawn }) => {
		const g = sim(at[0], at[1]);
		const w = off(at[0], at[1]);
		return {
			at: [g[0] + w[0] + 200, 300 - (g[1] + w[1])] as [number, number],
			drawn,
		};
	});
	return { points, balls, scale: s, marks: moved, foot };
};

// HIS PICTURE (see heads3d.ts FRAG): his face's front as drawn - his skin,
// his brows, his beard, his lips (where his head's are, tinted), his hair
// where he is not bald - nothing else of the drawing (no lines, no drawn
// eyes or mouth); beside it, at half the size, his sides seen from the side
// (see pictureOf); and a swatch of his eyeball, its iris and pupil in the
// middle. Lips: his skin times so much, so much of it. His eyes looking so
// far up from straight ahead (degrees: a man's lid over the top of his
// iris, his lower lid at its foot - not his eyes' whites under them,
// looking down). His sideburns so wide, ahead of his ears (faces.js units);
// his beard's edge on the side of his face soft over so much; its hairs so
// much of it, each so much more or less; its edge under his jaw from below
// his ear (so far down from his mouth's corners to his chin) to his throat
// (so far below his chin, of his eyes to his chin; so far forward from his
// ear to his mouth's corners). His eyeball's swatch so many
// pixels across, its iris so much of it across (more than a man's 12 mm on
// an eyeball 24 mm round, his eyes being drawn big: his lids over its top
// and its foot, as a man's are, not a stare), his pupil so much; his iris's
// streaks round it, so many, so much lighter or darker; its white (not
// white as paper: an eye's, in his head's shade) darker so much to its edge
// from so far out, and so much under his upper lid. His lashes along his lids'
// edges, so much darker. His hair's edge soft over so much (pixels); down
// the back of his head, the middle of it, so far down from his eyes to his
// chin (hanging long, so far), by his temple no lower than so far, soft
// over so much of it.
const LOOK = {
	lip: [0.9, 0.68, 0.66] as const,
	lipTint: 0.6,
	swatch: 48,
	gaze: 7,
	sideburn: 8,
	beardEdge: 6,
	beardHairs: { solid: 0.94, vary: 0.12 },
	jaw: { angle: 0.3, throat: 0.08, at: 0.5 },
	iris: 0.68,
	pupil: 0.24,
	streaks: { n: 48, vary: 0.35 },
	white: [196, 188, 178] as const,
	whiteEdge: { from: 0.55, dark: 0.3 },
	lidShade: 0.5,
	lash: 0.6,
	hairSoft: 1,
	nape: { short: 0.7, long: 1.3, temple: 0.35, soft: 0.1 },
};
// (Where a layer of his drawing is, as headGeo.ts has it: so much of it.)
const SOLID = 128;
// (A number 0 - 1 for two whole numbers, the same every time.)
const hash = (a: number, b: number) => {
	let h = Math.imul(a | 0, 374761393) ^ Math.imul(b | 0, 668265263);
	h = Math.imul(h ^ (h >>> 13), 1274126177);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};
type Pic = HeadDeep["pic"] & {
	backAt: number;
	// (His sides, seen from the side: how far forward its left edge, so
	// many pixels a step forward.)
	side: { z0: number; k: number };
	eye: { u: number; v: number; r: number };
};
const pictureOf = (
	L: HeadLayers,
	tone: HeadTone,
	pts: Float32Array,
	nor: Float32Array,
	base: SculptBase,
	// (His eyes' and his chin's height - faces.js Y.)
	eyeY: number,
	chin: number,
): Pic => {
	const fw = L.w;
	const fh = L.h;
	const bw = Math.ceil(fw / 2);
	const bh = Math.ceil(fh / 2);
	const backAt = fw + 2;
	const E = LOOK.swatch;
	const eyeAt = backAt + bw + 2;
	const pw = eyeAt + E + 2;
	const ph = Math.max(fh, 2 * bh, E + 8);
	const data = new Uint8ClampedArray(pw * ph * 4);
	const skin = tone.skin;
	for (let o = 0; o < data.length; o += 4) {
		data[o] = skin[0];
		data[o + 1] = skin[1];
		data[o + 2] = skin[2];
		data[o + 3] = PIC_SKIN;
	}
	// His lips and his lids' edges: where his head's are, seen from in
	// front (each point so much of either, 0 - 255, between them as the
	// triangles between them have it).
	const t = base.lods[0]!.t;
	const sx = (i: number) => (pts[i * 3]! + 200 - L.x0) * L.scale - 0.5;
	const sy = (i: number) => (pts[i * 3 + 1]! + 300 - L.y0) * L.scale - 0.5;
	const onFront = (of: Uint8Array) => {
		const out = new Float32Array(fw * fh);
		for (let k = 0; k < t.length; k += 3) {
			const a = t[k]!;
			const b = t[k + 1]!;
			const c = t[k + 2]!;
			const la = of[a]!;
			const lb = of[b]!;
			const lc = of[c]!;
			if (
				la + lb + lc === 0 ||
				nor[a * 3 + 2]! + nor[b * 3 + 2]! + nor[c * 3 + 2]! < 0.6
			) {
				continue;
			}
			const ax = sx(a);
			const ay = sy(a);
			const bx = sx(b);
			const by = sy(b);
			const cx = sx(c);
			const cy = sy(c);
			const det = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy);
			if (Math.abs(det) < 1e-9) {
				continue;
			}
			const x0 = Math.max(0, Math.floor(Math.min(ax, bx, cx)));
			const x1 = Math.min(fw - 1, Math.ceil(Math.max(ax, bx, cx)));
			const y0 = Math.max(0, Math.floor(Math.min(ay, by, cy)));
			const y1 = Math.min(fh - 1, Math.ceil(Math.max(ay, by, cy)));
			for (let y = y0; y <= y1; y++) {
				for (let x = x0; x <= x1; x++) {
					const wa = ((by - cy) * (x - cx) + (cx - bx) * (y - cy)) / det;
					const wb = ((cy - ay) * (x - cx) + (ax - cx) * (y - cy)) / det;
					const wc = 1 - wa - wb;
					if (wa < -0.02 || wb < -0.02 || wc < -0.02) {
						continue;
					}
					const k2 = y * fw + x;
					out[k2] = Math.max(out[k2]!, (wa * la + wb * lb + wc * lc) / 255);
				}
			}
		}
		return out;
	};
	const lip = onFront(base.lip);
	const lash = onFront(base.lash);
	for (let y = 0; y < fh; y++) {
		for (let x = 0; x < fw; x++) {
			const k = y * fw + x;
			const o = (y * pw + x) * 4;
			const l = lip[k]! * LOOK.lipTint;
			// (His lashes: darker along his lids' edges.)
			const ls = 1 - lash[k]! * LOOK.lash;
			data[o] = skin[0] * (1 - l + l * LOOK.lip[0]) * ls;
			data[o + 1] = skin[1] * (1 - l + l * LOOK.lip[1]) * ls;
			data[o + 2] = skin[2] * (1 - l + l * LOOK.lip[2]) * ls;
		}
	}
	// His brows: hair, as on the old heads (see headGeo.ts paintBrows) -
	// thinner at their inner ends and their tails, lying as a brow's do.
	paintBrows(
		{ ...L, browColor: L.browColor ?? tone.hair },
		data,
		pw,
		new Float32Array(fw * fh),
	);
	// How much of each row of him, at his edge, a layer covers (the most of
	// it either side): how far down the sides of his face his beard comes,
	// and his hair.
	const atEdge = (of: (i: number) => number) => {
		const e = new Float32Array(fh);
		for (let y = 0; y < fh; y++) {
			let l = -1;
			let r = -1;
			for (let x = 0; x < fw; x++) {
				if (L.head[y * fw + x]! >= SOLID) {
					if (l < 0) {
						l = x;
					}
					r = x;
				}
			}
			if (l < 0) {
				continue;
			}
			for (let k = 0; k < 3; k++) {
				e[y] = Math.max(
					e[y]!,
					of(y * fw + Math.min(r, l + k)),
					of(y * fw + Math.max(l, r - k)),
				);
			}
		}
		return e;
	};
	// His beard: as drawn on his face, out to the edge of his head (see
	// headGeo.ts beardRound, paintBeard); its color, all of it together.
	let beardEdge: Float32Array | undefined;
	let bc: readonly number[] = tone.hair;
	if (L.facialHair && L.beard) {
		const own = {
			...L,
			facialHair: L.facialHair.slice(),
			beard: L.beard.slice(),
		};
		beardRound(own);
		paintBeard(own, data, pw, new Float32Array(fw * fh));
		const fhm = own.facialHair;
		let cr = 0;
		let cg = 0;
		let cb = 0;
		let cn = 0;
		for (let i = 0; i < fw * fh; i++) {
			if (fhm[i]! >= 250) {
				cr += own.beard[i * 4]!;
				cg += own.beard[i * 4 + 1]!;
				cb += own.beard[i * 4 + 2]!;
				cn++;
			}
		}
		if (cn > 0) {
			bc = [cr / cn, cg / cn, cb / cn];
			beardEdge = atEdge((i) => fhm[i]! / 255);
		}
	}
	// His hair (not bald - under a cap, or a haircut not made in 3D) where
	// drawn, in front (soft at its edge - on the sides of his head, seen from
	// in front, it is long across): one color, all of it together, no lines.
	let hairEdge: Float32Array | undefined;
	let hc: readonly number[] = tone.hair;
	let hairFront = 0;
	if (!tone.bald) {
		const isHair = (i: number) =>
			L.hair[i]! >= SOLID ||
			(L.hairBg[i]! >= SOLID && L.head[i]! < SOLID && L.ear[i]! < SOLID);
		let hr = 0;
		let hg = 0;
		let hb = 0;
		let hn = 0;
		const on = new Float32Array(fw * fh);
		for (let i = 0; i < fw * fh; i++) {
			if (isHair(i) && L.pic[i * 4 + 3]! >= 250) {
				hr += L.pic[i * 4]!;
				hg += L.pic[i * 4 + 1]!;
				hb += L.pic[i * 4 + 2]!;
				hn++;
				// (Not over his ears, though drawn so: they stand out of it.)
				on[i] = L.ear[i]! >= SOLID ? 0 : 1;
			}
		}
		if (hn > 0) {
			hc = [hr / hn, hg / hn, hb / hn];
		}
		const onSoft = softened(on, fw, fh, LOOK.hairSoft);
		for (let i = 0; i < fw * fh; i++) {
			const k = Math.min(1, onSoft[i]!);
			if (k > 0.02) {
				const o = (Math.floor(i / fw) * pw + (i % fw)) * 4;
				for (let c = 0; c < 3; c++) {
					data[o + c] = data[o + c]! + (hc[c]! - data[o + c]!) * k;
				}
				if (k >= 0.5) {
					data[o + 3] = PIC_HAIR;
				}
			}
		}
		hairEdge = atEdge((i) => (isHair(i) ? 1 : 0));
		// (His hairline over his forehead: the lowest of his hair down the
		// middle of him, above his eyes.)
		const mx = Math.round((200 - L.x0) * L.scale - 0.5);
		for (let y = 0; y < fh; y++) {
			const Y = L.y0 + (y + 0.5) / L.scale;
			if (Y < eyeY && isHair(y * fw + Math.min(fw - 1, Math.max(0, mx)))) {
				hairFront = Y;
			}
		}
	}
	// WHERE ON HIM: how far forward the front of his ears, his mouth's
	// corners, his brow, the back of his head and the front of it; how high
	// his mouth's corners.
	let zEar = -Infinity;
	let zLo = Infinity;
	let zHi = -Infinity;
	for (let i = 0; i < base.ear.length; i++) {
		const z = pts[i * 3 + 2]!;
		if (base.ear[i]) {
			zEar = Math.max(zEar, z);
		} else {
			zLo = Math.min(zLo, z);
			zHi = Math.max(zHi, z);
		}
	}
	let zEarBack = Infinity;
	for (let i = 0; i < base.ear.length; i++) {
		if (base.ear[i]) {
			zEarBack = Math.min(zEarBack, pts[i * 3 + 2]!);
		}
	}
	const corners = [...base.mouth[0], ...base.mouth[1]];
	let zMouth = 0;
	let mouthY = 0;
	for (const i of corners) {
		zMouth += pts[i * 3 + 2]! / corners.length;
		mouthY += (pts[i * 3 + 1]! + 300) / corners.length;
	}
	const zBrow = pts[base.prof.nasion * 3 + 2]!;
	// HIS SIDES, SEEN FROM THE SIDE (see meshOf: each point of his head there
	// by how far forward it is and how far down - as wide as his picture
	// across at half the size, or as fits): his skin; his beard, from as far
	// down the side of his face as drawn (a sideburn just ahead of his ear),
	// below the edge of his cheek (from his sideburn's top down to his
	// mouth's corners), its hairs; his hair, not bald, above his hairline
	// (from his forehead's back to his temple, as drawn, over his ear and
	// down behind it to his nape).
	const N = LOOK.nape;
	const kz = Math.min(L.scale / 2, (bw - 1) / Math.max(1, zHi - zLo));
	const edgeAt = (e: Float32Array, y: number) =>
		(e[Math.min(fh - 1, 2 * y)]! + e[Math.min(fh - 1, 2 * y + 1)]!) / 2;
	// (The highest row of him it covers at his edge, or the lowest.)
	const rowOf = (e: Float32Array, highest: boolean) => {
		let got: number | undefined;
		for (let y = 0; y < fh; y++) {
			if (e[y]! >= 0.5 && (got === undefined || !highest)) {
				got = L.y0 + (y + 0.5) / L.scale;
			}
		}
		return got;
	};
	const ramp = (a: number, b: number, v: number) => {
		const t = Math.min(1, Math.max(0, (v - a) / (b - a)));
		return t * t * (3 - 2 * t);
	};
	const beardTop = beardEdge ? rowOf(beardEdge, true) : undefined;
	// (Not past halfway down his ear.)
	const temple =
		hairEdge &&
		Math.min(
			rowOf(hairEdge, false) ?? hairFront,
			eyeY + N.temple * (chin - eyeY),
		);
	const nape = eyeY + (tone.long ? N.long : N.short) * (chin - eyeY);
	const soft = N.soft * (chin - eyeY);
	const hairAbove = (z: number) => {
		const side = Math.max(hairFront, temple ?? hairFront);
		if (z >= zEar) {
			return side + (hairFront - side) * ramp(zEar, zBrow, z);
		}
		return (
			side + (Math.max(nape, side) - side) * ramp(zEarBack, zEarBack - 30, z)
		);
	};
	const J = LOOK.jaw;
	const jawY = mouthY + J.angle * (chin - mouthY);
	const throatY = chin + J.throat * (chin - eyeY);
	const zThroat = zEar + J.at * (zMouth - zEar);
	for (let y = 0; y < bh; y++) {
		const Y = L.y0 + ((y + 0.5) * 2) / L.scale;
		const eb = beardEdge ? edgeAt(beardEdge, y) : 0;
		for (let x = 0; x < bw; x++) {
			const z = zLo + (x + 0.5) / kz;
			const o = ((bh + y) * pw + backAt + x) * 4;
			let r = skin[0];
			let g = skin[1];
			let b = skin[2];
			let a = PIC_SKIN;
			if (eb > 0.01 && beardTop !== undefined) {
				const line =
					beardTop +
					(mouthY - beardTop) * ramp(zEar + LOOK.sideburn, zMouth, z);
				// (Under his jaw from below his ear, down to his throat.)
				const under = jawY + (throatY - jawY) * ramp(zEar, zThroat, z);
				const k =
					eb *
					ramp(zEar - 8, zEar - 2, z) *
					Math.min(1, Math.max(0, 0.5 + (Y - line) / LOOK.beardEdge)) *
					Math.min(1, Math.max(0, 0.5 + (under - Y) / LOOK.beardEdge)) *
					(LOOK.beardHairs.solid +
						LOOK.beardHairs.vary * (hash(x, y >> 1) - 0.5) * 2);
				if (k > 0.01) {
					r += (bc[0]! - r) * k;
					g += (bc[1]! - g) * k;
					b += (bc[2]! - b) * k;
					a = Math.round(
						PIC_SKIN - (PIC_SKIN - PIC_BEARD) * Math.min(1, k * 2),
					);
				}
			}
			if (hairEdge) {
				const h = Math.min(1, Math.max(0, (hairAbove(z) - Y) / soft + 0.5));
				if (h > 0.01) {
					r += (hc[0]! - r) * h;
					g += (hc[1]! - g) * h;
					b += (hc[2]! - b) * h;
					if (h >= 0.5) {
						a = PIC_HAIR;
					}
				}
			}
			data[o] = r;
			data[o + 1] = g;
			data[o + 2] = b;
			data[o + 3] = a;
		}
	}
	// His eyeball: its white, his iris (its rim darker - see IRIS), his pupil.
	const r0 = E / 2;
	const ex = eyeAt + r0;
	const ey = 4 + r0;
	const mix = (
		a: readonly number[],
		b: readonly number[],
		k: number,
	): number[] => [0, 1, 2].map((i) => a[i]! + (b[i]! - a[i]!) * k);
	const step = (edge: number, x: number) =>
		Math.min(1, Math.max(0, (x - edge) * r0 + 0.5));
	for (let y = 4; y < 4 + E; y++) {
		for (let x = eyeAt; x < eyeAt + E; x++) {
			const rho = Math.hypot(x + 0.5 - ex, y + 0.5 - ey) / r0;
			const sh = Math.min(
				1,
				Math.max(0, (rho - LOOK.whiteEdge.from) / (1 - LOOK.whiteEdge.from)),
			);
			// (Under his upper lid: its top.)
			const up = Math.min(1, Math.max(0, (ey - (y + 0.5)) / r0 - 0.2) / 0.6);
			const white = LOOK.white.map(
				(c) => c * (1 - LOOK.whiteEdge.dark * sh) * (1 - LOOK.lidShade * up),
			);
			const ir = rho / LOOK.iris;
			const a = Math.atan2(y + 0.5 - ey, x + 0.5 - ex);
			const streak =
				1 +
				LOOK.streaks.vary *
					(hash(
						Math.floor(((a + Math.PI) / (2 * Math.PI)) * LOOK.streaks.n),
						3,
					) -
						0.5) *
					2;
			const iris = mix(
				IRIS.c,
				IRIS.ring,
				Math.min(1, Math.max(0, (ir - IRIS.rimFrom) / (1 - IRIS.rimFrom))),
			).map((c) => c * streak);
			let c = mix(iris, white, step(LOOK.iris, rho));
			c = mix(IRIS.pupilC, c, step(LOOK.pupil, rho));
			const o = (y * pw + x) * 4;
			data[o] = c[0]!;
			data[o + 1] = c[1]!;
			data[o + 2] = c[2]!;
			data[o + 3] = PIC_SKIN;
		}
	}
	return {
		w: pw,
		h: ph,
		data,
		backAt,
		side: { z0: zLo, k: kz },
		eye: { u: ex / pw, v: ey / ph, r: r0 / pw },
	};
};

// HIS EYEBALL, round: so many rings from the front of it back (to so far
// round - past its side, into his head), so many points round each ring,
// each of his meshes.
const BALL = { rings: [10, 6, 4], round: [20, 12, 8], back: 1.95 };
const ballMesh = (lod: number) => {
	const R = BALL.rings[lod] ?? 4;
	const S = BALL.round[lod] ?? 8;
	const dirs: number[] = [0, 0, 1];
	for (let j = 1; j <= R; j++) {
		const th = (j / R) * BALL.back;
		for (let i = 0; i < S; i++) {
			const ph = (i / S) * 2 * Math.PI;
			dirs.push(
				Math.sin(th) * Math.cos(ph),
				Math.sin(th) * Math.sin(ph),
				Math.cos(th),
			);
		}
	}
	const idx: number[] = [];
	for (let i = 0; i < S; i++) {
		idx.push(0, 1 + i, 1 + ((i + 1) % S));
	}
	for (let j = 1; j < R; j++) {
		for (let i = 0; i < S; i++) {
			const a = 1 + (j - 1) * S + i;
			const b = 1 + (j - 1) * S + ((i + 1) % S);
			const c = a + S;
			const d = b + S;
			idx.push(a, c, b, b, c, d);
		}
	}
	return { dirs, idx };
};

const meshOf = (
	base: SculptBase,
	lod: number,
	pts: Float32Array,
	nor: Float32Array,
	balls: readonly { x: number; y: number; z: number; r: number; k: number }[],
	L: HeadLayers,
	pic: Pic,
): HeadMesh => {
	const { t, ears } = base.lods[lod]!;
	const nHead = t.length - ears * 3;
	const fx = (X: number) =>
		Math.min(L.x0 + L.w / L.scale, Math.max(L.x0, X)) - L.x0;
	const fy = (Y: number) =>
		Math.min(L.y0 + L.h / L.scale, Math.max(L.y0, Y)) - L.y0;
	const part = (from: number, to: number, back: number | undefined) => {
		const at = new Map<number, number>();
		const idx: number[] = [];
		const out: number[] = [];
		for (let k = from; k < to; k++) {
			const i = t[k]!;
			let j = at.get(i);
			if (j === undefined) {
				j = at.size;
				at.set(i, j);
				const x = pts[i * 3]!;
				const y = pts[i * 3 + 1]!;
				const z = pts[i * 3 + 2]!;
				const X = fx(x + 200);
				const Y = fy(y + 300);
				out.push(
					x,
					y,
					z,
					nor[i * 3]!,
					nor[i * 3 + 1]!,
					nor[i * 3 + 2]!,
					// (His ears his skin, off its swatch, top right: nothing drawn
					// beside them - hair, a beard - on them.)
					back === -1 ? 1 - 0.5 / pic.w : (X * L.scale) / pic.w,
					back === -1 ? 0.5 / pic.h : (Y * L.scale) / pic.h,
					// (His sides seen from the side - see pictureOf.)
					(pic.backAt + (z - pic.side.z0) * pic.side.k) / pic.w,
					(Y * L.scale) / 2 / pic.h,
					back ?? 0,
				);
			}
			idx.push(j);
		}
		return { out, idx };
	};
	const head = part(0, nHead, undefined);
	const ear = part(nHead, t.length, -1);
	// (His eyeballs with his ears, after them: off their own swatch.)
	const { dirs, idx } = ballMesh(lod);
	const up = (LOOK.gaze * Math.PI) / 180;
	const gaze = [Math.cos(up), Math.sin(up)] as const;
	for (const b of balls) {
		const first = ear.out.length / HEAD_POINT;
		for (let k = 0; k < dirs.length; k += 3) {
			const dx = dirs[k]!;
			const dy = dirs[k + 1]!;
			const dz = dirs[k + 2]!;
			// (Where on his eyeball, as he looks a little up from straight
			// ahead.)
			const gy = dy * gaze[0] - dz * gaze[1];
			// (His iris a man's size, however big his eyeball: so much less of
			// it - its white out to the swatch's edge, no further.)
			const f = Math.min(b.k, 0.98 / Math.max(1e-6, Math.hypot(dx, gy)));
			ear.out.push(
				b.x + dx * b.r,
				b.y + dy * b.r,
				b.z + dz * b.r,
				dx,
				dy,
				dz,
				pic.eye.u + dx * f * pic.eye.r,
				pic.eye.v + (gy * f * pic.eye.r * pic.w) / pic.h,
				pic.eye.u,
				pic.eye.v,
				-2,
			);
		}
		for (const i of idx) {
			ear.idx.push(first + i);
		}
	}
	return {
		cell: [8, 14, 24][lod] ?? 24,
		points: new Float32Array(head.out),
		idx: new Uint16Array(head.idx),
		ears: { points: new Float32Array(ear.out), idx: new Uint16Array(ear.idx) },
	};
};

// HIS HEAD SCULPTED (see above): his meshes, his picture - none, if his
// drawing has no eyes to shape it by.
const FLAT = { w: 1, h: 1, data: new Uint8Array([128, 128, 0]) };
// HIS DRAWING ONTO HIS SCULPTED HEAD (see sculptFit `marks`): each pixel
// of it from where on his drawing that spot of him was drawn - his
// features where they went, smooth between them, as drawn far round him -
// so that his brows are on his brow, his beard round his mouth.
const drawnOnto = (
	L: HeadLayers,
	marks: readonly {
		at: readonly [number, number];
		drawn: readonly [number, number];
	}[],
): HeadLayers => {
	const { w, h, x0, y0, scale } = L;
	const x1 = x0 + w / scale;
	const y1 = y0 + h / scale;
	const at: [number, number][] = marks.map((m) => [m.at[0], m.at[1]]);
	const by: [number, number][] = marks.map((m) => [
		m.drawn[0] - m.at[0],
		m.drawn[1] - m.at[1],
	]);
	for (const X of [x0, (x0 + x1) / 2, x1]) {
		for (const Y of [y0, (y0 + y1) / 2, y1]) {
			if (X !== (x0 + x1) / 2 || Y !== (y0 + y1) / 2) {
				at.push([X, Y]);
				by.push([0, 0]);
			}
		}
	}
	const f = thinPlate(at, by, SCULPT.reg);
	const from = new Int32Array(w * h);
	for (let y = 0; y < h; y++) {
		const Y = y0 + (y + 0.5) / scale;
		for (let x = 0; x < w; x++) {
			const X = x0 + (x + 0.5) / scale;
			const [dx, dy] = f(X, Y);
			const sx = Math.round((X + dx - x0) * scale - 0.5);
			const sy = Math.round((Y + dy - y0) * scale - 0.5);
			from[y * w + x] =
				sx < 0 || sy < 0 || sx >= w || sy >= h ? -1 : sy * w + sx;
		}
	}
	const moved = <A extends Uint8Array | Uint8ClampedArray>(
		a: A,
		make: (n: number) => A,
	): A => {
		const n = a.length / (w * h);
		const out = make(a.length);
		for (let i = 0; i < w * h; i++) {
			const j = from[i]!;
			if (j >= 0) {
				for (let c = 0; c < n; c++) {
					out[i * n + c] = a[j * n + c]!;
				}
			}
		}
		return out;
	};
	const u8 = (a: Uint8Array) => moved(a, (n) => new Uint8Array(n));
	const u8c = (a: Uint8ClampedArray) =>
		moved(a, (n) => new Uint8ClampedArray(n));
	return {
		...L,
		pic: u8c(L.pic),
		head: u8(L.head),
		ear: u8(L.ear),
		hair: u8(L.hair),
		hairBg: u8(L.hairBg),
		band: u8(L.band),
		brows: L.brows && u8(L.brows),
		facialHair: L.facialHair && u8(L.facialHair),
		beard: L.beard && u8c(L.beard),
	};
};

export const sculptDeep = (
	base: SculptBase,
	L: HeadLayers,
	tone: HeadTone,
): HeadDeep | undefined => {
	const d = drawnMarks(L, tone.nose ?? NOSE_AVERAGE);
	if (!d || d.eyes.length < 2) {
		return undefined;
	}
	const fit = sculptFit(base, d, tone.earSize ?? 1);
	const pts = fit.points;
	const nV = pts.length / 3;
	// Which way each point faces, as the faces round it do (his frame is the
	// mirror of the base's - down, not up - so their turn the other way).
	const nor = new Float32Array(nV * 3);
	const t = base.lods[0]!.t;
	for (let k = 0; k < t.length; k += 3) {
		const a = t[k]! * 3;
		const b = t[k + 1]! * 3;
		const c = t[k + 2]! * 3;
		const ux = pts[b]! - pts[a]!;
		const uy = pts[b + 1]! - pts[a + 1]!;
		const uz = pts[b + 2]! - pts[a + 2]!;
		const vx = pts[c]! - pts[a]!;
		const vy = pts[c + 1]! - pts[a + 1]!;
		const vz = pts[c + 2]! - pts[a + 2]!;
		const nx = -(uy * vz - uz * vy);
		const ny = -(uz * vx - ux * vz);
		const nz = -(ux * vy - uy * vx);
		for (const p of [a, b, c]) {
			nor[p]! += nx;
			nor[p + 1]! += ny;
			nor[p + 2]! += nz;
		}
	}
	for (let i = 0; i < nV; i++) {
		const l = Math.hypot(nor[i * 3]!, nor[i * 3 + 1]!, nor[i * 3 + 2]!);
		if (l > 0) {
			nor[i * 3]! /= l;
			nor[i * 3 + 1]! /= l;
			nor[i * 3 + 2]! /= l;
		} else {
			nor[i * 3 + 2] = 1;
		}
	}
	const pic = pictureOf(
		drawnOnto(L, fit.marks),
		tone,
		pts,
		nor,
		base,
		(d.eyes[0]!.cy + d.eyes[1]!.cy) / 2,
		d.chin,
	);
	const meshes = base.lods.map((_, k) =>
		meshOf(base, k, pts, nor, fit.balls, L, pic),
	);
	let reach = 0;
	for (const p of [meshes[0]!.points, meshes[0]!.ears.points]) {
		for (let i = 0; i < p.length; i += HEAD_POINT) {
			reach = Math.max(reach, Math.hypot(p[i]!, p[i + 1]!, p[i + 2]!));
		}
	}
	return {
		pic: { w: pic.w, h: pic.h, data: pic.data },
		bump: { ...FLAT, data: FLAT.data.slice() },
		meshes,
		reach,
		sculpted: true,
		size: { k: HEAD_SIZE, y: fit.foot, z: SCULPT.neckIn.z },
	};
};
