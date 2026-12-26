import {
	ART_H,
	ART_JERSEY,
	ART_PANELS,
	ART_SWATCHES,
	ART_W,
	artColor,
	type KitArt,
	type KitMark,
	laidNear,
	madeInOf,
	templateSeen,
} from "../views/LiveGame/court3d/kitArt.ts";

// A TEAM'S JERSEY PICTURE ON A PLAYER'S PORTRAIT: the picture a league
// uploaded for its 3D uniforms (see kitArt.ts), worn by the faces.js jersey -
// its cut, its place on him - in place of the plain jersey
// faces.js would draw in the team's colors.
//
// The picture is laid flat for a body (front panel: his chest, as you face
// him), and the portrait's jersey is a cartoon's, its straps set wider apart
// and its neck cut deeper, so the picture is fitted to it row by row: each
// row on the portrait, from his armhole to his middle, is that row of the
// picture from its armhole to its middle - the same jersey with more of the
// neck cut away. Down him, the top of his strap is the top of the picture's
// and the bottom of the portrait is just above the lettering, so what is
// printed by the neck (the maker's mark, a patch) shows whole, beside his
// neck by his armhole, where it is on him.
// The trim is drawn the way the 3D game draws it (sculptGl.ts torsoAt):
// along the jersey's own edges, in the bands the picture's trim swatch has
// from the edge in, none of the picture under it.

// The box on the face (400 x 600 units) the fitted picture covers: the
// jersey and a little round it. Drawn this many pixels a unit.
export const PORTRAIT_BOX = { x: 70, y: 504, w: 260, h: 100 } as const;
const RES = 3;

// How wide the trim is on the portrait, in face units, at a picture's usual
// width (KitFit.trimWidth 1): as wide against the strap it runs along as on
// a player (sculpt.ts TRIM, 4.5 of the picture's pixels; the strap on the
// portrait, cut as big as faces.js's own jersey, is half as wide again as
// between its lines), and as deep as faces.js's own trim. It starts at the jersey's edge: there is no black
// outline round a picture's jersey, the pictures have none.
const TRIM_UNITS = 16;

// --- The portrait's jersey, as faces.js draws it (common/uniform.ts) ---

type Pt = readonly [number, number];
const bezier = (p0: Pt, p1: Pt, p2: Pt, p3: Pt, n = 256): Pt[] => {
	const out: Pt[] = [];
	for (let i = 0; i <= n; i++) {
		const t = i / n;
		const u = 1 - t;
		const a = u * u * u;
		const b = 3 * u * u * t;
		const c = 3 * u * t * t;
		const d = t * t * t;
		out.push([
			a * p0[0] + b * p1[0] + c * p2[0] + d * p3[0],
			a * p0[1] + b * p1[1] + c * p2[1] + d * p3[1],
		]);
	}
	return out;
};

// x along a curve that only goes down, at y (its ends beyond it).
const xAt = (pts: Pt[], y: number): number => {
	const first = pts[0]!;
	const last = pts.at(-1)!;
	if (y <= first[1]) {
		return first[0];
	}
	if (y >= last[1]) {
		return last[0];
	}
	let lo = 0;
	let hi = pts.length - 1;
	while (hi - lo > 1) {
		const mid = (lo + hi) >> 1;
		if (pts[mid]![1] <= y) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	const a = pts[lo]!;
	const b = pts[hi]!;
	return b[1] === a[1]
		? a[0]
		: a[0] + ((y - a[1]) / (b[1] - a[1])) * (b[0] - a[0]);
};

// The jersey's lines (common/uniform.ts): his right armhole (on the left as
// you face him) from the top of his strap down, M90 520c0 60-10 90-10 90
// (JERSEY_ARMS), the top of his strap, and his neck, M110 510s10 80 90 80
// (JERSEY_NECK), to his middle.
const ARM_LINE = bezier([90, 520], [90, 580], [80, 610], [80, 610]);
const STRAP_LINE: readonly [Pt, Pt] = [
	[90, 520],
	[110, 510],
];
const NECK_LINE = bezier([110, 510], [110, 510], [120, 590], [200, 590]);

// But faces.js's own jersey (DEFAULT_JERSEY, jersey3) is bigger on him than
// its lines: its trim is drawn along them 16 wide in black, half of it out
// past them - over his shoulders, up his neck - and the rest of its edge
// has a black outline 6 wide. The jersey he wears on a portrait is all of
// that, so a picture's jersey is cut that big too: its armholes and its
// neck this far out from the lines, the tops of its straps this far up.
const EDGE_OUT = 8;
const OUTLINE_OUT = 3;

// A curve moved `d` to its left as it goes (with y down: out from his
// armhole going down it; -d, up off his neck going to his middle).
const offsetOf = (pts: Pt[], d: number): Pt[] =>
	pts.map((p, i) => {
		const a = pts[Math.max(0, i - 1)]!;
		const b = pts[Math.min(pts.length - 1, i + 1)]!;
		const tx = b[0] - a[0];
		const ty = b[1] - a[1];
		const l = Math.hypot(tx, ty);
		return [p[0] - (ty / l) * d, p[1] + (tx / l) * d];
	});
// Where two lines (a point and a direction each) cross.
const crossing = (p: Pt, u: Pt, q: Pt, v: Pt): Pt => {
	const t =
		((q[0] - p[0]) * v[1] - (q[1] - p[1]) * v[0]) / (u[0] * v[1] - u[1] * v[0]);
	return [p[0] + t * u[0], p[1] + t * u[1]];
};

// His armhole's edge, from the top of his strap down, and his neck's, from
// the top of his strap to his middle.
const ARM = offsetOf(ARM_LINE, EDGE_OUT);
const NECK = offsetOf(NECK_LINE, -EDGE_OUT);
// The top of his strap: the outline's, out from the line (mitred where it
// turns down his armhole and down his neck), between the ends of the trim's
// black down his armhole (cut off square, at the line's top) and down his
// neck.
const STRAP_DIR: Pt = [
	STRAP_LINE[1][0] - STRAP_LINE[0][0],
	STRAP_LINE[1][1] - STRAP_LINE[0][1],
];
const STRAP_TOP = offsetOf([...STRAP_LINE], -OUTLINE_OUT);
const NECK_OUTLINE = offsetOf(NECK_LINE, -OUTLINE_OUT);
const STRAP_ARM = crossing(
	STRAP_TOP[0]!,
	STRAP_DIR,
	[ARM_LINE[0]![0] - OUTLINE_OUT, ARM_LINE[0]![1]],
	[0, 1],
);
const STRAP_NECK = crossing(STRAP_TOP[0]!, STRAP_DIR, NECK_OUTLINE[0]!, [
	NECK_LINE[1]![0] - NECK_LINE[0]![0],
	NECK_LINE[1]![1] - NECK_LINE[0]![1],
]);
// The top of his strap, from his armhole's edge to his neck's.
const STRAP_CORNERS: Pt[] = [
	[ARM_LINE[0]![0] - OUTLINE_OUT, ARM_LINE[0]![1]],
	STRAP_ARM,
	STRAP_NECK,
	NECK_OUTLINE[0]!,
];

// The portrait from the top of his strap to its bottom (faces.js draws 600
// high), and the picture's row that bottom is: the last before any front
// lettering begins (row 43 at the highest, on the pictures there are).
const FACE_TOP = STRAP_TOP[1]![1];
const FACE_BOTTOM = 600;
const PICTURE_BOTTOM = 42.5;
const MIDDLE = 200;

// The jersey's edge on his right at y: his armhole, or above it the top of
// his strap.
const faceArm = (y: number) => {
	const corner = STRAP_ARM[1];
	if (y < corner) {
		return STRAP_ARM[0] + ((y - corner) / STRAP_DIR[1]) * STRAP_DIR[0];
	}
	return y < ARM[0]![1] ? STRAP_ARM[0] : xAt(ARM, y);
};

// The jersey's edge as SVG: the whole of it, his armholes' (run on up past
// the top of his strap, so the trim along them has no corner missing) and
// his neck's (the same up past the top of his strap) - a point every few
// units, plenty for curves this gentle.
const svgNum = (v: number) => String(Math.round(v * 100) / 100);
const EVERY = 16;
const every = (pts: Pt[], n = EVERY): Pt[] =>
	pts.filter((_, i) => i % n === 0 || i === pts.length - 1);
const mirror = (pts: Pt[]): Pt[] =>
	pts.map(([x, y]) => [2 * MIDDLE - x, y] as Pt).reverse();
const svgLine = (pts: Pt[], close = false) =>
	`M${pts.map(([x, y]) => `${svgNum(x)} ${svgNum(y)}`).join("L")}${close ? "z" : ""}`;
const RUN_ON = 20;
const runOn = (pts: Pt[]): Pt => {
	// (Along its first line drawn: its first points are too close together
	// to tell which way it goes.)
	const a = pts[0];
	const b = pts[EVERY];
	const l = Math.hypot(b![0] - a![0], b![1] - a![1]);
	return [
		a![0] - ((b![0] - a![0]) / l) * RUN_ON,
		a![1] - ((b![1] - a![1]) / l) * RUN_ON,
	];
};
// (His right half: up his armhole, across the top of his strap and down his
// neck to his middle.)
const halfSvg = [...every(ARM).reverse(), ...STRAP_CORNERS, ...every(NECK)];
export const PORTRAIT_JERSEY = svgLine(
	[...halfSvg, ...mirror(halfSvg).slice(1)],
	true,
);
const armSvg = [runOn(ARM), ...every(ARM)];
const PORTRAIT_ARMS = `${svgLine(armSvg)}${svgLine(mirror(armSvg).reverse())}`;
const neckSvg = [runOn(NECK), ...every(NECK)];
const PORTRAIT_NECK = svgLine([...neckSvg, ...mirror(neckSvg).slice(1)]);

// --- The same on the picture: where its armholes are ---

type PictureCut = {
	// The first row of the front panel any of the jersey shows on.
	top: number;
	// For each row of the jersey band, his right armhole and his left (in
	// the picture's pixels, from its left).
	armR: Float64Array;
	armL: Float64Array;
};

let cutOnPicture: PictureCut | undefined;
const pictureCut = (): PictureCut => {
	if (cutOnPicture) {
		return cutOnPicture;
	}
	const seen = templateSeen();
	const { x: x0, w } = ART_PANELS.front;
	const n = ART_JERSEY.h;
	const raw = [0, 1].map(() => new Float64Array(n).fill(Number.NaN));
	let top = -1;
	for (let y = 0; y < n; y++) {
		let first = -1;
		let last = -1;
		for (let x = x0; x < x0 + w; x++) {
			if (seen[(ART_JERSEY.y + y) * ART_W + x]! !== 0) {
				if (first < 0) {
					first = x;
				}
				last = x;
			}
		}
		if (first < 0) {
			continue;
		}
		if (top < 0) {
			top = y;
		}
		raw[0]![y] = first;
		raw[1]![y] = last + 1;
	}
	// Rows above the first the jersey shows on are that row; a row is
	// smoothed with the ones either side of it (the template's edges step a
	// pixel at a time).
	const [armR, armL] = raw.map((edge) => {
		const filled = new Float64Array(n);
		for (let y = 0; y < n; y++) {
			filled[y] = edge[Math.max(y, top)]!;
			if (Number.isNaN(filled[y]!)) {
				filled[y] = filled[y - 1]!;
			}
		}
		const smooth = new Float64Array(n);
		for (let y = 0; y < n; y++) {
			let sum = 0;
			let k = 0;
			for (let d = -2; d <= 2; d++) {
				const yy = y + d;
				if (yy >= top && yy < n) {
					sum += filled[yy]!;
					k++;
				}
			}
			smooth[y] = sum / k;
		}
		return smooth;
	});
	cutOnPicture = { top, armR: armR!, armL: armL! };
	return cutOnPicture;
};

const rowOf = (edge: Float64Array, y: number) => {
	const y0 = Math.max(0, Math.min(edge.length - 1, Math.floor(y)));
	const y1 = Math.min(edge.length - 1, y0 + 1);
	const f = Math.max(0, Math.min(1, y - y0));
	return edge[y0]! + (edge[y1]! - edge[y0]!) * f;
};

// Where on the picture (in its pixels from its left and its top, a pixel
// from x to x + 1) the portrait's jersey is at face point (x, y).
export const pictureAt = (x: number, y: number, out: Float64Array) => {
	const cut = pictureCut();
	const py =
		cut.top +
		((y - FACE_TOP) * (PICTURE_BOTTOM - cut.top)) / (FACE_BOTTOM - FACE_TOP);
	const row = Math.max(cut.top, py);
	// Across him: from his armhole to his middle.
	const left = x < MIDDLE;
	const a = left ? faceArm(y) : 2 * MIDDLE - faceArm(y);
	const u = (x - a) / (MIDDLE - a);
	const pa = rowOf(left ? cut.armR : cut.armL, row - 0.5);
	const mid = ART_PANELS.front.x + ART_PANELS.front.w / 2;
	out[0] = pa + u * (mid - pa);
	out[1] = ART_JERSEY.y + row;
};

// The picture fitted to the portrait's jersey: RGBA, PORTRAIT_BOX at RES
// pixels a unit. `laid` is the picture as it is laid on him (laidNear).
type PlacedMark = {
	decal: Decal;
	x: number;
	y: number;
	w: number;
	h: number;
};

export const portraitPixels = (
	laid: Pick<KitArt, "data" | "scale">,
	marks: PlacedMark[] = [],
	stripes?: PortraitStripes,
) => {
	const w = PORTRAIT_BOX.w * RES;
	const h = PORTRAIT_BOX.h * RES;
	const out = new Uint8ClampedArray(w * h * 4);
	const at = new Float64Array(2);
	const rgb = new Float64Array(3);
	for (let j = 0; j < h; j++) {
		const y = PORTRAIT_BOX.y + (j + 0.5) / RES;
		for (let i = 0; i < w; i++) {
			const x = PORTRAIT_BOX.x + (i + 0.5) / RES;
			pictureAt(x, y, at);
			// (artColor reads a pixel at its middle.)
			const a = artColor(laid, at[0]! - 0.5, at[1]! - 0.5, rgb);
			const o = (j * w + i) * 4;
			out[o] = rgb[0]!;
			out[o + 1] = rgb[1]!;
			out[o + 2] = rgb[2]!;
			out[o + 3] = Math.round(a * 255);
		}
	}
	if (stripes) {
		paintStripes(out, w, h, stripes);
	}
	// The marks drawn whole, over it.
	for (const { decal, ...box } of marks) {
		const i0 = Math.max(0, Math.floor((box.x - PORTRAIT_BOX.x) * RES));
		const i1 = Math.min(w, Math.ceil((box.x + box.w - PORTRAIT_BOX.x) * RES));
		const j0 = Math.max(0, Math.floor((box.y - PORTRAIT_BOX.y) * RES));
		const j1 = Math.min(h, Math.ceil((box.y + box.h - PORTRAIT_BOX.y) * RES));
		for (let j = j0; j < j1; j++) {
			const v = ((PORTRAIT_BOX.y + (j + 0.5) / RES - box.y) / box.h) * decal.h;
			for (let i = i0; i < i1; i++) {
				const u =
					((PORTRAIT_BOX.x + (i + 0.5) / RES - box.x) / box.w) * decal.w;
				const c = decalAt(decal, u - 0.5, v - 0.5, rgb);
				if (c <= 0) {
					continue;
				}
				const o = (j * w + i) * 4;
				for (let n = 0; n < 3; n++) {
					out[o + n] = out[o + n]! + (rgb[n]! - out[o + n]!) * c;
				}
			}
		}
	}
	return { data: out, width: w, height: h };
};

// --- Pinstripes ---
//
// Fitted row by row, a straight stripe down the picture bends on the
// portrait with his armhole (each row is stretched to its own strap). So a
// picture's pinstripes - thin stripes the same color and as far apart all
// down the front - are taken off it and drawn on the portrait straight down
// him, as far apart as on his chest, under what is printed on it.

export type Pinstripes = {
	color: readonly [number, number, number];
	// Each stripe's middle across the picture, and how wide one is (the
	// template's pixels).
	xs: number[];
	width: number;
};

// The rows of the front looked along (the template's), how far off the
// jersey's color a stripe is (summed over red, green and blue), how wide one
// is at most (the template's pixels), in how many of the rows each is, and
// how alike the gaps between them are.
const STRIPE_ROWS = { from: 56, to: 124, step: 4 };
const STRIPE_OFF = 60;
const STRIPE_MAX = 2.5;
const STRIPE_IN = 0.6;
const STRIPE_GAPS = 1.3;

export const pinstripesOf = (
	data: Uint8ClampedArray,
	scale: number,
	body: readonly [number, number, number],
): Pinstripes | undefined => {
	const W = ART_W * scale;
	const { x: fx, w: fw } = ART_PANELS.front;
	const off = (o: number) =>
		data[o + 3]! > 0 &&
		Math.abs(data[o]! - body[0]) +
			Math.abs(data[o + 1]! - body[1]) +
			Math.abs(data[o + 2]! - body[2]) >
			STRIPE_OFF;
	type Run = { x: number; w: number; o: number };
	const runs: Run[] = [];
	let rows = 0;
	for (
		let ty = STRIPE_ROWS.from;
		ty <= STRIPE_ROWS.to;
		ty += STRIPE_ROWS.step
	) {
		const y = Math.floor((ART_JERSEY.y + ty + 0.5) * scale);
		rows++;
		const x1 = (fx + fw) * scale;
		for (let x = fx * scale; x < x1;) {
			if (!off((y * W + x) * 4)) {
				x++;
				continue;
			}
			const start = x;
			while (x < x1 && off((y * W + x) * 4)) {
				x++;
			}
			if (x - start <= STRIPE_MAX * scale) {
				runs.push({
					x: (start + x) / 2 / scale,
					w: (x - start) / scale,
					o: (y * W + ((start + x) >> 1)) * 4,
				});
			}
		}
	}
	// The runs down the front in the same place, row after row.
	const columns = (of: Run[]) => {
		const groups: Run[][] = [];
		for (const run of [...of].sort((a, b) => a.x - b.x)) {
			const last = groups.at(-1);
			if (last && run.x - last[0]!.x <= 1) {
				last.push(run);
			} else {
				groups.push([run]);
			}
		}
		return groups.filter((g) => g.length >= rows * STRIPE_IN);
	};
	const median = (v: number[]) => v.sort((a, b) => a - b)[v.length >> 1]!;
	const first = columns(runs).flat();
	if (first.length === 0) {
		return undefined;
	}
	const color = [0, 1, 2].map((n) =>
		median(first.map((r) => data[r.o + n]!)),
	) as unknown as readonly [number, number, number];
	// (Only those that color: not lettering or a smudge crossing one.)
	const kept = columns(
		runs.filter(
			(r) =>
				Math.abs(data[r.o]! - color[0]) +
					Math.abs(data[r.o + 1]! - color[1]) +
					Math.abs(data[r.o + 2]! - color[2]) <
				STRIPE_OFF,
		),
	);
	if (kept.length < 4) {
		return undefined;
	}
	const xs = kept.map((g) => g.reduce((sum, r) => sum + r.x, 0) / g.length);
	const gaps = xs.slice(1).map((x, i) => x - xs[i]!);
	if (
		Math.max(...gaps) > Math.min(...gaps) * STRIPE_GAPS ||
		xs.at(-1)! - xs[0]! < fw * 0.6
	) {
		return undefined;
	}
	// (And on out across the front, where the armholes cut them short.)
	const gap = median(gaps);
	while (xs[0]! - gap > fx) {
		xs.unshift(xs[0]! - gap);
	}
	while (xs.at(-1)! + gap < fx + fw) {
		xs.push(xs.at(-1)! + gap);
	}
	return { color, xs, width: median(kept.flat().map((r) => r.w)) };
};

// The picture without its pinstripes (in place): what is in a shade between
// the stripe's color and the jersey's, in a stripe's column or past the
// jersey's edges (where the picture as laid smears them), is the jersey's.
export const pinstripesOff = (
	data: Uint8ClampedArray,
	scale: number,
	stripes: Pinstripes,
	body: readonly [number, number, number],
) => {
	const W = ART_W * scale;
	const d = [0, 1, 2].map((n) => stripes.color[n]! - body[n]!);
	const dd = d[0]! ** 2 + d[1]! ** 2 + d[2]! ** 2;
	const seen = templateSeen();
	const inColumn = new Uint8Array(W);
	// (Each column's edges, either side.)
	const sides = new Int32Array(W * 2);
	for (const xc of stripes.xs) {
		const x0 = Math.max(0, Math.floor((xc - stripes.width / 2 - 0.75) * scale));
		const x1 = Math.min(W, Math.ceil((xc + stripes.width / 2 + 0.75) * scale));
		inColumn.fill(1, x0, x1);
		for (let x = x0; x < x1; x++) {
			sides[x * 2] = Math.max(0, x0 - 1);
			sides[x * 2 + 1] = Math.min(W - 1, x1);
		}
	}
	const offBody = (o: number) =>
		Math.abs(data[o]! - body[0]) +
			Math.abs(data[o + 1]! - body[1]) +
			Math.abs(data[o + 2]! - body[2]) >
		24;
	// (A row up or down too: a thin mark crosses the stripe slanting.)
	const offNear = (x: number, y: number) => {
		for (let dy = -1; dy <= 1; dy++) {
			const yy = y + dy;
			if (yy >= 0 && yy < ART_H * scale && offBody((yy * W + x) * 4)) {
				return true;
			}
		}
		return false;
	};
	const { x: fx, w: fw } = ART_PANELS.front;
	for (
		let y = ART_JERSEY.y * scale;
		y < (ART_JERSEY.y + ART_JERSEY.h) * scale;
		y++
	) {
		for (let x = fx * scale; x < (fx + fw) * scale; x++) {
			if (
				!inColumn[x] &&
				seen[Math.floor(y / scale) * ART_W + Math.floor(x / scale)] === 1
			) {
				continue;
			}
			const o = (y * W + x) * 4;
			// (Not a mark the stripe runs under - a pale swoosh in the stripe's
			// own gray: it is there either side of the stripe too.)
			if (
				inColumn[x] &&
				offNear(sides[x * 2]!, y) &&
				offNear(sides[x * 2 + 1]!, y)
			) {
				continue;
			}
			const p = [0, 1, 2].map((n) => data[o + n]! - body[n]!);
			const t = (p[0]! * d[0]! + p[1]! * d[1]! + p[2]! * d[2]!) / dd;
			const r = Math.hypot(
				p[0]! - t * d[0]!,
				p[1]! - t * d[1]!,
				p[2]! - t * d[2]!,
			);
			// (Not what is past the stripe's shade: a white swoosh on a blue
			// jersey with gray stripes.)
			if (t > 0.04 && t < 1.25 && r < 40) {
				data[o] = body[0];
				data[o + 1] = body[1];
				data[o + 2] = body[2];
			}
		}
	}
};

// The stripes on the portrait: their middles across it and how wide (face
// units), the color, and the jersey's color they are drawn on.
export type PortraitStripes = {
	xs: number[];
	width: number;
	color: readonly [number, number, number];
	on: readonly [number, number, number];
};

// A stripe at least this wide on the portrait (face units), so it shows.
const STRIPE_MIN = 1.5;

export const portraitStripesOf = (
	stripes: Pinstripes,
	on: readonly [number, number, number],
): PortraitStripes => {
	// How many of the picture's pixels a face unit is across his chest, low
	// on the portrait, where its rows are least stretched.
	const at = new Float64Array(2);
	const mid = ART_PANELS.front.x + ART_PANELS.front.w / 2;
	const reach = 60;
	pictureAt(MIDDLE + reach, FACE_BOTTOM - 2, at);
	const perUnit = (at[0]! - mid) / reach;
	const xs = stripes.xs.map((x) => MIDDLE + (x - mid) / perUnit);
	const gaps = xs.slice(1).map((x, i) => x - xs[i]!);
	const gap = gaps.sort((a, b) => a - b)[gaps.length >> 1]!;
	// As far apart on out to the jersey's sides.
	while (xs[0]! - gap > PORTRAIT_BOX.x) {
		xs.unshift(xs[0]! - gap);
	}
	while (xs.at(-1)! + gap < PORTRAIT_BOX.x + PORTRAIT_BOX.w) {
		xs.push(xs.at(-1)! + gap);
	}
	return {
		xs,
		width: Math.max(STRIPE_MIN, stripes.width / perUnit),
		color: stripes.color,
		on,
	};
};

const paintStripes = (
	out: Uint8ClampedArray,
	w: number,
	h: number,
	{ xs, width, color, on }: PortraitStripes,
) => {
	// How much of each column of pixels is stripe.
	const cover = new Float64Array(w);
	for (let i = 0; i < w; i++) {
		const a = PORTRAIT_BOX.x + i / RES;
		const b = a + 1 / RES;
		for (const x of xs) {
			cover[i] =
				cover[i]! +
				Math.max(0, Math.min(b, x + width / 2) - Math.max(a, x - width / 2)) *
					RES;
		}
		cover[i] = Math.min(1, cover[i]!);
	}
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const c = cover[i]!;
			const o = (j * w + i) * 4;
			if (
				c <= 0 ||
				Math.abs(out[o]! - on[0]) +
					Math.abs(out[o + 1]! - on[1]) +
					Math.abs(out[o + 2]! - on[2]) >
					24
			) {
				continue;
			}
			for (let n = 0; n < 3; n++) {
				out[o + n] = out[o + n]! + (color[n]! - out[o + n]!) * c;
			}
		}
	}
};

// A mark's color at (x, y) of its pixels (a pixel's middle at its whole
// number), premultiplied for the blend, and how much of it there is.
const decalAt = (
	d: Pick<Decal, "data" | "w" | "h">,
	x: number,
	y: number,
	out: Float64Array,
): number => {
	const x0 = Math.floor(x);
	const y0 = Math.floor(y);
	const fx = x - x0;
	const fy = y - y0;
	let a = 0;
	out.fill(0);
	for (const [xx, yy, f] of [
		[x0, y0, (1 - fx) * (1 - fy)],
		[x0 + 1, y0, fx * (1 - fy)],
		[x0, y0 + 1, (1 - fx) * fy],
		[x0 + 1, y0 + 1, fx * fy],
	] as const) {
		if (xx < 0 || yy < 0 || xx >= d.w || yy >= d.h || f <= 0) {
			continue;
		}
		const o = (yy * d.w + xx) * 4;
		const pa = (d.data[o + 3]! / 255) * f;
		a += pa;
		out[0] = out[0]! + d.data[o]! * pa;
		out[1] = out[1]! + d.data[o + 1]! * pa;
		out[2] = out[2]! + d.data[o + 2]! * pa;
	}
	if (a > 0) {
		out[0] = out[0]! / a;
		out[1] = out[1]! / a;
		out[2] = out[2]! / a;
	}
	return a;
};

// --- The trim ---

export type TrimBand = { color: string; depth: number };

const toHex = (r: number, g: number, b: number) =>
	`#${[r, g, b]
		.map((v) =>
			Math.max(0, Math.min(255, Math.round(v)))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;

// The trim's bands, from the jersey's edge in, as the swatch at `x` has
// them (see sculptGl.ts torsoAt: its rows from the second down, the edge to
// the trim's full width): each band's color and how deep in it reaches, in
// face units - read a pixel of the picture at a time, so a band ends where
// it is painted to. A clear pixel is `plain`, the trim the team's colors
// give it.
const SWATCH_ROWS = ART_SWATCHES.size - 3;
const bandsOf = (
	laid: Pick<KitArt, "data" | "scale">,
	x: number,
	width: number,
	plain: string,
): TrimBand[] => {
	const s = laid.scale;
	const W = ART_W * s;
	const px = Math.floor((x + 0.5) * s);
	const top = (ART_SWATCHES.y + 1) * s;
	const n = SWATCH_ROWS * s;
	const bands: TrimBand[] = [];
	for (let r = 0; r < n; r++) {
		const o = ((top + r) * W + px) * 4;
		const d = laid.data;
		const color = d[o + 3]! > 127 ? toHex(d[o]!, d[o + 1]!, d[o + 2]!) : plain;
		const depth = ((r + 1) / n) * width;
		const last = bands.at(-1);
		if (last && last.color === color) {
			last.depth = depth;
		} else {
			bands.push({ color, depth });
		}
	}
	return bands;
};

// How deep in from the edge the trim reaches, in face units.
const deepestOf = (bands: TrimBand[]) =>
	Math.max(0, ...bands.map((b) => b.depth));

export type PortraitTrim = {
	arms: TrimBand[];
	neck: TrimBand[];
};

// The trim as it can be seen on a portrait a few hundred pixels wide or
// less: a band thinner than MIN_BAND (about a screen pixel on a small
// portrait) blurs into its neighbors, and a trim of thin stripes into mush.
// So a thin band in the jersey's own color, or near its neighbor's, is that
// neighbor's; the deepest bands in the jersey's own color are the jersey;
// and a thin band left is made MIN_BAND wide, out of the wider ones - the
// trim as deep as it was.
const MIN_BAND = 3;
// Colors this near are one (anti-aliased edges, two whites), and a thin band
// this near the jersey's or a neighbor's is a shade of it.
const SAME = 24;
const NEAR = 64;
const apart = (a: string, b: string) => {
	const p = rgbOf(a);
	const q = rgbOf(b);
	return p && q
		? Math.hypot(p[0] - q[0], p[1] - q[1], p[2] - q[2])
		: a === b
			? 0
			: Infinity;
};
export const legibleBands = (
	bands: readonly TrimBand[],
	body: string,
): TrimBand[] => {
	// (As widths, from the edge in.)
	let list = bands.map((b, i) => ({
		color: b.color,
		width: b.depth - (i > 0 ? bands[i - 1]!.depth : 0),
	}));
	const tidy = () => {
		const out: typeof list = [];
		for (const b of list) {
			const last = out.at(-1);
			if (last && apart(last.color, b.color) < SAME) {
				last.width += b.width;
			} else if (b.width > 0) {
				out.push({ ...b });
			}
		}
		list = out;
		while (list.length > 1 && apart(list.at(-1)!.color, body) < NEAR) {
			list.pop();
		}
	};
	tidy();
	for (let merged = true; merged;) {
		merged = false;
		for (let i = 0; i < list.length && list.length > 1; i++) {
			const b = list[i]!;
			if (b.width >= MIN_BAND) {
				continue;
			}
			const out = list[i - 1];
			const inn = list[i + 1];
			const toOut = out ? apart(out.color, b.color) : Infinity;
			const toIn = inn ? apart(inn.color, b.color) : Infinity;
			const onBody = apart(body, b.color) < NEAR;
			if (!onBody && Math.min(toOut, toIn) >= NEAR) {
				continue;
			}
			(out && (!inn || toOut <= toIn) ? out : inn)!.width += b.width;
			b.width = 0;
			tidy();
			merged = true;
			break;
		}
	}
	// The thin bands made MIN_BAND wide, the wider ones narrowed by their
	// share of what that takes, so the trim is no deeper (unless it is all
	// thin bands).
	const thin = list.filter((b) => b.width < MIN_BAND);
	const need = thin.reduce((sum, b) => sum + MIN_BAND - b.width, 0);
	const spare = list.reduce(
		(sum, b) => sum + Math.max(0, b.width - MIN_BAND),
		0,
	);
	const take = spare > 0 ? Math.min(1, need / spare) : 0;
	let depth = 0;
	return list.map((b) => {
		depth +=
			b.width < MIN_BAND ? MIN_BAND : b.width - (b.width - MIN_BAND) * take;
		return { color: b.color, depth };
	});
};
export const portraitTrimOf = (
	art: KitArt,
	laid: Pick<KitArt, "data" | "scale">,
	plain: string,
): PortraitTrim => {
	const width = TRIM_UNITS * (art.fit?.trimWidth ?? 1);
	if (width <= 0) {
		return { arms: [], neck: [] };
	}
	const mid = ART_SWATCHES.size / 2;
	const arms = bandsOf(laid, ART_SWATCHES.trim + mid, width, plain);
	const neck = art.fit?.neckTrim
		? bandsOf(laid, ART_SWATCHES.neckTrim + mid, width, plain)
		: arms;
	return { arms, neck };
};

// --- The jersey, for faces.js ---

// The portrait's jersey as an SVG string for the faces.js table (see
// uniformJersey.ts): the fitted picture `href` (a PNG of portraitPixels)
// over the color the jersey is made in and the trim along its edges, cut as
// big as faces.js's own jersey is on him (PORTRAIT_JERSEY). No black outline
// (faces.js draws one round its own jerseys): the trim's edge band meets his
// skin, as on the picture. idBase keys its ids.
export const portraitJerseySvg = ({
	href,
	madeIn,
	trim,
	idBase,
}: {
	href: string;
	madeIn: string;
	trim: PortraitTrim;
	idBase: string;
}): string => {
	const box = PORTRAIT_BOX;
	// The picture stops short of his skin, under the trim: where the trim
	// meets his skin, only the trim is there to blend into it (no line of
	// the picture's color along the edge).
	const under = [
		{ d: PORTRAIT_ARMS, w: deepestOf(trim.arms) - 1 },
		{ d: PORTRAIT_NECK, w: deepestOf(trim.neck) - 1 },
	].filter((u) => u.w > 0);
	let s = "";
	if (under.length > 0) {
		s += `<mask id="${idBase}m"><path fill="#fff" d="${PORTRAIT_JERSEY}"/>`;
		for (const u of under) {
			s += `<path fill="none" stroke="#000" stroke-width="${svgNum(u.w * 2)}" d="${u.d}"/>`;
		}
		s += `</mask><g mask="url(#${idBase}m)">`;
	}
	s +=
		`<path fill="${madeIn}" d="${PORTRAIT_JERSEY}"/>` +
		// (A pattern, not a clipped <image>: faces.js centers its body-size
		// stretch on the jersey's bounding box - see uniform.ts.)
		`<pattern id="${idBase}p" patternUnits="userSpaceOnUse" x="0" y="0" width="400" height="700">` +
		`<image href="${href}" x="${box.x}" y="${box.y}" width="${box.w}" height="${box.h}" preserveAspectRatio="none"/>` +
		`</pattern>` +
		`<path fill="url(#${idBase}p)" d="${PORTRAIT_JERSEY}"/>`;
	if (under.length > 0) {
		s += `</g>`;
	}
	// Each band a stroke along its edge twice as wide as it reaches in, the
	// half outside the jersey cut off - the deepest first, so each band is
	// the nearest edge's.
	const strokes = [
		...trim.arms.map((b) => ({ ...b, d: PORTRAIT_ARMS })),
		...trim.neck.map((b) => ({ ...b, d: PORTRAIT_NECK })),
	].sort((a, b) => b.depth - a.depth);
	if (strokes.length > 0) {
		s += `<clipPath id="${idBase}c"><path d="${PORTRAIT_JERSEY}"/></clipPath><g clip-path="url(#${idBase}c)">`;
		for (const b of strokes) {
			s += `<path fill="none" stroke="${b.color}" stroke-width="${svgNum(b.depth * 2)}" d="${b.d}"/>`;
		}
		s += `</g>`;
	}
	return s;
};

// Everything the portrait needs from a picture, worked out once: the fitted
// picture's pixels, the color the jersey is made in and its trim. `team` is
// the jersey and trim the team's colors give, where the picture doesn't say
// (as dressKit has them).
// --- What is printed by his neck ---
//
// On his chest by his neck are marks: a maker's mark on one strap (the
// swoosh), a patch on the other, the top of his lettering. Fitted row by row
// like the rest, a small mark is bent and its end by the armhole is lost
// under the trim, so a small one is lifted off the picture and drawn whole -
// its own shape, at the picture's size if it fits - on its strap, centered
// between the trims there, clear of both. One the portrait's bottom would cut
// through (lettering) is left off, so what shows of a mark shows whole. One
// from up his straps (a pattern, a side panel) stays where it is.

// Marks start under the tops of his straps, and a small one is this small
// (the picture's pixels): the swoosh is 17 x 5, a patch 10 x 10.
const MARKS_FROM = 26;
const CUT_FROM = 30;
const SMALL = { w: 28, h: 12 };
// Space kept clear round a mark drawn whole, inside the trim (face units),
// and how far past where it shows on the jersey it may run, under the trim
// (the picture's pixels: the swoosh's round end is drawn into the armhole's).
const MARK_ROOM = 3;
const MARK_REACH = 5;
// How far off the jersey's color (summed over red, green and blue) a pixel
// joined to a mark is still part of it, and how far from its part that
// isn't faint (the picture's pixels).
const FAINT = 24;
const FAINT_RUN = 6;

type Decal = {
	// RGBA, `w` x `h` of the picture's own pixels (`scale` to one of its
	// template's), and where on the template it is.
	data: Uint8ClampedArray;
	w: number;
	h: number;
	scale: number;
	x: number;
	y: number;
};

const rgbOf = (hex: string) => {
	const m = /^#([\da-f]{6})$/i.exec(hex);
	if (!m) {
		return undefined;
	}
	const n = Number.parseInt(m[1]!, 16);
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255] as const;
};

// The picture as laid (see laidNear) without the marks it has by his neck
// that are drawn whole or left off (a copy: the laid picture is the 3D
// game's too), and those drawn whole.
const marksOff = (
	raw: Uint8ClampedArray,
	data: Uint8ClampedArray,
	s: number,
	jersey: string,
): { data: Uint8ClampedArray; decals: Decal[] } => {
	const rgb = rgbOf(jersey);
	if (!rgb) {
		return { data: data.slice(), decals: [] };
	}
	const W = ART_W * s;
	const x0 = ART_PANELS.front.x * s;
	const w = ART_PANELS.front.w * s;
	const y0 = (ART_JERSEY.y + MARKS_FROM - 4) * s;
	const below = (ART_JERSEY.y + PICTURE_BOTTOM) * s;
	const h = Math.ceil(below) + 2 * s - y0;
	const at = (i: number) => ((y0 + Math.floor(i / w)) * W + x0 + (i % w)) * 4;
	// (On the jersey as the template shows it: what is laid past its edges
	// and under its trim is smeared from inside, so a mark by the armhole
	// runs on up it there.)
	const seen = templateSeen();
	const shown = (i: number) =>
		seen[
			Math.floor((y0 + Math.floor(i / w)) / s) * ART_W +
				Math.floor((x0 + (i % w)) / s)
		] === 1;
	// 1: a mark on the jersey; 2: one past its edges or under its trim; 3
	// and 4: the same, faint (a shaded swoosh's pale side, near the jersey's
	// own color) - a mark only joined to one that isn't faint.
	const marked = new Uint8Array(w * h);
	for (let i = 0; i < w * h; i++) {
		const o = at(i);
		const off =
			data[o + 3]! >= 128
				? Math.abs(data[o]! - rgb[0]) +
					Math.abs(data[o + 1]! - rgb[1]) +
					Math.abs(data[o + 2]! - rgb[2])
				: 0;
		marked[i] =
			off > 90 ? (shown(i) ? 1 : 2) : off > FAINT ? (shown(i) ? 3 : 4) : 0;
	}
	// Each mark (its box: where it is on the jersey), with what's smeared
	// from it past the jersey's edges.
	type Mark = {
		pixels: number[];
		seeds: number[];
		top: number;
		low: number;
		left: number;
		right: number;
	};
	const label = new Int32Array(w * h).fill(-1);
	const faint = new Uint16Array(w * h);
	const marks: Mark[] = [];
	const stack: number[] = [];
	const near = (j: number) => {
		const x = j % w;
		return [
			x > 0 ? j - 1 : -1,
			x < w - 1 ? j + 1 : -1,
			j - w,
			j + w < w * h ? j + w : -1,
		];
	};
	for (let i = 0; i < w * h; i++) {
		if (marked[i] !== 1 || label[i]! >= 0) {
			continue;
		}
		const pixels: number[] = [];
		label[i] = marks.length;
		stack.push(i);
		while (stack.length > 0) {
			const j = stack.pop()!;
			pixels.push(j);
			for (const k of near(j)) {
				if (k < 0 || label[k]! >= 0) {
					continue;
				}
				// (A faint part only near a part that isn't.)
				const run = marked[k] === 1 ? 0 : faint[j]! + 1;
				if (marked[k] === 1 || (marked[k] === 3 && run <= FAINT_RUN * s)) {
					label[k] = marks.length;
					faint[k] = run;
					stack.push(k);
				}
			}
		}
		let top = Infinity;
		let low = -Infinity;
		let left = Infinity;
		let right = -Infinity;
		for (const j of pixels) {
			top = Math.min(top, Math.floor(j / w));
			low = Math.max(low, Math.floor(j / w));
			left = Math.min(left, j % w);
			right = Math.max(right, j % w);
		}
		const seeds = [...pixels];
		for (let p = 0; p < pixels.length; p++) {
			for (const k of near(pixels[p]!)) {
				if (k >= 0 && (marked[k] === 2 || marked[k] === 4) && label[k]! < 0) {
					label[k] = marks.length;
					pixels.push(k);
				}
			}
		}
		marks.push({ pixels, seeds, top, low, left, right });
	}
	// (A mark in pieces - a logo of several colors on one in the jersey's -
	// is one: pieces a pixel apart, or one inside the other's box. Not one
	// beside a stripe down the jersey whose box only reaches past it.)
	const up = marks.map((_, n) => n);
	const root = (n: number): number => {
		while (up[n] !== n) {
			up[n] = up[up[n]!]!;
			n = up[n]!;
		}
		return n;
	};
	marks.forEach((mark, n) => {
		for (const j of mark.seeds) {
			const y = Math.floor(j / w);
			const x = j % w;
			for (let dy = -s; dy <= s; dy++) {
				for (let dx = -s; dx <= s; dx++) {
					const xx = x + dx;
					const yy = y + dy;
					if (xx < 0 || xx >= w || yy < 0 || yy >= h) {
						continue;
					}
					const k = yy * w + xx;
					const m = label[k]!;
					if (m >= 0 && m !== n && (marked[k] === 1 || marked[k] === 3)) {
						up[root(m)] = root(n);
					}
				}
			}
		}
	});
	const inside = (a: Mark, b: Mark) =>
		a.left >= b.left && a.right <= b.right && a.top >= b.top && a.low <= b.low;
	marks.forEach((a, n) => {
		marks.forEach((b, m) => {
			if (n !== m && inside(a, b)) {
				up[root(n)] = root(m);
			}
		});
	});
	const byRoot = new Map<number, Mark>();
	marks.forEach((mark, n) => {
		const r = root(n);
		const into = byRoot.get(r);
		if (into) {
			into.pixels.push(...mark.pixels);
			into.seeds.push(...mark.seeds);
			into.top = Math.min(into.top, mark.top);
			into.low = Math.max(into.low, mark.low);
			into.left = Math.min(into.left, mark.left);
			into.right = Math.max(into.right, mark.right);
		} else {
			byRoot.set(r, {
				...mark,
				pixels: [...mark.pixels],
				seeds: [...mark.seeds],
			});
		}
	});
	const one = [...byRoot.values()];
	const out = data.slice();
	const decals: Decal[] = [];
	const reach = Math.max(1, Math.round(s / 2));
	const mid = (ART_PANELS.front.x + ART_PANELS.front.w / 2) * s - x0;
	for (const mark of one) {
		const top = (y0 + mark.top) / s;
		const low = (y0 + mark.low + 1) / s;
		const wide = (mark.right + 1 - mark.left) / s;
		const cut = top >= CUT_FROM && low * s > below;
		const small =
			top >= MARKS_FROM &&
			low * s <= below &&
			wide <= SMALL.w &&
			low - top <= SMALL.h &&
			mark.seeds.length >= 6 * s * s &&
			// (Not one under his neck, which hides it.)
			Math.abs((mark.left + mark.right + 1) / 2 - mid) > 6 * s;
		if (!cut && !small) {
			continue;
		}
		const mine = new Uint8Array(w * h);
		for (const j of mark.pixels) {
			mine[j] = 1;
		}
		if (small) {
			// Lifted off the picture as it was drawn: what of it is in other
			// colors than the jersey's (its soft edges too), from where it shows
			// on the jersey on into its edges, where the picture as laid has
			// smeared it, a little round its box.
			const m = MARK_REACH * s;
			const l = Math.max(0, mark.left - m);
			const r = Math.min(w - 1, mark.right + m);
			const t = Math.max(0, mark.top - m);
			const b = Math.min(h - 1, mark.low + m);
			const dw = r - l + 1;
			const dh = b - t + 1;
			// (Its colors, and what's between them and the jersey's - its soft
			// edges - but not a trim painted beside it in another color.)
			const inks: [number, number, number][] = [];
			for (const j of mark.seeds) {
				const o = at(j);
				const c: [number, number, number] = [raw[o]!, raw[o + 1]!, raw[o + 2]!];
				if (
					Math.hypot(c[0] - rgb[0], c[1] - rgb[1], c[2] - rgb[2]) > 120 &&
					inks.length < 8 &&
					!inks.some(
						(k) => Math.hypot(k[0] - c[0], k[1] - c[1], k[2] - c[2]) < 40,
					)
				) {
					inks.push(c);
				}
			}
			const differs = (j: number) => {
				const o = at(j);
				if (
					raw[o + 3]! < 32 ||
					Math.abs(raw[o]! - rgb[0]) +
						Math.abs(raw[o + 1]! - rgb[1]) +
						Math.abs(raw[o + 2]! - rgb[2]) <=
						30
				) {
					return false;
				}
				for (const k of inks) {
					// (Nearest it on the way from the jersey's color to the ink.)
					const d = [k[0] - rgb[0], k[1] - rgb[1], k[2] - rgb[2]];
					const p = [
						raw[o]! - rgb[0],
						raw[o + 1]! - rgb[1],
						raw[o + 2]! - rgb[2],
					];
					const dd = d[0]! ** 2 + d[1]! ** 2 + d[2]! ** 2;
					const f = Math.max(
						0,
						Math.min(1, (p[0]! * d[0]! + p[1]! * d[1]! + p[2]! * d[2]!) / dd),
					);
					if (
						Math.hypot(
							p[0]! - f * d[0]!,
							p[1]! - f * d[1]!,
							p[2]! - f * d[2]!,
						) < 48
					) {
						return true;
					}
				}
				return inks.length === 0;
			};
			const taken = new Uint8Array(dw * dh);
			const todo = mark.seeds.filter((j) => differs(j));
			for (const j of todo) {
				taken[(Math.floor(j / w) - t) * dw + (j % w) - l] = 1;
			}
			while (todo.length > 0) {
				const j = todo.pop()!;
				const y = Math.floor(j / w);
				const x = j % w;
				for (let dy = -1; dy <= 1; dy++) {
					for (let dx = -1; dx <= 1; dx++) {
						const xx = x + dx;
						const yy = y + dy;
						if (xx < l || xx > r || yy < t || yy > b) {
							continue;
						}
						const q = (yy - t) * dw + xx - l;
						if (!taken[q] && differs(yy * w + xx)) {
							taken[q] = 1;
							todo.push(yy * w + xx);
						}
					}
				}
			}
			// (Its box: just what was taken.)
			let tl = dw;
			let tr = -1;
			let tt = dh;
			let tb = -1;
			for (let q = 0; q < dw * dh; q++) {
				if (taken[q]) {
					tl = Math.min(tl, q % dw);
					tr = Math.max(tr, q % dw);
					tt = Math.min(tt, Math.floor(q / dw));
					tb = Math.max(tb, Math.floor(q / dw));
				}
			}
			if (tr >= 0) {
				const cw = tr - tl + 1;
				const ch = tb - tt + 1;
				const decal = new Uint8ClampedArray(cw * ch * 4);
				for (let y = tt; y <= tb; y++) {
					for (let x = tl; x <= tr; x++) {
						if (taken[y * dw + x]) {
							const o = at((y + t) * w + x + l);
							decal.set(raw.subarray(o, o + 4), ((y - tt) * cw + x - tl) * 4);
						}
					}
				}
				decals.push({
					data: decal,
					w: cw,
					h: ch,
					scale: s,
					x: (x0 + l + tl) / s,
					y: (y0 + t + tt) / s - ART_JERSEY.y,
				});
			}
		}
		// Off the picture, soft edges too (not into another mark).
		for (const j of mark.pixels) {
			const y = Math.floor(j / w);
			const x = j % w;
			for (let dy = -reach; dy <= reach; dy++) {
				for (let dx = -reach; dx <= reach; dx++) {
					const xx = x + dx;
					const yy = y + dy;
					if (xx < 0 || xx >= w || yy < 0 || yy >= h) {
						continue;
					}
					const k = yy * w + xx;
					if (
						label[k]! >= 0 &&
						mine[k] !== 1 &&
						(marked[k] === 1 || marked[k] === 3)
					) {
						continue;
					}
					const o = at(k);
					out[o] = rgb[0];
					out[o + 1] = rgb[1];
					out[o + 2] = rgb[2];
					out[o + 3] = 255;
				}
			}
		}
	}
	return { data: out, decals };
};

// --- What a picture paints along its own neck ---
//
// A picture's neck is cut higher than the portrait's, and his straps are
// fitted from the armhole in (see pictureAt), so the trim a picture paints
// along its own neck - often wider than the template's, filling the tops of
// its straps - would show inside his strap, away from his neck: a stripe or
// a patch in the trim's colors. On the straps, what is in the neck trim's
// colors from the neck in is painted over in the straps' own color (the
// commonest there that isn't one of the trim's). A picture whose straps are
// in one of the trim's colors keeps its straps as they are.
const NEAR_TRIM = 120;
const NEAR_STRAP = 60;
const NEAR_BLEND = 40;
const ARM_PAST = 8;
const STRAP_SHARE = 0.3;
// The straps' rows of the template: the front shows there, but not across
// the middle.
let strapRowsOnTemplate: number[] | undefined;
const strapRows = () => {
	if (!strapRowsOnTemplate) {
		const seen = templateSeen();
		const { x: x0, w } = ART_PANELS.front;
		const mid = x0 + w / 2;
		const rows: number[] = [];
		for (let r = ART_JERSEY.y; r < ART_JERSEY.y + ART_JERSEY.h; r++) {
			if (seen[r * ART_W + mid] === 1) {
				break;
			}
			for (let x = x0; x < x0 + w; x++) {
				if (seen[r * ART_W + x] === 1) {
					rows.push(r);
					break;
				}
			}
		}
		strapRowsOnTemplate = rows;
	}
	return strapRowsOnTemplate;
};

// How far a pixel of `data` is from a color, and whether it's near one of
// the trim's.
const apartAt = (data: Uint8ClampedArray, o: number, c: readonly number[]) =>
	Math.abs(data[o]! - c[0]!) +
	Math.abs(data[o + 1]! - c[1]!) +
	Math.abs(data[o + 2]! - c[2]!);
// How far a pixel's color is from the line between two colors.
const offLine = (
	data: Uint8ClampedArray,
	o: number,
	a: readonly number[],
	b: readonly number[],
) => {
	let ab = 0;
	let t = 0;
	for (let k = 0; k < 3; k++) {
		ab += (b[k]! - a[k]!) ** 2;
		t += (data[o + k]! - a[k]!) * (b[k]! - a[k]!);
	}
	t = ab > 0 ? Math.max(0, Math.min(1, t / ab)) : 0;
	let d = 0;
	for (let k = 0; k < 3; k++) {
		d += (data[o + k]! - (a[k]! + t * (b[k]! - a[k]!))) ** 2;
	}
	return Math.sqrt(d);
};
const trimColors = (bands: readonly TrimBand[]) =>
	bands.flatMap((b) => {
		const c = rgbOf(b.color);
		return c ? [c] : [];
	});

// The straps' own color, if they have one: most of what isn't the neck
// trim's. Straps in one of the trim's colors have none.
const strapColorOf = (
	data: Uint8ClampedArray,
	s: number,
	neck: readonly TrimBand[],
): number[] | undefined => {
	const seen = templateSeen();
	const W = ART_W * s;
	const { x: x0, w } = ART_PANELS.front;
	const trims = trimColors(neck);
	// (Each color, to a few levels, with how often it's there and its sum.)
	const counts = new Map<number, [number, number, number, number]>();
	let all = 0;
	for (const r of strapRows()) {
		for (let x = x0; x < x0 + w; x++) {
			if (seen[r * ART_W + x] !== 1) {
				continue;
			}
			const o = ((r * s + (s >> 1)) * W + x * s + (s >> 1)) * 4;
			if (data[o + 3]! < 128) {
				continue;
			}
			all++;
			if (trims.some((c) => apartAt(data, o, c) < NEAR_STRAP)) {
				continue;
			}
			const key =
				((data[o]! >> 3) << 10) |
				((data[o + 1]! >> 3) << 5) |
				(data[o + 2]! >> 3);
			const c = counts.get(key) ?? [0, 0, 0, 0];
			c[0]++;
			c[1] += data[o]!;
			c[2] += data[o + 1]!;
			c[3] += data[o + 2]!;
			counts.set(key, c);
		}
	}
	let best: [number, number, number, number] | undefined;
	for (const c of counts.values()) {
		if (!best || c[0] > best[0]) {
			best = c;
		}
	}
	if (!best || best[0] < STRAP_SHARE * all) {
		return undefined;
	}
	const n = best[0];
	return [
		Math.round(best[1] / n),
		Math.round(best[2] / n),
		Math.round(best[3] / n),
	];
};

const neckPaintOff = (
	data: Uint8ClampedArray,
	s: number,
	neck: readonly TrimBand[],
	strap: readonly number[],
) => {
	const seen = templateSeen();
	const W = ART_W * s;
	const { x: x0, w } = ART_PANELS.front;
	const mid = x0 + w / 2;
	const trims = trimColors(neck);
	// (In one of the trim's colors, or between two of them or one and the
	// strap's - a pixel the bands' edges blend.)
	const ends = [...trims, strap];
	const trimmedAt = (d: Uint8ClampedArray, o: number) => {
		if (trims.some((c) => apartAt(d, o, c) < NEAR_TRIM)) {
			return true;
		}
		for (let i = 0; i < trims.length; i++) {
			for (let j = i + 1; j < ends.length; j++) {
				if (offLine(d, o, trims[i]!, ends[j]!) < NEAR_BLEND) {
					return true;
				}
			}
		}
		return false;
	};
	const rows = strapRows();
	if (rows.length === 0) {
		return;
	}
	// (Over the straps' tops, what's laid there is theirs too: his straps'
	// tops are drawn from their first rows.)
	for (let y = Math.max(0, rows[0]! - 2) * s; y < rows[0]! * s; y++) {
		for (let px = x0 * s; px < (x0 + w) * s; px++) {
			data.set(strap, (y * W + px) * 4);
		}
	}
	// From each strap's neck edge in, row by row of the picture's pixels.
	for (const r of rows) {
		for (let y = r * s; y < (r + 1) * s; y++) {
			for (const dir of [-1, 1]) {
				const from = dir < 0 ? mid - 1 : mid;
				const to = dir < 0 ? x0 : x0 + w - 1;
				let x = from;
				while (x !== to && seen[r * ART_W + x] !== 1) {
					x += dir;
				}
				if (seen[r * ART_W + x] !== 1) {
					continue;
				}
				const edge = dir < 0 ? (x + 1) * s - 1 : x * s;
				// (What's laid in the neck hole is the strap's too: the
				// portrait's strap reaches past the picture's at the top.)
				for (let px = dir < 0 ? mid * s - 1 : mid * s; px !== edge; px += dir) {
					data.set(strap, (y * W + px) * 4);
				}
				for (let px = edge; px >= x0 * s && px < (x0 + w) * s; px += dir) {
					const o = (y * W + px) * 4;
					if (
						apartAt(data, o, strap) < NEAR_STRAP ||
						!trimmedAt(data, o) ||
						seen[r * ART_W + Math.floor(px / s)] !== 1
					) {
						break;
					}
					data.set(strap, o);
				}
				// (What's laid past its armhole is what's on the strap by it
				// now, or the strap's own color if that's still trim: it was
				// laid from the trim painted over.)
				let arm = edge;
				while (
					arm + dir >= x0 * s &&
					arm + dir < (x0 + w) * s &&
					seen[r * ART_W + Math.floor((arm + dir) / s)] === 1
				) {
					arm += dir;
				}
				if (seen[r * ART_W + Math.floor(arm / s)] === 1) {
					const o = (y * W + arm) * 4;
					const c =
						apartAt(data, o, strap) >= NEAR_STRAP && trimmedAt(data, o)
							? strap
							: data.slice(o, o + 3);
					for (
						let n = 0, q = arm + dir;
						n < ARM_PAST * s &&
						q >= x0 * s &&
						q < (x0 + w) * s &&
						seen[r * ART_W + Math.floor(q / s)] !== 1;
						n++, q += dir
					) {
						data.set(c, (y * W + q) * 4);
					}
				}
			}
		}
	}
};

// Where a mark drawn whole goes on the portrait: on its strap, as low as its
// rows on the picture are (or lower, where there's more room), centered
// between the trims there with MARK_ROOM round it (and above the
// portrait's bottom), at the picture's size if
// it fits (as far down as half that if not). Its box on the face, or none if
// it can't fit.
const apartFrom = (
	pts: Pt[],
	x0: number,
	y0: number,
	x1: number,
	y1: number,
) => {
	let best = Infinity;
	for (const [x, y] of pts) {
		const dx = Math.max(x0 - x, 0, x - x1);
		const dy = Math.max(y0 - y, 0, y - y1);
		best = Math.min(best, Math.hypot(dx, dy));
	}
	return best;
};
export const placeMark = (
	decal: Pick<Decal, "w" | "h" | "scale" | "x" | "y">,
	clear: { arm: number; neck: number },
): { x: number; y: number; w: number; h: number } | undefined => {
	const cut = pictureCut();
	const k0 = (FACE_BOTTOM - FACE_TOP) / (PICTURE_BOTTOM - cut.top);
	const tw = decal.w / decal.scale;
	const th = decal.h / decal.scale;
	const right = decal.x + tw / 2 > ART_PANELS.front.x + ART_PANELS.front.w / 2;
	const level = FACE_TOP + (decal.y + th / 2 - cut.top) * k0;
	for (let k = k0; k >= k0 / 2; k -= k0 / 20) {
		const w = tw * k;
		const h = th * k;
		// (One printed lower on him than the portrait goes, as low as it goes.)
		const want = Math.min(level, FACE_BOTTOM - MARK_ROOM - h / 2);
		for (let yc = want; yc + h / 2 <= FACE_BOTTOM - MARK_ROOM; yc += 0.5) {
			const y0 = yc - h / 2;
			const y1 = yc + h / 2;
			// (As on his right strap, the left as you face him.)
			let lo = faceArm(y0);
			let hi = MIDDLE - w;
			if (apartFrom(ARM, hi, y0, hi + w, y1) < clear.arm) {
				continue;
			}
			// The leftmost it can be clear of his armhole, and the rightmost
			// clear of his neck.
			let a = lo;
			let b = hi;
			for (let n = 0; n < 24; n++) {
				const m = (a + b) / 2;
				if (apartFrom(ARM, m, y0, m + w, y1) >= clear.arm) {
					b = m;
				} else {
					a = m;
				}
			}
			lo = b;
			if (apartFrom(NECK, lo, y0, lo + w, y1) < clear.neck) {
				continue;
			}
			a = lo;
			b = hi;
			for (let n = 0; n < 24; n++) {
				const m = (a + b) / 2;
				if (apartFrom(NECK, m, y0, m + w, y1) >= clear.neck) {
					a = m;
				} else {
					b = m;
				}
			}
			hi = a;
			const x = (lo + hi) / 2;
			return { x: right ? 2 * MIDDLE - x - w : x, y: y0, w, h };
		}
	}
	return undefined;
};

// --- The marks a picture carries drawn big (kitArt.ts ART_MARKS) ---

// The picture without the small ones printed on its jersey: in each one's
// box (a little round it, its soft edges), what is beside it carried on over
// it - across it, or down it, whichever the two sides of it are more alike
// (a stripe down him runs on through one, a band across his chest too).
const MARK_EDGE = 0.75;
// How unlike what is over it and what is under it are, at most, to be blended
// into each other (red, green and blue together).
const UNLIKE = 90;
const withoutMarks = (art: KitArt, marks: readonly KitMark[]): KitArt => {
	const s = art.scale;
	const W = ART_W * s;
	const data = art.data.slice();
	const front = ART_PANELS.front;
	for (const { at } of marks) {
		const x0 = Math.max(front.x * s + 1, Math.floor((at[0] - MARK_EDGE) * s));
		const x1 = Math.min(
			(front.x + front.w) * s - 1,
			Math.ceil((at[0] + at[2] + MARK_EDGE) * s),
		);
		const y0 = Math.max(
			ART_JERSEY.y * s + 1,
			Math.floor((at[1] - MARK_EDGE) * s),
		);
		const y1 = Math.min(
			(ART_JERSEY.y + ART_JERSEY.h) * s - 1,
			Math.ceil((at[1] + at[3] + MARK_EDGE) * s),
		);
		const o = (x: number, y: number) => (y * W + x) * 4;
		const apartOf = (a: number, b: number) =>
			Math.abs(data[a]! - data[b]!) +
			Math.abs(data[a + 1]! - data[b + 1]!) +
			Math.abs(data[a + 2]! - data[b + 2]!);
		// (How unlike its two sides are, and what runs into the other two and
		// would be wiped out: how uneven they are along themselves.)
		let across = 0;
		let down = 0;
		for (let y = y0; y < y1; y++) {
			const l = o(x0 - 1, y);
			const r = o(x1, y);
			across += apartOf(l, r) / (y1 - y0);
			down += (apartOf(l, o(x0 - 1, y0)) + apartOf(r, o(x1, y0))) / (y1 - y0);
		}
		for (let x = x0; x < x1; x++) {
			const t = o(x, y0 - 1);
			const u = o(x, y1);
			down += apartOf(t, u) / (x1 - x0);
			across += (apartOf(t, o(x0, y0 - 1)) + apartOf(u, o(x0, y1))) / (x1 - x0);
		}
		const byRow = across <= down;
		for (let y = y0; y < y1; y++) {
			for (let x = x0; x < x1; x++) {
				const [a, b, f] = byRow
					? [o(x0 - 1, y), o(x1, y), (x - x0 + 1) / (x1 - x0 + 1)]
					: [
							o(x, y0 - 1),
							o(x, y1),
							// (A name's letters, right under one, don't run up into it.)
							apartOf(o(x, y0 - 1), o(x, y1)) > UNLIKE
								? 0
								: (y - y0 + 1) / (y1 - y0 + 1),
						];
				for (let c = 0; c < 4; c++) {
					data[o(x, y) + c] = data[a + c]! + (data[b + c]! - data[a + c]!) * f;
				}
			}
		}
	}
	return { ...art, data };
};

// A big one, to be drawn whole: as tall as the small one on the jersey, at
// its own shape.
const decalOf = (art: KitArt, { drawn, at }: KitMark): Decal => {
	const [x0, y0, w, h] = drawn;
	const W = ART_W * art.scale;
	const data = new Uint8ClampedArray(w * h * 4);
	for (let y = 0; y < h; y++) {
		const o = ((y0 + y) * W + x0) * 4;
		data.set(art.data.subarray(o, o + w * 4), y * w * 4);
	}
	const scale = h / at[3];
	return {
		data,
		w,
		h,
		scale,
		x: at[0] + at[2] / 2 - w / scale / 2,
		y: at[1] - ART_JERSEY.y,
	};
};

export const portraitOf = (
	picture: KitArt,
	team: { jersey: string; trim: string },
) => {
	const big = picture.marks ?? [];
	const art = big.length > 0 ? withoutMarks(picture, big) : picture;
	const madeIn = madeInOf(art, ART_JERSEY);
	const laid = { data: laidNear(art), scale: art.scale };
	const trim = portraitTrimOf(art, laid, art.trim ?? team.trim);
	// (The neck's own trim painted over first, the marks by his neck are
	// told from the straps' own color - where they aren't in the color the
	// jersey is mostly made in, a maker's mark on them is still one.)
	const strap = strapColorOf(laid.data, art.scale, trim.neck);
	let painted = laid.data;
	let raw = art.data;
	const madeInRgb = madeIn ? rgbOf(madeIn) : undefined;
	const stripes = madeInRgb
		? pinstripesOf(laid.data, art.scale, madeInRgb)
		: undefined;
	if (stripes && madeInRgb) {
		painted = laid.data.slice();
		pinstripesOff(painted, art.scale, stripes, madeInRgb);
		raw = art.data.slice();
		pinstripesOff(raw, art.scale, stripes, madeInRgb);
	}
	if (strap) {
		painted = painted === laid.data ? laid.data.slice() : painted;
		neckPaintOff(painted, art.scale, trim.neck, strap);
	}
	const around = strap ? toHex(strap[0]!, strap[1]!, strap[2]!) : madeIn;
	const { data, decals } = around
		? marksOff(raw, painted, art.scale, around)
		: { data: painted.slice(), decals: [] };
	const body = madeIn ?? team.jersey;
	const legible = {
		arms: legibleBands(trim.arms, body),
		neck: legibleBands(trim.neck, body),
	};
	// (A trim all in the jersey's own color isn't drawn: what is printed on
	// the jersey - pinstripes - runs on to its edge. Marks keep as clear of
	// the edge.)
	const drawn = (bands: TrimBand[]) =>
		bands.length === 1 && apart(bands[0]!.color, body) < NEAR ? [] : bands;
	const shown = { arms: drawn(legible.arms), neck: drawn(legible.neck) };
	const clear = {
		arm: deepestOf(legible.arms) + MARK_ROOM,
		neck: deepestOf(legible.neck) + MARK_ROOM,
	};
	// (The widest first - the maker's swoosh - and none drawn over another:
	// one pushed in off the trim onto it is left off.)
	const marks: PlacedMark[] = [];
	const widest = [...decals, ...big.map((mark) => decalOf(picture, mark))].sort(
		(a, b) => b.w / b.scale - a.w / a.scale,
	);
	for (const decal of widest) {
		const box = placeMark(decal, clear);
		if (
			box &&
			!marks.some(
				(m) =>
					box.x < m.x + m.w &&
					m.x < box.x + box.w &&
					box.y < m.y + m.h &&
					m.y < box.y + box.h,
			)
		) {
			marks.push({ decal, ...box });
		}
	}
	return {
		pixels: portraitPixels(
			{ data, scale: art.scale },
			marks,
			stripes && madeInRgb ? portraitStripesOf(stripes, madeInRgb) : undefined,
		),
		madeIn: body,
		trim: shown,
	};
};
