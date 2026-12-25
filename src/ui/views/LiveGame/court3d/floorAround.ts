import { type PicCanvas, makeCanvas, pen2d } from "./canvases.ts";
import type { CourtPicture } from "./courtTexture.ts";

// THE FLOOR ROUND THE COURT'S PICTURE, out to the foot of the stands all
// round (see arena.ts FLOOR_EDGE): each side of the picture carried straight
// on out, the color along its edge where it is - a floor green along the
// far side and wood behind the baskets has the green carried on out to the
// far stands and the wood out to the end stands, not one color stood for
// the whole floor - and round each corner from the one side's into the
// other's. And the floor a little darker toward the foot of the stands, as
// the light on it falls away under them (see floorShade): run into them,
// not cut off at them.

type RGB = [number, number, number];
export type FloorRect = { x0: number; y0: number; x1: number; y1: number };

// So many pixels a foot: the edge's colors, smoothed (see SMOOTH_FT), change
// no faster than this.
export const AROUND_PX = 4;
// Inside the picture's edge, the band read (feet in from it): past its very
// edge - a border line, a jpeg's ringing - and no further in than the apron
// it carries out.
const BAND_FROM = 0.1;
const BAND_TO = 0.6;
// Along each side, the middle of so many feet of it: the grain of the wood,
// a thin line run out to the edge.
const SMOOTH_FT = 1;
// The colors a side is mostly - each as much as this share of it at the
// least, the rest of it (lettering, a logo cut off by the picture's edge)
// taken for the side's own color either side of it - and never in a stretch
// shorter than this (feet).
const MAJOR = 0.2;
const MIN_RUN_FT = 4;
// Two colors no further apart than this in any of red, green and blue: one
// color (the wood's grain, a picture's shading).
const SAME = 40;

// [far, near, left end, right end]: each side's colors, a cell each
// (1 / AROUND_PX feet) along it - far and near from the left end to the
// right, the ends from the far side to the near.
export type Sides = [RGB[], RGB[], RGB[], RGB[]];

const median = (a: number[]) => a.sort((x, y) => x - y)[a.length >> 1]!;

// A band of the picture's edge (`w` x `h` px, RGBA), in `cells` cells along
// it (across it if `alongX`, down it if not): the middle color of each - of
// what of it is there (undefined if none of it is: a picture laid short of
// the frame).
export const bandCells = (
	data: Uint8ClampedArray,
	w: number,
	h: number,
	alongX: boolean,
	cells: number,
): (RGB | undefined)[] => {
	const long = alongX ? w : h;
	const out: (RGB | undefined)[] = [];
	for (let c = 0; c < cells; c++) {
		const from = Math.floor((c * long) / cells);
		const to = Math.max(from + 1, Math.floor(((c + 1) * long) / cells));
		const r: number[] = [];
		const g: number[] = [];
		const b: number[] = [];
		for (let i = from; i < to && i < long; i++) {
			for (let j = 0; j < (alongX ? h : w); j++) {
				const k = ((alongX ? j * w + i : i * w + j) * 4) | 0;
				if (data[k + 3]! > 200) {
					r.push(data[k]!);
					g.push(data[k + 1]!);
					b.push(data[k + 2]!);
				}
			}
		}
		out.push(r.length > 0 ? [median(r), median(g), median(b)] : undefined);
	}
	return out;
};

// A side's cells smoothed along it (see SMOOTH_FT): each the middle of those
// either side of it - a hole filled from them, or, if they are all holes,
// the nearest that isn't. Undefined if the whole side is.
export const smoothSide = (
	cells: (RGB | undefined)[],
	win = Math.round(SMOOTH_FT * AROUND_PX),
): RGB[] | undefined => {
	if (!cells.some(Boolean)) {
		return undefined;
	}
	const half = Math.max(0, Math.floor(win / 2));
	const out: RGB[] = [];
	for (let i = 0; i < cells.length; i++) {
		const r: number[] = [];
		const g: number[] = [];
		const b: number[] = [];
		for (
			let j = Math.max(0, i - half);
			j <= Math.min(cells.length - 1, i + half);
			j++
		) {
			const c = cells[j];
			if (c) {
				r.push(c[0]);
				g.push(c[1]);
				b.push(c[2]);
			}
		}
		if (r.length > 0) {
			out.push([median(r), median(g), median(b)]);
		} else {
			let near: RGB | undefined;
			for (let d = 1; !near; d++) {
				near = cells[i - d] ?? cells[i + d];
			}
			out.push(near);
		}
	}
	return out;
};

// A side cut down to the colors it is mostly (see MAJOR, MIN_RUN_FT): each
// stretch of it one color all along - the middle of its own colors - where
// it changes, changing.
export const cleanSide = (cells: RGB[], px = AROUND_PX): RGB[] => {
	if (cells.length === 0) {
		return cells;
	}
	// Its colors.
	const groups: { of: RGB; sum: RGB; n: number }[] = [];
	const label = cells.map((c) => {
		let k = groups.findIndex((g) =>
			g.of.every((v, i) => Math.abs(v - c[i]!) <= SAME),
		);
		if (k < 0) {
			groups.push({ of: c, sum: [0, 0, 0], n: 0 });
			k = groups.length - 1;
		}
		const g = groups[k]!;
		g.sum = [g.sum[0] + c[0], g.sum[1] + c[1], g.sum[2] + c[2]];
		g.n += 1;
		return k;
	});
	// The ones it is mostly (or, if none is, the one it is most).
	const major = new Set(
		groups.flatMap((g, k) => (g.n >= MAJOR * cells.length ? [k] : [])),
	);
	if (major.size === 0) {
		major.add(groups.indexOf(groups.reduce((a, b) => (b.n > a.n ? b : a))));
	}
	const lab = label.map((k, i) => {
		if (major.has(k)) {
			return k;
		}
		for (let d = 1; ; d++) {
			for (const j of [i - d, i + d]) {
				const l = label[j];
				if (l !== undefined && major.has(l)) {
					return l;
				}
			}
		}
	});
	// No stretch too short: the shortest each time taken in by the longer
	// stretch beside it.
	const minRun = Math.max(1, Math.round(MIN_RUN_FT * px));
	for (;;) {
		const runs: { from: number; to: number; k: number }[] = [];
		for (let i = 0; i < lab.length; i++) {
			const last = runs.at(-1);
			if (last && last.k === lab[i]) {
				last.to = i + 1;
			} else {
				runs.push({ from: i, to: i + 1, k: lab[i]! });
			}
		}
		if (runs.length < 2) {
			break;
		}
		const len = (r: { from: number; to: number }) => r.to - r.from;
		const shortest = runs.reduce((a, b) => (len(b) < len(a) ? b : a));
		if (len(shortest) >= minRun) {
			break;
		}
		const at = runs.indexOf(shortest);
		const before = runs[at - 1];
		const after = runs[at + 1];
		const into =
			before && (!after || len(before) >= len(after)) ? before : after!;
		lab.fill(into.k, shortest.from, shortest.to);
	}
	return lab.map((k) => {
		const g = groups[k]!;
		return [g.sum[0] / g.n, g.sum[1] / g.n, g.sum[2] / g.n] as RGB;
	});
};

const smooth01 = (t: number) => t * t * (3 - 2 * t);

// WHERE THE COURT ENDS AND THE BUILDING'S OWN FLOOR BEGINS (a black floor under
// the chairs, Thompson-Boling's): so many feet past the sidelines, past the
// baselines, and its color from there out to the stands. (None: the court's
// own edge is carried all the way out.)
export type OwnFloor = { side: number; end: number; color: string };
const COURT = { w: 94, h: 50 };
export const onOwnFloor = (x: number, y: number, own: OwnFloor) =>
	x < -own.end ||
	x > COURT.w + own.end ||
	y < -own.side ||
	y > COURT.h + own.side;

// The floor round the picture `pic` (feet), over all of `rect`, `px` pixels
// a foot, into `out` (RGBA): each point past one side of the picture that
// side's color across from it; past a corner, from the one side's color at
// the corner to the other's, by which way round the corner it is. (Under
// the picture too, so that it runs on into it at the picture's edge.)
export const paintAround = (
	out: Uint8ClampedArray,
	rect: FloorRect,
	pic: { x: number; y: number; w: number; h: number },
	sides: Sides,
	px = AROUND_PX,
	own?: OwnFloor,
) => {
	const dark =
		own &&
		([1, 3, 5].map((i) =>
			Number.parseInt(own.color.slice(i, i + 2), 16),
		) as RGB);
	const W = Math.round((rect.x1 - rect.x0) * px);
	const H = Math.round((rect.y1 - rect.y0) * px);
	const [far, near, left, right] = sides;
	const at = (side: RGB[], along: number) =>
		side[Math.min(side.length - 1, Math.max(0, Math.floor(along * px)))]!;
	const px0 = pic.x;
	const px1 = pic.x + pic.w;
	const py0 = pic.y;
	const py1 = pic.y + pic.h;
	for (let j = 0; j < H; j++) {
		const y = rect.y0 + (j + 0.5) / px;
		for (let i = 0; i < W; i++) {
			const x = rect.x0 + (i + 0.5) / px;
			const ox = x < px0 ? px0 - x : x > px1 ? x - px1 : 0;
			const oy = y < py0 ? py0 - y : y > py1 ? y - py1 : 0;
			let c: RGB;
			if (dark && onOwnFloor(x, y, own)) {
				c = dark;
			} else if (ox > 0 && oy > 0) {
				// Round a corner: from the end's color (straight out past the
				// end) to the side's (straight out past the side).
				const end = x < px0 ? left : right;
				const side = y < py0 ? far : near;
				const a = at(end, y < py0 ? 0 : pic.h);
				const b = at(side, x < px0 ? 0 : pic.w);
				const t = smooth01(Math.atan2(oy, ox) / (Math.PI / 2));
				c = [
					a[0] + (b[0] - a[0]) * t,
					a[1] + (b[1] - a[1]) * t,
					a[2] + (b[2] - a[2]) * t,
				];
			} else if (ox > 0) {
				c = at(x < px0 ? left : right, y - py0);
			} else if (oy > 0) {
				c = at(y < py0 ? far : near, x - px0);
			} else {
				// Under the picture: the nearest side's.
				const d = [x - px0, px1 - x, y - py0, py1 - y];
				const k = d.indexOf(Math.min(...d));
				c =
					k === 0
						? at(left, y - py0)
						: k === 1
							? at(right, y - py0)
							: k === 2
								? at(far, x - px0)
								: at(near, x - px0);
			}
			const o = (j * W + i) * 4;
			out[o] = c[0];
			out[o + 1] = c[1];
			out[o + 2] = c[2];
			out[o + 3] = 255;
		}
	}
};

const hex = (c: RGB) =>
	`#${c.map((v) => Math.round(v).toString(16).padStart(2, "0")).join("")}`;

// The floor round the court, as a picture over all of `rect` (AROUND_PX a
// foot): the court picture's own sides carried out if `fromPicture` (a floor
// picture - its edge is the floor's own), or else the one color `apron`
// (the 2D court's frame, all that color - its sideline sponsors aren't
// carried out). And the color along the ends, for what is painted on the
// floor behind the baskets. Undefined if the picture can't be read back.
export type FloorAround = {
	canvas: PicCanvas;
	rect: FloorRect;
	ends: string;
	// What of it the court's picture doesn't cover (see ringStrips) - none
	// if it is all the one color.
	strips: Strip[];
};
export const floorAround = (
	rect: FloorRect,
	apron: string,
	pic?: CourtPicture,
	own?: OwnFloor,
): FloorAround | undefined => {
	const W = Math.round((rect.x1 - rect.x0) * AROUND_PX);
	const H = Math.round((rect.y1 - rect.y0) * AROUND_PX);
	const canvas = makeCanvas();
	canvas.width = W;
	canvas.height = H;
	const g = pen2d(canvas);
	if (!g) {
		return undefined;
	}
	if (!pic) {
		g.fillStyle = own?.color ?? apron;
		g.fillRect(0, 0, W, H);
		if (!own) {
			return { canvas, rect, ends: apron, strips: [] };
		}
		// (The apron's color on it as far as the court goes.)
		const court = {
			x0: -own.end,
			y0: -own.side,
			x1: COURT.w + own.end,
			y1: COURT.h + own.side,
		};
		g.fillStyle = apron;
		g.fillRect(
			(court.x0 - rect.x0) * AROUND_PX,
			(court.y0 - rect.y0) * AROUND_PX,
			(court.x1 - court.x0) * AROUND_PX,
			(court.y1 - court.y0) * AROUND_PX,
		);
		return {
			canvas,
			rect,
			ends: apron,
			strips: ringStrips(canvas, rect, AROUND_PX, court),
		};
	}
	const sides = readSides(pic);
	if (!sides) {
		return undefined;
	}
	const img = g.createImageData(W, H);
	paintAround(img.data, rect, pic, sides, AROUND_PX, own);
	g.putImageData(img, 0, 0);
	return {
		canvas,
		rect,
		strips: ringStrips(canvas, rect, AROUND_PX, {
			x0: pic.x,
			y0: pic.y,
			x1: pic.x + pic.w,
			y1: pic.y + pic.h,
		}),
		ends: hex(
			[0, 1, 2].map((k) =>
				median([...sides[2], ...sides[3]].map((c) => c[k]!)),
			) as RGB,
		),
	};
};

// The picture's four sides (see Sides) - undefined if it can't be read back
// (a picture from a site that won't let it be), or has no edge at all.
const readSides = (pic: CourtPicture): Sides | undefined => {
	const { canvas } = pic;
	const w = canvas.width;
	const h = canvas.height;
	const ppf = w / pic.w;
	const b0 = Math.max(1, Math.round(ppf * BAND_FROM));
	const b1 = Math.max(b0 + 2, Math.round(ppf * BAND_TO));
	const along = Math.max(1, Math.round(pic.w * AROUND_PX));
	const down = Math.max(1, Math.round(pic.h * AROUND_PX));
	try {
		const g = pen2d(canvas, { willReadFrequently: true });
		if (!g) {
			return undefined;
		}
		const band = (x: number, y: number, bw: number, bh: number) =>
			g.getImageData(x, y, bw, bh).data;
		const sides = [
			bandCells(band(0, b0, w, b1 - b0), w, b1 - b0, true, along),
			bandCells(band(0, h - b1, w, b1 - b0), w, b1 - b0, true, along),
			bandCells(band(b0, 0, b1 - b0, h), b1 - b0, h, false, down),
			bandCells(band(w - b1, 0, b1 - b0, h), b1 - b0, h, false, down),
		].map((cells) => {
			const side = smoothSide(cells);
			return side && cleanSide(side);
		});
		const any = sides.find(Boolean);
		if (!any) {
			return undefined;
		}
		// (A side with nothing on it: the others' color.)
		const all = sides.flatMap((s) => s ?? []);
		const mid = [0, 1, 2].map((k) => median(all.map((c) => c[k]!))) as RGB;
		return sides.map(
			(s, i) => s ?? new Array<RGB>(i < 2 ? along : down).fill(mid),
		) as Sides;
	} catch {
		return undefined;
	}
};

// THE FLOOR DARKENED TOWARD THE FOOT OF THE STANDS, over all of `rect`: as
// much as SHADE right at them, none SHADE_FT out from them - the stands
// round at the corners `corner` feet (as the bowl's are). A picture of
// black to lay over the floor and the court, how dark in its alpha (a few
// pixels a foot - it is smooth). Made once for each rounding.
const SHADE = 0.32;
const SHADE_FT = 3;
const SHADE_PX = 2;
export const shadeAlpha = (
	x: number,
	y: number,
	rect: FloorRect,
	corner: number,
) => {
	// How far in from the edge of the rounded rectangle.
	const cx = (rect.x0 + rect.x1) / 2;
	const cy = (rect.y0 + rect.y1) / 2;
	const qx = Math.abs(x - cx) - ((rect.x1 - rect.x0) / 2 - corner);
	const qy = Math.abs(y - cy) - ((rect.y1 - rect.y0) / 2 - corner);
	const outside =
		Math.hypot(Math.max(qx, 0), Math.max(qy, 0)) +
		Math.min(Math.max(qx, qy), 0) -
		corner;
	const t = Math.min(1, Math.max(0, -outside / SHADE_FT));
	return SHADE * (1 - t) ** 2;
};
export type FloorShade = { canvas: PicCanvas; strips: Strip[] };
const shades = new Map<string, FloorShade>();
export const floorShade = (
	rect: FloorRect,
	corner: number,
): FloorShade | undefined => {
	const key = `${rect.x0},${rect.y0},${rect.x1},${rect.y1},${corner}`;
	const made = shades.get(key);
	if (made) {
		return made;
	}
	const W = Math.round((rect.x1 - rect.x0) * SHADE_PX);
	const H = Math.round((rect.y1 - rect.y0) * SHADE_PX);
	const canvas = makeCanvas();
	canvas.width = W;
	canvas.height = H;
	const g = pen2d(canvas);
	if (!g) {
		return undefined;
	}
	const img = g.createImageData(W, H);
	for (let j = 0; j < H; j++) {
		for (let i = 0; i < W; i++) {
			const a = shadeAlpha(
				rect.x0 + (i + 0.5) / SHADE_PX,
				rect.y0 + (j + 0.5) / SHADE_PX,
				rect,
				corner,
			);
			img.data[(j * W + i) * 4 + 3] = Math.round(a * 255);
		}
	}
	g.putImageData(img, 0, 0);
	// (Round a corner it reaches in further: across from the middle of it.)
	const inset =
		Math.max(SHADE_FT, corner - (corner - SHADE_FT) * Math.SQRT1_2) + 0.5;
	const shade = {
		canvas,
		strips: ringStrips(canvas, rect, SHADE_PX, {
			x0: rect.x0 + inset,
			y0: rect.y0 + inset,
			x1: rect.x1 - inset,
			y1: rect.y1 - inset,
		}),
	};
	shades.set(key, shade);
	return shade;
};

// A picture over all of `rect` (`px` pixels a foot) cut into the four
// strips of it outside `inner` - all of it that is ever seen of the floor
// round the court, or of the shade toward the stands - for the page's own
// drawing, which lays a picture down a piece at a time: no pieces where the
// court's picture goes over it anyway. (A pixel into `inner` each, so no
// seam shows along it.)
export type Strip = {
	x: number;
	y: number;
	w: number;
	h: number;
	canvas: PicCanvas;
};
export const ringStrips = (
	canvas: PicCanvas,
	rect: FloorRect,
	px: number,
	inner: FloorRect,
): Strip[] => {
	const W = canvas.width;
	const H = canvas.height;
	const ix = (x: number) =>
		Math.min(W, Math.max(0, Math.round((x - rect.x0) * px)));
	const iy = (y: number) =>
		Math.min(H, Math.max(0, Math.round((y - rect.y0) * px)));
	const i0 = Math.min(W, ix(inner.x0) + 1);
	const i1 = Math.max(0, ix(inner.x1) - 1);
	const j0 = Math.min(H, iy(inner.y0) + 1);
	const j1 = Math.max(0, iy(inner.y1) - 1);
	const out: Strip[] = [];
	for (const [sx, sy, sw, sh] of [
		[0, 0, W, j0],
		[0, j1, W, H - j1],
		[0, j0, i0, j1 - j0],
		[i1, j0, W - i1, j1 - j0],
	] as const) {
		if (sw < 1 || sh < 1) {
			continue;
		}
		const c = makeCanvas();
		c.width = sw;
		c.height = sh;
		pen2d(c)?.drawImage(canvas, sx, sy, sw, sh, 0, 0, sw, sh);
		out.push({
			x: rect.x0 + sx / px,
			y: rect.y0 + sy / px,
			w: sw / px,
			h: sh / px,
			canvas: c,
		});
	}
	return out;
};

// The floor's outline: round the rectangle, its corners rounded `corner`
// feet, `steps` points to each corner's curve.
export const floorRing = (
	rect: FloorRect,
	corner: number,
	steps = corner > 0 ? 6 : 0,
): { x: number; y: number; z: number }[] => {
	const { x0, y0, x1, y1 } = rect;
	const corners: [number, number, number][] = [
		[x1 - corner, y0 + corner, -Math.PI / 2],
		[x1 - corner, y1 - corner, 0],
		[x0 + corner, y1 - corner, Math.PI / 2],
		[x0 + corner, y0 + corner, Math.PI],
	];
	const ring: { x: number; y: number; z: number }[] = [];
	for (const [cx, cy, a0] of corners) {
		for (let k = 0; k <= steps; k++) {
			const a = a0 + (k / Math.max(1, steps)) * (Math.PI / 2);
			ring.push({
				x: cx + Math.cos(a) * corner,
				y: cy + Math.sin(a) * corner,
				z: 0,
			});
		}
	}
	return ring;
};
