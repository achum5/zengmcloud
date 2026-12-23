import {
	pen2d,
	canvasHere,
	clipsSmooth,
	type PicCanvas,
	type PicPen,
	workCanvas,
} from "./canvases.ts";
// DRAWN CUT TO SHAPES - what a canvas's own clip does, the same on every
// kind of canvas. A canvas's clip edges its cut one way on the page and
// another off it (a helper's heads came out rougher at the edges of the
// hair and the face), but filling and compositing come out the same on
// both: so what is drawn is drawn on a layer of its own, cut there to each
// of `cuts` (all of them: inside every one), and laid over `ctx`.
//
// `near` is a box round what is cut (in `ctx`'s own space: within `reach`
// of x, y) - nothing outside it is drawn. `draw` draws with `g` as it would
// with `ctx`: `g` has `ctx`'s place and scale, and its lines, colors and
// see-through.

type Layer = {
	canvas: OffscreenCanvas | PicCanvas;
	g: PicPen;
};

export type Cut = Path2D | readonly [Path2D, "nonzero" | "evenodd"];

// (One a level deep - a cut drawn inside another is drawn on the next.)
const layers: Layer[] = [];
let depth = 0;

const layerAt = (i: number): Layer | undefined => {
	let layer = layers[i];
	if (!layer) {
		const canvas = canvasHere() ? workCanvas(1, 1) : undefined;
		const g = canvas && pen2d(canvas, { willReadFrequently: true });
		if (!canvas || !g) {
			return undefined;
		}
		layer = { canvas, g };
		layers[i] = layer;
	}
	return layer;
};

export const cutTo = (
	ctx: PicPen,
	cuts: readonly Cut[],
	near: { x: number; y: number; reach: number },
	draw: (g: PicPen) => void,
): void => {
	const m = ctx.getTransform();
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (const sx of [-1, 1]) {
		for (const sy of [-1, 1]) {
			const u = near.x + sx * near.reach;
			const v = near.y + sy * near.reach;
			const x = m.a * u + m.c * v + m.e;
			const y = m.b * u + m.d * v + m.f;
			x0 = Math.min(x0, x);
			y0 = Math.min(y0, y);
			x1 = Math.max(x1, x);
			y1 = Math.max(y1, y);
		}
	}
	const X0 = Math.max(0, Math.floor(x0) - 1);
	const Y0 = Math.max(0, Math.floor(y0) - 1);
	const X1 = Math.min(ctx.canvas.width, Math.ceil(x1) + 1);
	const Y1 = Math.min(ctx.canvas.height, Math.ceil(y1) + 1);
	const w = X1 - X0;
	const h = Y1 - Y0;
	if (!(w > 0 && h > 0)) {
		return;
	}
	const layer = layerAt(depth);
	if (!layer) {
		return;
	}
	const { canvas, g } = layer;
	if (canvas.width < w || canvas.height < h) {
		canvas.width = Math.max(canvas.width, w);
		canvas.height = Math.max(canvas.height, h);
	}
	g.setTransform(1, 0, 0, 1, 0, 0);
	g.globalAlpha = 1;
	g.globalCompositeOperation = "source-over";
	g.clearRect(0, 0, w, h);
	g.setTransform(m.a, m.b, m.c, m.d, m.e - X0, m.f - Y0);
	g.globalAlpha = ctx.globalAlpha;
	g.fillStyle = ctx.fillStyle;
	g.strokeStyle = ctx.strokeStyle;
	g.lineWidth = ctx.lineWidth;
	g.lineJoin = ctx.lineJoin;
	g.lineCap = ctx.lineCap;
	g.miterLimit = ctx.miterLimit;
	depth++;
	try {
		draw(g);
	} finally {
		depth--;
	}
	g.globalAlpha = 1;
	g.globalCompositeOperation = "destination-in";
	g.fillStyle = "#000";
	for (const cut of cuts) {
		if (cut instanceof Path2D) {
			g.fill(cut);
		} else {
			g.fill(cut[0], cut[1]);
		}
	}
	g.globalCompositeOperation = "source-over";
	ctx.save();
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.globalAlpha = 1;
	ctx.globalCompositeOperation = "source-over";
	ctx.drawImage(canvas, 0, 0, w, h, X0, Y0, w, h);
	ctx.restore();
};

// PAINTING CUT TO A BOX OR A SHAPE - a board's ad to its board, a ball's
// seams to the ball, a fan to his cell - as a canvas's own clip cuts it,
// the same on every kind of canvas: so a picture is painted alike on the
// page and off it (the court on a thread of its own, see courtThread.ts).
//
// The canvas's own clip where it edges it smooth: every page canvas, and
// Safari's OffscreenCanvas - and where the cut runs along whole pixels (a
// box square to the canvas, its corners on pixels), as every pixel of it
// is wholly in or out on any canvas. Where neither - Chrome's
// OffscreenCanvas cuts a clip hard, a pixel in or out - painted on a layer
// of its own, cut there by filling the shape over it (its edge as smooth
// as any fill's) and laid over the canvas: as the clip does it.
//
// `draw` paints with `g` as it would with `ctx` inside the clip: the same
// place and scale, and all of the pen's settings (colors, lines, lettering,
// see-through, shadows) - laying over what is there (on the layer, as the
// layer is laid over the canvas).

// A box, in the pen's own space.
export type Box = { x: number; y: number; w: number; h: number };
// What a painting is cut to: a box, or a shape (and a box round it, and which
// of it is inside, where not as a fill has it).
export type CutShape =
	| Box
	| { shape: Path2D; box: Box; rule?: "nonzero" | "evenodd" };

const isBox = (c: CutShape): c is Box => !("shape" in c);

// (A level deep each, the layers of each kind of pen: read back often or
// not - the layer painted on as the canvas under it is.)
const paintLayers: { read: Layer[]; plain: Layer[] } = { read: [], plain: [] };
let paintDepth = 0;
const paintLayerAt = (i: number, read: boolean): Layer | undefined => {
	const pool = read ? paintLayers.read : paintLayers.plain;
	let layer = pool[i];
	if (!layer) {
		const canvas = workCanvas(1, 1);
		const g = pen2d(canvas, read ? { willReadFrequently: true } : undefined);
		if (!g) {
			return undefined;
		}
		layer = { canvas, g };
		pool[i] = layer;
	}
	return layer;
};

const DITHER = 16;

// (Whether a box falls on whole pixels of the canvas: square to it, every
// corner on a pixel's.)
const NEAR_WHOLE = 1e-6;
const onWholePixels = (m: DOMMatrix, b: Box): boolean => {
	if (m.b !== 0 || m.c !== 0) {
		return false;
	}
	const whole = (v: number) => Math.abs(v - Math.round(v)) < NEAR_WHOLE;
	return (
		whole(m.a * b.x + m.e) &&
		whole(m.a * (b.x + b.w) + m.e) &&
		whole(m.d * b.y + m.f) &&
		whole(m.d * (b.y + b.h) + m.f)
	);
};

// (The pen's settings, all of them, from one pen to another.)
const settingsTo = (g: PicPen, ctx: PicPen) => {
	g.globalAlpha = ctx.globalAlpha;
	g.fillStyle = ctx.fillStyle;
	g.strokeStyle = ctx.strokeStyle;
	g.lineWidth = ctx.lineWidth;
	g.lineJoin = ctx.lineJoin;
	g.lineCap = ctx.lineCap;
	g.miterLimit = ctx.miterLimit;
	g.setLineDash(ctx.getLineDash());
	g.lineDashOffset = ctx.lineDashOffset;
	g.font = ctx.font;
	g.textAlign = ctx.textAlign;
	g.textBaseline = ctx.textBaseline;
	g.direction = ctx.direction;
	g.imageSmoothingEnabled = ctx.imageSmoothingEnabled;
	g.imageSmoothingQuality = ctx.imageSmoothingQuality;
	g.shadowColor = ctx.shadowColor;
	g.shadowBlur = ctx.shadowBlur;
	g.shadowOffsetX = ctx.shadowOffsetX;
	g.shadowOffsetY = ctx.shadowOffsetY;
	if ("filter" in ctx) {
		g.filter = ctx.filter;
	}
};

export const cutPaint = (
	ctx: PicPen,
	cut: CutShape,
	draw: (g: PicPen) => void,
): void => {
	const smooth = clipsSmooth(ctx.canvas);
	const m = smooth ? undefined : ctx.getTransform();
	if (!m || (isBox(cut) && onWholePixels(m, cut))) {
		ctx.save();
		if (isBox(cut)) {
			ctx.beginPath();
			ctx.rect(cut.x, cut.y, cut.w, cut.h);
			ctx.clip();
		} else {
			ctx.clip(cut.shape, cut.rule);
		}
		try {
			draw(ctx);
		} finally {
			ctx.restore();
		}
		return;
	}
	// (The box on the canvas, in whole pixels.)
	const box = isBox(cut) ? cut : cut.box;
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (const u of [box.x, box.x + box.w]) {
		for (const v of [box.y, box.y + box.h]) {
			const x = m.a * u + m.c * v + m.e;
			const y = m.b * u + m.d * v + m.f;
			x0 = Math.min(x0, x);
			y0 = Math.min(y0, y);
			x1 = Math.max(x1, x);
			y1 = Math.max(y1, y);
		}
	}
	// (On the layer each pixel is where it is on the canvas, as far as a
	// gradient's dither goes - its pattern a few pixels across.)
	const X0 = Math.max(0, Math.floor(x0 / DITHER) * DITHER);
	const Y0 = Math.max(0, Math.floor(y0 / DITHER) * DITHER);
	const X1 = Math.min(ctx.canvas.width, Math.ceil(x1));
	const Y1 = Math.min(ctx.canvas.height, Math.ceil(y1));
	const w = X1 - X0;
	const h = Y1 - Y0;
	if (!(w > 0 && h > 0)) {
		return;
	}
	const read =
		(
			ctx as { getContextAttributes?: () => { willReadFrequently?: boolean } }
		).getContextAttributes?.().willReadFrequently === true;
	const layer = paintLayerAt(paintDepth, read);
	if (!layer) {
		return;
	}
	const { canvas, g } = layer;
	if (canvas.width < w || canvas.height < h) {
		canvas.width = Math.max(canvas.width, w);
		canvas.height = Math.max(canvas.height, h);
	}
	g.setTransform(1, 0, 0, 1, 0, 0);
	g.globalAlpha = 1;
	g.globalCompositeOperation = "source-over";
	g.clearRect(0, 0, w, h);
	g.setTransform(m.a, m.b, m.c, m.d, m.e - X0, m.f - Y0);
	settingsTo(g, ctx);
	g.globalCompositeOperation = "source-over";
	g.beginPath();
	paintDepth++;
	try {
		draw(g);
	} finally {
		paintDepth--;
	}
	// Cut to it: only what is inside the shape kept, its edge part in.
	g.setTransform(m.a, m.b, m.c, m.d, m.e - X0, m.f - Y0);
	g.globalAlpha = 1;
	g.globalCompositeOperation = "destination-in";
	g.shadowColor = "transparent";
	g.shadowBlur = 0;
	if ("filter" in g) {
		g.filter = "none";
	}
	g.fillStyle = "#000";
	if (isBox(cut)) {
		g.fillRect(cut.x, cut.y, cut.w, cut.h);
	} else {
		g.fill(cut.shape, cut.rule);
	}
	g.setTransform(1, 0, 0, 1, 0, 0);
	g.globalCompositeOperation = "source-over";
	ctx.save();
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.globalAlpha = 1;
	ctx.globalCompositeOperation = "source-over";
	ctx.shadowColor = "transparent";
	ctx.shadowBlur = 0;
	if ("filter" in ctx) {
		ctx.filter = "none";
	}
	ctx.imageSmoothingEnabled = false;
	ctx.drawImage(canvas, 0, 0, w, h, X0, Y0, w, h);
	ctx.restore();
};
