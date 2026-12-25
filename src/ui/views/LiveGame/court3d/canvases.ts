import { display, type FaceConfig } from "facesjs";
import { letGoOf } from "./letGo.ts";
import { canvasBytes, holdSize, pictureBytes } from "./held.ts";

// CANVASES WITH OR WITHOUT A PAGE. Every picture the 3D paints - the floor
// and what is round it, the building and its crowd, faces, kits and their
// lettering, the boards and the clocks - is painted by the same code on the
// page and where there is no page: so that the court can be moved off the
// page's one thread (the phone overhaul's step 4: the court in a worker of
// its own, where the page's clean-ups and React can't hold up a frame).
// On the page, on the page's own canvases, as ever; off it, on an
// OffscreenCanvas.
//
// Not an OffscreenCanvas on the page as well: the two paint the same pixels
// in Safari (and in a worker as on the page - measured, every kind of
// stroke, fill, text and picture), but Chrome edges a clip smooth only on
// a page canvas - an OffscreenCanvas's is cut hard, a pixel in or out (a
// board's ad, a banner's medallion: see paintAd). So a picture with a clip
// in it would be painted off the page in Chrome with rougher edges than on
// it: so every picture's clip is cut as cut.ts cutPaint cuts it.
//
// And the pictures painted from: fetched and made pixels where there is no
// page as well (loadSource, fetchSource). Only a drawing in SVG - a face
// faces.js draws, a court drawn in the Court editor - has to be made pixels
// by the page (svgSource): there is nothing else in a browser that can.
//
// (The 3D's own picture on the page - the canvas the game is drawn on - and
// the score bug, the captions and the rest of what is laid over it are the
// page's, and stay so: see resolution.ts, Overlays.tsx.)

// A canvas a picture is painted on, and what it is painted with.
export type PicCanvas = OffscreenCanvas | HTMLCanvasElement;
export type PicPen =
	| OffscreenCanvasRenderingContext2D
	| CanvasRenderingContext2D;
// Anything a picture is drawn from, or sent the card from.
export type PicSource = PicCanvas | ImageBitmap | HTMLImageElement;

// (Asked once of each kind of OffscreenCanvas there is - a test's stand-in
// is asked again.)
let askedOf: unknown = null;
let offscreen = false;
const offscreenHere = (): boolean => {
	const Made =
		typeof OffscreenCanvas === "undefined" ? undefined : OffscreenCanvas;
	if (Made !== askedOf) {
		askedOf = Made;
		try {
			offscreen =
				Made !== undefined && new Made(1, 1).getContext("2d") !== null;
		} catch {
			offscreen = false;
		}
	}
	return offscreen;
};

// Whether there is anything here to paint on at all.
export const canvasHere = (): boolean =>
	offscreenHere() || typeof document !== "undefined";

// A canvas w x h to paint a picture on (as big as a page's new canvas, if
// not said).
export const makeCanvas = (w = 300, h = 150): PicCanvas => {
	if (typeof document === "undefined") {
		return new OffscreenCanvas(w, h);
	}
	const c = document.createElement("canvas");
	c.width = w;
	c.height = h;
	return c;
};

// A canvas only worked on - filled, laid over, read - never clipped or seen
// as it is (a layer cut to shapes, see cut.ts; the ball's scratch, see
// gameBall.ts): an OffscreenCanvas wherever there is one, the page or not,
// as it paints the same there as a page canvas and is no part of the page.
export const workCanvas = (w = 300, h = 150): PicCanvas =>
	offscreenHere() ? new OffscreenCanvas(w, h) : makeCanvas(w, h);

// What it is painted with (in plain memory, if it is to be read back often:
// `willReadFrequently`).
type PenHow = { willReadFrequently?: boolean };
export const pen2d = (c: PicCanvas, settings?: PenHow): PicPen | null => {
	// (Each kind's own "2d" - said as one, as the two can't be asked as one.)
	const pen = (c as HTMLCanvasElement).getContext(
		"2d",
		settings,
	) as PicPen | null;
	// (Its pixels counted, as big as it is: see held.ts.)
	if (pen) {
		holdSize("canvases", c, canvasBytes);
	}
	return pen;
};

// WHETHER A CANVAS OF THIS KIND EDGES A CLIP SMOOTH, as a page canvas does
// everywhere (and Safari's OffscreenCanvas too) - or cuts it hard, a pixel
// in or out (Chrome's OffscreenCanvas, on the page or off it). Asked once
// of each kind: a round clip's edge painted, and looked at for pixels part
// in. (Where it can't be asked, as it has always been taken: smooth.) See
// cut.ts cutPaint, which paints round it where it is hard.
const smoothOf = new Map<unknown, boolean>();
export const clipsSmooth = (c: PicCanvas): boolean => {
	const offscreen =
		typeof OffscreenCanvas !== "undefined" && c instanceof OffscreenCanvas;
	const kind = offscreen ? OffscreenCanvas : "page";
	let smooth = smoothOf.get(kind);
	if (smooth === undefined) {
		smooth = true;
		try {
			const t = offscreen ? new OffscreenCanvas(16, 16) : makeCanvas(16, 16);
			const g = pen2d(t);
			if (g) {
				g.beginPath();
				g.arc(8, 8, 5.3, 0, Math.PI * 2);
				g.clip();
				g.fillStyle = "#fff";
				g.fillRect(0, 0, 16, 16);
				const px = g.getImageData(0, 0, 16, 16).data;
				let part = 0;
				let whole = 0;
				for (let i = 3; i < px.length; i += 4) {
					part += px[i]! > 0 && px[i]! < 255 ? 1 : 0;
					whole += px[i] === 255 ? 1 : 0;
				}
				// (Hard: some of it in, none of it part in.)
				smooth = !(whole > 0 && part === 0);
			}
		} catch {
			smooth = true;
		}
		smoothOf.set(kind, smooth);
	}
	return smooth;
};

// A CANVAS FOR A GRAPHICS CARD OF ITS OWN (a context to bake on, say - not
// a picture): a page canvas on the page, as ever - an OffscreenCanvas's
// card only comes with Safari 17, and asking whether there is one costs a
// card - and an OffscreenCanvas where there is no page.
export const cardCanvas = (): PicCanvas =>
	typeof document !== "undefined"
		? document.createElement("canvas")
		: new OffscreenCanvas(1, 1);
// The card on either kind of canvas.
type CardHow = {
	alpha?: boolean;
	antialias?: boolean;
	depth?: boolean;
	stencil?: boolean;
	premultipliedAlpha?: boolean;
	preserveDrawingBuffer?: boolean;
	failIfMajorPerformanceCaveat?: boolean;
	powerPreference?: "default" | "high-performance" | "low-power";
};
export const gl2Of = (
	c: PicCanvas,
	attributes?: CardHow,
): WebGL2RenderingContext | null => {
	const gl = (c as HTMLCanvasElement).getContext(
		"webgl2",
		attributes,
	) as WebGL2RenderingContext | null;
	// (Its drawing's buffers counted, as big as the canvas is: see held.ts.)
	if (gl) {
		holdSize("buffers", c, drawingBytes(attributes));
	}
	return gl;
};
// WHAT A CARD'S DRAWING HOLDS, a pixel of the canvas: the picture drawn and
// the one shown (4 bytes each), its depth and stencil (4), and - smoothed -
// each pixel drawn 4 times over, color and depth, before it is made one.
const drawingBytes = (a: CardHow | undefined) => {
	const deep = a?.depth !== false || a?.stencil === true;
	const each =
		8 + (deep ? 4 : 0) + (a?.antialias !== false ? 4 * (deep ? 8 : 4) : 0);
	return (c: object) => (canvasBytes(c) / 4) * each;
};

// How many pixels a picture is across and down (an image's own, not as it
// is laid out on a page).
export const sourceSize = (p: PicSource): { w: number; h: number } =>
	"naturalWidth" in p
		? { w: p.naturalWidth, h: p.naturalHeight }
		: { w: p.width, h: p.height };

// A picture as a file (a PNG to save, a headshot for the page to show):
// null if it can't be made one.
export const blobOf = (
	c: PicCanvas,
	type = "image/png",
): Promise<Blob | null> =>
	"convertToBlob" in c
		? c.convertToBlob({ type }).catch(() => null)
		: new Promise((resolve) => {
				c.toBlob(resolve, type);
			});

// Whether a picture is a canvas (painted here) or one loaded.
export const isCanvas = (p: PicSource): p is PicCanvas => "getContext" in p;

// The page's own fonts, or a worker's: where a font fetched to paint with
// is put for every canvas here to have (undefined in a worker that has
// none - its pictures are lettered in the fonts every device has).
export const fontsHere = (): FontFaceSet | undefined =>
	typeof document !== "undefined"
		? document.fonts
		: (globalThis as { fonts?: FontFaceSet }).fonts;

// HOW A PICTURE IS FETCHED. `cors`: from another site, asked for with its
// leave to be read back (a logo, a school's own building's lightmap).
// `raw`: numbers rather than a picture's colors (a lightmap, the crowd's
// pictures) - its colors as they are in the file, not made the screen's.
// On the page the graphics card is told that as it is sent one
// (UNPACK_COLORSPACE_CONVERSION_WEBGL); a bitmap is made the way it is to
// be sent once and for all, so it is made so - and, as the card is sent
// an image, not premultiplied.
export type SourceHow = { cors?: boolean; raw?: boolean };
const bitmapHow = (
	how: SourceHow,
): { premultiplyAlpha: "none"; colorSpaceConversion?: "none" } => ({
	premultiplyAlpha: "none",
	...(how.raw ? { colorSpaceConversion: "none" } : {}),
});

const pageImage = (src: string, cors: boolean | undefined) => {
	const img = new Image();
	img.decoding = "async";
	if (cors) {
		img.crossOrigin = "anonymous";
	}
	img.src = src;
	// (Its pixels counted once in: see held.ts.)
	holdSize("pictures", img, pictureBytes);
	return img;
};
const counted = (b: ImageBitmap) => {
	holdSize("pictures", b, pictureBytes);
	return b;
};
const bitmapOf = async (src: string, how: SourceHow): Promise<ImageBitmap> => {
	const res = await fetch(src, {
		mode: how.cors ? "cors" : "same-origin",
		credentials: how.cors ? "omit" : "same-origin",
	});
	if (!res.ok) {
		throw new Error(`picture not there: ${res.status}`);
	}
	return counted(await createImageBitmap(await res.blob(), bitmapHow(how)));
};

// The picture at `src`, once it is in (it throws if it never comes in). On
// the page an image as it has always been; where there is no page, a
// bitmap.
export const loadSource = (
	src: string,
	how: SourceHow = {},
): Promise<PicSource> => {
	if (typeof Image === "undefined") {
		return bitmapOf(src, how);
	}
	const img = pageImage(src, how.cors);
	return new Promise<PicSource>((resolve, reject) => {
		img.onload = () => {
			resolve(img);
		};
		img.onerror = () => {
			reject(new Error("image failed"));
		};
	});
};

// The picture in a file already fetched.
export const blobSource = async (blob: Blob): Promise<PicSource> => {
	if (typeof Image === "undefined") {
		return counted(await createImageBitmap(blob, bitmapHow({})));
	}
	const url = URL.createObjectURL(blob);
	try {
		return await loadSource(url);
	} finally {
		URL.revokeObjectURL(url);
	}
};

// Once the picture is made pixels ready to draw - off the page's own
// thread, where it can be (a bitmap already is).
export const sourceDecoded = (p: PicSource): Promise<void> =>
	"decode" in p ? p.decode().catch(() => undefined) : Promise.resolve();

// A PICTURE ASKED FOR NOW AND LOOKED FOR EACH FRAME AFTER: `pic` undefined
// till it is in (or if it never comes in: `failed`); `decoded` once it is
// made pixels ready to draw, off the page's own thread where it can be;
// `drop` lets go of its pixels once the card has them (see letGo.ts).
export type Fetched = {
	readonly pic: PicSource | undefined;
	readonly failed: boolean;
	decoded: () => Promise<void>;
	drop: () => void;
};
export const fetchSource = (src: string, how: SourceHow = {}): Fetched => {
	if (typeof Image !== "undefined") {
		// (In as soon as the image says it is - not a turn later, when it
		// says so to whoever is listening.)
		const img = pageImage(src, how.cors);
		let failed = false;
		img.onerror = () => {
			failed = true;
		};
		return {
			get pic() {
				return img.complete && img.naturalWidth > 0 ? img : undefined;
			},
			get failed() {
				return failed;
			},
			decoded: () => img.decode().catch(() => undefined),
			drop: () => {
				letGoOf(img);
			},
		};
	}
	let pic: ImageBitmap | undefined;
	let failed = false;
	let dropped = false;
	const came = bitmapOf(src, how).then(
		(made) => {
			if (dropped) {
				made.close();
			} else {
				pic = made;
			}
		},
		() => {
			failed = true;
		},
	);
	return {
		get pic() {
			return pic;
		},
		get failed() {
			return failed;
		},
		decoded: () => came,
		drop: () => {
			dropped = true;
			pic?.close();
			pic = undefined;
		},
	};
};

// A DRAWING IN SVG MADE PIXELS: on the page only - nothing else in a
// browser draws SVG. (The court painting in a worker asks the page for the
// painting of it instead: see svgPainted.)
export const svgHere = (): boolean => typeof Image !== "undefined";
export const svgSource = async (svg: string): Promise<PicSource> => {
	if (!svgHere()) {
		throw new Error("an SVG drawing is made pixels on the page");
	}
	if (!svg.includes("xmlns=")) {
		svg = svg.replace("<svg", '<svg xmlns="http://www.w3.org/2000/svg"');
	}
	return blobSource(new Blob([svg], { type: "image/svg+xml;charset=utf-8" }));
};

// A DRAWING IN SVG PAINTED: on a new canvas w x h, from the box `from`
// ([x, y, w, h] - all of it, if not said) of the drawing, with the pen as
// asked (`smooth`: its smoothing's quality). On the page, as it always was
// painted; off it - the court on a thread of its own (see courtThread.ts),
// where nothing draws SVG - the page paints it the same way, and hands its
// pixels over (see svgBy): put on as they are, on a canvas with the pen as
// asked. As the canvas, and the pen to paint more on it with. (Pixels, not
// a picture handed over: with ImageBitmaps the page made of its canvases,
// the court there in Safari on Alex's iPhone, 12-14, had neither faces nor
// floor; pixels read back are only ever pixels.)
export type SvgPaint = {
	// The drawing - or a face, as faces.js draws it in the page (see
	// faceDrawn).
	svg: string | { face: FaceConfig; overrides: Record<string, unknown> };
	w: number;
	h: number;
	from?: readonly [number, number, number, number];
	smooth?: "low" | "medium" | "high";
	pen?: PenHow;
};
// (The painting itself done in a turn of its own, if asked: see
// betweenFrames.ts.)
type Turn = <T>(work: () => T) => Promise<T>;
const now: Turn = (work) => Promise.resolve(work());

// SVG DRAWINGS MADE PICTURES NO FASTER THAN THEY ARE PAINTED. Each is a
// picture as big as the drawing (a face's 400 x 600: about 1 MB) from the
// moment it is loaded till its painting's turn comes (see betweenFrames.ts)
// and it is let go of (see paintOn). The drawings are written and loaded
// without waiting on the frames, the painting only in the time the frames
// leave - so with little time left (a phone's 3D game just up, its every
// face and the heads' tiles asked for at once) the loading ran far ahead
// of the painting: 20-odd faces loaded and waiting at once, 20 MB of a
// phone's pictures (WebKit, 2026-12-21: what put the deploy's phone line
// over). So no more than LOADED_AHEAD are loaded and waiting at a time;
// the next is loaded once one of them is painted (or gave up). (One
// painted as soon as it is loaded - a crowd's face - waits on nothing.)
const LOADED_AHEAD = 3;
let loadedNow = 0;
const loadWaits: (() => void)[] = [];
// (A place among those loaded ahead, once there is one - and what gives it
// up, to the next in line.)
const loadedAhead = async (turn: Turn): Promise<() => void> => {
	if (turn === now) {
		return () => {};
	}
	if (loadedNow < LOADED_AHEAD) {
		loadedNow += 1;
	} else {
		await new Promise<void>((resolve) => {
			loadWaits.push(resolve);
		});
	}
	let given = false;
	return () => {
		if (given) {
			return;
		}
		given = true;
		const next = loadWaits.shift();
		if (next) {
			next();
		} else {
			loadedNow -= 1;
		}
	};
};
// (Off the page: who paints it - see courtThread.ts - handing over its
// pixels, read back.)
type Painter = (p: SvgPaint) => Promise<Uint8ClampedArray<ArrayBuffer>>;
let painter: Painter | undefined;
export const svgBy = (f: Painter | undefined) => {
	painter = f;
};
export const svgPainted = async (
	p: SvgPaint,
	turn: Turn = now,
): Promise<{ canvas: PicCanvas; pen: PicPen }> => {
	if (!svgHere() && painter) {
		const px = await painter(p);
		return turn(() => pixelsOn(px, p.w, p.h, p.pen));
	}
	const done = await loadedAhead(turn);
	try {
		const img = await svgSource(drawingOf(p));
		return await turn(() => paintOn(img, p));
	} finally {
		done();
	}
};
const drawingOf = (p: SvgPaint): string =>
	typeof p.svg === "string" ? p.svg : faceDrawn(p.svg.face, p.svg.overrides);

// A FACE AS FACES.JS DRAWS IT IN THE PAGE: laid out there out of sight (it
// measures its parts as it draws), its SVG as it wrote it, 400 x 600 - the
// page's own drawing (see faceSvg.ts for one written without a page, a
// player's head's: a few of its pixels a shade off this).
const faceDrawn = (
	face: FaceConfig,
	overrides: Record<string, unknown>,
): string => {
	const holder = document.createElement("div");
	holder.style.cssText =
		"position:fixed;left:-10000px;top:0;width:400px;height:600px;visibility:hidden;pointer-events:none";
	document.body.append(holder);
	try {
		display(holder, face, overrides as any);
		return holder.innerHTML
			.replace('width="100%"', 'width="400"')
			.replace('height="100%"', 'height="600"');
	} finally {
		holder.remove();
	}
};
const paintOn = (img: PicSource, p: SvgPaint) => {
	const canvas = makeCanvas(p.w, p.h);
	const pen = pen2d(canvas, p.pen)!;
	if (p.smooth) {
		pen.imageSmoothingQuality = p.smooth;
	}
	if (p.from) {
		const [x, y, w, h] = p.from;
		pen.drawImage(img, x, y, w, h, 0, 0, p.w, p.h);
	} else {
		pen.drawImage(img, 0, 0, p.w, p.h);
	}
	letGoOf(img);
	return { canvas, pen };
};
// Painted, and read back: its pixels - once the drawing is loaded (or
// asked of the page), and they in their turn.
export const svgPixelsSoon = async (
	p: SvgPaint,
	turn: Turn = now,
): Promise<{ px: Promise<Uint8ClampedArray<ArrayBuffer>> }> => {
	if (!svgHere() && painter) {
		return { px: painter(p) };
	}
	const done = await loadedAhead(turn);
	let img: PicSource;
	try {
		img = await svgSource(drawingOf(p));
	} catch (error) {
		done();
		throw error;
	}
	const px = turn(() => {
		const { canvas, pen } = paintOn(img, p);
		const read = pen.getImageData(0, 0, p.w, p.h).data;
		canvas.width = 0;
		canvas.height = 0;
		return read;
	});
	void px.then(done, done);
	return { px };
};
export const svgPixels = async (
	p: SvgPaint,
	turn: Turn = now,
): Promise<Uint8ClampedArray<ArrayBuffer>> => (await svgPixelsSoon(p, turn)).px;
// THE PAGE'S PAINTING OF ONE, for a court off it (see svgBy): its pixels.
export const svgForCourt = (
	p: SvgPaint,
): Promise<Uint8ClampedArray<ArrayBuffer>> => svgPixels(p);

// PIXELS READ BACK ON ONE THREAD (getImageData's: RGBA, not premultiplied)
// PUT ON A NEW CANVAS w x h ON ANOTHER, with the pen as asked: the same
// pixels there. As the canvas, and the pen to paint more on it with.
export const pixelsOn = (
	px: Uint8ClampedArray<ArrayBuffer>,
	w: number,
	h: number,
	how?: PenHow,
): { canvas: PicCanvas; pen: PicPen } => {
	const canvas = makeCanvas(w, h);
	const pen = pen2d(canvas, how)!;
	pen.putImageData(new ImageData(px, w, h), 0, 0);
	return { canvas, pen };
};
