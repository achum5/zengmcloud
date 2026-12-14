import { letGoOf } from "./letGo.ts";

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
// in it is painted off the page in Chrome with rougher edges than on it -
// for the court in a worker to put right, its clips cut as cut.ts cuts.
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
export const pen2d = (c: PicCanvas, settings?: PenHow): PicPen | null =>
	// (Each kind's own "2d" - said as one, as the two can't be asked as one.)
	(c as HTMLCanvasElement).getContext("2d", settings) as PicPen | null;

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
): WebGL2RenderingContext | null =>
	(c as HTMLCanvasElement).getContext(
		"webgl2",
		attributes,
	) as WebGL2RenderingContext | null;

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
	return img;
};
const bitmapOf = async (src: string, how: SourceHow): Promise<ImageBitmap> => {
	const res = await fetch(src, {
		mode: how.cors ? "cors" : "same-origin",
		credentials: how.cors ? "omit" : "same-origin",
	});
	if (!res.ok) {
		throw new Error(`picture not there: ${res.status}`);
	}
	return createImageBitmap(await res.blob(), bitmapHow(how));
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
		return createImageBitmap(blob, bitmapHow({}));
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
// browser draws SVG. (Once the court paints in a worker, the worker asks
// the page for these.)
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
