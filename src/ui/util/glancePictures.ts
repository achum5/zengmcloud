import {
	GLANCE_PICTURE_SIZE,
	type GlancePicture,
	type GlancePictureAsk,
} from "../../common/glancePictures.ts";
import type { PicSource } from "../views/LiveGame/court3d/canvases.ts";
import { faceSvgString } from "./faceSvg.ts";
import { portraitJerseyNow } from "./portraitJerseys.ts";

// The league glance's pictures (common/glancePictures.ts), drawn here for the
// worker: each logo, photo and face as a PNG, the way the game shows it. One
// that can't be drawn (a logo whose site won't let it be read back) is left
// out, and the glance names none for it.

const sizeOf = (img: PicSource) =>
	img instanceof HTMLImageElement
		? [img.naturalWidth, img.naturalHeight]
		: [img.width, img.height];

// The picture whole and centered in a w by h canvas, on nothing.
const fitted = (img: PicSource, w: number, h: number) => {
	const canvas = document.createElement("canvas");
	canvas.width = w;
	canvas.height = h;
	const ctx = canvas.getContext("2d")!;
	const [iw = 0, ih = 0] = sizeOf(img);
	// (An SVG with no size of its own fills the box.)
	const scale = iw > 0 && ih > 0 ? Math.min(w / iw, h / ih) : 0;
	const dw = scale > 0 ? iw * scale : w;
	const dh = scale > 0 ? ih * scale : h;
	ctx.drawImage(img, (w - dw) / 2, (h - dh) / 2, dw, dh);
	// (Throws for a picture its site won't let be read back: no PNG of it.)
	ctx.getImageData(0, 0, 1, 1);
	return canvas;
};

const png = (canvas: HTMLCanvasElement) =>
	new Promise<ArrayBuffer>((resolve, reject) => {
		canvas.toBlob((blob) => {
			if (blob) {
				void blob.arrayBuffer().then(resolve, reject);
			} else {
				reject(new Error("Empty canvas"));
			}
		}, "image/png");
	});

const loadImage = (src: string) =>
	new Promise<HTMLImageElement>((resolve, reject) => {
		const img = new Image();
		img.onload = () => {
			resolve(img);
		};
		img.onerror = () => {
			reject(new Error("Picture failed to load"));
		};
		img.src = src;
	});

// A logo or a photo from anywhere, read back the ways the 3D game reads one
// (readableImage.ts: its copy, fetched, loaded).
const drawLink = async (url: string, [w, h]: readonly [number, number]) => {
	const { withReadableImage } =
		await import("../views/LiveGame/court3d/readableImage.ts");
	return withReadableImage(url, (img) => fitted(img, w, h));
};

const drawFace = async (
	ask: Extract<GlancePictureAsk, { kind: "face" }>,
	[w, h]: readonly [number, number],
) => {
	const jersey =
		(await portraitJerseyNow(ask.colors, ask.jersey, ask.season, ask.tid)) ??
		ask.jersey;
	const svg = faceSvgString(ask.face, ask.colors, jersey);
	if (svg === "") {
		return undefined;
	}
	const url = URL.createObjectURL(new Blob([svg], { type: "image/svg+xml" }));
	try {
		return fitted(await loadImage(url), w, h);
	} finally {
		URL.revokeObjectURL(url);
	}
};

export const drawGlancePictures = async (
	asks: GlancePictureAsk[],
): Promise<GlancePicture[]> => {
	const out: GlancePicture[] = [];
	for (const ask of asks) {
		try {
			const canvas =
				ask.kind === "face"
					? await drawFace(ask, GLANCE_PICTURE_SIZE.portrait)
					: await drawLink(
							ask.url,
							ask.kind === "logo"
								? GLANCE_PICTURE_SIZE.logo
								: GLANCE_PICTURE_SIZE.portrait,
						);
			if (canvas) {
				out.push({ name: ask.name, png: await png(canvas) });
			}
		} catch (error) {
			console.warn("Glance picture not drawn", ask.name, error);
		}
	}
	return out;
};
