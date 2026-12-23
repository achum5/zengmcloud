import { makeCanvas, type PicSource, pen2d, sourceSize } from "./canvases.ts";
import { loadKitPicture } from "./kitArt.ts";
import { marksFromPixels, MARKS_SIZE } from "./gearMarks.ts";
import {
	setShoeArtLoader,
	shoeArtFromPixels,
	type ShoeArt,
	type WornArtKind,
} from "./shoeArt.ts";

const PIC = "pic:";

// How a picture kept in the league is looked up: said by the page (see
// shoeArtPage.ts), or by a court off it (see courtLooks.ts).
type LookUp = (ids: string[]) => Promise<Record<string, string> | undefined>;
let lookUp: LookUp | undefined;
export const shoeArtsFrom = (from: LookUp) => {
	lookUp = from;
};

// A shoe's picture loaded on the page (see shoeArt.ts): a link as it is, a
// picture kept in the league looked up first.
const fromPicture = (
	img: PicSource,
	kind: WornArtKind,
): ShoeArt | undefined => {
	const cv = makeCanvas();
	const { w, h } = kind === "marks" ? MARKS_SIZE() : sourceSize(img);
	cv.width = w;
	cv.height = h;
	const g = pen2d(cv, { willReadFrequently: true });
	if (!g || cv.width === 0 || cv.height === 0) {
		return undefined;
	}
	g.imageSmoothingQuality = "high";
	g.drawImage(img, 0, 0, w, h);
	// (A picture from a host that won't let it be read back throws.)
	const pixels = g.getImageData(0, 0, cv.width, cv.height).data;
	if (kind === "marks") {
		return marksFromPixels(pixels, w, h);
	}
	return shoeArtFromPixels(
		pixels,
		cv.width,
		cv.height,
		(x, y, w, h, toW, toH) => {
			const small = makeCanvas();
			small.width = toW;
			small.height = toH;
			const s = pen2d(small, { willReadFrequently: true })!;
			s.imageSmoothingQuality = "high";
			s.drawImage(cv, x, y, w, h, 0, 0, toW, toH);
			return s.getImageData(0, 0, toW, toH).data;
		},
		kind === "painted" ? true : undefined,
	);
};

setShoeArtLoader(async (name, kind) => {
	let url: string | undefined = name;
	if (name.startsWith(PIC)) {
		const id = name.slice(PIC.length);
		url = (await lookUp?.([id]))?.[id];
	}
	return url === undefined
		? undefined
		: fromPicture(await loadKitPicture(url), kind);
});
