import { makeCanvas, type PicSource, pen2d, sourceSize } from "./canvases.ts";
import { loadKitPicture } from "./kitArt.ts";
import {
	marksFromPixels,
	MARKS_ACROSS,
	MARKS_SIZE,
	readMarksName,
} from "./gearMarks.ts";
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
	kind: Exclude<WornArtKind, "marks">,
): ShoeArt | undefined => {
	const cv = makeCanvas();
	const { w, h } = sourceSize(img);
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

// The marks on somebody's gear (see gearMarks.ts marksName): the season's
// sheet, and in the squares of what is picked for him, its maker's mark. (One
// that can't be loaded leaves its square empty.)
const marksPicture = async (name: string): Promise<ShoeArt | undefined> => {
	const { sheet, squares } = readMarksName(name);
	const load = async (url: string | undefined) => {
		try {
			return url === undefined ? undefined : await loadKitPicture(url);
		} catch {
			return undefined;
		}
	};
	const [all, ...marks] = await Promise.all([
		load(sheet),
		...squares.map(({ mark }) => load(mark)),
	]);
	const cv = makeCanvas();
	const { w, h } = MARKS_SIZE();
	cv.width = w;
	cv.height = h;
	const g = pen2d(cv, { willReadFrequently: true });
	if (!g || (!all && !marks.some(Boolean))) {
		return undefined;
	}
	g.imageSmoothingQuality = "high";
	if (all) {
		g.drawImage(all, 0, 0, w, h);
	}
	const cell = w / MARKS_ACROSS;
	for (const [i, { at }] of squares.entries()) {
		const x = (at % MARKS_ACROSS) * cell;
		const y = Math.floor(at / MARKS_ACROSS) * cell;
		g.clearRect(x, y, cell, cell);
		const mark = marks[i];
		if (mark) {
			g.drawImage(mark, x, y, cell, cell);
		}
	}
	return marksFromPixels(g.getImageData(0, 0, w, h).data, w, h);
};

setShoeArtLoader(async (name, kind) => {
	if (kind === "marks") {
		return marksPicture(name);
	}
	let url: string | undefined = name;
	if (name.startsWith(PIC)) {
		const id = name.slice(PIC.length);
		url = (await lookUp?.([id]))?.[id];
	}
	return url === undefined
		? undefined
		: fromPicture(await loadKitPicture(url), kind);
});
