import {
	sourceSize,
	canvasHere,
	type PicCanvas,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import { withReadableImage } from "./readableImage.ts";

// A TEAM'S LOGO, AS A PICTURE OF ITS OWN.
//
// Drawn small - for a warm-up top, a banner - if it can be read back (see
// readableImage.ts: its copy, or itself fetched, where its own site's leave
// is not to be had): a logo from a site that will not say it may be is left
// off (and whatever it was for goes without), so nothing drawn from it is
// ever spoiled for reading.
const LOGO_PX = 128;
export const logoPicture = async (
	url: string | undefined,
	// (Its longer side, drawn bigger than a logo.)
	px = LOGO_PX,
): Promise<PicCanvas | undefined> => {
	if (!url || !canvasHere()) {
		return undefined;
	}
	return withReadableImage(url, (img) => {
		const { w, h } = sourceSize(img);
		const w0 = w || px;
		const h0 = h || px;
		const k = px / Math.max(w0, h0);
		const cv = makeCanvas();
		cv.width = Math.max(1, Math.round(w0 * k));
		cv.height = Math.max(1, Math.round(h0 * k));
		const g = pen2d(cv, { willReadFrequently: true });
		if (!g) {
			return undefined;
		}
		g.drawImage(img, 0, 0, cv.width, cv.height);
		// (Throws for one that can't be read back.)
		g.getImageData(0, 0, 1, 1);
		return cv;
	});
};

// Logos (or any pictures drawn as one - the home team's ads, say), each by
// its link: those that could be drawn, once all of them are done.
export const picturesOf = async (
	urls: string[],
	px?: number,
): Promise<Map<string, PicCanvas>> => {
	const made = await Promise.all(urls.map((u) => logoPicture(u, px)));
	const got = new Map<string, PicCanvas>();
	made.forEach((c, i) => {
		if (c) {
			got.set(urls[i]!, c);
		}
	});
	return got;
};
