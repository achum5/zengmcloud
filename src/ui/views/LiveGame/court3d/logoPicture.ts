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
): Promise<HTMLCanvasElement | undefined> => {
	if (!url || typeof document === "undefined") {
		return undefined;
	}
	return withReadableImage(url, (img) => {
		const w0 = img.naturalWidth || px;
		const h0 = img.naturalHeight || px;
		const k = px / Math.max(w0, h0);
		const cv = document.createElement("canvas");
		cv.width = Math.max(1, Math.round(w0 * k));
		cv.height = Math.max(1, Math.round(h0 * k));
		const g = cv.getContext("2d", { willReadFrequently: true });
		if (!g) {
			return undefined;
		}
		g.drawImage(img, 0, 0, cv.width, cv.height);
		// (Throws for one that can't be read back.)
		g.getImageData(0, 0, 1, 1);
		return cv;
	});
};
