// CAN THE COURT DRAW ON A THREAD OF ITS OWN HERE (see courtThread.ts)? Asked
// of the court's worker itself (src/court), before anything of the court is
// loaded there: a picture on the graphics card off the page (WebGL 2 on an
// OffscreenCanvas in a worker - Safari 17 and up, Chrome), animation frames
// there (Safari 16.4 up) - and every picture painted there as it is on the
// page: Chrome cuts an OffscreenCanvas's clip hard, a pixel in or out, where
// a page canvas's edge is smooth (see canvases.ts), so a court there would
// draw its boards and banners rougher than the page's court does. Where any
// of it is wanting, the page's own court draws the game, as it always has.

// The court's worker drawing (its name: see src/court) - not staging.
export const COURT_DRAWS = "court draws";

// Whether it can, or why not.
export type Probed = { ok: true } | { ok: false; why: string };

export const probeHere = (): Probed => {
	if (typeof OffscreenCanvas === "undefined") {
		return { ok: false, why: "no OffscreenCanvas" };
	}
	if (typeof requestAnimationFrame !== "function") {
		return { ok: false, why: "no animation frames off the page" };
	}
	try {
		const card = new OffscreenCanvas(1, 1).getContext("webgl2");
		if (!card) {
			return { ok: false, why: "no graphics card off the page" };
		}
		card.getExtension("WEBGL_lose_context")?.loseContext();
	} catch {
		return { ok: false, why: "no graphics card off the page" };
	}
	if (!clipsSmooth()) {
		return { ok: false, why: "clips cut hard off the page" };
	}
	return { ok: true };
};

// A round clip's edge, painted: smooth (some of its pixels part in), as a
// page canvas's is everywhere.
const clipsSmooth = (): boolean => {
	try {
		const c = new OffscreenCanvas(16, 16);
		const g = c.getContext("2d");
		if (!g) {
			return false;
		}
		g.beginPath();
		g.arc(8, 8, 5.3, 0, Math.PI * 2);
		g.clip();
		g.fillStyle = "#fff";
		g.fillRect(0, 0, 16, 16);
		const px = g.getImageData(0, 0, 16, 16).data;
		for (let i = 3; i < px.length; i += 4) {
			if (px[i]! > 0 && px[i]! < 255) {
				return true;
			}
		}
		return false;
	} catch {
		return false;
	}
};
