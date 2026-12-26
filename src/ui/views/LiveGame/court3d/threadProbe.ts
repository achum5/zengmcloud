// CAN THE COURT DRAW ON A THREAD OF ITS OWN HERE (see courtThread.ts)? Asked
// of the court's worker itself (src/court), before anything of the court is
// loaded there: a picture on the graphics card off the page (WebGL 2 on an
// OffscreenCanvas in a worker - Safari 17 and up, Chrome), and animation
// frames there (Safari 16.4 up). (Every picture is painted there as on the
// page - a clip's edge too, which Chrome's OffscreenCanvas cuts hard: see
// cut.ts cutPaint.) Where any of it is wanting, the page's own court draws
// the game, as it always has.

// The court's worker drawing (its name: see src/court) - not staging.
export const COURT_DRAWS = "court draws";
// And one only showing its frames, worked out ahead of the screen on another
// (see far/screenThread.ts).
export const COURT_SHOWS = "court shows";

// Whether it can, or why not.
export type Probed = { ok: true } | { ok: false; why: string };

// (`ahead`: its card elsewhere - see far/farCard.ts -, its frames worked out
// ahead of the screen: neither of them needed here. `shows`: those shown here -
// see far/screenThread.ts -, the screen's turns heard from the page.)
export const probeHere = (as: "draws" | "ahead" | "shows"): Probed => {
	if (typeof OffscreenCanvas === "undefined") {
		return { ok: false, why: "no OffscreenCanvas" };
	}
	if (as === "ahead") {
		return new OffscreenCanvas(1, 1).getContext("2d")
			? { ok: true }
			: { ok: false, why: "no pictures painted off the page" };
	}
	if (as === "draws" && typeof requestAnimationFrame !== "function") {
		return { ok: false, why: "no animation frames off the page" };
	}
	try {
		const card = new OffscreenCanvas(1, 1).getContext("webgl2");
		if (!card) {
			return { ok: false, why: "no graphics card off the page" };
		}
		card.getExtension("WEBGL_lose_context")?.loseContext();
		if (
			as === "shows" &&
			!new OffscreenCanvas(1, 1).getContext("bitmaprenderer")
		) {
			return { ok: false, why: "no picture handed over whole off the page" };
		}
	} catch {
		return { ok: false, why: "no graphics card off the page" };
	}
	return { ok: true };
};
