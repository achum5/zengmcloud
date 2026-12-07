// EVERYTHING A CARD WAS GIVEN, KEPT TRACK OF - TO BE LET GO OF AT ONCE.
//
// Losing a card's context (WEBGL_lose_context) frees nothing on an iPhone:
// Safari's WebKit only lets go of the context's pictures, lists of points,
// programs and drawing buffer when the context itself is destroyed - when the
// garbage collector gets round to the canvas, and sweeps it - and told the
// context is lost, it tells the collector the context weighs next to nothing.
// So a game's card (250 MB of it, a game in) stayed the page's on into the
// next thing shown: the next game's own card, its staging, its pregame on top
// of it, and Safari shut the page down (Alex's log, 2026-12-07: the second
// game on the same page each time, a page of its own fine). Chromium does
// let go of it all on the spot (its test machine never saw this).
//
// So each thing made on the card is noted as it is made (and struck off as
// the page deletes it), and when the card is done with, each is deleted
// while the context still can - then its drawing buffer made a pixel, then
// the context lost.

// What is made, and what deletes it - framebuffers first, so what is drawn
// into isn't held by one when its turn comes.
const KINDS = [
	["createFramebuffer", "deleteFramebuffer"],
	["createTransformFeedback", "deleteTransformFeedback"],
	["createVertexArray", "deleteVertexArray"],
	["createTexture", "deleteTexture"],
	["createRenderbuffer", "deleteRenderbuffer"],
	["createBuffer", "deleteBuffer"],
	["createProgram", "deleteProgram"],
	["createShader", "deleteShader"],
	["createQuery", "deleteQuery"],
	["createSampler", "deleteSampler"],
	["fenceSync", "deleteSync"],
] as const;

type Fn = (...a: unknown[]) => unknown;
type Kept = { drop: Fn; made: Set<unknown> }[];

const kept = new WeakMap<WebGL2RenderingContext, Kept>();

// From now on, what this card is given noted. (Wraps the context's own
// functions, so whatever else wraps them later - see glCount.ts - goes
// through these.)
export const keepTrackOf = (gl: WebGL2RenderingContext) => {
	if (kept.has(gl)) {
		return;
	}
	const own = gl as unknown as Record<string, Fn>;
	const all: Kept = [];
	for (const [make, del] of KINDS) {
		const made0 = own[make];
		const del0 = own[del];
		if (typeof made0 !== "function" || typeof del0 !== "function") {
			continue;
		}
		const made = new Set<unknown>();
		all.push({ drop: del0, made });
		own[make] = function (...a: unknown[]) {
			const o = made0.apply(gl, a);
			if (o) {
				made.add(o);
			}
			return o;
		};
		own[del] = function (...a: unknown[]) {
			if (a[0]) {
				made.delete(a[0]);
			}
			return del0.apply(gl, a);
		};
	}
	kept.set(gl, all);
};

// How many things the card still has from the page (for the log).
export const keptOn = (gl: WebGL2RenderingContext): number => {
	let n = 0;
	for (const k of kept.get(gl) ?? []) {
		n += k.made.size;
	}
	return n;
};

// DONE WITH: all of it deleted, the drawing buffer a pixel, the context
// lost. How many things were deleted.
export const freeCard = (gl: WebGL2RenderingContext): number => {
	let n = 0;
	try {
		if (!gl.isContextLost()) {
			for (const { drop, made } of kept.get(gl) ?? []) {
				for (const o of made) {
					drop.call(gl, o);
					n += 1;
				}
				made.clear();
			}
			const canvas = gl.canvas;
			canvas.width = 1;
			canvas.height = 1;
			gl.flush();
		}
	} catch {
		// (Lost with the canvas, then.)
	}
	kept.delete(gl);
	try {
		gl.getExtension("WEBGL_lose_context")?.loseContext();
	} catch {
		// (As above.)
	}
	return n;
};
