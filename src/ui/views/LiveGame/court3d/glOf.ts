import type { PicCanvas } from "./canvases.ts";
import { canvasBytes, holdSize } from "./held.ts";

// (A module of its own, with nothing painted in it: all that a thread that only
// shows pictures loads of it - see far/screenThread.ts.)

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
