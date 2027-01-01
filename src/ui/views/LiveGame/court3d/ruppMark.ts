import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";

// Interlock in a 22 by 20 local frame shared by hardwood and board.
// The last segment carries the K upright over the foot of the U.
export const ruppPaths = [
	"M-5.7-2.7H10.6V0H8.8L5.8 3.2L9.1 6.7H10.6V9.5H1.9V6.7H4.1L2.1 4.8H-0.7V6.7H0.6V9.5H-5.7V6.7H-4.4V0H-5.7Z",
	"M-10.6-9.5H-4.2V-6.7H-5.4V1.7H0V-6.7H-1V-9.5H5.5V-6.7H4.3V1L2.4 3H-7.4L-9.5 1V-6.7H-10.6Z",
	"M-4.4 4V0H-5.7V-2.7H-1V4",
];

let crest: PicCanvas | undefined;
export const ruppCrest = (provided?: PicCanvas) => {
	if (provided || typeof Path2D === "undefined") return provided;
	if (crest) return crest;
	const canvas = makeCanvas(256, 256);
	const ctx = pen2d(canvas);
	if (!ctx) return undefined;
	ctx.setTransform(10, 0, 0, 10, 128, 128);
	ctx.fillStyle = "#0033a0";
	ctx.strokeStyle = "#fff";
	ctx.lineWidth = 0.4;
	for (const d of ruppPaths) {
		const path = new Path2D(d);
		ctx.fill(path);
		ctx.stroke(path);
	}
	crest = canvas;
	return crest;
};
