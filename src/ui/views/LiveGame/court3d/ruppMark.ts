import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";

export const ruppPaths = [
	"M-11-10H-3V-8H-5V0H2V-8H0V-10H8V-8H6V1L4 3H-7L-9 1V-8H-11Z",
	"M-6-3H2V-1H0V2L5-1H4V-3H11V-1H10L4 3L10 8H11V10H4V8H5L0 4V8H2V10H-6V8H-4V-1H-6Z",
	"M-5 0H1V3H-5",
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
