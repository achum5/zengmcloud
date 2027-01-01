import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";

export const novaPath = "M-11 -9H-2V-8H-4L0 2L4 -8H2V-9H11V-8H9L1 10H-1L-9 -8H-11Z";
export const novaEdges = [
	["#00205b", 1.2],
	["#13b5ea", 0.85],
	["#fff", 0.45],
] as const;

let crest: PicCanvas | undefined;

export const phillyCrest = (provided?: PicCanvas) => {
	if (provided || typeof Path2D === "undefined") return provided;
	if (crest) return crest;
	const canvas = makeCanvas(256, 256);
	const ctx = pen2d(canvas);
	if (!ctx) return undefined;
	ctx.setTransform(10, 0, 0, 10, 128, 123);
	const path = new Path2D(novaPath);
	ctx.fillStyle = "#00205b";
	for (const [color, width] of novaEdges) {
		ctx.lineWidth = width;
		ctx.strokeStyle = color;
		ctx.fill(path);
		ctx.stroke(path);
	}
	crest = canvas;
	return crest;
};
