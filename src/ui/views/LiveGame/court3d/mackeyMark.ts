import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";
import { blockP } from "./mackey.ts";

let crest: PicCanvas | undefined;
export const mackeyCrest = (provided?: PicCanvas) => {
	if (provided || typeof Path2D === "undefined") return provided;
	if (crest) return crest;
	const canvas = makeCanvas(256, 256);
	const ctx = pen2d(canvas);
	if (!ctx) return undefined;
	ctx.setTransform(10, 0, 0, 10, 128, 128);
	const path = new Path2D(blockP);
	ctx.fillStyle = "#cfb991";
	ctx.strokeStyle = "#000";
	ctx.lineWidth = 0.7;
	ctx.fill(path, "evenodd");
	ctx.stroke(path);
	crest = canvas;
	return crest;
};
