import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";
import { motionW } from "./kohl.ts";

let crest: PicCanvas | undefined;
export const kohlCrest = (provided?: PicCanvas) => {
	if (provided || typeof Path2D === "undefined") return provided;
	if (crest) return crest;
	const canvas = makeCanvas(256, 256);
	const ctx = pen2d(canvas);
	if (!ctx) return undefined;
	ctx.setTransform(10, 0, 0, 10, 128, 128);
	const path = new Path2D(motionW);
	ctx.fillStyle = "#c5050c";
	ctx.save();
	ctx.translate(-0.65, 0.7);
	ctx.fillStyle = "#111";
	ctx.fill(path);
	ctx.restore();
	ctx.strokeStyle = "#fff";
	ctx.lineWidth = 0.4;
	ctx.fill(path, "evenodd");
	ctx.stroke(path);
	crest = canvas;
	return crest;
};
