import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";
import { gardenLetters } from "./gardenCourt.ts";
import { gardenPadFor } from "./gardenPad.ts";

// Keep the league identity intact. Only the board gets the box score code.
export const gardenBoardFor = (
	bowl: string,
	season: number | undefined,
	home: { region?: string; abbrev?: string; sid?: number; arena?: string },
) =>
	home.sid !== undefined &&
	home.arena === "Madison Square Garden" &&
	gardenPadFor(bowl, season, home.region, home.abbrev);

export const gardenBoardCrest = (provided?: PicCanvas) => {
	if (provided || typeof Path2D === "undefined") {
		return provided;
	}
	const canvas = makeCanvas(256, 256);
	const ctx = pen2d(canvas);
	if (!ctx) {
		return undefined;
	}
	ctx.setTransform(2.4, 0, -0.384, 2.4, 27, 6);
	ctx.fillStyle = "#fff";
	ctx.strokeStyle = "#ba0c2f";
	ctx.lineWidth = 2;
	for (const d of gardenLetters) {
		const path = new Path2D(d);
		ctx.fill(path);
		ctx.stroke(path);
	}
	return canvas;
};
