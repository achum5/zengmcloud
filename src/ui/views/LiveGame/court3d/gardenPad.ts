import { pen2d, type PicCanvas } from "./canvases.ts";
import { gardenMark } from "./gardenCourt.ts";

export const gardenPadFor = (
	building: string,
	season: number | undefined,
	region: string | undefined,
	abbrev: string | undefined,
) =>
	building === "newyork" &&
	season === 2027 &&
	abbrev === "QNS" &&
	gardenMark(region);

// The upper half of the print atlas wraps the front pad. Preserve the
// independent arm panel below. Only used on the single default pad atlas.
export const paintGardenPad = (atlas: PicCanvas) => {
	const ctx = pen2d(atlas)!;
	ctx.save();
	ctx.scale(atlas.width / 160, atlas.height / 104);
	ctx.fillStyle = "#ba0c2f";
	ctx.fillRect(0, 0, 160, 52);
	ctx.fillStyle = "#fff";
	ctx.beginPath();
	ctx.moveTo(80, 2);
	ctx.bezierCurveTo(81, 9, 64, 16, 78, 25);
	ctx.bezierCurveTo(75, 20, 81, 17, 80, 13);
	ctx.bezierCurveTo(86, 19, 80, 22, 82, 25);
	ctx.bezierCurveTo(94, 19, 84, 10, 80, 2);
	ctx.fill();
	ctx.textAlign = "center";
	ctx.font = "bold 17px serif";
	ctx.fillText("Sullivan Papain", 80, 42, 147);
	ctx.restore();
};
