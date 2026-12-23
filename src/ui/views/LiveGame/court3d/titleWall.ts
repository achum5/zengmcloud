import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";
import { lightness, shade } from "./figure.ts";

// THE WALL BEHIND A COLLEGE TITLE'S STAGE (see gpu/titleSet.ts): screens the
// width of it in the school's color, its logo in the middle of them,
// NATIONAL CHAMPIONS either side of it.
export const TITLE_WALL = { w: 1024, h: 434 } as const;
export const paintTitleWall = (
	colors: readonly string[] | undefined,
	crest: PicCanvas | undefined,
	season: number | undefined,
): PicCanvas | undefined => {
	const { w, h } = TITLE_WALL;
	const cv = makeCanvas(w, h);
	const g = pen2d(cv);
	if (!g) {
		return undefined;
	}
	const main = colors?.[0] ?? "#1d3461";
	const ink =
		lightness(main) > 0.45
			? "#141418"
			: [colors?.[1], "#ffffff"].find(
					(c) => c && lightness(c) - lightness(main) > 0.35,
				)!;
	const back = g.createRadialGradient(
		w / 2,
		h * 0.5,
		h * 0.1,
		w / 2,
		h / 2,
		w * 0.6,
	);
	back.addColorStop(0, shade(main, 0.12));
	back.addColorStop(1, shade(main, -0.45));
	g.fillStyle = back;
	g.fillRect(0, 0, w, h);
	// (Bars of light up across it.)
	g.globalAlpha = 0.1;
	g.fillStyle = "#ffffff";
	for (let k = -2; k < 9; k++) {
		g.beginPath();
		g.moveTo(k * 130, h);
		g.lineTo(k * 130 + 46, h);
		g.lineTo(k * 130 + 46 + h * 0.5, 0);
		g.lineTo(k * 130 + h * 0.5, 0);
		g.fill();
	}
	g.globalAlpha = 1;
	g.fillStyle = ink;
	g.textAlign = "center";
	g.textBaseline = "middle";
	const line = (
		text: string,
		x: number,
		y: number,
		px: number,
		wide: number,
	) => {
		g.font = `900 ${px}px "Arial Narrow", "Helvetica Neue", Arial, sans-serif`;
		const k = Math.min(1.2, wide / Math.max(1, g.measureText(text).width));
		g.save();
		g.translate(x, y);
		g.scale(k, 1);
		g.fillText(text, 0, 0);
		g.restore();
	};
	line("NATIONAL CHAMPIONS", w / 2, h * 0.15, 78, w * 0.8);
	if (season !== undefined) {
		line(String(season), w * 0.16, h * 0.62, 130, w * 0.24);
		line(String(season), w * 0.84, h * 0.62, 130, w * 0.24);
	}
	if (crest && crest.width > 0 && crest.height > 0) {
		const k = Math.min((w * 0.36) / crest.width, (h * 0.66) / crest.height);
		const [cw, ch] = [crest.width * k, crest.height * k];
		g.drawImage(crest, (w - cw) / 2, h * 0.62 - ch / 2, cw, ch);
	}
	return cv;
};
