import { type BoardFace, inkOn, luminance } from "./boardArt.ts";
import type { PicCanvas, PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { rgbOf, shade } from "./figure.ts";
import { fitText, type JumboLive, type PicBox } from "./jumbotron.ts";
import { drawLed, gameCells } from "./led.ts";

// A SMALL GYM'S TWO SCOREBOARDS, one on each end's wall, as Hammel Court's are
// (2025): painted cases, the school's name along the top, its crest on a white
// panel either side of the clock, the scores under them round the period. The
// long one has the fouls and timeouts under those too, and five players'
// numbers, fouls and points down each side of it (which these leave unlit).
const AMBER = "#ffc928";
const RED = "#ff2f28";
const DARK = "#09090c";

// (Shares of its width and height: middles, and halves of widths.)
type Layout = {
	head: { y: number; h: number; wide: number };
	clock: { y: number; half: number; h: number };
	crest: { off: number; y: number; half: number; h: number };
	names: { off: number; y: number; h: number };
	score: { off: number; y: number; half: number; h: number };
	period: { word: number; y: number; half: number; h: number };
	bonus: { off: number; y: number };
	word: number;
};
const LONG: Layout = {
	head: { y: 0.13, h: 0.15, wide: 0.94 },
	clock: { y: 0.36, half: 0.108, h: 0.17 },
	crest: { off: 0.202, y: 0.36, half: 0.083, h: 0.19 },
	names: { off: 0.202, y: 0.51, h: 0.08 },
	score: { off: 0.195, y: 0.63, half: 0.08, h: 0.15 },
	period: { word: 0.53, y: 0.63, half: 0.03, h: 0.14 },
	bonus: { off: 0.085, y: 0.645 },
	word: 0.05,
};
const SHORT: Layout = {
	head: { y: 0.07, h: 0.105, wide: 0.9 },
	clock: { y: 0.25, half: 0.17, h: 0.24 },
	crest: { off: 0.33, y: 0.25, half: 0.135, h: 0.235 },
	names: { off: 0.33, y: 0.455, h: 0.11 },
	score: { off: 0.325, y: 0.715, half: 0.162, h: 0.35 },
	period: { word: 0.52, y: 0.74, half: 0.055, h: 0.26 },
	bonus: { off: 0.115, y: 0.82 },
	word: 0.07,
};
export type BulbBoard = "digitsLong" | "digitsShort";
const layoutOf = (which: BulbBoard) => (which === "digitsLong" ? LONG : SHORT);

// (The long one's: its rows of players, and what is under the scores.)
const ROWS = [0.395, 0.522, 0.65, 0.778, 0.905];
const COLUMNS = [
	["PLYR", 0.047, "88", AMBER],
	["FLS", 0.106, "8", RED],
	["PTS", 0.167, "88", RED],
] as const;
const UNDER = [
	["FOULS", -0.227, "88", RED],
	["T.O.L.", -0.137, "8", AMBER],
	["PLAYER  FOUL", 0, "88 8", AMBER],
	["T.O.L.", 0.137, "8", AMBER],
	["FOULS", 0.227, "88", RED],
] as const;

const windowOf = (
	ctx: PicPen,
	w: number,
	h: number,
	x: number,
	y: number,
	half: number,
	tall: number,
) => {
	ctx.fillStyle = DARK;
	ctx.fillRect((x - half) * w, (y - tall / 2) * h, half * 2 * w, tall * h);
};

export const bulbBoardClockBox =
	(which: BulbBoard) =>
	(w: number, h: number): PicBox => {
		const { y, half, h: tall } = layoutOf(which).clock;
		return [
			Math.round((0.5 - half) * w),
			Math.round((y - tall / 2) * h),
			Math.round(half * 2 * w),
			Math.round(tall * h),
		];
	};
export const paintBulbBoardClock = (
	ctx: PicPen,
	w: number,
	h: number,
	which: BulbBoard,
	live: JumboLive | undefined,
) => {
	const [bx, by, bw, bh] = bulbBoardClockBox(which)(w, h);
	cutPaint(ctx, { x: bx, y: by, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = DARK;
		ctx.fillRect(bx, by, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, bx + bw / 2, by + bh * 0.13, bh * 0.74, AMBER);
	});
};

export const paintBulbBoard = (
	ctx: PicPen,
	w: number,
	h: number,
	which: BulbBoard,
	says: {
		name: string;
		teams: [string, string];
		main: string;
		trim: string;
		face: BoardFace;
	},
	crest: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const at = layoutOf(which);
	// Its case: the darker of the school's two colors, its words the other (on
	// a case too near it to read, white or black).
	const [paint, words] =
		luminance(says.main) <= luminance(says.trim)
			? [says.main, says.trim]
			: [says.trim, says.main];
	const [r, g, b] = rgbOf(words);
	const ink =
		luminance(words) - luminance(paint) > 0.25 &&
		Math.max(r, g, b) - Math.min(r, g, b) > 30
			? words
			: inkOn(paint);
	ctx.fillStyle = shade(paint, -0.3);
	ctx.fillRect(0, 0, w, h);
	const edge = Math.max(1, h * 0.012);
	ctx.fillStyle = shade(paint, -0.1);
	ctx.fillRect(edge, edge, w - 2 * edge, h - 2 * edge);

	const text = (
		s: string,
		x: number,
		y: number,
		tall: number,
		wide: number,
		color: string,
		face: BoardFace = "narrow",
	) => {
		fitText(ctx, s, x * w, y * h, tall * h, wide * w, color, { face });
	};
	// (Lit digits in the middle of their window, `tall` of its height.)
	const digits = (
		s: string,
		cells: string,
		x: number,
		y: number,
		tall: number,
		color: string,
	) => {
		drawLed(ctx, s, cells, x * w, (y - tall / 2) * h, tall * h, color);
	};

	text(says.name, 0.5, at.head.y, at.head.h, at.head.wide, ink, says.face);
	for (const way of [-1, 1] as const) {
		const x = 0.5 + way * at.crest.off;
		const [cw, ch] = [at.crest.half * 2 * w, at.crest.h * h];
		const [cx, cy] = [x * w, at.crest.y * h];
		ctx.fillStyle = "#dfe1e4";
		ctx.fillRect(cx - cw / 2, cy - ch / 2, cw, ch);
		if (crest) {
			const k = Math.min((cw * 0.9) / crest.width, (ch * 1.08) / crest.height);
			const [pw, ph] = [crest.width * k, crest.height * k];
			ctx.drawImage(crest, cx - pw / 2, cy - ph / 2, pw, ph);
		}
	}
	paintBulbBoardClock(ctx, w, h, which, live);
	for (const [i, way] of [-1, 1].entries()) {
		// (The home side's at the left; the scores come the road team's first.)
		const pts = live?.score?.[1 - i];
		text(
			says.teams[i as 0 | 1],
			0.5 + way * at.names.off,
			at.names.y,
			at.names.h,
			at.score.half * 2.2,
			AMBER,
		);
		const x = 0.5 + way * at.score.off;
		windowOf(ctx, w, h, x, at.score.y, at.score.half, at.score.h);
		digits(
			pts === undefined ? "" : String(pts).padStart(3, " "),
			"888",
			x,
			at.score.y,
			at.score.h * 0.78,
			RED,
		);
		const bx = 0.5 + way * at.bonus.off;
		windowOf(ctx, w, h, bx, at.bonus.y, at.word * 0.28, at.word * 1.5);
		text("B", bx, at.bonus.y, at.word, 0.05, shade(AMBER, -0.75));
	}
	text("PERIOD", 0.5, at.period.word, at.word, 0.16, AMBER);
	windowOf(ctx, w, h, 0.5, at.period.y, at.period.half, at.period.h);
	digits(
		/\d/.exec(live?.period ?? "")?.[0] ?? "",
		"8",
		0.5,
		at.period.y,
		at.period.h * 0.78,
		AMBER,
	);
	if (which === "digitsShort") {
		return;
	}
	for (const left of [0, 0.786]) {
		for (const [word, x, cells, color] of COLUMNS) {
			text(word, left + x, 0.3, at.word, 0.055, ink);
			for (const y of ROWS) {
				windowOf(ctx, w, h, left + x, y, 0.0135 * cells.length + 0.006, 0.11);
				digits("", cells, left + x, y, 0.085, color);
			}
		}
	}
	for (const [word, off, cells, color] of UNDER) {
		const x = 0.5 + off;
		text(word, x, 0.755, at.word, 0.13, ink);
		windowOf(ctx, w, h, x, 0.848, 0.0165 * cells.length + 0.008, 0.125);
		digits("", cells.replace(" ", ":"), x, 0.848, 0.098, color);
	}
	for (const [word, off] of [
		["SCORE", -0.227],
		["MATCH", 0],
		["SCORE", 0.227],
	] as const) {
		text(word, 0.5 + off, 0.95, at.word, 0.1, ink);
	}
};
