import { type BoardFace, inkOn, luminance } from "./boardArt.ts";
import type { PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { rgbOf, shade } from "./figure.ts";
import { fitText, type JumboLive, type PicBox } from "./jumbotron.ts";
import { drawLed, gameCells } from "./led.ts";

// A SMALL GYM'S SCOREBOARD: a painted metal case flat on a wall, the school's
// name lit along its top, digits of bulbs let into the rest of it - the clock,
// the two scores round the period, the fouls and timeouts under them (which
// this one leaves unlit). As Levien Gymnasium's is, 2025.
const AMBER = "#ffb52e";
const RED = "#ff3b2a";
// (Shares of its width and height: where the lit strip ends, and each window's
// middle, half its width and its height.)
const HEAD = 0.215;
const CLOCK = { x: 0.5, y: 0.345, half: 0.19, h: 0.165 };
const SCORES = [
	{ x: 0.2, y: 0.625, half: 0.115, h: 0.17 },
	{ x: 0.8, y: 0.625, half: 0.115, h: 0.17 },
] as const;
const PERIOD = { x: 0.5, y: 0.615, half: 0.055, h: 0.145 };
const FOOT = [
	{ x: 0.155, half: 0.052, cells: "8", color: RED },
	{ x: 0.31, half: 0.05, cells: "8", color: AMBER },
	{ x: 0.5, half: 0.125, cells: "888", color: AMBER },
	{ x: 0.69, half: 0.05, cells: "8", color: AMBER },
	{ x: 0.845, half: 0.052, cells: "8", color: RED },
] as const;

// What the case is painted: the paler of the school's two colors, if that is a
// color at all (not white or grey), else the other.
export const casePaint = (main: string, trim: string): string => {
	const pale = luminance(trim) > luminance(main) ? trim : main;
	const [r, g, b] = rgbOf(pale);
	const color = Math.max(r, g, b) - Math.min(r, g, b);
	return color > 30 && luminance(pale) < 0.85 ? pale : main;
};

const windowOf = (
	ctx: PicPen,
	w: number,
	h: number,
	at: { x: number; y: number; half: number; h: number },
) => {
	ctx.fillStyle = "#0b0a0c";
	ctx.fillRect(
		(at.x - at.half) * w,
		(at.y - at.h / 2) * h,
		at.half * 2 * w,
		at.h * h,
	);
};

export const digitBoardClockBox = (w: number, h: number): PicBox => {
	const x = Math.round((CLOCK.x - CLOCK.half) * w);
	const y = Math.round((CLOCK.y - CLOCK.h / 2) * h);
	return [x, y, Math.round(CLOCK.half * 2 * w), Math.round(CLOCK.h * h)];
};
export const paintDigitBoardClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [bx, by, bw, bh] = digitBoardClockBox(w, h);
	cutPaint(ctx, { x: bx, y: by, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = "#0b0a0c";
		ctx.fillRect(bx, by, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, bx + bw / 2, by + bh * 0.16, bh * 0.68, AMBER);
	});
};

export const paintDigitBoard = (
	ctx: PicPen,
	w: number,
	h: number,
	says: {
		name: string;
		teams: [string, string];
		main: string;
		trim: string;
		face: BoardFace;
	},
	live: JumboLive | undefined,
) => {
	const paint = shade(casePaint(says.main, says.trim), -0.18);
	ctx.fillStyle = shade(paint, 0.25);
	ctx.fillRect(0, 0, w, h);
	const edge = Math.max(1, h * 0.012);
	ctx.fillStyle = paint;
	ctx.fillRect(edge, edge, w - 2 * edge, h - 2 * edge);
	// The lit strip along its top, the light behind the middle of it.
	const lit = ctx.createLinearGradient(0, 0, w, 0);
	lit.addColorStop(0, shade(paint, 0.1));
	lit.addColorStop(0.5, shade(paint, 0.5));
	lit.addColorStop(1, shade(paint, 0.1));
	ctx.fillStyle = lit;
	ctx.fillRect(edge, edge, w - 2 * edge, HEAD * h - edge);
	ctx.fillStyle = shade(paint, -0.35);
	ctx.fillRect(edge, HEAD * h - edge, w - 2 * edge, edge);
	fitText(
		ctx,
		says.name,
		w / 2,
		(HEAD / 2) * h,
		HEAD * h * 0.62,
		w * 0.86,
		luminance(says.main) < 0.5 ? says.main : "#15171c",
		{ face: says.face },
	);
	const ink = inkOn(paint);
	windowOf(ctx, w, h, CLOCK);
	paintDigitBoardClock(ctx, w, h, live);
	for (const [i, at] of SCORES.entries()) {
		// (The home side's at the left; the scores come the road team's first.)
		const pts = live?.score?.[1 - i];
		windowOf(ctx, w, h, { x: at.x, y: 0.475, half: 0.155, h: 0.082 });
		fitText(
			ctx,
			says.teams[i as 0 | 1],
			at.x * w,
			0.475 * h,
			h * 0.08,
			w * 0.28,
			AMBER,
			{ face: "narrow" },
		);
		windowOf(ctx, w, h, at);
		drawLed(
			ctx,
			pts === undefined ? "" : String(pts).padStart(3, " "),
			"888",
			at.x * w,
			(at.y - at.h * 0.36) * h,
			at.h * 0.72 * h,
			RED,
		);
	}
	windowOf(ctx, w, h, PERIOD);
	drawLed(
		ctx,
		/\d/.exec(live?.period ?? "")?.[0] ?? "",
		"8",
		PERIOD.x * w,
		(PERIOD.y - PERIOD.h * 0.36) * h,
		PERIOD.h * 0.72 * h,
		AMBER,
	);
	fitText(ctx, "PERIOD", w / 2, 0.51 * h, h * 0.045, w * 0.14, ink, {
		face: "narrow",
	});
	for (const at of FOOT) {
		windowOf(ctx, w, h, { x: at.x, y: 0.835, half: at.half, h: 0.13 });
		drawLed(ctx, "", at.cells, at.x * w, 0.79 * h, 0.09 * h, at.color);
	}
	for (const [x, word] of [
		[0.155, "FOULS"],
		[0.31, "T.O.L."],
		[0.5, "PLAYER   FOUL"],
		[0.69, "T.O.L."],
		[0.845, "FOULS"],
	] as const) {
		fitText(ctx, word, x * w, 0.74 * h, h * 0.042, w * 0.24, ink, {
			face: "narrow",
		});
	}
};

// A BIG COLLEGE BUILDING'S: a painted case right round under its screens, digits
// let into each side of it inside a white line - the clock over the period, a
// team at either end, its name over its score, its timeouts beside that (which
// this one leaves unlit). As Allen Fieldhouse's is, 2024.
const WHITE = "#f3f1e9";
const DARK = "#141519";
const CASE_CLOCK = { x: 0.5, y: 0.32, half: 0.127, h: 0.36 };
const CASE_PERIOD = { x: 0.572, y: 0.735, half: 0.024, h: 0.26 };
const CASE_TEAMS = [
	{ x: 0.138, tol: 0.285 },
	{ x: 0.862, tol: 0.715 },
] as const;

export const caseClockBox = (w: number, h: number): PicBox => [
	Math.round((CASE_CLOCK.x - CASE_CLOCK.half) * w),
	Math.round((CASE_CLOCK.y - CASE_CLOCK.h / 2) * h),
	Math.round(CASE_CLOCK.half * 2 * w),
	Math.round(CASE_CLOCK.h * h),
];
export const paintCaseClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [bx, by, bw, bh] = caseClockBox(w, h);
	cutPaint(ctx, { x: bx, y: by, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = DARK;
		ctx.fillRect(bx, by, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, bx + bw / 2, by + bh * 0.13, bh * 0.74, WHITE);
	});
};

export const paintScoreCase = (
	ctx: PicPen,
	w: number,
	h: number,
	says: { teams: [string, string]; main: string },
	live: JumboLive | undefined,
) => {
	const paint = shade(says.main, -0.3);
	const ink = inkOn(paint);
	ctx.fillStyle = paint;
	ctx.fillRect(0, 0, w, h);
	const at = (x: number, y: number, half: number, tall: number) => {
		ctx.fillStyle = DARK;
		ctx.fillRect((x - half) * w, (y - tall / 2) * h, half * 2 * w, tall * h);
	};
	ctx.strokeStyle = ink;
	ctx.lineWidth = Math.max(1, h * 0.012);
	ctx.strokeRect(0.02 * w, 0.075 * h, 0.96 * w, 0.85 * h);
	paintCaseClock(ctx, w, h, live);
	for (const [i, { x, tol }] of CASE_TEAMS.entries()) {
		// (The home side's at the left; the scores come the road team's first.)
		const pts = live?.score?.[1 - i];
		at(x, 0.25, 0.098, 0.18);
		fitText(
			ctx,
			says.teams[i as 0 | 1],
			x * w,
			0.25 * h,
			h * 0.17,
			w * 0.18,
			WHITE,
			{ face: "narrow" },
		);
		at(x, 0.63, 0.092, 0.42);
		drawLed(
			ctx,
			pts === undefined ? "" : String(pts).padStart(3, " "),
			"888",
			x * w,
			0.475 * h,
			0.31 * h,
			WHITE,
		);
		at(tol, 0.52, 0.02, 0.24);
		drawLed(ctx, "", "8", tol * w, 0.44 * h, 0.16 * h, WHITE);
		fitText(ctx, "T.O.L.", tol * w, 0.755 * h, h * 0.09, w * 0.07, ink, {
			face: "narrow",
		});
	}
	fitText(ctx, "PERIOD", 0.473 * w, 0.735 * h, h * 0.13, w * 0.12, ink, {
		face: "narrow",
	});
	at(CASE_PERIOD.x, CASE_PERIOD.y, CASE_PERIOD.half, CASE_PERIOD.h);
	drawLed(
		ctx,
		/\d/.exec(live?.period ?? "")?.[0] ?? "",
		"8",
		CASE_PERIOD.x * w,
		(CASE_PERIOD.y - 0.09) * h,
		0.18 * h,
		WHITE,
	);
};
