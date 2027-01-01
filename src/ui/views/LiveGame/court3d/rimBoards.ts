import { nameOf, paintMark, periodOf, plain, sidesOf } from "./archBoards.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { dotStep, drawDots, twoLines } from "./dotLetters.ts";
import {
	arenaSign,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { arcoBoardPicture } from "./arcoBoards.ts";
import { drumBoardPicture } from "./drumBoard.ts";
import { keyBoardPicture } from "./keyBoards.ts";
import { drawBulbs, drawLed, gameCells } from "./led.ts";
import { memorialBoardPicture } from "./memorialBoards.ts";
import { signPic } from "./oldBoards.ts";
import { omniBoardPicture } from "./omniBoards.ts";
import { palaceBoardPicture } from "./palaceBoards.ts";
import { phoenixBoardPicture } from "./phoenixBoards.ts";
import { reunionBoardPicture } from "./reunionBoards.ts";
import { marketBoardPicture } from "./marketBoards.ts";
import { meccaBoardPicture } from "./meccaBoards.ts";
import { richfieldBoardPicture } from "./richfieldBoards.ts";
import { hemisfairBoardPicture } from "./hemisfairBoards.ts";
import { mcnicholsBoardPicture } from "./mcnicholsBoards.ts";
import { charlotteBoardPicture } from "./charlotteBoards.ts";
import { saltBoardPicture } from "./saltBoards.ts";
import { miamiBoardPicture } from "./miamiBoards.ts";
import { summitBoardPicture } from "./summitBoards.ts";
import { telscreenBoardPicture } from "./telscreenBoards.ts";

// THE SPECTRUM'S BOARDS (see oldBoards.ts): the faces of bulbs in a cream rim
// it opened with, and ArenaVision, six screens over a box with the score, from
// 1986 on. (Built in tools/court3d-arena/scoreboard.py: build_rim, build_vision.)

const BLACK = "#0a0b0e";

// ---- of bulbs, in a cream rim ----------------------------------------------------

// Off a picture of 1977. (Shares of its width and of its height.)
const RED = "#ff4a2c";
const PALE = "#e6f3e0";
const AMBER = "#ffb13d";
const PLATE = "#eee5cf";
const INK = "#1a1713";
const RIM = {
	score: { off: 0.352, y: 0.05, h: 0.115 },
	names: { off: 0.342, y: 0.235, w: 0.275, h: 0.072 },
	lamps: { y: 0.062, r: 0.031, step: 0.068 },
	time: { y: 0.148, w: 0.135, h: 0.066 },
	clock: { y: 0.2, h: 0.11, half: 0.175 },
	words: { x: 0.1, y: 0.345, w: 0.8, h: 0.61 },
};
const RIM_LONG = 13;
const rimClockBox = (w: number, h: number): PicBox => [
	Math.round((0.5 - RIM.clock.half) * w),
	Math.round(RIM.clock.y * h),
	Math.round(2 * RIM.clock.half * w),
	Math.round(RIM.clock.h * h),
];
const paintRimClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = rimClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		drawBulbs(ctx, text.trim(), x + bw / 2, y, bh, PALE);
	});
};

// What its sheet of lamps says: a welcome by the building's name, who plays.
const rimWords = (teams: JumboTeams): string[] => {
	const sign = arenaSign(teams.host ?? teams.home).replace(/^THE /, "");
	const all = `THE ${sign}`;
	return [
		"WELCOME TO",
		...(all.length <= RIM_LONG ? [all] : twoLines(all, RIM_LONG)),
		"",
		nameOf(teams.away, "GUEST").slice(0, RIM_LONG),
		`AT ${nameOf(teams.home, "HOME")}`.slice(0, RIM_LONG),
	];
};

export const paintRimFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const plate = (
		x: number,
		y: number,
		pw: number,
		ph: number,
		text: string,
	) => {
		ctx.fillStyle = PLATE;
		ctx.beginPath();
		ctx.roundRect(
			(x - pw / 2) * w,
			(y - ph / 2) * h,
			pw * w,
			ph * h,
			0.012 * w,
		);
		ctx.fill();
		fitText(ctx, text, x * w, y * h, ph * h * 0.86, pw * w * 0.88, INK, {
			face: "condensed",
		});
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const { off, y, h: tall } = RIM.score;
		drawBulbs(
			ctx,
			String(live?.score?.[k] ?? ""),
			(0.5 + s * off) * w,
			y * h,
			tall * h,
			RED,
		);
		const at = RIM.names;
		plate(0.5 + s * at.off, at.y, at.w, at.h, name);
	}
	// (A round lamp for each period, the one being played lit up.)
	const now = periodOf(live);
	for (const n of [1, 2, 3, 4]) {
		const on = now === String(n);
		const { y, r, step } = RIM.lamps;
		const x = (0.5 + (n - 2.5) * step) * w;
		ctx.fillStyle = on ? "#fff6df" : "#57503f";
		ctx.beginPath();
		ctx.arc(x, y * h, r * w, 0, 2 * Math.PI);
		ctx.fill();
		fitText(ctx, String(n), x, y * h, r * w * 1.6, r * w * 1.5, INK, {
			face: "condensed",
		});
	}
	plate(0.5, RIM.time.y, RIM.time.w, RIM.time.h, "TIME");
	// The sheet of lamps: dark ones all over it, words in lit ones.
	const { x, y, w: sw, h: sh } = RIM.words;
	const [sx, sy, pw, ph] = [x * w, y * h, sw * w, sh * h];
	ctx.fillStyle = "#1d1610";
	ctx.fillRect(sx, sy, pw, ph);
	const lines = rimWords(teams);
	const step = Math.min(pw / (RIM_LONG * 6 + 1), ph / (lines.length * 9 + 1));
	for (const [i, line] of lines.entries()) {
		drawDots(
			ctx,
			line,
			sx + pw / 2,
			sy + ph / 2 + (i - lines.length / 2) * 9 * step + step,
			step,
			AMBER,
		);
	}
	paintRimClock(ctx, w, h, live);
};

// ---- ArenaVision ---------------------------------------------------------------------

// Off pictures of about 1990 and 1996. (Shares of its width and of its height.)
const WARM = "#ffc861";
const CLOCK_RED = "#ff3a26";
const WHITE = "#f1f1ee";
const VISION = {
	names: { off: 0.36, y: 0.045, h: 0.17 },
	window: { off: 0.36, y: 0.32, w: 0.2, h: 0.52 },
	period: { y: 0.045, h: 0.18 },
	clock: { y: 0.33, h: 0.3, half: 0.13 },
	plate: { y: 0.77, w: 0.225, h: 0.14 },
};
const visionClockBox = (w: number, h: number): PicBox => [
	Math.round((0.5 - VISION.clock.half) * w),
	Math.round(VISION.clock.y * h),
	Math.round(2 * VISION.clock.half * w),
	Math.round(VISION.clock.h * h),
];
const paintVisionClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = visionClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, x + bw / 2, y, bh, CLOCK_RED);
	});
};
export const paintVisionScore = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = (0.5 + (n === 0 ? -1 : 1) * VISION.window.off) * w;
		const { y, h: tall } = VISION.names;
		drawDots(
			ctx,
			name,
			x,
			y * h,
			dotStep(name, 0.25 * w, (tall * h) / 7),
			WARM,
		);
		// (The score in a window, a white line round it.)
		const box = VISION.window;
		ctx.strokeStyle = WHITE;
		ctx.lineWidth = 0.028 * h;
		ctx.beginPath();
		ctx.roundRect(
			x - (box.w * w) / 2,
			box.y * h,
			box.w * w,
			box.h * h,
			0.09 * h,
		);
		ctx.stroke();
		drawLed(
			ctx,
			String(live?.score?.[k] ?? "").padStart(3, " "),
			"888",
			x,
			(box.y + 0.09) * h,
			(box.h - 0.18) * h,
			WARM,
		);
	}
	const { y, h: tall } = VISION.period;
	ctx.fillStyle = WHITE;
	ctx.fillRect(0.41 * w, (y + 0.02) * h, 0.105 * w, (tall - 0.04) * h);
	const word = (
		text: string,
		x: number,
		at: number,
		size: number,
		wide: number,
	) =>
		fitText(ctx, text, x * w, at * h, size * h, wide * w, INK, {
			face: "condensed",
		});
	word("PERIOD", 0.4625, y + tall / 2, tall * 0.8, 0.095);
	drawLed(ctx, periodOf(live), "8", 0.555 * w, y * h, tall * h, WARM);
	const under = VISION.plate;
	ctx.fillStyle = WHITE;
	ctx.fillRect((0.5 - under.w / 2) * w, under.y * h, under.w * w, under.h * h);
	word(
		"OFFICIAL TIME",
		0.5,
		under.y + under.h / 2,
		under.h * 0.85,
		under.w * 0.92,
	);
	paintVisionClock(ctx, w, h, live);
};

// ---- which of them a region is ---------------------------------------------------

export const rimBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { overs = [], unders = [] } = teams.painted ?? {};
	const still = `${name}|${live?.score?.join("-") ?? ""}|${live?.period}`;
	switch (name) {
		case "rimFace":
		case "visionScore": {
			const [paint, box, clock] = (
				{
					rimFace: [paintRimFace, rimClockBox, paintRimClock],
					visionScore: [paintVisionScore, visionClockBox, paintVisionClock],
				} as const
			)[name];
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paint(ctx, w, h, teams, live),
				...(live
					? {
							clock: {
								still,
								box,
								paint: (ctx, w, h) => clock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		// (The lamps in its underside.)
		case "rimLamp":
			return plain(name, "#fff4dc");
		case "visionScreen": {
			const shown = alt ? undefined : logo;
			return {
				key: `${name}|${!!shown}`,
				paint: (ctx, w, h) => paintMark(ctx, [0, 0, w, h], teams, shown),
			};
		}
		case "rimSignA":
		case "visionUnderA":
			return signPic(name, unders[0]);
		case "rimSignB":
		case "visionUnderB":
			return signPic(name, unders[1] ?? unders[0]);
		case "visionOverA":
			return signPic(name, overs[0]);
		case "visionOverB":
			return signPic(name, overs[1] ?? overs[0]);
		case "visionOverC":
			return signPic(name, overs[2] ?? overs[0]);
		default:
			return (
				drumBoardPicture(name, teams, live) ??
				palaceBoardPicture(name, teams, logo, alt, live) ??
				arcoBoardPicture(name, teams, logo, alt, live) ??
				keyBoardPicture(name, teams, alt, live) ??
				memorialBoardPicture(name, teams, logo, live) ??
				reunionBoardPicture(name, teams, logo, live) ??
				marketBoardPicture(name, teams, logo, live) ??
				summitBoardPicture(name, teams, logo, live) ??
				mcnicholsBoardPicture(name, teams, logo, live) ??
				hemisfairBoardPicture(name, teams, logo, live) ??
				charlotteBoardPicture(name, teams, logo, live) ??
				saltBoardPicture(name, teams, logo, live) ??
				miamiBoardPicture(name, teams, logo, live) ??
				meccaBoardPicture(name, teams, live) ??
				richfieldBoardPicture(name, teams, live) ??
				phoenixBoardPicture(name, teams, logo, live) ??
				omniBoardPicture(name, teams, logo, live) ??
				telscreenBoardPicture(name, teams, logo, live)
			);
	}
};
