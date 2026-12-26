import type { ArenaAd } from "./arenaAds.ts";
import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { luminance } from "./boardArt.ts";
import type { PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { twoLines } from "./dotLetters.ts";
import {
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawBulbs, gameCells } from "./led.ts";

// THE OAKLAND COLISEUM ARENA'S DRUM (see oldBoards.ts): a score to each side of
// it, a round sign between two. (Built in tools/court3d-arena/scoreboard.py:
// build_saucer.)

// Off a picture of 1966. (Shares of its width and of its height.) The three
// rows of small digits a side are for hockey's penalties: dark for basketball.
const BLACK = "#16141a";
const GREEN = "#38f08a";
const RED = "#ff2a35";
const UNLIT = "#571922";
const PLATE = "#fff6e6";
const GREY = "#8a8790";
const INK = "#1a1713";
const FACE = {
	names: { off: 0.27, y: 0.33, w: 0.215, h: 0.095 },
	score: { off: 0.27, y: 0.405, h: 0.15 },
	clock: { y: 0.275, h: 0.165, half: 0.105 },
	player: { off: 0.2, y: 0.59, w: 0.12, h: 0.068 },
	// (How far out each of a row's digits is, the innermost first.)
	small: {
		cols: [0.18, 0.218, 0.312, 0.35, 0.42],
		rows: [0.65, 0.77, 0.89],
		h: 0.085,
	},
	period: { y: 0.59, digit: 0.645, h: 0.1 },
	bonus: { y: 0.83, off: 0.085 },
};
const clockBox = (w: number, h: number): PicBox => [
	Math.round((0.5 - FACE.clock.half) * w),
	Math.round(FACE.clock.y * h),
	Math.round(2 * FACE.clock.half * w),
	Math.round(FACE.clock.h * h),
];
const paintClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = clockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text } = gameCells(live?.clock ?? "");
		drawBulbs(ctx, text.trim(), x + bw / 2, y, bh, RED);
	});
};

const paintFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const word = (
		text: string,
		x: number,
		y: number,
		wide: number,
		tall: number,
		color: string,
	) =>
		fitText(ctx, text, x * w, y * h, tall * h, wide * w, color, {
			face: "condensed",
		});
	const plate = (
		text: string,
		x: number,
		y: number,
		wide: number,
		tall: number,
	) => {
		ctx.fillStyle = PLATE;
		ctx.fillRect(
			(x - wide / 2) * w,
			(y - tall / 2) * h,
			wide * w,
			tall * h,
		);
		word(text, x, y, wide * 0.9, tall * 0.88, INK);
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const { names, score, player, small, bonus } = FACE;
		plate(name, 0.5 + s * names.off, names.y, names.w, names.h);
		drawBulbs(
			ctx,
			String(live?.score?.[k] ?? ""),
			(0.5 + s * score.off) * w,
			score.y * h,
			score.h * h,
			GREEN,
		);
		plate("PLAYER", 0.5 + s * player.off, player.y, player.w, player.h);
		for (const y of small.rows) {
			for (const off of small.cols) {
				drawBulbs(
					ctx,
					"8",
					(0.5 + s * off) * w,
					y * h,
					small.h * h,
					UNLIT,
				);
			}
		}
		// (An arrow to the side that is in it.)
		const x = (0.5 + s * bonus.off) * w;
		const y = bonus.y * h;
		const r = 0.022 * h;
		ctx.fillStyle = live?.bonus?.[k] ? PLATE : GREY;
		ctx.beginPath();
		ctx.moveTo(x + s * 2.2 * r, y);
		ctx.lineTo(x, y - r);
		ctx.lineTo(x, y + r);
		ctx.fill();
	}
	const { period, bonus } = FACE;
	word("PERIOD", 0.5, period.y, 0.11, 0.058, GREY);
	drawBulbs(ctx, periodOf(live), w / 2, period.digit * h, period.h * h, PLATE);
	word("BONUS", 0.5, bonus.y, 0.12, 0.05, GREY);
	paintClock(ctx, w, h, live);
};

// A round sign, its words on a plate across it that is taller at its two ends.
const paintDisc = (
	ctx: PicPen,
	w: number,
	h: number,
	{ text, bg, fg }: Pick<ArenaAd, "text" | "bg" | "fg">,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const r = 0.365 * h;
	ctx.fillStyle = bg;
	ctx.beginPath();
	ctx.arc(w / 2, h / 2, r, 0, 2 * Math.PI);
	ctx.fill();
	const [x, end, mid] = [0.9 * r, 0.5 * r, 0.4 * r];
	ctx.fillStyle = fg;
	ctx.beginPath();
	ctx.moveTo(w / 2 - x, h / 2 - end);
	ctx.lineTo(w / 2, h / 2 - mid);
	ctx.lineTo(w / 2 + x, h / 2 - end);
	ctx.lineTo(w / 2 + x, h / 2 + end);
	ctx.lineTo(w / 2, h / 2 + mid);
	ctx.lineTo(w / 2 - x, h / 2 + end);
	ctx.fill();
	const lines = twoLines(text, 12).filter(Boolean);
	const tall = (1.5 * mid) / lines.length;
	for (const [i, line] of lines.entries()) {
		fitText(
			ctx,
			line,
			w / 2,
			h / 2 + (i - (lines.length - 1) / 2) * tall,
			tall * 0.95,
			1.65 * x,
			luminance(fg) < 0.5 ? "#ffffff" : bg,
			{ face: "condensed" },
		);
	}
};

export const drumBoardPicture = (
	name: string,
	teams: JumboTeams,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	switch (name) {
		case "saucerFace": {
			const still = `${name}|${live?.score?.join("-") ?? ""}|${live?.period}|${live?.bonus?.join() ?? ""}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintFace(ctx, w, h, teams, live),
				...(live
					? {
							clock: {
								still,
								box: clockBox,
								paint: (ctx, w, h) => paintClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "saucerDisc": {
			const ad = teams.painted?.overs[0] ?? {
				text: nameOf(teams.home, "HOME"),
				bg: "#eceff3",
				fg: "#23262e",
			};
			return {
				key: `${name}|${ad.text}`,
				paint: (ctx, w, h) => paintDisc(ctx, w, h, ad),
			};
		}
		default:
			return undefined;
	}
};
