import { nameOf, paintMark, periodOf, sidesOf } from "./archBoards.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import {
	arenaSign,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";
import { drawBulbs } from "./led.ts";

// PORTLAND'S BOARDS, in Memorial Coliseum: the grey box of the 1960s with a lit
// strip round its head; the cube of video screens it had by 1992, and up at one end
// a board of the men's numbers between two lit signs. (Built in
// tools/court3d-arena/scoreboard.py: build_memorial_box, build_memorial_cube.)
//   Its team's signs, in order: `overs` the strip's (or the words over the
// screens), then the two square ones at the end; `unders` the one under the
// screens, the one under the men's numbers.

const WHITE = "#f4f2ea";
const BLANK = "#f3f1e2";
const BLACK = "#0a0a0c";

// ---- the box -----------------------------------------------------------------------

// Off a photo of a hockey game in 1967. (Feet from its middle, feet up from its foot.)
const BOX_HALF = 5.35;
const BULB = "#ffe2b0";
const BOX_CLOCK: Clock = {
	half: BOX_HALF,
	x: -0.06,
	z: 3.5,
	w: 2.74,
	h: 1.18,
	color: BULB,
	bulbs: true,
};
export const paintMemorialBox = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, word } = onFace(ctx, w, h, BOX_HALF);
	const box = (
		x0: number,
		z1: number,
		x1: number,
		z0: number,
		color: string,
	) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		ctx.fillStyle = color;
		ctx.fillRect(a, b, c - a, d - b);
	};
	const DARK = "#1d1f21";
	const bulbs = (value: string, x: number, z: number, tall: number) =>
		drawBulbs(ctx, value, ...at(x, z + tall / 2), tall * ft, BULB);
	ctx.fillStyle = "#5c5f5d";
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const x = 3.5 * s;
		box(x - 1.5, 4.12, x + 1.5, 3.62, "#e9e7dd");
		word(name, x, 3.87, 0.36, 2.7, "#1b1d20");
		box(x - 0.83, 3.5, x + 0.83, 2.42, DARK);
		bulbs(String(live?.score?.[k] ?? ""), x, 2.96, 0.86);
		// (A hockey night's: two rows of penalties, dark.)
		const m = 2.77 * s;
		word("PENALTY TIME", m, 2.0, 0.3, 2.6);
		box(m - 1.42, 1.74, m - 0.8, 0.06, DARK);
		box(m - 0.05, 1.74, m + 1.17, 0.06, DARK);
		bulbs(String(live?.fouls?.[k] ?? ""), 1.05 * s, 0.7, 0.42);
	}
	box(-1.43, 2.75, 1.3, 2.46, DARK);
	word("PERIOD", 0, 2.0, 0.34, 1.4);
	box(-0.5, 1.74, 0.31, 0.93, DARK);
	bulbs(periodOf(live), -0.09, 1.34, 0.66);
	word("TEAM FOULS", 0, 0.24, 0.32, 2.5);
	paintClock(BOX_CLOCK, live)(ctx, w, h);
};

// ---- the men's numbers -------------------------------------------------------------

// Off stills of 1992: a white plate over each side's, white numbers down its
// left, what each man has in red.
const MEN_HALF = 6.1;
const RED = "#ff4a2c";
const MEN_CLOCK: Clock = {
	half: MEN_HALF,
	x: 0,
	z: 3.55,
	w: 2.2,
	h: 0.72,
	color: "#ffc31f",
};
const MEN_COLUMNS = [-1.35, 0.05, 1.3] as const;
export const paintMemorialMen = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { digits, word } = onFace(ctx, w, h, MEN_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 3.55 * s;
		word(name, mid, 3.82, 0.42, 3.4);
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			for (const [i, value] of [man.no, man.pf, man.pts].entries()) {
				digits(
					value,
					i === 1 ? "8" : "88",
					mid + MEN_COLUMNS[i]!,
					3.12 - row * 0.66,
					0.52,
					i === 0 ? WHITE : RED,
				);
			}
		}
		digits(live?.score?.[k], "888", 0.62 * s, n === 0 ? 2.55 : 1.55, 0.72, RED);
	}
	word("PERIOD", 0, 0.92, 0.26, 1.2);
	digits(periodOf(live), "8", 0, 0.46, 0.46, "#ffc31f");
	paintClock(MEN_CLOCK, live)(ctx, w, h);
};

// ---- the screens -------------------------------------------------------------------

// What a video screen shows between shots of the game: the home side's mark, a pale
// band along its foot with the score.
const paintVideo = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const band = Math.round(0.22 * h);
	paintMark(ctx, [0, 0, w, h - band], teams, logo);
	ctx.fillStyle = "#20304f";
	ctx.fillRect(0, h - band, w, band);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = (n === 0 ? 0.25 : 0.75) * w;
		fitText(
			ctx,
			`${name} ${live?.score?.[k] ?? ""}`.trim(),
			x,
			h - band / 2,
			0.62 * band,
			0.46 * w,
			WHITE,
			{ face: "condensed" },
		);
	}
};

// ---- which of them a region is -----------------------------------------------------

export const memorialBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	// (The building's name, where no sign is known.)
	const named = (back: string, color: string): BoardPic => {
		const sign = arenaSign(teams.host ?? teams.home);
		return {
			key: `${name}|${sign}`,
			paint: (ctx, w, h) => {
				ctx.fillStyle = back;
				ctx.fillRect(0, 0, w, h);
				fitText(ctx, sign, w / 2, h / 2, 0.72 * h, 0.86 * w, color, {
					face: "condensed",
				});
			},
		};
	};
	switch (name) {
		case "memorialFace":
			return clockFace(name, BOX_CLOCK, live, (ctx, w, h) =>
				paintMemorialBox(ctx, w, h, teams, live),
			);
		case "memorialStrip":
			return overs[0] ? lit(name, overs[0]) : named(BLANK, "#1b1d20");
		case "memorialLamp":
			return lit(name, undefined, "#fffaf0");
		case "memorialMen":
			return clockFace(name, MEN_CLOCK, live, (ctx, w, h) =>
				paintMemorialMen(ctx, w, h, teams, live),
			);
		case "memorialVideo":
			return {
				key: `${name}|${!!logo}|${live?.score?.join("-") ?? ""}`,
				paint: (ctx, w, h) => paintVideo(ctx, w, h, teams, logo, live),
			};
		case "memorialWords":
			return {
				key: `${name}|${overs[0]?.text ?? ""}|${nameOf(teams.home, "")}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					fitText(
						ctx,
						overs[0]?.text ?? "",
						w / 2,
						h / 2,
						0.62 * h,
						0.8 * w,
						WHITE,
						{ face: "grotesque" },
					);
				},
			};
		case "memorialSign":
			return unders[0] ? lit(name, unders[0]) : named("#1a2148", WHITE);
		case "memorialSquareA":
			return lit(name, overs[1]);
		case "memorialSquareB":
			return lit(name, overs[2]);
		case "memorialUnder":
			return lit(name, unders[1]);
		default:
			return undefined;
	}
};
