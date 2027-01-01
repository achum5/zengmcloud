import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";

// McNICHOLS ARENA'S BOARDS, in Denver: one before the upper level's front at either
// end, a picture of colored lamps in its middle (a color screen from 1986 on) between
// two columns of numbers, small counts, signs and the clock along the front either way
// from it; signs, a score and lines of lamps along both long sides'. (Built in
// tools/court3d-arena/scoreboard.py: build_mcnichols.)
//   Its team's signs, in order: `overs` the two along each end's front, left and right;
// `unders` the one under the board there; `ribbon` those along the sides' fronts: left
// of the score, right of it, then the two further left.

const BLACK = "#08090b";
const PLATE = "#f2eee2";
const INK = "#1a1b1f";
const RED = "#ff4326";
const AMBER = "#ffb02e";
const BARE = "#eef0ee";
const DARK = "#17181c";

// ---- the ends' boards --------------------------------------------------------------------

// (Feet from its middle, feet up from its foot.)
const HALF = 12.65;
const TALL = 11.4;
const SCREEN = 6.35;
type Middle = "lamps" | "video" | "post";
const paintFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
	middle: Middle,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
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
	const dots = (
		text: string,
		x: number,
		z: number,
		wide: number,
		most: number,
		color: string,
	) => {
		const step = dotStep(text, wide * ft, (most * ft) / 7);
		const [px, py] = at(x, z);
		drawDots(ctx, text, px, py - 3.5 * step, step, color);
	};
	box(-HALF, TALL, HALF, 0, BLACK);
	const home = teams.host ?? teams.home;
	if (middle === "lamps") {
		// Off film of 1985: a green picture, a yellow band across it.
		box(-SCREEN, TALL - 0.2, SCREEN, 0.2, "#1f7f35");
		box(-SCREEN, 7.5, SCREEN, 3.9, "#d9c944");
		dots(nameOf(teams.home, "HOME"), 0, 9.3, 11.6, 1.8, "#f4f7d8");
		dots("VS", 0, 5.7, 11.6, 1.8, "#155c26");
		dots(nameOf(teams.away, "VISITORS"), 0, 2.05, 11.6, 1.8, "#f4f7d8");
	} else {
		box(-SCREEN, TALL - 0.2, SCREEN, 0.2, "#23296b");
		if (logo) {
			drawLogo(ctx, logo, ...at(0, TALL / 2), 0.84 * TALL * ft);
		} else {
			fitText(
				ctx,
				nameOf(home, "WELCOME"),
				...at(0, TALL / 2),
				3 * ft,
				11.6 * ft,
				PLATE,
				{ face: "condensed" },
			);
		}
	}
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 9.5 : -9.5;
		if (middle === "post") {
			// Off a picture of about 1997: names and heads in amber lamps, two white
			// lines down between the columns.
			dots(name.slice(0, 13), x, 10.7, 5.8, 0.75, AMBER);
			digits(live?.score?.[k], "888", x, 9.2, 1.5, RED);
			dots("NO FL PTS", x, 7.75, 5.4, 0.62, AMBER);
			for (const dx of [-0.95, 0.55]) {
				box(x + dx - 0.07, 7.2, x + dx + 0.07, 0.35, PLATE);
			}
		} else {
			// Off film of 1985 and 1994: a lit plate at the head, a strip over the men.
			box(x - 2.95, 11.15, x + 2.95, 10.15, PLATE);
			word(name, x, 10.65, 0.66, 5.5, INK);
			digits(live?.score?.[k], "888", x, 9.0, 1.6, AMBER);
			box(x - 2.95, 7.9, x + 2.95, 7.2, PLATE);
			for (const [label, dx] of [
				["NO", -1.9],
				["FL", -0.2],
				["PTS", 1.7],
			] as const) {
				word(label, x + dx, 7.55, 0.42, 1.5, INK);
			}
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = 6.45 - row * 1.33;
			digits(man.no, "88", x - 1.9, z, 1.0, AMBER);
			digits(man.pf, "8", x - 0.2, z, 1.0, middle === "post" ? RED : AMBER);
			digits(man.pts, "88", x + 1.7, z, 1.0, RED);
		}
	}
};

// ---- along the ends' fronts ----------------------------------------------------------------

const small = (
	name: string,
	key: string,
	half: number,
	paint: (face: ReturnType<typeof onFace>) => void,
): BoardPic => ({
	key: `${name}|${key}`,
	paint: (ctx, w, h) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(0, 0, w, h);
		paint(onFace(ctx, w, h, half));
	},
});
// Two small counts a side: a side's fouls next to the board, the time-outs it has left
// (which the game's numbers don't have: dark) next to that.
const counts = (name: string, k: 0 | 1, s: 1 | -1, live?: JumboLive) =>
	small(name, `${live?.fouls?.[k] ?? ""}`, 5.65, ({ word, digits }) => {
		word("TIME OUTS LEFT", 2.85 * s, 2.65, 0.62, 5.0, PLATE);
		digits("", "88", 2.85 * s, 1.2, 1.35, RED);
		word("TEAM FOULS", -2.85 * s, 2.65, 0.62, 5.0, PLATE);
		digits(live?.fouls?.[k], "88", -2.85 * s, 1.2, 1.35, RED);
	});
const END_CLOCK: Clock = {
	half: 4.2,
	x: 0.5,
	z: 1.7,
	w: 6.2,
	h: 2.3,
	color: RED,
};

// ---- along the sides' fronts ---------------------------------------------------------------

// Off film of 1994: lit plates and lamps by turns, in two lines.
const SCORE_CLOCK: Clock = {
	half: 8.55,
	x: 5.2,
	z: 2.5,
	w: 5.0,
	h: 1.35,
	color: AMBER,
};
const paintScore = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, SCORE_CLOCK.half);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const plate = (x: number, z: number, wide: number) => {
		const [a, b] = at(x - wide / 2, z + 0.55);
		ctx.fillStyle = PLATE;
		ctx.fillRect(a, b, wide * ft, 1.1 * ft);
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const z = n ? 0.9 : 2.5;
		plate(-5.3, z, 5.6);
		word(name, -5.3, z, 0.7, 5.2, INK);
		digits(live?.score?.[k], "888", -0.5, z, 1.25, AMBER);
	}
	plate(4.4, 0.9, 3.4);
	word("PERIOD", 4.4, 0.9, 0.7, 3.1, INK);
	digits(periodOf(live), "8", 7.2, 0.9, 1.25, AMBER);
	paintClock(SCORE_CLOCK, live)(ctx, w, h);
};
const lamps = (name: string, text: string): BoardPic => ({
	key: `${name}|${text}`,
	paint: (ctx, w, h) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(0, 0, w, h);
		const step = dotStep(text, 0.92 * w, h / 10);
		drawDots(ctx, text, w / 2, h / 2 - 3.5 * step, step, AMBER);
	},
});

// ---- which of them a region is ---------------------------------------------------------

export const mcnicholsBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const middle = (
		{ mcnLamps: "lamps", mcnVideo: "video", mcnPost: "post" } as Record<
			string,
			Middle
		>
	)[name];
	if (middle) {
		const men = live?.men
			?.flat()
			.map((m) => `${m.no}.${m.pf}.${m.pts}`)
			.join();
		return {
			key: `${name}|${live?.score?.join("-") ?? ""}|${men ?? ""}|${!!logo}|${nameOf(teams.home, "")}|${nameOf(teams.away, "")}`,
			paint: (ctx, w, h) => paintFace(ctx, w, h, teams, logo, live, middle),
		};
	}
	const own = teams.painted?.own ? teams.painted : undefined;
	const along = teams.painted?.ribbon ?? [];
	switch (name) {
		case "mcnFoot":
			return lit(name, own?.unders[0], BARE);
		case "mcnEndA":
			return lit(name, own?.overs[0], BARE);
		case "mcnEndB":
			return lit(name, own?.overs[1], BARE);
		case "mcnSideC":
			return lit(name, along[0], BARE);
		case "mcnSideD":
			return lit(name, along[1], BARE);
		case "mcnSideB":
			return lit(name, along[2], BARE);
		case "mcnSideA":
			return lit(name, along[3], DARK);
		case "mcnPeriod":
			return small(name, periodOf(live), 4.2, ({ word, digits }) => {
				word("PERIOD", -1.2, 1.7, 1.0, 4.4, PLATE);
				digits(periodOf(live), "8", 2.7, 1.7, 2.1, RED);
			});
		case "mcnCountA":
			return counts(name, 1, -1, live);
		case "mcnCountB":
			return counts(name, 0, 1, live);
		case "mcnClock":
			return clockFace(name, END_CLOCK, live, (ctx, w, h) => {
				ctx.fillStyle = BLACK;
				ctx.fillRect(0, 0, w, h);
				paintClock(END_CLOCK, live)(ctx, w, h);
			});
		case "mcnScore":
			return clockFace(name, SCORE_CLOCK, live, (ctx, w, h) =>
				paintScore(ctx, w, h, teams, live),
			);
		case "mcnDots":
			return lamps(name, nameOf(teams.host ?? teams.home, "WELCOME"));
		case "mcnSideE":
			return lamps(name, nameOf(teams.host ?? teams.home, "WELCOME", true));
		default:
			return undefined;
	}
};
