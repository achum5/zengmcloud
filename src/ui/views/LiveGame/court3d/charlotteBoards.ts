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

// THE CHARLOTTE COLISEUM'S BOARD: eight sides, a color screen in four of them, lamps in
// the four between with the score over the men's numbers, a lit sign over and under each;
// signs, scores and a line of yellow lamps along the upper deck's front. (Built in
// tools/court3d-arena/scoreboard.py: build_charlotte.)
//   Its team's signs, in order: `overs` over the screens toward the sides, over those
// toward the ends, over the lamps; `unders` the same under them; `ribbon` the upper deck
// front's three, from the sides' middles out.

const BLACK = "#08090b";
const PLATE = "#e9e6da";
const RED = "#ff4a2a";
const AMBER = "#ffd56a";
const YELLOW = "#ffd21f";
const BARE = "#eceade";

// (Feet from its middle, feet up from its foot: 11.14 to its head.)
const HALF = 8.12;
const SCREEN = { half: 6.2, z0: 0.9, z1: 9.9 };

const paintScreen = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	const { at, ft } = onFace(ctx, w, h, HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const { half, z0, z1 } = SCREEN;
	const [x, y] = at(-half, z1);
	ctx.fillStyle = "#14343c";
	ctx.fillRect(x, y, 2 * half * ft, (z1 - z0) * ft);
	const mid = at(0, (z0 + z1) / 2);
	if (logo) {
		drawLogo(ctx, logo, ...mid, 0.86 * (z1 - z0) * ft);
	} else {
		fitText(
			ctx,
			nameOf(teams.host ?? teams.home, "WELCOME"),
			...mid,
			2.6 * ft,
			11 * ft,
			PLATE,
			{ face: "condensed" },
		);
	}
};

// Off film of 1995 and a photo of 1997: the clock at the head, two long numbers under it,
// three short ones, then a line of red letters over six columns.
const CLOCK: Clock = {
	half: HALF,
	x: 0,
	z: 10.15,
	w: 4.8,
	h: 1.5,
	color: AMBER,
};
const COLUMNS = [
	["NO", -1.85],
	["FL", 0],
	["PTS", 1.85],
] as const;
const paintLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const dots = (text: string, x: number, z: number, wide: number) => {
		const step = dotStep(text, wide * ft, (0.72 * ft) / 7);
		const [px, py] = at(x, z);
		drawDots(ctx, text, px, py - 3.5 * step, step, RED);
	};
	word("PERIOD", 0, 8.75, 0.42, 2.2, PLATE);
	digits(periodOf(live), "8", 0, 7.75, 1.1, AMBER);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n ? 1 : -1;
		const x = 3.6 * s;
		digits(live?.score?.[k], "888", x + 0.5 * s, 8.35, 1.45, AMBER);
		word("FOULS", x + 1.1 * s, 7.05, 0.4, 1.7, PLATE);
		digits(live?.fouls?.[k], "88", x - 0.9 * s, 7.05, 0.85, AMBER);
		dots(name, x - 0.15 * s, 6.1, 5.6);
		for (const [label, dx] of COLUMNS) {
			word(label, x - 0.15 * s + dx, 5.32, 0.36, 1.3, PLATE);
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = 4.5 - row * 0.93;
			const at_ = x - 0.15 * s;
			digits(man.no, "88", at_ - 1.85, z, 0.72, PLATE);
			digits(man.pf, "8", at_, z, 0.72, AMBER);
			digits(man.pts, "88", at_ + 1.85, z, 0.72, RED);
		}
	}
	paintClock(CLOCK, live)(ctx, w, h);
};

// The small ones on the upper deck's front: a side's score, the clock, the other's.
const SMALL: Clock = {
	half: 7,
	x: 0,
	z: 1.35,
	w: 4.6,
	h: 1.5,
	color: AMBER,
};
const paintSmall = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { digits } = onFace(ctx, w, h, SMALL.half);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k]] of sidesOf(teams).entries()) {
		digits(live?.score?.[k], "888", n ? 4.7 : -4.7, 1.35, 1.8, RED);
	}
	paintClock(SMALL, live)(ctx, w, h);
};

export const charlotteBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const own = teams.painted?.own ? teams.painted : undefined;
	const along = teams.painted?.ribbon ?? [];
	switch (name) {
		case "cloScreen":
			return {
				key: `${name}|${!!logo}|${nameOf(teams.host ?? teams.home, "")}`,
				paint: (ctx, w, h) => paintScreen(ctx, w, h, teams, logo),
			};
		case "cloLamps":
			return clockFace(
				name,
				CLOCK,
				live,
				(ctx, w, h) => paintLamps(ctx, w, h, teams, live),
				`${nameOf(teams.home, "")}|${nameOf(teams.away, "")}`,
			);
		case "cloScore":
			return clockFace(name, SMALL, live, (ctx, w, h) =>
				paintSmall(ctx, w, h, teams, live),
			);
		case "cloLine": {
			const text = nameOf(teams.host ?? teams.home, "WELCOME", true);
			return {
				key: `${name}|${text}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					const step = dotStep(text, 0.9 * w, h / 9);
					drawDots(ctx, text, w / 2, h / 2 - 3.5 * step, step, YELLOW);
				},
			};
		}
		default: {
			const place = /^clo(Head|Foot|Sign)([ABC])$/.exec(name);
			if (!place) {
				return undefined;
			}
			const i = "ABC".indexOf(place[2]!);
			const from =
				place[1] === "Head"
					? own?.overs
					: place[1] === "Foot"
						? own?.unders
						: along;
			return lit(name, from?.[i], BARE);
		}
	}
};
