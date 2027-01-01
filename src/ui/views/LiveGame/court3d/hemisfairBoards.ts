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

// HEMISFAIR ARENA'S BOARDS, in San Antonio: two small ones side by side over the last
// rows of either side, one a team; a small lit score between two signs at either end and
// four faces of lamps over the middle by the 1980s; then eight sides, a
// color screen in each long one between two columns of numbers, and boards all along
// both ends' fronts. (Built in tools/court3d-arena/scoreboard.py: build_hemisfair.)
//   Its team's signs, in order: `overs` the one along the top, then the one up the eight
// sides' corners; `unders` the two along the foot, left and right; `ribbon` those along
// the ends' fronts (ALONG: the two before the score, the far right one, then the others).

const BLACK = "#08090b";
const PLATE = "#f2eee2";
const RED = "#ff4326";
const AMBER = "#ffb02e";
const BARE = "#e9e9e4";

// ---- eight sides: a long one ---------------------------------------------------------------

// (Feet from its middle, feet up from its foot: films of 1993.)
const HALF = 10.55;
const TALL = 10.7;
const SCREEN = { half: 4.7, foot: 0.45, head: 8.2 };
const CLOCK: Clock = {
	half: HALF,
	x: 0,
	z: 9.45,
	w: 5.2,
	h: 1.5,
	color: AMBER,
};
const paintMain = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const middle = (SCREEN.foot + SCREEN.head) / 2;
	const tall = SCREEN.head - SCREEN.foot;
	ctx.fillStyle = "#1c2a66";
	ctx.fillRect(
		...at(-SCREEN.half, SCREEN.head),
		2 * SCREEN.half * ft,
		tall * ft,
	);
	if (logo) {
		drawLogo(ctx, logo, ...at(0, middle), 0.84 * tall * ft);
	} else {
		fitText(
			ctx,
			nameOf(teams.host ?? teams.home, "WELCOME"),
			...at(0, middle),
			2.4 * ft,
			1.8 * SCREEN.half * ft,
			PLATE,
			{ face: "condensed" },
		);
	}
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 7.65 : -7.65;
		word(name, x, TALL - 0.65, 0.75, 5.2, PLATE);
		digits(live?.score?.[k], "888", x, 8.5, 1.65, AMBER);
		for (const [label, dx] of [
			["PLYR", -1.75],
			["FLS", 0],
			["PTS", 1.75],
		] as const) {
			word(label, x + dx, 7.1, 0.5, 1.6, PLATE);
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = 6.05 - row * 1.25;
			digits(man.no, "88", x - 1.75, z, 0.95, RED);
			digits(man.pf, "8", x, z, 0.95, RED);
			digits(man.pts, "88", x + 1.75, z, 0.95, RED);
		}
	}
	paintClock(CLOCK, live)(ctx, w, h);
};

// ---- four faces of lamps -------------------------------------------------------------------

// (Off one photo of the 1980s: the scores up in the corners, the clock between them, the
// fouls lower down, a line of lamps with the team's name across the middle.)
const LAMPS_HALF = 12.45;
const LAMPS_CLOCK: Clock = {
	half: LAMPS_HALF,
	x: 0,
	z: 8.0,
	w: 6.2,
	h: 2.0,
	color: AMBER,
};
const paintLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, LAMPS_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n ? 1 : -1;
		word(name, 7.9 * s, 8.95, 0.8, 7, PLATE);
		digits(live?.score?.[k], "888", 7.9 * s, 7.35, 2.0, AMBER);
		word("FOULS", 7.6 * s, 2.45, 0.62, 4, PLATE);
		digits(live?.fouls?.[k], "88", 7.6 * s, 1.15, 1.5, RED);
	}
	word("PERIOD", 0, 2.45, 0.62, 4, PLATE);
	digits(periodOf(live), "8", 0, 1.15, 1.5, RED);
	const line = nameOf(teams.host ?? teams.home, "WELCOME");
	const step = dotStep(line, 17 * ft, (2.1 * ft) / 7);
	const [x, y] = at(0, 4.55);
	drawDots(ctx, line, x, y - 3.5 * step, step, AMBER);
	paintClock(LAMPS_CLOCK, live)(ctx, w, h);
};

// ---- at the ends -----------------------------------------------------------------------------

// A score, the clock over the period in its middle.
type Small = { clock: Clock; x: number; z: number; tall: number };
const ENDS: Record<string, Small> = {
	hemEndScore: {
		clock: {
			half: 4.14,
			x: 0,
			z: 4.9,
			w: 3.0,
			h: 1.1,
			color: RED,
		},
		x: 2.65,
		z: 2.2,
		tall: 1.5,
	},
	hemScore: {
		clock: { half: 6.9, x: 0, z: 2.9, w: 3.9, h: 1.35, color: RED },
		x: 4.6,
		z: 1.45,
		tall: 1.9,
	},
};
const paintSmall =
	(
		{ clock, x, z, tall }: Small,
		teams: JumboTeams,
		live: JumboLive | undefined,
	): BoardPic["paint"] =>
	(ctx, w, h) => {
		const { digits, word } = onFace(ctx, w, h, clock.half);
		ctx.fillStyle = BLACK;
		ctx.fillRect(0, 0, w, h);
		for (const [n, [k, name]] of sidesOf(teams).entries()) {
			const s = n ? 1 : -1;
			word(name, x * s, z + 0.5 * tall + 0.7, 0.62, 0.72 * x + 0.5, PLATE);
			digits(live?.score?.[k], "888", x * s, z, tall * 0.9, RED);
		}
		digits(periodOf(live), "8", 0, z - 0.25, 0.7 * tall, AMBER);
		paintClock(clock, live)(ctx, w, h);
	};

const lamps = (name: string, text: string): BoardPic => ({
	key: `${name}|${text}`,
	paint: (ctx, w, h) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(0, 0, w, h);
		const step = dotStep(text, 0.9 * w, h / 11);
		drawDots(ctx, text, w / 2, h / 2 - 3.5 * step, step, AMBER);
	},
});

// A team's own (its film: pale, something dark in the middle).
const PAIR: Clock = { half: 3.3, x: 0, z: 1.1, w: 2.9, h: 1.0, color: AMBER };
const pairOf = (
	name: string,
	n: 0 | 1,
	teams: JumboTeams,
	live: JumboLive | undefined,
): BoardPic => {
	const [k, team] = sidesOf(teams)[n];
	return clockFace(
		name,
		PAIR,
		live,
		(ctx, w, h) => {
			const { at, ft, digits, word } = onFace(ctx, w, h, PAIR.half);
			ctx.fillStyle = BARE;
			ctx.fillRect(0, 0, w, h);
			ctx.fillStyle = BLACK;
			ctx.fillRect(...at(-2.75, 4.45), 5.5 * ft, 4.1 * ft);
			word(team, 0, 5.1, 0.8, 5.6, BLACK);
			digits(live?.score?.[k], "888", 0, 3.0, 2.1, RED);
			paintClock(PAIR, live)(ctx, w, h);
		},
		team,
	);
};

// Up a corner, a letter under another (the films': three, on red).
const upright = (name: string, text: string, bg: string, fg: string) => ({
	key: `${name}|${text}|${bg}|${fg}`,
	paint: (ctx: PicPen, w: number, h: number) => {
		ctx.fillStyle = bg;
		ctx.fillRect(0, 0, w, h);
		const tall = Math.min((0.8 * h) / text.length, 1.25 * w);
		for (const [i, letter] of [...text].entries()) {
			fitText(
				ctx,
				letter,
				w / 2,
				h / 2 + (i - (text.length - 1) / 2) * tall,
				0.92 * tall,
				0.8 * w,
				fg,
				{ face: "condensed" },
			);
		}
	},
});

// ---- which of them a region is ---------------------------------------------------------

const ALONG = "BCFEDA";
export const hemisfairBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const own = teams.painted?.own ? teams.painted : undefined;
	const along = teams.painted?.ribbon ?? [];
	const names = `${nameOf(teams.home, "")}|${nameOf(teams.away, "")}`;
	const small = ENDS[name];
	if (small) {
		return clockFace(
			name,
			small.clock,
			live,
			paintSmall(small, teams, live),
			names,
		);
	}
	if (name.startsWith("hemSign")) {
		return lit(name, along[ALONG.indexOf(name.at(-1)!)], BARE);
	}
	switch (name) {
		case "hemMain":
			return clockFace(
				name,
				CLOCK,
				live,
				(ctx, w, h) => paintMain(ctx, w, h, teams, logo, live),
				`${!!logo}|${names}`,
			);
		case "hemLamps":
			return clockFace(
				name,
				LAMPS_CLOCK,
				live,
				(ctx, w, h) => paintLamps(ctx, w, h, teams, live),
				names,
			);
		case "hemTop":
		case "hemLampsTop":
			return lit(name, own?.overs[0], BARE);
		case "hemLampsFoot":
			return lamps(name, nameOf(teams.host ?? teams.home, "WELCOME", true));
		case "hemFootA":
			return lit(name, own?.unders[0], BARE);
		case "hemFootB":
			return lit(name, own?.unders[1], BARE);
		case "hemCorner": {
			const ad = own?.overs[1];
			return ad
				? upright(name, ad.text.replaceAll(" ", ""), ad.bg, ad.fg)
				: lit(name, undefined, BARE);
		}
		case "hemDots":
			return lamps(name, nameOf(teams.host ?? teams.home, "WELCOME"));
		case "hemHome":
			return pairOf(name, 0, teams, live);
		case "hemAway":
			return pairOf(name, 1, teams, live);
		case "hemEndA":
			return lit(name, along[0], BARE);
		case "hemEndB":
			return lit(name, along[1], BARE);
		default:
			return undefined;
	}
};
