import { nameOf, periodOf } from "./archBoards.ts";
import { type ArenaAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { dotStep, drawDots, twoLines } from "./dotLetters.ts";
import {
	arenaSign,
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";
import { signPic } from "./oldBoards.ts";

// REUNION ARENA'S BOARDS, in Dallas: the blue one over the floor, its middle a
// sheet of colored lamps in the 1980s and a video screen later, the building's
// name and the team's down its corners; along the upper level's front signs, and
// with the screens a run of dark boards in blue frames, the score in the middle of
// each end's. (Built in tools/court3d-arena/scoreboard.py: build_reunion.)
//   Its team's signs, in order: `overs` the one over each side, then those on the
// upper level's front; `unders` the two under each side.

const WHITE = "#f4f2ea";
const BLACK = "#0a0b0d";
const BLUE = "#2b62ad";
// (Where nobody knows its sign: its own blue, unlit.)
const DEEP = "#1c3f73";
const GREEN = "#2f9c68";
const LAMPS = "#ffe9ae";
const GOLD = "#ffc93c";

const townOf = (team: JumboTeams["home"], fallback: string) =>
	nameOf(team, fallback, true);
// The home side on the left: [which it is of a score, the town].
const townsOf = (teams: JumboTeams) =>
	[
		[1, townOf(teams.home, "HOME")],
		[0, townOf(teams.away, "GUEST")],
	] as const;

// ---- a side of it ------------------------------------------------------------------

// Off photos of 1993 and 2008. (Feet from its middle, feet up from its foot.)
const HALF = 12.65;
const CLOCK: Clock = {
	half: HALF,
	x: -0.95,
	z: 12.2,
	w: 5.1,
	h: 1.5,
	color: LAMPS,
};
const COLUMNS = [
	["no", "88", -1.05],
	["pf", "8", 0.17],
	["pts", "88", 1.12],
] as const;
export const paintReunionFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, HALF);
	const box = (
		x0: number,
		z1: number,
		x1: number,
		z0: number,
		color = BLACK,
	) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		ctx.fillStyle = color;
		ctx.fillRect(a, b, c - a, d - b);
	};
	// (Green between two pale lines.)
	const trim = (points: [number, number][], closed: boolean) => {
		for (const [wide, color] of [
			[0.34, "#a9d3c4"],
			[0.2, GREEN],
		] as const) {
			ctx.strokeStyle = color;
			ctx.lineWidth = wide * ft;
			ctx.lineJoin = "round";
			ctx.beginPath();
			for (const [i, [x, z]] of points.entries()) {
				if (i) {
					ctx.lineTo(...at(x, z));
				} else {
					ctx.moveTo(...at(x, z));
				}
			}
			if (closed) {
				ctx.closePath();
			}
			ctx.stroke();
		}
	};
	ctx.fillStyle = BLUE;
	ctx.fillRect(0, 0, w, h);
	trim(
		[
			[-11.35, 0.36],
			[11.35, 0.36],
			[12.15, 13.45],
			[-12.15, 13.45],
		],
		true,
	);
	trim(
		[
			[-4.85, 13.45],
			[-4.85, 10.85],
			[4.85, 10.85],
			[4.85, 13.45],
		],
		false,
	);
	box(-4.35, 13.05, 2.25, 11.3);
	box(2.6, 13.05, 4.35, 11.3);
	digits(periodOf(live), "8", 3.47, 12.35, 1.1, LAMPS);
	word("PERIOD", 3.47, 11.55, 0.26, 1.5);
	for (const [n, [k, name]] of townsOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 9.35 * s;
		box(mid - 2.55, 12.65, mid + 2.55, 11.25);
		const step = dotStep(name, 4.8 * ft, 0.13 * ft);
		const [nx, ny] = at(mid, 11.95);
		drawDots(ctx, name, nx, ny - 3.5 * step, step, GOLD);
		// Its score in a white frame, a red lamp and a green one beside it.
		box(mid - 1.7, 10.6, mid + 1.7, 8.55, WHITE);
		box(mid - 1.5, 10.4, mid + 1.5, 8.75);
		digits(live?.score?.[k], "888", mid, 9.57, 1.3, LAMPS);
		box(mid - 2.15, 10.5, mid - 1.8, 8.65, "#b5342c");
		box(mid + 1.8, 10.5, mid + 2.15, 8.65, "#23744c");
		word("PLAYER  FOULS  POINTS", mid, 8.12, 0.42, 4.3);
		box(mid - 1.85, 7.75, mid + 1.85, 3.35);
		for (const x of [-0.35, 0.62]) {
			box(mid + x - 0.05, 7.75, mid + x + 0.05, 3.35, WHITE);
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			for (const [i, cells, x] of COLUMNS) {
				digits(man[i], cells, mid + x, 7.32 - row * 0.87, 0.64, LAMPS);
			}
		}
		word("TEAM FOULS", mid - 1.05, 2.72, 0.36, 2.2);
		word("FULL/20", mid + 1.35, 2.72, 0.36, 1.5);
		box(mid - 2.0, 2.25, mid + 2.0, 1.2);
		digits(live?.fouls?.[k], "88", mid - 1.1, 1.72, 0.82, LAMPS);
		// (The timeouts left, their two kinds: nothing here knows them.)
		ctx.strokeStyle = WHITE;
		ctx.lineWidth = 0.09 * ft;
		ctx.beginPath();
		ctx.moveTo(...at(mid + 1.15, 1.3));
		ctx.lineTo(...at(mid + 1.5, 2.15));
		ctx.stroke();
		word("TIMEOUTS", mid + 1.2, 0.84, 0.3, 1.6);
	}
	paintClock(CLOCK, live)(ctx, w, h);
};

// Its middle: the home side's mark on a dark screen between shots of the game.
const paintScreen = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	ctx.fillStyle = "#17191d";
	ctx.fillRect(0, 0, w, h);
	if (logo) {
		drawLogo(ctx, logo, w / 2, h / 2, 0.84 * h);
	} else {
		fitText(
			ctx,
			nameOf(teams.home, "HOME"),
			w / 2,
			h / 2,
			0.3 * h,
			0.86 * w,
			WHITE,
			{ face: "condensed" },
		);
	}
};
// Before that, of lamps, white and green ones: a welcome, who plays.
const LONG = 14;
export const paintReunionLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const sign = arenaSign(teams.host ?? teams.home);
	const lines: [string, string][] = [
		["WELCOME TO", "#5fe39a"],
		...(sign.length <= LONG ? [sign] : twoLines(sign, LONG)).map(
			(line): [string, string] => [line, WHITE],
		),
		["", WHITE],
		[townOf(teams.away, "GUEST").slice(0, LONG), WHITE],
		[`AT ${townOf(teams.home, "HOME")}`.slice(0, LONG), "#5fe39a"],
	];
	const row = h / (lines.length + 0.6);
	const step = Math.min(dotStep("8".repeat(LONG), 0.94 * w, 9), row / 9);
	for (const [i, [text, color]] of lines.entries()) {
		drawDots(ctx, text, w / 2, (i + 0.4) * row, step, color);
	}
};

// Words down one of its corners, a letter under the other. (Narrower toward its
// foot.)
const paintDown = (ctx: PicPen, w: number, h: number, words: string) => {
	ctx.fillStyle = BLUE;
	ctx.fillRect(0, 0, w, h);
	const step = (0.94 * h) / Math.max(12, words.length);
	for (const [i, letter] of [...words].entries()) {
		fitText(
			ctx,
			letter,
			w / 2,
			0.03 * h + (i + 0.5) * step,
			1.05 * step,
			0.3 * w,
			WHITE,
			{ face: "grotesque" },
		);
	}
};

// ---- on the upper level's front ----------------------------------------------------

const framed = (ctx: PicPen, w: number, h: number) => {
	const rim = Math.max(1, Math.round(0.07 * h));
	ctx.fillStyle = BLUE;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = "#191b1d";
	ctx.fillRect(rim, rim, w - 2 * rim, h - 2 * rim);
};
const TIME_HALF = 6.55;
const TIME_CLOCK: Clock = {
	half: TIME_HALF,
	x: 0,
	z: 1.62,
	w: 4.4,
	h: 1.3,
	color: LAMPS,
};
export const paintReunionTime = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	framed(ctx, w, h);
	const { digits, word } = onFace(ctx, w, h, TIME_HALF);
	for (const [k, x, name] of [
		[1, -4.4, "HOME"],
		[0, 4.4, "GUEST"],
	] as const) {
		word(name, x, 2.42, 0.32, 2);
		digits(live?.score?.[k], "888", x, 1.35, 1.2, LAMPS);
	}
	word("GAME TIME", 0, 0.52, 0.24, 2.6);
	paintClock(TIME_CLOCK, live)(ctx, w, h);
};

// ---- which of them a region is -----------------------------------------------------

export const reunionBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	if (!name.startsWith("reunion")) {
		return undefined;
	}
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	const sign = arenaSign(teams.host ?? teams.home);
	const home = teams.host ?? teams.home;
	const down = (words: string): BoardPic => ({
		key: `${name}|${words}`,
		paint: (ctx, w, h) => paintDown(ctx, w, h, words),
	});
	const front = (ad: ArenaAd | undefined): BoardPic =>
		ad ? lit(name, ad) : { key: name, paint: framed };
	switch (name) {
		case "reunionFace":
			return clockFace(
				name,
				CLOCK,
				live,
				(ctx, w, h) => paintReunionFace(ctx, w, h, teams, live),
				teams.away?.region,
			);
		case "reunionScreen":
			return {
				key: `${name}|${!!logo}`,
				paint: (ctx, w, h) => paintScreen(ctx, w, h, teams, logo),
			};
		case "reunionLamps":
			return {
				key: `${name}|${sign}|${teams.away?.region ?? ""}`,
				paint: (ctx, w, h) => paintReunionLamps(ctx, w, h, teams),
			};
		case "reunionOver":
			// (One sign, three times along it.)
			return overs[0]
				? {
						key: `${name}|${overs[0].text}|${!!overs[0].picture}`,
						paint: (ctx, w, h) => {
							const third = signPic(name, overs[0]);
							for (let i = 0; i < 3; i++) {
								ctx.save();
								ctx.translate((i * w) / 3, 0);
								third.paint(ctx, w / 3, h);
								ctx.restore();
							}
						},
					}
				: lit(name, undefined, DEEP);
		case "reunionUnderA":
			return lit(name, unders[0], DEEP);
		case "reunionUnderB":
			return lit(name, unders[1], DEEP);
		case "reunionPostA":
			return down(sign);
		case "reunionPostB":
			return down(
				`${townOf(home, "")} ${nameOf(home, "HOME")}`.trim().slice(0, 24),
			);
		case "reunionLamp":
			return lit(name, undefined, "#fffaf0");
		case "reunionSignA":
			return front(overs[1]);
		case "reunionSignB":
			return front(overs[2]);
		case "reunionSignC":
			return front(overs[3]);
		case "reunionSignD":
			return front(overs[4]);
		case "reunionDark":
			return front(undefined);
		case "reunionTime":
			return clockFace(name, TIME_CLOCK, live, (ctx, w, h) =>
				paintReunionTime(ctx, w, h, live),
			);
		default:
			return undefined;
	}
};
