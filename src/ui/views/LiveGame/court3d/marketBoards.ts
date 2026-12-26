import { nameOf, periodOf } from "./archBoards.ts";
import { type ArenaAd } from "./arenaAds.ts";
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

// MARKET SQUARE ARENA'S BOARDS, in Indianapolis: a black box of amber lamps under
// one lit sign, others on a square turned cornerwise under it; then one with a
// picture in its middle. On the round wall at the ends signs and a clock, later
// screens and the men's numbers. (Built in tools/court3d-arena/scoreboard.py:
// build_market.)
//   Its team's signs, in order: the first board's `overs` its top, then the left
// end's two and the right end's three; `unders` the two under it. The second's
// `overs` its top two, over the men's numbers, the two under those, over the right
// end's screen on the left and the left end's on the right, on the gate, over the
// ways in upstairs, over the right end's other screen; `unders` its foot's two, the
// two under the screens.

const WHITE = "#f4f2ea";
const BLACK = "#0a0b0d";
const RED = "#ff5a2a";
const AMBER = "#ffb23c";
// (A lit sign nobody's photo lets one read.)
const PLAIN = "#e4e3dc";

const teamsOf = (teams: JumboTeams) =>
	[
		[1, nameOf(teams.home, "HOME")],
		[0, nameOf(teams.away, "VISITOR")],
	] as const;

type Box = (
	x0: number,
	z1: number,
	x1: number,
	z0: number,
	color?: string,
) => void;
const boxOf =
	(ctx: PicPen, at: ReturnType<typeof onFace>["at"]): Box =>
	(x0, z1, x1, z0, color = BLACK) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		ctx.fillStyle = color;
		ctx.fillRect(a, b, c - a, d - b);
	};

// One of its signs, its words the length of it: "A | B" two side by side, the
// second in the first's colors the other way round.
const sign = (
	name: string,
	ad: ArenaAd | undefined,
	bare = PLAIN,
): BoardPic => {
	if (!ad || ad.picture) {
		return lit(name, ad, bare);
	}
	return {
		key: `${name}|${ad.text}`,
		paint: (ctx, w, h) => {
			const parts = ad.text.split(" | ");
			const wide = w / parts.length;
			for (const [i, text] of parts.entries()) {
				const [under, color] = i % 2 ? [ad.fg, ad.bg] : [ad.bg, ad.fg];
				ctx.fillStyle = under;
				ctx.fillRect(Math.floor(i * wide), 0, Math.ceil(wide), h);
				const mid = (i + 0.5) * wide;
				const face = { face: "grotesque" } as const;
				if (ad.sub) {
					fitText(ctx, text, mid, 0.38 * h, 0.66 * h, 0.88 * wide, color, face);
					fitText(ctx, ad.sub, mid, 0.79 * h, 0.3 * h, 0.8 * wide, color, face);
				} else {
					fitText(ctx, text, mid, h / 2, 0.8 * h, 0.88 * wide, color, face);
				}
			}
		},
	};
};

// ---- the first one, of lamps ---------------------------------------------------------

// Off a postcard of the early 1980s. (Feet from its middle, feet up from its foot.)
const LAMPS_HALF = 8.95;
const LAMPS_CLOCK: Clock = {
	half: LAMPS_HALF,
	x: -0.35,
	z: 7.65,
	w: 7,
	h: 1.4,
	color: RED,
};
export const paintMarketLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, LAMPS_HALF);
	const box = boxOf(ctx, at);
	ctx.fillStyle = "#15161a";
	ctx.fillRect(0, 0, w, h);
	// Its sheet of lamps, what it says at a foul drawn.
	const step = dotStep("CHARGE", 12.9 * ft, 0.52 * ft);
	const [mx, my] = at(0, 12.15);
	drawDots(ctx, "CHARGE", mx, my, step, RED);
	// (The clock's box, its thin pale rim.)
	box(-4.05, 8.5, 3.45, 6.8, "#6d5a4b");
	box(-3.95, 8.4, 3.35, 6.9);
	const plate = (
		x0: number,
		x1: number,
		z: number,
		tall: number,
		text = "",
	) => {
		box(x0, z + tall / 2, x1, z - tall / 2, "#fff3d8");
		word(text, (x0 + x1) / 2, z, tall * 0.5, (x1 - x0) * 0.86, "#4a3d33");
	};
	for (const [k, x0, x1, name, score] of [
		[1, -8.2, -4.1, "PACERS", -6.3],
		[0, 3.5, 8.0, "VISITOR", 6.1],
	] as const) {
		plate(x0, x1, 7.65, 1.35, name);
		digits(live?.score?.[k], "888", score, 6.1, 1.25, RED);
		const at0 = k ? -7.4 : 2.35;
		plate(at0, at0 + 4.7, 4.25, 0.75, "TEAM FOULS");
		digits(live?.fouls?.[k], "88", at0 + 3.8, 3.1, 1.15, AMBER);
		// (Nothing here knows what the lamp at its foot counted.)
		digits("", "8", k ? -4.4 : 4.6, 0.8, 1.05, AMBER);
	}
	plate(-1.1, 0.85, 4.25, 0.75, "PERIOD");
	digits(periodOf(live), "8", 0.3, 3.05, 1.2, AMBER);
	paintClock(LAMPS_CLOCK, live)(ctx, w, h);
};

// ---- the second, a picture in its middle ---------------------------------------------

// Off a photo of the late 1980s and a still of 1995.
const FACE_HALF = 8.9;
const FACE_CLOCK: Clock = {
	half: FACE_HALF,
	x: -0.6,
	z: 11.05,
	w: 4.3,
	h: 1.35,
	color: WHITE,
};
export const paintMarketFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, FACE_HALF);
	const box = boxOf(ctx, at);
	ctx.fillStyle = "#1d1416";
	ctx.fillRect(0, 0, w, h);
	// (Its white edge, in at the shoulders.)
	const line = (points: [number, number][], wide: number, color: string) => {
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
		ctx.closePath();
		ctx.stroke();
	};
	line(
		[
			[-6.8, 0.14],
			[6.8, 0.14],
			[8.74, 8.4],
			[8.74, 11.95],
			[-8.74, 11.95],
			[-8.74, 8.4],
		],
		0.24,
		WHITE,
	);
	for (const [n, [k, name]] of teamsOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		// (Of lamps, their ends cut off.)
		const [nx, ny] = at(5.75 * s, 11.55);
		drawDots(ctx, name.slice(0, 9), nx, ny, 0.1 * ft, "#fff0d2");
		const x = 5.75 * s;
		line(
			[
				[x - 1.65, 8.95],
				[x + 1.65, 8.95],
				[x + 1.65, 10.7],
				[x - 1.65, 10.7],
			],
			0.16,
			WHITE,
		);
		digits(live?.score?.[k], "888", x, 9.82, 1.2, WHITE);
		// (A lamp at either side of it, unlit.)
		box(x - 2.2, 10.6, x - 1.95, 9.05, "#4a1c1a");
		box(x + 1.95, 10.6, x + 2.2, 9.05, "#1d3a26");
		digits(live?.fouls?.[k], "88", 2.35 * s, 9.55, 0.85, WHITE);
		word("T.O.L.", 7.45 * s, 7.8, 0.36, 1.3);
	}
	word("PERIOD", 2.75, 11.6, 0.24, 1.3);
	digits(periodOf(live), "8", 2.75, 10.75, 1.1, WHITE);
	word("TEAM", 0, 9.85, 0.36, 1.5);
	word("FOULS", 0, 9.35, 0.36, 1.5);
	const [x0, y0] = at(-6.0, 8.5);
	const [x1, y1] = at(6.0, 0.55);
	ctx.fillStyle = "#101114";
	ctx.fillRect(x0, y0, x1 - x0, y1 - y0);
	paintMark(ctx, [x0, y0, x1 - x0, y1 - y0], teams, logo);
	paintClock(FACE_CLOCK, live)(ctx, w, h);
};
const paintMark = (
	ctx: PicPen,
	[x, y, w, h]: [number, number, number, number],
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	if (logo) {
		drawLogo(ctx, logo, x + w / 2, y + h / 2, 0.9 * h);
	} else {
		fitText(
			ctx,
			nameOf(teams.home, "HOME"),
			x + w / 2,
			y + h / 2,
			0.3 * h,
			0.86 * w,
			WHITE,
			{ face: "condensed" },
		);
	}
};

// ---- on the wall at the ends -----------------------------------------------------------

const WALL_HALF = 3.6;
const WALL_CLOCK: Clock = {
	half: WALL_HALF,
	x: 0,
	z: 2.75,
	w: 6.4,
	h: 2.6,
	color: RED,
};

// The men's: at either side their numbers, their fouls, their points; the score in
// amber lamps between them. Off a photo of 1996.
const MEN_HALF = 16.1;
const COLUMNS = [
	["no", "88", -2.6, AMBER],
	["pf", "8", 0, "#ff4a36"],
	["pts", "88", 2.5, "#7fe05a"],
] as const;
export const paintMarketMen = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits } = onFace(ctx, w, h, MEN_HALF);
	const box = boxOf(ctx, at);
	ctx.fillStyle = "#1c2420";
	ctx.fillRect(0, 0, w, h);
	box(-6.7, 9.9, 6.7, 0.4);
	const dots = (text: string, x: number, z: number, wide: number) => {
		const step = dotStep(text, wide * ft, 0.21 * ft);
		drawDots(ctx, text, ...at(x, z), step, AMBER);
	};
	for (const [n, [k, name]] of teamsOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		dots(name, 3.4 * s, 7.7, 6.1);
		dots(String(live?.score?.[k] ?? ""), 3.4 * s, 4.7, 6);
		const mid = 11.4 * s;
		box(mid - 4.2, 9.9, mid + 4.2, 0.4);
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			for (const [i, cells, x, color] of COLUMNS) {
				digits(man[i], cells, mid + x, 8.75 - row * 1.82, 1.4, color);
			}
		}
	}
};

// ---- which of them a region is ---------------------------------------------------------

export const marketBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	if (!name.startsWith("market")) {
		return undefined;
	}
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	switch (name) {
		case "marketLamps":
			return clockFace(name, LAMPS_CLOCK, live, (ctx, w, h) =>
				paintMarketLamps(ctx, w, h, live),
			);
		case "marketTop":
			return sign(name, overs[0], "#cfc34e");
		case "marketFootA":
			return sign(name, unders[0]);
		case "marketFootB":
			return sign(name, unders[1]);
		case "marketEndA":
			return sign(name, overs[1]);
		case "marketEndB":
			return sign(name, overs[2]);
		case "marketEndC":
			return sign(name, overs[3]);
		case "marketEndD":
			return sign(name, overs[4]);
		case "marketEndE":
			return sign(name, overs[5]);
		case "marketEndBlank":
		case "marketScreenOverC":
			return sign(name, undefined);
		case "marketPink":
			return lit(name, undefined, "#e86a94");
		case "marketMint":
			return lit(name, undefined, "#bfe6d6");
		case "marketClock":
			return clockFace(name, WALL_CLOCK, live, (ctx, w, h) => {
				ctx.fillStyle = BLACK;
				ctx.fillRect(0, 0, w, h);
				paintClock(WALL_CLOCK, live)(ctx, w, h);
			});
		case "marketScore":
			return {
				key: `${name}|${live?.score?.join("-") ?? ""}`,
				paint: (ctx, w, h) => {
					const { digits } = onFace(ctx, w, h, 3.75);
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					digits(live?.score?.[1], "888", -1.85, 2.5, 1.7, AMBER);
					digits(live?.score?.[0], "888", 1.85, 2.5, 1.7, AMBER);
				},
			};
		case "marketFace":
			return clockFace(
				name,
				FACE_CLOCK,
				live,
				(ctx, w, h) => paintMarketFace(ctx, w, h, teams, logo, live),
				`${teams.away?.region}|${!!logo}`,
			);
		case "marketOverA":
			return sign(name, overs[0]);
		case "marketOverB":
			return sign(name, overs[1]);
		case "marketUnderA":
			return sign(name, unders[0]);
		case "marketUnderB":
			return sign(name, unders[1]);
		case "marketMen":
			return {
				key: `${name}|${teams.away?.region ?? ""}|${JSON.stringify([
					live?.score,
					live?.men,
				])}`,
				paint: (ctx, w, h) => paintMarketMen(ctx, w, h, teams, live),
			};
		case "marketMenOver":
			return sign(name, overs[2]);
		case "marketMenA":
			return sign(name, overs[3]);
		case "marketMenB":
			return sign(name, overs[4]);
		case "marketScreen":
			return {
				key: `${name}|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#14171d";
					ctx.fillRect(0, 0, w, h);
					paintMark(ctx, [0, 0, w, h], teams, logo);
				},
			};
		case "marketScreenOverA":
			return sign(name, overs[5]);
		case "marketScreenOverD":
			return sign(name, overs[6]);
		case "marketGate":
			return sign(name, overs[7]);
		case "marketWay":
			return sign(name, overs[8]);
		case "marketScreenOverB":
			return sign(name, overs[9], "#24408c");
		case "marketScreenUnderA":
			return sign(name, unders[2]);
		case "marketScreenUnderB":
			return sign(name, unders[3]);
		default:
			return undefined;
	}
};
