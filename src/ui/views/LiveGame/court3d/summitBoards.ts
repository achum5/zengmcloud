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

// THE SUMMIT'S BOARDS, in Houston (the Compaq Center from 1998): one of lamps at
// either end, three screens over it later, with signs and a small score along both
// long sides' fronts. (Built in tools/court3d-arena/scoreboard.py: build_summit.)
//   Its team's signs, in order: `overs` the big one right of the front's score, the
// one left of it (the other way round from 1999 on), the one over the right end's
// gate; `unders` the two screens at the sides.

const WHITE = "#fff6e2";
const BLACK = "#0a0b0d";
const YELLOW = "#ffd23a";
const RED = "#ff5a2a";
const AMBER = "#ffb23c";
const GREEN = "#7fe04a";

// ---- the ends' -------------------------------------------------------------------------

// Off photos of 1990 and 1994: yellow names, score and clock over a green line of
// lamps, the men in a column at either side under a pale strip. (Feet from its
// middle, feet up from its foot.)
const END_HALF = 17.5;
const END_CLOCK: Clock = {
	half: END_HALF,
	x: 0,
	z: 6.35,
	w: 5.4,
	h: 1.45,
	color: YELLOW,
};
export const paintSummitEnd = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, END_HALF);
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
	) =>
		drawDots(
			ctx,
			text,
			...at(x, z),
			dotStep(text, wide * ft, most * ft),
			color,
		);
	// (A white rim round all of it and beside the columns.)
	box(-END_HALF, 7.6, END_HALF, 0, "#d9d7d0");
	box(-11.1, 7.35, 11.1, 0.25, BLACK);
	const period = periodOf(live);
	for (const [k, s] of [
		[1, -1],
		[0, 1],
	] as const) {
		const name = k ? nameOf(teams.home, "HOME") : nameOf(teams.away, "VISITOR");
		const [x0, x1] = s < 0 ? [-17.25, -11.4] : [11.4, 17.25];
		box(x0, 7.35, x1, 0.25, BLACK);
		box(x0, 7.35, x1, 6.6, "#fff0c8");
		for (const [x, label] of [
			[-1.9, "NO"],
			[0.05, "FL"],
			[1.8, "PTS"],
		] as const) {
			word(label, 14.33 * s + x, 6.97, 0.42, 1.5, "#2a2419");
		}
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			const z = 5.9 - row * 1.22;
			digits(man.no, "88", 14.33 * s - 1.9, z, 0.92, RED);
			digits(man.pf, "8", 14.33 * s + 0.05, z, 0.92, GREEN);
			digits(man.pts, "88", 14.33 * s + 1.8, z, 0.92, YELLOW);
		}
		dots(name.slice(0, 11), 7.0 * s, 7.05, 6.6, 0.14, YELLOW);
		digits(live?.score?.[k], "888", 6.7 * s, 4.65, 1.9, YELLOW);
		word("FOULS", 8.1 * s, 2.85, 0.42, 2.4, WHITE);
		digits(live?.fouls?.[k], "88", 8.1 * s, 1.5, 1.35, WHITE);
	}
	word("PERIOD", 0, 5.2, 0.36, 2, WHITE);
	digits(period, "8", 0, 4.05, 1.3, YELLOW);
	const home = nameOf(teams.home, "HOME");
	dots(home, 0, 2.55, 10, 0.27, GREEN);
	paintClock(END_CLOCK, live)(ctx, w, h);
};

// ---- along the long sides' fronts ----------------------------------------------------------

// The clock of the small score there, in 1998 and from 1999 on.
const BLOCK_CLOCK: Clock = {
	half: 6,
	x: 0,
	z: 1.95,
	w: 4.6,
	h: 1.35,
	color: WHITE,
};
const ZONE_CLOCK: Clock = {
	half: 14,
	x: 0.1,
	z: 1.75,
	w: 4.6,
	h: 1.4,
	color: WHITE,
};
const score = (
	name: string,
	clock: Clock,
	live: JumboLive | undefined,
	far: number,
	framed: boolean,
) =>
	clockFace(name, clock, live, (ctx, w, h) => {
		const { at, ft, digits } = onFace(ctx, w, h, clock.half);
		ctx.fillStyle = BLACK;
		ctx.fillRect(0, 0, w, h);
		if (framed) {
			// (Windows with a white edge.)
			ctx.strokeStyle = "#d8dcdc";
			ctx.lineWidth = 0.16 * ft;
			for (const [x, wide] of [
				[-far, 3.6],
				[0.1, 5.4],
				[far, 3.6],
			] as const) {
				const [a, b] = at(x - wide / 2, 2.75);
				ctx.strokeRect(a, b, wide * ft, 2.05 * ft);
			}
		}
		digits(live?.score?.[1], "888", -far, 1.75, framed ? 1.35 : 1.0, AMBER);
		digits(live?.score?.[0], "888", far, 1.75, framed ? 1.35 : 1.0, AMBER);
		digits(
			periodOf(live),
			"8",
			0,
			framed ? 0.35 : 0.65,
			framed ? 0.5 : 0.9,
			RED,
		);
		paintClock(clock, live)(ctx, w, h);
	});

// One of its signs: "A | B" side by side, one under the other where it isn't wide;
// "*" its team's mark on white, as wide as it is tall; an empty one a bare half in
// its letters' color.
const sign = (
	name: string,
	ad: ArenaAd | undefined,
	logo: PicCanvas | undefined,
	bare: string,
): BoardPic => {
	const parts = ad?.text.split("|").map((part) => part.trim()) ?? [];
	if (!ad || ad.picture || parts.length < 2) {
		return lit(name, ad, bare);
	}
	return {
		key: `${name}|${ad.text}|${!!logo}`,
		paint: (ctx, w, h) => {
			if (w < 1.6 * h) {
				ctx.fillStyle = ad.bg;
				ctx.fillRect(0, 0, w, h);
				const tall = h / (parts.length + 0.6);
				for (const [i, part] of parts.entries()) {
					const y = h / 2 + (i - (parts.length - 1) / 2) * tall;
					fitText(ctx, part, w / 2, y, 1.05 * tall, 0.86 * w, ad.fg, {
						face: "serif",
					});
				}
				return;
			}
			const mark = 1.5 * h;
			const marks = parts.filter((part) => part === "*").length;
			const rest = (w - marks * mark) / Math.max(1, parts.length - marks);
			let x = 0;
			for (const part of parts) {
				const wide = part === "*" ? mark : rest;
				ctx.fillStyle = part === "*" ? "#f2f3f1" : part ? ad.bg : ad.fg;
				ctx.fillRect(Math.floor(x), 0, Math.ceil(wide), h);
				if (part === "*") {
					if (logo) {
						drawLogo(ctx, logo, x + wide / 2, h / 2, 0.86 * h);
					}
				} else if (part) {
					fitText(ctx, part, x + wide / 2, h / 2, 0.72 * h, 0.9 * wide, ad.fg, {
						face: "grotesque",
					});
				}
				x += wide;
			}
		},
	};
};
const plain = (name: string, color: string): BoardPic =>
	lit(name, undefined, color);

// ---- which of them a region is ---------------------------------------------------------

export const summitBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	if (!name.startsWith("summit")) {
		return undefined;
	}
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	switch (name) {
		case "summitEnd":
			return clockFace(
				name,
				END_CLOCK,
				live,
				(ctx, w, h) => paintSummitEnd(ctx, w, h, teams, live),
				teams.away?.region,
			);
		case "summitScreen":
			return {
				key: `${name}|${!!logo}`,
				paint: (ctx, w, h) => {
					// (Thrown on it by a lamp: pale even where it is dark.)
					ctx.fillStyle = "#33375a";
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h / 2, 0.8 * h);
					} else {
						const home = nameOf(teams.home, "HOME");
						fitText(ctx, home, w / 2, h / 2, 0.3 * h, 0.86 * w, WHITE, {
							face: "condensed",
						});
					}
				},
			};
		case "summitSlideA":
			return sign(name, unders[0], logo, "#a9cfd2");
		case "summitSlideB":
			return sign(name, unders[1], logo, "#8fc3e6");
		case "summitStripA":
			return sign(name, overs[0], logo, "#dfe3e2");
		case "summitStripB":
			return sign(name, overs[1], logo, "#dfe3e2");
		case "summitGate":
			return sign(name, overs[2], logo, "#dfe3e2");
		case "summitTeam": {
			// (A line of lamps.)
			const home = nameOf(teams.home, "HOME");
			return {
				key: `${name}|${home}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = BLACK;
					ctx.fillRect(0, 0, w, h);
					const step = dotStep(home, 0.92 * w, h / 9);
					drawDots(ctx, home, w / 2, h / 2 - 3.5 * step, step, "#ffe76a");
				},
			};
		}
		case "summitBlock":
			return score(name, BLOCK_CLOCK, live, 4.3, false);
		case "summitZone":
			return score(name, ZONE_CLOCK, live, 8.3, true);
		// (No still lets one read these.)
		case "summitRed":
			return plain(name, "#e4e9ec");
		case "summitBlue":
			return sign(name, overs[1], logo, "#1d2f7a");
		case "summitDim":
			return {
				key: name,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#dfe9e8";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = "#b3261b";
					ctx.fillRect(0, 0, 0.24 * w, h);
					ctx.fillStyle = "#24479b";
					ctx.fillRect(0, 0, 0.24 * w, 0.62 * h);
					// (A star on it.)
					ctx.fillStyle = WHITE;
					ctx.beginPath();
					for (let i = 0; i < 10; i++) {
						const r = (i % 2 ? 0.09 : 0.23) * h;
						const a = (Math.PI * i) / 5 - Math.PI / 2;
						ctx.lineTo(0.12 * w + r * Math.cos(a), 0.31 * h + r * Math.sin(a));
					}
					ctx.fill();
				},
			};
		default:
			return undefined;
	}
};
