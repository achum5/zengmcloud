import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	arenaSign,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawBulbs, drawLed, gameCells } from "./led.ts";
import { signPic } from "./oldBoards.ts";

// SEATTLE'S BOARDS: KeyArena's of eight sides, four of them digits with the
// place's name down both edges; before it, in the Seattle Center Coliseum, a small
// dark box of bulbs, then four faces of lamps with a white rim. (Built in
// tools/court3d-arena/scoreboard.py: build_key_eight, build_coliseum_box,
// build_coliseum_lamps.)
//   KeyArena's signs, in order: `overs` the red band's, then the two over the
// screens and the one over the digits; `unders` the two under the screens and the
// one under the digits. The Coliseum's: the first over, the first under.

const BLACK = "#0a0a0c";
const WHITE = "#f4f2ea";
const AMBER = "#ffc31f";
const BLANK = "#f3f1e2";

type Digits = (
	value: number | string | undefined,
	cells: string,
	x: number,
	z: number,
	tall: number,
	color?: string,
) => void;
type Word = (
	text: string,
	x: number,
	z: number,
	tall: number,
	wide: number,
	color?: string,
) => void;
// A face in feet: across from its middle, up from its foot.
export const onFace = (ctx: PicPen, w: number, h: number, half: number) => {
	const ft = w / (2 * half);
	const at = (x: number, z: number) => [(x + half) * ft, h - z * ft] as const;
	const digits: Digits = (value, cells, x, z, tall, color = AMBER) => {
		const [px, py] = at(x, z + tall / 2);
		const text = String(value ?? "").padStart(cells.length, " ");
		drawLed(ctx, text, cells, px, py, tall * ft, color);
	};
	const word: Word = (text, x, z, tall, wide, color = WHITE) =>
		fitText(ctx, text, ...at(x, z), (tall * ft) / 0.7, wide * ft, color, {
			face: "condensed",
		});
	return { at, ft, digits, word };
};

// The clock's own box on a face, painted alone as it runs.
export type Clock = {
	half: number;
	// Its middle and its size, in feet.
	x: number;
	z: number;
	w: number;
	h: number;
	color: string;
	bulbs?: boolean;
};
const clockBox =
	(c: Clock) =>
	(w: number, h: number): PicBox => {
		const ft = w / (2 * c.half);
		return [
			Math.round((c.x + c.half - c.w / 2) * ft),
			Math.round(h - (c.z + c.h / 2) * ft),
			Math.round(c.w * ft),
			Math.round(c.h * ft),
		];
	};
export const paintClock =
	(c: Clock, live: JumboLive | undefined) =>
	(ctx: PicPen, w: number, h: number) => {
		const [x, y, bw, bh] = clockBox(c)(w, h);
		cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
			ctx.fillStyle = BLACK;
			ctx.fillRect(x, y, bw, bh);
			const { text, cells } = gameCells(live?.clock ?? "");
			if (c.bulbs) {
				drawBulbs(ctx, text.trim(), x + bw / 2, y, bh, c.color);
			} else {
				drawLed(
					ctx,
					text,
					cells,
					x + bw / 2,
					y + bh * 0.06,
					bh * 0.88,
					c.color,
				);
			}
		});
	};

// ---- KeyArena's digits -----------------------------------------------------------

// Off photos of 2004 and December 2007.
const KEY_HALF = 5.75;
const KEY_CLOCK: Clock = {
	half: KEY_HALF,
	x: 0,
	z: 11.3,
	w: 3.7,
	h: 1.4,
	color: AMBER,
};
const KEY_COLUMNS = [
	["PLY", -1.15, "88"],
	["FL", 0, "8"],
	["PTS", 1.1, "88"],
] as const;
const KEY_WORDS = ["SEATTLE", "CENTER"];
export const paintKeyDigits = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, KEY_HALF);
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const dots = (text: string, x: number, z: number, tall: number) => {
		const step = dotStep(text, 2.7 * ft, (tall * ft) / 7);
		const [px, py] = at(x, z);
		drawDots(ctx, text, px, py - 3.5 * step, step, AMBER);
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 1.95 * s;
		dots(name, mid, 9.95, 0.66);
		digits(live?.score?.[k], "888", mid, 8.95, 1.05);
		word("TIMEOUTS", 2.95 * s, 7.6, 0.3, 1.5);
		digits("", "8", 1.75 * s, 7.6, 0.72);
		for (const [i, [label, off, cells]] of KEY_COLUMNS.entries()) {
			dots(label, mid + off, 6.42, 0.46);
			for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
				const value = [man.no, man.pf, man.pts][i];
				digits(value, cells, mid + off, 5.55 - row * 0.94, 0.74);
			}
		}
		dots("FLS", 2.95 * s, 0.75, 0.6);
		digits(live?.fouls?.[k], "88", 1.5 * s, 0.75, 0.74);
	}
	word("PERIOD", 0, 7.95, 0.3, 1.1);
	digits(periodOf(live), "8", 0, 7.35, 0.72);
	// Down each edge the place's name, a big letter at the head of each word, on
	// black with specks of color: leaning in to the foot as the face does.
	const letters = KEY_WORDS.flatMap((text, i) => [
		...[...text].map((c, j) => ({ c, big: j === 0 })),
		...(i === 0 ? [{ c: "", big: false }] : []),
	]);
	const step = 11.6 / letters.length;
	for (const s of [-1, 1]) {
		for (const [i, { c, big }] of letters.entries()) {
			const z = 11.55 - i * step;
			const x = s * (4.55 + 0.055 * z);
			for (let j = 0; j < 2; j++) {
				const turn = (i * 7 + j * 11 + (s > 0 ? 3 : 0)) % 5;
				const [px, py] = at(x + (j ? 0.42 : -0.42), z + (turn - 2) * 0.12);
				ctx.fillStyle = ["#d8413a", "#e8c23a", "#3f9b5c", "#4a7fc4", "#e58a2e"][
					turn
				]!;
				ctx.fillRect(px, py, Math.max(1, 0.07 * ft), Math.max(1, 0.07 * ft));
			}
			if (c) {
				const [px, py] = at(x, z);
				fitText(ctx, c, px, py, (big ? 1.25 : 0.95) * ft, 0.85 * ft, WHITE, {
					face: "condensed",
				});
			}
		}
	}
	paintClock(KEY_CLOCK, live)(ctx, w, h);
};

// A sign once in the middle of a long face, its color all along it.
const once = (ctx: PicPen, w: number, h: number, ad: ArenaAd) => {
	const wide = Math.min(w, h * 3.6);
	// (As paintAd has it: no edge where the sign itself begins.)
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, ad.bg2);
	g.addColorStop(0.7, ad.bg);
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	paintAd(ctx, (w - wide) / 2, 0, wide, h, ad);
};

// The band: its sponsor's sign, or the building's name on red.
const band = (name: string, teams: JumboTeams, ad: ArenaAd | undefined) => {
	const sign = arenaSign(teams.host ?? teams.home);
	return {
		key: `${name}|${ad?.text ?? sign}|${!!ad?.picture}`,
		paint: (ctx: PicPen, w: number, h: number) => {
			ctx.fillStyle = "#a92a22";
			ctx.fillRect(0, 0, w, h);
			if (ad) {
				once(ctx, w, h, ad);
			} else {
				fitText(ctx, sign, w / 2, h / 2, 0.82 * h, 0.7 * w, WHITE, {
					face: "grotesque",
				});
			}
		},
	};
};
// (A lit sign with nothing known on it: white.)
export const lit = (
	name: string,
	ad: ArenaAd | undefined,
	bare = BLANK,
): BoardPic =>
	ad
		? { ...signPic(name, ad), paint: (ctx, w, h) => once(ctx, w, h, ad) }
		: {
				key: name,
				paint: (ctx, w, h) => {
					ctx.fillStyle = bare;
					ctx.fillRect(0, 0, w, h);
				},
			};

// ---- the Coliseum's box ------------------------------------------------------------

// Off a photo of 1965, too small to read: a strip of letters round its head, a
// white plate over each side's numbers. (Its short faces 5.25 ft half across, its
// long ones 6.75.)
const BULB = "#ffe2b0";
const boxClock = (half: number): Clock => ({
	half,
	x: 0,
	z: 5.0,
	w: 4.5,
	h: 1.15,
	color: BULB,
	bulbs: true,
});
export const paintBoxFace = (
	ctx: PicPen,
	w: number,
	h: number,
	half: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, word } = onFace(ctx, w, h, half);
	ctx.fillStyle = "#17191c";
	ctx.fillRect(0, 0, w, h);
	const plate = (x: number, z: number, wide: number, tall: number) => {
		const [px, py] = at(x - wide / 2, z + tall / 2);
		ctx.fillStyle = "#e4e2d8";
		ctx.fillRect(px, py, wide * ft, tall * ft);
	};
	const bulbs = (value: string, x: number, z: number, tall: number) =>
		drawBulbs(ctx, value, ...at(x, z + tall / 2), tall * ft, BULB);
	plate(0, 7.65, 2 * half - 0.5, 0.75);
	word(
		arenaSign(teams.host ?? teams.home),
		0,
		7.65,
		0.46,
		1.8 * half,
		"#1b1d20",
	);
	for (const [n, [k]] of sidesOf(teams).entries()) {
		const x = (n === 0 ? -1 : 1) * half * 0.66;
		plate(x, 6.45, half * 0.5, 0.55);
		word(n === 0 ? "HOME" : "VISITOR", x, 6.45, 0.34, half * 0.44, "#1b1d20");
		bulbs(String(live?.score?.[k] ?? ""), x, 5.0, 1.45);
		word("FOULS", x, 3.0, 0.32, 1.6);
		bulbs(String(live?.fouls?.[k] ?? ""), x, 1.9, 1.1);
	}
	word("PERIOD", 0, 3.0, 0.32, 1.6);
	bulbs(periodOf(live), 0, 1.9, 1.1);
	paintClock(boxClock(half), live)(ctx, w, h);
};

// ---- the Coliseum's lamps ----------------------------------------------------------

// Off a still of a game in 1992.
const LAMPS_HALF = 12.6;
const LAMPS_CLOCK: Clock = {
	half: LAMPS_HALF,
	x: 0,
	z: 1.15,
	w: 3.6,
	h: 1.2,
	color: "#ffd98a",
};
const LAMP_COLUMNS = [-1.25, 0.05, 1.3] as const;
export const paintLampsFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	alt: boolean,
) => {
	const { at, digits, word } = onFace(ctx, w, h, LAMPS_HALF);
	const color = "#ffd98a";
	// The white rim, the black in it.
	ctx.fillStyle = "#d9dcda";
	ctx.fillRect(0, 0, w, h);
	const box = (x0: number, z1: number, x1: number, z0: number) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		return [a, b, c - a, d - b] as const;
	};
	ctx.fillStyle = BLACK;
	ctx.fillRect(...box(-LAMPS_HALF + 0.4, 11.45, LAMPS_HALF - 0.4, 0.35));
	// The lamps: what they say, in white on orange.
	const [x, y, bw, bh] = box(-7.0, 11.2, 7.0, 2.05);
	ctx.fillStyle = "#c4521c";
	ctx.fillRect(x, y, bw, bh);
	const home = nameOf(teams.home, "HOME");
	const lines = alt ? ["WELCOME", "TO THE", "COLISEUM"] : ["LET'S", "GO", home];
	for (const [i, line] of lines.entries()) {
		const step = dotStep(line, 0.86 * bw, (0.24 * bh) / 7);
		drawDots(
			ctx,
			line,
			x + bw / 2,
			y + bh * (0.2 + 0.3 * i) - 3.5 * step,
			step,
			"#fff6e2",
		);
	}
	for (const [n, [k]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 9.45 * s;
		for (const [row, man] of (live?.men?.[k] ?? []).entries()) {
			for (const [i, value] of [man.no, man.pf, man.pts].entries()) {
				digits(
					value,
					i === 1 ? "8" : "88",
					mid + LAMP_COLUMNS[i]!,
					10.55 - row * 1.08,
					0.86,
					i === 0 ? WHITE : color,
				);
			}
		}
		ctx.fillStyle = "#eceee8";
		ctx.fillRect(...box(mid - 1.9, 5.35, mid + 1.9, 4.6));
		word(
			n === 0 ? home : nameOf(teams.away, "VISITORS"),
			mid,
			4.97,
			0.5,
			3.5,
			"#17191c",
		);
		digits(live?.score?.[k], "888", mid, 3.3, 1.75, color);
		word("FOULS", 7.6 * s, 1.2, 0.36, 1.5);
		digits(live?.fouls?.[k], "88", 5.9 * s, 1.15, 0.9, color);
	}
	word("PERIOD", -3.9, 1.2, 0.36, 1.6);
	digits(periodOf(live), "8", -2.6, 1.15, 0.9, color);
	paintClock(LAMPS_CLOCK, live)(ctx, w, h);
};

// A face with the game's numbers on it, its clock painted alone as it runs.
export const clockFace = (
	name: string,
	clock: Clock,
	live: JumboLive | undefined,
	paint: BoardPic["paint"],
	more: string = "",
): BoardPic => {
	const men = live?.men
		?.flat()
		.map((m) => `${m.no}.${m.pf}.${m.pts}`)
		.join();
	const still = `${name}|${live?.score?.join("-") ?? ""}|${live?.period}|${live?.fouls?.join("-") ?? ""}|${men ?? ""}|${more}`;
	return {
		key: `${still}|${live?.clock ?? ""}`,
		paint,
		...(live
			? {
					clock: {
						still,
						box: clockBox(clock),
						paint: paintClock(clock, live),
					},
				}
			: {}),
	};
};

// ---- which of them a region is -----------------------------------------------------

export const keyBoardPicture = (
	name: string,
	teams: JumboTeams,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	const face = (clock: Clock, paint: BoardPic["paint"], more?: string) =>
		clockFace(name, clock, live, paint, more);
	switch (name) {
		case "keyDigits":
			return face(KEY_CLOCK, (ctx, w, h) =>
				paintKeyDigits(ctx, w, h, teams, live),
			);
		case "keyBand":
		case "keyBandSlim":
			return band(name, teams, overs[0]);
		case "keyTopA":
			return lit(name, overs[1]);
		case "keyTopB":
			return lit(name, overs[2] ?? overs[1]);
		case "keyTopSlim":
			return lit(name, overs[3] ?? overs[1]);
		case "keyFootA":
			return lit(name, unders[0]);
		case "keyFootB":
			return lit(name, unders[1] ?? unders[0]);
		case "keyFootSlim":
			return lit(name, unders[2] ?? unders[0]);
		case "coliseumFace":
		case "coliseumFaceLong": {
			const half = name === "coliseumFace" ? 5.25 : 6.75;
			return face(boxClock(half), (ctx, w, h) =>
				paintBoxFace(ctx, w, h, half, teams, live),
			);
		}
		case "coliseumLamps":
			return face(
				LAMPS_CLOCK,
				(ctx, w, h) => paintLampsFace(ctx, w, h, teams, live, alt),
				String(alt),
			);
		case "coliseumOver":
		case "coliseumUnder": {
			// (Both lit blue, where there's no sign to read.)
			return lit(
				name,
				name === "coliseumOver" ? overs[0] : unders[0],
				"#2430a8",
			);
		}
		default:
			return undefined;
	}
};
