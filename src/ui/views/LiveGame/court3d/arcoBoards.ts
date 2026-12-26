import { nameOf, paintMark, periodOf, plain, sidesOf } from "./archBoards.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	arenaSign,
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
	type PicBox,
} from "./jumbotron.ts";
import { drawLed, gameCells } from "./led.ts";
import { signPic } from "./oldBoards.ts";
import type { SideSums } from "./scoreBug.ts";

// ARCO ARENA'S BOARDS: a face of digits under a screen of LCD tiles, later a lit
// one with signs round it; the two sides' sums at the corners of the hall; along
// the upper level's front lit signs, boards of lamps between them, the score in
// the middle. (Built in tools/court3d-arena/scoreboard.py: build_arco.)
//   Its team's signs, in order: `unders` the two at the foot, the one under the
// clock, the one in the middle of the digits; `overs` the ones over and under the
// screen, down its corners, down the digits' corners (the lit one's), either side
// of the sums. The front's: a side's six from the left, an end's four, three on one pair
// of corners, three on the other.

const BLACK = "#0a0a0c";
const WHITE = "#f6f4ea";
const AMBER = "#ffcf4a";
const RED = "#ff5030";
const LAMPS = "#ffa640";

// ---- the digits ------------------------------------------------------------------

// Off photos of 1992 and 2011. (Feet from its middle, feet up in the hall.)
const FACE = { half: 9.2, foot: 33.5, top: 44.2 };
type Look = {
	// The names' plate and letters, the score's and the clock's digits.
	plate?: string;
	names: string;
	digits: string;
	// How many of its men each side has up.
	men: number;
};
const LOOKS: Record<string, Look> = {
	arcoTwoFace: { names: AMBER, digits: "#ffe9a8", men: 2 },
	arcoFace: { names: AMBER, digits: "#ffe9a8", men: 5 },
	arcoLedFace: {
		plate: "#5d8f8d",
		names: "#f2fbf4",
		digits: "#eefaf2",
		men: 5,
	},
};
const feet = (w: number, h: number) => (x: number, z: number) =>
	[
		((x + FACE.half) / (2 * FACE.half)) * w,
		((FACE.top - z) / (FACE.top - FACE.foot)) * h,
	] as const;
const boxOf = (
	w: number,
	h: number,
	x0: number,
	top: number,
	x1: number,
	foot: number,
): PicBox => {
	const at = feet(w, h);
	const [a, b] = at(x0, top);
	const [c, d] = at(x1, foot);
	return [Math.round(a), Math.round(b), Math.round(c - a), Math.round(d - b)];
};
const clockBox = (w: number, h: number) => boxOf(w, h, -3.3, 43.5, 3.1, 42.05);
const paintClock =
	(look: Look) =>
	(ctx: PicPen, w: number, h: number, live: JumboLive | undefined) => {
		const [x, y, bw, bh] = clockBox(w, h);
		cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
			ctx.fillStyle = BLACK;
			ctx.fillRect(x, y, bw, bh);
			const { text, cells } = gameCells(live?.clock ?? "");
			drawLed(
				ctx,
				text,
				cells,
				x + bw / 2,
				y + bh * 0.08,
				bh * 0.84,
				look.digits,
			);
		});
	};
const COLUMNS = [-2.0, 0, 1.5];
export const paintArcoFace = (
	ctx: PicPen,
	w: number,
	h: number,
	look: Look,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const at = feet(w, h);
	const ft = w / (2 * FACE.half);
	const { unders = [], own } = teams.painted ?? {};
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const digits = (
		value: number | string | undefined,
		cells: string,
		x: number,
		z: number,
		tall: number,
		color: string,
	) => {
		const [px, py] = at(x, z + tall / 2);
		const text = String(value ?? "").padStart(cells.length, " ");
		drawLed(ctx, text, cells, px, py, tall * ft, color);
	};
	const word = (text: string, x: number, z: number, wide: number) => {
		const [px, py] = at(x, z);
		fitText(ctx, text, px, py, 0.82 * ft, wide * ft, WHITE, {
			face: "condensed",
		});
	};
	const frame = (x0: number, top: number, x1: number, foot: number) => {
		ctx.strokeStyle = "#d8d8d2";
		ctx.lineWidth = 0.13 * ft;
		ctx.strokeRect(...boxOf(w, h, x0, top, x1, foot));
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 6.4 * s;
		if (look.plate) {
			ctx.fillStyle = look.plate;
			ctx.fillRect(...boxOf(w, h, mid - 2.5, 43.75, mid + 2.5, 42.65));
		}
		const [nx, ny] = at(mid, 43.2);
		const step = dotStep(name, 4.8 * ft, 0.125 * ft);
		drawDots(ctx, name, nx, ny - 3.5 * step, step, look.names);
		frame(mid - 1.9, 42.3, mid + 1.9, 40.8);
		digits(live?.score?.[k], "888", mid, 41.55, 1.12, look.digits);
		word("PLAYER  FOUL  POINTS", mid, 40.15, 4.9);
		const men = live?.men?.[k] ?? [];
		for (let row = 0; row < look.men; row++) {
			const man = men[row];
			const z = 39.05 - row * 1.14;
			digits(man?.no, "88", mid + COLUMNS[0]! + 0.35, z, 0.92, AMBER);
			digits(man?.pf, "8", mid + COLUMNS[1]!, z, 0.92, RED);
			digits(man?.pts, "88", mid + COLUMNS[2]!, z, 0.92, RED);
		}
		digits("", "8", 3.3 * s, 39.05, 0.8, AMBER);
		digits(live?.fouls?.[k], "88", 3.15 * s, 38.0, 0.8, look.digits);
	}
	word("TIME OUTS LEFT", 0, 39.05, 4.4);
	word("TEAM FOULS", 0, 38.0, 3.8);
	frame(-3.65, 43.8, 3.65, 39.62);
	const sign = (
		ad: ArenaAd | undefined,
		...[x0, top, x1, foot]: [number, number, number, number]
	) => {
		if (ad && own) {
			paintAd(ctx, ...boxOf(w, h, x0, top, x1, foot), ad);
		}
	};
	sign(unders[2], -3.4, 41.85, 1.6, 39.85);
	sign(unders[3], -3.75, 37.35, 3.75, 33.75);
	digits(periodOf(live), "8", 2.6, 41.2, 1.0, look.digits);
	const [px, py] = at(2.6, 40.25);
	fitText(ctx, "PERIOD", px, py, 0.45 * ft, 1.5 * ft, WHITE, {
		face: "condensed",
	});
	paintClock(look)(ctx, w, h, live);
};

// ---- round the screen ------------------------------------------------------------

// Its corners: a sponsor's letters one under another - or, a longer name, up it.
const paintDown = (ctx: PicPen, w: number, h: number, ad: ArenaAd) => {
	const g = ctx.createLinearGradient(0, 0, w, 0);
	g.addColorStop(0, ad.bg2);
	g.addColorStop(0.5, ad.bg);
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	const letters = [...ad.text.replaceAll(/\W/g, "")];
	if (letters.length > 4) {
		ctx.save();
		ctx.translate(w / 2, h / 2);
		ctx.rotate(-Math.PI / 2);
		fitText(ctx, ad.text, 0, 0, w * 0.72, h * 0.88, ad.fg, {
			face: ad.face ?? "condensed",
		});
		ctx.restore();
		return;
	}
	const step = (0.9 * h) / Math.max(1, letters.length);
	for (const [i, letter] of letters.entries()) {
		fitText(
			ctx,
			letter.toUpperCase(),
			w / 2,
			h / 2 + (i - (letters.length - 1) / 2) * step,
			Math.min(step, w) * 1.12,
			w * 0.74,
			ad.fg,
			{ face: "condensed" },
		);
	}
};
const down = (name: string, ad: ArenaAd | undefined, bare: string): BoardPic =>
	ad
		? {
				key: `${name}|${ad.text}`,
				paint: (ctx, w, h) => paintDown(ctx, w, h, ad),
			}
		: plain(name, bare);

// The LCD's case: what the maker calls it over it, his name under it.
const paintCase = (
	ctx: PicPen,
	w: number,
	h: number,
	[over, under]: ArenaAd[],
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const put = (text: string, y: number, wide: number) =>
		fitText(ctx, text, w / 2, y * h, 0.065 * h, wide * w, WHITE, {
			face: "grotesque",
		});
	put(over?.text ?? "", 0.095, 0.5);
	put(under?.text ?? "", 0.955, 0.34);
};
// Its picture, in tiles.
const paintLcd = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	paintMark(ctx, [0, 0, w, h], teams, logo);
	ctx.fillStyle = "rgba(20, 24, 40, 0.22)";
	for (let i = 1; i < 24; i++) {
		ctx.fillRect(Math.round((i * w) / 24), 0, 1, h);
	}
	for (let i = 1; i < 18; i++) {
		ctx.fillRect(0, Math.round((i * h) / 18), w, 1);
	}
};
// The later one's: the home side's color, lines across it either side of the
// screen, a sign over the screen and one under it.
const paintPanel = (
	ctx: PicPen,
	w: number,
	h: number,
	color: string,
	[over, under]: ArenaAd[],
) => {
	const g = ctx.createLinearGradient(0, 0, w, 0);
	g.addColorStop(0, "#241c3a");
	g.addColorStop(0.5, color);
	g.addColorStop(1, color);
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = "rgba(235, 235, 255, 0.6)";
	const left = w * 0.19;
	for (let i = 0; i < 22; i++) {
		const long = w * (0.09 + 0.08 * Math.sin((Math.PI * i) / 21));
		ctx.fillRect(left - long, h * (0.06 + 0.04 * i), long, 1);
		ctx.fillRect(w - left, h * (0.06 + 0.04 * i), long, 1);
	}
	const x = w * 0.2;
	for (const [ad, y, tall] of [
		[over, 0.01, 0.18],
		[under, 0.835, 0.155],
	] as const) {
		if (ad) {
			paintAd(ctx, x, y * h, w - 2 * x, tall * h, ad);
		}
	}
};

// ---- round the hall ----------------------------------------------------------------

const HALVES = [
	["HOME", 1],
	["GUEST", 0],
] as const;
const tallyClockBox = (w: number, h: number): PicBox => [
	Math.round(0.33 * w),
	Math.round(0.03 * h),
	Math.round(0.34 * w),
	Math.round(0.42 * h),
];
const paintTallyClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const [x, y, bw, bh] = tallyClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = BLACK;
		ctx.fillRect(x, y, bw, bh);
		const { text, cells } = gameCells(live?.clock ?? "");
		drawLed(ctx, text, cells, x + bw / 2, y + bh * 0.1, bh * 0.8, AMBER);
	});
};
const paintTally = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	for (const [n, [text, k]] of HALVES.entries()) {
		const x = (n === 0 ? 0.13 : 0.87) * w;
		fitText(ctx, text, x, 0.2 * h, 0.32 * h, 0.2 * w, WHITE, {
			face: "condensed",
		});
		ctx.strokeStyle = "#c9c9c4";
		ctx.lineWidth = 0.03 * h;
		ctx.strokeRect(x - 0.1 * w, 0.42 * h, 0.2 * w, 0.5 * h);
		const value = String(live?.score?.[k] ?? "").padStart(3, " ");
		drawLed(ctx, value, "888", x, 0.49 * h, 0.36 * h, "#ffe9a8");
	}
	// (A sign lit from behind under the clock, blank.)
	ctx.fillStyle = "#f3f1e2";
	ctx.fillRect(0.27 * w, 0.5 * h, 0.46 * w, 0.44 * h);
	paintTallyClock(ctx, w, h, live);
};

type Row = [string, (s: SideSums) => number, string?];
const percent = (made: number, of: number) =>
	of > 0 ? Math.round((100 * made) / of) : 0;
const boards = (s: SideSums) => s.orb + s.drb;
const SUMS: Record<string, Row[]> = {
	arcoSumsA: [
		["BLOCKED SHOTS", (s) => s.blk],
		["REBOUNDS", boards],
		["STEALS", (s) => s.stl],
		["TOTAL", (s) => s.blk + boards(s) + s.stl, RED],
	],
	arcoSumsB: [
		["FIELD GOAL %", (s) => percent(s.fg, s.fga)],
		["FREE THROW %", (s) => percent(s.ft, s.fta)],
		["ASSISTS", (s) => s.ast],
		["TURNOVERS", (s) => s.tov],
	],
};
const paintSums = (
	ctx: PicPen,
	w: number,
	h: number,
	rows: Row[],
	teams: JumboTeams,
	sums: JumboLive["sums"],
	// (A blank sign under them, lit from behind, before the lamps.)
	blank: boolean,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const put = (
		text: string,
		x: number,
		y: number,
		wide: number,
		color = WHITE,
	) =>
		fitText(ctx, text, x * w, y * h, 0.125 * h, wide * w, color, {
			face: "grotesque",
		});
	put(nameOf(teams.home, "HOME"), 0.27, 0.1, 0.4);
	put("GUEST", 0.76, 0.1, 0.4);
	for (const [row, [text, of, color]] of rows.entries()) {
		const y = 0.27 + row * 0.165;
		put(text, 0.5, y, 0.56, color);
		for (const [n, [, k]] of HALVES.entries()) {
			const value = sums ? String(of(sums[k])).padStart(3, " ") : "";
			const x = (n === 0 ? 0.11 : 0.89) * w;
			drawLed(ctx, value, "888", x, (y - 0.06) * h, 0.12 * h, RED);
		}
	}
	if (blank) {
		ctx.fillStyle = "#f3f1e2";
		ctx.fillRect(0.02 * w, 0.83 * h, 0.96 * w, 0.16 * h);
		return;
	}
	const cheer = `GO ${nameOf(teams.home, "HOME")}!`;
	const step = dotStep(cheer, 0.8 * w, (0.11 * h) / 7);
	drawDots(ctx, cheer, w / 2, 0.875 * h, step, LAMPS);
};

// The front's signs, four across, each in the middle of its place (a side's are
// shorter than the others): round again from the first where fewer are known.
const paintSigns = (ctx: PicPen, w: number, h: number, ads: ArenaAd[]) => {
	const [long, tall] = [w / 4, h / 4];
	for (let i = 0; i < 16; i++) {
		const [x, y] = [(i % 4) * long, Math.floor(i / 4) * tall];
		const ad = ads.length > 0 ? ads[i % ads.length] : undefined;
		ctx.fillStyle = ad?.bg ?? "#f3f1e2";
		ctx.fillRect(x, y, long, tall);
		if (ad) {
			// (Its name once.)
			const wide = Math.min(i < 6 ? (long * 11.6) / 14 : long, tall * 4.1);
			paintAd(ctx, x + (long - wide) / 2, y, wide, tall, ad);
		}
	}
};

// ---- which of them a region is -----------------------------------------------------

export const arcoBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	alt: boolean,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { own, ...painted } = teams.painted ?? {};
	const {
		overs = [],
		unders = [],
		ribbon = [],
	} = own ? (painted as NonNullable<JumboTeams["painted"]>) : {};
	const home = teams.home;
	const scores = `${live?.score?.join("-") ?? ""}|${live?.period}|${live?.fouls?.join("-") ?? ""}`;
	const look = LOOKS[name];
	if (look) {
		const men = live?.men
			?.flat()
			.map((m) => `${m.no}.${m.pf}.${m.pts}`)
			.join();
		const signs = unders.map((ad) => !!ad.picture).join();
		const still = `${name}|${scores}|${men ?? ""}|${signs}`;
		return {
			key: `${still}|${live?.clock ?? ""}`,
			paint: (ctx, w, h) => paintArcoFace(ctx, w, h, look, teams, live),
			...(live
				? {
						clock: {
							still,
							box: clockBox,
							paint: (ctx, w, h) => paintClock(look)(ctx, w, h, live),
						},
					}
				: {}),
		};
	}
	const rows = SUMS[name.replace("Lcd", "")];
	if (rows) {
		const { sums } = live ?? {};
		const now = sums
			? rows.map(([, of]) => `${of(sums[0])}-${of(sums[1])}`).join()
			: "";
		return {
			key: `${name}|${now}`,
			paint: (ctx, w, h) =>
				paintSums(ctx, w, h, rows, teams, sums, name.includes("Lcd")),
		};
	}
	const lamps = (lines: string[], key = lines.join()): BoardPic => ({
		key: `${name}|${key}`,
		paint: (ctx, w, h) => {
			ctx.fillStyle = BLACK;
			ctx.fillRect(0, 0, w, h);
			const tall = h / lines.length;
			for (const [i, text] of lines.entries()) {
				const step = dotStep(text, 0.88 * w, (0.66 * tall) / 7);
				const y = (i + 0.5) * tall - 3.5 * step;
				drawDots(ctx, text, w / 2, y, step, LAMPS);
			}
		},
	});
	switch (name) {
		case "arcoName": {
			const sign = arenaSign(teams.host ?? home);
			return {
				key: `${name}|${sign}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#24262b";
					ctx.fillRect(0, 0, w, h);
					fitText(ctx, sign, w / 2, h / 2, 0.72 * h, 0.9 * w, WHITE, {
						face: "grotesque",
					});
				},
			};
		}
		case "arcoFootA":
			return signPic(name, unders[0]);
		case "arcoFootB":
			return signPic(name, unders[1]);
		case "arcoLcd": {
			const shown = alt ? undefined : logo;
			return {
				key: `${name}|${!!shown}`,
				paint: (ctx, w, h) => paintLcd(ctx, w, h, teams, shown),
			};
		}
		case "arcoCase":
			return {
				key: `${name}|${overs[0]?.text ?? ""}`,
				paint: (ctx, w, h) => paintCase(ctx, w, h, overs),
			};
		case "arcoPanel": {
			const color = home?.colors?.[0] || "#4b2e83";
			return {
				key: `${name}|${color}|${overs.map((ad) => !!ad.picture).join()}`,
				paint: (ctx, w, h) => paintPanel(ctx, w, h, color, overs),
			};
		}
		case "arcoPost":
			return down(name, overs[2], "#17181c");
		case "arcoCorner":
			return down(name, overs[3], "#17181c");
		case "arcoLcdSignA":
			return signPic(name, overs[3]);
		case "arcoLcdSignB":
			return signPic(name, overs[4] ?? overs[3]);
		case "arcoSignA":
			return signPic(name, overs[4]);
		case "arcoSignB":
			return signPic(name, overs[5]);
		case "arcoCrest":
			return {
				key: `${name}|${home?.abbrev ?? ""}|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#1c1d22";
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h / 2, 0.88 * w);
					}
				},
			};
		case "arcoLamp":
			return plain(name, "#fff3d2");
		case "arcoSigns":
			return {
				key: `${name}|${ribbon.map((ad) => !!ad.picture).join()}`,
				paint: (ctx, w, h) => paintSigns(ctx, w, h, ribbon),
			};
		case "arcoCheer":
			return lamps([`LET'S GO ${nameOf(home, "HOME")}!`]);
		// (Other games' scores there; here this one's.)
		case "arcoTicker":
			return lamps(
				sidesOf(teams).map(([k, team]) =>
					`${team} ${live?.score?.[k] ?? ""}`.trim(),
				),
			);
		case "arcoTally": {
			const still = `${name}|${live?.score?.join("-") ?? ""}`;
			return {
				key: `${still}|${live?.clock ?? ""}`,
				paint: (ctx, w, h) => paintTally(ctx, w, h, live),
				...(live
					? {
							clock: {
								still,
								box: tallyClockBox,
								paint: (ctx, w, h) => paintTallyClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		default:
			return undefined;
	}
};
