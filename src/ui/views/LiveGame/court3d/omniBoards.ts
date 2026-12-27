import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { type PicCanvas, type PicPen } from "./canvases.ts";
import { DOT_WIDE, dotStep, drawDots } from "./dotLetters.ts";
import {
	drawLogo,
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";
import { onLamps } from "./oldBoards.ts";

// THE OMNI'S BOARDS, in Atlanta: a cube of lamps, later one of eight sides between
// two rings of lit signs, with two screens of lamps on the wall in two corners;
// cloths over it, a painting and a strip of lamps in the other two at the last.
// (Built in tools/court3d-arena/scoreboard.py: build_omni.)
//   Its team's signs, in order. The cube's: `overs` the building's mark, `unders`
// the two at its foot. The later one's: `overs` the four long ones round its head
// (the near side's, the right end's, the far side's, the left end's), the short one
// on its corners, the building's mark in white, the three over the lamps in the
// corners, the mark in black, the painting, the four along the upper deck's front; `unders` the foot's two, then the strips':
// the left and the middle one of each, and the one at the right.

const BLACK = "#0a0b0d";
const WHITE = "#f1f0ea";
const AMBER = "#ffbe5c";
const RED = "#ff3a26";
const GREEN = "#2fd37a";

const faceOf = (ctx: PicPen, w: number, h: number, half: number) => {
	const face = onFace(ctx, w, h, half);
	const { at, ft } = face;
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
		tall: number,
		color: string,
	) => {
		const step = dotStep(text, wide * ft, (tall * ft) / 7);
		const [px, py] = at(x, z);
		drawDots(ctx, text, px, py - 3.5 * step, step, color);
	};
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
	const sign = (
		ad: ArenaAd,
		x0: number,
		z1: number,
		x1: number,
		z0: number,
	) => {
		const [a, b] = at(x0, z1);
		paintAd(ctx, a, b, (x1 - x0) * ft, (z1 - z0) * ft, ad);
	};
	return { ...face, box, dots, line, sign };
};
// (The mark is a picture, or nothing at all.)
const pictured = (ad: ArenaAd | undefined) => (ad?.picture ? ad : undefined);

// ---- the cube --------------------------------------------------------------------------

// Off the press photo of October 1972, a still of the 1973 playoffs and a photo of
// 1983. (Feet from its middle, feet up from its foot along each case, which leans out.)
const CUBE = {
	foot: [7, 7.45, 2.29],
	face: [7.5, 9.5, 11.67],
	head: [9.6, 10.1, 2.99],
} as const;
const cased = (
	ctx: PicPen,
	w: number,
	h: number,
	[a, b, tall]: readonly [number, number, number],
) => {
	const face = faceOf(ctx, w, h, b);
	face.box(-b, tall + 0.1, b, -0.1, BLACK);
	const e = 0.1;
	face.line(
		[
			[-a + e, e],
			[a - e, e],
			[b - e, tall - e],
			[-b + e, tall - e],
		],
		0.17,
		"#d6dcd8",
	);
	return face;
};
const CUBE_CLOCK: Clock = {
	half: 9.5,
	x: 0.05,
	z: 10.45,
	w: 7.4,
	h: 1.7,
	color: "#ffeccb",
	bulbs: true,
};
const paintCube = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	mark: ArenaAd | undefined,
) => {
	const { ft, at, box, digits, word, line, sign } = cased(ctx, w, h, CUBE.face);
	line(
		[
			[-3.95, 11.6],
			[4.05, 11.6],
			[4.05, 9.2],
			[-3.95, 9.2],
		],
		0.13,
		"#d6dcd8",
	);
	const sides = [
		[1, nameOf(teams.home, "HOME", true)],
		[0, nameOf(teams.away, "VISITOR", true)],
	] as const;
	for (const [n, [k, name]] of sides.entries()) {
		const s = n ? 1 : -1;
		word(name, 6.1 * s, 10.1, 0.86, 3.7, WHITE);
		digits(live?.score?.[k], "888", 5.9 * s, 7.6, 1.3, RED);
		const on = live?.bonus?.[k];
		box(3.5 * s - 0.32, 9.1, 3.5 * s + 0.32, 6.25, on ? "#37c98a" : "#1c5b45");
		ctx.save();
		ctx.translate(...at(3.5 * s, 7.67));
		ctx.rotate(Math.PI / 2);
		fitText(ctx, "PENALTY", 0, 0, 0.5 * ft, 2.6 * ft, "#0c2a20", {
			face: "condensed",
		});
		ctx.restore();
		word("PLAYER", 4.55 * s - 1.65, 5.2, 0.42, 1.5, WHITE);
		word("FOULS", 4.55 * s + 0.15, 5.2, 0.42, 1.3, WHITE);
		word("TEAM", 4.55 * s + 1.65, 5.42, 0.38, 1.2, WHITE);
		word("FOULS", 4.55 * s + 1.65, 4.96, 0.38, 1.2, WHITE);
		const last = live?.men?.[k].find((man) => man.last);
		digits(last?.no, "88", 4.55 * s - 1.65, 3.7, 0.95, "#ffeccb");
		digits(last?.pf, "8", 4.55 * s + 0.15, 3.7, 0.95, "#ffeccb");
		digits(live?.fouls?.[k], "88", 4.55 * s + 1.65, 3.7, 0.95, "#ffeccb");
	}
	box(-1.1, 8.15, 1.1, 7.25, "#a9aca8");
	word("TIME OUT", 0, 7.7, 0.5, 1.9, "#1a1c1e");
	word("PERIOD", 0.1, 5.2, 0.42, 1.5, WHITE);
	digits(periodOf(live), "8", 0.1, 3.65, 1.25, RED);
	if (mark) {
		sign(mark, -0.95, 2.25, 1.15, 0.3);
	}
	paintClock(CUBE_CLOCK, live)(ctx, w, h);
};
const paintCubeHead = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
) => {
	const { dots } = cased(ctx, w, h, CUBE.head);
	dots(nameOf(teams.host ?? teams.home, "WELCOME"), 0, 2.15, 15, 0.98, AMBER);
	dots(`VS ${nameOf(teams.away, "VISITOR")}`, 0, 0.85, 15, 0.98, AMBER);
};
const paintCubeFoot = (
	ctx: PicPen,
	w: number,
	h: number,
	signs: (ArenaAd | undefined)[],
) => {
	const { box, sign } = cased(ctx, w, h, CUBE.foot);
	for (const [i, x] of [-3.0, 3.0].entries()) {
		const ad = signs[i];
		box(x - 2.55, 1.92, x + 2.55, 0.36, WHITE);
		if (ad) {
			sign(ad, x - 2.45, 1.82, x + 2.45, 0.46);
		}
	}
};

// ---- the one of eight sides ------------------------------------------------------------

// Off Bob Busser's photos of a game in 1996. (Feet from its middle, feet up from
// its foot.)
const EIGHT_HALF = 6.5;
const EIGHT_CLOCK: Clock = {
	half: EIGHT_HALF,
	x: -0.1,
	z: 3.25,
	w: 3.4,
	h: 1.15,
	color: AMBER,
};
const ROWS_AT = [8.8, 7.8, 6.8, 5.8, 4.8];
const paintEight = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, box, digits, word, dots } = faceOf(ctx, w, h, EIGHT_HALF);
	box(-EIGHT_HALF, 10.3, EIGHT_HALF, -0.1, BLACK);
	const framed = (x0: number, z1: number, x1: number, z0: number) => {
		const [a, b] = at(x0, z1);
		ctx.strokeStyle = WHITE;
		ctx.lineWidth = 0.2 * ft;
		ctx.beginPath();
		ctx.roundRect(a, b, (x1 - x0) * ft, (z1 - z0) * ft, 0.32 * ft);
		ctx.stroke();
	};
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 3.75 : -4.45;
		word("PLYR", x - 1.35, 9.6, 0.45, 1.1, WHITE);
		word("FLS", x, 9.6, 0.45, 0.9, WHITE);
		word("PTS", x + 1.35, 9.6, 0.45, 0.95, WHITE);
		for (const [i, z] of ROWS_AT.entries()) {
			const man = live?.men?.[k][i];
			digits(man?.no, "88", x - 1.35, z, 0.72, AMBER);
			digits(man?.pf, "8", x, z, 0.72, RED);
			digits(man?.pts, "88", x + 1.35, z, 0.72, GREEN);
		}
		dots(name, x + 0.1, 3.75, 3.5, 0.75, AMBER);
		framed(x - 1.6, 2.95, x + 1.75, 0.8);
		digits(live?.score?.[k], "888", x + 0.08, 1.87, 1.2, RED);
		digits(live?.fouls?.[k], "88", n ? 1.15 : -1.35, 4.8, 0.75, RED);
	}
	word("TIME OUTS", -0.2, 8.95, 0.45, 2.4, WHITE);
	word("LEFT", -0.2, 8.2, 0.45, 1.2, WHITE);
	box(-0.95, 6.68, 0.55, 6.52, WHITE);
	word("TEAM FOULS", -0.1, 5.95, 0.45, 2.6, WHITE);
	framed(-2.05, 4.1, 1.85, 2.4);
	word("PERIOD", -1.05, 1.55, 0.45, 1.5, WHITE);
	digits(periodOf(live), "8", 0.8, 1.55, 0.72, AMBER);
	paintClock(EIGHT_CLOCK, live)(ctx, w, h);
};

// ---- on the walls in the corners -------------------------------------------------------

// One of the two screens of lamps: the team's mark, or its town and its name.
const paintLamps = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	left: boolean,
) => {
	const team = teams.host ?? teams.home;
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	if (left && logo) {
		onLamps(
			ctx,
			[0, 0, w, h],
			(g, cols, rows) => {
				g.fillStyle = "#ffeec4";
				g.fillRect(0, 0, cols, rows);
				drawLogo(g, logo, cols / 2, rows / 2, rows * 0.92);
			},
			h / 48,
		);
		return;
	}
	const lines = left
		? ["WELCOME"]
		: [nameOf(team, "WELCOME", true), nameOf(team, "")];
	const step = Math.min(
		h / (lines.length * 9.5),
		...lines.map((text) => (0.94 * w) / Math.max(1, text.length * DOT_WIDE)),
	);
	for (const [i, text] of lines.entries()) {
		const mid = (h * (i + 0.5)) / lines.length;
		drawDots(ctx, text, w / 2, mid - 3.5 * step, step, AMBER);
	}
};
// Signs side by side.
const paintRow = (
	ctx: PicPen,
	w: number,
	h: number,
	signs: ArenaAd[],
	many: number,
) => {
	ctx.fillStyle = WHITE;
	ctx.fillRect(0, 0, w, h);
	const each = w / many;
	for (const [i, ad] of signs.slice(0, many).entries()) {
		paintAd(ctx, i * each + 1, 1, each - 2, h - 2, ad);
	}
};
// The long strip: a sign at either end and one in the middle, a line of lamps between.
const STRIP_HALF = 67.9;
const paintStrip = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	signs: (ArenaAd | undefined)[],
) => {
	const { box, dots, sign } = faceOf(ctx, w, h, STRIP_HALF);
	box(-STRIP_HALF, 5.5, STRIP_HALF, -0.1, BLACK);
	for (const [i, x] of [-59.4, -3.8, 58.4].entries()) {
		const ad = signs[i];
		box(x - 8.6, 5.3, x + 8.6, 0.1, WHITE);
		if (ad) {
			sign(ad, x - 8.3, 5.05, x + 8.3, 0.35);
		}
	}
	const team = teams.host ?? teams.home;
	dots(nameOf(team, "WELCOME", true), -31.6, 2.7, 36, 3.0, AMBER);
	dots(nameOf(team, "WELCOME"), 27.4, 2.7, 42, 3.0, AMBER);
};

// ---- cloth -----------------------------------------------------------------------------

const ORANGE = "#e8702c";
const YELLOW = "#f2c02e";
const PINK = "#d350b4";
const CLOTH = "#eceaf0";
// (Its bands from the foot: how high each goes, a share of it all.)
const paintBands = (
	ctx: PicPen,
	w: number,
	h: number,
	bands: readonly (readonly [number, string])[],
	mark: ArenaAd | undefined,
) => {
	let from = 0;
	for (const [to, color] of bands) {
		ctx.fillStyle = color;
		ctx.fillRect(0, h * (1 - to), w, h * (to - from) + 1);
		if (color === CLOTH && mark) {
			paintAd(ctx, 0, h * (1 - to), w, h * (to - from), mark);
		}
		from = to;
	}
	// (Its folds, as it hangs.)
	for (let i = 0; i < 9; i++) {
		ctx.fillStyle = i % 2 ? "#ffffff14" : "#00000012";
		ctx.fillRect(((i + 0.2) * w) / 9, 0, (0.45 * w) / 9, h);
	}
};
const CLOTH_BANDS = [
	[0.12, PINK],
	[0.238, YELLOW],
	[0.53, CLOTH],
	[0.65, ORANGE],
	[0.765, PINK],
	[0.88, YELLOW],
	[1, ORANGE],
] as const;
const PENNANT_BANDS = [
	[0.2, YELLOW],
	[0.47, CLOTH],
	[0.64, "#c8452a"],
	[0.82, YELLOW],
	[1, ORANGE],
] as const;

// The painting: its team's own, or its mark and its name on its color.
const paintMural = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	ad: ArenaAd | undefined,
) => {
	if (ad?.picture) {
		ctx.imageSmoothingQuality = "high";
		ctx.drawImage(ad.picture, 0, 0, w, h);
		return;
	}
	const team = teams.host ?? teams.home;
	ctx.fillStyle = team?.colors?.[0] || "#8c1d2c";
	ctx.fillRect(0, 0, w, h);
	const ink = team?.colors?.[1] || WHITE;
	const words = `${team?.region ?? ""} ${team?.name ?? ""}`.trim();
	fitText(
		ctx,
		words.toUpperCase(),
		w * (logo ? 0.6 : 0.5),
		h / 2,
		h * 0.6,
		w * 0.7,
		ink,
		{ face: "condensed" },
	);
	if (logo) {
		drawLogo(ctx, logo, w * 0.13, h / 2, h * 0.86);
	}
};

// ---- which of them a region is ---------------------------------------------------------

export const omniBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { own = false, overs = [], unders = [] } = teams.painted ?? {};
	const mark = (ad: ArenaAd | undefined) => `${ad?.text ?? ""}${!!ad?.picture}`;
	const known = (ad: ArenaAd | undefined) => (own ? pictured(ad) : undefined);
	const long = /^omniLong(\d)$/.exec(name);
	if (long) {
		return lit(name, overs[own ? Number(long[1]) : Number(long[1]) % 2], WHITE);
	}
	switch (name) {
		case "omniFace": {
			const sign = known(overs[0]);
			return clockFace(
				name,
				CUBE_CLOCK,
				live,
				(ctx, w, h) => paintCube(ctx, w, h, teams, live, sign),
				`${mark(sign)}${live?.bonus?.join() ?? ""}`,
			);
		}
		case "omniHead":
			return {
				key: name,
				paint: (ctx, w, h) => paintCubeHead(ctx, w, h, teams),
			};
		case "omniFoot":
			return {
				key: `${name}|${mark(unders[0])}${mark(unders[1])}`,
				paint: (ctx, w, h) => paintCubeFoot(ctx, w, h, unders),
			};
		case "omniScore":
			return clockFace(name, EIGHT_CLOCK, live, (ctx, w, h) =>
				paintEight(ctx, w, h, teams, live),
			);
		case "omniShort":
			return lit(name, own ? overs[4] : undefined, WHITE);
		case "omniMark":
			return lit(name, known(overs[5]), BLACK);
		case "omniFootA":
			return lit(name, unders[0], WHITE);
		case "omniFootB":
			return lit(name, unders[1], WHITE);
		case "omniSigns": {
			const signs = own ? overs.slice(6, 9) : overs;
			return {
				key: `${name}|${signs.map(mark).join()}`,
				paint: (ctx, w, h) => paintRow(ctx, w, h, signs, own ? 4 : 2),
			};
		}
		case "omniFront": {
			const signs = own ? overs.slice(11, 15) : [...overs, ...unders];
			return {
				key: `${name}|${signs.map(mark).join()}`,
				paint: (ctx, w, h) => paintRow(ctx, w, h, signs, 4),
			};
		}
		case "omniLampsA":
		case "omniLampsB": {
			const left = name === "omniLampsA";
			return {
				key: `${name}|${left && !!logo}`,
				paint: (ctx, w, h) => paintLamps(ctx, w, h, teams, logo, left),
			};
		}
		case "omniSmall":
			return lit(name, undefined, "#e9ece6");
		case "omniLamp":
			return lit(name, undefined, "#fff3dc");
		case "omniCloth":
		case "omniPennant": {
			const sign = known(overs[9]);
			const bands = name === "omniCloth" ? CLOTH_BANDS : PENNANT_BANDS;
			return {
				key: `${name}|${mark(sign)}`,
				paint: (ctx, w, h) => paintBands(ctx, w, h, bands, sign),
			};
		}
		case "omniMural": {
			const sign = known(overs[10]);
			return {
				key: `${name}|${mark(sign)}|${!!logo}`,
				paint: (ctx, w, h) => paintMural(ctx, w, h, teams, logo, sign),
			};
		}
		case "omniStripA":
		case "omniStripB": {
			const signs = own
				? name === "omniStripA"
					? unders.slice(2, 5)
					: unders.slice(5, 8)
				: [];
			return {
				key: `${name}|${signs.map(mark).join()}`,
				paint: (ctx, w, h) => paintStrip(ctx, w, h, teams, signs),
			};
		}
	}
};
