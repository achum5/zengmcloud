import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd } from "./arenaAds.ts";
import { type PicPen } from "./canvases.ts";
import { dotStep, drawDots } from "./dotLetters.ts";
import {
	fitText,
	type BoardPic,
	type JumboLive,
	type JumboTeams,
} from "./jumbotron.ts";
import { type Clock, clockFace, lit, onFace, paintClock } from "./keyBoards.ts";

// THE MILWAUKEE ARENA'S BOARDS (the MECCA's from 1974): the case over the middle,
// a long thin board over either end, and before those a dark one in two of its
// corners. (Built in tools/court3d-arena/scoreboard.py: build_mecca.)
//   Its team's signs, in order: `overs` the lit one over each face of the case; `unders`
// the one at its foot.

const WHITE = "#f6f3e6";
const LAMP = "#ffe9bd";
const CASE = "#26303f";
const LINE = "#d9c98f";
const BLUE = "#2f62b4";

type Box = (
	x0: number,
	z1: number,
	x1: number,
	z0: number,
	color: string,
) => void;
const boxes =
	(ctx: PicPen, at: ReturnType<typeof onFace>["at"]): Box =>
	(x0, z1, x1, z0, color) => {
		const [a, b] = at(x0, z1);
		const [c, d] = at(x1, z0);
		ctx.fillStyle = color;
		ctx.fillRect(a, b, c - a, d - b);
	};

// ---- the case's face -------------------------------------------------------------------

// Off a photo of 1987, lit before a game. (Feet from its middle, feet up from its
// foot along the face, which leans in below its bend.)
const FACE_HALF = 7.85;
const FACE_FOOT = 6.1;
const FACE_BEND = 7.8;
const FACE_TOP = 9.9;
const FACE_CLOCK: Clock = {
	half: FACE_HALF,
	x: 0.05,
	z: 6.62,
	w: 5.9,
	h: 1.7,
	color: LAMP,
};
const paintFace = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, FACE_HALF);
	const box = boxes(ctx, at);
	box(-FACE_HALF, FACE_TOP, FACE_HALF, 0, CASE);
	const dots = (
		text: string,
		x: number,
		z: number,
		wide: number,
		tall: number,
	) =>
		drawDots(
			ctx,
			text,
			...at(x, z + tall / 2),
			dotStep(text, wide * ft, (tall * ft) / 7),
			LAMP,
		);
	// (A thin yellow line round all of it.)
	ctx.strokeStyle = LINE;
	ctx.lineWidth = 0.13 * ft;
	const line = (points: [number, number][]) => {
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
	const [foot, edge] = [FACE_FOOT - 0.16, FACE_HALF - 0.16];
	line([
		[-foot, 0.14],
		[foot, 0.14],
		[edge, FACE_BEND],
		[edge, FACE_TOP - 0.14],
		[-edge, FACE_TOP - 0.14],
		[-edge, FACE_BEND],
	]);
	line([
		[-3.2, 5.5],
		[3.3, 5.5],
		[3.3, 7.72],
		[-3.2, 7.72],
	]);
	const home = nameOf(teams.home, "HOME");
	const away = nameOf(teams.away, "GUEST");
	dots(`${away} AT ${home}`, 0, 8.72, 10.2, 0.85);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		dots(name, 5.35 * s, 7.0, 3.6, 0.8);
		digits(live?.score?.[k], "888", n ? 4.9 : -5.6, 5.72, 1.25, LAMP);
		// (A lamp's green glass each side, dark in every photo.)
		box(n ? 4.3 : -6.0, 4.7, n ? 6.2 : -3.9, 3.95, "#1f4f47");
		// (The last man called for a foul, how many he has, his side's.)
		const x = n ? 2.05 : -4.9;
		const last = live?.men?.[k].find((man) => man.last);
		word("PLAYER", x, 3.3, 0.42, 1.5, WHITE);
		word("FOULS", x + 1.65, 3.3, 0.42, 1.3, WHITE);
		word("TEAM", x + 3.0, 3.58, 0.38, 1.1, WHITE);
		word("FOULS", x + 3.0, 3.02, 0.38, 1.1, WHITE);
		digits(last?.no, "88", x - 0.1, 0.85, 0.9, LAMP);
		digits(last?.pf, "8", x + 1.75, 0.85, 0.9, LAMP);
		digits(live?.fouls?.[k], "88", x + 3.05, 0.85, 0.9, LAMP);
	}
	box(-1.25, 4.72, 1.25, 3.9, WHITE);
	word("TIME OUT", 0, 4.31, 0.4, 2.1, "#6d6a62");
	for (const x of [-1.55, 1.65]) {
		box(x - 0.12, 4.43, x + 0.12, 4.19, "#a32a22");
	}
	word("PERIOD", 0, 3.3, 0.42, 1.6, WHITE);
	digits(periodOf(live), "8", 0.1, 1.95, 1.0, LAMP);
	paintClock(FACE_CLOCK, live)(ctx, w, h);
};

// ---- the thin ones over the ends -------------------------------------------------------

// Off a photo of 1987: a big letter on yellow at both ends, each side's score by it,
// the clock between them on blue.
const END_HALF = 10.2;
const END_CLOCK: Clock = {
	half: END_HALF,
	x: 0,
	z: 1.85,
	w: 5.7,
	h: 1.95,
	color: LAMP,
};
const paintEnd = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { at, ft, digits, word } = onFace(ctx, w, h, END_HALF);
	const box = boxes(ctx, at);
	// (Its town's own.)
	const letter = nameOf(teams.host ?? teams.home, "HOME", true)[0]!;
	box(-END_HALF, 3.4, END_HALF, 0, "#c9ced2");
	box(-6.3, 3.25, 6.3, 0.15, BLUE);
	for (const [n, [k]] of sidesOf(teams).entries()) {
		const s = n === 0 ? -1 : 1;
		const mid = 4.68 * s;
		box(mid - 1.6, 3.25, mid + 1.6, 0.15, "#15171b");
		word(n ? "GUEST" : "HOME", mid, 2.72, 0.6, 2.6, WHITE);
		digits(live?.score?.[k], "888", mid, 1.22, 1.7, LAMP);
		const from = 8.25 * s;
		box(from - 1.8, 3.25, from + 1.8, 0.15, "#efc64a");
		fitText(ctx, letter, ...at(from, 1.7), (2.75 * ft) / 0.7, 3.3 * ft, BLUE, {
			face: "grotesque",
		});
	}
	paintClock(END_CLOCK, live)(ctx, w, h);
};

// ---- the dark ones in the corners ------------------------------------------------------

// Off a film of about 1971: red numbers on black, a lit label over or under each.
const DARK_HALF = 12;
const DARK_CLOCK: Clock = {
	half: DARK_HALF,
	x: -2.9,
	z: 2.35,
	w: 5.2,
	h: 1.9,
	color: "#ff5038",
};
const paintDark = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
) => {
	const { at, digits, word } = onFace(ctx, w, h, DARK_HALF);
	const box = boxes(ctx, at);
	box(-DARK_HALF, 3.9, DARK_HALF, 0, "#101114");
	const label = (text: string, x: number, z: number, wide: number) => {
		box(x - wide / 2, z + 0.42, x + wide / 2, z - 0.42, "#ffe6c4");
		word(text, x, z, 0.5, 0.88 * wide, "#3b2f22");
	};
	label("HOME", -8.6, 3.1, 4.4);
	label("VISITOR", 6.1, 3.1, 4.6);
	label("PERIOD", 2.2, 0.95, 3.1);
	digits(live?.score?.[1], "888", -8.6, 1.35, 1.5, "#ff5038");
	digits(live?.score?.[0], "888", 6.1, 1.35, 1.5, "#ff5038");
	digits(periodOf(live), "8", 2.2, 2.45, 1.4, "#ff5038");
	paintClock(DARK_CLOCK, live)(ctx, w, h);
};

// ---- which of them a region is ---------------------------------------------------------

// A sign, in a poster's letters: "A | B" as two side by side, a dark line between.
const sign = (name: string, ad: ArenaAd | undefined): BoardPic => {
	const parts = ad?.text.split("|").map((part) => part.trim()) ?? [];
	if (!ad || ad.picture || ad.sub) {
		return lit(name, ad, "#f1efe4");
	}
	return {
		key: `${name}|${ad.text}`,
		paint: (ctx, w, h) => {
			ctx.fillStyle = CASE;
			ctx.fillRect(0, 0, w, h);
			const wide = w / parts.length;
			for (const [i, part] of parts.entries()) {
				ctx.fillStyle = ad.bg;
				ctx.fillRect(i * wide + 1, 0, wide - 2, h);
				fitText(
					ctx,
					part,
					(i + 0.5) * wide,
					h / 2,
					0.72 * h,
					0.86 * wide,
					ad.fg,
					{ face: "serif" },
				);
			}
		},
	};
};

export const meccaBoardPicture = (
	name: string,
	teams: JumboTeams,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	if (!name.startsWith("mecca")) {
		return undefined;
	}
	const { own, ...painted } = teams.painted ?? {};
	const { overs = [], unders = [] } = own
		? (painted as NonNullable<JumboTeams["painted"]>)
		: {};
	switch (name) {
		case "meccaFace":
			return clockFace(
				name,
				FACE_CLOCK,
				live,
				(ctx, w, h) => paintFace(ctx, w, h, teams, live),
				teams.away?.region,
			);
		case "meccaEnd":
			return clockFace(name, END_CLOCK, live, (ctx, w, h) =>
				paintEnd(ctx, w, h, teams, live),
			);
		case "meccaDark":
			return clockFace(name, DARK_CLOCK, live, (ctx, w, h) =>
				paintDark(ctx, w, h, live),
			);
		case "meccaOver":
			return sign(name, overs[0]);
		case "meccaUnder":
			return sign(name, unders[0]);
	}
	return undefined;
};
