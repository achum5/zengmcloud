import { nameOf, periodOf, sidesOf } from "./archBoards.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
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

// ARIZONA VETERANS MEMORIAL COLISEUM'S BOARDS, in Phoenix: a small cube, a bigger
// one between two signs with a mural on the end wall, then a long case with a video
// screen at either end and small scores along the far side. (Built in
// tools/court3d-arena/scoreboard.py: build_suns.)
//   Its team's signs, in order. The cubes': `overs` the one along the head; `unders`
// the one at the foot, the one in the middle of the face. The ends': `overs` the
// left one and the right one, then the right one and the left one along the far side;
// `unders` the loudspeakers', then the seven over the trucks' way in from the left.

const BLACK = "#0b0c0e";
const WHITE = "#f4f1e6";
const AMBER = "#ffc862";
const RED = "#ff4a2e";

type Box = (
	x0: number,
	z1: number,
	x1: number,
	z0: number,
	color: string,
) => void;
// A face in feet, with its boxes and its words of lamps.
const faceOf = (ctx: PicPen, w: number, h: number, half: number) => {
	const face = onFace(ctx, w, h, half);
	const { at, ft } = face;
	const box: Box = (x0, z1, x1, z0, color) => {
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
	) =>
		drawDots(
			ctx,
			text,
			...at(x, z + tall / 2),
			dotStep(text, wide * ft, (tall * ft) / 7),
			color,
		);
	return { ...face, box, dots };
};
const lastFoul = (live: JumboLive | undefined, k: 0 | 1) =>
	live?.men?.[k].find((man) => man.last);

// ---- the small cube --------------------------------------------------------------------

// Off one still of 1976, small: a lit plate in each upper corner with a red score
// under it, an amber clock over a red line, two pale plates low on each side with
// numbers under them. (What the plates say is ours.)
const PLAIN_HALF = 7;
const PLAIN_CLOCK: Clock = {
	half: PLAIN_HALF,
	x: -0.3,
	z: 7.1,
	w: 4.6,
	h: 1.6,
	color: AMBER,
};
const paintPlain = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { box, digits, word } = faceOf(ctx, w, h, PLAIN_HALF);
	box(-PLAIN_HALF, 8.2, PLAIN_HALF, 0, BLACK);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 4.9 : -5;
		box(x - 1.95, 7.75, x + 1.95, 6.6, "#dcf0d2");
		word(name, x, 7.17, 0.66, 3.5, "#1b2a22");
		digits(live?.score?.[k], "888", x, 5.4, 1.5, RED);
		const y = n ? 3.95 : -4.4;
		box(y - 2.1, 4.35, y - 0.35, 3.5, "#e3c9c4");
		word("PLAYER", y - 1.22, 3.92, 0.38, 1.5, "#2a1c1a");
		box(y, 4.35, y + 2.75, 3.5, "#dcf0d2");
		word("FOULS", y + 1.37, 3.92, 0.46, 2.3, "#1b2a22");
		digits(lastFoul(live, k)?.no, "88", y - 1.22, 2.0, 1.3, AMBER);
		digits(live?.fouls?.[k], "88", y + 1.37, 2.0, 1.3, AMBER);
	}
	box(-2.0, 5.55, 1.9, 4.8, "#d8343a");
	word("TIME OUT", 0, 5.17, 0.42, 3.2, "#4a0d10");
	digits(periodOf(live), "8", 0, 2.0, 1.3, RED);
	paintClock(PLAIN_CLOCK, live)(ctx, w, h);
};

// ---- the big cube's face ---------------------------------------------------------------

// Off Bob Busser's photo of it unlit, and one of a game. (Feet from its middle, feet
// up from its foot along the face, which leans in below its bend.)
const CUBE_HALF = 9.15;
const CUBE_TOP = 12.6;
const CUBE_BEND = 8.4;
const CUBE_FOOT = 7.95;
const CUBE_CLOCK: Clock = {
	half: CUBE_HALF,
	x: 0,
	z: 7.35,
	w: 7.4,
	h: 1.5,
	color: AMBER,
};
const PANEL = "#1b2933";
const paintCube = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	sign: ArenaAd | undefined,
) => {
	const { at, ft, box, dots, digits, word } = faceOf(ctx, w, h, CUBE_HALF);
	box(-CUBE_HALF, CUBE_TOP + 0.1, CUBE_HALF, 0, PANEL);
	// (A yellow line round it, its corners rounded.)
	ctx.strokeStyle = "#e8b73c";
	ctx.lineWidth = 0.13 * ft;
	const edge = 0.22;
	const points: [number, number][] = [
		[-CUBE_FOOT + edge, edge],
		[CUBE_FOOT - edge, edge],
		[CUBE_HALF - edge, CUBE_BEND],
		[CUBE_HALF - edge, CUBE_TOP - edge],
		[-CUBE_HALF + edge, CUBE_TOP - edge],
		[-CUBE_HALF + edge, CUBE_BEND],
	];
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
	// The lines of lamps along its head.
	box(-7.4, 12.1, 7.4, 8.75, BLACK);
	const home = nameOf(teams.home, "HOME");
	const away = nameOf(teams.away, "GUEST");
	dots(nameOf(teams.home, "WELCOME", true), 0, 11.15, 13.6, 1.1, AMBER);
	dots(`${away} AT ${home}`, 0, 9.65, 13.6, 1.0, AMBER);
	box(-4.3, 8.2, 4.3, 6.5, BLACK);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n ? 1 : -1;
		box(6.4 * s - 1.95, 8.2, 6.4 * s + 1.95, 7.3, BLACK);
		word(name, 6.4 * s, 7.75, 0.62, 3.6, WHITE);
		box(6.65 * s - 1.65, 6.75, 6.65 * s + 1.65, 4.85, BLACK);
		digits(live?.score?.[k], "888", 6.65 * s, 5.8, 1.45, AMBER);
		// (The lamp that says whose ball it is, a green glass.)
		box(4.75 * s - 0.38, 6.75, 4.75 * s + 0.38, 5.05, "#1d5a44");
		word("PLAYER FOULS TEAM", 5.2 * s, 4.35, 0.42, 4.8, WHITE);
		box(5.2 * s - 2.5, 3.8, 5.2 * s + 2.5, 0.6, BLACK);
		const last = lastFoul(live, k);
		digits(last?.no, "88", 5.2 * s - 1.65, 2.2, 1.5, AMBER);
		digits(last?.pf, "8", 5.2 * s + 0.1, 2.2, 1.5, AMBER);
		digits(live?.fouls?.[k], "88", 5.2 * s + 1.55, 2.2, 1.45, AMBER);
	}
	box(-3.4, 6.05, 3.4, 4.75, WHITE);
	if (sign) {
		const [a, b] = at(-3.27, 5.92);
		paintAd(ctx, a, b, 6.54 * ft, 1.04 * ft, sign);
	} else {
		box(-3.27, 5.92, 3.27, 4.88, BLACK);
	}
	word("PERIOD", 0, 4.35, 0.4, 1.8, WHITE);
	box(-1.05, 3.8, 1.05, 2.35, BLACK);
	digits(periodOf(live), "8", 0, 3.07, 1.15, AMBER);
	word("TIME OUT", 0, 1.72, 0.44, 2.5, WHITE);
	ctx.fillStyle = "#c8302a";
	for (const s of [-1, 1]) {
		ctx.beginPath();
		ctx.moveTo(...at(2.5 * s, 1.72));
		ctx.lineTo(...at(1.85 * s, 1.96));
		ctx.lineTo(...at(1.85 * s, 1.48));
		ctx.closePath();
		ctx.fill();
	}
	paintClock(CUBE_CLOCK, live)(ctx, w, h);
};
// Its foot's sign, in a white line.
const paintFoot = (
	ctx: PicPen,
	w: number,
	h: number,
	ad: ArenaAd | undefined,
) => {
	ctx.fillStyle = BLACK;
	ctx.fillRect(0, 0, w, h);
	const [e, t] = [0.06 * h, 0.05 * h];
	ctx.fillStyle = WHITE;
	ctx.fillRect(e, e, w - 2 * e, h - 2 * e);
	if (ad) {
		paintAd(ctx, e + t, e + t, w - 2 * (e + t), h - 2 * (e + t), ad);
	} else {
		ctx.fillStyle = "#22272d";
		ctx.fillRect(e + t, e + t, w - 2 * (e + t), h - 2 * (e + t));
	}
};

// ---- the mural -------------------------------------------------------------------------

// The painting on the right end's wall, off Bob Busser's photo of 1984: a black and
// white ring of teeth within another round a red disc, an angular black bird on it,
// on tilted panes of blue-grey. (Feet from its middle, feet up from its foot.)
const MURAL_HALF = 14.1;
const MURAL_TALL = 21.4;
const MURAL_MIDDLE = 13.3;
const PANES: [string, [number, number][]][] = [
	[
		"#4d5b66",
		[
			[-14.1, 21.4],
			[-9.5, 21.4],
			[-6.5, 12],
			[-14.1, 17.2],
		],
	],
	[
		"#707d86",
		[
			[-9.5, 21.4],
			[5, 21.4],
			[0, 13],
			[-6.5, 15],
		],
	],
	[
		"#8a9499",
		[
			[5, 21.4],
			[14.1, 19.6],
			[14.1, 21.4],
		],
	],
	[
		"#5b6871",
		[
			[5, 21.4],
			[14.1, 19.6],
			[14.1, 12.5],
			[7, 14],
		],
	],
	[
		"#3f4b55",
		[
			[14.1, 12.5],
			[8.6, 13.6],
			[11.3, 9.8],
			[14.1, 5.5],
		],
	],
	[
		"#66737c",
		[
			[-14.1, 17.2],
			[-9.6, 15],
			[-8.2, 7],
			[-14.1, 11],
		],
	],
	[
		"#7c888f",
		[
			[-14.1, 11],
			[-7, 6.2],
			[-6.4, 0],
			[-14.1, 0],
		],
	],
	[
		"#4a5761",
		[
			[-7, 6.2],
			[7.5, 6.5],
			[4, 0],
			[-6.4, 0],
		],
	],
	[
		"#707d86",
		[
			[11.3, 9.8],
			[7, 7.5],
			[4, 0],
			[14.1, 0],
			[14.1, 5.5],
		],
	],
];
// (Its bird, from the middle of the disc: the band, and how wide each pale line is.)
const BIRD: [number, number][] = [
	[-4.45, -0.63],
	[-0.78, 3.92],
	[1.73, 0.22],
	[2.94, 3.42],
	[4.42, 2.67],
	[4.23, 1.67],
	[0.7, -4.08],
	[-3.07, -1.88],
	[-3.64, -2.53],
	[-4.74, -1.63],
];
const BIRD_EDGES: [number, [number, number][]][] = [
	[
		0.24,
		[
			[-4.45, -0.43],
			[-0.75, 4.05],
			[1.75, 0.39],
			[2.84, 3.42],
		],
	],
	[
		0.24,
		[
			[4.21, 1.79],
			[0.72, -4.21],
			[-3.07, -1.78],
		],
	],
	[
		0.14,
		[
			[-3.07, -1.78],
			[-1.02, 2.47],
		],
	],
	[
		0.24,
		[
			[-1.02, 2.42],
			[0.68, 0.49],
		],
	],
	[
		0.3,
		[
			[0.68, 0.49],
			[0.17, 0.05],
			[-0.26, 0.25],
			[-0.52, -0.41],
			[-0.97, -0.25],
			[-1.16, -0.98],
			[-1.64, -0.93],
			[-1.59, -1.28],
			[0.74, -2.43],
		],
	],
	[
		0.16,
		[
			[0.74, -2.43],
			[1.75, 0.17],
		],
	],
];
const paintMural = (ctx: PicPen, w: number, h: number) => {
	const ft = w / (2 * MURAL_HALF);
	const up = h / MURAL_TALL;
	const at = (x: number, z: number) =>
		[(x + MURAL_HALF) * ft, h - z * up] as const;
	const shape = (points: [number, number][], color: string) => {
		ctx.fillStyle = color;
		ctx.beginPath();
		for (const [i, [x, z]] of points.entries()) {
			if (i) {
				ctx.lineTo(...at(x, z));
			} else {
				ctx.moveTo(...at(x, z));
			}
		}
		ctx.closePath();
		ctx.fill();
	};
	ctx.fillStyle = "#5a6770";
	ctx.fillRect(0, 0, w, h);
	for (const [color, points] of PANES) {
		shape(points, color);
	}
	const M = MURAL_MIDDLE;
	const ring = (r: number, color: string) => {
		ctx.fillStyle = color;
		ctx.beginPath();
		ctx.arc(...at(0, M), r * ft, 0, 2 * Math.PI);
		ctx.fill();
	};
	const PALE = "#c9cabf";
	const DARK = "#24211f";
	const round = (r: number, n: number, turn = 0) =>
		Array.from({ length: n }, (_, i): [number, number] => {
			const a = ((i + turn) / n) * 2 * Math.PI;
			return [r * Math.cos(a), M + r * Math.sin(a)];
		});
	// (Its pale edge has twelve corners.)
	shape(round(8.55, 12, 0.5), PALE);
	const teeth = (n: number, r0: number, r1: number, half: number) => {
		for (let i = 0; i < n; i++) {
			const a = (i / n) * 2 * Math.PI;
			const [c, s] = [Math.cos(a), Math.sin(a)];
			shape(
				[
					[r0 * c - half * s, M + r0 * s + half * c],
					[r1 * c - half * s, M + r1 * s + half * c],
					[r1 * c + half * s, M + r1 * s - half * c],
					[r0 * c + half * s, M + r0 * s - half * c],
				],
				DARK,
			);
		}
	};
	ring(7.05, DARK);
	teeth(50, 6.9, 7.95, 0.26);
	ring(6.45, PALE);
	teeth(34, 4.8, 5.75, 0.25);
	ring(4.95, DARK);
	ring(4.55, "#a9493a");
	// The bird, one black band folded over: its pale edges, its beak in the middle.
	shape(
		BIRD.map(([x, z]) => [x, M + z]),
		DARK,
	);
	ctx.strokeStyle = PALE;
	for (const [wide, points] of BIRD_EDGES) {
		ctx.lineWidth = wide * ft;
		ctx.beginPath();
		for (const [i, [x, z]] of points.entries()) {
			if (i) {
				ctx.lineTo(...at(x, M + z));
			} else {
				ctx.moveTo(...at(x, M + z));
			}
		}
		ctx.stroke();
	}
};

// ---- the ends' score -------------------------------------------------------------------

// Off Bob Busser's photos of 1988 to 1991. (Feet from its middle, feet up from its foot.)
const ENDS_HALF = 11.2;
const ENDS_CLOCK: Clock = {
	half: ENDS_HALF,
	x: -0.4,
	z: 10.75,
	w: 8.6,
	h: 1.75,
	color: "#fff0d0",
};
const paintEnds = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { box, digits, word } = faceOf(ctx, w, h, ENDS_HALF);
	box(-ENDS_HALF, 12.7, ENDS_HALF, 0, BLACK);
	box(-3.75, 9.35, 3.75, 7.5, WHITE);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const s = n ? 1 : -1;
		word(name, 7.8 * s, 10.75, 0.95, 4.6, AMBER);
		box(7.9 * s - 2.8, 9.0, 7.9 * s + 2.8, 6.6, "#41443f");
		box(7.9 * s - 2.65, 8.85, 7.9 * s + 2.65, 6.75, BLACK);
		digits(live?.score?.[k], "888", 7.9 * s, 7.8, 1.75, "#fff0d0");
		word("PLR", 7.9 * s - 2.3, 5.1, 0.62, 1.3, WHITE);
		word("FOULS", 7.9 * s - 0.2, 5.1, 0.62, 2.0, WHITE);
		word("TEAM", 7.9 * s + 2.1, 5.1, 0.62, 1.7, WHITE);
		const last = lastFoul(live, k);
		digits(last?.no, "88", 7.9 * s - 2.1, 1.35, 1.35, AMBER);
		digits(live?.fouls?.[k], "88", 7.9 * s + 1.7, 1.35, 1.35, AMBER);
		word("T.O.", 3.55 * s, 5.4, 0.6, 1.4, WHITE);
	}
	word("PERIOD", 0.1, 6.65, 0.6, 2.0, WHITE);
	digits(periodOf(live), "8", 0.2, 5.3, 1.1, AMBER);
	box(-1.25, 4.0, 1.35, 0.45, "#6e6a68");
	box(-1.05, 3.8, 1.15, 0.65, "#4b4648");
	paintClock(ENDS_CLOCK, live)(ctx, w, h);
};
// Its video screen: the team's mark on its color.
const paintVideo = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
) => {
	const home = teams.host ?? teams.home;
	ctx.fillStyle = home?.colors?.[0] || "#3b2f7a";
	ctx.fillRect(0, 0, w, h);
	if (logo) {
		drawLogo(ctx, logo, w / 2, h / 2, 0.84 * h);
	} else {
		fitText(
			ctx,
			nameOf(home, "WELCOME"),
			w / 2,
			h / 2,
			0.3 * h,
			0.86 * w,
			WHITE,
			{ face: "condensed" },
		);
	}
};

// ---- along the far side, and in its corners ----------------------------------------------

const SIDE_HALF = 25.2;
const SIDE_CLOCK: Clock = {
	half: SIDE_HALF,
	x: 0.9,
	z: 4.35,
	w: 6.0,
	h: 2.2,
	color: "#ffe2a4",
};
const paintSide = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
	signs: (ArenaAd | undefined)[],
) => {
	const { at, ft, box, digits, word } = faceOf(ctx, w, h, SIDE_HALF);
	box(-SIDE_HALF, 6.6, SIDE_HALF, 0, BLACK);
	// (A sign, a white one, the score, a white one, a sign.)
	for (const [x0, x1, ad] of [
		[-25.0, -17.4, signs[0]],
		[-16.8, -9.0, undefined],
		[10.2, 17.4, undefined],
		[17.8, 25.0, signs[1]],
	] as const) {
		box(x0, 6.3, x1, 0.2, WHITE);
		if (ad) {
			const [a, b] = at(x0, 6.3);
			paintAd(ctx, a, b, (x1 - x0) * ft, 6.1 * ft, ad);
		}
	}
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 7.2 : -5.4;
		word(name, x, 5.1, 1.0, 5.2, "#ffd27c");
		digits(live?.score?.[k], "888", x, 2.4, 2.2, AMBER);
	}
	box(-0.9, 2.5, 1.6, 1.2, WHITE);
	digits(periodOf(live), "8", 2.9, 1.8, 1.6, AMBER);
	paintClock(SIDE_CLOCK, live)(ctx, w, h);
};
const CORNER_HALF = 17;
const paintCorner = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { box, digits, dots } = faceOf(ctx, w, h, CORNER_HALF);
	box(-CORNER_HALF, 3.3, CORNER_HALF, 0, BLACK);
	box(-6.6, 3.0, -0.4, 0.2, WHITE);
	box(10.8, 3.0, 16.8, 0.2, WHITE);
	for (const [n, [k, name]] of sidesOf(teams).entries()) {
		const x = n ? 0.2 : -16.6;
		dots(name, x + 3.0, 1.6, 5.6, 1.4, "#9fe6e0");
		digits(live?.score?.[k], "888", x + 8.0, 1.6, 2.1, "#9fe6e0");
	}
};
const CLOCK_HALF = 2.5;
const CORNER_CLOCK: Clock = {
	half: CLOCK_HALF,
	x: 0,
	z: 0.95,
	w: 4.7,
	h: 1.6,
	color: AMBER,
};

// The signs over the trucks' way in, side by side.
const GATE = 7;
// (Which of them each of its signs is: the ones that can be read first.)
const GATE_CELLS = [0, 2, 3, 4, 5, 1, 6];
const paintGate = (
	ctx: PicPen,
	w: number,
	h: number,
	signs: (ArenaAd | undefined)[],
) => {
	ctx.fillStyle = "#eceae2";
	ctx.fillRect(0, 0, w, h);
	const each = w / GATE;
	for (const [i, ad] of signs.slice(0, GATE).entries()) {
		if (ad) {
			paintAd(ctx, GATE_CELLS[i]! * each, 0, each, h, ad);
		}
	}
};

// ---- which of them a region is ---------------------------------------------------------

export const phoenixBoardPicture = (
	name: string,
	teams: JumboTeams,
	logo: PicCanvas | undefined,
	live: JumboLive | undefined,
): BoardPic | undefined => {
	const { overs = [], unders = [] } = teams.painted ?? {};
	const mark = (ad: ArenaAd | undefined) => `${ad?.text ?? ""}${!!ad?.picture}`;
	switch (name) {
		case "sunsPlain":
			return clockFace(name, PLAIN_CLOCK, live, (ctx, w, h) =>
				paintPlain(ctx, w, h, teams, live),
			);
		case "sunsStrip":
			return lit(name, teams.painted?.own ? overs[0] : undefined, "#c9dfc4");
		case "sunsFace":
			return clockFace(
				name,
				CUBE_CLOCK,
				live,
				(ctx, w, h) => paintCube(ctx, w, h, teams, live, unders[1]),
				mark(unders[1]),
			);
		case "sunsHead":
			return lit(name, overs[0], BLACK);
		case "sunsFoot":
			return {
				key: `${name}|${mark(unders[0])}`,
				paint: (ctx, w, h) => paintFoot(ctx, w, h, unders[0]),
			};
		case "sunsMural":
			return { key: name, paint: paintMural };
		case "sunsSignA":
			return lit(name, overs[0], "#cfe3da");
		case "sunsSignB":
			return lit(name, overs[1], "#cfe3da");
		case "sunsScore":
			return clockFace(name, ENDS_CLOCK, live, (ctx, w, h) =>
				paintEnds(ctx, w, h, teams, live),
			);
		case "sunsVideo":
			return {
				key: `${name}|${!!logo}`,
				paint: (ctx, w, h) => paintVideo(ctx, w, h, teams, logo),
			};
		case "sunsSide":
			return clockFace(
				name,
				SIDE_CLOCK,
				live,
				(ctx, w, h) => paintSide(ctx, w, h, teams, live, [overs[3], overs[2]]),
				`${mark(overs[2])}${mark(overs[3])}`,
			);
		case "sunsCorner":
			return {
				key: `${name}|${live?.score?.join("-") ?? ""}`,
				paint: (ctx, w, h) => paintCorner(ctx, w, h, teams, live),
			};
		case "sunsClock":
			return clockFace(name, CORNER_CLOCK, live, (ctx, w, h) => {
				ctx.fillStyle = BLACK;
				ctx.fillRect(0, 0, w, h);
				paintClock(CORNER_CLOCK, live)(ctx, w, h);
			});
		case "sunsLight":
			return {
				key: name,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#c9f6f4";
					ctx.fillRect(0, 0, w, h);
				},
			};
		case "sunsSpeaker":
			return lit(name, unders[0], BLACK);
		case "sunsGate": {
			const signs = teams.painted?.own ? unders.slice(1) : [];
			return {
				key: `${name}|${signs.map(mark).join()}`,
				paint: (ctx, w, h) => paintGate(ctx, w, h, signs),
			};
		}
	}
	return undefined;
};
