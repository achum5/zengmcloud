import { type PicCanvas, type PicPen, makeCanvas, pen2d } from "./canvases.ts";
import { drawable, withPixels } from "./letGo.ts";
import { cutPaint } from "./cut.ts";
import { adOf, type AdPlan, type ArenaAd, paintAd } from "./arenaAds.ts";
import {
	type BoardFace,
	digitsFace,
	houseFace,
	inkOn,
	letter,
	type Letters,
	lettersWide,
	luminance,
	onBlack,
} from "./boardArt.ts";
import { paintStrip } from "./boardScreens.ts";
import {
	bulbBoardClockBox,
	paintBulbBoard,
	paintBulbBoardClock,
} from "./bulbBoards.ts";
import {
	caseClockBox,
	digitBoardClockBox,
	paintCaseClock,
	paintDigitBoard,
	paintDigitBoardClock,
	paintScoreCase,
} from "./digitBoard.ts";
import { oldBoardPicture } from "./oldBoards.ts";
import type { SideSums } from "./scoreBug.ts";
import type { ArenaTeam, BoardScreen } from "./arena.ts";
import { depthOf, project, type Camera } from "./camera.ts";
import { rgbOf, shade } from "./colors.ts";
import type { BoardStyle, BuildingBoard, OwnBoard } from "./gpu/scoreboard.ts";
import { COURT_H, COURT_W, type Pt3 } from "./geometry.ts";
import { drawTexturedPlane, type TexturedPlane } from "./planes.ts";

// THE BOARD OVER CENTER COURT, the way a building hangs one: big video
// screens on all four sides, a ring of LED round the top carrying the score
// and the clock, a thinner one round the bottom showing what the ribbon
// boards show, the dark housing over it all, the speakers hung at its
// corners and the cables up into the roof. Each building has its own (see
// ArenaSpec.jumbotron): a cube with its corners cut off, a big oval halo
// over the screens, or a long low one with its screens bowed out.

export type JumboStyle = "cube" | "halo" | "wide";
export const JUMBO_STYLES: JumboStyle[] = ["cube", "halo", "wide"];

// What the board shows of the game: the score [road, home], the clock (or
// HALF, END Q1, FINAL), the period ("Q3").
export type JumboLive = {
	score?: [number, number];
	clock: string;
	period: string;
	// (For the boards that have them, in the same order: the road side first.)
	fouls?: [number, number];
	bonus?: [boolean, boolean];
	men?: [BoardMan[], BoardMan[]];
	sums?: [SideSums, SideSums];
};
// A man on the floor, as a board has him: his number, his fouls, his points; the
// last of his side called for one.
export type BoardMan = { no: string; pf: number; pts: number; last?: boolean };

type Pt2 = { x: number; y: number };

// What a face shows: a slice (u0 to u1, across) of one of the board's
// pictures - or it is the housing, a color of its own.
type PicKind =
	| "mainLong"
	| "mainEnd"
	| "barLong"
	| "barEnd"
	| "cornerMain"
	| "name"
	| "doorWide"
	| "cornerBar"
	| "ribbon";
// (`cut`: where one picture ends and the next begins, at its left and
// right edges - a seam there; across one picture, none.)
type Skin =
	| { pic: PicKind; u0: number; u1: number; cut: [boolean, boolean] }
	| { color: string };

// One level of the board: its outline seen from above, the corners in
// reading order - starting at the left end of the side facing the main
// camera and going round toward the right, so that each side's picture
// reads left to right from in front of it - from z0 up to z1, and what each
// side shows.
type Tier = {
	upper?: Pt2[];
	video?: { width: number; height: number };
	foot: Pt2[];
	z0: number;
	z1: number;
	sides: Skin[];
	top: string;
	bottom: string;
	// (The bottom of the board: a screen of its own, lit, under it.)
	belly?: true;
};

export type JumboShape = {
	style: JumboStyle;
	tiers: Tier[];
	// Where the speakers hang, and the cables go up from.
	speakers: Pt2[];
	cables: Pt2[];
	cableTop?: number;
	// The sizes of its screens (feet across): the long sides and the ends,
	// the corners', the ring's long sides and ends; and how tall the screens
	// and the ring.
	longW: number;
	endW: number;
	cornerW: number;
	barLongW: number;
	barEndW: number;
	mainH: number;
	barH: number;
	// The whole of it, for knowing if it is in the picture.
	x0: number;
	x1: number;
	y0: number;
	y1: number;
	z0: number;
	z1: number;
};

const CX = COURT_W / 2;
const CY = COURT_H / 2;
const HOUSING = "#17181d";
const HOUSING_TOP = "#24252b";

// A box w across (x) and d deep (y), its corners cut off by c, about center
// court - in reading order (see Tier).
const boxFoot = (w: number, d: number, c: number): Pt2[] => {
	const x0 = CX - w / 2;
	const x1 = CX + w / 2;
	const y0 = CY - d / 2;
	const y1 = CY + d / 2;
	if (c <= 0) {
		return [
			{ x: x0, y: y1 },
			{ x: x1, y: y1 },
			{ x: x1, y: y0 },
			{ x: x0, y: y0 },
		];
	}
	return [
		{ x: x0 + c, y: y1 },
		{ x: x1 - c, y: y1 },
		{ x: x1, y: y1 - c },
		{ x: x1, y: y0 + c },
		{ x: x1 - c, y: y0 },
		{ x: x0 + c, y: y0 },
		{ x: x0, y: y0 + c },
		{ x: x0, y: y1 - c },
	];
};

// A box with its corners rounded off (radius r, `steps` faces a corner),
// the long sides and the ends straight: a halo seen from above.
const roundFoot = (w: number, d: number, r: number, steps: number): Pt2[] => {
	const out: Pt2[] = [];
	// Round the corners in reading order, each from where the side before it
	// ends: front right, back right, back left, front left.
	const corners: [number, number, number][] = [
		[CX + w / 2 - r, CY + d / 2 - r, Math.PI / 2],
		[CX + w / 2 - r, CY - d / 2 + r, 0],
		[CX - w / 2 + r, CY - d / 2 + r, -Math.PI / 2],
		[CX - w / 2 + r, CY + d / 2 - r, -Math.PI],
	];
	for (const [cx, cy, a0] of corners) {
		for (let i = 0; i <= steps; i++) {
			const a = a0 - (i / steps) * (Math.PI / 2);
			out.push({ x: cx + r * Math.cos(a), y: cy + r * Math.sin(a) });
		}
	}
	// (Starting at the front's left end.)
	const last = out.pop()!;
	return [last, ...out];
};

// A long low box whose long sides bow out by `bow` at their middle, each
// in `segs` faces: the ends straight.
const bowFoot = (w: number, d: number, bow: number, segs: number): Pt2[] => {
	const x0 = CX - w / 2;
	const out: Pt2[] = [];
	const at = (i: number) => {
		const u = i / segs;
		return { x: x0 + u * w, b: bow * Math.sin(u * Math.PI) };
	};
	for (let i = 0; i <= segs; i++) {
		const { x, b } = at(i);
		out.push({ x, y: CY + d / 2 + b });
	}
	for (let i = segs; i >= 0; i--) {
		const { x, b } = at(i);
		out.push({ x, y: CY - d / 2 - b });
	}
	return out;
};

const len = (a: Pt2, b: Pt2) => Math.hypot(b.x - a.x, b.y - a.y);

// The sides of an outline, each a slice of the picture for the run of sides
// it belongs to: the long sides (front and back), the ends, and the corners
// between - by how each side faces.
const skinsFor = (
	foot: Pt2[],
	long: PicKind,
	end: PicKind,
	corner: PicKind | string,
): Skin[] => {
	const n = foot.length;
	const facing = (i: number) => {
		const a = foot[i]!;
		const b = foot[(i + 1) % n]!;
		const dx = b.x - a.x;
		const dy = b.y - a.y;
		const l = Math.hypot(dx, dy) || 1;
		// Outward: square to the way it reads (see Tier).
		const nx = -dy / l;
		const ny = dx / l;
		return Math.abs(ny) > 0.985
			? "long"
			: Math.abs(nx) > 0.985
				? "end"
				: "corner";
	};
	const kinds = foot.map((_, i) => facing(i));
	// Each run of sides facing the same way shares one picture, a slice each
	// by its length.
	const out: Skin[] = [];
	for (let i = 0; i < n;) {
		let j = i;
		while (j + 1 < n && kinds[j + 1] === kinds[i]) {
			j++;
		}
		const kind = kinds[i]!;
		const pic: PicKind | string =
			kind === "long" ? long : kind === "end" ? end : corner;
		let total = 0;
		for (let k = i; k <= j; k++) {
			total += len(foot[k]!, foot[(k + 1) % n]!);
		}
		let run = 0;
		for (let k = i; k <= j; k++) {
			const l = len(foot[k]!, foot[(k + 1) % n]!);
			if (pic.startsWith("#")) {
				out.push({ color: pic });
			} else {
				out.push({
					pic: pic as PicKind,
					u0: run / total,
					u1: (run + l) / total,
					cut: [k === i, k === j],
				});
			}
			run += l;
		}
		i = j + 1;
	}
	return out;
};

// The lower ring: one run of the ribbon boards' picture all the way round.
const ribbonSkins = (foot: Pt2[], ribbonFt: number): Skin[] => {
	const n = foot.length;
	let run = 0;
	return foot.map((a, i) => {
		const l = len(a, foot[(i + 1) % n]!);
		const s = {
			pic: "ribbon" as const,
			u0: run / ribbonFt,
			u1: (run + l) / ribbonFt,
			cut: [false, false] as [boolean, boolean],
		};
		run += l;
		return s;
	});
};

// The length of the ribbon boards' picture, in feet (see RIBBON in arena.ts).
const RIBBON_FT = COURT_W + 80;

// How much lower than drawn below each hangs: low enough that its ring of
// score clears the line of play written over the top of the picture on a
// phone.
const DROP = 2.5;
export const jumboShape = (style: JumboStyle): JumboShape => {
	const s = shapeOf(style);
	return {
		...s,
		tiers: s.tiers.map((t) => ({ ...t, z0: t.z0 - DROP, z1: t.z1 - DROP })),
		z0: s.z0 - DROP,
		z1: s.z1 - DROP,
	};
};
const shapeOf = (style: JumboStyle): JumboShape => {
	if (style === "halo") {
		const main = boxFoot(30, 21, 0.9);
		const halo = roundFoot(41, 31, 7.5, 3);
		const trim = boxFoot(27.5, 18.5, 0);
		const crown = boxFoot(24, 16, 0);
		return {
			style,
			tiers: [
				{
					foot: trim,
					z0: 27.4,
					z1: 28.6,
					sides: ribbonSkins(trim, RIBBON_FT),
					top: HOUSING,
					bottom: HOUSING,
					belly: true,
				},
				{
					foot: main,
					z0: 28.6,
					z1: 44.4,
					sides: skinsFor(main, "mainLong", "mainEnd", HOUSING),
					top: HOUSING,
					bottom: HOUSING,
				},
				{
					foot: halo,
					z0: 44.4,
					z1: 49.6,
					sides: skinsFor(halo, "barLong", "barEnd", "cornerBar"),
					top: HOUSING_TOP,
					bottom: HOUSING,
				},
				{
					foot: crown,
					z0: 49.6,
					z1: 51.4,
					sides: crown.map(() => ({ color: HOUSING })),
					top: HOUSING_TOP,
					bottom: HOUSING,
				},
			],
			speakers: [
				{ x: CX - 17, y: CY + 12.5 },
				{ x: CX + 17, y: CY + 12.5 },
				{ x: CX + 17, y: CY - 12.5 },
				{ x: CX - 17, y: CY - 12.5 },
			],
			cables: crown,
			longW: 28.2,
			endW: 19.2,
			cornerW: 0,
			barLongW: 26,
			barEndW: 16,
			mainH: 44.4 - 28.6,
			barH: 49.6 - 44.4,
			x0: CX - 20.5,
			x1: CX + 20.5,
			y0: CY - 15.5,
			y1: CY + 15.5,
			z0: 27.4,
			z1: 51.4,
		};
	}
	if (style === "wide") {
		const main = bowFoot(42, 14, 1.8, 6);
		const bar = bowFoot(42.6, 14.6, 1.8, 6);
		const lower = bowFoot(39, 11.5, 1.5, 6);
		const crown = boxFoot(30, 8, 0);
		return {
			style,
			tiers: [
				{
					foot: lower,
					z0: 27.6,
					z1: 29.6,
					sides: ribbonSkins(lower, RIBBON_FT),
					top: HOUSING,
					bottom: HOUSING,
					belly: true,
				},
				{
					foot: main,
					z0: 29.6,
					z1: 45,
					sides: skinsFor(main, "mainLong", "mainEnd", HOUSING),
					top: HOUSING,
					bottom: HOUSING,
				},
				{
					foot: bar,
					z0: 45,
					z1: 48.8,
					sides: skinsFor(bar, "barLong", "barEnd", HOUSING),
					top: HOUSING_TOP,
					bottom: HOUSING,
				},
				{
					foot: crown,
					z0: 48.8,
					z1: 50.6,
					sides: crown.map(() => ({ color: HOUSING })),
					top: HOUSING_TOP,
					bottom: HOUSING,
				},
			],
			speakers: [
				{ x: CX - 23.5, y: CY + 6 },
				{ x: CX + 23.5, y: CY + 6 },
				{ x: CX + 23.5, y: CY - 6 },
				{ x: CX - 23.5, y: CY - 6 },
			],
			cables: crown,
			longW: 42.2,
			endW: 14,
			cornerW: 0,
			barLongW: 42.8,
			barEndW: 14.6,
			mainH: 45 - 29.6,
			barH: 48.8 - 45,
			x0: CX - 23.5,
			x1: CX + 23.5,
			y0: CY - 9.5,
			y1: CY + 9.5,
			z0: 27.6,
			z1: 50.6,
		};
	}
	const W = 30;
	const D = 24;
	const C = 3.4;
	const main = boxFoot(W, D, C);
	const bar = boxFoot(W + 0.5, D + 0.5, C);
	const lower = boxFoot(W - 2.6, D - 2.6, C - 1);
	const crown = boxFoot(W - 8, D - 8, 2);
	return {
		style,
		tiers: [
			{
				foot: lower,
				z0: 26.8,
				z1: 29,
				sides: ribbonSkins(lower, RIBBON_FT),
				top: HOUSING,
				bottom: HOUSING,
				belly: true,
			},
			{
				foot: main,
				z0: 29,
				z1: 45,
				sides: skinsFor(main, "mainLong", "mainEnd", "cornerMain"),
				top: HOUSING,
				bottom: HOUSING,
			},
			{
				foot: bar,
				z0: 45,
				z1: 49.2,
				sides: skinsFor(bar, "barLong", "barEnd", "cornerBar"),
				top: HOUSING_TOP,
				bottom: HOUSING,
			},
			{
				foot: crown,
				z0: 49.2,
				z1: 51.2,
				sides: crown.map(() => ({ color: HOUSING })),
				top: HOUSING_TOP,
				bottom: HOUSING,
			},
		],
		speakers: [
			{ x: CX - W / 2 - 1.2, y: CY + D / 2 + 1.2 },
			{ x: CX + W / 2 + 1.2, y: CY + D / 2 + 1.2 },
			{ x: CX + W / 2 + 1.2, y: CY - D / 2 - 1.2 },
			{ x: CX - W / 2 - 1.2, y: CY - D / 2 - 1.2 },
		],
		cables: crown,
		longW: W - 2 * C,
		endW: D - 2 * C,
		cornerW: C * Math.SQRT2,
		barLongW: W + 0.5 - 2 * C,
		barEndW: D + 0.5 - 2 * C,
		mainH: 16,
		barH: 4.2,
		x0: CX - W / 2 - 2,
		x1: CX + W / 2 + 2,
		y0: CY - D / 2 - 2,
		y1: CY + D / 2 + 2,
		z0: 26.8,
		z1: 51.2,
	};
};

// ---- the pictures -----------------------------------------------------------

// Pixels to a foot: the screens, and the rings (finer, for the score).
const MAIN_PX = 11;
const BAR_PX = 15;

// (`vivid`: the color that shows up on a dark screen - the first, unless it
// is near black itself.)
type Colors = {
	main: string;
	trim: string;
	accent: string;
	vivid: string;
	// The building's lettering (see boardArt.ts).
	face: BoardFace;
};
const colorsOf = (team: ArenaTeam | undefined, fallback: string): Colors => {
	const main = team?.colors?.[0] || fallback;
	const trim = team?.colors?.[1] || "#f2c14e";
	// A second color too close to black - or to the first - reads as
	// nothing beside it on a dark board.
	const accent =
		luminance(trim) < 0.16 || Math.abs(luminance(trim) - luminance(main)) < 0.22
			? luminance(main) > 0.7
				? "#111216"
				: "#f4f4f4"
			: trim;
	const third = team?.colors?.[2];
	const vivid =
		luminance(main) >= 0.12
			? main
			: luminance(trim) >= 0.12
				? trim
				: third && luminance(third) >= 0.12
					? third
					: "#d9dce1";
	return { main, trim, accent, vivid, face: houseFace(team) };
};

const canvasOf = (w: number, h: number) => {
	const c = makeCanvas();
	c.width = Math.max(1, Math.round(w));
	c.height = Math.max(1, Math.round(h));
	return c;
};

// Board lettering, in the building's own face - `size` px high as a line of
// type is, its capitals seven tenths of that, made smaller to fit `maxW` -
// the middle of its capitals at `y`.
const LETTER_CAPS = 0.7;
export const fitText = (
	ctx: PicPen,
	text: string,
	x: number,
	y: number,
	size: number,
	maxW: number,
	color: string,
	letters: Letters,
) => {
	if (!text) {
		return;
	}
	let caps = size * LETTER_CAPS;
	let w = lettersWide(ctx, text, caps, letters);
	if (w > maxW && w > 0) {
		caps *= maxW / w;
		w = lettersWide(ctx, text, caps, letters);
	}
	letter(ctx, text, x - w / 2, y, caps, letters, color);
};

// A logo fitted into a box, centered.
export const drawLogo = (
	ctx: PicPen,
	logo: PicCanvas,
	cx: number,
	cy: number,
	box: number,
) => {
	const k = box / Math.max(logo.width, logo.height);
	const w = logo.width * k;
	const h = logo.height * k;
	ctx.drawImage(logo, cx - w / 2, cy - h / 2, w, h);
};

// And one as dark as what it is on: a line of light round it (the Breslin
// Center's, a green helmet on black).
const drawLogoLit = (
	ctx: PicPen,
	logo: PicCanvas,
	cx: number,
	cy: number,
	box: number,
) => {
	const line = Math.max(1.5, box * 0.012);
	const size = Math.ceil(box);
	const white = makeCanvas();
	white.width = size;
	white.height = size;
	const pen = pen2d(white);
	if (pen) {
		drawLogo(pen, logo, size / 2, size / 2, box);
		pen.globalCompositeOperation = "source-in";
		pen.fillStyle = "#eef1ef";
		pen.fillRect(0, 0, size, size);
		for (let i = 0; i < 16; i++) {
			const a = (i / 16) * 2 * Math.PI;
			ctx.drawImage(
				white,
				cx - size / 2 + Math.cos(a) * line,
				cy - size / 2 + Math.sin(a) * line,
			);
		}
	}
	drawLogo(ctx, logo, cx, cy, box);
};

// One painted on black: a dark one's dark parts in the ink given, its light ones
// left out (Iowa's black hawk, gold on Carver-Hawkeye Arena's signs); any other as
// it is.
const drawLogoPainted = (
	ctx: PicPen,
	logo: PicCanvas,
	cx: number,
	cy: number,
	box: number,
	ink: string,
) => {
	const size = Math.ceil(box);
	const own = makeCanvas(size, size);
	const pen = pen2d(own);
	try {
		if (pen) {
			drawLogo(pen, logo, size / 2, size / 2, box);
			const px = pen.getImageData(0, 0, size, size);
			const d = px.data;
			const light = (i: number) =>
				(0.299 * d[i]! + 0.587 * d[i + 1]! + 0.114 * d[i + 2]!) / 255;
			let sum = 0;
			let all = 0;
			for (let i = 0; i < d.length; i += 4) {
				sum += light(i) * d[i + 3]!;
				all += d[i + 3]!;
			}
			if (all > 0 && sum / all < 0.25) {
				for (let i = 0; i < d.length; i += 4) {
					d[i + 3] = d[i + 3]! * (1 - light(i));
				}
				pen.putImageData(px, 0, 0);
				pen.globalCompositeOperation = "source-in";
				pen.fillStyle = ink;
				pen.fillRect(0, 0, size, size);
				ctx.drawImage(own, cx - size / 2, cy - size / 2);
				return;
			}
		}
	} catch {
		// (A picture that may not be read: as it is.)
	}
	drawLogo(ctx, logo, cx, cy, box);
};

// Streaks across a screen in the team's colors, the motion graphics a
// building's boards run behind the team's logo.
const streaks = (
	ctx: PicPen,
	w: number,
	h: number,
	c: Colors,
	seed: number,
) => {
	const g = ctx.createLinearGradient(0, 0, w, h);
	g.addColorStop(0, shade(c.main, 0.18));
	g.addColorStop(0.55, c.main);
	g.addColorStop(1, shade(c.main, -0.45));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	ctx.save();
	ctx.transform(1, 0, -0.55, 1, 0, 0);
	for (let i = 0; i < 9; i++) {
		const y = ((i * 0.137 + seed * 0.31) % 1) * h;
		const bh = h * (0.025 + ((i * 7 + seed) % 5) * 0.012);
		const x = ((i * 0.29 + seed * 0.17) % 1) * w * 0.8;
		const bw = w * (0.35 + ((i * 3) % 4) * 0.12);
		ctx.globalAlpha = 0.16 + ((i * 5) % 3) * 0.1;
		ctx.fillStyle =
			i % 3 === 0 ? c.accent : i % 3 === 1 ? "#ffffff" : shade(c.main, -0.5);
		ctx.fillRect(x + y * 0.55, y, bw, bh);
	}
	ctx.restore();
	ctx.globalAlpha = 1;
};

// A burst of rays from the middle, for a big play.
const burst = (ctx: PicPen, w: number, h: number, c: Colors) => {
	ctx.fillStyle = shade(c.vivid, -0.35);
	ctx.fillRect(0, 0, w, h);
	const cx = w / 2;
	const cy = h / 2;
	const r = Math.hypot(w, h);
	const n = 18;
	ctx.fillStyle = c.vivid;
	for (let i = 0; i < n; i += 2) {
		const a0 = (i / n) * Math.PI * 2;
		const a1 = ((i + 1) / n) * Math.PI * 2;
		ctx.beginPath();
		ctx.moveTo(cx, cy);
		ctx.lineTo(cx + r * Math.cos(a0), cy + r * Math.sin(a0));
		ctx.lineTo(cx + r * Math.cos(a1), cy + r * Math.sin(a1));
		ctx.closePath();
		ctx.fill();
	}
	const g = ctx.createRadialGradient(cx, cy, 0, cx, cy, Math.max(w, h) * 0.6);
	g.addColorStop(0, "rgba(255,255,255,0.35)");
	g.addColorStop(1, "rgba(0,0,0,0.35)");
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
};

export type JumboTeams = {
	home: ArenaTeam | undefined;
	away: ArenaTeam | undefined;
	// A neutral floor's building (see neutralSite.ts): its screens the
	// event's, in its city, between the score - never a side's cheers.
	host?: ArenaTeam;
	// [road, home], once loaded.
	logos: [PicCanvas?, PicCanvas?];
	ads: ArenaAd[];
	// The building's name as its own signs have it, once loaded.
	sign?: PicCanvas;
	// (Over its ends, where that is another.)
	signEnd?: PicCanvas;
	// The sponsors painted on an old one, over it and under it (see arenaAds.ts
	// AdPlan).
	painted?: AdPlan["painted"];
};

// THE SCORE ROUND THE RING: each side's name in its colors with its logo,
// its score beside it on black - the road team on the left - and the period
// and the clock between them.
export const paintScoreBar = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: Pick<JumboTeams, "home" | "away" | "logos" | "host">,
	live: JumboLive | undefined,
) => {
	const { face } = colorsOf(teams.host ?? teams.home, "#8c1d40");
	ctx.fillStyle = "#050608";
	ctx.fillRect(0, 0, w, h);
	const home = colorsOf(teams.home, "#8c1d40");
	const away = colorsOf(teams.away, "#1d3461");
	const { score, side, pad, inner } = scoreBarParts(w, h);
	([0, 1] as const).forEach((i) => {
		const team = i === 0 ? teams.away : teams.home;
		const c = i === 0 ? away : home;
		const x = i === 0 ? 0 : w - side;
		const g = ctx.createLinearGradient(0, pad, 0, h - pad);
		g.addColorStop(0, shade(c.main, 0.14));
		g.addColorStop(1, shade(c.main, -0.22));
		ctx.fillStyle = g;
		ctx.fillRect(x, pad, side, inner);
		// A stripe of its second color along the inside edge.
		ctx.fillStyle = c.accent;
		const stripe = Math.max(1, Math.round(side * 0.025));
		ctx.fillRect(i === 0 ? x + side - stripe : x, pad, stripe, inner);
		const logo = teams.logos[i];
		const name = (team?.abbrev ?? (i === 0 ? "AWAY" : "HOME")).toUpperCase();
		const room = side - stripe;
		if (logo && room > inner * 2.4) {
			const lx = i === 0 ? x + inner * 0.62 : x + side - inner * 0.62;
			drawLogo(ctx, logo, lx, h / 2, inner * 0.9);
			const tx = i === 0 ? x + inner * 1.25 : x + stripe;
			fitText(
				ctx,
				name,
				tx + (room - inner * 1.25) / 2,
				h / 2,
				inner * 0.78,
				(room - inner * 1.25) * 0.8,
				inkOn(c.main),
				{ face },
			);
		} else {
			fitText(
				ctx,
				name,
				(i === 0 ? x : x + stripe) + room / 2,
				h / 2,
				inner * 0.78,
				room * 0.86,
				inkOn(c.main),
				{ face },
			);
		}
		// The score, on black.
		const sx = i === 0 ? side : w - side - score;
		ctx.fillStyle = "#000000";
		ctx.fillRect(sx, pad, score, inner);
		const pts = live?.score?.[i];
		fitText(
			ctx,
			pts === undefined ? "" : String(pts),
			sx + score / 2,
			h / 2,
			inner * 0.98,
			score * 0.9,
			"#ffffff",
			{ face: digitsFace(face) },
		);
	});
	paintScoreBarClock(ctx, w, h, live, face);
	// The ring's lit edges, in the home team's trim.
	ctx.fillStyle = home.accent;
	ctx.fillRect(0, 0, w, Math.max(1, pad * 0.6));
	ctx.fillRect(0, h - Math.max(1, pad * 0.6), w, Math.max(1, pad * 0.6));
};

// The middle, the scores, and each side's name: shares of the width.
const scoreBarParts = (w: number, h: number) => {
	// (A tall one - an end's, deeper than the band beside it: more of its
	// width to the clock.)
	const tall = Math.min(1, Math.max(0, 3 - w / h));
	const mid = Math.min(w * (0.22 + 0.12 * tall), h * 2.6);
	const score = Math.min(w * 0.13, h * 1.55);
	const side = (w - mid - 2 * score) / 2;
	const pad = Math.max(1, Math.round(h * 0.07));
	return { mid, score, side, pad, inner: h - 2 * pad };
};

// A box of a picture, in whole pixels: x, y, w, h.
export type PicBox = [number, number, number, number];

// The middle of the score bar, the period over the clock, in whole pixels:
// painted again by itself while only the clock changes (see gpu/
// scoreboard.ts boardPaint).
export const scoreBarClockBox = (w: number, h: number): PicBox => {
	const { mid, score, side, pad, inner } = scoreBarParts(w, h);
	const x0 = Math.round(side + score + pad);
	const x1 = Math.round(side + score + mid - pad);
	return [x0, pad, x1 - x0, inner];
};
export const paintScoreBarClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
	face: BoardFace,
) => {
	const { mid, score, side, pad, inner } = scoreBarParts(w, h);
	const [bx, by, bw, bh] = scoreBarClockBox(w, h);
	const mx = side + score;
	cutPaint(ctx, { x: bx, y: by, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = "#101217";
		ctx.fillRect(bx, by, bw, bh);
		const clock = live?.clock ?? "";
		const period = live?.period ?? "";
		const word = !/\d/.test(clock) || /^(END|FINAL|HALF)/.test(clock);
		if (period && !word) {
			fitText(
				ctx,
				period,
				mx + mid / 2,
				pad + inner * 0.24,
				inner * 0.38,
				mid * 0.8,
				"#ffc531",
				{ face: digitsFace(face) },
			);
			fitText(
				ctx,
				clock,
				mx + mid / 2,
				pad + inner * 0.68,
				inner * 0.62,
				Math.min(mid * 0.86, bw * 0.97),
				"#ffffff",
				{ face: digitsFace(face) },
			);
		} else {
			fitText(
				ctx,
				clock,
				mx + mid / 2,
				h / 2,
				inner * 0.62,
				mid * 0.86,
				"#ffc531",
				{ face: digitsFace(face) },
			);
		}
	});
};

// The ring between the scores, at the corners: the home team's color.
const paintCornerBar = (w: number, h: number, home: Colors) => {
	const c = canvasOf(w, h);
	paintCornerBarOn(pen2d(c)!, c.width, c.height, home);
	return c;
};
const paintCornerBarOn = (ctx: PicPen, w: number, h: number, home: Colors) => {
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, shade(home.main, 0.12));
	g.addColorStop(1, shade(home.main, -0.3));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = home.accent;
	ctx.fillRect(0, h * 0.42, w, Math.max(1, h * 0.12));
	ctx.fillRect(0, 0, w, Math.max(1, h * 0.05));
	ctx.fillRect(0, h - Math.max(1, h * 0.05), w, Math.max(1, h * 0.05));
};

// The screens on the corners between the big ones: the logo at the top
// and the team's name down them, a letter over the next, the way the old
// boards spelled their sponsor down theirs.
const paintCornerMain = (
	w: number,
	h: number,
	home: Colors,
	team: ArenaTeam | undefined,
	logo: PicCanvas | undefined,
) => {
	const c = canvasOf(w, h);
	paintCornerMainOn(pen2d(c)!, c.width, c.height, home, team, logo);
	return c;
};
const paintCornerMainOn = (
	ctx: PicPen,
	w: number,
	h: number,
	home: Colors,
	team: ArenaTeam | undefined,
	logo: PicCanvas | undefined,
) => {
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, shade(home.main, -0.2));
	g.addColorStop(1, shade(home.main, -0.55));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	let top = w * 0.2;
	if (logo) {
		drawLogo(ctx, logo, w / 2, w * 0.62, w * 0.86);
		top = w * 1.2;
	}
	const word = (team?.abbrev || team?.name || "").toUpperCase().slice(0, 4);
	const room = h - top - w * 0.15;
	const step = room / Math.max(1, word.length);
	[...word].forEach((ch, i) => {
		fitText(
			ctx,
			ch,
			w / 2,
			top + step * (i + 0.5),
			Math.min(step * 0.86, w * 0.92),
			w * 0.84,
			home.accent,
			{ face: home.face },
		);
	});
};

// A TEAM'S PANEL beside the big picture (Foster Pavilion's), on its color:
// its logo and its name along the top, its score under them.
const paintTeamPanel = (
	ctx: PicPen,
	w: number,
	h: number,
	i: 0 | 1,
	teams: JumboTeams,
	pts: number | undefined,
	face: Letters["face"],
) => {
	const team = i === 0 ? teams.away : teams.home;
	const c = colorsOf(team, i === 0 ? "#1d3461" : "#8c1d40");
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, shade(c.main, 0.12));
	g.addColorStop(1, shade(c.main, -0.25));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	if (h > w * 1.5) {
		// (A tall one, as Gersten Pavilion's: its logo over its score.)
		const logo = teams.logos[i];
		if (logo) {
			drawLogo(ctx, logo, w / 2, h * 0.3, w * 0.84);
		} else {
			fitText(
				ctx,
				(team?.abbrev ?? (i === 0 ? "AWAY" : "HOME")).toUpperCase(),
				w / 2,
				h * 0.3,
				h * 0.24,
				w * 0.84,
				"#ffffff",
				{ face },
			);
		}
		fitText(
			ctx,
			pts === undefined ? "" : String(pts),
			w / 2,
			h * 0.74,
			h * 0.36,
			w * 0.84,
			inkOn(c.main),
			{ face: digitsFace(face) },
		);
		return;
	}
	const top = h * 0.34;
	ctx.fillStyle = shade(c.main, -0.45);
	ctx.fillRect(0, 0, w, top);
	ctx.fillStyle = c.accent;
	ctx.fillRect(0, top, w, Math.max(1, h * 0.02));
	const logo = teams.logos[i];
	const left = logo ? top * 1.1 : 0;
	if (logo) {
		drawLogo(ctx, logo, top * 0.6, top / 2, top * 0.86);
	}
	const name = (team?.region ?? team?.abbrev ?? (i === 0 ? "AWAY" : "HOME"))
		.trim()
		.toUpperCase();
	const mid = left + (w - left) / 2;
	fitText(ctx, name, mid, top / 2, top * 0.86, (w - left) * 0.9, "#ffffff", {
		face,
	});
	fitText(
		ctx,
		pts === undefined ? "" : String(pts),
		w / 2,
		(h + top) / 2,
		(h - top) * 1.15,
		w * 0.8,
		inkOn(c.main),
		{ face: digitsFace(face) },
	);
};

// A TEAM'S WALL of screen beside the picture (Gampel Pavilion's), as tall as it:
// its color, its name in outline over and over, its logo across them.
const paintTeamWall = (
	ctx: PicPen,
	w: number,
	h: number,
	i: 0 | 1,
	teams: JumboTeams,
	face: Letters["face"],
) => {
	const team = i === 0 ? teams.away : teams.home;
	const c = colorsOf(team, i === 0 ? "#1d3461" : "#8c1d40");
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, shade(c.main, 0.14));
	g.addColorStop(1, shade(c.main, -0.2));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	const name = (team?.region ?? team?.abbrev ?? (i === 0 ? "AWAY" : "HOME"))
		.trim()
		.toUpperCase();
	const faint = shade(c.main, luminance(c.main) < 0.5 ? 0.16 : -0.14);
	const logo = teams.logos[i];
	for (let k = 0; k < 4; k++) {
		fitText(
			ctx,
			name,
			w / 2,
			h * (0.125 + 0.25 * k),
			h * 0.3,
			w * 0.94,
			faint,
			{
				face,
			},
		);
	}
	if (logo) {
		drawLogo(ctx, logo, w / 2, h / 2, Math.min(w, h) * 0.92);
	} else {
		fitText(ctx, name, w / 2, h / 2, h * 0.5, w * 0.9, inkOn(c.main), {
			face,
		});
	}
};

// THE SCORE STOOD ON END (Gampel Pavilion's, at the side of each wall of
// screens): the home team's over the road one's, each logo toward the middle,
// the period and the clock between them.
export const paintScoreTower = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const home = colorsOf(teams.home, "#8c1d40");
	const away = colorsOf(teams.away, "#1d3461");
	const { face } = colorsOf(teams.host ?? teams.home, "#8c1d40");
	ctx.fillStyle = "#050608";
	ctx.fillRect(0, 0, w, h);
	const [, y0, , mid] = scoreTowerClockBox(w, h);
	const pad = Math.max(1, Math.round(w * 0.04));
	([1, 0] as const).forEach((i) => {
		const c = i === 1 ? home : away;
		const [top, foot] = i === 1 ? [pad, y0] : [y0 + mid, h - pad];
		const tall = foot - top;
		const g = ctx.createLinearGradient(0, top, 0, foot);
		g.addColorStop(0, shade(c.main, 0.14));
		g.addColorStop(1, shade(c.main, -0.22));
		ctx.fillStyle = g;
		ctx.fillRect(pad, top, w - 2 * pad, tall);
		// (Its score in a dark box at the far end from the clock.)
		const box = tall * 0.54;
		const by = i === 1 ? top + pad : foot - pad - box;
		ctx.fillStyle = "#000000";
		ctx.fillRect(3 * pad, by, w - 6 * pad, box);
		const pts = live?.score?.[i];
		fitText(
			ctx,
			pts === undefined ? "" : String(pts),
			w / 2,
			by + box / 2,
			box * 1.05,
			w * 0.68,
			"#ffffff",
			{ face: digitsFace(face) },
		);
		const room = tall - box - 2 * pad;
		const y = i === 1 ? foot - pad / 2 - room / 2 : top + pad / 2 + room / 2;
		const logo = teams.logos[i];
		if (logo) {
			drawLogo(ctx, logo, w / 2, y, room * 0.94);
		} else {
			const team = i === 1 ? teams.home : teams.away;
			fitText(
				ctx,
				(team?.abbrev ?? (i === 1 ? "HOME" : "AWAY")).toUpperCase(),
				w / 2,
				y,
				room * 0.9,
				w * 0.8,
				inkOn(c.main),
				{ face },
			);
		}
	});
	paintScoreTowerClock(ctx, w, h, live, face);
};
// THE SCORE ON A PANEL (the Fertitta Center's, at the left of each end's long
// screen): the two teams side by side, each its logo over its score, the clock
// and the period in a dark bar under both.
export const paintScorePanel = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const { face } = colorsOf(teams.host ?? teams.home, "#8c1d40");
	ctx.fillStyle = "#050608";
	ctx.fillRect(0, 0, w, h);
	const pad = Math.max(1, Math.round(h * 0.022));
	const [, foot] = scorePanelClockBox(w, h);
	([1, 0] as const).forEach((i, k) => {
		const team = i === 1 ? teams.home : teams.away;
		const c = colorsOf(team, i === 1 ? "#8c1d40" : "#1d3461");
		const wide = (w - 3 * pad) / 2;
		const x = pad + k * (wide + pad);
		const tall = foot - 2 * pad;
		const g = ctx.createLinearGradient(0, pad, 0, pad + tall);
		g.addColorStop(0, shade(c.main, 0.12));
		g.addColorStop(1, shade(c.main, -0.24));
		ctx.fillStyle = g;
		ctx.fillRect(x, pad, wide, tall);
		const logo = teams.logos[i];
		const [mx, my] = [x + wide / 2, pad + tall * 0.29];
		if (logo) {
			drawLogo(ctx, logo, mx, my, Math.min(wide * 0.8, tall * 0.5));
		} else {
			fitText(
				ctx,
				(team?.abbrev ?? (i === 1 ? "HOME" : "AWAY")).toUpperCase(),
				mx,
				my,
				tall * 0.4,
				wide * 0.84,
				inkOn(c.main),
				{ face },
			);
		}
		const pts = live?.score?.[i];
		fitText(
			ctx,
			pts === undefined ? "" : String(pts),
			mx,
			pad + tall * 0.77,
			tall * 0.44,
			wide * 0.86,
			inkOn(c.main),
			{ face: digitsFace(face) },
		);
	});
	paintScorePanelClock(ctx, w, h, live, face);
};
export const scorePanelClockBox = (w: number, h: number): PicBox => {
	const tall = Math.round(h * 0.23);
	return [0, Math.round(h - tall), Math.round(w), tall];
};
export const paintScorePanelClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
	face: BoardFace,
) => {
	const [x, y, bw, bh] = scorePanelClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = "#101217";
		ctx.fillRect(x, y, bw, bh);
		const clock = live?.clock ?? "";
		const period = live?.period ?? "";
		const word = !/\d/.test(clock) || /^(END|FINAL|HALF)/.test(clock);
		const letters = { face: digitsFace(face) };
		const mid = y + bh * 0.48;
		if (period && !word) {
			const amber = "#ffc531";
			fitText(ctx, clock, bw * 0.34, mid, bh * 0.8, bw * 0.56, amber, letters);
			fitText(ctx, period, bw * 0.81, mid, bh * 0.66, bw * 0.3, "#ffffff", {
				...letters,
			});
		} else {
			fitText(ctx, clock, bw / 2, mid, bh * 0.72, bw * 0.9, "#ffc531", letters);
		}
	});
};
export const scoreTowerClockBox = (w: number, h: number): PicBox => {
	const tall = Math.round(h * 0.17);
	return [0, Math.round((h - tall) / 2), Math.round(w), tall];
};
export const paintScoreTowerClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive | undefined,
	face: BoardFace,
) => {
	const [x, y, bw, bh] = scoreTowerClockBox(w, h);
	cutPaint(ctx, { x, y, w: bw, h: bh }, (ctx) => {
		ctx.fillStyle = "#101217";
		ctx.fillRect(x, y, bw, bh);
		const clock = live?.clock ?? "";
		const period = live?.period ?? "";
		const word = !/\d/.test(clock) || /^(END|FINAL|HALF)/.test(clock);
		const letters = { face: digitsFace(face) };
		if (period && !word) {
			fitText(
				ctx,
				period,
				w / 2,
				y + bh * 0.24,
				bh * 0.4,
				bw * 0.8,
				"#ffc531",
				{
					...letters,
				},
			);
			fitText(
				ctx,
				clock,
				w / 2,
				y + bh * 0.66,
				bh * 0.72,
				bw * 0.9,
				"#ffffff",
				{
					...letters,
				},
			);
		} else {
			fitText(ctx, clock, w / 2, y + bh / 2, bh * 0.66, bw * 0.9, "#ffc531", {
				...letters,
			});
		}
	});
};

// THE BIG SCREENS. Over a break, the score - each team's logo over its
// score, the clock between - or the home team's logo on its colors; on the
// building's cues (see boardAt) what the other boards shout; and its
// sponsors in turn with them.
const paintMain = (
	w: number,
	h: number,
	screen: BoardScreen,
	alt: boolean,
	teams: JumboTeams,
	live: JumboLive | undefined,
): PicCanvas => {
	const c = canvasOf(w, h);
	paintMainOn(pen2d(c)!, c.width, c.height, screen, alt, teams, live);
	return c;
};
// (On a picture of its own - see scoreboard.ts.)
export const paintMainOn = (
	ctx: PicPen,
	w: number,
	h: number,
	screen: BoardScreen,
	alt: boolean,
	teams: JumboTeams,
	live: JumboLive | undefined,
) => {
	const home = colorsOf(teams.home, "#8c1d40");
	const away = colorsOf(teams.away, "#1d3461");
	const logo = teams.logos[1];
	const name = (teams.home?.name || teams.home?.abbrev || "").toUpperCase();
	const region = (teams.home?.region || "").toUpperCase();
	if (screen.startsWith("ad")) {
		const a = adOf(teams.ads, screen);
		if (a) {
			paintAd(ctx, 0, 0, w, h, a);
			return;
		}
		screen = "name";
		alt = true;
	}
	if (teams.host && (screen !== "name" || alt || !live?.score)) {
		const c = colorsOf(teams.host, "#14233d");
		streaks(ctx, w, h, c, 3);
		const city = (teams.host.region || "").toUpperCase();
		if (city) {
			fitText(ctx, city, w / 2, h * 0.3, h * 0.17, w * 0.66, c.accent, {
				face: c.face,
			});
		}
		// (Kept in from the edges: a long name, and boards whose screens
		// wrap round a corner.)
		fitText(
			ctx,
			(teams.host.name || "").toUpperCase(),
			w / 2,
			h * 0.58,
			h * 0.24,
			w * 0.66,
			inkOn(c.main),
			{ face: c.face },
		);
		return;
	}
	switch (screen) {
		case "name": {
			if (alt || !live?.score) {
				streaks(ctx, w, h, home, 3);
				if (logo) {
					drawLogo(ctx, logo, w / 2, h * 0.44, h * 0.66);
					fitText(
						ctx,
						name,
						w / 2,
						h * 0.87,
						h * 0.15,
						w * 0.8,
						inkOn(home.main),
						{ face: home.face },
					);
				} else {
					if (region) {
						fitText(
							ctx,
							region,
							w / 2,
							h * 0.3,
							h * 0.17,
							w * 0.8,
							home.accent,
							{ face: home.face },
						);
					}
					fitText(
						ctx,
						name,
						w / 2,
						h * 0.58,
						h * 0.32,
						w * 0.88,
						inkOn(home.main),
						{ face: home.face },
					);
				}
				break;
			}
			paintScoreboard(ctx, w, h, teams, live, home, away);
			break;
		}
		case "letsGo": {
			streaks(ctx, w, h, home, 5);
			if (logo) {
				drawLogo(ctx, logo, w * 0.5, h * 0.25, h * 0.32);
			}
			fitText(
				ctx,
				"LET'S GO",
				w / 2,
				h * (logo ? 0.55 : 0.33),
				h * 0.2,
				w * 0.8,
				home.accent,
				{ face: home.face, italic: true },
			);
			fitText(
				ctx,
				name,
				w / 2,
				h * (logo ? 0.79 : 0.65),
				h * 0.28,
				w * 0.9,
				inkOn(home.main),
				{ face: home.face, italic: true },
			);
			break;
		}
		case "win": {
			streaks(ctx, w, h, home, 5);
			if (logo) {
				drawLogo(ctx, logo, w * 0.5, h * 0.32, h * 0.46);
			}
			fitText(
				ctx,
				`${name} WIN`,
				w / 2,
				h * (logo ? 0.77 : 0.5),
				h * (logo ? 0.24 : 0.34),
				w * 0.9,
				inkOn(home.main),
				{ face: home.face, italic: true },
			);
			break;
		}
		case "noise": {
			ctx.fillStyle = "#07080c";
			ctx.fillRect(0, 0, w, h);
			// The level meter, rising across the screen.
			const bars = 16;
			const bw = w / bars;
			for (let i = 0; i < bars; i++) {
				const lvl = 0.25 + 0.7 * Math.pow(i / (bars - 1), 1.3);
				const cells = Math.round(lvl * 10);
				for (let k = 0; k < cells; k++) {
					ctx.fillStyle = k > 7 ? "#ff3b30" : k > 5 ? home.accent : home.vivid;
					ctx.fillRect(
						i * bw + bw * 0.12,
						h - (k + 1) * (h / 11),
						bw * 0.76,
						h / 11 - 2,
					);
				}
			}
			ctx.fillStyle = "rgba(0,0,0,0.65)";
			ctx.fillRect(0, h * 0.14, w, h * 0.5);
			fitText(ctx, "MAKE SOME", w / 2, h * 0.27, h * 0.17, w * 0.8, "#ffffff", {
				face: home.face,
				italic: true,
			});
			fitText(ctx, "NOISE!", w / 2, h * 0.5, h * 0.3, w * 0.86, home.accent, {
				face: home.face,
				italic: true,
			});
			break;
		}
		case "defense":
		case "defense2": {
			const lit = screen === "defense";
			const bg = lit ? home.vivid : "#07080c";
			ctx.fillStyle = bg;
			ctx.fillRect(0, 0, w, h);
			// The fence along the bottom.
			const ink = lit ? inkOn(home.vivid) : onBlack(home.accent, home.vivid);
			ctx.fillStyle = ink;
			const posts = 11;
			const pw = w / posts;
			for (let i = 0; i < posts; i++) {
				const x = i * pw + pw * 0.3;
				ctx.beginPath();
				ctx.moveTo(x, h * 0.95);
				ctx.lineTo(x, h * 0.74);
				ctx.lineTo(x + pw * 0.2, h * 0.68);
				ctx.lineTo(x + pw * 0.4, h * 0.74);
				ctx.lineTo(x + pw * 0.4, h * 0.95);
				ctx.fill();
			}
			ctx.fillRect(0, h * 0.78, w, h * 0.04);
			ctx.fillRect(0, h * 0.88, w, h * 0.04);
			fitText(ctx, "DEFENSE", w / 2, h * 0.36, h * 0.42, w * 0.92, ink, {
				face: home.face,
				italic: true,
			});
			break;
		}
		case "three":
		case "dunk":
		case "andOne":
		case "block": {
			burst(ctx, w, h, home);
			const word = {
				three: "THREE!",
				dunk: "SLAM DUNK!",
				andOne: "AND ONE!",
				block: "REJECTED!",
			}[screen];
			fitText(
				ctx,
				word,
				w / 2 + h * 0.02,
				h * 0.52,
				h * 0.4,
				w * 0.92,
				"rgba(0,0,0,0.55)",
				{ face: home.face, italic: true },
			);
			fitText(ctx, word, w / 2, h * 0.5, h * 0.4, w * 0.92, "#ffffff", {
				face: home.face,
				italic: true,
			});
			break;
		}
	}
};

// The score, a screen to itself.
const paintScoreboard = (
	ctx: PicPen,
	w: number,
	h: number,
	teams: JumboTeams,
	live: JumboLive,
	home: Colors,
	away: Colors,
) => {
	ctx.fillStyle = "#06070b";
	ctx.fillRect(0, 0, w, h);
	// Each half in its team's color, slanting in toward the middle.
	([0, 1] as const).forEach((i) => {
		const c = i === 0 ? away : home;
		const g = ctx.createLinearGradient(0, 0, 0, h);
		g.addColorStop(0, shade(c.main, 0.1));
		g.addColorStop(1, shade(c.main, -0.5));
		ctx.fillStyle = g;
		ctx.beginPath();
		if (i === 0) {
			ctx.moveTo(0, 0);
			ctx.lineTo(w * 0.42, 0);
			ctx.lineTo(w * 0.36, h);
			ctx.lineTo(0, h);
		} else {
			ctx.moveTo(w, 0);
			ctx.lineTo(w * 0.58, 0);
			ctx.lineTo(w * 0.64, h);
			ctx.lineTo(w, h);
		}
		ctx.fill();
		ctx.fillStyle = c.accent;
		ctx.beginPath();
		if (i === 0) {
			ctx.moveTo(w * 0.42, 0);
			ctx.lineTo(w * 0.44, 0);
			ctx.lineTo(w * 0.38, h);
			ctx.lineTo(w * 0.36, h);
		} else {
			ctx.moveTo(w * 0.58, 0);
			ctx.lineTo(w * 0.56, 0);
			ctx.lineTo(w * 0.62, h);
			ctx.lineTo(w * 0.64, h);
		}
		ctx.fill();
		const team = i === 0 ? teams.away : teams.home;
		const cx = i === 0 ? w * 0.2 : w * 0.8;
		const logo = teams.logos[i];
		if (logo) {
			drawLogo(ctx, logo, cx, h * 0.3, h * 0.4);
		} else {
			fitText(
				ctx,
				(team?.abbrev ?? "").toUpperCase(),
				cx,
				h * 0.3,
				h * 0.24,
				w * 0.3,
				inkOn(c.main),
				{ face: home.face },
			);
		}
		const pts = live.score?.[i];
		fitText(
			ctx,
			pts === undefined ? "" : String(pts),
			cx,
			h * 0.72,
			h * 0.44,
			w * 0.32,
			"#ffffff",
			{ face: home.face },
		);
	});
	// The clock, between.
	paintScoreboardClock(ctx, w, h, live, home.face);
};
// (Its box, in whole pixels: painted again by itself while only the clock
// changes - see gpu/scoreboard.ts boardPaint.)
export const scoreboardClockBox = (w: number, h: number): PicBox => {
	const x0 = Math.round(w * 0.42);
	const y0 = Math.round(h * 0.3);
	return [x0, y0, Math.round(w * 0.58) - x0, Math.round(h * 0.72) - y0];
};
export const paintScoreboardClock = (
	ctx: PicPen,
	w: number,
	h: number,
	live: JumboLive,
	face: BoardFace,
) => {
	const [bx, by, bw, bh] = scoreboardClockBox(w, h);
	cutPaint(ctx, { x: bx, y: by, w: bw, h: bh }, (ctx) => {
		const word = !/\d/.test(live.clock) || /^(END|FINAL|HALF)/.test(live.clock);
		ctx.fillStyle = "#000000";
		ctx.fillRect(bx, by, bw, bh);
		if (live.period && !word) {
			fitText(ctx, live.period, w / 2, h * 0.4, h * 0.12, w * 0.14, "#ffc531", {
				face: digitsFace(face),
			});
			fitText(ctx, live.clock, w / 2, h * 0.58, h * 0.17, w * 0.15, "#ffffff", {
				face: digitsFace(face),
			});
		} else {
			fitText(ctx, live.clock, w / 2, h * 0.51, h * 0.15, w * 0.15, "#ffc531", {
				face: digitsFace(face),
			});
		}
	});
};

// ---- the board, for a game ----------------------------------------------------

export type Jumbotron = {
	shape: JumboShape;
	teams: JumboTeams;
	// The pictures made so far, by what is on them.
	made: Map<string, PicCanvas>;
	// Built in Blender, drawn by the graphics card (see gpu/scoreboard.ts):
	// which (a building's own, see bowlData.ts COLLEGE_BOWLS, where it has
	// one).
	board?: BoardStyle | BuildingBoard;
	// (Its file the building's own, where Team Info has it.)
	own?: OwnBoard;
};

// Canvas counterpart of barn_board.py geometry(). Profile coordinates
// are photo pixels. Only the active video size is a published measurement.
// The provisional lift and bevels follow the Blender board.
export const barnShape = (style: JumboStyle): JumboShape => {
	const width = 13 + 8 / 12;
	const height = 11 + 7 / 12;
	const dx = width / 250;
	const dz = height / 210;
	const z = (row: number) => 25 + (370 - row) * dz;
	const outline = (radius: number, flat: number) =>
		boxFoot(2 * radius * dx, 2 * radius * dx, (radius - flat) * dx);
	const profile = [
		[370, 149, 130], [366, 152, 132], [331, 152, 132],
		[320, 157, 150], [98, 206, 195], [88, 222, 198],
		[56, 222, 198], [38, 229, 208], [0, 229, 208],
	] as const;
	const tiers = profile.slice(1).map(([row, radius, flat], i): Tier => {
		const [start, r, f] = profile[i]!;
		const foot = outline(r, f);
		const upper = outline(radius, flat);
		const feed = [undefined, "barLong", undefined, "mainLong", undefined,
			"name", undefined, "doorWide"][i] as PicKind | undefined;
		return {
			foot, upper, z0: z(start), z1: z(row),
			top: HOUSING_TOP, bottom: HOUSING,
			sides: feed
				? skinsFor(foot, feed, feed === "mainLong" ? "mainEnd" : feed,
						feed === "mainLong" ? "#7a0019" : HOUSING)
				: foot.map(() => ({ color: HOUSING })),
			...(feed === "mainLong" ? { video: { width, height } } : {}),
		};
	});
	const half = 229 * dx;
	return {
		style, tiers, speakers: [], cables: boxFoot(12, 12, 0),
		// Six feet from center on the first 15 ft vault facet (barn.py).
		cableTop: 94 - 32 * (15 / 105) ** 2 * (6 / 15),
		longW: width, endW: width, mainH: height, cornerW: 0,
		barLongW: 264 * dx, barEndW: 264 * dx, barH: 35 * dz,
		x0: CX - half, x1: CX + half, y0: CY - half, y1: CY + half,
		z0: z(370), z1: z(0),
	};
};

export const makeJumbotron = (
	style: JumboStyle,
	teams: JumboTeams,
	board?: BoardStyle | BuildingBoard,
	own?: OwnBoard,
): Jumbotron => ({
	shape: board === "barn" ? barnShape(style) : jumboShape(style),
	teams,
	made: new Map(),
	...(board ? { board } : {}),
	...(board && own ? { own } : {}),
});

// (Kept to so many: the score's pictures go out of date as it changes.)
const MADE_MAX = 40;
const made = (j: Jumbotron, key: string, paint: () => PicCanvas): PicCanvas => {
	let c = j.made.get(key);
	if (!c) {
		if (j.made.size >= MADE_MAX) {
			for (const k of j.made.keys()) {
				// (The ones that never change are kept.)
				if (k.startsWith("s|")) {
					j.made.delete(k);
					if (j.made.size < MADE_MAX * 0.75) {
						break;
					}
				}
			}
		}
		c = paint();
		j.made.set(key, c);
	}
	return c;
};

const liveKey = (live: JumboLive | undefined) =>
	live ? `${live.score?.join("-") ?? ""}|${live.clock}|${live.period}` : "";

// A slice (u0 to u1, across) of a picture, cut out once.
const slices = new WeakMap<PicCanvas, Map<string, PicCanvas>>();
export const jumboSlice = (img: PicCanvas, u0: number, u1: number): PicCanvas => {
	if (u0 <= 0 && u1 >= 1) {
		return img;
	}
	let m = slices.get(img);
	if (!m) {
		m = new Map();
		slices.set(img, m);
	}
	const key = `${u0.toFixed(4)}|${u1.toFixed(4)}`;
	let c = m.get(key);
	if (!c) {
		// The bowl may already have uploaded the ribbon and released its
		// pixels. Borrow them only when cutting a previously unseen strip.
		withPixels(img, () => {
			if (!drawable(img)) {
				return;
			}
			// (Round the end of the picture and on from its start, if it runs
			// past it.)
			const x0 = u0 * img.width;
			const w = Math.max(1, (u1 - u0) * img.width);
			c = canvasOf(w, img.height);
			const g = pen2d(c)!;
			const from = ((x0 % img.width) + img.width) % img.width;
			const first = Math.min(w, img.width - from);
			g.drawImage(img, from, 0, first, img.height, 0, 0, first, img.height);
			if (first < w) {
				g.drawImage(
					img,
					0,
					0,
					w - first,
					img.height,
					first,
					0,
					w - first,
					img.height,
				);
			}
			m!.set(key, c);
		});
	}
	return c ?? img;
};

const picture = (
	j: Jumbotron,
	kind: PicKind,
	screen: BoardScreen,
	alt: boolean,
	live: JumboLive | undefined,
	ribbon: PicCanvas,
): PicCanvas => {
	const s = j.shape;
	// (The building's colors: a neutral floor's its own.)
	const home = colorsOf(j.teams.host ?? j.teams.home, "#8c1d40");
	switch (kind) {
		case "name":
		case "doorWide": {
			const face = boardPicture(j, kind, screen, alt, live);
			return made(j, face.key, () => {
				const c = canvasOf(512, kind === "name" ? 42 : 47);
				face.paint(pen2d(c)!, c.width, c.height);
				return c;
			});
		}
		case "ribbon":
			return ribbon;
		case "mainLong":
		case "mainEnd": {
			const w = (kind === "mainLong" ? s.longW : s.endW) * MAIN_PX;
			const scored = screen === "name" && !alt && !!live?.score;
			const key = `${scored ? "l" : "s"}|${kind}|${screen}|${alt}|${scored ? liveKey(live) : ""}`;
			return made(j, key, () =>
				paintMain(w, s.mainH * MAIN_PX, screen, alt, j.teams, live),
			);
		}
		case "barLong":
		case "barEnd": {
			const w = (kind === "barLong" ? s.barLongW : s.barEndW) * BAR_PX;
			return made(j, `l|${kind}|${liveKey(live)}`, () => {
				const c = canvasOf(w, s.barH * BAR_PX);
				paintScoreBar(pen2d(c)!, c.width, c.height, j.teams, live);
				return c;
			});
		}
		case "cornerBar":
			return made(j, "k|cornerBar", () =>
				paintCornerBar(Math.max(s.cornerW, 3) * BAR_PX, s.barH * BAR_PX, home),
			);
		case "cornerMain":
			return made(j, "k|cornerMain", () =>
				paintCornerMain(
					s.cornerW * MAIN_PX,
					s.mainH * MAIN_PX,
					home,
					j.teams.host ?? j.teams.home,
					j.teams.host ? undefined : j.teams.logos[1],
				),
			);
	}
};

// A quarter of a ball of screens (two of its gores side by side, their feet at
// the picture's), burning: in the team's deepest color, yellow hot toward the
// foot, tongues of it licking up each gore, the seams between them dark.
const deepest = (colors: readonly string[] | undefined) =>
	[...(colors ?? [])]
		.filter((c) => {
			const rgb = rgbOf(c);
			return Math.max(...rgb) - Math.min(...rgb) > 60;
		})
		.sort((a, b) => luminance(a) - luminance(b))[0] ?? "#c8102e";
const HOT = "255, 176, 20";
const HOTTEST = "255, 226, 92";
const paintFireOn = (ctx: PicPen, w: number, h: number, color: string) => {
	ctx.fillStyle = color;
	ctx.fillRect(0, 0, w, h);
	const heat = ctx.createLinearGradient(0, h, 0, 0);
	heat.addColorStop(0, `rgba(${HOT}, 0.3)`);
	heat.addColorStop(0.55, `rgba(${HOT}, 0.08)`);
	heat.addColorStop(1, "rgba(0, 0, 0, 0.4)");
	ctx.fillStyle = heat;
	ctx.fillRect(0, 0, w, h);
	const g = w / 2;
	for (let i = 0; i < 2; i++) {
		const x0 = i * g;
		cutPaint(ctx, { x: x0, y: 0, w: g, h }, (ctx) => {
			for (const [hot, tall, wide] of [
				[HOT, 0.92, 0.135],
				[HOTTEST, 0.72, 0.07],
			] as const) {
				ctx.fillStyle = `rgba(${hot}, 0.9)`;
				for (let k = 0; k < 3; k++) {
					// (Each its own height, bent over the one way and back.)
					const x = x0 + g * (0.2 + 0.3 * k);
					const up = tall * (0.7 + 0.3 * Math.sin(2.9 * k + 2.3 * i + 1));
					const bend = g * 0.2 * (k % 2 === i ? 1 : -1);
					const half = g * wide;
					const y = (part: number) => h * (1 - up * part);
					ctx.beginPath();
					ctx.moveTo(x - half, h);
					ctx.bezierCurveTo(
						x - half + bend,
						y(0.35),
						x - half - bend,
						y(0.65),
						x + bend * 0.6,
						y(1),
					);
					ctx.bezierCurveTo(
						x + half - bend * 0.4,
						y(0.65),
						x + half + bend,
						y(0.35),
						x + half,
						h,
					);
					ctx.fill();
				}
			}
		});
	}
	ctx.fillStyle = "#050506";
	const seam = Math.max(1.5, w * 0.035);
	for (const x of [0, g, w]) {
		ctx.fillRect(x - seam / 2, 0, seam, h);
	}
};

// What a building's own signs say: its name, if Team Info has it, else its
// town's.
export const arenaSign = (at: ArenaTeam | undefined): string =>
	(at?.arena ?? `${at?.region ?? ""} Arena`).trim().toUpperCase();

// THE PICTURES ON THE BOARD BUILT IN BLENDER (see gpu/scoreboard.ts): what
// each of its atlas's regions shows now (by name: tools/court3d-arena/
// scoreboard.py) - a key (the same as last time, nothing to paint again)
// and how to paint it, at the region's size. Over a break the big screens
// take turns between the score and the home team's logo (`alt`).
export type BoardPic = {
	key: string;
	paint: (ctx: PicPen, w: number, h: number) => void;
	// Where it shows the clock: the rest of it (`still`) the same as when it
	// was last painted, only its box painted again - as the clock runs, ten
	// times a second under a minute.
	clock?: {
		still: string;
		box: (w: number, h: number) => PicBox;
		paint: (ctx: PicPen, w: number, h: number) => void;
	};
};
// The two teams' names on a board of digits, the home one's first.
const teamsSay = (teams: JumboTeams) =>
	([teams.home, teams.away] as const).map((x, i) =>
		(x?.region ?? (i === 0 ? "HOME" : "GUEST")).toUpperCase(),
	) as [string, string];
export const boardAlt = (t: number) => Math.floor(t / 8000) % 8 >= 4;
export const gardenScreens = (j: Jumbotron) =>
	j.board === "drum" &&
	!j.own && !j.teams.host && !j.teams.sign &&
	j.teams.home?.sid !== undefined && (j.teams.home.abbrev === "QNS" || j.teams.home.abbrev === "SJU") &&
	j.teams.home.arena === "Madison Square Garden";

export const boardPicture = (
	j: Jumbotron,
	name: string,
	screen: BoardScreen,
	alt: boolean,
	live: JumboLive | undefined,
	// What the ribbon boards show, if not the same.
	round: BoardScreen = screen,
): BoardPic => {
	const home = colorsOf(j.teams.host ?? j.teams.home, "#8c1d40");
	const logo = j.teams.host ? undefined : j.teams.logos[1];
	const old = oldBoardPicture(name, j.teams, logo, alt, live);
	if (old) {
		return old;
	}
	if (j.board === "mackey" && name === "mackeyVideo" && live?.men?.every(side => side.length === 5)) {
		const sides = live.men;
		const labels = [j.teams.away?.abbrev, j.teams.home?.abbrev];
		const rows = sides.map(side => side.map(({ no, pf, pts }) => [no, String(pf), String(pts)]));
		return {
			key: `mackey-five|${JSON.stringify([labels, rows])}`,
			paint: (ctx, w, h) => {
				ctx.fillStyle = "#080808";
				ctx.fillRect(0, 0, w, h);
				for (const [i, five] of rows.entries()) {
					const x = w * (0.25 + i * 0.5);
					fitText(ctx, labels[i] ?? "", x, h * 0.09, h * 0.13, w * 0.44, "#cfb991", { face: home.face });
					for (const [r, row] of [["#", "PF", "PTS"], ...five].entries()) {
						for (const [c, value] of row.entries()) {
							fitText(ctx, value, x + (c - 1) * w * 0.15, h * (0.23 + r * 0.139),
								h * 0.11, w * 0.135, r === 0 ? "#cfb991" : "#fff", { face: home.face });
						}
					}
				}
			},
		};
	}
	if (j.board === "mackey" && name === "belly") {
		// The v4 mesh supplies the rim and recess. Scale the ball to
		// about 64% of the 23.6 ft base within its 21.9 ft opening.
		return {
			key: "mackey-basketball",
			paint(ctx, w, h) {
				ctx.save();
				ctx.translate(w / 2, h / 2);
				ctx.scale(w / 2, h / 2);
				ctx.fillStyle = "#101010";
				ctx.fillRect(-1, -1, 2, 2);
				ctx.scale(1.08, 1.08);
				ctx.beginPath();
				ctx.arc(0, 0, 0.64, 0, Math.PI * 2);
				ctx.fillStyle = "#aaa9a2";
				ctx.fill();
				ctx.strokeStyle = "#cfb991";
				ctx.lineWidth = 0.025;
				ctx.stroke();
				ctx.clip();
				ctx.beginPath();
				for (const side of [-1, 1]) {
					ctx.moveTo(side * 0.65, -0.52);
					ctx.bezierCurveTo(side * 0.06, -0.42, side * 0.06, 0.42, side * 0.65, 0.52);
				}
				ctx.moveTo(-0.64, 0);
				ctx.lineTo(0.64, 0);
				ctx.moveTo(0, -0.64);
				ctx.lineTo(0, 0.64);
				ctx.strokeStyle = "#cfb991";
				ctx.lineWidth = 0.044;
				ctx.stroke();
				ctx.lineWidth = 0.021;
				ctx.strokeStyle = "#171717";
				ctx.stroke();
				ctx.restore();
			},
		};
	}
	if (j.board === "mackey" && name === "lower" && j.teams.home?.abbrev === "PUR") {
		return {
			key: "mackey-lower-name",
			paint(ctx, w, h) {
				ctx.fillStyle = "#111";
				ctx.fillRect(0, 0, w, h);
				fitText(ctx, "BOILERMAKERS", w / 2, h / 2, h * 0.74, w * 0.64, "#fff", { face: home.face });
			},
		};
	}
	switch (name) {
		case "mackeyVideo":
		case "mainLong":
		case "mainEnd":
		case "inner":
		case "innerEnd":
		case "wrap": {
			const scored = screen === "name" && !alt && !!live?.score;
			return {
				key: `main|${screen}|${alt}|${scored ? liveKey(live) : ""}`,
				paint: (ctx, w, h) =>
					paintMainOn(ctx, w, h, screen, alt, j.teams, live),
				...(scored && live
					? {
							clock: {
								still: `main|${screen}|${alt}|${live.score?.join("-") ?? ""}`,
								box: scoreboardClockBox,
								paint: (ctx, w, h) =>
									paintScoreboardClock(ctx, w, h, live, home.face),
							},
						}
					: {}),
			};
		}
		case "barLong":
		case "barEnd":
		case "barRound":
			return {
				key: `bar|${liveKey(live)}`,
				paint: (ctx, w, h) => paintScoreBar(ctx, w, h, j.teams, live),
				...(live
					? {
							clock: {
								still: `bar|${live.score?.join("-") ?? ""}`,
								box: scoreBarClockBox,
								paint: (ctx, w, h) =>
									paintScoreBarClock(ctx, w, h, live, home.face),
							},
						}
					: {}),
			};
		case "digits":
		case "digitsLong":
		case "digitsShort": {
			// (A small gym's scoreboard, its digits bulbs: Levien's; Hammel
			// Court's two.)
			const at = j.teams.host ?? j.teams.home;
			const short = name === "digitsShort";
			const says = {
				name: [at?.region, j.teams.host || short ? "" : at?.name]
					.filter(Boolean)
					.join(" ")
					.toUpperCase(),
				teams: teamsSay(j.teams),
				main: home.main,
				trim: home.trim,
				face: home.face,
			};
			const bulbs = name === "digits" ? undefined : name;
			return {
				key: `${name}|${liveKey(live)}|${!!bulbs && !!logo}`,
				paint: (ctx, w, h) =>
					bulbs
						? paintBulbBoard(ctx, w, h, bulbs, says, logo, live)
						: paintDigitBoard(ctx, w, h, says, live),
				...(live
					? {
							clock: {
								still: `${name}|${live.score?.join("-") ?? ""}|${live.period}|${!!bulbs && !!logo}`,
								box: bulbs ? bulbBoardClockBox(bulbs) : digitBoardClockBox,
								paint: (ctx, w, h) =>
									bulbs
										? paintBulbBoardClock(ctx, w, h, bulbs, live)
										: paintDigitBoardClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "scoreCase": {
			// (The case of digits under a big college building's screens.)
			const says = { teams: teamsSay(j.teams), main: home.main };
			return {
				key: `scoreCase|${liveKey(live)}`,
				paint: (ctx, w, h) => paintScoreCase(ctx, w, h, says, live),
				...(live
					? {
							clock: {
								still: `scoreCase|${live.score?.join("-") ?? ""}|${live.period}`,
								box: caseClockBox,
								paint: (ctx, w, h) => paintCaseClock(ctx, w, h, live),
							},
						}
					: {}),
			};
		}
		case "scoreCorner":
			// (Its corners: the home team's logo on the same paint.)
			return {
				key: `scoreCorner|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = shade(home.main, -0.3);
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h / 2, Math.min(w, h) * 0.86);
					}
				},
			};
		case "wayScreen":
			// (The little ones over the ways in: the home team's logo, a dark
			// edge round it.)
			return {
				key: `wayScreen|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#0b0c0e";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = home.main;
					ctx.fillRect(2, 2, w - 4, h - 4);
					if (logo) {
						// (Half as big again as the screen is tall, as Kansas has it;
						// a long one whole.)
						const wide = logo.width / logo.height;
						const tall = wide > 1.5 ? 0.92 : 1.5;
						cutPaint(ctx, { x: 2, y: 2, w: w - 4, h: h - 4 }, (ctx) =>
							drawLogo(ctx, logo, w / 2, h / 2, h * tall * Math.max(1, wide)),
						);
					}
				},
			};
		case "title": {
			// Letters standing on top: the home team's (the building's, on a
			// neutral floor), in its second color where that is one.
			const at = j.teams.host ?? j.teams.home;
			const says = j.teams.host
				? arenaSign(at)
				: `${at?.region ?? ""} BASKETBALL`.trim().toUpperCase();
			const [r, g, b] = rgbOf(home.trim);
			const ink =
				Math.max(r, g, b) - Math.min(r, g, b) > 60 &&
				luminance(home.trim) >= 0.16
					? home.trim
					: home.vivid;
			return {
				key: `title|${says}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#000";
					ctx.fillRect(0, 0, w, h);
					fitText(ctx, says, w / 2, h / 2, h * 1.25, w * 0.98, ink, {
						face: "slab",
					});
				},
			};
		}
		case "cornerBar":
			return {
				key: "cornerBar",
				paint: (ctx, w, h) => paintCornerBarOn(ctx, w, h, home),
			};
		case "cornerMain":
			return {
				key: `cornerMain|${!!logo}`,
				paint: (ctx, w, h) =>
					paintCornerMainOn(
						ctx,
						w,
						h,
						home,
						j.teams.host ?? j.teams.home,
						logo,
					),
			};
		case "teamHome":
		case "teamAway": {
			const i = name === "teamHome" ? 1 : 0;
			const pts = live?.score?.[i];
			return {
				key: `${name}|${pts ?? ""}|${!!j.teams.logos[i]}`,
				paint: (ctx, w, h) =>
					paintTeamPanel(ctx, w, h, i, j.teams, pts, home.face),
			};
		}
		case "wallHome":
		case "wallAway": {
			const i = name === "wallHome" ? 1 : 0;
			return {
				key: `${name}|${!!j.teams.logos[i]}`,
				paint: (ctx, w, h) => paintTeamWall(ctx, w, h, i, j.teams, home.face),
			};
		}
		case "scoreTower":
			return {
				key: `scoreTower|${liveKey(live)}|${j.teams.logos.map((x) => !!x).join()}`,
				paint: (ctx, w, h) => paintScoreTower(ctx, w, h, j.teams, live),
				...(live
					? {
							clock: {
								still: `scoreTower|${live.score?.join("-") ?? ""}|${j.teams.logos.map((x) => !!x).join()}`,
								box: scoreTowerClockBox,
								paint: (ctx, w, h) =>
									paintScoreTowerClock(ctx, w, h, live, home.face),
							},
						}
					: {}),
			};
		case "scorePanel":
			return {
				key: `scorePanel|${liveKey(live)}|${j.teams.logos.map((x) => !!x).join()}`,
				paint: (ctx, w, h) => paintScorePanel(ctx, w, h, j.teams, live),
				...(live
					? {
							clock: {
								still: `scorePanel|${live.score?.join("-") ?? ""}|${j.teams.logos.map((x) => !!x).join()}`,
								box: scorePanelClockBox,
								paint: (ctx, w, h) =>
									paintScorePanelClock(ctx, w, h, live, home.face),
							},
						}
					: {}),
			};
		case "teamSign": {
			// White letters standing over the screens: the home team's name (the
			// building's, on a neutral floor).
			const at = j.teams.host ?? j.teams.home;
			const says = j.teams.host
				? arenaSign(at)
				: `${at?.region ?? ""} ${at?.name ?? ""}`.trim().toUpperCase();
			return {
				key: `teamSign|${says}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#000";
					ctx.fillRect(0, 0, w, h);
					fitText(ctx, says, w / 2, h / 2, h * 1.32, w * 0.98, "#f4f6f8", {
						face: home.face,
					});
				},
			};
		}
		case "field":
			// (A screen's ground, round the pictures laid out on it.)
			return {
				key: "field",
				paint: (ctx, w, h) => {
					ctx.fillStyle = shade(home.main, -0.12);
					ctx.fillRect(0, 0, w, h);
				},
			};
		case "edge":
			// (A strip of trim up a screen's side: Pauley Pavilion's.)
			return {
				key: "edge",
				paint: (ctx, w, h) => {
					ctx.fillStyle = shade(home.accent, -0.12);
					ctx.fillRect(0, 0, w, h);
				},
			};
		case "wing":
			// The panel between two screens, narrower down (what is seen of it at
			// its foot is the middle): the home team's color between pale louvers,
			// its logo out across both.
			return {
				key: `wing|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#08090b";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = "#a9adb2";
					for (let y = 0.17; y < 0.74; y += 0.047) {
						ctx.fillRect(0, h * y, w, h * 0.014);
					}
					const band = (top: number, foot: number) => {
						ctx.beginPath();
						ctx.moveTo(w * (0.5 - top), 0);
						ctx.lineTo(w * (0.5 + top), 0);
						ctx.lineTo(w * (0.5 + foot), h);
						ctx.lineTo(w * (0.5 - foot), h);
						ctx.fill();
					};
					ctx.fillStyle = "#08090b";
					band(0.3, 0.17);
					const g = ctx.createLinearGradient(0, 0, 0, h);
					g.addColorStop(0, shade(home.main, -0.35));
					g.addColorStop(0.55, shade(home.main, -0.55));
					g.addColorStop(1, shade(home.main, -0.68));
					ctx.fillStyle = g;
					band(0.26, 0.13);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h * 0.38, w * 0.82);
					}
				},
			};
		case "drum": {
			// The name round the drum under it: the home team's town and its own,
			// each in a color of theirs, on black.
			const at = j.teams.host ?? j.teams.home;
			const words = [at?.region, j.teams.host ? "" : at?.name].filter(
				(x): x is string => !!x,
			);
			return {
				key: `drum|${words.join(" ")}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#08090b";
					ctx.fillRect(0, 0, w, h);
					const chars = words.join(" ").length;
					let x = w * 0.02;
					for (const [i, word] of words.entries()) {
						const room = (w * 0.96 * word.length) / Math.max(1, chars);
						fitText(
							ctx,
							word.toUpperCase(),
							x + room / 2,
							h / 2,
							h * 1.05,
							room * 0.94,
							i === 0 ? home.accent : home.vivid,
							{ face: home.face },
						);
						x += room + (w * 0.96) / Math.max(1, chars);
					}
				},
			};
		}
		case "nick": {
			// The sign over a short side: the home team's name in lit letters (the
			// building's, on a neutral floor).
			const at = j.teams.host ?? j.teams.home;
			const says = (
				j.teams.host ? arenaSign(at) : (at?.name ?? at?.region ?? "")
			).toUpperCase();
			return {
				key: `nick|${says}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#000";
					ctx.fillRect(0, 0, w, h);
					fitText(ctx, says, w / 2, h / 2, h * 1.3, w * 0.96, "#f4f6f8", {
						face: home.face,
					});
				},
			};
		}
		case "prow":
			// A black corner between two screens, narrower down (what is seen of it
			// at its foot is the middle): a block of the home team's color beside
			// the signs, its logo under that.
			return {
				key: `prow|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#08090b";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = shade(home.main, -0.35);
					ctx.fillRect(0, 0, w, h * 0.15);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h * 0.265, w * 0.62);
					}
				},
			};
		case "post":
			// The painted post between two screens, narrower down (what is seen of
			// it at its foot is the middle): the home team's color in ribs, its
			// logo near the top (the Crisler Center's).
			return {
				key: `post|${!!logo}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = shade(home.main, -0.5);
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = shade(home.main, -0.72);
					for (const x of [0.3, 0.5, 0.7]) {
						ctx.fillRect(w * (x - 0.03), 0, w * 0.06, h);
					}
					if (logo) {
						drawLogo(ctx, logo, w / 2, h * 0.22, w * 0.68);
					}
				},
			};
		case "wheel": {
			// The round sheet under it, printed: the home team's town in letters
			// round a disc, twice, a star between.
			const at = j.teams.host ?? j.teams.home;
			const says = (at?.region ?? "").toUpperCase();
			const short =
				says.length > 0 && says.length <= 9
					? says
					: (at?.abbrev ?? "").toUpperCase();
			return {
				key: `wheel|${short}`,
				paint: (ctx, w, h) => {
					const r = Math.min(w, h) / 2;
					const ink = shade(home.accent, -0.3);
					ctx.fillStyle = shade(home.main, -0.35);
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = ink;
					ctx.beginPath();
					ctx.arc(w / 2, h / 2, r * 0.34, 0, 2 * Math.PI);
					ctx.fill();
					const signs = [...short, "\u2605"];
					const step = Math.PI / signs.length;
					for (const [i, c] of [...signs, ...signs].entries()) {
						ctx.save();
						ctx.translate(w / 2, h / 2);
						ctx.rotate((i - (signs.length - 2) / 2) * step);
						fitText(
							ctx,
							c,
							0,
							-r * 0.68,
							r * (c === "\u2605" ? 0.4 : 0.55),
							r * 0.62 * step,
							ink,
							{ face: home.face },
						);
						ctx.restore();
					}
				},
			};
		}
		case "kohlName":
			return {
				key: "kohlName",
				paint(ctx, w, h) {
					ctx.fillStyle = "#101010";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = "#ed1826";
					ctx.textAlign = "center";
					ctx.font = `900 ${h * 0.86}px sans-serif`;
					ctx.fillText("KOHL CENTER", w / 2, h * 0.81, w * 0.86);
				},
			};
		case "mackeyName": {
			const { region, name } = j.teams.home ?? {};
			return {
				key: `mackeyName|${region}|${name}`,
				paint(ctx, w, h) {
					ctx.fillStyle = "#101010";
					ctx.fillRect(0, 0, w, h);
					ctx.fillStyle = "#cfb991";
					ctx.textAlign = "center";
					ctx.font = `900 ${h * 0.72}px sans-serif`;
					ctx.fillText((region ?? "").toUpperCase(), w / 2, h * 0.61, w * 0.92);
					ctx.font = `bold ${h * 0.24}px sans-serif`;
					ctx.fillText((name ?? "").toUpperCase(), w / 2, h * 0.92, w * 0.84);
				},
			};
		}
		case "name":
		case "nameEnd":
		case "plate":
		case "under": {
			// The sign over it: the building's name, in white on its black head.
			// (Or on the plate at its foot, or the pale lit panel underneath.)
			const pale = name === "under";
			const sign = arenaSign(j.teams.host ?? j.teams.home);
			const end = name === "nameEnd" ? j.teams.signEnd : undefined;
			const own = end ?? j.teams.sign;
			return {
				key: `sign|${sign}|${!!own}|${!!end}|${pale}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = pale ? "#8d8268" : "#000";
					ctx.fillRect(0, 0, w, h);
					if (own) {
						const k = Math.min((w * 0.95) / own.width, (h * 0.94) / own.height);
						const [sw, sh] = [own.width * k, own.height * k];
						// (On a ground of its own, that all over: its corner's.)
						ctx.drawImage(own, 0, 0, 1, 1, 0, 0, w, h);
						ctx.imageSmoothingQuality = "high";
						ctx.drawImage(own, (w - sw) / 2, (h - sh) / 2, sw, sh);
						return;
					}
					fitText(
						ctx,
						sign,
						w / 2,
						h / 2,
						h * (pale ? 0.3 : 1.3),
						w * 0.96,
						"#f4f6f8",
						{
							face: home.face,
						},
					);
				},
			};
		}
		case "band": {
			// Letters on a building's own wall (the wall showing between them):
			// what School Info says they are, else its town.
			const at = j.teams.host ?? j.teams.home;
			const says = (at?.own?.band ?? at?.region ?? "").toUpperCase();
			return {
				key: `band|${says}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#000";
					ctx.fillRect(0, 0, w, h);
					// (Cut in metal, set wide along the wall.)
					const face = '900 100px Georgia, "Times New Roman", serif';
					ctx.font = face;
					const chars = [...says];
					const ats = chars.map(
						(_, i) => ctx.measureText(chars.slice(0, i).join("")).width / 100,
					);
					const wide = ctx.measureText(says).width / 100;
					const size = Math.min(h * 1.25, (w * 0.98) / Math.max(wide, 0.1));
					const gap =
						chars.length > 1
							? Math.min(
									size * 0.5,
									(w * 0.98 - wide * size) / (chars.length - 1),
								)
							: 0;
					ctx.font = face.replace("100px", `${size}px`);
					ctx.fillStyle = "#c4c3bd";
					ctx.strokeStyle = "#c4c3bd";
					ctx.lineWidth = size * 0.03;
					ctx.textAlign = "left";
					ctx.textBaseline = "alphabetic";
					const x0 = (w - wide * size - gap * (chars.length - 1)) / 2;
					for (const [i, c] of chars.entries()) {
						const x = x0 + ats[i]! * size + gap * i;
						ctx.fillText(c, x, h * 0.93);
						ctx.strokeText(c, x, h * 0.93);
					}
				},
			};
		}
		case "lamp":
			// (One of the floodlights along its foot: Houston's.)
			return {
				key: "lamp",
				paint: (ctx, w, h) => {
					const g = ctx.createRadialGradient(w / 2, h / 2, 0, w / 2, h / 2, w);
					g.addColorStop(0.3, "#ffffff");
					g.addColorStop(1, "#aebccb");
					ctx.fillStyle = g;
					ctx.fillRect(0, 0, w, h);
				},
			};
		case "tarp": {
			// The cloth under its ceiling (Houston's): the home team's name.
			const at = j.teams.host ?? j.teams.home;
			const called = (
				j.teams.host ? arenaSign(at) : `${at?.region ?? ""} ${at?.name ?? ""}`
			)
				.trim()
				.toUpperCase();
			return {
				key: `tarp|${called}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#3f3b36";
					ctx.fillRect(0, 0, w, h);
					const ink = luminance(home.main) < 0.16 ? home.accent : home.vivid;
					fitText(ctx, called, w / 2, h / 2, h * 0.5, w * 0.94, ink, {
						face: home.face,
					});
				},
			};
		}
		case "crest":
		case "crestWide":
		case "crestTall": {
			// The home team's logo alone, on black (Atlanta's).
			const at = j.teams.host ?? j.teams.home;
			return {
				key: `crest|${!!logo}|${at?.abbrev ?? ""}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#08090b";
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						const draw = luminance(home.main) < 0.25 ? drawLogoLit : drawLogo;
						draw(ctx, logo, w / 2, h / 2, Math.min(w, h) * 0.82);
					} else {
						const ink = luminance(home.main) < 0.16 ? home.accent : home.vivid;
						fitText(
							ctx,
							(at?.abbrev ?? "").toUpperCase(),
							w / 2,
							h / 2,
							h * 0.6,
							w * 0.8,
							ink,
							{ face: home.face },
						);
					}
				},
			};
		}
		case "badge":
		case "badgeRound":
		case "rim": {
			// The home team's logo in an oval of its color, on black in a line of the
			// same (the corners of Carver-Hawkeye Arena's); in a round one, the mark
			// under it; that one's edge.
			const ink = luminance(home.main) < 0.16 ? home.accent : home.vivid;
			return {
				key: `${name}|${!!logo}|${ink}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = name === "rim" ? ink : "#08090b";
					ctx.fillRect(0, 0, w, h);
					if (name === "rim") {
						return;
					}
					const long = name === "badge";
					const [rx, ry] = long ? [w * 0.46, h * 0.2] : [w / 2, h / 2];
					ctx.lineWidth = w * 0.045;
					ctx.strokeStyle = ink;
					if (long) {
						ctx.strokeRect(w * 0.14, h * 0.05, w * 0.72, h * 0.9);
					}
					ctx.beginPath();
					ctx.ellipse(w / 2, h / 2, rx, ry, 0, 0, Math.PI * 2);
					ctx.fill();
					ctx.beginPath();
					const edge = long ? w * 0.03 : w * 0.055;
					ctx.ellipse(w / 2, h / 2, rx - edge, ry - edge, 0, 0, Math.PI * 2);
					ctx.stroke();
					if (logo) {
						drawLogoPainted(
							ctx,
							logo,
							w / 2,
							h / 2,
							Math.min(rx, ry) * 1.62,
							ink,
						);
					}
				},
			};
		}
		case "glow":
			// One flat light, in the brighter of the home team's colors (the O under
			// Matthew Knight Arena's).
			return {
				key: `glow|${home.accent}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = home.accent;
					ctx.fillRect(0, 0, w, h);
				},
			};
		case "neon": {
			// A line of light in the home team's own color, as deep as a lamp's
			// can be (round the foot of Hinkle Fieldhouse's: Butler's navy lit is
			// a clear blue); the brighter one's where that is all but gray.
			const rgb = rgbOf(home.main);
			const least = Math.min(...rgb) * 0.7;
			const most = Math.max(...rgb) - least;
			const gray = Math.max(...rgb) - Math.min(...rgb) < 24;
			const light = gray
				? home.accent
				: `rgb(${rgb.map((c) => Math.round(((c - least) / most) * 255)).join(",")})`;
			return {
				key: `neon|${light}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = light;
					ctx.fillRect(0, 0, w, h);
				},
			};
		}
		case "sheen": {
			// Bare metal in a light of the home team's color, washed from below and
			// from above (the O's of Matthew Knight Arena's): its faces dim on the
			// left, its edges bright on the right.
			const light = luminance(home.main) < 0.02 ? home.accent : home.main;
			const metal = [167, 166, 159];
			const plain = `rgb(${rgbOf(light)
				.map((c, i) => Math.round(c * 0.5 + metal[i]! * 0.5))
				.join(",")})`;
			return {
				key: `sheen|${light}`,
				paint: (ctx, w, h) => {
					for (const [x, dim] of [
						[0, -0.55],
						[w / 2, 0],
					] as const) {
						const g = ctx.createLinearGradient(0, 0, 0, h);
						g.addColorStop(0, shade(light, dim + 0.1));
						g.addColorStop(0.45, shade(plain, dim));
						g.addColorStop(1, shade(light, dim + 0.2));
						ctx.fillStyle = g;
						ctx.fillRect(x, 0, w / 2 + 1, h);
					}
				},
			};
		}
		case "drop":
			// What hangs down in the middle of a ring's side (United Supermarkets
			// Arena's), narrower at its foot: the home team's logo on its color.
			return {
				key: `drop|${!!logo}|${home.main}`,
				paint: (ctx, w, h) => {
					const g = ctx.createLinearGradient(0, 0, 0, h);
					g.addColorStop(0, shade(home.main, -0.1));
					g.addColorStop(1, shade(home.main, -0.55));
					ctx.fillStyle = g;
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h / 2, h * 0.9);
					}
				},
			};
		case "sheet":
			// The home team's logo printed on a pale sheet, in the room's light
			// (the Robins Center's).
			return {
				key: `sheet|${!!logo}|${home.main}`,
				paint: (ctx, w, h) => {
					ctx.fillStyle = "#77777a";
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						ctx.globalAlpha = 0.85;
						drawLogo(ctx, logo, w / 2, h / 2, Math.min(w, h) * 0.72);
						ctx.globalAlpha = 1;
					}
				},
			};
		case "ball":
			// (A quarter of the ball in the middle of it.)
			return {
				key: "ball",
				paint: (ctx, w, h) =>
					paintFireOn(
						ctx,
						w,
						h,
						deepest((j.teams.host ?? j.teams.home)?.colors),
					),
			};
		case "topSide":
			return {
				key: `top|${!!logo}`,
				paint: (ctx, w, h) =>
					paintMainOn(ctx, w, h, "name", true, j.teams, undefined),
			};
		case "door":
		case "doorWide":
		case "mackeyRibbon":
		case "lower":
		case "top":
			// The long faces sample the main feed directly in boardDraw.
			if (name === "lower" && gardenScreens(j)) {
				return {
					key: "garden-lower-name",
					paint: (ctx, w, h) => {
						ctx.fillStyle = "#111d3c";
						ctx.fillRect(0, 0, w, h);
						fitText(ctx, "MADISON SQUARE GARDEN", w / 2, h * 0.42,
							h * 0.55, w * 0.80, "#fff", { face: home.face });
						fitText(ctx, "THE WORLD'S MOST FAMOUS ARENA", w / 2, h * 0.81,
							h * 0.12, w * 0.57, "#fff", { face: home.face });
					},
				};
			}
			// What the ribbon boards show, laid out to the ring's own length.
			return {
				key: `lower|${round}|${!!logo}`,
				paint: (ctx, w, h) =>
					paintStrip(ctx, w, h, round, {
						home: j.teams.host ?? j.teams.home,
						logo,
						ads: j.teams.ads,
					}),
			};
		// Signs along the building's own front, two rows of four of them here.
		case "frontSigns":
			return {
				key: "frontSigns",
				paint: (ctx, w, h) => {
					const { ads = [] } = j.teams;
					ctx.fillStyle = "#191a1d";
					ctx.fillRect(0, 0, w, h);
					for (let i = 0; i < 8 && ads.length > 0; i++) {
						const ad = ads[i % ads.length]!;
						const x = ((i % 4) * w) / 4;
						const y = (Math.floor(i / 4) * h) / 2;
						const long = w / 4;
						const tall = h / 2;
						// Its color all along, its name once, in the middle.
						const g = ctx.createLinearGradient(0, y, 0, y + tall);
						g.addColorStop(0, ad.bg2);
						g.addColorStop(0.7, ad.bg);
						ctx.fillStyle = g;
						ctx.fillRect(x, y, long, tall);
						const mid = Math.min(long, tall * 4.8);
						paintAd(ctx, x + (long - mid) / 2, y, mid, tall, ad);
					}
				},
			};
		default:
			// Underneath: the home team's logo on its colors.
			return {
				key: `belly|${!!logo}`,
				paint: (ctx, w, h) => {
					const g = ctx.createRadialGradient(
						w / 2,
						h / 2,
						0,
						w / 2,
						h / 2,
						Math.max(w, h) * 0.7,
					);
					g.addColorStop(0, shade(home.main, 0.05));
					g.addColorStop(1, shade(home.main, -0.6));
					ctx.fillStyle = g;
					ctx.fillRect(0, 0, w, h);
					if (logo) {
						drawLogo(ctx, logo, w / 2, h / 2, Math.min(w, h) * 0.8);
					} else {
						fitText(
							ctx,
							(j.teams.home?.abbrev ?? "").toUpperCase(),
							w / 2,
							h / 2,
							h * 0.5,
							w * 0.8,
							home.accent,
							{ face: home.face },
						);
					}
				},
			};
	}
};

// ---- drawing it ---------------------------------------------------------------

// The light on the housing (from up over the camera's shoulder).
const LIGHT = (() => {
	const l = [-0.35, 0.55, 0.76];
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return { x: l[0]! / n, y: l[1]! / n, z: l[2]! / n };
})();
const lit = (color: string, nx: number, ny: number, nz: number) =>
	shade(color, (nx * LIGHT.x + ny * LIGHT.y + nz * LIGHT.z - 0.35) * 0.32);

const SEAM = "rgba(4, 5, 7, 0.95)";
// How strongly its screens light the dark round it.
const GLOW = 0.1;

const fillPoly = (
	ctx: PicPen,
	pts: { x: number; y: number }[],
	fill: string,
	seam: number,
) => {
	ctx.beginPath();
	pts.forEach((p, i) => (i ? ctx.lineTo(p.x, p.y) : ctx.moveTo(p.x, p.y)));
	ctx.closePath();
	ctx.fillStyle = fill;
	ctx.fill();
	ctx.strokeStyle = SEAM;
	ctx.lineWidth = seam;
	ctx.stroke();
};

// Whether a level's top (or, from under it, its bottom) is toward the
// camera: a step along the floor toward the camera, at its height, lower in
// the picture.
const seenFromAbove = (cam: Camera, z: number) => {
	const at = { x: CX, y: CY, z };
	const dx = cam.pos.x - CX;
	const dy = cam.pos.y - CY;
	const l = Math.hypot(dx, dy) || 1;
	const near = { x: CX + dx / l, y: CY + dy / l, z };
	return project(cam, near).y > project(cam, at).y;
};

// Hung from the roof, in the picture when it is: each level from the one
// furthest from the camera's height in, so what is nearer is drawn over.
// THE SCORE ON THE RIBBON round the bowl (the Garden's, in 2K): the same
// bar as the ring's, along the middle of the far side's ribbon board.
export const ribbonScore = (
	j: Jumbotron,
	w: number,
	h: number,
	live: JumboLive,
): PicCanvas =>
	made(
		j,
		`s|ribbon|${live.score?.join("-") ?? ""}|${live.clock}|${live.period}`,
		() => {
			const canvas = makeCanvas();
			canvas.width = w;
			canvas.height = h;
			paintScoreBar(pen2d(canvas)!, w, h, j.teams, live);
			return canvas;
		},
	);

// A box round all of it in the world - the light off its screens round it,
// the cables up from it into the dark - for the part of the picture it can
// take up.
export const jumbotronBox = (j: Jumbotron): Pt3[] => {
	const s = j.shape;
	const r = s.longW * 1.15;
	const mid = (s.z0 + s.z1) / 2;
	const xs = [Math.min(s.x0, CX - r), Math.max(s.x1, CX + r)];
	const ys = [Math.min(s.y0, CY - r), Math.max(s.y1, CY + r)];
	const zs = [Math.min(s.z0, mid - r), s.z1 + 70];
	return xs.flatMap((x) => ys.flatMap((y) => zs.map((z) => ({ x, y, z }))));
};

// (Drawn only when most of it is in the picture - over a break, looking
// round the building, the ring with the score on it and all - not as a strip
// along the top edge of the game, or a screen cut off across the top of a
// look up at the crowd.)
export const jumbotronShown = (cam: Camera, j: Jumbotron): boolean => {
	// The Barn's score strip hangs below its video, so seeing that strip
	// doesn't establish that the board fits. On the upright tracking camera
	// the cut-off housing hangs over the far sideline throughout the pan.
	if (j.board === "barn" && cam.upright) {
		return false;
	}
	const s = j.shape;
	const bottom = project(cam, { x: CX, y: s.y1, z: s.z0 });
	const ring = s.tiers.find((tr) =>
		tr.sides.some((x) => "pic" in x && x.pic === "barLong"),
	);
	const score = project(cam, { x: CX, y: s.y1, z: ring?.z0 ?? s.z1 });
	return !(
		bottom.y < cam.viewH * 0.3 ||
		score.y < 0 ||
		depthOf(cam, { x: CX, y: CY, z: s.z0 }) < 5
	);
};

export const drawJumbotron = (
	ctx: PicPen,
	cam: Camera,
	j: Jumbotron,
	screen: BoardScreen,
	ribbon: PicCanvas,
	live: JumboLive | undefined,
	t: number,
) => {
	const s = j.shape;
	if (!jumbotronShown(cam, j)) {
		return;
	}
	const bottom = project(cam, { x: CX, y: s.y1, z: s.z0 });
	// The score's own screen and the home team's logo by turns, over a
	// break.
	const alt = boardAlt(t);
	const k = bottom.k;
	const seam = Math.max(1, 0.16 * k);

	// The cables up from the top, into the dark.
	ctx.strokeStyle = "#2a2c33";
	ctx.lineWidth = Math.max(1, 0.1 * k);
	ctx.beginPath();
	for (const p of s.cables) {
		const a = project(cam, { x: p.x, y: p.y, z: s.z1 });
		const b = project(cam, {
			x: s.cableTop === undefined ? p.x * 1.02 - CX * 0.02 : p.x,
			y: p.y,
			z: s.cableTop ?? s.z1 + 70,
		});
		ctx.moveTo(a.x, a.y);
		ctx.lineTo(b.x, b.y);
	}
	ctx.stroke();

	// The light off its screens, out into the dark round it (drawn under
	// it).
	const main = s.tiers.find((tr) =>
		tr.sides.some((x) => "pic" in x && x.pic === "mainLong"),
	);
	if (main) {
		const c = project(cam, { x: CX, y: CY, z: (main.z0 + main.z1) / 2 });
		const r = Math.max(8, s.longW * 1.1 * c.k);
		const home = colorsOf(j.teams.home, "#8c1d40");
		const g = ctx.createRadialGradient(c.x, c.y, r * 0.3, c.x, c.y, r);
		g.addColorStop(0, home.vivid);
		g.addColorStop(1, "rgba(0,0,0,0)");
		ctx.save();
		ctx.globalCompositeOperation = "lighter";
		ctx.globalAlpha = GLOW;
		ctx.fillStyle = g;
		ctx.fillRect(c.x - r, c.y - r, 2 * r, 2 * r);
		ctx.restore();
	}
	const above = cam.pos.z;
	const order = [...s.tiers].sort(
		(a, b) =>
			Math.abs(above - (b.z0 + b.z1) / 2) - Math.abs(above - (a.z0 + a.z1) / 2),
	);
	// The speakers behind the board first, those in front of it after.
	const mid = depthOf(cam, { x: CX, y: CY, z: 0 });
	const speakers = s.speakers.map((p) => ({
		p,
		d: depthOf(cam, { ...p, z: 0 }),
	}));
	for (const sp of speakers) {
		if (sp.d >= mid) {
			drawSpeaker(ctx, cam, sp.p, s.z1 - 7, seam);
		}
	}
	for (const tier of order) {
		drawTier(ctx, cam, j, tier, screen, alt, live, ribbon, seam);
	}
	for (const sp of speakers) {
		if (sp.d < mid) {
			drawSpeaker(ctx, cam, sp.p, s.z1 - 7, seam);
		}
	}
};

const drawTier = (
	ctx: PicPen,
	cam: Camera,
	j: Jumbotron,
	tier: Tier,
	screen: BoardScreen,
	alt: boolean,
	live: JumboLive | undefined,
	ribbon: PicCanvas,
	seam: number,
) => {
	const { foot, z0, z1 } = tier;
	const n = foot.length;
	for (let i = 0; i < n; i++) {
		const a = foot[i]!;
		const b = foot[(i + 1) % n]!;
		const left = tier.upper?.[i] ?? a;
		const right = tier.upper?.[(i + 1) % n] ?? b;
		const tl = project(cam, { ...left, z: z1 });
		const tr = project(cam, { ...right, z: z1 });
		const bl = project(cam, { x: a.x, y: a.y, z: z0 });
		// (Toward the camera: its top-left, top-right and bottom-left go
		// round the right way in the picture.)
		const area = (tr.x - tl.x) * (bl.y - tl.y) - (tr.y - tl.y) * (bl.x - tl.x);
		if (area <= 0) {
			continue;
		}
		const br = project(cam, { x: b.x, y: b.y, z: z0 });
		const skin = tier.sides[i]!;
		if ("color" in skin) {
			const dx = b.x - a.x;
			const dy = b.y - a.y;
			const l = Math.hypot(dx, dy) || 1;
			fillPoly(
				ctx,
				[tl, tr, br, bl],
				lit(skin.color, -dy / l, dx / l, 0),
				seam,
			);
			continue;
		}
		const img = jumboSlice(
			picture(j, skin.pic, screen, alt, live, ribbon),
			skin.u0,
			skin.u1,
		);
		if (!drawable(img)) {
			continue;
		}
		const plane: TexturedPlane = {
			origin: { x: a.x, y: a.y, z: z1 },
			alongX: { x: (b.x - a.x) / img.width, y: (b.y - a.y) / img.width, z: 0 },
			alongY: { x: 0, y: 0, z: -(z1 - z0) / img.height },
			w: img.width,
			h: img.height,
		};
		if (tier.video) {
			fillPoly(ctx, [tl, tr, br, bl], "#7a0019", seam);
			// Center the measured rectangle on the inclined shoulder.
			const dx = (a.x + b.x - left.x - right.x) / 2;
			const dy = (a.y + b.y - left.y - right.y) / 2;
			const dz = z0 - z1;
			const scale = tier.video.height / Math.hypot(dx, dy, dz);
			const span = tier.video.width / Math.hypot(b.x - a.x, b.y - a.y);
			const x = (b.x - a.x) * span;
			const y = (b.y - a.y) * span;
			plane.origin = {
				x: (left.x + right.x + dx * (1 - scale) - x) / 2,
				y: (left.y + right.y + dy * (1 - scale) - y) / 2,
				z: z1 + dz * (1 - scale) / 2,
			};
			plane.alongX = { x: x / img.width, y: y / img.width, z: 0 };
			const k = scale / img.height;
			plane.alongY = { x: dx * k, y: dy * k, z: dz * k };
		}
		const across = Math.abs(tr.x - tl.x);
		drawTexturedPlane(
			ctx,
			cam,
			plane,
			img,
			across > 140 ? 3 : across > 50 ? 2 : 1,
			1,
		);
		ctx.beginPath();
		ctx.moveTo(tl.x, tl.y);
		ctx.lineTo(tr.x, tr.y);
		if (skin.cut[1]) {
			ctx.lineTo(br.x, br.y);
		} else {
			ctx.moveTo(br.x, br.y);
		}
		ctx.lineTo(bl.x, bl.y);
		if (skin.cut[0]) {
			ctx.lineTo(tl.x, tl.y);
		}
		ctx.strokeStyle = SEAM;
		ctx.lineWidth = seam;
		ctx.stroke();
	}
	const up = seenFromAbove(cam, z1);
	const down = !seenFromAbove(cam, z0);
	if (up || down) {
		const z = up ? z1 : z0;
		const pts = (up && tier.upper ? tier.upper : foot).map(p => project(cam, { ...p, z }));
		fillPoly(
			ctx,
			pts,
			lit(up ? tier.top : tier.bottom, 0, 0, up ? 1 : -1),
			seam,
		);
		if (down && tier.belly) {
			// The screen under it, the home team's color lit.
			const home = colorsOf(j.teams.home, "#8c1d40");
			const inset = foot.map((p) =>
				project(cam, { x: CX + (p.x - CX) * 0.8, y: CY + (p.y - CY) * 0.8, z }),
			);
			fillPoly(ctx, inset, shade(home.main, -0.15), seam);
		}
	}
};

// A cluster of speakers hung beside the board: a tall dark box.
const drawSpeaker = (
	ctx: PicPen,
	cam: Camera,
	p: Pt2,
	z0: number,
	seam: number,
) => {
	const r = 0.55;
	const z1 = z0 + 5.5;
	const foot = [
		{ x: p.x - r, y: p.y + r },
		{ x: p.x + r, y: p.y + r },
		{ x: p.x + r, y: p.y - r },
		{ x: p.x - r, y: p.y - r },
	];
	for (let i = 0; i < 4; i++) {
		const a = foot[i]!;
		const b = foot[(i + 1) % 4]!;
		const tl = project(cam, { ...a, z: z1 });
		const tr = project(cam, { ...b, z: z1 });
		const bl = project(cam, { ...a, z: z0 });
		const area = (tr.x - tl.x) * (bl.y - tl.y) - (tr.y - tl.y) * (bl.x - tl.x);
		if (area <= 0) {
			continue;
		}
		const br = project(cam, { ...b, z: z0 });
		const dx = b.x - a.x;
		const dy = b.y - a.y;
		const l = Math.hypot(dx, dy) || 1;
		fillPoly(
			ctx,
			[tl, tr, br, bl],
			lit("#121317", -dy / l, dx / l, 0),
			seam * 0.5,
		);
	}
	const top = project(cam, { x: p.x, y: p.y, z: z1 });
	const sky = project(cam, { x: p.x, y: p.y, z: z1 + 60 });
	ctx.strokeStyle = "#2a2c33";
	ctx.lineWidth = Math.max(1, seam * 0.5);
	ctx.beginPath();
	ctx.moveTo(top.x, top.y);
	ctx.lineTo(sky.x, sky.y);
	ctx.stroke();
};
