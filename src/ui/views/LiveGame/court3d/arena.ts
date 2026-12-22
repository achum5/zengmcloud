import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import {
	BANNER_SHAPES,
	type BannerShape,
} from "../../../../common/realBanners.ts";
import type { SchoolArena } from "../../../../common/types.ts";
import type { BannerFace } from "./bannerStyle.ts";
import { type ArenaAd, paintAd } from "./arenaAds.ts";
import { makeCourtRng } from "../courtRng.ts";
import type { CrowdFace } from "./crowdFaces.ts";
import { NET_DRAG, NET_ROUND, netPull } from "./netShape.ts";
import { arenaSpecFor, type ArenaSpec } from "./arenaSpec.ts";
import { depthOf, project, type Camera } from "./camera.ts";
import type { Painter } from "./painter.ts";
import { drawTexturedPlane, type TexturedPlane } from "./planes.ts";
import { anchorOf, drawModel, type ModelPlace } from "./arenaModel.ts";
import { STANCHION } from "./stanchionModel.ts";
import type { BoardPic } from "./jumbotron.ts";
import { BALL_R } from "./evaluate.ts";
import { shade } from "./figure.ts";
import { ledColor } from "./screenLight.ts";
import { COURTSIDE_SHEET } from "./courtsideFanSheet.ts";
import {
	FAN_SHOES,
	fanHair,
	fanModelOf,
	fanPicture,
	paintedFansAsked,
	paintedFansForced,
	sheetAsked,
	sheetIn,
	sheetPixelSteps,
} from "./fanPictures.ts";
import {
	cardOnlyOnceSent,
	drawable,
	letGoOfCards,
	paintedAgain,
} from "./letGo.ts";
import { sliced } from "./slices.ts";
import {
	CROWD_LAG_N,
	FAN_PACE,
	fanLagOf,
	fanPaceOf,
	seatUnits,
	wavingAt,
} from "./crowdLag.ts";
import type { Quat } from "./physics.ts";
import {
	clapShare,
	type HouseNight,
	houseEnergy,
	houseFill,
	riseShare,
} from "./houseNight.ts";
import type { FAN_PARTS } from "./bowlFanModels.ts";
import {
	ballTurn,
	CHANNEL,
	CHANNEL_LINES,
	floorMirror,
	LEATHER,
	paintBall,
	viewFrame,
} from "./gameBall.ts";
import {
	BENCH_END,
	BENCH_LEN,
	BENCH_SEATS,
	BENCH_Y,
	benchStart,
	COURT_H,
	COURT_W,
	RIM_R,
	RIM_Z,
	SEAT_GAP,
	TABLE_X0,
	TABLE_X1,
	type Pt,
	type Pt3,
	type Side,
} from "./geometry.ts";
export { TABLE_X0, TABLE_X1 };

// THE BUILDING: the stands, the LED boards along their front, the scorer's
// table and the benches - flat pictures painted once per game and stood up in
// the world where the camera sees them (see Court3D) - and the baskets, the
// one part of the building that moves, drawn every frame.

export type ArenaTeam = {
	// A school's (see common/college.ts sidOfTid), and its own building, if
	// School Info gives it one.
	sid?: number;
	own?: SchoolArena;
	abbrev?: string;
	name?: string;
	region?: string;
	colors?: [string, string, string];
	// A neutral floor's building (see neutralSite.ts): the event's, in its
	// city - its boards never cheer for either side.
	neutral?: true;
};

// A flat picture in the world: its top-left corner, how far one of its px
// goes along its width and down its height, and its size in px.
export type Plane = {
	key: string;
	origin: Pt3;
	alongX: Pt3;
	alongY: Pt3;
	w: number;
	h: number;
};

const X0 = -40;
const X1 = COURT_W + 40;
// The front row of the stands, behind the far sideline, and their rake.
const STANDS_Y = -12;
const WALL_H = 3.6;
const RAKE = (28 * Math.PI) / 180;
const SLOPE = 66;

const plane = (
	key: string,
	origin: Pt3,
	across: Pt3,
	down: Pt3,
	lengthX: number,
	lengthY: number,
	px: number,
): Plane => ({
	key,
	origin,
	alongX: { x: across.x / px, y: across.y / px, z: across.z / px },
	alongY: { x: down.x / px, y: down.y / px, z: down.z / px },
	w: Math.round(lengthX * px),
	h: Math.round(lengthY * px),
});

export const STANDS = plane(
	"stands",
	{
		x: X0,
		y: STANDS_Y - SLOPE * Math.cos(RAKE),
		z: WALL_H + SLOPE * Math.sin(RAKE),
	},
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: Math.cos(RAKE), z: -Math.sin(RAKE) },
	X1 - X0,
	SLOPE,
	8,
);
export const LED_WALL = plane(
	"wall",
	{ x: X0, y: STANDS_Y, z: WALL_H },
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: 0, z: -1 },
	X1 - X0,
	WALL_H,
	12,
);
export const FLOOR = plane(
	"floor",
	{ x: X0, y: STANDS_Y, z: 0 },
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: 1, z: 0 },
	X1 - X0,
	62 - STANDS_Y,
	2,
);
// BEHIND EACH BASKET: the stands go on round the ends - a wall of LED boards
// this far behind the baseline, a row or two of courtside seats in front of
// it, and the seats rising from its top, the way they do along the side.
export const END_BACK = 13;
const END_Y0 = STANDS_Y;
const END_Y1 = 62;
// The whole floor, out to the foot of the stands all round.
export const FLOOR_EDGE = {
	x0: -END_BACK,
	y0: STANDS_Y,
	x1: COURT_W + END_BACK,
	y1: END_Y1,
};
// (Each picture laid on them from its left to its right as seen from the
// floor - the floor's y runs toward the camera: at the left end from the
// near side to the far, at the right end from the far side to the near.
// The other way, the boards' words came out backwards.)
export const END_STANDS: [Plane, Plane] = [0, 1].map((side) => {
	const s = side === 0 ? -1 : 1;
	const x = side === 0 ? -END_BACK : COURT_W + END_BACK;
	return plane(
		`endStands${side}`,
		{
			x: x + s * SLOPE * Math.cos(RAKE),
			y: side === 0 ? END_Y1 : END_Y0,
			z: WALL_H + SLOPE * Math.sin(RAKE),
		},
		{ x: 0, y: side === 0 ? -1 : 1, z: 0 },
		{ x: -s * Math.cos(RAKE), y: 0, z: -Math.sin(RAKE) },
		END_Y1 - END_Y0,
		SLOPE,
		8,
	);
}) as [Plane, Plane];
export const END_WALL: [Plane, Plane] = [0, 1].map((side) =>
	plane(
		`endWall${side}`,
		{
			x: side === 0 ? -END_BACK : COURT_W + END_BACK,
			y: side === 0 ? END_Y1 : END_Y0,
			z: WALL_H,
		},
		{ x: 0, y: side === 0 ? -1 : 1, z: 0 },
		{ x: 0, y: 0, z: -1 },
		END_Y1 - END_Y0,
		WALL_H,
		12,
	),
) as [Plane, Plane];

export const TABLE_Y = -5;
export const TABLE_D = 2.2;
export const TABLE_H = 2.7;
export const TABLE_TOP = plane(
	"tableTop",
	{ x: TABLE_X0, y: TABLE_Y - TABLE_D, z: TABLE_H },
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: 1, z: 0 },
	TABLE_X1 - TABLE_X0,
	TABLE_D,
	12,
);
// (Its face lit up with the sponsors: finer than the floor, for the
// lettering.)
export const TABLE_FRONT = plane(
	"tableFront",
	{ x: TABLE_X0, y: TABLE_Y, z: TABLE_H },
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: 0, z: -1 },
	TABLE_X1 - TABLE_X0,
	TABLE_H,
	24,
);
// Each team's bench: a row of black padded chairs, the backs up to a
// sitting man's shoulder blades - just behind where each sits (see
// seatSpot).
const BENCH_H = 3.4;
const BENCH_SEAT_Z = 1.45;
export const benchPlane = (t: Side) =>
	plane(
		`bench${t}`,
		{ x: benchStart(t), y: BENCH_Y + 0.3, z: BENCH_H },
		{ x: 1, y: 0, z: 0 },
		{ x: 0, y: 0, z: -1 },
		BENCH_LEN,
		BENCH_H,
		12,
	);

// What a crowd wears that isn't the team's: mostly black, gray, white and
// navy, some denim, a few muted colors - and the odd bright one. (Weights.)
const CLOTHES: [string, number][] = [
	["#16171a", 10],
	["#2a2c31", 7],
	["#45484f", 5],
	["#8a8e95", 5],
	["#e8e8e5", 8],
	["#c9ccd1", 3],
	["#1f2a44", 6],
	["#3a4d6b", 3],
	["#56653f", 2],
	["#6a2a30", 2],
	["#8a7357", 2],
	["#2f4f4a", 1],
	["#a5453b", 1],
	["#c49a3f", 1],
];
const CLOTHES_SUM = CLOTHES.reduce((n, [, w]) => n + w, 0);
export const clothes = (r: number) => {
	let left = r * CLOTHES_SUM;
	for (const [c, w] of CLOTHES) {
		left -= w;
		if (left < 0) {
			return c;
		}
	}
	return CLOTHES[0]![0];
};

export const teamColor = (
	team: ArenaTeam | undefined,
	i: number,
	fallback: string,
) => team?.colors?.[i] || fallback;

// A PLAYOFF COLOR-OUT: the shirt left on every seat. From the footage - the
// Heat all in white, the Thunder all in blue (or a section in blue and the
// next in white, by turns), the Lakers and the Pacers in gold, the Bulls in
// red - a building goes all in its color, all in white, or a section in
// each; the same way every round. Its color: its first, unless that is too
// dark to make a show of and its second is brighter. (Some come in their
// own clothes all the same: see COLOR_OUT_SHARE.)
export const COLOR_OUT_SHARE = 0.9;
const COLOR_OUT_WHITE = "#f1f1ee";
export const colorOutOf = (home: ArenaTeam | undefined): [string, string] => {
	const c0 = teamColor(home, 0, "#8c1d40");
	const c1 = teamColor(home, 1, "#f2c14e");
	const own =
		luminance(c0) < 0.25 && luminance(c1) > luminance(c0) + 0.15 ? c1 : c0;
	const r = makeCourtRng(`color-out|${home?.abbrev ?? home?.name ?? ""}`)();
	return r < 0.45
		? [own, own]
		: r < 0.7
			? [COLOR_OUT_WHITE, COLOR_OUT_WHITE]
			: [own, COLOR_OUT_WHITE];
};

// A point on the stands: x along the court, `up` feet up the rake from the
// front row.
export const standsPoint = (x: number, up: number): Pt3 => ({
	x,
	y: STANDS_Y - up * Math.cos(RAKE),
	z: WALL_H + up * Math.sin(RAKE),
});

// The stands' rows, front to back, and the one given over to the ribbon
// board between the lower and upper deck.
const ROW_FT = 2.75;
const RIBBON_ROW = 13;
// How tall a fan's head is drawn, hair and all (feet).
const FACE_FT = 0.98;
// The colors of fans' skin.
export const SKINS = ["#f1c7a5", "#d9a77f", "#b07a52", "#8a5a3b", "#5e3b26"];
// The fans in the stands drawn this much taller than they are, up the
// rake: seen from the main camera, the slope of the stands is foreshortened
// more than a man sat upright on it - drawn true to size, everyone came out
// squat, with a gap between each row's heads and the next row's knees,
// where in a real building each row's heads hide the laps behind them.
const RAKE_TALL = 1.3;
// Home fans in a jersey of their team's, of them; and what fans wear below.
export const JERSEY_SHARE = 0.22;
export const PANTS = ["#262b36", "#1d2330", "#3a3e47", "#4b3b2c", "#2f3a52"];
// Of the home fans in their seats, so many clap along (see paintStands).
export const CLAP_SHARE = 0.6;
// The jackets some have open over their shirts.
export const JACKETS = ["#16171a", "#2a2c31", "#1f2a44", "#45484f", "#3a2f28"];
// The home fans down low who hold a sign up (the D and the fence): in the
// first so many rows, so many of them.
const SIGN_ROWS = 9;
// A tunnel in under the lower deck: how wide (feet), and the rows it takes
// up, from the front.
const TUNNEL_W = 7;
const TUNNEL_ROWS: [number, number] = [2, 4];
// THE SUITES: two rings of them, a level under the ribbon and a level over
// it, as at the Garden (2K) - each three rows of the stands given over to a
// row of glass-fronted boxes lit warm inside, a ledge along their front.
const SUITE_LEVELS: [number, number][] = [
	[10, 12],
	[14, 16],
];
const SUITE_W = 15.5;
const SUITE_WALLS = ["#8a6f55", "#7a5f48", "#94816b", "#6e5440", "#857a6c"];
const inSuites = (r: number) => SUITE_LEVELS.some(([a, b]) => r >= a && r <= b);
type Glow = { x: number; y: number; r: number };
type Room = { x: number; y: number; w: number; h: number };
const paintSuites = (
	ctx: PicPen,
	w: number,
	top: number,
	bottom: number,
	px: number,
	rng: () => number,
	people: (x: number, yb: number) => void,
	glows: Glow[],
	rooms: Room[],
) => {
	const H = bottom - top;
	const ceil = top + 0.17 * H;
	const ledge = top + 0.8 * H;
	const pillar = 1.0 * px;
	ctx.fillStyle = "#08090b";
	ctx.fillRect(0, top, w, H);
	for (let x0 = 0; x0 < w; x0 += SUITE_W * px) {
		const ix = x0 + pillar / 2;
		const iw = SUITE_W * px - pillar;
		const ih = ledge - ceil;
		const wall = SUITE_WALLS[Math.floor(rng() * SUITE_WALLS.length)]!;
		const g = ctx.createLinearGradient(0, ceil, 0, ledge);
		g.addColorStop(0, shade(wall, 0.14));
		g.addColorStop(1, shade(wall, -0.38));
		ctx.fillStyle = g;
		ctx.fillRect(ix, ceil, iw, ih);
		// A door in the club's red, now and then.
		if (rng() < 0.55) {
			const dw = 1.5 * px;
			const dx = rng() < 0.5 ? ix + 0.7 * px : ix + iw - 0.7 * px - dw;
			ctx.fillStyle = "#7d2428";
			ctx.fillRect(dx, ceil + 0.12 * ih, dw, ih * 0.88);
		}
		// The lamps on the back wall, and the ones hung from the ceiling.
		for (const k of [0.27, 0.73]) {
			const lx = ix + iw * k;
			ctx.fillStyle = "#ffe3ad";
			ctx.fillRect(lx - 0.13 * px, ceil + 0.3 * ih, 0.26 * px, 0.16 * ih);
			glows.push({ x: lx, y: ceil + 0.38 * ih, r: 1.4 * px });
		}
		for (let i = 0; i < 4; i++) {
			const lx = ix + (iw * (i + 0.5)) / 4;
			ctx.fillStyle = "#2a2a2e";
			ctx.fillRect(lx - 0.03 * px, ceil, 0.06 * px, 0.1 * ih);
			ctx.fillStyle = "#fff4dc";
			ctx.fillRect(lx - 0.1 * px, ceil + 0.1 * ih, 0.2 * px, 0.08 * ih);
			glows.push({ x: lx, y: ceil + 0.14 * ih, r: 0.8 * px });
		}
		// Who is in it, sat along the front.
		const n = Math.floor(rng() * 4);
		for (let i = 0; i < n; i++) {
			people(ix + iw * (0.12 + 0.76 * rng()), ledge + 0.06 * H);
		}
		// The glass across the front of it.
		ctx.fillStyle = "rgba(170, 195, 230, 0.07)";
		ctx.fillRect(ix, ceil, iw, ih);
		rooms.push({ x: ix, y: ceil, w: iw, h: ih });
	}
	ctx.fillStyle = "#0d0e11";
	ctx.fillRect(0, top, w, ceil - top);
	ctx.fillStyle = "#121318";
	ctx.fillRect(0, ledge, w, bottom - ledge);
	ctx.fillStyle = "#3d4048";
	ctx.fillRect(0, ledge, w, Math.max(1, 0.05 * H));
};

// The ribbon board, along the front of the upper deck.
export const RIBBON = plane(
	"ribbon",
	standsPoint(X0, (RIBBON_ROW + 1) * ROW_FT),
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: Math.cos(RAKE), z: -Math.sin(RAKE) },
	X1 - X0,
	ROW_FT,
	8,
);

// The score along the middle of it (see jumbotron's ribbonScore).
export const RIBBON_SCORE_FT = 44;
export const RIBBON_SCORE = plane(
	"ribbonScore",
	standsPoint(COURT_W / 2 - RIBBON_SCORE_FT / 2, (RIBBON_ROW + 1) * ROW_FT),
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: Math.cos(RAKE), z: -Math.sin(RAKE) },
	RIBBON_SCORE_FT,
	ROW_FT,
	16,
);

// The rafters over the far stands: a truss across the building, its lights,
// and the banners hanging from it.
export const RAFTERS = plane(
	"rafters",
	{ x: X0, y: -58, z: 47 },
	{ x: 1, y: 0, z: 0 },
	{ x: 0, y: 0, z: -1 },
	X1 - X0,
	24,
	8,
);
// The same round the near side of the building, for a scene whose cameras
// look back across the floor at it (see Venue.round): each turned half way
// round about the middle of the floor.
const turnedRound = (p: Plane, key: string): Plane => ({
	key,
	origin: {
		x: COURT_W - p.origin.x,
		y: FLOOR_EDGE.y0 + FLOOR_EDGE.y1 - p.origin.y,
		z: p.origin.z,
	},
	alongX: { x: -p.alongX.x, y: -p.alongX.y, z: p.alongX.z },
	alongY: { x: -p.alongY.x, y: -p.alongY.y, z: p.alongY.z },
	w: p.w,
	h: p.h,
});
export const NEAR_STANDS = turnedRound(STANDS, "nearStands");
export const NEAR_WALL = turnedRound(LED_WALL, "nearWall");
export const NEAR_RIBBON = turnedRound(RIBBON, "nearRibbon");
export const NEAR_RAFTERS = turnedRound(RAFTERS, "nearRafters");
// Its lights, along under the lower chord: the first this far (ft) in from
// its end, and the rest this far apart (see paintRafters, and drawGlints).
const LIGHT_FIRST = 6;
const LIGHT_GAP = 11;

// ONE FAN IN HIS SEAT (or up out of it), drawn into a picture of the stands
// `px` px to the foot: the bottom of his seat at `yb`, his middle at `x`.
// Square at the shoulders, in a little at the waist, a neck, his arms down
// his sides and his hands in his lap (or up over his head) - in a jersey
// of his team's now and then, arms bare.
export type Fan = {
	x: number;
	yb: number;
	bodyW: number;
	color: string;
	skin: string;
	face?: CrowdFace;
	pants: string;
	// In a jersey, its number.
	number?: number;
	// On his feet (see paintStands' `up`): how high his hands go (feet), and
	// a towel in one of them.
	arms?: { up: 1 | 2; reach: number; towel?: string };
	// On his feet with his arms down - or his hands on his head (a road
	// basket at the death: see the crowd's `still`).
	stood?: "down" | "head";
	// A fist up in the air, sat where he is.
	fist?: boolean;
	// Sat with his phone up in front of him, or a drink in his hand - or
	// his hands together at his chest, clapping.
	holding?: "phone" | "drink" | "clap";
	// An open jacket over his shirt (its color), a cap on his head.
	jacket?: string;
	cap?: string;
	// A tie down his shirt; a headset on, its microphone at his mouth.
	tie?: string;
	headset?: boolean;
};
const fanUp = (f: Fan) => f.arms !== undefined || f.stood !== undefined;
const fanHeadY = (f: Fan, px: number) =>
	f.yb - (fanUp(f) ? 2 : 1.45) * px - 0.75 * px - (fanUp(f) ? 0.55 * px : 0);
export const drawFan = (ctx: PicPen, f: Fan, px: number) => {
	const { x, yb, bodyW, color, skin, pants } = f;
	const standing = fanUp(f);
	const jersey = f.number !== undefined;
	const bodyH = (standing ? 2 : 1.45) * px;
	const lift = standing ? 0.55 * px : 0;
	const top = yb - bodyH - 0.5 * px - lift;
	const bottom = yb - 0.5 * px - lift;
	const sw = bodyW / 2;
	const ww = bodyW * 0.4;
	ctx.fillStyle = skin;
	ctx.fillRect(x - 0.13 * px, top - 0.2 * px, 0.26 * px, 0.28 * px);
	ctx.fillStyle = pants;
	ctx.fillRect(x - ww, bottom - 0.1 * px, 2 * ww, 0.38 * px);
	const coat = f.jacket ?? color;
	ctx.fillStyle = coat;
	ctx.beginPath();
	ctx.moveTo(x - sw, top + 0.32 * px);
	ctx.quadraticCurveTo(x - sw, top, x - sw + 0.3 * px, top);
	ctx.lineTo(x + sw - 0.3 * px, top);
	ctx.quadraticCurveTo(x + sw, top, x + sw, top + 0.32 * px);
	ctx.lineTo(x + ww, bottom);
	ctx.lineTo(x - ww, bottom);
	ctx.closePath();
	ctx.fill();
	// The shirt down the middle of an open jacket; the light on his
	// shoulders, from above.
	if (f.jacket) {
		ctx.fillStyle = color;
		ctx.fillRect(
			x - bodyW * 0.14,
			top + 0.04 * px,
			bodyW * 0.28,
			bottom - top - 0.04 * px,
		);
	}
	ctx.fillStyle = shade(coat, 0.16);
	ctx.fillRect(x - sw + 0.3 * px, top, bodyW - 0.6 * px, 0.14 * px);
	if (f.tie) {
		ctx.fillStyle = f.tie;
		ctx.beginPath();
		ctx.moveTo(x - 0.06 * px, top + 0.06 * px);
		ctx.lineTo(x + 0.06 * px, top + 0.06 * px);
		ctx.lineTo(x + 0.08 * px, top + 0.72 * px);
		ctx.lineTo(x, top + 0.8 * px);
		ctx.lineTo(x - 0.08 * px, top + 0.72 * px);
		ctx.closePath();
		ctx.fill();
	}
	if (jersey) {
		// (The arm holes, and a number across his chest.)
		ctx.fillStyle = skin;
		for (const side of [-1, 1]) {
			ctx.fillRect(
				x + side * sw - (side > 0 ? 0.28 * px : 0),
				top + 0.05 * px,
				0.28 * px,
				0.55 * px,
			);
		}
		ctx.fillStyle = inkOn(color);
		ctx.font = `800 ${Math.round(0.5 * px)}px sans-serif`;
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		ctx.fillText(String(f.number), x, top + bodyH * 0.42);
		ctx.textAlign = "start";
	}
	const sleeve = jersey ? skin : shade(color, -0.14);
	ctx.lineCap = "round";
	if (f.stood === "down") {
		// Stood there, his arms down his sides.
		for (const side of [-1, 1]) {
			const ex = x + side * (sw + 0.04 * px);
			const ey = top + 1.0 * px;
			ctx.strokeStyle = sleeve;
			ctx.lineWidth = 0.28 * px;
			ctx.beginPath();
			ctx.moveTo(x + side * (sw - 0.14 * px), top + 0.22 * px);
			ctx.lineTo(ex, ey);
			ctx.stroke();
			ctx.strokeStyle = skin;
			ctx.lineWidth = 0.22 * px;
			ctx.beginPath();
			ctx.moveTo(ex, ey);
			ctx.lineTo(x + side * (sw - 0.04 * px), bottom + 0.05 * px);
			ctx.stroke();
		}
	}
	if (!standing) {
		for (const side of [-1, 1]) {
			const ex = x + side * (sw + 0.02 * px);
			const ey = top + 0.85 * px;
			// (Up at his chest round his phone, both hands; his right hand up
			// with a drink.)
			const up =
				f.holding === "phone" ||
				f.holding === "clap" ||
				(f.holding === "drink" && side > 0);
			const out =
				f.holding === "drink" ? 0.32 : f.holding === "clap" ? 0.05 : 0.1;
			const hx = up ? x + side * out * px : x + side * 0.2 * px;
			const hy = up
				? top + (f.holding === "clap" ? 0.85 : 0.95) * px
				: bottom - 0.12 * px;
			ctx.strokeStyle = sleeve;
			ctx.lineWidth = 0.28 * px;
			ctx.beginPath();
			ctx.moveTo(x + side * (sw - 0.14 * px), top + 0.22 * px);
			ctx.lineTo(ex, ey);
			ctx.stroke();
			ctx.strokeStyle = skin;
			ctx.lineWidth = 0.22 * px;
			ctx.beginPath();
			ctx.moveTo(ex, ey);
			ctx.lineTo(hx, hy);
			ctx.stroke();
		}
		if (f.holding === "phone") {
			ctx.fillStyle = "#16181d";
			ctx.fillRect(x - 0.17 * px, top + 0.45 * px, 0.34 * px, 0.56 * px);
			ctx.fillStyle = "rgba(170, 205, 255, 0.85)";
			ctx.fillRect(x - 0.12 * px, top + 0.5 * px, 0.24 * px, 0.44 * px);
		} else if (f.holding === "drink") {
			const cx = x + 0.32 * px;
			ctx.fillStyle = "#c8202a";
			ctx.fillRect(cx - 0.15 * px, top + 0.55 * px, 0.3 * px, 0.45 * px);
			ctx.fillStyle = "#f2f2f0";
			ctx.fillRect(cx - 0.16 * px, top + 0.52 * px, 0.32 * px, 0.07 * px);
		}
	}
	const headY = fanHeadY(f, px);
	if (f.arms) {
		// Arms up in a V - some waving a towel.
		const { up, reach, towel } = f.arms;
		const spread = (up === 1 ? 0.3 : 0.95) * px;
		const shoulderY = headY + 0.55 * px;
		const hands: [number, number][] = [];
		for (const side of [-1, 1]) {
			const sx = x + (side * bodyW) / 2.4;
			const hx = sx + side * spread;
			const hy = shoulderY - reach * px + (up === 2 ? 0.3 * px : 0);
			// A sleeve to the elbow, his forearm and his hand.
			const ex = (sx + hx) / 2 + side * 0.12 * px;
			const ey = (shoulderY + hy) / 2;
			ctx.strokeStyle = sleeve;
			ctx.lineWidth = 0.34 * px;
			ctx.beginPath();
			ctx.moveTo(sx, shoulderY);
			ctx.lineTo(ex, ey);
			ctx.stroke();
			ctx.strokeStyle = skin;
			ctx.lineWidth = 0.26 * px;
			ctx.beginPath();
			ctx.moveTo(ex, ey);
			ctx.lineTo(hx, hy);
			ctx.stroke();
			ctx.fillStyle = skin;
			ctx.beginPath();
			ctx.arc(hx, hy, 0.19 * px, 0, Math.PI * 2);
			ctx.fill();
			hands.push([hx, hy]);
		}
		if (towel) {
			const [hx, hy] = hands[up === 1 ? 1 : 0]!;
			ctx.fillStyle = towel;
			ctx.fillRect(hx - 0.45 * px, hy - 0.95 * px, 0.9 * px, 0.75 * px);
		}
	}
	if (f.face) {
		// (The middle of his face a little below the middle of the picture
		// of his head: the hair above it.)
		const fh = FACE_FT * px;
		const fw = (fh * f.face.img.width) / f.face.img.height;
		ctx.drawImage(f.face.img, x - fw / 2, headY - fh * 0.54, fw, fh);
	} else {
		ctx.fillStyle = skin;
		ctx.beginPath();
		ctx.arc(x, headY, 0.36 * px, 0, Math.PI * 2);
		ctx.fill();
	}
	if (f.headset) {
		// Its band over the top of his head, a cup over each ear, the
		// microphone round to the corner of his mouth.
		const r = 0.4 * px;
		ctx.strokeStyle = "#111215";
		ctx.lineWidth = 0.07 * px;
		ctx.beginPath();
		ctx.arc(x, headY + 0.02 * px, r, Math.PI * 1.05, Math.PI * 1.95);
		ctx.stroke();
		ctx.fillStyle = "#16171b";
		for (const side of [-1, 1]) {
			ctx.beginPath();
			ctx.ellipse(
				x + side * r * 0.97,
				headY + 0.06 * px,
				0.09 * px,
				0.15 * px,
				0,
				0,
				Math.PI * 2,
			);
			ctx.fill();
		}
		ctx.lineWidth = 0.04 * px;
		ctx.beginPath();
		ctx.moveTo(x - r * 0.97, headY + 0.12 * px);
		ctx.quadraticCurveTo(
			x - r * 0.8,
			headY + 0.36 * px,
			x - 0.12 * px,
			headY + 0.3 * px,
		);
		ctx.stroke();
	}
	if (f.cap) {
		// A cap pulled down over his hair, its bill out front.
		ctx.fillStyle = f.cap;
		ctx.beginPath();
		ctx.ellipse(
			x,
			headY - 0.12 * px,
			0.4 * px,
			0.3 * px,
			0,
			Math.PI,
			Math.PI * 2,
		);
		ctx.fill();
		ctx.fillStyle = shade(f.cap, -0.25);
		ctx.fillRect(x - 0.42 * px, headY - 0.14 * px, 0.84 * px, 0.09 * px);
	}
	if (f.fist) {
		// Somebody with a hand up - a fist in the air.
		const sx = x + sw - 0.12 * px;
		const ex = sx + 0.3 * px;
		const ey = top - 0.4 * px;
		ctx.strokeStyle = sleeve;
		ctx.lineWidth = 0.3 * px;
		ctx.beginPath();
		ctx.moveTo(sx, top + 0.2 * px);
		ctx.lineTo(ex, ey);
		ctx.stroke();
		ctx.strokeStyle = skin;
		ctx.lineWidth = 0.24 * px;
		ctx.beginPath();
		ctx.moveTo(ex, ey);
		ctx.lineTo(sx + 0.2 * px, top - 1.1 * px);
		ctx.stroke();
		ctx.fillStyle = skin;
		ctx.beginPath();
		ctx.arc(sx + 0.2 * px, top - 1.2 * px, 0.2 * px, 0, Math.PI * 2);
		ctx.fill();
	}
	if (f.stood === "head") {
		// Both hands on his head, his elbows out.
		for (const side of [-1, 1]) {
			const sx = x + side * (sw - 0.14 * px);
			const ex = x + side * (sw + 0.3 * px);
			const ey = headY + 0.2 * px;
			const hx = x + side * 0.22 * px;
			const hy = headY - 0.28 * px;
			ctx.strokeStyle = sleeve;
			ctx.lineWidth = 0.3 * px;
			ctx.beginPath();
			ctx.moveTo(sx, top + 0.22 * px);
			ctx.lineTo(ex, ey);
			ctx.stroke();
			ctx.strokeStyle = skin;
			ctx.lineWidth = 0.24 * px;
			ctx.beginPath();
			ctx.moveTo(ex, ey);
			ctx.lineTo(hx, hy);
			ctx.stroke();
			ctx.fillStyle = skin;
			ctx.beginPath();
			ctx.arc(hx, hy, 0.18 * px, 0, Math.PI * 2);
			ctx.fill();
		}
	}
};

// The color of his hair (none: bald), from the top of his face's picture -
// for him seen from behind. (Read the once, each.)
const HAIRS = [
	"#16120f",
	"#16120f",
	"#241a12",
	"#3a2a1d",
	"#5c4330",
	"#8f6d4c",
];
const hairs = new WeakMap<CrowdFace, string | null>();
const hairOf = (face: CrowdFace): string | undefined => {
	let hair = hairs.get(face);
	if (hair === undefined) {
		hair = null;
		const { img } = face;
		const w = img.width;
		const h = Math.ceil(img.height * 0.4);
		const g = w > 0 && h > 0 ? pen2d(img) : null;
		if (g) {
			const d = g.getImageData(0, 0, w, h).data;
			// (Down the middle and either side of it: a little way in from the
			// first of him from the top.)
			const sum = [0, 0, 0];
			let n = 0;
			for (const share of [0.4, 0.5, 0.6]) {
				const x = Math.floor(w * share);
				for (let y = 0; y < h; y++) {
					if (d[(y * w + x) * 4 + 3]! > 200) {
						const k = (Math.min(h - 1, y + Math.ceil(h * 0.06)) * w + x) * 4;
						for (let c = 0; c < 3; c++) {
							sum[c]! += d[k + c]!;
						}
						n += 1;
						break;
					}
				}
			}
			if (n > 0) {
				const rgb = sum.map((v) => Math.round(v / n));
				const m = /^#?([\da-f]{6})$/i.exec(face.skin.trim());
				const skin = m ? Number.parseInt(m[1]!, 16) : 0;
				const off = Math.hypot(
					rgb[0]! - ((skin >> 16) & 255),
					rgb[1]! - ((skin >> 8) & 255),
					rgb[2]! - (skin & 255),
				);
				hair =
					off < 40
						? null
						: `#${rgb.map((v) => v.toString(16).padStart(2, "0")).join("")}`;
			}
		}
		hairs.set(face, hair);
	}
	return hair ?? undefined;
};

// A fan as drawFan has him, seen from behind: the back of his head - his
// hair (or none) - the back of his shirt (a jersey's number across it), his
// arms down his sides, or up.
const drawFanBack = (
	ctx: PicPen,
	f: Fan,
	px: number,
	hair: string | undefined,
) => {
	const { x, yb, bodyW, color, skin, pants } = f;
	const standing = fanUp(f);
	const bodyH = (standing ? 2 : 1.45) * px;
	const lift = standing ? 0.55 * px : 0;
	const top = yb - bodyH - 0.5 * px - lift;
	const bottom = yb - 0.5 * px - lift;
	const sw = bodyW / 2;
	const ww = bodyW * 0.4;
	const jersey = f.number !== undefined;
	ctx.fillStyle = skin;
	ctx.fillRect(x - 0.13 * px, top - 0.2 * px, 0.26 * px, 0.28 * px);
	ctx.fillStyle = pants;
	ctx.fillRect(x - ww, bottom - 0.1 * px, 2 * ww, 0.38 * px);
	const coat = f.jacket ?? color;
	ctx.fillStyle = coat;
	ctx.beginPath();
	ctx.moveTo(x - sw, top + 0.32 * px);
	ctx.quadraticCurveTo(x - sw, top, x - sw + 0.3 * px, top);
	ctx.lineTo(x + sw - 0.3 * px, top);
	ctx.quadraticCurveTo(x + sw, top, x + sw, top + 0.32 * px);
	ctx.lineTo(x + ww, bottom);
	ctx.lineTo(x - ww, bottom);
	ctx.closePath();
	ctx.fill();
	ctx.fillStyle = shade(coat, 0.16);
	ctx.fillRect(x - sw + 0.3 * px, top, bodyW - 0.6 * px, 0.14 * px);
	// (Down his back, the fold of his shirt in the shade.)
	ctx.fillStyle = shade(coat, -0.12);
	ctx.fillRect(
		x - 0.03 * px,
		top + 0.2 * px,
		0.06 * px,
		bottom - top - 0.3 * px,
	);
	if (jersey) {
		ctx.fillStyle = skin;
		for (const side of [-1, 1]) {
			ctx.fillRect(
				x + side * sw - (side > 0 ? 0.28 * px : 0),
				top + 0.05 * px,
				0.28 * px,
				0.55 * px,
			);
		}
		ctx.fillStyle = inkOn(color);
		ctx.font = `800 ${Math.round(0.62 * px)}px sans-serif`;
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		ctx.fillText(String(f.number), x, top + bodyH * 0.46);
		ctx.textAlign = "start";
	}
	const sleeve = jersey ? skin : shade(color, -0.14);
	ctx.lineCap = "round";
	const arm = (
		from: [number, number],
		elbow: [number, number],
		hand?: [number, number],
		w = 0.28,
	) => {
		ctx.strokeStyle = sleeve;
		ctx.lineWidth = w * px;
		ctx.beginPath();
		ctx.moveTo(...from);
		ctx.lineTo(...elbow);
		ctx.stroke();
		if (hand) {
			ctx.strokeStyle = skin;
			ctx.lineWidth = (w - 0.06) * px;
			ctx.beginPath();
			ctx.moveTo(...elbow);
			ctx.lineTo(...hand);
			ctx.stroke();
		}
	};
	if (!standing) {
		// (His forearms out in front of him, out of sight.)
		for (const side of [-1, 1]) {
			arm(
				[x + side * (sw - 0.14 * px), top + 0.22 * px],
				[x + side * (sw + 0.02 * px), top + 0.85 * px],
			);
		}
	} else if (f.stood === "down") {
		for (const side of [-1, 1]) {
			arm(
				[x + side * (sw - 0.14 * px), top + 0.22 * px],
				[x + side * (sw + 0.04 * px), top + 1.0 * px],
				[x + side * (sw - 0.04 * px), bottom + 0.05 * px],
			);
		}
	}
	const headY = fanHeadY(f, px);
	if (f.arms) {
		const { up, reach, towel } = f.arms;
		const spread = (up === 1 ? 0.3 : 0.95) * px;
		const shoulderY = headY + 0.55 * px;
		const hands: [number, number][] = [];
		for (const side of [-1, 1]) {
			const sx = x + (side * bodyW) / 2.4;
			const hx = sx + side * spread;
			const hy = shoulderY - reach * px + (up === 2 ? 0.3 * px : 0);
			arm(
				[sx, shoulderY],
				[(sx + hx) / 2 + side * 0.12 * px, (shoulderY + hy) / 2],
				[hx, hy],
				0.34,
			);
			ctx.fillStyle = skin;
			ctx.beginPath();
			ctx.arc(hx, hy, 0.19 * px, 0, Math.PI * 2);
			ctx.fill();
			hands.push([hx, hy]);
		}
		if (towel) {
			const [hx, hy] = hands[up === 1 ? 0 : 1]!;
			ctx.fillStyle = towel;
			ctx.fillRect(hx - 0.45 * px, hy - 0.95 * px, 0.9 * px, 0.75 * px);
		}
	}
	// The back of his head: his ears either side, his hair over it (down to
	// her shoulders, hers) - or none, the light on his crown.
	const r = 0.37 * px;
	ctx.fillStyle = skin;
	for (const side of [-1, 1]) {
		ctx.beginPath();
		ctx.ellipse(
			x + side * r * 0.93,
			headY + 0.04 * px,
			0.08 * px,
			0.14 * px,
			0,
			0,
			Math.PI * 2,
		);
		ctx.fill();
	}
	if (hair && f.face?.female) {
		ctx.fillStyle = hair;
		ctx.beginPath();
		ctx.roundRect(
			x - r * 1.05,
			headY - 0.05 * px,
			r * 2.1,
			0.75 * px,
			0.25 * px,
		);
		ctx.fill();
	}
	ctx.fillStyle = hair ?? skin;
	ctx.beginPath();
	ctx.arc(x, headY, hair ? r * 1.04 : r, 0, Math.PI * 2);
	ctx.fill();
	ctx.fillStyle = hair ? shade(hair, 0.18) : shade(skin, 0.14);
	ctx.beginPath();
	ctx.ellipse(
		x - 0.06 * px,
		headY - r * 0.55,
		r * 0.45,
		r * 0.22,
		-0.2,
		0,
		Math.PI * 2,
	);
	ctx.fill();
	if (f.stood === "head") {
		// Both hands on his head, his elbows out.
		for (const side of [-1, 1]) {
			const hx = x + side * 0.22 * px;
			const hy = headY - 0.28 * px;
			arm(
				[x + side * (sw - 0.14 * px), top + 0.22 * px],
				[x + side * (sw + 0.3 * px), headY + 0.2 * px],
				[hx, hy],
				0.3,
			);
			ctx.fillStyle = skin;
			ctx.beginPath();
			ctx.arc(hx, hy, 0.18 * px, 0, Math.PI * 2);
			ctx.fill();
		}
	}
};

// The crowd, painted once - and twice more on its feet (`up` 1 and 2: arms
// high, then waving wide), the same people in the same seats, for when the
// building erupts.
export const paintStands = (
	home: ArenaTeam | undefined,
	away: ArenaTeam | undefined,
	seed: string,
	up: 0 | 1 | 2 = 0,
	// How many came, of how many it seats - a full house if unknown - and
	// the home team's hype (see houseNight.ts).
	crowd?: HouseNight,
	// The stands behind a basket, not the long side.
	end?: 0 | 1,
	// Faces for the fans (see crowdFaces), once there are - till then a head
	// of skin for each.
	faces?: CrowdFace[],
	spec: ArenaSpec = arenaSpecFor(home),
	// A playoff game: the home crowd's color-out (see colorOutOf).
	playoffs = false,
	// Sat, the home crowd clapping - hands together, those of them that
	// clap (the same people, the rest of them as they are).
	clap = false,
): PicCanvas => {
	const P = end === undefined ? STANDS : END_STANDS[end];
	const A0 = end === undefined ? X0 : END_Y0;
	const A1 = end === undefined ? X1 : END_Y1;
	const { w, h } = P;
	const px = w / (A1 - A0);
	const canvas = makeCanvas();
	canvas.width = w;
	canvas.height = h;
	const ctx = pen2d(canvas)!;
	const rng = makeCourtRng(`stands|${seed}${end ?? ""}`);
	// Who gets up is decided apart from who is there, so both pictures have
	// the same crowd.
	const rise = makeCourtRng(`stands-up|${seed}${end ?? ""}`);
	// (Whose face each fan has is decided apart from all that, too.)
	const faceRng = makeCourtRng(`stands-face|${seed}${end ?? ""}`);
	// (And who claps along.)
	const clapRng = makeCourtRng(`stands-clap|${seed}${end ?? ""}`);
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, "#07080b");
	g.addColorStop(1, "#1a1c22");
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);

	const homeC = [teamColor(home, 0, "#8c1d40"), teamColor(home, 1, "#f2c14e")];
	const awayC = [teamColor(away, 0, "#1d3461"), teamColor(away, 1, "#f28c28")];
	// (A playoff game's: see colorOutOf - and who came in his own clothes,
	// decided apart from everything else.)
	const out = playoffs ? colorOutOf(home) : undefined;
	const outRng = makeCourtRng(`stands-out|${seed}${end ?? ""}`);
	// A good third of the house in the home colors, a few in the visitors',
	// the rest in what people wear.
	const shirt = () => {
		const r = rng();
		if (r < 0.26) {
			return homeC[0]!;
		}
		if (r < 0.36) {
			return homeC[1]!;
		}
		if (r < 0.41) {
			return awayC[0]!;
		}
		return clothes(rng());
	};
	const skins = SKINS;
	const rows = Math.floor(SLOPE / ROW_FT);
	const aisle = 31;
	// Who came: as many as bought tickets, in the best seats first - low and
	// near half court - and the rest scattered up the upper deck. Even a
	// sellout has a few seats empty.
	// (Nobody at all, where nobody came: the building with no game on.)
	const night = { ...crowd, playoffs };
	const fill = houseFill(night);
	const energy = houseEnergy(night);
	const seatRng = makeCourtRng(`seats|${seed}${end ?? ""}`);
	const seats: { r: number; xf: number; want: number }[] = [];
	for (let r = 0; r < rows; r++) {
		if (r === RIBBON_ROW || inSuites(r)) {
			continue;
		}
		for (let xf = A0 + 0.6; xf < A1 - 0.6; xf += 1.85) {
			const mod = (((xf - A0) % aisle) + aisle) % aisle;
			if (mod < 3) {
				continue;
			}
			seats.push({
				r,
				xf,
				// (With the hype known, those who stayed home scattered all
				// round, as in the bowl: see bowlFans.ts SCATTER.)
				want:
					(r / rows) * (energy === undefined ? 0.9 : 0.4) +
					(end === undefined ? Math.abs(xf - COURT_W / 2) / 150 : 0.3) +
					seatRng() * (energy === undefined ? 0.45 : 1),
			});
		}
	}
	const wants = seats.map((st) => st.want).sort((a, b) => a - b);
	const taken =
		fill <= 0
			? -Infinity
			: wants[Math.min(wants.length - 1, Math.floor(fill * wants.length))]!;
	const seatColor = spec.stands.seat;
	const byRow: (typeof seats)[] = Array.from({ length: rows }, () => []);
	for (const st of seats) {
		byRow[st.r]!.push(st);
	}
	const signs: { x: number; top: number }[] = [];
	const glows: Glow[] = [];
	const rooms: Room[] = [];
	// Rows from the back (top of the picture) down to the front, each the
	// row behind's lower half hidden behind its heads - the stands as seen
	// from the floor: a bank of heads and shoulders.
	for (let r = rows - 1; r >= 0; r--) {
		const yb = h - r * ROW_FT * px;
		// (No two rows sat quite the same way across.)
		const shift = (((((r * 0.618) % 1) + 1) % 1) - 0.5) * 0.8 * px;
		if (r === RIBBON_ROW) {
			// The ribbon board goes here (see RIBBON) - behind the baskets,
			// lit once the stands are (see below).
			ctx.fillStyle = "#050507";
			ctx.fillRect(0, yb - ROW_FT * px, w, ROW_FT * px);
			continue;
		}
		const level = SUITE_LEVELS.find(([a, b]) => r >= a && r <= b);
		if (level) {
			if (r === level[1]) {
				paintSuites(
					ctx,
					w,
					yb - ROW_FT * px,
					yb + (level[1] - level[0]) * ROW_FT * px,
					px,
					rng,
					(x, at) => {
						const face =
							faces && faces.length > 0
								? faces[Math.floor(faceRng() * faces.length)]!
								: undefined;
						const color = rng() < 0.3 ? homeC[0]! : clothes(rng());
						drawFan(
							ctx,
							{
								x,
								yb: at,
								bodyW: (1.3 + rng() * 0.3) * px,
								color,
								skin: face?.skin ?? skins[Math.floor(rng() * skins.length)]!,
								...(face ? { face } : {}),
								pants: PANTS[Math.floor(rng() * PANTS.length)]!,
							},
							px,
						);
					},
					glows,
					rooms,
				);
			}
			continue;
		}
		// Seat backs.
		ctx.fillStyle = r % 2 ? "#22252c" : "#1d2026";
		ctx.fillRect(0, yb - 0.9 * px, w, 0.9 * px);
		// (The row drawn taller up the rake: see RAKE_TALL.)
		ctx.save();
		ctx.translate(0, yb);
		ctx.scale(1, RAKE_TALL);
		ctx.translate(0, -yb);
		for (const seat of byRow[r]!) {
			const xf = seat.xf;
			if (seat.want > taken) {
				// An empty seat.
				ctx.fillStyle = seatColor;
				ctx.beginPath();
				ctx.roundRect(
					(xf - A0) * px - 0.62 * px + shift,
					yb - 1.55 * px,
					1.24 * px,
					1.2 * px,
					0.25 * px,
				);
				ctx.fill();
				continue;
			}
			// (Sat a little to one side or the other of his seat; a kid now
			// and then, smaller.)
			const x = (xf - A0) * px + shift + (rng() - 0.5) * 0.45 * px;
			const kid = faceRng() < 0.05;
			const fpx = px * (kid ? 0.84 : 1.08);
			const bodyW = (1.3 + rng() * 0.38) * fpx;
			// (Picked either way, so the rest of the crowd is the same people.)
			const picked = shirt();
			// PLAYOFF COLOR-OUT (see colorOutOf): every seat in a section in the
			// shirt left on it, the next section over in its other if it has
			// one - but for the few in their own clothes.
			const inShirt = !!out && outRng() < COLOR_OUT_SHARE;
			const color = inShirt ? out[Math.floor((xf - A0) / aisle) % 2]! : picked;
			const face =
				faces && faces.length > 0
					? faces[Math.floor(faceRng() * faces.length)]!
					: undefined;
			// (Drawn whether he has a face or not: the same crowd either way.)
			const own = skins[Math.floor(rng() * skins.length)]!;
			const homeFan = inShirt || color === homeC[0] || color === homeC[1];
			const standing = up > 0 && rise() < riseShare(homeFan, energy);
			const jersey = homeFan && faceRng() < JERSEY_SHARE;
			const pants = PANTS[Math.floor(faceRng() * PANTS.length)]!;
			const number = jersey ? Math.floor(faceRng() * 40) : 0;
			const phone = faceRng() < 0.05;
			// (A color-out has nobody in a jacket over his color, or a cap
			// in any other.)
			const jacket =
				!jersey && faceRng() < 0.16 && !playoffs
					? JACKETS[Math.floor(faceRng() * JACKETS.length)]!
					: undefined;
			const cap =
				faceRng() < 0.09
					? faceRng() < 0.5 || playoffs
						? color
						: clothes(faceRng())
					: undefined;
			let arms: Fan["arms"];
			if (standing) {
				const reach = 1.25 + rise() * 0.45;
				const towel =
					homeFan && rise() < 0.35
						? rise() < 0.5
							? "#f4f4f4"
							: homeC[0]!
						: undefined;
				arms = { up: up as 1 | 2, reach, ...(towel ? { towel } : {}) };
			}
			const fan: Fan = {
				x,
				yb,
				bodyW,
				color,
				skin: face?.skin ?? own,
				...(face ? { face } : {}),
				pants,
				...(jersey ? { number } : {}),
				...(arms ? { arms } : {}),
				...(phone && !arms ? { holding: "phone" as const } : {}),
				...(jacket && jacket !== color ? { jacket } : {}),
				...(cap ? { cap } : {}),
			};
			const headY = yb - (yb - fanHeadY(fan, fpx)) * RAKE_TALL;
			// Now and then a home fan down low holds a sign up over his head
			// (painted once the rows behind him are: see below).
			if (homeFan && r < SIGN_ROWS && seatRng() < spec.stands.signShare) {
				signs.push({ x, top: headY - 0.55 * px - (standing ? 0.6 * px : 0) });
			}
			fan.fist = rng() < 0.05 && !standing && !fan.holding;
			if (
				clapRng() < CLAP_SHARE * clapShare(energy) &&
				clap &&
				homeFan &&
				!standing
			) {
				fan.holding = "clap";
				fan.fist = false;
			}
			drawFan(ctx, fan, fpx);
		}
		ctx.restore();
		// The aisles - a light on each step.
		ctx.fillStyle = "#2b2e35";
		for (let xf = A0; xf < A1; xf += aisle) {
			ctx.fillRect((xf - A0) * px, yb - ROW_FT * px, 2.4 * px, ROW_FT * px);
		}
		ctx.fillStyle = "rgba(255,214,140,0.55)";
		for (let xf = A0; xf < A1; xf += aisle) {
			ctx.fillRect((xf - A0 + 0.15) * px, yb - 0.35 * px, 0.35 * px, 0.2 * px);
		}
		// Down at their seats, in the shadow of the row in front.
		const low = ctx.createLinearGradient(0, yb - 1.2 * px, 0, yb);
		low.addColorStop(0, "rgba(0, 0, 0, 0)");
		low.addColorStop(1, "rgba(0, 0, 0, 0.42)");
		ctx.fillStyle = low;
		ctx.fillRect(0, yb - 1.2 * px, w, 1.2 * px);
	}
	// The signs held up: the D and the fence, in the home team's color.
	for (const { x, top } of signs) {
		const sw = 2.2 * px;
		const sh = 1.3 * px;
		const sx = x - sw / 2;
		const sy = top - sh;
		ctx.fillStyle = "#f4f4f2";
		ctx.fillRect(sx, sy, sw, sh);
		ctx.strokeStyle = "#1b1c20";
		ctx.lineWidth = Math.max(1, 0.08 * px);
		ctx.strokeRect(sx, sy, sw, sh);
		ctx.fillStyle = homeC[0]!;
		ctx.font = `900 ${Math.round(sh * 0.9)}px sans-serif`;
		ctx.textBaseline = "middle";
		ctx.fillText("D", sx + 0.12 * px, sy + sh / 2 + 0.05 * px);
		ctx.strokeStyle = homeC[0]!;
		ctx.lineWidth = Math.max(1, 0.12 * px);
		ctx.beginPath();
		for (let k = 0; k < 4; k++) {
			const fx = sx + sw * (0.52 + k * 0.13);
			ctx.moveTo(fx, sy + sh * 0.18);
			ctx.lineTo(fx, sy + sh * 0.86);
		}
		ctx.moveTo(sx + sw * 0.47, sy + sh * 0.45);
		ctx.lineTo(sx + sw * 0.93, sy + sh * 0.45);
		ctx.stroke();
	}
	// The tunnels in under the lower deck, at every other aisle (see
	// ArenaSpec.stands): a mouth a few rows up from the front, its walls in
	// shadow going in and the concourse lit at the far end of it, a glass
	// rail round its top and its section's number over it.
	const every = spec.stands.tunnelEvery;
	for (let k = 1, xf = A0 + aisle; xf < A1 - 4; k++, xf += aisle) {
		if (every <= 0 || k % every) {
			continue;
		}
		const x = (xf - A0 + 1.2 - TUNNEL_W / 2) * px;
		const top = h - (TUNNEL_ROWS[1] + 1) * ROW_FT * px;
		const tall = (TUNNEL_ROWS[1] - TUNNEL_ROWS[0] + 1) * ROW_FT * px;
		const tw = TUNNEL_W * px;
		const inside = ctx.createLinearGradient(0, top, 0, top + tall);
		inside.addColorStop(0, "#13110e");
		inside.addColorStop(1, "#2a231a");
		ctx.fillStyle = inside;
		ctx.fillRect(x, top, tw, tall);
		const ex = x + tw * 0.24;
		const ew = tw * 0.52;
		const et = top + tall * 0.32;
		const lit = ctx.createLinearGradient(0, et, 0, top + tall);
		lit.addColorStop(0, "#9a8566");
		lit.addColorStop(1, "#5c4d39");
		ctx.fillStyle = lit;
		ctx.fillRect(ex, et, ew, top + tall - et);
		ctx.fillStyle = "#fff0d2";
		ctx.fillRect(ex + ew * 0.3, et + 0.12 * px, ew * 0.4, 0.16 * px);
		ctx.fillStyle = "rgba(0, 0, 0, 0.5)";
		for (const [a, b] of [
			[x, ex],
			[x + tw, ex + ew],
		] as const) {
			ctx.beginPath();
			ctx.moveTo(a, top);
			ctx.lineTo(b, et);
			ctx.lineTo(b, top + tall);
			ctx.lineTo(a, top + tall);
			ctx.closePath();
			ctx.fill();
		}
		ctx.fillStyle = "rgba(190, 210, 235, 0.16)";
		ctx.fillRect(x - 0.4 * px, top - 1.0 * px, tw + 0.8 * px, 0.65 * px);
		ctx.fillStyle = "#3a3e47";
		ctx.fillRect(
			x - 0.4 * px,
			top - 0.35 * px,
			(TUNNEL_W + 0.8) * px,
			0.35 * px,
		);
		ctx.fillStyle = "#6b707a";
		ctx.fillRect(x - 0.4 * px, top - 1.05 * px, tw + 0.8 * px, 0.1 * px);
		const pw = 2.2 * px;
		ctx.fillStyle = "#0e0f12";
		ctx.fillRect(x + tw / 2 - pw / 2, top - 1.9 * px, pw, 0.75 * px);
		ctx.fillStyle = "#e8e8e4";
		ctx.font = `700 ${Math.max(5, Math.round(0.6 * px))}px sans-serif`;
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		ctx.fillText(
			String((end === undefined ? 10 : end === 0 ? 1 : 20) + k),
			x + tw / 2,
			top - 1.5 * px,
		);
		ctx.textAlign = "start";
	}
	// The light falls on the court: the upper deck fades into the dark.
	const dark = ctx.createLinearGradient(0, 0, 0, h);
	const bowl = spec.lighting.bowl;
	dark.addColorStop(0, `rgba(3,3,6,${Math.min(1, 0.88 * bowl)})`);
	dark.addColorStop(0.45, `rgba(3,3,6,${Math.min(1, 0.5 * bowl)})`);
	dark.addColorStop(1, `rgba(3,3,6,${Math.min(1, 0.12 * bowl)})`);
	ctx.fillStyle = dark;
	ctx.fillRect(0, 0, w, h);
	// The suites lit from inside, whatever the dark round them.
	ctx.globalCompositeOperation = "lighter";
	for (const rm of rooms) {
		const g = ctx.createLinearGradient(0, rm.y, 0, rm.y + rm.h);
		g.addColorStop(0, "rgba(118, 84, 46, 0.34)");
		g.addColorStop(1, "rgba(60, 40, 22, 0.1)");
		ctx.fillStyle = g;
		ctx.fillRect(rm.x, rm.y, rm.w, rm.h);
	}
	for (const gl of glows) {
		const g = ctx.createRadialGradient(gl.x, gl.y, 0, gl.x, gl.y, gl.r);
		g.addColorStop(0, "rgba(255, 222, 165, 0.6)");
		g.addColorStop(1, "rgba(255, 222, 165, 0)");
		ctx.fillStyle = g;
		ctx.fillRect(gl.x - gl.r, gl.y - gl.r, gl.r * 2, gl.r * 2);
	}
	ctx.globalCompositeOperation = "source-over";
	// Behind the baskets, the ribbon round the building between the two
	// levels of suites (along the side it is its own board: see RIBBON) -
	// the home team's name along it on its color.
	if (end !== undefined) {
		const top = h - (RIBBON_ROW + 1) * ROW_FT * px;
		const rh = ROW_FT * px;
		const band = ctx.createLinearGradient(0, top, 0, top + rh);
		band.addColorStop(0, shade(homeC[0]!, 0.12));
		band.addColorStop(1, shade(homeC[0]!, -0.25));
		ctx.fillStyle = band;
		ctx.fillRect(0, top + 0.12 * rh, w, 0.76 * rh);
		ctx.fillStyle = homeC[1]!;
		ctx.fillRect(0, top + 0.12 * rh, w, Math.max(1, 0.06 * rh));
		ctx.fillRect(0, top + 0.82 * rh, w, Math.max(1, 0.06 * rh));
		const name = (home?.name ?? home?.abbrev ?? "").toUpperCase();
		if (name) {
			ctx.fillStyle = inkOn(homeC[0]!);
			ctx.font = `900 ${Math.round(0.46 * rh)}px sans-serif`;
			ctx.textAlign = "center";
			ctx.textBaseline = "middle";
			for (let xf = 10; xf < A1 - A0; xf += 26) {
				ctx.fillText(name, xf * px, top + 0.52 * rh);
			}
			ctx.textAlign = "start";
		}
	}
	return canvas;
};

// ---- the LED boards --------------------------------------------------------

// What the boards can show: the team, a chant for the crowd, DEFENSE while
// the road team has it (blinking: two pictures), and a shout after a big
// play by the home side.
// THE SEATS ON THE FLOOR: rows of padded chairs behind each baseline, past
// the photographers - the back row up a step - either side of the
// scorer's table, between it and each bench, and all along the near
// sideline; the best seats in the building, every one taken
// (see ArenaSpec.courtside). Each of the people in them drawn once, sat in
// his chair, into one picture (see courtsideFor), and stood up in the world
// where he sits each frame, the size the camera has him there (see
// drawCourtside) - seen from anywhere, a person in a chair.
const CS_FRONT = 8;
// The stanchion's base behind each basket (see stanchion.py): how far back
// from the baseline it runs, and half its width - no seats in it.
const STANCHION_BACK = 11.6;
const STANCHION_HALF = 2.7;
const CS_ROW = 2.6;
const CS_STEP = 1.1;
// Along the baseline, and the aisles through them (feet across the floor).
const CS_Y0 = -3;
const CS_Y1 = COURT_H + 3;
const CS_AISLES = [8.5, COURT_H - 8.5];
// Beside the table: from the bench's end to the table's (the back row's
// chair clear of the wall behind it).
const CS_BESIDE_Y = BENCH_Y + 0.6;
const CS_BESIDE_W = TABLE_X0 - BENCH_END - 1.6;
// Along the near sideline, facing the benches: the front row this far off
// the floor (the middles of its seats), from the one baseline to past the
// other (feet along it), the aisles through them.
const CS_NEAR_Y = COURT_H + 6;
const CS_NEAR_X0 = -2;
const CS_NEAR_X1 = COURT_W + 2;
const CS_NEAR_AISLES = [19, COURT_W / 2, COURT_W - 19];
// Behind each bench, up a step: its second row - the assistants, the
// trainers, the video staff - so many places along it, this far back of the
// bench (feet), the step this high; and the two of those places a third of
// the way out from the table that its drinks coolers stand in.
const STAFF_N = 12;
const STAFF_Y = BENCH_Y - 2;
const STAFF_Z = 0.6;
const COOLER_AT = [7, 8];
// Waving his arms, each way this long (ms); clapping, hands together and
// apart.
const WAVE_MS = 260;
const CLAP_MS = 140;
// The nearest in front of the camera one is drawn (feet); and none this near
// a camera (along the floor) down this low among them - in a seat itself.
const NEAREST = 2.5;
export const COURTSIDE_NEAR = NEAREST;
const BY_CAMERA = 3;
const BY_LOW = 10;
// A chair is this wide, and a seat this high off the floor (feet); and each
// one's picture this big (feet), drawn this many px to the foot.
const CS_CHAIR = 2.05;
const CS_SEAT = 1.5;
const CS_CELL_W = 2.4;
const CS_CELL_H = 7.2;
const CS_PX = 12;
// (Space between the pictures, px - scaled down, none bleeds into the next.)
const CS_GAP = 3;
// The pictures of them: each in his chair - and on his feet, arms up, both
// ways he waves them.
type CourtsideAtlases = {
	atlas: PicCanvas;
	atlasUp: PicCanvas;
	atlasWave: PicCanvas;
	// On his feet, still: arms down (or hands on his head).
	atlasStill: PicCanvas;
	// Sat, his hands together at his chest - clapping.
	atlasClap: PicCanvas;
	// Each picture's cells this wide (feet), if not CS_CELL_W: the people
	// rendered in Blender, their arms out as wide as they wave them.
	cellW?: Record<CourtsideAtlas, number>;
};
type CourtsideAtlas = Exclude<keyof CourtsideAtlases, "cellW">;
const CS_KEYS = [
	"atlas",
	"atlasUp",
	"atlasWave",
	"atlasStill",
	"atlasClap",
] as const satisfies readonly CourtsideAtlas[];
// The people in them rendered in Blender (see courtsideFanSheet.ts): which
// of their cells is in each picture (from in front; "...Back" from behind),
// and this bright.
const CS_CELLS = {
	atlas: ["sat", "satPhone"],
	atlasClap: ["clap"],
	atlasUp: ["up", "wave", "upTowel", "waveTowel"],
	atlasWave: ["up", "wave", "upTowel", "waveTowel"],
	atlasStill: ["still"],
} as const satisfies Record<CourtsideAtlas, readonly string[]>;
const CS_LIGHT = 1.35;
export type Courtside = {
	cols: number;
	// Where each sits - his feet (or, with the chairs built, the middle of
	// his chair's seat) - the way he faces, and which picture is his;
	// whether he is for the home team; the end he is at (if behind a
	// basket); and how soon he is up when the building is (0 to 1, the first
	// up first).
	fans: {
		at: Pt3;
		face: Pt;
		cell: number;
		// (Along the near sideline: his picture from behind.)
		back?: number;
		home: boolean;
		end?: Side;
		rise: number;
	}[];
	// The steps the back rows are up on: each a box along the floor.
	steps: CourtsideStep[];
	// Each bench's drinks coolers, and the towels by the table.
	props: { at: Pt3; kind: "cooler" | "towels" }[];
	cooler: string;
	towels: string;
	// The chairs' color; the staff's behind each bench (the road team's, the
	// home team's).
	chair: string;
	staffChairs: [string, string];
	// The people in their chairs; and with no chairs in their pictures
	// (`bare`), for when the chairs are built in Blender (see gpu/props.ts):
	// each painted a little at a time between frames once it is wanted (on
	// a phone, all at once, most of a second - see slices.ts) and shown once
	// it is all painted. Whether there is one to show (asking for it -
	// `now`, there and then: under black, unseen, or the page's drawing - see
	// drawCourtside); what there is to show, if anything yet (the people
	// rendered in Blender, once their pictures are in - painted, till then);
	// and whether their pictures are still coming in.
	ready: (bare: boolean, now?: boolean) => boolean;
	pics: (bare: boolean) => CourtsideAtlases | undefined;
	coming: () => boolean;
	// Their pictures painted again, where what was painted was let go of
	// once the card had it (see letGo.ts) and is wanted where no card has
	// it - the page's own drawing, after the card is lost.
	again: (bare: boolean) => void;
	// The pictures drawn from (`bare`), painted again for the card at a
	// finer step of detail (see detail.ts).
	finer: (bare: boolean) => void;
	// The pictures drawn from, these (`bare`): those that will not be drawn
	// from any more let go of (see Courtside's using).
	using: (bare: boolean) => void;
	// Of those drawn from (`bare`), one not on the card yet, if any (see
	// gpu/scene.ts: sent ahead of the picture, and so let go of here).
	unsent: (bare: boolean) => PicCanvas | undefined;
	// All of its pictures let go of, the cards' copies too: the same people
	// painted again in the next one made, and its own in (see
	// lastCourtside).
	letGo: () => void;
};
type CourtsideStep = {
	x0: number;
	x1: number;
	y0: number;
	y1: number;
	z: number;
};
export type CourtsideSeat = {
	at: Pt3;
	face: Pt;
	end?: Side;
	staff?: Side;
	near?: true;
};
// Each seat on the floor - the middle of its seat (the floor under it), the
// way it faces (the court), the end it is at (behind a basket), the team
// whose staff sit in it (the second row behind a bench), whether it is along
// the near sideline (the last of them) - and the steps the back rows are up
// on. (props.py's courtside_seats has them the same: its chairs are built
// round these.)
export const courtsideSeats = (cs: {
	endRows: number;
	cornerRows: number;
	nearRows: number;
}): { seats: CourtsideSeat[]; steps: CourtsideStep[] } => {
	const seats: CourtsideSeat[] = [];
	const steps: CourtsideStep[] = [];
	for (const side of [0, 1] as const) {
		const s = side === 0 ? -1 : 1;
		const line = side === 0 ? 0 : COURT_W;
		for (let r = 0; r < cs.endRows; r++) {
			const x = line + s * (CS_FRONT + r * CS_ROW);
			if (r > 0) {
				const a = line + s * (CS_FRONT + (r - 0.5) * CS_ROW);
				const b = line + s * (CS_FRONT + (r + 0.5) * CS_ROW);
				steps.push({
					x0: Math.min(a, b),
					x1: Math.max(a, b),
					y0: CS_Y0,
					y1: CS_Y1,
					z: r * CS_STEP,
				});
			}
			for (
				let y = CS_Y0 + CS_CHAIR / 2 + (r % 2) * 0.5;
				y < CS_Y1;
				y += CS_CHAIR
			) {
				if (
					CS_AISLES.some((aisle) => Math.abs(y - aisle) < 1.4) ||
					(Math.abs(x - line) < STANCHION_BACK &&
						Math.abs(y - 25) < STANCHION_HALF + CS_CHAIR / 2)
				) {
					continue;
				}
				seats.push({
					at: { x, y, z: r * CS_STEP },
					face: { x: -s, y: 0 },
					end: side,
				});
			}
		}
		const x0 = side === 0 ? BENCH_END + 0.8 : TABLE_X1 + 0.8;
		for (let r = 0; r < cs.cornerRows; r++) {
			const y = CS_BESIDE_Y - r * CS_ROW;
			if (r > 0) {
				steps.push({
					x0,
					x1: x0 + CS_BESIDE_W,
					y0: y - CS_ROW / 2,
					y1: y + CS_ROW / 2,
					z: r * CS_STEP,
				});
			}
			// (Centred in the space, however many fit.)
			const n = Math.floor(CS_BESIDE_W / CS_CHAIR);
			const first = x0 + (CS_BESIDE_W - n * CS_CHAIR) / 2 + CS_CHAIR / 2;
			for (let x = first; x < x0 + CS_BESIDE_W; x += CS_CHAIR) {
				seats.push({ at: { x, y, z: r * CS_STEP }, face: { x: 0, y: 1 } });
			}
		}
	}
	// The assistants, the trainers, the video staff, behind their bench.
	for (const t of [0, 1] as const) {
		const x0 = benchStart(t) + 1.5;
		const x1 = benchStart(t) + BENCH_LEN - 1.5;
		steps.push({
			x0: benchStart(t),
			x1: benchStart(t) + BENCH_LEN,
			y0: STAFF_Y - 1.1,
			y1: STAFF_Y + 1.1,
			z: STAFF_Z,
		});
		for (let k = 0; k < STAFF_N; k++) {
			if (COOLER_AT.includes(t === 0 ? k : STAFF_N - 1 - k)) {
				continue;
			}
			seats.push({
				at: {
					x: x0 + ((x1 - x0) * k) / (STAFF_N - 1),
					y: STAFF_Y,
					z: STAFF_Z,
				},
				face: { x: 0, y: 1 },
				staff: t,
			});
		}
	}
	// All along the near sideline, the back row up a step.
	for (let r = 0; r < cs.nearRows; r++) {
		const y = CS_NEAR_Y + r * CS_ROW;
		if (r > 0) {
			steps.push({
				x0: CS_NEAR_X0,
				x1: CS_NEAR_X1,
				y0: y - CS_ROW / 2,
				y1: y + CS_ROW / 2,
				z: r * CS_STEP,
			});
		}
		for (
			let x = CS_NEAR_X0 + CS_CHAIR / 2 + (r % 2) * 0.5;
			x < CS_NEAR_X1;
			x += CS_CHAIR
		) {
			if (CS_NEAR_AISLES.some((aisle) => Math.abs(x - aisle) < 1.4)) {
				continue;
			}
			seats.push({
				at: { x, y, z: r * CS_STEP },
				face: { x: 0, y: -1 },
				near: true,
			});
		}
	}
	return { seats, steps };
};
// With the chairs built: how far in front of the middle of its seat each
// one's feet are; how high its seat is (feet - props.py's SEAT_Z); and the
// box round it (across, out its front and back from the middle, its top),
// none of which is in front of him.
const BUILT_FEET = 0.85;
// (From behind: his back this far behind the middle of its seat - in front
// of its own back.)
const BUILT_BACK = 0.3;
const BUILT_SEAT = 1.45;
const BUILT_BOX = { half: 0.76, front: 0.75, back: -1.05, top: 3.4 };
// The last seats on the floor made - whose, and what of them is painted:
// the building painted again (the crowd's faces in - see Court3D.tsx), the
// same people in the same seats, shown as they were painted till they are
// painted again. (Not kept for it once the game is gone.)
// (And, once the new ones' own are in, the old ones' let go of, the card's
// copies with them: drawn from no more - see letGo.ts letGoOfCards. Kept
// on the card all game till 2026-12-07, never drawn: 33 MB.)
let lastCourtside:
	| {
			key: string;
			pics: WeakRef<(bare: boolean) => CourtsideAtlases | undefined>;
			letGo: WeakRef<() => void>;
	  }
	| undefined;
export const courtsideFor = (
	home: ArenaTeam | undefined,
	away: ArenaTeam | undefined,
	spec: ArenaSpec,
	faces?: CrowdFace[],
): Courtside => {
	const cs = spec.courtside;
	const { seats, steps } = courtsideSeats(cs);
	const at = seats.map((s) => s.at);
	// The assistants, the trainers, the video staff - in the team's polo or
	// black, a tablet in hand now and then.
	const staffOf = seats.map((s) => s.staff);
	// Each one's picture: his chair, his legs down to his shoes, him (or,
	// bare, no chair: it is built).
	const cols = 16;
	const cw = Math.round(CS_CELL_W * CS_PX);
	const ch = Math.round(CS_CELL_H * CS_PX);
	// (Each along the near sideline twice: from the front, and from behind -
	// after all the rest.)
	const nearN = seats.filter((s) => s.near).length;
	const sheet = () => {
		const c = makeCanvas();
		c.width = cols * (cw + CS_GAP);
		c.height = Math.ceil((at.length + nearN) / cols) * (ch + CS_GAP);
		cardOnlyOnceSent(c);
		return c;
	};
	const cells: ((bare: boolean, a: CourtsideAtlases) => void)[] = [];
	// (A little at a time: see slices.ts.)
	const paintSteps = function* (
		bare: boolean,
	): Generator<unknown, CourtsideAtlases, void> {
		const a: CourtsideAtlases = {
			atlas: sheet(),
			atlasUp: sheet(),
			atlasWave: sheet(),
			atlasStill: sheet(),
			atlasClap: sheet(),
		};
		for (const cell of cells) {
			cell(bare, a);
			yield;
		}
		return a;
	};
	const homes: boolean[] = [];
	const rng = makeCourtRng(
		`courtside|${home?.abbrev ?? home?.name ?? ""}|${away?.abbrev ?? away?.name ?? ""}`,
	);
	// (Who each is among the people rendered in Blender, decided apart from
	// all the rest.)
	const realRng = makeCourtRng(
		`courtside real|${home?.abbrev ?? home?.name ?? ""}|${away?.abbrev ?? away?.name ?? ""}`,
	);
	const reals: {
		cell: number;
		back: number;
		chair: string;
		model: number;
		colors: Record<(typeof FAN_PARTS)[number], string>;
		phone: boolean;
		arms: 1 | 2;
		towel: boolean;
	}[] = [];
	// (Let go of once this has read them: see fanPictures.ts. And asked for
	// only once they are to be drawn - not at a step of detail that paints
	// the crowd: three pictures of 2048 x 1125, 26 MB of a phone's page
	// through its plain start, never read there. See askSheet.)
	const reader = {};
	let sheetWanted = false;
	const askSheet = () => {
		if (!sheetWanted && !paintedFansAsked()) {
			sheetWanted = true;
			sheetAsked("courtside", COURTSIDE_SHEET, reader);
		}
	};
	askSheet();
	const rngNear = makeCourtRng(
		`courtside near|${home?.abbrev ?? home?.name ?? ""}|${away?.abbrev ?? away?.name ?? ""}`,
	);
	const homeC = [teamColor(home, 0, "#8c1d40"), teamColor(home, 1, "#f2c14e")];
	const skins = SKINS;
	const px = CS_PX;
	let backs = 0;
	at.forEach((_, i) => {
		// (Those along the near sideline from a draw of their own: the rest
		// the same people they were before there were any there.)
		const near = seats[i]!.near === true;
		const R = near ? rngNear : rng;
		const pk = <T>(a: readonly T[]): T => a[Math.floor(R() * a.length)]!;
		const staff = staffOf[i];
		const crew = staff === undefined ? undefined : staff === 0 ? away : home;
		const chair =
			staff === undefined
				? cs.chair
				: shade(teamColor(crew, 0, "#2d3a55"), -0.3);
		const team = staff === undefined ? R() < cs.homeShare : staff === 1;
		const jersey = staff === undefined && team && R() < cs.jerseyShare;
		const color =
			staff !== undefined
				? R() < 0.65
					? teamColor(crew, 0, "#2d3a55")
					: "#16171b"
				: team
					? pk(homeC)
					: pk(COURTSIDE_DRESS);
		const face = faces && faces.length > 0 ? pk(faces) : undefined;
		const skin = face?.skin ?? pk(skins);
		const pants = pk(PANTS);
		const shoes = R() < 0.5 ? "#f2f2f2" : "#1a1a1d";
		const bodyW = (1.3 + R() * 0.3) * px;
		const number = jersey ? Math.floor(R() * 40) : undefined;
		const hold = R();
		const holding =
			hold < (staff === undefined ? 0.16 : 0.3)
				? ("phone" as const)
				: hold < 0.28 && staff === undefined
					? ("drink" as const)
					: undefined;
		homes.push(team);
		// On his feet: in front of his chair, legs straight, arms up - a
		// towel going, some of the home fans - and waving them, the other
		// way.
		const arms = R() < 0.5 ? 1 : 2;
		const reach = 1.2 + R() * 0.4;
		const towel = team && R() < 0.3;
		// Seen from behind (along the near sideline, from the broadcast's
		// camera up in the stands over them): his hair, the back of his
		// shirt - and the chair's back in front of him.
		const hair = near ? (face ? hairOf(face) : pk(HAIRS)) : undefined;
		const backCell = near ? at.length + backs++ : -1;
		const paintCell = (
			bare: boolean,
			a: CourtsideAtlases,
			cell: number,
			behind: boolean,
		) => {
			const ox = (cell % cols) * (cw + CS_GAP);
			const oy = Math.floor(cell / cols) * (ch + CS_GAP);
			const x = ox + cw / 2;
			const floor = oy + ch;
			const draw = (g: PicPen, f: Fan) =>
				behind ? drawFanBack(g, f, px, hair) : drawFan(g, f, px);
			// (Bare, sat as high as the built chair's seat.)
			const yb = floor - (bare ? BUILT_SEAT : CS_SEAT - 0.5) * px;
			// (From behind, up to his shoulders, sat in it.)
			const back = (g: PicPen, low = false) => {
				g.fillStyle = chair;
				g.beginPath();
				g.roundRect(
					x - 0.85 * px,
					yb - (low ? 1.7 : 2.25) * px,
					1.7 * px,
					(low ? 1.35 : 1.9) * px,
					0.3 * px,
				);
				g.fill();
			};
			// Sat in his chair - and clapping (see drawCourtside).
			const seated = (g: PicPen, f: Fan) => {
				if (behind) {
					draw(g, f);
					if (!bare) {
						back(g, true);
					}
					return;
				}
				if (!bare) {
					back(g);
					g.fillStyle = shade(cs.chair, -0.4);
					g.fillRect(
						x - 0.75 * px,
						yb - 0.4 * px,
						0.12 * px,
						floor - yb + 0.4 * px,
					);
					g.fillRect(
						x + 0.63 * px,
						yb - 0.4 * px,
						0.12 * px,
						floor - yb + 0.4 * px,
					);
				}
				for (const side of [-1, 1]) {
					g.fillStyle = pants;
					g.fillRect(
						x + side * 0.08 * px - (side < 0 ? 0.42 * px : 0),
						yb - 0.5 * px,
						0.42 * px,
						floor - yb + 0.3 * px,
					);
					g.fillStyle = shoes;
					g.beginPath();
					g.ellipse(
						x + side * 0.3 * px,
						floor - 0.14 * px,
						0.28 * px,
						0.14 * px,
						0,
						0,
						Math.PI * 2,
					);
					g.fill();
				}
				draw(g, f);
			};
			const fan: Fan = {
				x,
				yb,
				bodyW,
				color,
				skin,
				...(face ? { face } : {}),
				pants,
				...(number === undefined ? {} : { number }),
				...(holding ? { holding } : {}),
			};
			seated(pen2d(a.atlas)!, fan);
			seated(pen2d(a.atlasClap)!, { ...fan, holding: "clap" });
			for (const [pic, n] of [
				[a.atlasUp, arms],
				[a.atlasWave, 3 - arms],
				[a.atlasStill, 0],
			] as const) {
				const g = pen2d(pic)!;
				if (!bare && !behind) {
					back(g);
				}
				const hips = floor - 3.05 * px;
				for (const side of [-1, 1]) {
					g.fillStyle = pants;
					g.fillRect(
						x + side * 0.06 * px - (side < 0 ? 0.4 * px : 0),
						hips - 0.1 * px,
						0.4 * px,
						floor - hips,
					);
					g.fillStyle = shoes;
					g.beginPath();
					g.ellipse(
						x + side * 0.26 * px,
						floor - 0.14 * px,
						0.28 * px,
						0.14 * px,
						0,
						0,
						Math.PI * 2,
					);
					g.fill();
				}
				draw(g, {
					...fan,
					holding: undefined,
					yb: floor - 2 * px,
					...(n === 0
						? { stood: i % 4 === 0 ? ("head" as const) : ("down" as const) }
						: {
								arms: {
									up: n as 1 | 2,
									reach,
									...(towel ? { towel: "#f4f4f2" } : {}),
								},
							}),
				});
				if (!bare && behind) {
					back(g);
				}
			}
		};
		cells.push((bare, a) => {
			paintCell(bare, a, i, false);
			if (near) {
				paintCell(bare, a, backCell, true);
			}
		});
		// As one of the people rendered in Blender: the staff in a polo, a
		// fan in his jersey, or out for the night - a shirt, a jacket, a
		// suit.
		const female = face?.female ?? realRng() < 0.35;
		const dress = realRng();
		const outfit =
			staff !== undefined
				? "tee"
				: jersey
					? "jersey"
					: dress < 0.45
						? "tee"
						: dress < 0.75
							? "zip"
							: "suit";
		const cap = staff === undefined && realRng() < 0.06;
		reals.push({
			cell: i,
			back: backCell,
			chair,
			model: fanModelOf({ kid: false, female, outfit, cap }, realRng()),
			colors: {
				skin,
				top: color,
				top2:
					outfit === "jersey"
						? color === homeC[0]
							? homeC[1]!
							: homeC[0]!
						: outfit === "zip"
							? "#e8e6e0"
							: "#ededed",
				pants,
				hair: fanHair(realRng(), female, false),
				shoes: FAN_SHOES[Math.floor(realRng() * FAN_SHOES.length)]!,
				cap: team ? homeC[0]! : "#1c1f26",
				extra: towel ? "#f4f4f2" : "#141518",
			},
			phone: holding === "phone",
			arms: arms as 1 | 2,
			towel,
		});
	});
	// Them all as the people rendered in Blender, once their pictures are
	// in (each in his chair - or, bare, in front of the chair built for him -
	// from in front, and along the near sideline from behind too).
	// (A little at a time too - painted as before if their pictures can't
	// be read.)
	const paint3dSteps = function* (
		bare: boolean,
	): Generator<unknown, CourtsideAtlases, void> {
		const px3 = yield* sheetPixelSteps("courtside", COURTSIDE_SHEET, reader);
		if (!px3) {
			return yield* paintSteps(bare);
		}
		const sheetCell = (name: string) =>
			COURTSIDE_SHEET.cells.find((c) => c.cell === name);
		const scale = CS_PX / COURTSIDE_SHEET.px;
		const keys = Object.keys(CS_CELLS) as CourtsideAtlas[];
		const cellW = Object.fromEntries(
			keys.map((key) => [
				key,
				Math.max(
					CS_CELL_W,
					...CS_CELLS[key].flatMap((n) =>
						[n, `${n}Back`].map((m) => sheetCell(m)?.w ?? 0),
					),
				),
			]),
		) as Record<CourtsideAtlas, number>;
		const rows = Math.ceil((at.length + nearN) / cols);
		const canvases = Object.fromEntries(
			keys.map((key) => {
				const c = makeCanvas();
				c.width = cols * (Math.round(cellW[key] * CS_PX) + CS_GAP);
				c.height = rows * (ch + CS_GAP);
				cardOnlyOnceSent(c);
				return [key, c];
			}),
		) as Record<CourtsideAtlas, PicCanvas>;
		const scratch = makeCanvas();
		const sg = pen2d(scratch)!;
		const one = (
			key: CourtsideAtlas,
			cell: number,
			name: string,
			r: (typeof reals)[number],
			behind: boolean,
		) => {
			const pic = fanPicture(
				px3,
				COURTSIDE_SHEET,
				behind ? `${name}Back` : name,
				r.model,
				r.colors,
				CS_LIGHT,
			);
			if (!pic) {
				return;
			}
			const cw3 = Math.round(cellW[key] * CS_PX);
			const g = pen2d(canvases[key])!;
			const ox = (cell % cols) * (cw3 + CS_GAP);
			const oy = Math.floor(cell / cols) * (ch + CS_GAP);
			const x = ox + cw3 / 2;
			const floor = oy + ch;
			// (His chair's back, painted, where it isn't built: behind him
			// seen from in front, in front of him from behind.)
			const sat = key === "atlas" || key === "atlasClap";
			const chairBack = () => {
				const seat = floor - BUILT_SEAT * px;
				g.fillStyle = r.chair;
				g.beginPath();
				g.roundRect(
					x - 0.85 * px,
					seat - (behind && sat ? 1.7 : 2.25) * px,
					1.7 * px,
					(behind && sat ? 1.35 : 1.9) * px,
					0.3 * px,
				);
				g.fill();
			};
			if (!bare && !behind) {
				chairBack();
			}
			scratch.width = pic.width;
			scratch.height = pic.height;
			sg.putImageData(pic, 0, 0);
			const w = pic.width * scale;
			const h = pic.height * scale;
			g.drawImage(scratch, x - w / 2, floor - h, w, h);
			if (!bare && behind) {
				chairBack();
			}
		};
		for (const r of reals) {
			const up = r.towel ? ["upTowel", "waveTowel"] : ["up", "wave"];
			const named: Record<CourtsideAtlas, string> = {
				atlas: r.phone ? "satPhone" : "sat",
				atlasClap: "clap",
				atlasUp: up[r.arms - 1]!,
				atlasWave: up[2 - r.arms]!,
				atlasStill: "still",
			};
			for (const key of keys) {
				one(key, r.cell, named[key], r, false);
				yield;
				if (r.back >= 0) {
					one(key, r.back, named[key], r, true);
					yield;
				}
			}
		}
		return { ...canvases, cellW };
	};
	// (Painted; rendered in Blender - each in their chairs, and bare.)
	const painted = [false, true].map((bare) => sliced(() => paintSteps(bare)));
	const rendered = [false, true].map((bare) =>
		sliced(() => paint3dSteps(bare)),
	);
	const again = (bare: boolean) => {
		const i = bare ? 1 : 0;
		const gone = (a: CourtsideAtlases | undefined) =>
			!!a && !CS_KEYS.every((key) => drawable(a[key]));
		if (gone(painted[i]!.made())) {
			painted[i] = sliced(() => paintSteps(bare));
		}
		if (gone(rendered[i]!.made())) {
			rendered[i] = sliced(() => paint3dSteps(bare));
		}
	};
	// THOSE NOT DRAWN FROM ANY MORE, LET GO OF: with the chairs built (`bare`
	// in use for good - see drawCourtside), the people in their chairs; and
	// once the people rendered in Blender are in, those painted till then.
	// Each a set of five pictures, 23 MB on a phone - only let go of once
	// sent to the card (see letGo.ts), and never sent: kept all game, as a
	// game began, while a phone is shortest of memory. (Wanted again after
	// all - the card lost, say - painted again: see `ready`.)
	const letGoSet = (a: CourtsideAtlases | undefined) => {
		for (const key of a ? CS_KEYS : []) {
			letGoOfCards(a![key]);
			a![key].width = 0;
			a![key].height = 0;
		}
	};
	// A FINER STEP OF DETAIL (see detail.ts): the set drawn from (`bare`) -
	// sent the card coarser, and let go of by the page since (see
	// letGo.ts) - painted again, to be sent at the step it is on now; the
	// card's copy of the one before drawn from till then, and let go of
	// once it is.
	const finer = (bare: boolean) => {
		const i = bare ? 1 : 0;
		const shown = wanted(bare);
		const was = shown.made();
		if (!was || CS_KEYS.every((key) => drawable(was[key]))) {
			return;
		}
		const all = shown === painted[i] ? painted : rendered;
		const steps = all === painted ? paintSteps : paint3dSteps;
		const next = sliced(() => steps(bare));
		let gone = false;
		const done = (made: CourtsideAtlases | undefined) => {
			if (!made) {
				return was;
			}
			if (!gone) {
				gone = true;
				letGoSet(was);
			}
			return made;
		};
		all[i] = {
			ask: (now) => done(next.ask(now)),
			made: () => done(next.made()),
		};
	};
	const using = (bare: boolean) => {
		const i = bare ? 1 : 0;
		const inUse = wanted(bare).made();
		if (!inUse) {
			return;
		}
		if (bare) {
			for (const [all, steps] of [
				[painted, paintSteps],
				[rendered, paint3dSteps],
			] as const) {
				const other = all[0]!.made();
				if (other && other !== inUse) {
					letGoSet(other);
					all[0] = sliced(() => steps(false));
				}
			}
		}
		const fill = painted[i]!.made();
		if (fill && fill !== inUse && inUse === rendered[i]!.made()) {
			letGoSet(fill);
			painted[i] = sliced(() => paintSteps(bare));
		}
	};
	const coming = () => {
		if (paintedFansAsked()) {
			return false;
		}
		askSheet();
		return !sheetIn("courtside", COURTSIDE_SHEET);
	};
	// (Rendered, once they are - their pictures let go of after: see
	// fanPictures.ts. Rendered already: drawn at any step, the painted not
	// made in their place - see fanPictures.ts paintedFansForced.)
	const wanted = (bare: boolean) => {
		const i = bare ? 1 : 0;
		if (rendered[i]!.made() !== undefined && !paintedFansForced()) {
			return rendered[i]!;
		}
		return paintedFansAsked() || coming() ? painted[i]! : rendered[i]!;
	};
	const key = `${home?.abbrev ?? home?.name ?? ""}|${away?.abbrev ?? away?.name ?? ""}|${at.length}|${nearN}`;
	let before =
		lastCourtside?.key === key ? lastCourtside.pics.deref() : undefined;
	let beforeGo =
		lastCourtside?.key === key ? lastCourtside.letGo.deref() : undefined;
	const pics = (bare: boolean) => {
		const own =
			wanted(bare).made() ??
			rendered[bare ? 1 : 0]!.made() ??
			painted[bare ? 1 : 0]!.made();
		if (own) {
			before = undefined;
			beforeGo?.();
			beforeGo = undefined;
		}
		return own ?? before?.(bare);
	};
	// (All of these let go of: painted again, with the people in.)
	const letGoAll = () => {
		for (const set of [...painted, ...rendered]) {
			letGoSet(set.made());
		}
	};
	lastCourtside = {
		key,
		pics: new WeakRef(pics),
		letGo: new WeakRef(letGoAll),
	};
	// Each bench's two coolers, side by side in its second row; the towels,
	// a stack on the floor at each end of the table.
	const props: Courtside["props"] = [];
	for (const t of [0, 1] as const) {
		const x0 = benchStart(t) + 1.5;
		const x1 = benchStart(t) + BENCH_LEN - 1.5;
		const slot = (k: number) =>
			x0 + ((x1 - x0) * (t === 0 ? k : STAFF_N - 1 - k)) / (STAFF_N - 1);
		const mid = (slot(COOLER_AT[0]!) + slot(COOLER_AT[1]!)) / 2;
		for (const side of [-1, 1]) {
			props.push({
				at: { x: mid + side * (COOLER_W / 2 + 0.06), y: STAFF_Y, z: STAFF_Z },
				kind: "cooler",
			});
		}
		props.push({
			at: { x: t === 0 ? TABLE_X0 - 0.75 : TABLE_X1 + 0.75, y: -5.9, z: 0 },
			kind: "towels",
		});
	}
	let back = at.length;
	return {
		cols,
		fans: seats.map((seat, cell) => ({
			at: seat.at,
			face: seat.face,
			cell,
			...(seat.near ? { back: back++ } : {}),
			home: homes[cell]!,
			...(seat.end === undefined ? {} : { end: seat.end }),
			rise: (seat.near ? rngNear : rng)(),
		})),
		steps,
		props,
		cooler: spec.bench.cooler,
		towels: spec.bench.towels,
		chair: cs.chair,
		staffChairs: [away, home].map((t) =>
			shade(teamColor(t, 0, "#2d3a55"), -0.3),
		) as [string, string],
		// (Not there and then while their pictures are still coming in:
		// painted only to be painted again.)
		ready: (bare, now = false) =>
			wanted(bare).ask(now && !coming()) !== undefined || !!pics(bare),
		pics,
		coming,
		again,
		finer,
		using,
		letGo: letGoAll,
		unsent: (bare) => {
			const a = wanted(bare).made();
			const key = a ? CS_KEYS.find((k) => drawable(a[k])) : undefined;
			return key ? a![key] : undefined;
		},
	};
};
// A cooler on its stand (feet): a drum this wide and tall, its white lid,
// a stack of cups on top; towels, a pile this wide and high.
const COOLER_W = 1.25;
const COOLER_H = 1.55;
const STAND_H = 1.0;
const TOWELS_W = 1.6;
const TOWELS_H = 0.6;
const paintProp = (
	ctx: PicPen,
	c: Courtside,
	kind: Courtside["props"][number]["kind"],
	// Its foot on the picture, and px to the foot there.
	q: { x: number; y: number },
	k: number,
) => {
	if (kind === "towels") {
		ctx.fillStyle = shade(c.towels, -0.12);
		ctx.beginPath();
		ctx.roundRect(
			q.x - (TOWELS_W / 2) * k,
			q.y - TOWELS_H * k,
			TOWELS_W * k,
			TOWELS_H * k,
			0.12 * k,
		);
		ctx.fill();
		ctx.fillStyle = c.towels;
		for (let i = 0; i < 3; i++) {
			ctx.fillRect(
				q.x - (TOWELS_W / 2 - 0.05) * k,
				q.y - (TOWELS_H - 0.04 - i * 0.19) * k,
				(TOWELS_W - 0.1) * k,
				0.12 * k,
			);
		}
		return;
	}
	// The stand: a dark frame.
	ctx.fillStyle = "#1c1d22";
	ctx.fillRect(q.x - 0.55 * k, q.y - STAND_H * k, 1.1 * k, STAND_H * k);
	const top = q.y - (STAND_H + COOLER_H) * k;
	const g = ctx.createLinearGradient(
		q.x - (COOLER_W / 2) * k,
		0,
		q.x + (COOLER_W / 2) * k,
		0,
	);
	g.addColorStop(0, shade(c.cooler, -0.25));
	g.addColorStop(0.45, shade(c.cooler, 0.12));
	g.addColorStop(1, shade(c.cooler, -0.3));
	ctx.fillStyle = g;
	ctx.beginPath();
	ctx.roundRect(
		q.x - (COOLER_W / 2) * k,
		top,
		COOLER_W * k,
		COOLER_H * k,
		0.12 * k,
	);
	ctx.fill();
	// Its lid, its tap, the cups on top.
	ctx.fillStyle = "#f2f2f0";
	ctx.fillRect(
		q.x - (COOLER_W / 2 + 0.03) * k,
		top - 0.12 * k,
		(COOLER_W + 0.06) * k,
		0.2 * k,
	);
	ctx.fillStyle = "#e9e9e6";
	ctx.fillRect(q.x - 0.13 * k, top - 0.7 * k, 0.26 * k, 0.58 * k);
	ctx.fillStyle = "#1c1d22";
	ctx.fillRect(q.x - 0.06 * k, top + (COOLER_H - 0.38) * k, 0.12 * k, 0.16 * k);
};
// Each, painted once for each bench's colors at so many px to the foot - the
// next power of 2 up from what it is drawn at, so never blown up: as wide and
// tall as this round its foot (feet).
const PROP_W = 2;
const PROP_H = 3.4;
const propPics = new WeakMap<Courtside, Map<string, PicCanvas>>();
const propPicture = (
	c: Courtside,
	kind: Courtside["props"][number]["kind"],
	k: number,
): PicCanvas | undefined => {
	const px = 2 ** Math.min(9, Math.max(3, Math.ceil(Math.log2(k))));
	let m = propPics.get(c);
	if (!m) {
		m = new Map();
		propPics.set(c, m);
	}
	const key = `${kind} ${px}`;
	let cv = m.get(key);
	if (!cv) {
		if (!canvasHere()) {
			return undefined;
		}
		cv = makeCanvas();
		cv.width = Math.ceil(PROP_W * px);
		cv.height = Math.ceil(PROP_H * px);
		const g = pen2d(cv);
		if (!g) {
			return undefined;
		}
		paintProp(g, c, kind, { x: cv.width / 2, y: cv.height }, px);
		m.set(key, cv);
	}
	return cv;
};
// The nearest any of a built chair is to the camera (its corners'): the
// person in it drawn nearer still, so none of it is in front of him.
const chairDepth = (cam: Camera, f: Courtside["fans"][number]): number => {
	const { half, front, back, top } = BUILT_BOX;
	let d = Number.POSITIVE_INFINITY;
	for (const a of [-half, half]) {
		for (const b of [front, back]) {
			for (const z of [0, top]) {
				d = Math.min(
					d,
					depthOf(cam, {
						x: f.at.x + f.face.y * a + f.face.x * b,
						y: f.at.y - f.face.x * a + f.face.y * b,
						z: f.at.z + z,
					}),
				);
			}
		}
	}
	return d;
};
// The way a courtside fan is, at his own pace (as bowlGl.ts FAN_POSE has the
// bowl's): his end's crowd as it was however quick he is, up if he is keen
// enough, waving and clapping on his own clock (`hand`: his team just
// scored).
const courtsideFanWay = (
	f: Courtside["fans"][number],
	lag: Float32Array,
	now: number,
	hand: boolean,
) => {
	const [quick, u, when, more] = seatUnits(f.cell);
	const pace = fanPaceOf(u);
	const block = f.end === undefined ? 0 : 1 + f.end;
	const i = (block * CROWD_LAG_N + fanLagOf(quick)) * 4;
	const arms = Math.round(lag[i + 1]!);
	const stood = f.rise < lag[i]! * (f.home ? 0.95 : 0.4);
	const waving = wavingAt(arms, now / 1000, pace, when, more);
	const beat = (now / 1000) * pace * FAN_PACE.clapHz + when;
	return {
		stood,
		waving,
		still: !waving && (arms === 4 || arms === -1),
		clapped: hand && beat - Math.floor(beat) < 0.5,
	};
};
// Each frame: the steps, then the people - the furthest first.
// (`up`: how far up the building is - this end of it, or the side - 0 to
// 1: the home fans up first, most of them by the time it is all the way;
// the rest, some.)
export const drawCourtside = (
	pr: Painter,
	cam: Camera,
	c: Courtside,
	up: (end: Side | undefined) => number = () => 0,
	// Waving them, the time (ms) to wave them by.
	wave: (end: Side | undefined) => boolean = () => false,
	now = 0,
	// Sat clapping: the home fans, or the visitors' (a basket by their team).
	clapping: (home: boolean) => boolean = () => false,
	// Up and still, arms down (see the crowd's `still`).
	still: (end: Side | undefined) => boolean = () => false,
	// The chairs, the steps, the coolers and the towels built in Blender and
	// drawn already (see gpu/props.ts): the people alone, each in front of
	// his chair.
	built = false,
	// (The people painted there and then if they are not yet: under black,
	// unseen, or as the page's drawing always has - or nobody till they are:
	// see Courtside.ready.)
	paintNow = true,
	// The crowd a moment ago, and before that (see scene.ts crowdLagAt):
	// each of them up, waving and clapping at his own pace, as the bowl's
	// fans are.
	lag?: Float32Array,
) => {
	c.ready(built, paintNow);
	const pics = c.pics(built);
	if (pics) {
		c.using(built);
	}
	const ch = Math.round(CS_CELL_H * CS_PX);
	// (The people and the things at the benches, the furthest first.)
	const placed: {
		d: number;
		x: number;
		y: number;
		k: number;
		cell: number;
		stood?: boolean;
		waving?: boolean;
		still?: boolean;
		clapped?: boolean;
		prop?: Courtside["props"][number];
	}[] = [];
	// (Not one at the camera, or behind it - a replay's from among them -
	// nor right by one down among them.)
	const low = cam.pos.z < BY_LOW;
	for (const f of pics ? c.fans : []) {
		if (
			depthOf(cam, f.at) < NEAREST ||
			(low && Math.hypot(f.at.x - cam.pos.x, f.at.y - cam.pos.y) < BY_CAMERA)
		) {
			continue;
		}
		// Seen from behind, he sits back in his chair, its back in front of
		// him; from in front, his feet out in front of it, him in front of
		// all of it.
		const behind =
			f.back !== undefined &&
			(cam.pos.x - f.at.x) * f.face.x + (cam.pos.y - f.at.y) * f.face.y < 0;
		const out = behind ? -BUILT_BACK : BUILT_FEET;
		const p = project(
			cam,
			built
				? {
						x: f.at.x + f.face.x * out,
						y: f.at.y + f.face.y * out,
						z: f.at.z,
					}
				: f.at,
		);
		const w = CS_CELL_W * p.k;
		const h = CS_CELL_H * p.k;
		if (p.x + w < 0 || p.x - w > cam.viewW || p.y < 0 || p.y - h > cam.viewH) {
			continue;
		}
		const way = lag
			? courtsideFanWay(f, lag, now, clapping(f.home))
			: {
					stood: f.rise < up(f.end) * (f.home ? 0.95 : 0.4),
					waving:
						wave(f.end) && Math.floor(now / WAVE_MS + f.rise * 7) % 2 === 1,
					still: still(f.end),
					clapped:
						clapping(f.home) &&
						Math.floor(now / CLAP_MS + f.rise * 5) % 2 === 1,
				};
		placed.push({
			d:
				built && !behind
					? Math.min(p.depth, chairDepth(cam, f) - 0.05)
					: p.depth,
			x: p.x,
			y: p.y,
			k: p.k,
			cell: behind ? f.back! : f.cell,
			...way,
		});
	}
	for (const p of built ? [] : c.props) {
		if (depthOf(cam, p.at) < NEAREST) {
			continue;
		}
		const q = project(cam, p.at);
		placed.push({ d: q.depth, x: q.x, y: q.y, k: q.k, cell: -1, prop: p });
	}
	placed.sort((a, b) => b.d - a.d);
	// (Each step a box: its top and its sides, dark.)
	for (const s of built ? [] : c.steps) {
		if (
			[s.x0, s.x1].some((x) =>
				[s.y0, s.y1].some((y) => depthOf(cam, { x, y, z: 0 }) < NEAREST),
			)
		) {
			continue;
		}
		const top: [number, number][] = [
			[s.x0, s.y0],
			[s.x1, s.y0],
			[s.x1, s.y1],
			[s.x0, s.y1],
		];
		for (let i = 0; i < 4; i++) {
			const a = top[i]!;
			const b = top[(i + 1) % 4]!;
			pr.poly(
				[
					{ x: a[0], y: a[1], z: 0 },
					{ x: b[0], y: b[1], z: 0 },
					{ x: b[0], y: b[1], z: s.z },
					{ x: a[0], y: a[1], z: s.z },
				],
				STEP,
			);
		}
		pr.poly(
			top.map(([x, y]) => ({ x, y, z: s.z })),
			STEP,
		);
	}
	for (const q of placed) {
		if (q.prop) {
			const k = q.k;
			const pic = propPicture(c, q.prop.kind, k);
			if (
				!pic ||
				q.x < -4 * k ||
				q.x > cam.viewW + 4 * k ||
				q.y < 0 ||
				q.y > cam.viewH + 6 * k
			) {
				continue;
			}
			pr.sprite(
				pic,
				0,
				0,
				pic.width,
				pic.height,
				q.x - (PROP_W / 2) * k,
				q.y - PROP_H * k,
				PROP_W * k,
				PROP_H * k,
				q.d,
			);
			continue;
		}
		if (!pics) {
			continue;
		}
		const key: CourtsideAtlas = q.stood
			? q.waving
				? "atlasWave"
				: q.still
					? "atlasStill"
					: "atlasUp"
			: q.clapped
				? "atlasClap"
				: "atlas";
		if (!pr.has(pics[key])) {
			c.again(built);
			continue;
		}
		const wide = pics.cellW?.[key] ?? CS_CELL_W;
		const cwHere = Math.round(wide * CS_PX);
		const w = wide * q.k;
		const h = CS_CELL_H * q.k;
		pr.sprite(
			pics[key],
			(q.cell % c.cols) * (cwHere + CS_GAP),
			Math.floor(q.cell / c.cols) * (ch + CS_GAP),
			cwHere,
			ch,
			q.x - w / 2,
			q.y - h,
			w,
			h,
			q.d,
		);
	}
};
const STEP = "#121317";
// Courtside, dressed for a night out.
const COURTSIDE_DRESS = [
	"#16171b",
	"#1c1f26",
	"#2b2f38",
	"#3b3f46",
	"#f2f2f0",
	"#e4e1da",
	"#24365c",
	"#5a4636",
	"#6b1f2a",
	"#c9b79c",
];

export const BOARD_SCREENS = [
	"name",
	"letsGo",
	"noise",
	"defense",
	"defense2",
	"three",
	"dunk",
	"andOne",
	"block",
	// A home win.
	"win",
	// The building's sponsors (see arenaAds), ADS_SHOWN of them.
	"ad0",
	"ad1",
	"ad2",
	"ad3",
] as const;
export type BoardScreen = (typeof BOARD_SCREENS)[number];
const adOf = (screen: BoardScreen, ads: ArenaAd[] | undefined) => {
	const m = /^ad(\d)$/.exec(screen);
	return m ? ads?.[Number(m[1])] : undefined;
};

export const luminance = (c: string): number => {
	const m = /^#?([\da-f]{6})$/i.exec(c.trim());
	if (!m) {
		return 0.5;
	}
	const n = Number.parseInt(m[1]!, 16);
	return (
		(0.299 * ((n >> 16) & 255) + 0.587 * ((n >> 8) & 255) + 0.114 * (n & 255)) /
		255
	);
};
// THE PHOTOGRAPHERS' BOXES on the floor behind each baseline, either side
// of the basket: a line along the front of each, a line down each side
// back to the courtside seats - black, or on a dark floor white - each of
// them sat or knelt in there (see crew's PHOTO_ROW).
const PHOTO_BOXES: [number, number][] = [
	[2.6, 14.4],
	[COURT_H - 14.4, COURT_H - 2.6],
];
const BOX_FRONT = 1.2;
const BOX_BACK = 6.8;
const BOX_LINE = 2 / 12;
// The tape they are marked out in, on a floor of this color (the floor's
// round the ends) - for the boxes built in Blender (see gpu/props.ts).
export const photoTape = (floor: string) =>
	luminance(floor) > 0.22 ? "#0c0c0e" : "#d8d8d2";
export const drawPhotoBoxes = (p: Painter, cam: Camera, floor: string) => {
	const color =
		luminance(floor) > 0.22
			? "rgba(12, 12, 14, 0.85)"
			: "rgba(236, 236, 232, 0.6)";
	const quad = (x0: number, y0: number, x1: number, y1: number) =>
		p.poly(
			[
				{ x: x0, y: y0, z: 0 },
				{ x: x1, y: y0, z: 0 },
				{ x: x1, y: y1, z: 0 },
				{ x: x0, y: y1, z: 0 },
			],
			color,
		);
	for (const end of [0, 1]) {
		const at = (d: number) => (end === 0 ? -d : COURT_W + d);
		for (const [y0, y1] of PHOTO_BOXES) {
			if (
				[y0, y1].some(
					(y) =>
						depthOf(cam, { x: at(BOX_FRONT), y, z: 0 }) < 1 ||
						depthOf(cam, { x: at(BOX_BACK), y, z: 0 }) < 1,
				)
			) {
				continue;
			}
			quad(at(BOX_FRONT), y0, at(BOX_FRONT + BOX_LINE), y1);
			for (const y of [y0, y1 - BOX_LINE]) {
				quad(at(BOX_FRONT), y, at(BOX_BACK), y + BOX_LINE);
			}
		}
	}
};
// Lettering that reads on a background: white, or near-black on a light one.
export const inkOn = (bg: string) =>
	luminance(bg) > 0.62 ? "#111216" : "#ffffff";

// One screen, painted across a board `w` x `h` px at `px` px to a foot.
const paintScreen = (
	w: number,
	h: number,
	px: number,
	screen: BoardScreen,
	home: ArenaTeam | undefined,
	ads?: ArenaAd[],
	// How long (feet) an ad runs before it starts again along the board.
	adFt = 24,
	// (Onto this one, else one of its own.)
	canvas = makeCanvas(),
): PicCanvas => {
	canvas.width = w;
	canvas.height = h;
	const ctx = pen2d(canvas)!;
	ctx.fillStyle = "#06070a";
	ctx.fillRect(0, 0, w, h);
	// (Their colors as a board's lamps give them off: see screenLight.ts.)
	const c0 = ledColor(teamColor(home, 0, "#8c1d40"));
	const c1 = ledColor(teamColor(home, 1, "#f2c14e"));
	// A second color too close to black reads as nothing on a dark board.
	const accent = luminance(c1) < 0.16 ? "#f4f4f4" : c1;
	const name = (home?.name || home?.abbrev || "").toUpperCase();
	const region = (home?.region || "").toUpperCase();
	ctx.textAlign = "center";
	ctx.textBaseline = "middle";
	const font = (f: number) => {
		ctx.font = `800 ${Math.max(6, Math.round(h * f))}px Arial, sans-serif`;
	};
	// Panels of `seg` feet across the board, each painted by `panel`.
	const panels = (
		seg: number,
		panel: (i: number, x: number, sw: number) => void,
	) => {
		const sw = seg * px;
		for (let i = 0, x = 0; x < w; i++, x += sw) {
			panel(i, x, sw);
		}
	};
	const block = (x: number, sw: number, bg: string) => {
		ctx.fillStyle = bg;
		ctx.fillRect(x, 0, sw, h);
	};
	const text = (t: string, x: number, color: string, f = 0.5) => {
		font(f);
		ctx.fillStyle = color;
		ctx.fillText(t, x, h * 0.53);
	};
	const ad = adOf(screen, ads);
	// (A neutral floor's boards: the event and its city, and the sponsors.)
	if (home?.neutral && !screen.startsWith("ad")) {
		screen = "name";
	}
	if (screen.startsWith("ad")) {
		panels(adFt, (_i, x, sw) => {
			if (ad) {
				paintAd(ctx, x, 0, sw, h, ad);
			} else {
				block(x, sw, c0);
				text(name, x + sw / 2, inkOn(c0));
			}
		});
		return canvas;
	}
	switch (screen) {
		case "name":
			panels(22, (i, x, sw) => {
				block(x, sw, i % 2 ? c0 : "#0b0c10");
				text(
					i % 2 || !region ? name : region,
					x + sw / 2,
					i % 2 ? inkOn(c0) : accent,
				);
			});
			break;
		case "letsGo":
			panels(30, (i, x, sw) => {
				block(x, sw, c0);
				text(`LET'S GO ${name}`, x + sw / 2, inkOn(c0), 0.46);
			});
			break;
		case "noise":
			panels(30, (i, x, sw) => {
				// A level meter either side of the words.
				for (let k = 0; k < 6; k++) {
					const bh = h * (0.2 + 0.1 * ((k * 7 + i * 3) % 6));
					ctx.fillStyle = k % 2 ? accent : c0;
					ctx.fillRect(x + (1 + k) * px * 0.9, h - bh - h * 0.1, px * 0.6, bh);
					ctx.fillRect(
						x + sw - (2 + k) * px * 0.9,
						h - bh - h * 0.1,
						px * 0.6,
						bh,
					);
				}
				text("MAKE SOME NOISE", x + sw / 2, accent, 0.44);
			});
			break;
		case "defense":
		case "defense2": {
			const lit = screen === "defense";
			panels(18, (i, x, sw) => {
				const bg = lit === (i % 2 === 0) ? c0 : "#0b0c10";
				block(x, sw, bg);
				text("DEFENSE", x + sw / 2, bg === c0 ? inkOn(c0) : accent, 0.56);
			});
			break;
		}
		case "win":
			// (From the footage: the ribbons round a building after a home
			// win - CAVS WIN - all the way round.)
			panels(26, (i, x, sw) => {
				const bg = i % 2 ? "#0b0c10" : c0;
				block(x, sw, bg);
				text(`${name} WIN`, x + sw / 2, bg === c0 ? inkOn(c0) : accent, 0.5);
			});
			break;
		case "three":
		case "dunk":
		case "andOne":
		case "block": {
			const word = {
				three: "THREE!",
				dunk: "SLAM DUNK!",
				andOne: "AND ONE!",
				block: "REJECTED!",
			}[screen];
			panels(20, (i, x, sw) => {
				const bg = i % 2 ? accent : c0;
				block(x, sw, bg);
				text(word, x + sw / 2, inkOn(bg), 0.58);
			});
			break;
		}
	}
	return canvas;
};

// Every screen, for the boards along the front of the stands and the ribbon
// round the upper deck - each painted the first time it is shown, then kept
// for the game, switched between as it goes. (All fourteen of each painted
// at once till 2026-12-17: 56 pictures, 11 MB of a phone's page all game,
// most of them never shown.)
//
// `onCard`: only the card's copy of it kept once it is there, not the
// page's too (see letGo.ts paintedAgain). Not the ribbon round the upper
// deck: the board over center court is painted from it.
export type BoardSet = "wall" | "ribbon" | "end" | "table";
const whenShown = (
	paint: (screen: BoardScreen, into: PicCanvas) => void,
	onCard = false,
): Record<BoardScreen, PicCanvas> => {
	const out = {} as Record<BoardScreen, PicCanvas>;
	for (const screen of BOARD_SCREENS) {
		let made: PicCanvas | undefined;
		Object.defineProperty(out, screen, {
			enumerable: true,
			get: () => {
				if (!made) {
					const c = makeCanvas();
					paint(screen, c);
					if (onCard) {
						paintedAgain(c, () => paint(screen, c));
					}
					made = c;
				}
				return made;
			},
		});
	}
	return out;
};
export const paintBoards = (
	home: ArenaTeam | undefined,
	away?: ArenaTeam,
	ads?: ArenaAd[],
): Record<BoardSet, Record<BoardScreen, PicCanvas>> => ({
	end: whenShown((screen, into) => {
		paintScreen(
			END_WALL[0].w,
			END_WALL[0].h,
			END_WALL[0].w / (END_Y1 - END_Y0),
			screen,
			home,
			ads,
			undefined,
			into,
		);
	}),
	table: whenShown((screen, into) => {
		// The scorer's table is one long LED board too.
		// (An ad the length of the table, as one is on a real one.)
		const table = paintScreen(
			TABLE_FRONT.w,
			TABLE_FRONT.h,
			TABLE_FRONT.w / (TABLE_X1 - TABLE_X0),
			screen,
			home,
			ads,
			TABLE_X1 - TABLE_X0,
			into,
		);
		// The screen fills its face, the black rail along the top of it (its
		// edge catching the light) and the black kick plate at its foot: as
		// high as the table built in Blender has them (see props.py KICK_H).
		const tctx = pen2d(table)!;
		const edge = Math.max(2, Math.round(TABLE_FRONT.h * 0.11));
		tctx.fillStyle = "#0b0c10";
		tctx.fillRect(0, 0, table.width, edge);
		tctx.fillRect(0, table.height - edge, table.width, edge);
		tctx.fillStyle = "#3a3c43";
		tctx.fillRect(0, 0, table.width, Math.max(1, Math.round(edge * 0.25)));
	}, true),
	wall: whenShown((screen, into) => {
		paintScreen(
			LED_WALL.w,
			LED_WALL.h,
			LED_WALL.w / (X1 - X0),
			screen,
			home,
			ads,
			undefined,
			into,
		);
	}, true),
	ribbon: whenShown((screen, into) => {
		paintScreen(
			RIBBON.w,
			RIBBON.h,
			RIBBON.w / (X1 - X0),
			screen,
			home,
			ads,
			undefined,
			into,
		);
	}),
});

// ---- the rafters -------------------------------------------------------------

// What hangs there: the championships won, each year its own banner (or,
// for a dynasty, a few years to a banner), and the numbers retired - each in
// the colors (and a title's with the logo) the team had then.
export type RafterInfo = {
	titles: number[];
	titleLooks?: { colors: [string, string, string]; imgURL?: string }[];
	retired: {
		number: string;
		name?: string;
		colors?: [string, string, string];
	}[];
};

// A banner as the game draws one on the playoffs and team history pages,
// in its own units (see ChampionshipBanner): 164 across its top bar, a
// field in the team's first color edged in its third, the bar across the
// top, and a notched tail. Its picture from the bar's top left corner
// (9, 16) to the tail's point (247 down).
const BANNER_W = 164;

// What is on each banner, in order: the titles (a dynasty's few years to a
// banner, so they all fit), then the numbers retired - its colors and what
// is painted on its field (`at` a point of it in its units, `s` px to a
// unit, `ink` its lettering's color).
type BannerPaint = (
	ctx: PicPen,
	at: (x: number, y: number) => [number, number],
	s: number,
	ink: string,
) => void;
const bannersOf = (
	info: RafterInfo | undefined,
	logos?: Map<string, PicCanvas>,
): { colors?: readonly string[]; paint: BannerPaint }[] => {
	const titles = info?.titles ?? [];
	const retired = info?.retired ?? [];
	const per = Math.max(1, Math.ceil(titles.length / 12));
	const titleLooks = info?.titleLooks ?? [];
	const groups: { years: number[]; look?: (typeof titleLooks)[number] }[] = [];
	for (let i = 0; i < titles.length; i += per) {
		const last = Math.min(titles.length, i + per) - 1;
		groups.push({ years: titles.slice(i, i + per), look: titleLooks[last] });
	}
	return [
		...groups.map(({ years, look }) => ({
			colors: look?.colors,
			paint: ((ctx, at, s, ink) => {
				const [cx] = at(91, 0);
				// The year (a dynasty's, stacked), the logo, and the words.
				ctx.fillStyle = ink;
				const big = years.length === 1 ? 36 : years.length === 2 ? 22 : 15;
				years.forEach((y, k) => {
					ctx.font = `600 ${Math.max(1, Math.round(big * s))}px Arial, sans-serif`;
					ctx.fillText(
						String(y),
						cx,
						at(0, 68 + (k - (years.length - 1) / 2) * big * 1.05)[1],
					);
				});
				const logo = look?.imgURL ? logos?.get(look.imgURL) : undefined;
				const [, y0] = at(0, 102);
				if (logo) {
					const k = Math.min((136 * s) / logo.width, (74 * s) / logo.height);
					const lw = logo.width * k;
					const lh = logo.height * k;
					ctx.drawImage(logo, cx - lw / 2, y0 + (74 * s - lh) / 2, lw, lh);
				} else {
					// No logo to be had: the trophy.
					const ty = y0 + 26 * s;
					const u = 40 * s;
					ctx.fillStyle = "#e8c24a";
					ctx.beginPath();
					ctx.moveTo(cx - u * 0.5, ty - u * 0.35);
					ctx.lineTo(cx + u * 0.5, ty - u * 0.35);
					ctx.lineTo(cx + u * 0.22, ty + u * 0.3);
					ctx.lineTo(cx - u * 0.22, ty + u * 0.3);
					ctx.closePath();
					ctx.fill();
					ctx.fillRect(cx - u * 0.08, ty + u * 0.3, u * 0.16, u * 0.25);
					ctx.fillRect(cx - u * 0.3, ty + u * 0.52, u * 0.6, u * 0.14);
				}
				ctx.fillStyle = ink;
				ctx.font = `600 ${Math.max(1, Math.round(16 * s))}px Arial, sans-serif`;
				ctx.fillText("League Champions", cx, at(0, 194)[1], 150 * s);
			}) satisfies BannerPaint,
		})),
		...retired.map((r) => ({
			colors: r.colors,
			paint: ((ctx, at, s, ink) => {
				const [cx] = at(91, 0);
				ctx.fillStyle = ink;
				if (r.name) {
					ctx.font = `600 ${Math.max(1, Math.round(22 * s))}px Arial, sans-serif`;
					ctx.fillText(r.name.toUpperCase(), cx, at(0, 62)[1], 140 * s);
				}
				const digits = r.number.length;
				ctx.font = `700 ${Math.max(1, Math.round((digits > 2 ? 64 : 92) * s))}px Arial, sans-serif`;
				ctx.fillText(r.number, cx, at(0, 140)[1], 140 * s);
			}) satisfies BannerPaint,
		})),
	];
};

// One banner's face, its bar's top left corner at (ox, oy), `s` px to a
// unit, in the home team's colors (`own`) where its own are not known.
const bannerFace = (
	ctx: PicPen,
	ox: number,
	oy: number,
	s: number,
	own: readonly [string, string, string],
	colors: readonly string[] | undefined,
	paint: BannerPaint,
) => {
	// Its colors: [field, lettering, edge] - lettering that reads on the
	// field whatever they were.
	const field = colors?.[0] || own[0];
	const edge = colors?.[2] || own[2];
	const letters = colors?.[1] || own[1];
	const ink =
		Math.abs(luminance(letters) - luminance(field)) < 0.2
			? inkOn(field)
			: letters;
	const at = (x: number, y: number): [number, number] => [
		ox + (x - 9) * s,
		oy + (y - 16) * s,
	];
	const path = (pts: [number, number][]) => {
		ctx.beginPath();
		pts.forEach(([x, y], k) => {
			if (k === 0) {
				ctx.moveTo(...at(x, y));
			} else {
				ctx.lineTo(...at(x, y));
			}
		});
		ctx.closePath();
	};
	ctx.fillStyle = field;
	path([
		[12, 23],
		[170, 23],
		[170, 222.9],
		[91, 247],
		[12, 222.9],
	]);
	ctx.fill();
	ctx.strokeStyle = edge;
	ctx.lineWidth = Math.max(1, 4 * s);
	path([
		[14, 25],
		[168, 25],
		[168, 221.4],
		[91, 244.9],
		[14, 221.4],
	]);
	ctx.stroke();
	ctx.fillStyle = field;
	ctx.lineWidth = Math.max(1, 3 * s);
	ctx.beginPath();
	ctx.roundRect(...at(10.5, 17.5), 161 * s, 13 * s, 6 * s);
	ctx.fill();
	ctx.stroke();
	ctx.textAlign = "center";
	ctx.textBaseline = "middle";
	paint(ctx, at, s, ink);
};

const bannerColors = (
	home: ArenaTeam | undefined,
): readonly [string, string, string] => {
	const c0 = teamColor(home, 0, "#8c1d40");
	const c1 = teamColor(home, 1, "#f2c14e");
	return [c0, c1, luminance(c1) < 0.16 || c1 === c0 ? "#f4f4f4" : c1];
};

// THE BANNERS' FACES (for the cloth banners built in Blender - see
// bowlGl.ts): each in a cell of its own on a sheet, `cols` across - its face
// `px` px to a unit of its shape (see common/realBanners.ts), GUTTER px in
// from its cell's edges, and beside it a swatch of the color of its back.
// The team's own style's (see bannerStyle.ts), or the game's banners.
export type BannerSheet = {
	pic: PicCanvas;
	n: number;
	cols: number;
	cellW: number;
	cellH: number;
	px: number;
	// Each banner's shape and size, in the order they hang.
	banners: { shape: BannerShape; scale: number }[];
};
export const BANNER_GUTTER = 2;
export const BANNER_SWATCH = 6;
// (As sharp as that, the sheet no bigger than this many px, nor across or
// down than a picture can be on every phone.)
const BANNER_PX_MOST = 1.8;
const SHEET_AREA_MOST = 4_000_000;
const SHEET_SIDE_MOST = 4096;
export const paintBanners = (
	home: ArenaTeam | undefined,
	info: RafterInfo | undefined,
	logos?: Map<string, PicCanvas>,
	// The team's own (see styledBanners): in place of the game's.
	styled?: BannerFace[],
): BannerSheet | undefined => {
	const own = bannerColors(home);
	const faces: BannerFace[] =
		styled ??
		bannersOf(info, logos).map(({ colors, paint }) => ({
			shape: "notch",
			scale: 1,
			back: colors?.[0] || own[0],
			paint: (ctx, px) => {
				// (The game's banner in its own units, its bar's top left
				// corner the notch's.)
				bannerFace(ctx, 0, 0, (px * 100) / BANNER_W, own, colors, paint);
			},
		}));
	if (faces.length === 0) {
		return undefined;
	}
	const tallest = Math.max(...faces.map((f) => BANNER_SHAPES[f.shape].aspect));
	const G = BANNER_GUTTER;
	const lay = (px: number) => {
		const cellW = Math.ceil(100 * px) + 3 * G + BANNER_SWATCH;
		const cellH = Math.ceil(100 * tallest * px) + 2 * G;
		const cols = Math.max(
			1,
			Math.min(
				faces.length,
				Math.floor(SHEET_SIDE_MOST / cellW),
				Math.round(Math.sqrt((faces.length * cellH) / cellW)) || 1,
			),
		);
		const rows = Math.ceil(faces.length / cols);
		return { px, cellW, cellH, cols, w: cols * cellW, h: rows * cellH };
	};
	let at = lay(BANNER_PX_MOST);
	while (
		at.px > 0.4 &&
		(at.w * at.h > SHEET_AREA_MOST ||
			at.w > SHEET_SIDE_MOST ||
			at.h > SHEET_SIDE_MOST)
	) {
		at = lay(at.px * 0.9);
	}
	const { px, cellW, cellH, cols } = at;
	const pic = makeCanvas();
	pic.width = at.w;
	pic.height = at.h;
	const ctx = pen2d(pic)!;
	faces.forEach((f, i) => {
		const x = (i % cols) * cellW + G;
		const y = Math.floor(i / cols) * cellH + G;
		ctx.save();
		ctx.translate(x, y);
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		f.paint(ctx, px);
		ctx.restore();
		ctx.fillStyle = f.back;
		ctx.fillRect(x + 100 * px + G, y, BANNER_SWATCH, BANNER_SWATCH);
	});
	return {
		pic,
		n: faces.length,
		cols,
		cellW,
		cellH,
		px,
		banners: faces.map((f) => ({ shape: f.shape, scale: f.scale })),
	};
};

// The rafters as a picture, for where the building is drawn by the page
// (see drawTexturedPlane): the truss, its lights, the banners hung from it.
export const paintRafters = (
	home: ArenaTeam | undefined,
	info: RafterInfo | undefined,
	logos?: Map<string, PicCanvas>,
): PicCanvas => {
	const { w, h } = RAFTERS;
	const px = w / (X1 - X0);
	const canvas = makeCanvas();
	canvas.width = w;
	canvas.height = h;
	const ctx = pen2d(canvas)!;
	const X = (x: number) => (x - X0) * px;

	// The truss: two chords and the lattice between them, and the lights.
	const top = 0.6 * px;
	const bottom = 2.2 * px;
	ctx.strokeStyle = "#2a2d34";
	ctx.lineWidth = Math.max(2, 0.28 * px);
	ctx.beginPath();
	ctx.moveTo(0, top);
	ctx.lineTo(w, top);
	ctx.moveTo(0, bottom);
	ctx.lineTo(w, bottom);
	for (let x = 0, k = 0; x < w; x += 3 * px, k++) {
		ctx.moveTo(x, k % 2 ? top : bottom);
		ctx.lineTo(x + 3 * px, k % 2 ? bottom : top);
	}
	ctx.stroke();
	for (let x = LIGHT_FIRST; x < X1 - X0; x += LIGHT_GAP) {
		const cx = x * px;
		const g = ctx.createRadialGradient(
			cx,
			bottom + 2,
			0,
			cx,
			bottom + 2,
			1.6 * px,
		);
		g.addColorStop(0, "rgba(255,250,232,0.95)");
		g.addColorStop(0.35, "rgba(255,244,214,0.35)");
		g.addColorStop(1, "rgba(255,244,214,0)");
		ctx.fillStyle = g;
		ctx.fillRect(cx - 1.6 * px, bottom - 1.4 * px, 3.2 * px, 3.2 * px);
	}

	const list = bannersOf(info, logos);
	const n = list.length;
	if (n === 0) {
		return canvas;
	}
	const bw = 5;
	const pitch = Math.min(6.8, 150 / n);
	const x0 = COURT_W / 2 - (pitch * (n - 1)) / 2 - bw / 2;
	const hang = bottom + 0.3 * px;
	const own = bannerColors(home);
	const s = (Math.min(bw, pitch - 0.6) * px) / BANNER_W;
	list.forEach(({ colors, paint }, i) => {
		const ox = X(x0 + i * pitch);
		// The wires it hangs from.
		ctx.strokeStyle = "rgba(160,160,170,0.6)";
		ctx.lineWidth = 1;
		ctx.beginPath();
		for (const x of [15, 167]) {
			ctx.moveTo(ox + (x - 9) * s, hang);
			ctx.lineTo(ox + (x - 9) * s, bottom);
		}
		ctx.stroke();
		bannerFace(ctx, ox, hang, s, own, colors, paint);
	});
	return canvas;
};

export const paintTable = (
	home: ArenaTeam | undefined,
	away: ArenaTeam | undefined,
): { front: PicCanvas; top: PicCanvas } => {
	const front = makeCanvas();
	front.width = TABLE_FRONT.w;
	front.height = TABLE_FRONT.h;
	const ctx = pen2d(front)!;
	const w = front.width;
	const h = front.height;
	ctx.fillStyle = "#0c0d11";
	ctx.fillRect(0, 0, w, h);
	ctx.fillStyle = "#050507";
	ctx.fillRect(0, h * 0.2, w, h * 0.55);
	ctx.textAlign = "center";
	ctx.textBaseline = "middle";
	ctx.font = `800 ${Math.round(h * 0.34)}px Arial, sans-serif`;
	ctx.fillStyle = teamColor(away, 0, "#1d3461");
	ctx.fillRect(w * 0.04, h * 0.26, w * 0.28, h * 0.43);
	ctx.fillStyle = teamColor(home, 0, "#8c1d40");
	ctx.fillRect(w * 0.68, h * 0.26, w * 0.28, h * 0.43);
	ctx.fillStyle = "#ffffff";
	ctx.fillText((away?.abbrev ?? "").toUpperCase(), w * 0.18, h * 0.48);
	ctx.fillText((home?.abbrev ?? "").toUpperCase(), w * 0.82, h * 0.48);
	ctx.fillStyle = "#ffb547";
	ctx.fillText("VS", w * 0.5, h * 0.48);
	const top = makeCanvas();
	top.width = TABLE_TOP.w;
	top.height = TABLE_TOP.h;
	const tctx = pen2d(top)!;
	// Its top: dark, and on it the night's papers - stat sheets, the
	// book - headsets, the odd cable.
	const ppx = top.width / (TABLE_X1 - TABLE_X0);
	tctx.fillStyle = "#1b1c21";
	tctx.fillRect(0, 0, top.width, top.height);
	tctx.fillStyle = "#101114";
	tctx.fillRect(0, top.height - 0.18 * ppx, top.width, 0.18 * ppx);
	const rng = makeCourtRng(`tableTop|${home?.abbrev ?? home?.name ?? ""}`);
	for (let x = 0.6; x < TABLE_X1 - TABLE_X0 - 0.6; x += 0.9 + rng() * 1.4) {
		const r = rng();
		const px = x * ppx;
		const py = (0.5 + rng() * 0.9) * ppx;
		if (r < 0.6) {
			tctx.save();
			tctx.translate(px, py);
			tctx.rotate((rng() - 0.5) * 0.5);
			tctx.fillStyle = rng() < 0.85 ? "#ecebe6" : "#f3e7a8";
			tctx.fillRect(-0.36 * ppx, -0.46 * ppx, 0.72 * ppx, 0.92 * ppx);
			tctx.restore();
		} else if (r < 0.8) {
			tctx.strokeStyle = "#08090b";
			tctx.lineWidth = 0.08 * ppx;
			tctx.beginPath();
			tctx.ellipse(px, py, 0.32 * ppx, 0.22 * ppx, 0, 0, Math.PI * 2);
			tctx.stroke();
		} else {
			tctx.strokeStyle = "#0c0d10";
			tctx.lineWidth = 0.05 * ppx;
			tctx.beginPath();
			tctx.moveTo(px, 0);
			tctx.quadraticCurveTo(px + 0.6 * ppx, py, px + 0.2 * ppx, top.height);
			tctx.stroke();
		}
	}
	return { front, top };
};

export const paintBench = (team: ArenaTeam | undefined): PicCanvas => {
	const p = benchPlane(0);
	const canvas = makeCanvas();
	canvas.width = p.w;
	canvas.height = p.h;
	const ctx = pen2d(canvas)!;
	const px = p.w / BENCH_LEN;
	const c = teamColor(team, 0, "#333a44");
	const seat = BENCH_SEAT_Z * px;
	const black = "#16171b";
	for (let i = 0; i < BENCH_SEATS; i++) {
		const x = (0.15 + i * SEAT_GAP) * px;
		const w = (SEAT_GAP - 0.25) * px;
		// Legs, the seat's padded front, the back - black, piped in a dark
		// shade of the team's color, a patch of it across the top.
		ctx.fillStyle = "#0b0b0d";
		ctx.fillRect(x + 0.15 * px, p.h - seat, 0.12 * px, seat);
		ctx.fillRect(x + w - 0.27 * px, p.h - seat, 0.12 * px, seat);
		ctx.fillStyle = shade(black, -0.2);
		ctx.beginPath();
		ctx.roundRect(x, p.h - seat - 0.3 * px, w, 0.38 * px, 0.12 * px);
		ctx.fill();
		const g = ctx.createLinearGradient(x, 0, x + w, 0);
		g.addColorStop(0, shade(black, -0.1));
		g.addColorStop(0.5, shade(black, 0.22));
		g.addColorStop(1, shade(black, -0.1));
		ctx.fillStyle = shade(c, -0.45);
		ctx.beginPath();
		ctx.roundRect(x, 0, w, p.h - seat - 0.2 * px, 0.3 * px);
		ctx.fill();
		ctx.fillStyle = g;
		ctx.beginPath();
		ctx.roundRect(
			x + 0.07 * px,
			0.07 * px,
			w - 0.14 * px,
			p.h - seat - 0.34 * px,
			0.25 * px,
		);
		ctx.fill();
		ctx.fillStyle = shade(c, -0.15);
		ctx.fillRect(x + w / 2 - 0.22 * px, 0.45 * px, 0.44 * px, 0.24 * px);
		// A towel over the back of some of them, white, a stripe of the
		// team's color near its hem.
		if ((i * 7 + 3) % 10 < 3) {
			const tw = w - 0.36 * px;
			const tx = x + 0.18 * px;
			const th = (0.75 + ((i * 5) % 3) * 0.12) * px;
			ctx.fillStyle = "#f2f2ef";
			ctx.beginPath();
			ctx.roundRect(tx, 0.05 * px, tw, th, 0.1 * px);
			ctx.fill();
			ctx.fillStyle = "#d9d9d4";
			ctx.fillRect(tx, 0.05 * px, tw, 0.12 * px);
			ctx.fillRect(tx, 0.05 * px + th - 0.1 * px, tw, 0.1 * px);
			ctx.fillStyle = c;
			ctx.fillRect(tx, 0.05 * px + th - 0.3 * px, tw, 0.09 * px);
		}
	}
	return canvas;
};

// ---- the baskets --------------------------------------------------------------

const line = (ctx: PicPen, cam: Camera, a: Pt3, b: Pt3, width: number) => {
	const p = project(cam, a);
	const q = project(cam, b);
	ctx.lineWidth = Math.max(0.6, width * (p.k + q.k) * 0.5);
	ctx.beginPath();
	ctx.moveTo(p.x, p.y);
	ctx.lineTo(q.x, q.y);
	ctx.stroke();
};

// The same, inked: a dark edge drawn first, the color down its middle.
export const INK = "rgba(22, 15, 13, 0.92)";
const inkLine = (
	ctx: PicPen,
	cam: Camera,
	a: Pt3,
	b: Pt3,
	width: number,
	color: string,
) => {
	const p = project(cam, a);
	const q = project(cam, b);
	const k = (p.k + q.k) * 0.5;
	const w = Math.max(0.8, width * k);
	ctx.lineCap = "round";
	ctx.beginPath();
	ctx.moveTo(p.x, p.y);
	ctx.lineTo(q.x, q.y);
	ctx.strokeStyle = INK;
	ctx.lineWidth = w + 2 * Math.max(1, 0.05 * k);
	ctx.stroke();
	ctx.strokeStyle = color;
	ctx.lineWidth = w;
	ctx.stroke();
};

const poly = (ctx: PicPen, cam: Camera, pts: Pt3[]) => {
	ctx.beginPath();
	pts.forEach((pt, i) => {
		const p = project(cam, pt);
		if (i === 0) {
			ctx.moveTo(p.x, p.y);
		} else {
			ctx.lineTo(p.x, p.y);
		}
	});
	ctx.closePath();
};

// THE SHOT CLOCK on top of the board: the NBA's round one (league-wide
// since 2025-26; laid out off 2K's) - a drum on a short stem over the
// board, the game clock in amber over the shot clock in red on both its
// faces, the unlit segments showing faintly; a panel under it, a rod down
// from each side of it to the top of the board, and the rim camera on
// top. From the sideline with the play at that end it is seen nearly edge
// on - a dark disc, its digits a sliver of light - as the real one is.
const CLOCK_D = 3.8;
const CLOCK_T = 0.42;
const CLOCK_R = 1.45;
const CLOCK_Z = 15.95;
const CLOCK_N = 24;
const CLOCK_PX = 120;
const CLOCK_RIM = "#26282e";
const CLOCK_AMBER = "#ffb02e";
const CLOCK_RED = "#ff3326";

// The face of a box on the board toward the camera (its middle `d` from
// the baseline, `depth` through), as a picture `w` x `h` is laid on it -
// read from in front, the right way round whichever face and whichever end.
const facePlane = (
	cam: Camera,
	side: Side,
	d: number,
	depth: number,
	y: number,
	z: number,
	halfW: number,
	halfH: number,
	w: number,
	h: number,
): TexturedPlane | undefined => {
	const sgn = side === 0 ? 1 : -1;
	const base = side === 0 ? 0 : COURT_W;
	const out = (cam.pos.x - (base + sgn * d)) * sgn > 0 ? 1 : -1;
	const x = base + sgn * (d + (out * depth) / 2);
	const at = (r: number, u: number, v: number): Pt3 => ({
		x,
		y: y + r * u * halfW,
		z: z - v * halfH,
	});
	if ([at(1, -1, -1), at(1, 1, 1)].some((p) => depthOf(cam, p) < 1)) {
		return undefined;
	}
	const tl = project(cam, at(1, -1, -1));
	const tr = project(cam, at(1, 1, -1));
	const bl = project(cam, at(1, -1, 1));
	const r =
		(tr.x - tl.x) * (bl.y - tl.y) - (tr.y - tl.y) * (bl.x - tl.x) < 0 ? -1 : 1;
	return {
		origin: at(r, -1, -1),
		alongX: { x: 0, y: (r * 2 * halfW) / w, z: 0 },
		alongY: { x: 0, y: 0, z: (-2 * halfH) / h },
		w,
		h,
	};
};
// The clock's.
export const shotClockFace = (
	cam: Camera,
	side: Side,
	rock = 0,
	bz = 0,
): TexturedPlane | undefined =>
	facePlane(
		cam,
		side,
		CLOCK_D,
		CLOCK_T,
		25 + rock,
		CLOCK_Z + bz,
		CLOCK_R,
		CLOCK_R,
		CLOCK_PX,
		CLOCK_PX,
	);
// The panel under it: a strip of unlit digits.
const PANEL = { d0: 3.62, d1: 3.98, half: 1.2, z0: 13.42, z1: 14.6 };
let panelPicture: PicCanvas | undefined;
const paintClockPanel = (): PicCanvas => {
	if (!panelPicture) {
		panelPicture = makeCanvas();
		panelPicture.width = 96;
		panelPicture.height = 47;
		const ctx = pen2d(panelPicture)!;
		ctx.fillStyle = "#14151a";
		ctx.fillRect(0, 0, 96, 47);
		ctx.fillStyle = "#2a2c33";
		ctx.fillRect(0, 0, 96, 2);
		drawLed(ctx, "", "88:88", 48, 22, 15, CLOCK_AMBER);
	}
	return panelPicture;
};

// Seven-segment digits, lit (and every segment of an 8 faintly under them).
const SEGMENTS: Record<string, string> = {
	"0": "abcdef",
	"1": "bc",
	"2": "abged",
	"3": "abgcd",
	"4": "fgbc",
	"5": "afgcd",
	"6": "afgedc",
	"7": "abc",
	"8": "abcdefg",
	"9": "abcdfg",
};
const drawLed = (
	ctx: PicPen,
	// What is lit, and the cells it is lit in (each an 8, or a : or .).
	text: string,
	cells: string,
	cx: number,
	top: number,
	h: number,
	color: string,
) => {
	const w = h * 0.52;
	const t = Math.max(1.5, h * 0.14);
	const gap = h * 0.2;
	const sep = h * 0.24;
	const widthOf = (c: string) => (c === ":" || c === "." ? sep : w + gap);
	let x = cx - ([...cells].reduce((a, c) => a + widthOf(c), 0) - gap) / 2;
	const segment = (s: string) => {
		const half = h / 2;
		const [sx, sy, sw, sh] =
			s === "a"
				? [x + t * 0.6, top, w - t * 1.2, t]
				: s === "b"
					? [x + w - t, top + t * 0.6, t, half - t * 0.9]
					: s === "c"
						? [x + w - t, top + half + t * 0.3, t, half - t * 0.9]
						: s === "d"
							? [x + t * 0.6, top + h - t, w - t * 1.2, t]
							: s === "e"
								? [x, top + half + t * 0.3, t, half - t * 0.9]
								: s === "f"
									? [x, top + t * 0.6, t, half - t * 0.9]
									: [x + t * 0.6, top + half - t / 2, w - t * 1.2, t];
		ctx.fillRect(sx, sy, sw, sh);
	};
	for (let i = 0; i < cells.length; i++) {
		const cell = cells[i]!;
		const ch = text[i] ?? " ";
		if (cell === ":" || cell === ".") {
			const dots = cell === ":" ? [0.3, 0.7] : [0.92];
			for (const lit of [false, true]) {
				if (lit && ch !== cell) {
					continue;
				}
				ctx.fillStyle = lit ? color : shade(color, -0.86);
				for (const d of dots) {
					ctx.fillRect(x + (sep - t) / 2 - gap / 2, top + d * h - t / 2, t, t);
				}
			}
			x += sep;
			continue;
		}
		ctx.fillStyle = shade(color, -0.86);
		for (const s of SEGMENTS["8"]!) {
			segment(s);
		}
		ctx.fillStyle = color;
		for (const s of SEGMENTS[ch] ?? "") {
			segment(s);
		}
		x += w + gap;
	}
};

// The game clock as the clock shows it - 5:57 in four cells round its
// colon, 45.3 in three round a point - and nothing (just the unlit
// segments) for anything else (FINAL, HALF).
const gameCells = (clock: string): { text: string; cells: string } => {
	const mm = /^(\d{1,2}):(\d\d)$/.exec(clock);
	if (mm) {
		return { text: `${mm[1]!.padStart(2, " ")}:${mm[2]}`, cells: "88:88" };
	}
	const ss = /^(\d{1,2})\.(\d)$/.exec(clock);
	if (ss) {
		return { text: `${ss[1]!.padStart(2, " ")}.${ss[2]}`, cells: "88.8" };
	}
	return { text: "", cells: "88:88" };
};

// The face, painted again whenever what it shows changes (both ends show
// the same): the face itself, then its digits.
let clockPicture: { key: string; canvas: PicCanvas } | undefined;
const paintClockFace = (game: string, shot: string): PicCanvas => {
	const key = `${game}|${shot}`;
	if (clockPicture?.key === key) {
		return clockPicture.canvas;
	}
	const canvas = clockPicture?.canvas ?? makeCanvas();
	canvas.width = CLOCK_PX;
	canvas.height = CLOCK_PX;
	const ctx = pen2d(canvas)!;
	paintClockBack(ctx);
	paintClockDigits(ctx, game, shot);
	clockPicture = { key, canvas };
	return canvas;
};
// (The face alone, painted once - see gpu/pen.ts.)
let clockBack: PicCanvas | undefined;
export const clockBackPicture = (): PicCanvas => {
	if (!clockBack) {
		clockBack = makeCanvas();
		clockBack.width = CLOCK_PX;
		clockBack.height = CLOCK_PX;
		paintClockBack(pen2d(clockBack)!);
	}
	return clockBack;
};
const paintClockBack = (ctx: PicPen) => {
	const m = CLOCK_PX / 2;
	ctx.beginPath();
	ctx.arc(m, m, m - 0.5, 0, Math.PI * 2);
	ctx.fillStyle = "#3b3d44";
	ctx.fill();
	ctx.beginPath();
	ctx.arc(m, m, m - 6, 0, Math.PI * 2);
	const g = ctx.createRadialGradient(m, m * 0.8, 4, m, m, m);
	g.addColorStop(0, "#15161b");
	g.addColorStop(1, "#060608");
	ctx.fillStyle = g;
	ctx.fill();
};
export const paintClockDigits = (ctx: PicPen, game: string, shot: string) => {
	const m = CLOCK_PX / 2;
	const gc = gameCells(game);
	drawLed(
		ctx,
		gc.text,
		gc.cells,
		m,
		CLOCK_PX * 0.2,
		CLOCK_PX * 0.15,
		CLOCK_AMBER,
	);
	drawLed(
		ctx,
		shot.padStart(2, " "),
		"88",
		m,
		CLOCK_PX * 0.42,
		CLOCK_PX * 0.36,
		CLOCK_RED,
	);
};
// The clocks on the backs of the stanchions (see gpu/scoreboard.ts): what
// their faces show - the round one's clocks as the board's, on black (its
// rim built round it); the little panel under it unlit.
export const stanchionClockPicture = (
	name: string,
	game: string,
	shot: string,
): BoardPic =>
	name === "clockPanel"
		? {
				key: "panel",
				paint: (ctx, w, h) => {
					ctx.drawImage(paintClockPanel(), 0, 0, w, h);
				},
			}
		: {
				key: `face|${game}|${shot}`,
				paint: (ctx, w, h) => {
					ctx.save();
					ctx.scale(w / CLOCK_PX, h / CLOCK_PX);
					const m = CLOCK_PX / 2;
					const g = ctx.createRadialGradient(m, m * 0.8, 4, m, m, m);
					g.addColorStop(0, "#15161b");
					g.addColorStop(1, "#060608");
					ctx.fillStyle = g;
					ctx.fillRect(0, 0, CLOCK_PX, CLOCK_PX);
					paintClockDigits(ctx, game, shot);
					ctx.restore();
				},
			};
// (Onto the graphics card instead, its face as it is - see gpu/pen.ts.)
export type ClockTaker = {
	clockFace: (
		cam: Camera,
		plane: TexturedPlane,
		game: string,
		shot: string,
	) => void;
};

const drawShotClock = (
	ctx: PicPen,
	cam: Camera,
	side: Side,
	X: (d: number) => number,
	rock: number,
	bz: number,
	shotClock: string,
	gameClock: string,
	inkW: number,
) => {
	const P = (d: number, y: number, z: number): Pt3 => ({
		x: X(d),
		y: y + rock,
		z: z + bz,
	});
	ctx.lineJoin = "round";
	// A box: the faces of it toward the camera, inked round, then filled.
	const solid = (
		d0: number,
		d1: number,
		y0: number,
		y1: number,
		z0: number,
		z1: number,
		color: string,
	) => {
		const sgn = X(1) - X(0);
		const ym = (y0 + y1) / 2;
		const zm = (z0 + z1) / 2;
		const dm = (d0 + d1) / 2;
		// Each face, the middle of it, which way it faces, and how lit.
		const faces: { pts: Pt3[]; at: Pt3; n: Pt3; lift: number }[] = [
			...(
				[
					[d0, -1],
					[d1, 1],
				] as const
			).map(([d, nd]) => ({
				pts: [P(d, y0, z1), P(d, y1, z1), P(d, y1, z0), P(d, y0, z0)],
				at: P(d, ym, zm),
				n: { x: sgn * nd, y: 0, z: 0 },
				lift: 0,
			})),
			...(
				[
					[y0, -1],
					[y1, 1],
				] as const
			).map(([y, ny]) => ({
				pts: [P(d0, y, z1), P(d1, y, z1), P(d1, y, z0), P(d0, y, z0)],
				at: P(dm, y, zm),
				n: { x: 0, y: ny, z: 0 },
				lift: -0.06,
			})),
			{
				pts: [P(d0, y0, z1), P(d1, y0, z1), P(d1, y1, z1), P(d0, y1, z1)],
				at: P(dm, ym, z1),
				n: { x: 0, y: 0, z: 1 },
				lift: 0.12,
			},
		];
		const seen = faces.filter(
			({ at, n }) =>
				(cam.pos.x - at.x) * n.x +
					(cam.pos.y - at.y) * n.y +
					(cam.pos.z - at.z) * n.z >
				0,
		);
		ctx.strokeStyle = INK;
		ctx.lineWidth = 2 * inkW;
		for (const f of seen) {
			poly(ctx, cam, f.pts);
			ctx.stroke();
		}
		for (const f of seen) {
			ctx.fillStyle = shade(color, f.lift);
			poly(ctx, cam, f.pts);
			ctx.fill();
		}
	};
	// The stem up off the board, and the panel on it.
	solid(3.7, 3.9, 24.82, 25.18, 12.95, 13.45, CLOCK_RIM);
	solid(
		PANEL.d0,
		PANEL.d1,
		25 - PANEL.half,
		25 + PANEL.half,
		PANEL.z0,
		PANEL.z1,
		"#14151a",
	);
	const panel = facePlane(
		cam,
		side,
		(PANEL.d0 + PANEL.d1) / 2,
		PANEL.d1 - PANEL.d0 + 0.02,
		25 + rock,
		(PANEL.z0 + PANEL.z1) / 2 + bz,
		PANEL.half,
		(PANEL.z1 - PANEL.z0) / 2,
		96,
		47,
	);
	if (panel && canvasHere()) {
		drawTexturedPlane(ctx, cam, panel, paintClockPanel(), 1, 1);
	}
	// The rods from the sides of the drum down to the top of the board.
	ctx.strokeStyle = "#80838b";
	ctx.lineCap = "round";
	for (const s of [-1, 1]) {
		line(
			ctx,
			cam,
			P(CLOCK_D, 25 + s * 1.11, CLOCK_Z - 0.93),
			P(3.86, 25 + s * 2.15, 13.02),
			0.07,
		);
	}
	// The drum: its rim the camera's side of it, then the face it sees.
	const ring = (d: number) =>
		Array.from({ length: CLOCK_N }, (_, i) => {
			const a = (i / CLOCK_N) * Math.PI * 2;
			return P(d, 25 + Math.cos(a) * CLOCK_R, CLOCK_Z + Math.sin(a) * CLOCK_R);
		});
	const front = ring(CLOCK_D + CLOCK_T / 2);
	const back = ring(CLOCK_D - CLOCK_T / 2);
	const sgn = X(1) - X(0);
	const courtSide = (cam.pos.x - X(CLOCK_D)) * sgn > 0;
	const [near, far] = courtSide ? [front, back] : [back, front];
	const band: { pts: Pt3[]; lift: number }[] = [];
	for (let i = 0; i < CLOCK_N; i++) {
		const a = ((i + 0.5) / CLOCK_N) * Math.PI * 2;
		const ny = Math.cos(a);
		const nz = Math.sin(a);
		const mid = P(CLOCK_D, 25 + ny * CLOCK_R, CLOCK_Z + nz * CLOCK_R);
		if ((cam.pos.y - mid.y) * ny + (cam.pos.z - mid.z) * nz <= 0) {
			continue;
		}
		const j = (i + 1) % CLOCK_N;
		band.push({
			pts: [near[i]!, near[j]!, far[j]!, far[i]!],
			lift: nz * 0.14 - 0.04,
		});
	}
	ctx.strokeStyle = INK;
	ctx.lineWidth = 2 * inkW;
	for (const b of band) {
		poly(ctx, cam, b.pts);
		ctx.stroke();
	}
	poly(ctx, cam, near);
	ctx.stroke();
	for (const b of band) {
		ctx.fillStyle = shade(CLOCK_RIM, b.lift);
		poly(ctx, cam, b.pts);
		ctx.fill();
	}
	ctx.fillStyle = "#3b3d44";
	poly(ctx, cam, near);
	ctx.fill();
	const face = shotClockFace(cam, side, rock, bz);
	const taker = (ctx as Partial<ClockTaker>).clockFace;
	if (face && taker) {
		taker.call(ctx, cam, face, gameClock, shotClock);
	} else if (face && canvasHere()) {
		drawTexturedPlane(
			ctx,
			cam,
			face,
			paintClockFace(gameClock, shotClock),
			1,
			1,
		);
	}
	// The rim camera on top.
	solid(
		3.72,
		3.88,
		24.9,
		25.1,
		CLOCK_Z + CLOCK_R - 0.05,
		CLOCK_Z + CLOCK_R + 0.12,
		CLOCK_RIM,
	);
	solid(
		3.52,
		4.12,
		24.74,
		25.26,
		CLOCK_Z + CLOCK_R + 0.12,
		CLOCK_Z + CLOCK_R + 0.5,
		"#1b1c21",
	);
};

// The lit panel on the faces of a basket's base: the home team's name in
// white on its color, a glow along the edges - painted once.
export const paintStanchionPanel = (
	home: ArenaTeam | undefined,
	padColor: string,
	spec: ArenaSpec = arenaSpecFor(home),
): PicCanvas => {
	const canvas = makeCanvas();
	canvas.width = 160;
	canvas.height = 52;
	const ctx = pen2d(canvas)!;
	const g = ctx.createLinearGradient(0, 0, 0, canvas.height);
	g.addColorStop(0, shade(padColor, 0.18));
	g.addColorStop(0.5, padColor);
	g.addColorStop(1, shade(padColor, -0.2));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, canvas.width, canvas.height);
	ctx.fillStyle = "rgba(255,255,255,0.35)";
	ctx.fillRect(0, 0, canvas.width, 2);
	ctx.fillRect(0, canvas.height - 2, canvas.width, 2);
	const name = spec.stanchion.panel;
	ctx.fillStyle = inkOn(padColor);
	ctx.textAlign = "center";
	ctx.textBaseline = "middle";
	let size = 34;
	ctx.font = `900 ${size}px sans-serif`;
	while (size > 12 && ctx.measureText(name).width > canvas.width - 16) {
		size -= 2;
		ctx.font = `900 ${size}px sans-serif`;
	}
	ctx.fillText(name, canvas.width / 2, canvas.height / 2 + 1);
	return canvas;
};

// What is on the backs of the benches' chairs: the home team's logo on
// their black vinyl - or its letters, for a team with none; nobody's, just
// the vinyl.
export const paintChairCrest = (
	home: ArenaTeam | undefined,
	logo: PicCanvas | undefined,
): PicCanvas => {
	const canvas = makeCanvas();
	canvas.width = 128;
	canvas.height = 96;
	const ctx = pen2d(canvas)!;
	const { width: w, height: h } = canvas;
	ctx.fillStyle = CHAIR_VINYL;
	ctx.fillRect(0, 0, w, h);
	if (home && logo) {
		const k = Math.min((w - 8) / logo.width, (h - 4) / logo.height);
		ctx.imageSmoothingQuality = "high";
		ctx.drawImage(
			logo,
			(w - logo.width * k) / 2,
			(h - logo.height * k) / 2,
			logo.width * k,
			logo.height * k,
		);
	} else if (home?.abbrev) {
		ctx.fillStyle = "#e8e8e6";
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		ctx.font = "900 46px sans-serif";
		ctx.fillText(home.abbrev, w / 2, h / 2 + 2, w - 12);
	}
	return canvas;
};
// (As dark as gpu/props.ts has what they are made of.)
const CHAIR_VINYL = "#111216";

// The same panel with one of the building's sponsors on it, as its boards
// show that sponsor (see boardAt).
export const paintStanchionAd = (ad: ArenaAd): PicCanvas => {
	const canvas = makeCanvas();
	canvas.width = 160;
	canvas.height = 52;
	const ctx = pen2d(canvas)!;
	paintAd(ctx, 0, 0, canvas.width, canvas.height, ad);
	ctx.fillStyle = "rgba(255,255,255,0.35)";
	ctx.fillRect(0, 0, canvas.width, 2);
	ctx.fillRect(0, canvas.height - 2, canvas.width, 2);
	return canvas;
};

// (The net round a ball in it: see netShape.ts.)
export type HoopFx = {
	// 0..1, fading: the net snapping up after a make, the iron ringing after a
	// miss, the rim bent by a dunk.
	swish: number;
	clank: number;
	dunk: number;
	// A dunk worth a replay rattles the whole basket harder.
	big?: boolean;
	// The period's clock run out: the lights round the edge of the glass on,
	// red (see drawHoop).
	out?: boolean;
	// The ball at this rim, if it is: the net goes round it, and is pulled
	// down by it going through.
	ball?: Pt3;
	t: number;
};

// How a basket rings after a dunk (or a hard miss): the board and rim shake
// up and down and rock side to side, dying away over a second (feet: up,
// across); while he hangs on it the rim is bent down (feet).
export type HoopRing = { shake: number; rock: number; bend: number };
export const hoopRing = (fx: HoopFx): HoopRing => {
	const ringing = fx.dunk * fx.dunk * (fx.big ? 1.5 : 1);
	return {
		shake:
			fx.clank * 0.06 * Math.sin(fx.t / 22) +
			ringing * 0.42 * Math.sin(fx.t / 22),
		rock: ringing * 0.16 * Math.sin(fx.t / 31),
		bend: Math.max(0, (fx.dunk - 0.55) / 0.45) * 0.32,
	};
};

// The face of a basket's shot clock toward the camera, with the clocks on
// it - by itself, for a basket built in Blender (see gpu/props.ts), whose
// drum is open for it: as far off as its middle (`at`), the box round it.
export const clockFaceAt = (side: Side, ring: HoopRing) => {
	const sgn = side === 0 ? 1 : -1;
	const base = side === 0 ? 0 : COURT_W;
	const X = (d: number) => base + sgn * d;
	return {
		at: { x: X(CLOCK_D), y: 25 + ring.rock, z: CLOCK_Z + ring.shake },
		box: [CLOCK_D - CLOCK_T, CLOCK_D + CLOCK_T].flatMap((d) =>
			[-1, 1].flatMap((y) =>
				[-1, 1].map((z) => ({
					x: X(d),
					y: 25 + ring.rock + y * CLOCK_R,
					z: CLOCK_Z + ring.shake + z * CLOCK_R,
				})),
			),
		),
	};
};
export const drawClockFace = (
	ctx: PicPen,
	cam: Camera,
	side: Side,
	ring: HoopRing,
	shotClock: string,
	gameClock = "",
) => {
	const face = shotClockFace(cam, side, ring.rock, ring.shake);
	const taker = (ctx as Partial<ClockTaker>).clockFace;
	if (face && taker) {
		taker.call(ctx, cam, face, gameClock, shotClock);
	} else if (face && canvasHere()) {
		drawTexturedPlane(
			ctx,
			cam,
			face,
			paintClockFace(gameClock, shotClock),
			1,
			1,
		);
	}
};

// The basket at one end: stanchion, backboard and its shot clock, then the
// rim and net - with `between` drawn inside them (the ball going through).
// (Built in Blender - `rimOnly` - the rim and net alone: the card draws the
// rest - see gpu/props.ts.)
export const drawHoop = (
	ctx: PicPen,
	cam: Camera,
	side: Side,
	padColor: string,
	shotClock: string,
	fx: HoopFx,
	between?: () => void,
	// The lit panels on its base, its column and the box on its boom (see
	// paintStanchionPanel).
	panel?: PicCanvas,
	// The game clock, as the score bug has it, for the clock on the board.
	gameClock = "",
	rimOnly = false,
) => {
	const sgn = side === 0 ? 1 : -1;
	const base = side === 0 ? 0 : COURT_W;
	const X = (d: number) => base + sgn * d;
	// After a dunk the whole basket rings (see hoopRing).
	const ringing = fx.dunk * fx.dunk * (fx.big ? 1.5 : 1);
	const { shake, rock, bend } = hoopRing(fx);

	const bx = X(4);
	const bz = shake;
	// From behind the board - a dunk's replay, looking up the lane from off
	// the baseline - the stanchion is nearest and the rim is seen through
	// the glass: drawn the other way round.
	const behind = (cam.pos.x - bx) * sgn < 0;
	const inkW = Math.max(1, 0.05 * project(cam, { x: X(4), y: 25, z: 0 }).k);
	const stanchion = () => {
		// The stanchion (built in Blender - see stanchionModel.ts): a base
		// padded in the team's color behind the baseline, a lit board on its
		// faces; the padded column up the front of the post, leaning back,
		// another up the front of that; the boom out to the board, padded
		// where it meets it, with a lit box along the top - the boom and the
		// board's mount ringing with the board after a dunk.
		const place: ModelPlace = {
			at: (p, flex) => ({
				x: X(p[0]!),
				y: p[1]! + rock * flex,
				z: p[2]! + shake * flex,
			}),
			mirrored: side === 1,
		};
		// A picture on one of its faces, the middle of it from v0 to v1 down.
		const onFace = (name: string, v0: number, v1: number) => {
			const q = anchorOf(cam, STANCHION, name, place);
			if (!q) {
				return undefined;
			}
			const at = (u: number, v: number): Pt3 => ({
				x: q.tl.x + (q.tr.x - q.tl.x) * u + (q.bl.x - q.tl.x) * v,
				y: q.tl.y + (q.tr.y - q.tl.y) * u + (q.bl.y - q.tl.y) * v,
				z: q.tl.z + (q.tr.z - q.tl.z) * u + (q.bl.z - q.tl.z) * v,
			});
			return { at, quad: [at(0, v0), at(1, v0), at(1, v1), at(0, v1)] };
		};
		const lit = (name: string, v0 = 0.15, v1 = 0.85) => {
			const f = onFace(name, v0, v1);
			if (!f) {
				return;
			}
			ctx.fillStyle = padColor;
			poly(ctx, cam, f.quad);
			ctx.fill();
			if (!panel) {
				const band = onFace(name, 0.44, 0.56)!;
				ctx.fillStyle = shade(padColor, 0.45);
				poly(ctx, cam, band.quad);
				ctx.fill();
				return;
			}
			const o = f.at(0, v0);
			const a = f.at(1, v0);
			const b = f.at(0, v1);
			drawTexturedPlane(
				ctx,
				cam,
				{
					origin: o,
					alongX: {
						x: (a.x - o.x) / panel.width,
						y: (a.y - o.y) / panel.width,
						z: (a.z - o.z) / panel.width,
					},
					alongY: {
						x: (b.x - o.x) / panel.height,
						y: (b.y - o.y) / panel.height,
						z: (b.z - o.z) / panel.height,
					},
					w: panel.width,
					h: panel.height,
				},
				panel,
				4,
				1,
			);
		};
		drawModel(
			ctx,
			cam,
			STANCHION,
			place,
			(kind) => (kind === "pad" ? padColor : "#2a2c33"),
			{ color: INK, width: inkW * 2 },
			(part) => {
				if (part === "base") {
					for (const name of ["panelCourt", "panelNear", "panelFar"]) {
						lit(name);
					}
				} else if (part === "column") {
					lit("colCourt");
				} else if (part === "adBox") {
					lit("adNear", 0, 1);
					lit("adFar", 0, 1);
				}
			},
		);
	};
	const board = () => {
		// The backboard: glass in a white frame, the shooter's square, and the
		// shot clock on top.
		const glass = [
			{ x: bx, y: 22 + rock, z: 9.5 + bz },
			{ x: bx, y: 28 + rock, z: 9.5 + bz },
			{ x: bx, y: 28 + rock, z: 13 + bz },
			{ x: bx, y: 22 + rock, z: 13 + bz },
		];
		const gk = project(cam, glass[0]!).k;
		ctx.fillStyle = "rgba(214, 232, 244, 0.34)";
		poly(ctx, cam, glass);
		ctx.fill();
		ctx.lineJoin = "round";
		ctx.strokeStyle = INK;
		ctx.lineWidth = Math.max(0.8, 0.22 * gk) + 2 * inkW;
		ctx.stroke();
		ctx.strokeStyle = "#ffffff";
		ctx.lineWidth = Math.max(0.8, 0.22 * gk);
		ctx.stroke();
		// The period over - its clock at zero - the strip of lights round the
		// inside of the frame is lit red, the way an NBA board's is at the horn,
		// and stays lit until the clock is set again.
		if (fx.out) {
			const inset = (p: Pt3, dy: number, dz: number): Pt3 => ({
				...p,
				y: p.y + dy,
				z: p.z + dz,
			});
			const d = 0.16;
			poly(ctx, cam, [
				inset(glass[0]!, d, d),
				inset(glass[1]!, -d, d),
				inset(glass[2]!, -d, -d),
				inset(glass[3]!, d, -d),
			]);
			ctx.strokeStyle = "rgba(255, 52, 36, 0.35)";
			ctx.lineWidth = Math.max(1.5, 0.34 * gk);
			ctx.stroke();
			ctx.strokeStyle = "#ff4a32";
			ctx.lineWidth = Math.max(0.8, 0.12 * gk);
			ctx.stroke();
		}
		// The padding along the bottom of the board.
		inkLine(
			ctx,
			cam,
			{ x: bx, y: 22 + rock, z: 9.45 + bz },
			{ x: bx, y: 28 + rock, z: 9.45 + bz },
			0.3,
			padColor,
		);
		ctx.strokeStyle = "rgba(255,255,255,0.92)";
		ctx.lineWidth = Math.max(0.6, 0.12 * gk);
		poly(ctx, cam, [
			{ x: bx, y: 24 + rock, z: 10.05 + bz },
			{ x: bx, y: 26 + rock, z: 10.05 + bz },
			{ x: bx, y: 26 + rock, z: 11.5 + bz },
			{ x: bx, y: 24 + rock, z: 11.5 + bz },
		]);
		ctx.stroke();
		drawShotClock(ctx, cam, side, X, rock, bz, shotClock, gameClock, inkW);
	};
	const rimAndNet = () => {
		// The rim and its net.
		const rx = X(5.25);
		const rz = RIM_Z - bend + shake * 0.5;
		const N = 16;
		const ring = (r: number, z: number, sway = 0): Pt3[] =>
			Array.from({ length: N }, (_, i) => {
				const a = (i / N) * Math.PI * 2;
				return {
					x: rx + Math.cos(a) * r + sway,
					y: 25 + rock + Math.sin(a) * r,
					z,
				};
			});
		const rim = ring(RIM_R, rz);
		// After a make the net whips up and sways; a dunk yanks it down first.
		const lift = fx.swish * 0.75 - ringing * 0.5 * Math.cos(fx.t / 40);
		const sway = (fx.swish * 0.12 + ringing * 0.1) * Math.sin(fx.t / 45);
		// The ball in it: in the net's way down through the iron, it pulls
		// the net down with it - the bottom most, as it gets down there -
		// and the net goes round it, not through it.
		const B = fx.ball;
		const { inNet, drag } = netPull(B, rx, 25 + rock, rz);
		const mid = ring(
			RIM_R * 0.78,
			rz - 0.75 + lift * 0.5 - NET_DRAG * 0.4 * drag,
			sway * 0.5,
		);
		const bottom = ring(RIM_R * 0.6, rz - 1.55 + lift - NET_DRAG * drag, sway);
		if (B && inNet > 0) {
			for (const q of [...mid, ...bottom]) {
				const vx = q.x - B.x;
				const vy = q.y - B.y;
				const d = Math.hypot(vx, vy);
				const dz = q.z - B.z;
				const need = Math.sqrt(Math.max(0, NET_ROUND ** 2 - dz * dz));
				if (d < need && d > 1e-4) {
					const k = 1 + ((need - d) / d) * inNet;
					q.x = B.x + vx * k;
					q.y = B.y + vy * k;
				}
			}
		}
		// Back half: the side of the ring away from the camera - the far
		// side from the sideline, the court side from behind the baseline.
		const near = Math.atan2(cam.pos.y - (25 + rock), cam.pos.x - rx);
		const isBack = (i: number) => Math.cos((i / N) * Math.PI * 2 - near) < 0;
		const netLines = (back: boolean) => {
			ctx.strokeStyle = back
				? "rgba(225,225,225,0.7)"
				: "rgba(252,252,252,0.95)";
			ctx.lineCap = "round";
			for (let i = 0; i < N; i++) {
				if (isBack(i) !== back) {
					continue;
				}
				const j = (i + 1) % N;
				const k = (i + N - 1) % N;
				line(ctx, cam, rim[i]!, mid[j]!, 0.055);
				line(ctx, cam, rim[i]!, mid[k]!, 0.055);
				line(ctx, cam, mid[i]!, bottom[j]!, 0.05);
				line(ctx, cam, mid[i]!, bottom[k]!, 0.05);
			}
		};
		// The ring itself, one solid tube of iron round each half - not a run of
		// separate pieces with an edge round each - with the light along its top.
		const R_N = 48;
		const ringAt = (a: number, z = rz): Pt3 => ({
			x: rx + Math.cos(a) * RIM_R,
			y: 25 + rock + Math.sin(a) * RIM_R,
			z,
		});
		const rimArc = (back: boolean) => {
			const pts: { x: number; y: number }[] = [];
			let k = 0;
			const n = R_N / 2;
			for (let i = 0; i <= n; i++) {
				const a =
					near + (back ? Math.PI / 2 : -Math.PI / 2) + (i / n) * Math.PI;
				const p = project(cam, ringAt(a));
				pts.push(p);
				k += p.k;
			}
			k /= pts.length;
			const w = Math.max(0.9, 0.17 * k);
			const path = () => {
				ctx.beginPath();
				pts.forEach((p, i) =>
					i === 0 ? ctx.moveTo(p.x, p.y) : ctx.lineTo(p.x, p.y),
				);
			};
			ctx.lineCap = "round";
			ctx.lineJoin = "round";
			path();
			ctx.strokeStyle = INK;
			ctx.lineWidth = w + 2 * Math.max(1, 0.05 * k);
			ctx.stroke();
			ctx.strokeStyle = back ? "#c4501f" : "#ef6526";
			ctx.lineWidth = w;
			ctx.stroke();
			if (!back && w > 2) {
				ctx.beginPath();
				for (let i = 0; i <= n; i++) {
					const a = near - Math.PI / 2 + (i / n) * Math.PI;
					const p = project(cam, ringAt(a, rz + 0.045));
					if (i === 0) {
						ctx.moveTo(p.x, p.y);
					} else {
						ctx.lineTo(p.x, p.y);
					}
				}
				ctx.strokeStyle = "rgba(255, 196, 150, 0.75)";
				ctx.lineWidth = Math.max(0.6, w * 0.3);
				ctx.stroke();
			}
		};
		// The bracket from the board to the rim.
		if (!rimOnly) {
			inkLine(
				ctx,
				cam,
				{ x: X(4.05), y: 25 + rock, z: rz - 0.25 },
				{ x: X(4.55), y: 25 + rock, z: rz },
				0.17,
				"#c4501f",
			);
		}
		rimArc(true);
		netLines(true);
		between?.();
		netLines(false);
		rimArc(false);
	};
	if (rimOnly) {
		rimAndNet();
	} else if (behind) {
		rimAndNet();
		board();
		stanchion();
	} else {
		stanchion();
		board();
		rimAndNet();
	}
};

// How close the ball is to going through a rim: drawn between the rim's back
// and front halves when it is - but not out on the front of the rim, or
// coming down in front of the net, where it is in front of all of it.
export const ballAtRim = (ball: Pt3): Side | undefined => {
	for (const side of [0, 1] as const) {
		const rx = side === 0 ? 5.25 : COURT_W - 5.25;
		const dx = ball.x - rx;
		const front =
			Math.abs(dx) < RIM_R ? 25 + Math.sqrt(RIM_R * RIM_R - dx * dx) : 25;
		if (
			Math.hypot(dx, ball.y - 25) < RIM_R + BALL_R + 0.5 &&
			ball.z > RIM_Z - 2.2 &&
			ball.z < RIM_Z + 1.4 &&
			ball.y < front + 0.1
		) {
			return side;
		}
	}
	return undefined;
};

// (Onto the graphics card instead, painted there - see gpu/pen.ts.)
export type BallTaker = {
	ball: (
		cam: Camera,
		ball: Pt3,
		spin: number,
		mirrored: boolean,
		way: number,
		face: number | undefined,
		squash: number,
		turn?: Quat,
	) => void;
};
// The ball (see gameBall.ts): painted a pixel at a time, its print and its
// channels turning with its spin; where there is nothing to paint on, its
// (How much wider, and how much flatter, it is at the most against the
// floor.)
export const BALL_SQUASH_WIDE = 0.08;
export const BALL_SQUASH_FLAT = 0.14;
// leather shaded and its channels drawn as lines. mirrored: its reflection
// in the floor (drawn at its mirror image's place).
export const drawBall = (
	ctx: PicPen,
	cam: Camera,
	ball: Pt3,
	spin: number,
	mirrored = false,
	// The way it spins on, and the way it faces (see ballTurn).
	way = 0,
	face?: number,
	// Squashed against the floor as it hits it (0 to 1): wider, and
	// flatter on its bottom.
	squash = 0,
	// Spun off the rim (see BallState turn).
	turn?: Quat,
) => {
	const taker = (ctx as Partial<BallTaker>).ball;
	if (taker) {
		taker.call(ctx, cam, ball, spin, mirrored, way, face, squash, turn);
		return;
	}
	const c = project(cam, ball);
	const r = Math.max(1.6, BALL_R * c.k);
	// (Off the picture - or nowhere the cameras look, a show with no ball in
	// it - nothing to paint.)
	if (
		c.x + r < 0 ||
		c.x - r > cam.viewW ||
		c.y + r < 0 ||
		c.y - r > cam.viewH
	) {
		return;
	}
	if (squash > 0.01) {
		ctx.save();
		ctx.translate(c.x, c.y + r);
		ctx.scale(1 + BALL_SQUASH_WIDE * squash, 1 - BALL_SQUASH_FLAT * squash);
		ctx.translate(-c.x, -(c.y + r));
		try {
			drawBall(ctx, cam, ball, spin, mirrored, way, face, 0, turn);
		} finally {
			ctx.restore();
		}
		return;
	}
	ctx.beginPath();
	ctx.arc(c.x, c.y, r, 0, Math.PI * 2);
	ctx.strokeStyle = INK;
	// (Half of it shows round the ball painted over it: no heavier, close
	// up, than the line round the men - see sculpt.ts.)
	ctx.lineWidth = Math.max(1, 0.03 * c.k) * 2;
	ctx.stroke();
	const frame = viewFrame(cam);
	const turned = ballTurn(frame, spin, way, face, turn);
	const mirror = mirrored ? floorMirror(frame) : undefined;
	if (paintBall(ctx, c.x, c.y, r, turned, mirror)) {
		return;
	}
	const g = ctx.createRadialGradient(
		c.x - r * 0.35,
		c.y - r * 0.4,
		r * 0.1,
		c.x,
		c.y,
		r,
	);
	g.addColorStop(0, "#de8a55");
	g.addColorStop(0.5, `rgb(${LEATHER.join(", ")})`);
	g.addColorStop(1, "#6e3417");
	ctx.fillStyle = g;
	ctx.fill();
	if (r > 2.2) {
		ctx.strokeStyle = `rgba(${CHANNEL.join(", ")}, ${r > 4 ? 1 : 0.7})`;
		ctx.lineWidth = Math.max(0.55, r * 0.07);
		ctx.lineCap = "round";
		ctx.lineJoin = "round";
		const [X, Y, Z] = turned;
		for (const line of CHANNEL_LINES) {
			let drawing = false;
			ctx.beginPath();
			for (const [x0, y0, z0] of line) {
				let vx = X[0] * x0 + Y[0] * y0 + Z[0] * z0;
				let vy = X[1] * x0 + Y[1] * y0 + Z[1] * z0;
				let vz = X[2] * x0 + Y[2] * y0 + Z[2] * z0;
				if (mirror) {
					// (A mirror is its own inverse.)
					const mx = mirror[0][0] * vx + mirror[0][1] * vy + mirror[0][2] * vz;
					const my = mirror[1][0] * vx + mirror[1][1] * vy + mirror[1][2] * vz;
					vz = mirror[2][0] * vx + mirror[2][1] * vy + mirror[2][2] * vz;
					vx = mx;
					vy = my;
				}
				if (vz < 0.02) {
					drawing = false;
					continue;
				}
				const px = c.x + vx * r * 0.97;
				const py = c.y - vy * r * 0.97;
				if (drawing) {
					ctx.lineTo(px, py);
				} else {
					ctx.moveTo(px, py);
					drawing = true;
				}
			}
			ctx.stroke();
		}
	}
};

// THE LIGHTS IN THE FLOOR. A broadcast's floor is polished: the lights
// along the truss over the far stands (see paintRafters) shine back off
// it, a row of soft bright patches across the far half of the court. Each
// is where the line from the camera to that light's mirror image under the
// floor meets the floor - so they slide along it as the camera pans, more
// slowly than the floor does, the way a reflection does - drawn out a
// little toward the camera, as light off a floor that is not a mirror is.
const LIGHT_Y = RAFTERS.origin.y;
// (The lights hang just under the truss's lower chord - see paintRafters.)
const LIGHT_Z = RAFTERS.origin.z - 2.2 - 2 / 8;
// (And as the card's floor has them in it - see gpu/floorLit.ts: that row,
// the one over the near stands - the building the same all round - how high,
// and one lamp to the next.)
export const FLOOR_LIGHTS = {
	far: LIGHT_Y,
	near: 50 - LIGHT_Y,
	z: LIGHT_Z,
	x0: X0 + LIGHT_FIRST,
	gap: LIGHT_GAP,
} as const;
const GLINT_R = 1.6;
const GLINT_DRAWN = 2.8;
const GLINT_ALPHA = 0.42;
const GLINT_NARROW = 0.7;
const GLINT_LONG = 2.2;
let glint: PicCanvas | undefined;
const glintSprite = (): PicCanvas => {
	if (!glint) {
		glint = makeCanvas();
		glint.width = 32;
		glint.height = 32;
		const c = pen2d(glint)!;
		const g = c.createRadialGradient(16, 16, 0, 16, 16, 16);
		g.addColorStop(0, "rgba(255,252,240,1)");
		g.addColorStop(0.3, "rgba(255,248,228,0.55)");
		g.addColorStop(1, "rgba(255,248,228,0)");
		c.fillStyle = g;
		c.fillRect(0, 0, 32, 32);
	}
	return glint;
};
// Where each light shows in the floor, on the picture: its middle, and how
// far it reaches across and up and down.
export const glintsAt = (
	cam: Camera,
): { x: number; y: number; rx: number; ry: number }[] => {
	const C = cam.pos;
	// How far along from the camera to the light's mirror image the floor
	// is.
	const s = C.z / (C.z + LIGHT_Z);
	const y = C.y + s * (LIGHT_Y - C.y);
	if (y < FLOOR_EDGE.y0 || y > FLOOR_EDGE.y1) {
		return [];
	}
	const out: { x: number; y: number; rx: number; ry: number }[] = [];
	for (let lx = X0 + LIGHT_FIRST; lx < X1; lx += LIGHT_GAP) {
		const x = C.x + s * (lx - C.x);
		if (x < FLOOR_EDGE.x0 || x > FLOOR_EDGE.x1) {
			continue;
		}
		const p = project(cam, { x, y, z: 0 });
		const near = project(cam, { x, y: y + GLINT_R, z: 0 });
		// (A light's reflection in a floor runs on toward the camera as a
		// streak, narrower than it is long - near the camera too, where the
		// floor is seen from above and it would otherwise come out a round
		// white spot.)
		const rx = GLINT_R * p.k * GLINT_NARROW;
		const ry = Math.max(rx * GLINT_LONG, (near.y - p.y) * GLINT_DRAWN);
		if (p.x + rx < 0 || p.x - rx > cam.viewW || rx < 0.5) {
			continue;
		}
		out.push({ x: p.x, y: p.y, rx, ry });
	}
	return out;
};
export const drawGlints = (p: Painter, cam: Camera) => {
	const glints = glintsAt(cam);
	if (glints.length === 0) {
		return;
	}
	const sprite = glintSprite();
	for (const g of glints) {
		p.sprite(
			sprite,
			0,
			0,
			sprite.width,
			sprite.height,
			g.x - g.rx,
			g.y - g.ry,
			2 * g.rx,
			2 * g.ry,
			undefined,
			GLINT_ALPHA,
		);
	}
};

// A soft dark patch on the floor under something: a player's feet, the ball.
export const drawShadow = (
	ctx: PicPen,
	cam: Camera,
	x: number,
	y: number,
	radius: number,
	strength: number,
	// (Up on a stage: on its floor.)
	z = 0,
) => {
	if (strength <= 0.01) {
		return;
	}
	const c = project(cam, { x, y, z });
	const near = project(cam, { x, y: y + radius, z });
	const far = project(cam, { x, y: y - radius, z });
	const rx = radius * c.k;
	const ry = Math.max(0.5, Math.abs(near.y - far.y) / 2);
	ctx.save();
	ctx.translate(c.x, c.y);
	ctx.scale(1, ry / rx);
	const g = ctx.createRadialGradient(0, 0, 0, 0, 0, rx);
	g.addColorStop(0, `rgba(0,0,0,${0.5 * strength})`);
	g.addColorStop(0.6, `rgba(0,0,0,${0.3 * strength})`);
	g.addColorStop(1, "rgba(0,0,0,0)");
	ctx.fillStyle = g;
	ctx.beginPath();
	ctx.arc(0, 0, rx, 0, Math.PI * 2);
	ctx.fill();
	ctx.restore();
};
