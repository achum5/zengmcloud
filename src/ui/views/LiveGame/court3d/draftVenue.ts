import { makeCourtRng } from "../courtRng.ts";
import { drawFan, END_WALL, LED_WALL, RIBBON, type Fan } from "./arena.ts";
import { depthOf, project, type Camera } from "./camera.ts";
import type { CrowdFace } from "./crowdFaces.ts";
import {
	familyAt,
	JET_MS,
	JETS,
	MARK,
	PODIUM,
	seatAt,
	SEATS,
	STAGE,
	STEPS,
	TABLE_H,
	TABLE_R,
	TABLES,
	groundAt,
	type DraftRoom,
} from "./draftStage.ts";
import { lightness, shade } from "./figure.ts";
import { COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { logoPicture } from "./logoPicture.ts";
import { drawTexturedPlane, type TexturedPlane } from "./planes.ts";
import { drawChair, type Venue } from "./scene.ts";

// THE DRAFT'S ROOM (see draftStage.ts): the building's floor given over to
// the green room - round tables in charcoal cloths, a gold ball on a clear
// block in the middle of each, black padded folding chairs round them,
// families and agents sat in them - and at the far end the stage, as the
// draft's stages are built (the photos of 2019's, 2022's and the 2026
// broadcast): a steel arch over it all, light boxes up in the underside of
// it; under the arch the board, white, every pick of the round on it - its
// number, its team's logo, the man taken with it once he has been; under
// the board the LED wall in the picking team's colors with its logo the
// size of a house; tall LED panels either side of it, angled in, the team -
// and, once his name is read, the pick - on them. A dark podium before a
// pale panel and the team's color either side of it, steps down the middle
// of the stage's front, a line of light along its lip. Stands full all the
// way round; the house lights down; the stage lit.
//
// All of it painted once, a few pictures stood up in the world, and the
// people round the tables each a picture of their own (as the courtside seats
// are - see courtsideFor), sat facing in or, on the near side, their backs to
// the cameras.

// A pick of the round on the board: whose it is, and the man taken with it
// (see common/draftNight.ts roundBoard).
export type BoardRow = {
	overall: number;
	abbrev: string;
	colors?: [string, string, string];
	logo?: string;
	name?: string;
	now?: boolean;
};

export type DraftVenueInfo = {
	season: number;
	team: {
		region: string;
		name: string;
		abbrev: string;
		colors: [string, string, string];
	};
	// The team's logo, drawn big - if it can be.
	logo?: HTMLCanvasElement;
	// The board: every pick of the round - and each team's logo, small, for
	// it, those that could be had (see boardLogos).
	board: BoardRow[];
	logos?: Map<string, HTMLCanvasElement>;
	// The pick (a walk-out): his name, up on the panels once it is read.
	pick?: string;
	faces?: CrowdFace[];
};

// Each team's logo on the board, small: as many as can be had (a logo from
// a site that won't let it be read back goes without - see logoPicture).
export const boardLogos = async (
	rows: readonly { logo?: string }[],
): Promise<Map<string, HTMLCanvasElement>> => {
	const urls = [...new Set(rows.flatMap((r) => (r.logo ? [r.logo] : [])))];
	const got = await Promise.all(urls.map((u) => logoPicture(u, 64)));
	const out = new Map<string, HTMLCanvasElement>();
	urls.forEach((u, i) => {
		const c = got[i];
		if (c) {
			out.set(u, c);
		}
	});
	return out;
};

// A wall standing at `y` facing the cameras, from x0 to x1 and z0 up to z1,
// a picture `w` by `h` px laid on it.
const wall = (
	x0: number,
	x1: number,
	y: number,
	z0: number,
	z1: number,
	w: number,
	h: number,
): TexturedPlane => ({
	origin: { x: x0, y, z: z1 },
	alongX: { x: (x1 - x0) / w, y: 0, z: 0 },
	alongY: { x: 0, y: 0, z: -(z1 - z0) / h },
	w,
	h,
});

const canvas = (w: number, h: number) => {
	const c = document.createElement("canvas");
	c.width = w;
	c.height = h;
	return c;
};
const rgba = (hex: string, a: number) => {
	const h = hex.replace("#", "");
	const full =
		h.length === 3
			? h
					.split("")
					.map((ch) => ch + ch)
					.join("")
			: h.padEnd(6, "0");
	const n = Number.parseInt(full.slice(0, 6), 16);
	return Number.isFinite(n)
		? `rgba(${(n >> 16) & 255}, ${(n >> 8) & 255}, ${n & 255}, ${a})`
		: `rgba(255,255,255,${a})`;
};
const inkOn = (c: string) => (lightness(c) > 0.62 ? "#111216" : "#ffffff");

// The team's colors as an LED wall shows them: its main color, unless that
// is next to black - then its second.
const ledColors = (colors: [string, string, string]): [string, string] => {
	const [a, b, c] = colors;
	const main = lightness(a) < 0.1 ? b : a;
	const accent = main === a ? (lightness(b) < 0.1 ? c : b) : c;
	return [main, accent === main ? "#ffffff" : accent];
};

// The team's color for the dots either side of the podium: its first, if
// that is a color and not near white or black - its boldest otherwise.
const rgbOf = (hex: string): [number, number, number] => {
	const m = /rgba\((\d+), (\d+), (\d+)/.exec(rgba(hex, 1));
	return m ? [+m[1]!, +m[2]!, +m[3]!] : [255, 255, 255];
};
const boldColor = (colors: [string, string, string], main: string) => {
	const scoreOf = (c: string) => {
		const [r, g, b] = rgbOf(c);
		const chroma = (Math.max(r, g, b) - Math.min(r, g, b)) / 255;
		const l = lightness(c);
		return l < 0.06 || l > 0.85 ? 0 : chroma * (1 - Math.abs(l - 0.35));
	};
	if (scoreOf(colors[0]) > 0.2) {
		return colors[0];
	}
	let best = main;
	let score = -1;
	for (const c of colors) {
		const s = scoreOf(c);
		if (s > score) {
			score = s;
			best = c;
		}
	}
	return score > 0.12 ? best : main;
};

// The logo fit in a box round (cx, cy).
const drawLogo = (
	g: CanvasRenderingContext2D,
	logo: HTMLCanvasElement | undefined,
	cx: number,
	cy: number,
	size: number,
	fallback: string,
	ink: string,
) => {
	if (logo) {
		const k = size / Math.max(logo.width, logo.height);
		const w = logo.width * k;
		const h = logo.height * k;
		g.imageSmoothingEnabled = true;
		g.drawImage(logo, cx - w / 2, cy - h / 2, w, h);
		return;
	}
	g.fillStyle = ink;
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.font = `900 ${Math.round(size * 0.42)}px sans-serif`;
	g.fillText(fallback, cx, cy);
};

// Words as big as fit across `w` px, no bigger than `size`.
const fitText = (
	g: CanvasRenderingContext2D,
	text: string,
	x: number,
	y: number,
	w: number,
	size: number,
	weight = 900,
) => {
	let s = size;
	g.font = `${weight} ${s}px sans-serif`;
	const m = g.measureText(text).width;
	if (m > w) {
		s = Math.max(6, Math.floor((s * w) / m));
		g.font = `${weight} ${s}px sans-serif`;
	}
	g.fillText(text, x, y);
};

// The look of an LED panel up close: its rows of lights.
const ledRows = (g: CanvasRenderingContext2D, w: number, h: number) => {
	g.fillStyle = "rgba(0, 0, 0, 0.18)";
	for (let y = 0; y < h; y += 3) {
		g.fillRect(0, y, w, 1);
	}
};

// ---- the stage's pictures -------------------------------------------------

// The LED wall behind the stage (feet), up to the board.
const WALL = { x0: STAGE.x0 - 6, x1: STAGE.x1 + 6, z1: STAGE.z + 21 };
const WALL_PX = 10;
// The board (2019's), under the arch and over the wall: white, every pick of
// the round on it in columns - its number, its team's logo, the man taken
// with it - its frame steel.
export const BOARD = {
	x0: 28.5,
	x1: 65.5,
	y: STAGE.y0 - 0.05,
	z0: 25.6,
	z1: 35.6,
};
const BOARD_PX = 32;
// The arch over it all: a band of brushed steel from the tops of the panels
// either side of the stage up over the board - a circle's arc, centered so
// far down (x, z), so big round, the band so deep, from its face back to
// the wall - and in the underside of it, between its ribs, boxes of light.
export const ARCH = {
	cx: (STAGE.x0 + STAGE.x1) / 2,
	zc: -0.5,
	r: 43.5,
	band: 2.2,
	half: 30,
	y0: -3.5,
	y1: STAGE.y0 - 0.6,
	bays: 8,
	lit: [1, 3, 4, 6],
};
const ARCH_ENDS = Math.asin(ARCH.half / ARCH.r);
const archAt = (a: number, r: number, y: number): Pt3 => ({
	x: ARCH.cx + r * Math.sin(a),
	y,
	z: ARCH.zc + r * Math.cos(a),
});
// The panels either side, under the ends of the arch, angled in at the
// room: each from its outer front corner to its inner back one, up to the
// arch.
const SIDE_Z = ARCH.zc + Math.sqrt(ARCH.r ** 2 - ARCH.half ** 2);
const SIDES: [Pt, Pt][] = [
	[
		{ x: ARCH.cx - 34, y: -1.6 },
		{ x: ARCH.cx - 24, y: -9.8 },
	],
	[
		{ x: ARCH.cx + 24, y: -9.8 },
		{ x: ARCH.cx + 34, y: -1.6 },
	],
];
const SIDE_PX = 16;
const SIDE_W = Math.hypot(10, 8.2);
const SIDE_H = SIDE_Z - STAGE.z;
// The stage as it is built: out under the panels either side of the part
// of it anybody walks on (see STAGE).
const DECK = { x0: ARCH.cx - 35, x1: ARCH.cx + 35 };

const paintWall = (info: DraftVenueInfo, main: string, accent: string) => {
	const w = Math.round((WALL.x1 - WALL.x0) * WALL_PX);
	const h = Math.round((WALL.z1 - STAGE.z) * WALL_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	g.fillStyle = "#05060b";
	g.fillRect(0, 0, w, h);
	// The middle panel, the logo on it as big as it goes.
	const mid = (MARK.x - 0.6 - WALL.x0) * WALL_PX;
	const pw = 22 * WALL_PX;
	const glow = g.createRadialGradient(
		mid,
		h * 0.48,
		10,
		mid,
		h * 0.48,
		pw * 0.7,
	);
	glow.addColorStop(0, shade(main, 0.28));
	glow.addColorStop(0.55, main);
	glow.addColorStop(1, shade(main, -0.45));
	g.fillStyle = glow;
	g.beginPath();
	g.roundRect(mid - pw / 2, 8, pw, h - 16, 12);
	g.fill();
	// Its edges lit in the second color.
	g.strokeStyle = accent;
	g.lineWidth = 4;
	g.stroke();
	drawLogo(g, info.logo, mid, h * 0.5, h * 0.8, info.team.abbrev, inkOn(main));
	// The wings either side: panels raked back at an angle, the second color
	// in a band across each, the team's name on them.
	const wing = (left: boolean) => {
		const s = left ? -1 : 1;
		const inner = mid + s * (pw / 2 + 10);
		const outer = left ? 6 : w - 6;
		g.fillStyle = shade(main, -0.22);
		g.beginPath();
		g.moveTo(inner, 14);
		g.lineTo(outer, 40);
		g.lineTo(outer, h - 30);
		g.lineTo(inner, h - 12);
		g.closePath();
		g.fill();
		g.fillStyle = accent;
		g.beginPath();
		g.moveTo(inner, h * 0.62);
		g.lineTo(outer, h * 0.7);
		g.lineTo(outer, h * 0.7 + 10);
		g.lineTo(inner, h * 0.62 + 10);
		g.closePath();
		g.fill();
		const cx = (inner + outer) / 2;
		const room = Math.abs(outer - inner) - 24;
		g.fillStyle = inkOn(shade(main, -0.22));
		g.textAlign = "center";
		g.textBaseline = "middle";
		fitText(
			g,
			(left ? info.team.region : info.team.name).toUpperCase(),
			cx,
			h * 0.36,
			room,
			44,
		);
		g.globalAlpha = 0.8;
		fitText(g, `${info.season} DRAFT`, cx, h * 0.84, room * 0.8, 20, 800);
		g.globalAlpha = 1;
	};
	wing(true);
	wing(false);
	// A strip of lights along the top.
	g.fillStyle = "rgba(255, 255, 255, 0.85)";
	for (let x = 8; x < w; x += 14) {
		g.fillRect(x, 2, 4, 3);
	}
	ledRows(g, w, h);
	return c;
};

// Behind the podium, its own backdrop: a pale stone panel no wider than the
// man reading, lit, and a panel of the team's color either side of it - rows
// of dots of light all over them - the commissioner read out in front of it.
export const BACKDROP = {
	x0: PODIUM.x - 1.35,
	x1: PODIUM.x + 1.35,
	y: PODIUM.y - PODIUM.d / 2 - 2.4,
	z0: STAGE.z,
	z1: STAGE.z + 13,
	side: 4.6,
};
const BACKDROP_PX = 24;
const paintBackdrop = () => {
	const w = Math.round((BACKDROP.x1 - BACKDROP.x0) * BACKDROP_PX);
	const h = Math.round((BACKDROP.z1 - BACKDROP.z0) * BACKDROP_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, w, 0);
	grad.addColorStop(0, "#d4d6da");
	grad.addColorStop(0.45, "#f1f2f3");
	grad.addColorStop(1, "#c9cbd0");
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	// A stone's grain to it: streaks down it, flecks.
	const rng = makeCourtRng("draft|backdrop");
	for (let i = 0; i < 60; i++) {
		g.fillStyle = `rgba(90, 92, 100, ${0.04 + rng() * 0.06})`;
		g.fillRect(rng() * w, rng() * h, 1 + rng() * 2, 8 + rng() * 40);
	}
	for (let i = 0; i < 1600; i++) {
		g.fillStyle = `rgba(0, 0, 0, ${0.04 + rng() * 0.07})`;
		g.fillRect(rng() * w, rng() * h, 1 + rng() * 2, 1 + rng() * 2);
	}
	// Its edges: lit down the one, in shadow down the other.
	g.fillStyle = "rgba(255, 255, 255, 0.6)";
	g.fillRect(0, 0, 3, h);
	g.fillStyle = "#26272d";
	g.fillRect(w - 5, 0, 5, h);
	return c;
};
const paintDots = (main: string) => {
	const w = Math.round(BACKDROP.side * BACKDROP_PX);
	const h = Math.round((BACKDROP.z1 - BACKDROP.z0) * BACKDROP_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, 0, h);
	grad.addColorStop(0, shade(main, 0.2));
	grad.addColorStop(0.6, main);
	grad.addColorStop(1, shade(main, -0.3));
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	// The dots: each a dark hole with the light catching under it.
	const step = 8;
	for (let y = step / 2; y < h; y += step) {
		for (let x = step / 2; x < w; x += step) {
			g.fillStyle = "rgba(255, 255, 255, 0.16)";
			g.beginPath();
			g.arc(x, y + 0.8, 2.1, 0, Math.PI * 2);
			g.fill();
			g.fillStyle = "rgba(0, 0, 0, 0.45)";
			g.beginPath();
			g.arc(x, y, 1.9, 0, Math.PI * 2);
			g.fill();
		}
	}
	return c;
};

// The podium: a dark wood lectern, two bands of brushed steel round its top,
// the team's logo small low on its front.
const paintPodium = (info: DraftVenueInfo, main: string) => {
	const px = 24;
	const w = Math.round(PODIUM.w * px);
	const h = Math.round(PODIUM.h * px);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, w, 0);
	grad.addColorStop(0, "#1a1716");
	grad.addColorStop(0.5, "#2b2624");
	grad.addColorStop(1, "#171413");
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	// The wood's grain.
	const rng = makeCourtRng("draft|podium");
	for (let i = 0; i < 40; i++) {
		g.fillStyle = `rgba(255, 240, 220, ${0.015 + rng() * 0.03})`;
		g.fillRect(0, rng() * h, w, 1);
	}
	for (const y of [0.04, 0.1]) {
		g.fillStyle = "#d9dadd";
		g.fillRect(0, Math.round(h * y), w, 2);
		g.fillStyle = "#7d7e84";
		g.fillRect(0, Math.round(h * y) + 2, w, 1);
	}
	g.fillStyle = "#0b0c10";
	g.fillRect(0, h - 6, w, 6);
	drawLogo(
		g,
		info.logo,
		w / 2,
		h * 0.6,
		w * 0.32,
		info.team.abbrev,
		inkOn(main),
	);
	return c;
};

const FASCIA_PX = 12;
const paintFascia = (info: DraftVenueInfo, main: string) => {
	const w = Math.round((DECK.x1 - DECK.x0) * FASCIA_PX);
	const h = Math.round(STAGE.z * FASCIA_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	g.fillStyle = "#0a0b11";
	g.fillRect(0, 0, w, h);
	// The line of light along its lip, a line of the team's color under it.
	const lip = g.createLinearGradient(0, 0, 0, 12);
	lip.addColorStop(0, "#e8f6ff");
	lip.addColorStop(0.45, "#7ccaff");
	lip.addColorStop(1, "rgba(60, 140, 255, 0)");
	g.fillStyle = lip;
	g.fillRect(0, 0, w, 12);
	g.fillStyle = main;
	g.fillRect(0, h - 4, w, 4);
	g.fillStyle = "rgba(255, 255, 255, 0.2)";
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.font = `800 ${Math.round(h * 0.42)}px sans-serif`;
	for (let x = 70; x < w; x += 150) {
		g.fillText(`${info.season} DRAFT`, x, h * 0.58);
	}
	return c;
};

// The panels either side (2019's, where it had the league's stars; the
// 2026 broadcast's side screens): the team on the clock in its colors, its
// logo, its name - and once his name is read, his, the logo over it.
const paintSide = (
	info: DraftVenueInfo,
	main: string,
	accent: string,
	pick: string | undefined,
) => {
	const w = Math.round(SIDE_W * SIDE_PX);
	const h = Math.round(SIDE_H * SIDE_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, 0, h);
	grad.addColorStop(0, shade(main, 0.12));
	grad.addColorStop(0.55, main);
	grad.addColorStop(1, shade(main, -0.55));
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	// A slash of the second color across it, and a thinner one under.
	g.fillStyle = accent;
	g.beginPath();
	g.moveTo(0, h * 0.5);
	g.lineTo(w, h * 0.42);
	g.lineTo(w, h * 0.42 + 14);
	g.lineTo(0, h * 0.5 + 14);
	g.closePath();
	g.fill();
	g.globalAlpha = 0.5;
	g.beginPath();
	g.moveTo(0, h * 0.5 + 24);
	g.lineTo(w, h * 0.42 + 24);
	g.lineTo(w, h * 0.42 + 29);
	g.lineTo(0, h * 0.5 + 29);
	g.closePath();
	g.fill();
	g.globalAlpha = 1;
	drawLogo(
		g,
		info.logo,
		w / 2,
		h * 0.25,
		w * 0.78,
		info.team.abbrev,
		inkOn(main),
	);
	g.fillStyle = inkOn(main);
	g.textAlign = "center";
	g.textBaseline = "middle";
	const room = w - 22;
	if (pick) {
		// His name, first over last.
		const at = pick.indexOf(" ");
		const first = at > 0 ? pick.slice(0, at) : "";
		const last = at > 0 ? pick.slice(at + 1) : pick;
		if (first) {
			fitText(g, first.toUpperCase(), w / 2, h * 0.62, room, 26, 800);
		}
		fitText(g, last.toUpperCase(), w / 2, h * 0.69, room, 40);
	} else {
		fitText(g, info.team.region.toUpperCase(), w / 2, h * 0.62, room, 30, 800);
		fitText(g, info.team.name.toUpperCase(), w / 2, h * 0.69, room, 40);
	}
	g.globalAlpha = 0.75;
	fitText(g, `${info.season} DRAFT`, w / 2, h * 0.86, room * 0.8, 20, 800);
	g.globalAlpha = 1;
	ledRows(g, w, h);
	// Its frame.
	g.strokeStyle = "#a4a8b0";
	g.lineWidth = 6;
	g.strokeRect(3, 3, w - 6, h - 6);
	g.strokeStyle = "#3a3d44";
	g.lineWidth = 2;
	g.strokeRect(7, 7, w - 14, h - 14);
	return c;
};

// A team's logo on the board, in a box - or, if it couldn't be had, its
// abbreviation on its color.
const boardLogo = (
	g: CanvasRenderingContext2D,
	row: BoardRow,
	logos: Map<string, HTMLCanvasElement> | undefined,
	x: number,
	y: number,
	size: number,
) => {
	const img = row.logo ? logos?.get(row.logo) : undefined;
	if (img) {
		const k = size / Math.max(img.width, img.height);
		g.drawImage(
			img,
			x + (size - img.width * k) / 2,
			y + (size - img.height * k) / 2,
			img.width * k,
			img.height * k,
		);
		return;
	}
	const col = row.colors?.[0] ?? "#555a66";
	g.fillStyle = col;
	g.beginPath();
	g.arc(x + size / 2, y + size / 2, size * 0.46, 0, Math.PI * 2);
	g.fill();
	g.fillStyle = inkOn(col);
	g.textAlign = "center";
	g.textBaseline = "middle";
	fitText(
		g,
		row.abbrev,
		x + size / 2,
		y + size / 2 + 1,
		size * 0.8,
		size * 0.42,
	);
};

const CONDENSED = 0.72;
// THE BOARD: white, the year's draft across the top, the team's colors in
// at either end; under it the round's picks in columns, down and then
// across - each its number white on black, its team's logo and, once he has
// been taken, the man taken with it. The pick being made in the team's
// colors till his name is in (`named`).
const paintBoard = (
	info: DraftVenueInfo,
	main: string,
	accent: string,
	named: boolean,
) => {
	const w = Math.round((BOARD.x1 - BOARD.x0) * BOARD_PX);
	const h = Math.round((BOARD.z1 - BOARD.z0) * BOARD_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	// Its steel frame, and the face in it.
	const frame = 12;
	const steel = g.createLinearGradient(0, 0, 0, h);
	steel.addColorStop(0, "#b9bcc3");
	steel.addColorStop(1, "#6e727a");
	g.fillStyle = steel;
	g.fillRect(0, 0, w, h);
	const fw = w - frame * 2;
	const fh = h - frame * 2;
	const face = g.createLinearGradient(0, frame, 0, frame + fh);
	face.addColorStop(0, "#ffffff");
	face.addColorStop(1, "#e6e8ec");
	g.fillStyle = face;
	g.fillRect(frame, frame, fw, fh);
	// The team's colors in at either end, fading into the white.
	const wedge = (left: boolean, col: string) => {
		const x0 = left ? frame : w - frame;
		const s = left ? 1 : -1;
		const fade = g.createLinearGradient(x0, 0, x0 + s * 120, 0);
		fade.addColorStop(0, col);
		fade.addColorStop(0.55, col);
		fade.addColorStop(1, rgba(col, 0));
		g.fillStyle = fade;
		g.beginPath();
		g.moveTo(x0, frame);
		g.lineTo(x0 + s * 120, frame);
		g.lineTo(x0 + s * 40, frame + fh);
		g.lineTo(x0, frame + fh);
		g.closePath();
		g.fill();
	};
	wedge(true, main);
	wedge(false, accent === "#ffffff" ? main : accent);
	// The year's draft along the top.
	const ink = lightness(main) < 0.72 ? main : "#1b2240";
	g.textBaseline = "middle";
	g.font = "900 46px sans-serif";
	const year = String(info.season);
	const word = "DRAFT ";
	const ww = g.measureText(word).width;
	const yw = g.measureText(year).width;
	const hx = w / 2 - (ww + yw) / 2;
	g.textAlign = "left";
	g.fillStyle = "#1b2240";
	g.fillText(word, hx, frame + 34);
	g.fillStyle = ink;
	g.fillText(year, hx + ww, frame + 34);
	// The picks: so many rows down (five for a league's thirty, more for a
	// bigger one), and as many columns as that takes.
	const rows = info.board;
	const n = rows.length;
	const down = Math.max(5, Math.ceil(n / 6));
	const across = Math.max(1, Math.ceil(n / down));
	const top = frame + 66;
	const left = frame + 48;
	const colW = (fw - 96) / across;
	const rowH = (frame + fh - 10 - top) / down;
	const box = Math.round(rowH * 0.78);
	rows.forEach((r, i) => {
		const x = left + Math.floor(i / down) * colW;
		const y = top + (i % down) * rowH + (rowH - box) / 2;
		const barX = x + box + 4;
		const barW = colW - box - 8;
		const on = r.now && !named;
		const name = r.now && !named ? undefined : r.name;
		// Its number.
		g.fillStyle = "#121318";
		g.fillRect(x, y, box, box);
		g.fillStyle = "#ffffff";
		g.textAlign = "center";
		g.textBaseline = "middle";
		fitText(
			g,
			String(r.overall),
			x + box / 2,
			y + box / 2 + 1,
			box - 4,
			box * 0.62,
		);
		// Its bar: the team's logo, the man - or the team on the clock in its
		// colors.
		g.fillStyle = on ? main : "#ffffff";
		g.fillRect(barX, y, barW, box);
		g.strokeStyle = on ? accent : "#c4c8cf";
		g.lineWidth = on ? 3 : 1.5;
		g.strokeRect(barX + 0.75, y + 0.75, barW - 1.5, box - 1.5);
		boardLogo(g, r, info.logos, barX + 4, y + 3, box - 6);
		g.textAlign = "left";
		const tx = barX + box + 2;
		const room = barW - box - 6;
		// (Narrow letters, as the board's are.)
		const say = (text: string, size: number, weight: number) => {
			g.save();
			g.translate(tx, y + box / 2 + 1);
			g.scale(CONDENSED, 1);
			fitText(g, text, 0, 0, room / CONDENSED, size, weight);
			g.restore();
		};
		if (name) {
			g.fillStyle = "#14161c";
			say(name.toUpperCase(), box * 0.72, 800);
		} else if (on) {
			g.fillStyle = inkOn(main);
			say("ON THE CLOCK", box * 0.56, 800);
		} else {
			g.fillStyle = "#a3a8b1";
			say(r.abbrev, box * 0.56, 700);
		}
	});
	ledRows(g, w, h);
	return c;
};

// The light boxes up in the arch: a steel frame, a grid of panes lit from
// inside it, warm.
const paintLightBox = () => {
	const w = 160;
	const h = 120;
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	g.fillStyle = "#3b3e45";
	g.fillRect(0, 0, w, h);
	const cols = 4;
	const rowsN = 3;
	const pad = 8;
	const gap = 5;
	const pw = (w - pad * 2 - gap * (cols - 1)) / cols;
	const ph = (h - pad * 2 - gap * (rowsN - 1)) / rowsN;
	for (let j = 0; j < rowsN; j++) {
		for (let i = 0; i < cols; i++) {
			const x = pad + i * (pw + gap);
			const y = pad + j * (ph + gap);
			const glow = g.createRadialGradient(
				x + pw / 2,
				y + ph / 2,
				1,
				x + pw / 2,
				y + ph / 2,
				pw * 0.75,
			);
			glow.addColorStop(0, "#fff8e8");
			glow.addColorStop(1, "#cfc4ad");
			g.fillStyle = glow;
			g.fillRect(x, y, pw, ph);
		}
	}
	g.strokeStyle = "#9a9ea6";
	g.lineWidth = 4;
	g.strokeRect(2, 2, w - 4, h - 4);
	return c;
};

// On every table, in the middle of it: a gold ball on a clear block (2022's
// tables) - and a bottle of water or two.
const SPRITE_PX = 40;
const paintCenterpiece = () => {
	const w = Math.round(1.2 * SPRITE_PX);
	const h = Math.round(1.45 * SPRITE_PX);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const px = SPRITE_PX;
	const cx = w / 2;
	// The block: a six-sided slab of clear plastic, its top and its faces.
	const bw = 0.5 * px;
	const bh = 0.42 * px;
	const by = h - 0.08 * px;
	g.fillStyle = "rgba(238, 236, 228, 0.55)";
	g.beginPath();
	g.moveTo(cx - bw, by - bh);
	g.lineTo(cx + bw, by - bh);
	g.lineTo(cx + bw, by - 0.08 * px);
	g.lineTo(cx + bw * 0.5, by);
	g.lineTo(cx - bw * 0.5, by);
	g.lineTo(cx - bw, by - 0.08 * px);
	g.closePath();
	g.fill();
	g.fillStyle = "rgba(255, 255, 255, 0.75)";
	g.fillRect(cx - bw * 0.5, by - bh, 2, bh);
	g.fillRect(cx + bw * 0.5 - 2, by - bh, 2, bh);
	g.fillStyle = "rgba(255, 252, 240, 0.85)";
	g.beginPath();
	g.ellipse(cx, by - bh, bw, 0.1 * px, 0, 0, Math.PI * 2);
	g.fill();
	// The ball: gold, the light on it from up and to the left, its seams.
	const r = 0.39 * px;
	const bcy = by - bh - r + 0.04 * px;
	const ball = g.createRadialGradient(
		cx - r * 0.35,
		bcy - r * 0.4,
		r * 0.1,
		cx,
		bcy,
		r,
	);
	ball.addColorStop(0, "#fff2b8");
	ball.addColorStop(0.35, "#e2b44c");
	ball.addColorStop(0.8, "#a8781f");
	ball.addColorStop(1, "#6e4c12");
	g.fillStyle = ball;
	g.beginPath();
	g.arc(cx, bcy, r, 0, Math.PI * 2);
	g.fill();
	g.save();
	g.beginPath();
	g.arc(cx, bcy, r, 0, Math.PI * 2);
	g.clip();
	g.strokeStyle = "rgba(70, 45, 10, 0.75)";
	g.lineWidth = 1.4;
	g.beginPath();
	g.moveTo(cx, bcy - r);
	g.lineTo(cx, bcy + r);
	g.moveTo(cx - r, bcy);
	g.lineTo(cx + r, bcy);
	g.stroke();
	for (const s of [-1, 1]) {
		g.beginPath();
		g.ellipse(cx + s * r * 1.05, bcy, r * 0.62, r * 1.05, 0, 0, Math.PI * 2);
		g.stroke();
	}
	g.restore();
	return c;
};
const paintBottle = () => {
	const px = SPRITE_PX;
	const w = Math.round(0.3 * px);
	const h = Math.round(0.75 * px);
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const bw = 0.2 * px;
	const x = (w - bw) / 2;
	g.fillStyle = "rgba(205, 225, 245, 0.7)";
	g.beginPath();
	g.roundRect(x, 0.16 * px, bw, h - 0.16 * px, 0.05 * px);
	g.fill();
	g.fillStyle = "#f4f6f9";
	g.fillRect(x, 0.36 * px, bw, 0.16 * px);
	g.fillStyle = "#2f6fd6";
	g.fillRect(x + bw * 0.22, 0.06 * px, bw * 0.56, 0.11 * px);
	g.fillStyle = "rgba(255, 255, 255, 0.8)";
	g.fillRect(x + 1, 0.2 * px, 1.5, h - 0.3 * px);
	return c;
};

// The LED boards round the building - along the front of the stands, the
// ribbon between the decks, round the ends - given over to the draft: deep
// blue, lines of light along their edges, the year's draft along them and
// the team on the clock's color between.
// A pool of colored light on the floor, seen from straight over it.
const GLOW_PX = 64;
const paintGlow = (color: string) => {
	const cv = canvas(GLOW_PX, GLOW_PX);
	const g = cv.getContext("2d")!;
	const m = GLOW_PX / 2;
	const grad = g.createRadialGradient(m, m, 0, m, m, m);
	grad.addColorStop(0, rgba(color, 0.22));
	grad.addColorStop(1, rgba(color, 0));
	g.fillStyle = grad;
	g.fillRect(0, 0, GLOW_PX, GLOW_PX);
	return cv;
};

const paintBand = (
	w: number,
	h: number,
	pxPerFt: number,
	info: DraftVenueInfo,
	main: string,
) => {
	const c = canvas(w, h);
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, 0, h);
	grad.addColorStop(0, "#0a1a4a");
	grad.addColorStop(0.5, "#050b22");
	grad.addColorStop(1, "#0a1a4a");
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	const edge = Math.max(1, Math.round(h * 0.1));
	g.fillStyle = "#3d7bff";
	g.fillRect(0, 0, w, edge);
	g.fillRect(0, h - edge, w, edge);
	const every = 34 * pxPerFt;
	g.textAlign = "center";
	g.textBaseline = "middle";
	for (let x = every / 2, i = 0; x < w; x += every, i++) {
		g.fillStyle = "#dfe8ff";
		fitText(
			g,
			`${info.season} DRAFT`,
			x,
			h / 2 + 1,
			every * 0.55,
			h * 0.5,
			900,
		);
		g.fillStyle = main;
		const mx = x + every / 2;
		g.fillRect(mx - 1.2 * pxPerFt, h / 2 - h * 0.09, 2.4 * pxPerFt, h * 0.18);
	}
	ledRows(g, w, h);
	return c;
};

// ---- the people round the tables -----------------------------------------

// Each one's picture this big (feet), this many px to the foot - and the
// nearest in front of a camera one is drawn (feet).
const CELL_W = 2.4;
const CELL_H = 7.2;
const PX = 10;
const GAP = 3;
const COLS_N = 16;
const NEAREST = 2.6;
const SUITS = [
	"#16171b",
	"#1c1f26",
	"#2b2f38",
	"#1f2a44",
	"#3b3f46",
	"#24262c",
];
const SHIRTS = ["#f2f2f0", "#e4e1da", "#cfdcef", "#f2f2f0"];
const DRESSES = [
	"#6b1f2a",
	"#24365c",
	"#f2f2f0",
	"#c9a227",
	"#2f4f4a",
	"#8a3b6b",
	"#d9b8a0",
	"#101012",
	"#b8452e",
];
const SKINS = ["#f1c7a5", "#d9a77f", "#b07a52", "#8a5a3b", "#5e3b26"];
const HAIR = ["#141110", "#221813", "#2f2219", "#4a3322", "#7a5a38", "#b99560"];
const CHAIR = "#1b1c22";

type Guest = {
	at: Pt;
	cell: number;
	// Sat with his back to the cameras (the near side of a table).
	back: boolean;
	// At his family's table: up on their feet when his name is read.
	his: boolean;
	// Of the room, how soon each claps (0 to 1).
	rise: number;
	// Nobody in it: an empty chair.
	empty?: true;
};

export type DraftVenuePaint = {
	wall: HTMLCanvasElement;
	podium: HTMLCanvasElement;
	backdrop: HTMLCanvasElement;
	dots: HTMLCanvasElement;
	fascia: HTMLCanvasElement;
	// The board, and the panels either side - and each again once his name
	// is in (the same, between picks).
	board: HTMLCanvasElement;
	boardIn: HTMLCanvasElement;
	side: HTMLCanvasElement;
	sideIn: HTMLCanvasElement;
	lightBox: HTMLCanvasElement;
	centerpiece: HTMLCanvasElement;
	bottle: HTMLCanvasElement;
	// The pools of colored light going over the floor: the team's, and blue.
	glows: [HTMLCanvasElement, HTMLCanvasElement];
	// The building's own boards (see Venue.boards).
	bands: {
		wall: HTMLCanvasElement;
		ribbon: HTMLCanvasElement;
		end: HTMLCanvasElement;
	};
	// Each of them sat, sat clapping, and up on their feet both ways they wave.
	sat: HTMLCanvasElement;
	clap: HTMLCanvasElement;
	up: HTMLCanvasElement;
	wave: HTMLCanvasElement;
	guests: Guest[];
	main: string;
	accent: string;
};

// A black padded folding chair (2022's), nobody in it: from the front, its
// seat and the back behind it; from behind, its back.
const emptyChair = (
	g: CanvasRenderingContext2D,
	x: number,
	floor: number,
	px: number,
	back: boolean,
) => {
	g.strokeStyle = "#0c0c0f";
	g.lineWidth = 0.09 * px;
	for (const s of [-1, 1]) {
		g.beginPath();
		g.moveTo(x + s * 0.6 * px, floor);
		g.lineTo(x + s * 0.62 * px, floor - 2.95 * px);
		g.stroke();
	}
	if (!back) {
		g.fillStyle = "#2c2d34";
		g.beginPath();
		g.roundRect(
			x - 0.72 * px,
			floor - 1.62 * px,
			1.44 * px,
			0.32 * px,
			0.08 * px,
		);
		g.fill();
	}
	g.fillStyle = CHAIR;
	g.beginPath();
	g.roundRect(x - 0.7 * px, floor - 3.05 * px, 1.4 * px, 1.1 * px, 0.18 * px);
	g.fill();
	g.fillStyle = "rgba(255, 255, 255, 0.08)";
	g.fillRect(x - 0.6 * px, floor - 2.98 * px, 1.2 * px, 0.08 * px);
	if (back) {
		g.fillStyle = "#18181d";
		g.fillRect(x - 0.62 * px, floor - 1.5 * px, 1.24 * px, 0.14 * px);
	}
};

export const paintDraftVenue = (
	info: DraftVenueInfo,
	room: DraftRoom,
): DraftVenuePaint => {
	const [main, accent] = ledColors(info.team.colors);
	const rng = makeCourtRng(
		`draft|${info.season}|${info.team.abbrev}|${info.team.name}`,
	);
	const pick = <T>(a: readonly T[]): T => a[Math.floor(rng() * a.length)]!;

	const guests: Guest[] = [];
	for (const table of TABLES) {
		// (Those at the tables the cameras come in close on are there in
		// the flesh - see draftGuests.ts.)
		if (
			room.near?.some((n) => n.table.x === table.x && n.table.y === table.y)
		) {
			continue;
		}
		const family = familyAt(room, table);
		const his = family !== undefined;
		for (const a of family?.guests ?? SEATS) {
			// (Now and then an empty chair - somebody off talking to somebody.)
			const empty = !his && rng() < 0.12;
			const s = seatAt(table, a);
			guests.push({
				at: s,
				cell: guests.length,
				back: Math.sin(a) > 0.2,
				his,
				rise: rng(),
				...(empty ? { empty: true as const } : {}),
			});
		}
	}

	const cw = Math.round(CELL_W * PX);
	const ch = Math.round(CELL_H * PX);
	const rows = Math.ceil(guests.length / COLS_N);
	const atlas = () => canvas(COLS_N * (cw + GAP), rows * (ch + GAP));
	const sat = atlas();
	const clap = atlas();
	const up = atlas();
	const wave = atlas();
	const px = PX;
	const faces = info.faces ?? [];
	for (const gu of guests) {
		const ox = (gu.cell % COLS_N) * (cw + GAP);
		const oy = Math.floor(gu.cell / COLS_N) * (ch + GAP);
		const x = ox + cw / 2;
		const floor = oy + ch;
		const yb = floor - 1.5 * px + 0.5 * px;
		const face = faces.length > 0 ? pick(faces) : undefined;
		const female = face ? face.female === true : rng() < 0.4;
		const skin = face?.skin ?? pick(SKINS);
		const suit = pick(SUITS);
		const fan: Fan = {
			x,
			yb,
			bodyW: (female ? 1.2 : 1.35 + rng() * 0.25) * px,
			color: female ? pick(DRESSES) : pick(SHIRTS),
			skin,
			...(face ? { face } : {}),
			pants: female ? "#18181b" : suit,
			...(female ? {} : { jacket: suit }),
			...(rng() < 0.12 ? { holding: "phone" as const } : {}),
		};
		const hair = pick(HAIR);
		const shoes = "#111114";
		const seatedLegs = (g: CanvasRenderingContext2D) => {
			g.fillStyle = CHAIR;
			g.beginPath();
			g.roundRect(x - 0.85 * px, yb - 2.25 * px, 1.7 * px, 1.9 * px, 0.3 * px);
			g.fill();
			for (const side of [-1, 1]) {
				g.fillStyle = fan.pants;
				g.fillRect(
					x + side * 0.08 * px - (side < 0 ? 0.42 * px : 0),
					yb - 0.5 * px,
					0.42 * px,
					floor - yb + 0.3 * px,
				);
				g.fillStyle = shoes;
				g.fillRect(
					x + side * 0.3 * px - 0.28 * px,
					floor - 0.25 * px,
					0.56 * px,
					0.25 * px,
				);
			}
		};
		// From behind: the back of his coat (or her dress), the back of the
		// head, the chair's back over the bottom of it.
		const backOf = (
			g: CanvasRenderingContext2D,
			standing: boolean,
			armsUp: 0 | 1 | 2,
		) => {
			const ybb = standing ? floor - 2 * px : yb;
			const bodyH = (standing ? 2 : 1.45) * px;
			const lift = standing ? 0.55 * px : 0;
			const top = ybb - bodyH - 0.5 * px - lift;
			const bottom = ybb - 0.5 * px - lift;
			const sw = fan.bodyW / 2;
			const ww = fan.bodyW * 0.4;
			const coat = fan.jacket ?? fan.color;
			if (standing) {
				for (const side of [-1, 1]) {
					g.fillStyle = fan.pants;
					g.fillRect(
						x + side * 0.06 * px - (side < 0 ? 0.4 * px : 0),
						bottom - 0.1 * px,
						0.4 * px,
						floor - bottom,
					);
				}
			}
			g.fillStyle = coat;
			g.beginPath();
			g.moveTo(x - sw, top + 0.32 * px);
			g.quadraticCurveTo(x - sw, top, x - sw + 0.3 * px, top);
			g.lineTo(x + sw - 0.3 * px, top);
			g.quadraticCurveTo(x + sw, top, x + sw, top + 0.32 * px);
			g.lineTo(x + ww, bottom);
			g.lineTo(x - ww, bottom);
			g.closePath();
			g.fill();
			// (A seam down the back, the light on the shoulders.)
			g.fillStyle = shade(coat, -0.18);
			g.fillRect(
				x - 0.03 * px,
				top + 0.3 * px,
				0.06 * px,
				bottom - top - 0.3 * px,
			);
			g.fillStyle = shade(coat, 0.14);
			g.fillRect(x - sw + 0.3 * px, top, fan.bodyW - 0.6 * px, 0.12 * px);
			const headY = top - 0.42 * px;
			g.lineCap = "round";
			if (armsUp) {
				const spread = (armsUp === 1 ? 0.35 : 0.95) * px;
				for (const side of [-1, 1]) {
					const sx = x + (side * fan.bodyW) / 2.4;
					const sy = top + 0.18 * px;
					const hx = sx + side * spread;
					const hy = sy - 1.4 * px;
					g.strokeStyle = coat;
					g.lineWidth = 0.34 * px;
					g.beginPath();
					g.moveTo(sx, sy);
					g.lineTo((sx + hx) / 2 + side * 0.1 * px, (sy + hy) / 2);
					g.lineTo(hx, hy);
					g.stroke();
					g.fillStyle = skin;
					g.beginPath();
					g.arc(hx, hy - 0.1 * px, 0.18 * px, 0, Math.PI * 2);
					g.fill();
				}
			} else {
				g.strokeStyle = shade(coat, -0.1);
				g.lineWidth = 0.3 * px;
				for (const side of [-1, 1]) {
					g.beginPath();
					g.moveTo(x + side * (sw - 0.12 * px), top + 0.22 * px);
					g.lineTo(x + side * (sw + 0.02 * px), top + 0.95 * px);
					g.stroke();
				}
			}
			g.fillStyle = skin;
			g.fillRect(x - 0.13 * px, headY + 0.2 * px, 0.26 * px, 0.32 * px);
			g.fillStyle = hair;
			g.beginPath();
			g.ellipse(
				x,
				headY,
				0.36 * px,
				(female ? 0.46 : 0.4) * px,
				0,
				0,
				Math.PI * 2,
			);
			g.fill();
			if (female && rng() < 0.6) {
				g.fillRect(x - 0.34 * px, headY, 0.68 * px, 0.7 * px);
			}
			if (!standing) {
				// The chair's back, over his.
				g.fillStyle = CHAIR;
				g.beginPath();
				g.roundRect(
					x - 0.85 * px,
					yb - 1.55 * px,
					1.7 * px,
					1.15 * px,
					0.25 * px,
				);
				g.fill();
			}
		};
		const front = (g: CanvasRenderingContext2D, f: Fan) => {
			seatedLegs(g);
			drawFan(g, f, px);
		};
		const standingFront = (g: CanvasRenderingContext2D, arms: 1 | 2) => {
			const hips = floor - 3.05 * px;
			for (const side of [-1, 1]) {
				g.fillStyle = fan.pants;
				g.fillRect(
					x + side * 0.06 * px - (side < 0 ? 0.4 * px : 0),
					hips - 0.1 * px,
					0.4 * px,
					floor - hips,
				);
			}
			drawFan(
				g,
				{
					...fan,
					holding: undefined,
					yb: floor - 2 * px,
					arms: { up: arms, reach: 1.25 + gu.rise * 0.35 },
				},
				px,
			);
		};
		const at = (cv: HTMLCanvasElement) => {
			const g = cv.getContext("2d")!;
			g.save();
			g.beginPath();
			g.rect(ox, oy, cw, ch);
			g.clip();
			return g;
		};
		const gs = at(sat);
		const gc = at(clap);
		const gup = at(up);
		const gw = at(wave);
		if (gu.empty) {
			for (const g of [gs, gc, gup, gw]) {
				emptyChair(g, x, floor, px, gu.back);
			}
		} else if (gu.back) {
			backOf(gs, false, 0);
			backOf(gc, false, 0);
			backOf(gup, true, 1);
			backOf(gw, true, 2);
		} else {
			front(gs, fan);
			front(gc, { ...fan, holding: "clap" });
			standingFront(gup, 1);
			standingFront(gw, 2);
		}
		for (const g of [gs, gc, gup, gw]) {
			g.restore();
		}
	}
	return {
		wall: paintWall(info, main, accent),
		podium: paintPodium(info, main),
		backdrop: paintBackdrop(),
		dots: paintDots(boldColor(info.team.colors, main)),
		fascia: paintFascia(info, main),
		board: paintBoard(info, main, accent, false),
		boardIn: paintBoard(info, main, accent, true),
		side: paintSide(info, main, accent, undefined),
		sideIn: paintSide(info, main, accent, info.pick),
		lightBox: paintLightBox(),
		centerpiece: paintCenterpiece(),
		bottle: paintBottle(),
		glows: [paintGlow(main), paintGlow("#3a6dff")],
		// (All of them px a foot as the building's own are - see paintBoards.)
		bands: {
			wall: paintBand(LED_WALL.w, LED_WALL.h, 12, info, main),
			ribbon: paintBand(RIBBON.w, RIBBON.h, 8, info, main),
			end: paintBand(END_WALL[0].w, END_WALL[0].h, 12, info, main),
		},
		sat,
		clap,
		up,
		wave,
		guests,
		main,
		accent,
	};
};

// ---- drawn ------------------------------------------------------------------

type Ctx = CanvasRenderingContext2D;
const fill = (
	ctx: Ctx,
	cam: Camera,
	pts: Pt3[],
	color: string | CanvasGradient,
) => {
	ctx.fillStyle = color;
	ctx.beginPath();
	for (const p of pts) {
		const q = project(cam, p);
		ctx.lineTo(q.x, q.y);
	}
	ctx.closePath();
	ctx.fill();
};
// A box's faces that the camera sees (its front toward the cameras, its top,
// the side it is on) - the far ones under the near.
const drawBox = (
	ctx: Ctx,
	cam: Camera,
	x0: number,
	x1: number,
	y0: number,
	y1: number,
	z0: number,
	z1: number,
	colors: { front: string; top: string; side: string },
	front?: { img: HTMLCanvasElement; cols: number; rows: number },
) => {
	if (cam.pos.x < x0) {
		fill(
			ctx,
			cam,
			[
				{ x: x0, y: y0, z: z0 },
				{ x: x0, y: y1, z: z0 },
				{ x: x0, y: y1, z: z1 },
				{ x: x0, y: y0, z: z1 },
			],
			colors.side,
		);
	} else if (cam.pos.x > x1) {
		fill(
			ctx,
			cam,
			[
				{ x: x1, y: y0, z: z0 },
				{ x: x1, y: y1, z: z0 },
				{ x: x1, y: y1, z: z1 },
				{ x: x1, y: y0, z: z1 },
			],
			colors.side,
		);
	}
	if (cam.pos.z > z1) {
		fill(
			ctx,
			cam,
			[
				{ x: x0, y: y0, z: z1 },
				{ x: x1, y: y0, z: z1 },
				{ x: x1, y: y1, z: z1 },
				{ x: x0, y: y1, z: z1 },
			],
			colors.top,
		);
	}
	if (front) {
		const pw = front.img.width;
		const ph = front.img.height;
		drawTexturedPlane(
			ctx,
			cam,
			wall(x0, x1, y1, z0, z1, pw, ph),
			front.img,
			front.cols,
			front.rows,
		);
	} else {
		fill(
			ctx,
			cam,
			[
				{ x: x0, y: y1, z: z0 },
				{ x: x1, y: y1, z: z0 },
				{ x: x1, y: y1, z: z1 },
				{ x: x0, y: y1, z: z1 },
			],
			colors.front,
		);
	}
};

// A round table in its charcoal cloth, down to the floor: the gold ball on
// its block in the middle of it, a bottle of water or two.
const CLOTH = "#26272d";
// (Where the bottles stand on it, round from its middle - feet.)
const BOTTLES: Pt[][] = [
	[
		{ x: 1.25, y: 0.5 },
		{ x: -0.9, y: -0.9 },
	],
	[{ x: -1.3, y: 0.3 }],
	[
		{ x: 0.7, y: -1.1 },
		{ x: -1.1, y: 0.7 },
	],
];
const drawTable = (
	ctx: Ctx,
	cam: Camera,
	c: Pt,
	paint: Pick<DraftVenuePaint, "centerpiece" | "bottle">,
) => {
	const toward = Math.atan2(cam.pos.y - c.y, cam.pos.x - c.x);
	const N = 14;
	const ring = (z: number, from: number, to: number) => {
		const out: Pt3[] = [];
		for (let i = 0; i <= N; i++) {
			const a = from + ((to - from) * i) / N;
			out.push({
				x: c.x + TABLE_R * Math.cos(a),
				y: c.y + TABLE_R * Math.sin(a),
				z,
			});
		}
		return out;
	};
	const a0 = toward - Math.PI / 2;
	const a1 = toward + Math.PI / 2;
	const top = ring(TABLE_H, a0, a1);
	const bottom = ring(0, a0, a1).reverse();
	// The skirt: lit from above, darker down to the floor and round the sides.
	const left = project(cam, top[0]!);
	const right = project(cam, top[N]!);
	const g = ctx.createLinearGradient(left.x, 0, right.x, 0);
	g.addColorStop(0, "#0e0e12");
	g.addColorStop(0.35, "#202127");
	g.addColorStop(0.65, "#202127");
	g.addColorStop(1, "#0e0e12");
	fill(ctx, cam, [...top, ...bottom], g);
	fill(ctx, cam, ring(TABLE_H, 0, Math.PI * 2), CLOTH);
	// On it: too small to make out from far enough off.
	const mid = project(cam, { x: c.x, y: c.y, z: TABLE_H });
	if (mid.k < 3) {
		return;
	}
	const sprite = (img: HTMLCanvasElement, at: Pt) => {
		const p = project(cam, { x: at.x, y: at.y, z: TABLE_H });
		const w = (img.width / SPRITE_PX) * p.k;
		const h = (img.height / SPRITE_PX) * p.k;
		ctx.drawImage(img, p.x - w / 2, p.y - h + 0.06 * p.k, w, h);
	};
	const set =
		BOTTLES[Math.abs(Math.round(c.x * 7 + c.y * 3)) % BOTTLES.length]!;
	// (The far ones first.)
	const spots = [
		...set.map((d) => ({
			at: { x: c.x + d.x, y: c.y + d.y },
			img: paint.bottle,
		})),
		{ at: c, img: paint.centerpiece },
	].sort(
		(p, q) =>
			depthOf(cam, { ...q.at, z: TABLE_H }) -
			depthOf(cam, { ...p.at, z: TABLE_H }),
	);
	const smoothing = ctx.imageSmoothingEnabled;
	ctx.imageSmoothingEnabled = true;
	for (const s of spots) {
		sprite(s.img, s.at);
	}
	ctx.imageSmoothingEnabled = smoothing;
};

// A polygon, if all of it is in front of the camera.
const fillSafe = (
	ctx: Ctx,
	cam: Camera,
	pts: Pt3[],
	color: string | CanvasGradient,
) => {
	for (const p of pts) {
		if (depthOf(cam, p) < 0.6) {
			return;
		}
	}
	fill(ctx, cam, pts, color);
};

// Black behind the stage, up to the arch: the drape the set is built against
// (no stands to be seen through it).
const MASK_Y = ARCH.y1 - 0.2;
const drawMask = (ctx: Ctx, cam: Camera) => {
	const N = 16;
	const pts: Pt3[] = [{ x: ARCH.cx - 34, y: MASK_Y, z: 0 }];
	for (let i = 0; i <= N; i++) {
		const a = -ARCH_ENDS + (2 * ARCH_ENDS * i) / N;
		pts.push(archAt(a, ARCH.r, MASK_Y));
	}
	pts.push(
		{ x: ARCH.cx + 34, y: MASK_Y, z: SIDE_Z },
		{ x: ARCH.cx + 34, y: MASK_Y, z: 0 },
	);
	pts.splice(1, 0, { x: ARCH.cx - 34, y: MASK_Y, z: SIDE_Z });
	fillSafe(ctx, cam, pts, "#040406");
};

// THE ARCH: its underside first (seen from under it: dark, its ribs, the
// light boxes between them), then its top (seen from over it), then its
// face toward the room - brushed steel, lit along its top edge.
const ARCH_N = ARCH.bays * 3;
const drawArch = (ctx: Ctx, cam: Camera, lightBox: HTMLCanvasElement) => {
	const inner = ARCH.r - ARCH.band;
	const angle = (i: number) => -ARCH_ENDS + (2 * ARCH_ENDS * i) / ARCH_N;
	// Which way each of its curved faces is seen from: from inside the
	// circle (under it), or outside it (over it).
	const fromAxis = Math.hypot(cam.pos.x - ARCH.cx, cam.pos.z - ARCH.zc);
	const facing = (a: number, r: number, out: boolean) => {
		const p = archAt(a, r, 0);
		const d = (cam.pos.x - p.x) * Math.sin(a) + (cam.pos.z - p.z) * Math.cos(a);
		return out ? d > 0 : d < 0;
	};
	if (fromAxis < inner + 6) {
		for (let i = 0; i < ARCH_N; i++) {
			const a = angle(i);
			const b = angle(i + 1);
			if (!facing((a + b) / 2, inner, false)) {
				continue;
			}
			fillSafe(
				ctx,
				cam,
				[
					archAt(a, inner, ARCH.y0),
					archAt(b, inner, ARCH.y0),
					archAt(b, inner, ARCH.y1),
					archAt(a, inner, ARCH.y1),
				],
				i % 2 === 0 ? "#25272c" : "#212328",
			);
		}
		// Its ribs, and a box of light in each bay that has one.
		for (let k = 0; k <= ARCH.bays; k++) {
			const a = -ARCH_ENDS + (2 * ARCH_ENDS * k) / ARCH.bays;
			const d = 0.012;
			if (!facing(a, inner, false)) {
				continue;
			}
			fillSafe(
				ctx,
				cam,
				[
					archAt(a - d, inner - 0.05, ARCH.y0),
					archAt(a + d, inner - 0.05, ARCH.y0),
					archAt(a + d, inner - 0.05, ARCH.y1),
					archAt(a - d, inner - 0.05, ARCH.y1),
				],
				"#6d7179",
			);
		}
		for (const k of ARCH.lit) {
			const span = (2 * ARCH_ENDS) / ARCH.bays;
			const a = -ARCH_ENDS + k * span + span * 0.14;
			const b = a + span * 0.72;
			if (!facing((a + b) / 2, inner, false)) {
				continue;
			}
			const r = inner - 0.12;
			const y0 = ARCH.y0 - 0.9;
			const y1 = ARCH.y1 + 0.9;
			const p0 = archAt(a, r, y0);
			const p1 = archAt(b, r, y0);
			if (
				[p0, p1, archAt(a, r, y1), archAt(b, r, y1)].some(
					(p) => depthOf(cam, p) < 0.6,
				)
			) {
				continue;
			}
			drawTexturedPlane(
				ctx,
				cam,
				{
					origin: p0,
					alongX: {
						x: (p1.x - p0.x) / lightBox.width,
						y: 0,
						z: (p1.z - p0.z) / lightBox.width,
					},
					alongY: { x: 0, y: (y1 - y0) / lightBox.height, z: 0 },
					w: lightBox.width,
					h: lightBox.height,
				},
				lightBox,
				2,
				2,
			);
		}
	}
	if (fromAxis > ARCH.r - 6) {
		for (let i = 0; i < ARCH_N; i++) {
			const a = angle(i);
			const b = angle(i + 1);
			if (!facing((a + b) / 2, ARCH.r, true)) {
				continue;
			}
			fillSafe(
				ctx,
				cam,
				[
					archAt(a, ARCH.r, ARCH.y0),
					archAt(b, ARCH.r, ARCH.y0),
					archAt(b, ARCH.r, ARCH.y1),
					archAt(a, ARCH.r, ARCH.y1),
				],
				"#4c4f56",
			);
		}
	}
	// Its face: the band, a lit edge along its top and a shadowed one under.
	const face = (r0: number, r1: number, color: string) => {
		const pts: Pt3[] = [];
		for (let i = 0; i <= ARCH_N; i++) {
			pts.push(archAt(angle(i), r0, ARCH.y0));
		}
		for (let i = ARCH_N; i >= 0; i--) {
			pts.push(archAt(angle(i), r1, ARCH.y0));
		}
		fillSafe(ctx, cam, pts, color);
	};
	face(ARCH.r, inner, "#8b8f97");
	face(ARCH.r, ARCH.r - 0.3, "#c3c7ce");
	face(inner + 0.35, inner, "#55585f");
};

// Smoke going up, a puff at a time, thinning as it goes.
const drawJet = (ctx: Ctx, cam: Camera, at: Pt3, since: number) => {
	const u = since / JET_MS;
	if (u <= 0 || u >= 1.6) {
		return;
	}
	const fade = u < 1 ? 1 : Math.max(0, 1 - (u - 1) / 0.6);
	const height = Math.min(1, u * 3) * 17;
	for (let i = 0; i < 9; i++) {
		const f = i / 8;
		const z = at.z + 0.5 + f * height;
		const r = 0.7 + f * 3.2 + u * 1.2;
		const p = project(cam, {
			x: at.x + Math.sin(i * 1.7 + since / 300) * 0.3 * f,
			y: at.y,
			z,
		});
		const rad = Math.max(2, r * p.k);
		// (Thinned out as the camera comes up to it, and gone once it is at
		// it: a puff the size of the picture is a white-out, not smoke.)
		const near = Math.min(1, Math.max(0, (rad / cam.viewW - 0.3) / 0.35));
		if (p.depth <= r || near >= 1) {
			continue;
		}
		const g = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, rad);
		// (Its colors the same each time, as strong as it is laid on: a new
		// color each frame is one more kept for good - see gpu/gl.ts css.)
		g.addColorStop(0, "rgba(245, 247, 255, 1)");
		g.addColorStop(1, "rgba(245, 247, 255, 0)");
		ctx.globalAlpha = (0.5 - f * 0.32) * fade * (1 - near);
		ctx.fillStyle = g;
		ctx.beginPath();
		ctx.arc(p.x, p.y, rad, 0, Math.PI * 2);
		ctx.fill();
	}
	ctx.globalAlpha = 1;
};

// The light on the stage from the truss over it: beams down onto where the
// pick and the commissioner stand.
const drawBeams = (ctx: Ctx, cam: Camera, t: number) => {
	ctx.save();
	ctx.globalCompositeOperation = "lighter";
	for (const [dx, alpha] of [
		[-2.6, 0.08],
		[1.4, 0.1],
	] as const) {
		const foot = project(cam, { x: MARK.x + dx, y: MARK.y, z: STAGE.z });
		const top = project(cam, {
			x: MARK.x + dx * 0.4,
			y: MARK.y - 4,
			z: STAGE.z + 34,
		});
		const r = Math.max(4, foot.k * 3.4);
		const g = ctx.createLinearGradient(0, top.y, 0, foot.y);
		g.addColorStop(0, "rgba(255, 248, 230, 0)");
		g.addColorStop(1, "rgba(255, 248, 230, 1)");
		ctx.globalAlpha = alpha * (0.85 + 0.15 * Math.sin(t / 900 + dx));
		ctx.fillStyle = g;
		ctx.beginPath();
		ctx.moveTo(top.x - r * 0.2, top.y);
		ctx.lineTo(top.x + r * 0.2, top.y);
		ctx.lineTo(foot.x + r, foot.y);
		ctx.lineTo(foot.x - r, foot.y);
		ctx.closePath();
		ctx.fill();
	}
	ctx.restore();
};

// The rig: lights hung over the front of the stage and higher over its
// back, and over the board - turned out at the room. To a camera looking
// into one, a glare, and a star of light off it, as a lens makes of a light
// shone into it; from the side, a lamp.
type RigLight = { at: Pt3; aim: Pt3 };
const unit3 = (p: Pt3): Pt3 => {
	const l = Math.hypot(p.x, p.y, p.z) || 1;
	return { x: p.x / l, y: p.y / l, z: p.z / l };
};
// (Each turned a little this way or that from the next: looked into
// square by one camera, a few of them; by another, others.)
const rigRow = (
	x0: number,
	x1: number,
	n: number,
	y: number,
	z: number,
	aim: Pt3,
) =>
	Array.from({ length: n }, (_, i): RigLight => ({
		at: { x: x0 + ((x1 - x0) * i) / (n - 1), y, z },
		aim: unit3({ ...aim, x: aim.x + ((i % 3) - 1) * 0.32 }),
	}));
const RIG: RigLight[] = [
	// Out over the front of the stage, over the arch, and higher over the
	// back of it.
	...rigRow(STAGE.x0 - 4, STAGE.x1 + 4, 11, STAGE.y1 + 4, 47, {
		x: 0,
		y: 0.6,
		z: -0.8,
	}),
	...rigRow(STAGE.x0 - 10, STAGE.x1 + 10, 9, STAGE.y0 + 2, 52, {
		x: 0,
		y: 0.75,
		z: -0.66,
	}),
];
// How long a star's arms reach at most, of the picture's diagonal.
const STAR_REACH = 0.15;
const drawRig = (ctx: Ctx, cam: Camera) => {
	const diag = Math.hypot(cam.viewW, cam.viewH);
	const margin = diag * STAR_REACH;
	ctx.save();
	ctx.globalCompositeOperation = "lighter";
	ctx.lineCap = "round";
	for (const l of RIG) {
		if (depthOf(cam, l.at) < 2) {
			continue;
		}
		const p = project(cam, l.at);
		if (
			p.x < -margin ||
			p.x > cam.viewW + margin ||
			p.y < -margin ||
			p.y > cam.viewH + margin
		) {
			continue;
		}
		const to = unit3({
			x: cam.pos.x - l.at.x,
			y: cam.pos.y - l.at.y,
			z: cam.pos.z - l.at.z,
		});
		const face = Math.max(0, to.x * l.aim.x + to.y * l.aim.y + to.z * l.aim.z);
		const r = Math.max(1.3, 0.5 * p.k);
		const lit = 0.3 + 0.7 * face ** 3;
		const halo = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, r * 4);
		halo.addColorStop(0, "rgba(255, 248, 236, 1)");
		halo.addColorStop(1, "rgba(255, 248, 236, 0)");
		ctx.globalAlpha = 0.5 * lit;
		ctx.fillStyle = halo;
		ctx.fillRect(p.x - r * 4, p.y - r * 4, r * 8, r * 8);
		ctx.globalAlpha = 0.35 + 0.6 * lit;
		ctx.fillStyle = "#ffffff";
		ctx.beginPath();
		ctx.arc(p.x, p.y, r, 0, Math.PI * 2);
		ctx.fill();
		ctx.globalAlpha = 1;
		// Its star, looked square into.
		const star = Math.max(0, (face - 0.9) / 0.1);
		if (star <= 0) {
			continue;
		}
		const reach = Math.min(margin, r * 30) * star;
		for (const [a, k] of [
			[0.66, 1],
			[-0.66, 1],
			[0, 0.45],
			[Math.PI / 2, 0.3],
		] as const) {
			const dx = Math.cos(a) * reach * k;
			const dy = Math.sin(a) * reach * k;
			const arm = ctx.createLinearGradient(
				p.x - dx,
				p.y - dy,
				p.x + dx,
				p.y + dy,
			);
			arm.addColorStop(0, "rgba(255, 250, 240, 0)");
			arm.addColorStop(0.5, "rgba(255, 250, 240, 1)");
			arm.addColorStop(1, "rgba(255, 250, 240, 0)");
			ctx.globalAlpha = 0.75 * star;
			ctx.strokeStyle = arm;
			ctx.lineWidth = Math.max(1, r * 0.45);
			ctx.beginPath();
			ctx.moveTo(p.x - dx, p.y - dy);
			ctx.lineTo(p.x + dx, p.y + dy);
			ctx.stroke();
		}
		ctx.globalAlpha = 1;
	}
	ctx.restore();
};

// Colored lights moving slowly over the floor of the room (so far round,
// feet).
const SWEEPS = 3;
const SWEEP_R = 7;
const sweepAt = (i: number, t: number): Pt => ({
	x: COURT_W / 2 + 38 * Math.sin(t / 2600 + i * 2.1),
	y: 26 + 16 * Math.sin(t / 3300 + i * 1.3 + 0.7),
});

export const draftVenue = (paint: DraftVenuePaint, room: DraftRoom): Venue => {
	const cw = Math.round(CELL_W * PX);
	const ch = Math.round(CELL_H * PX);
	const wallPlane = wall(
		WALL.x0,
		WALL.x1,
		STAGE.y0,
		STAGE.z,
		WALL.z1,
		paint.wall.width,
		paint.wall.height,
	);
	const sidePlanes = SIDES.map(([a, b]): TexturedPlane & { n: Pt } => {
		const w = paint.side.width;
		const h = paint.side.height;
		return {
			origin: { x: a.x, y: a.y, z: SIDE_Z },
			alongX: { x: (b.x - a.x) / w, y: (b.y - a.y) / w, z: 0 },
			alongY: { x: 0, y: 0, z: -SIDE_H / h },
			w,
			h,
			// (Facing out at the room.)
			n: { x: a.y - b.y, y: b.x - a.x },
		};
	});
	const boardPlane = wall(
		BOARD.x0,
		BOARD.x1,
		BOARD.y,
		BOARD.z0,
		BOARD.z1,
		paint.board.width,
		paint.board.height,
	);
	const backdropPlane = wall(
		BACKDROP.x0,
		BACKDROP.x1,
		BACKDROP.y,
		BACKDROP.z0,
		BACKDROP.z1,
		paint.backdrop.width,
		paint.backdrop.height,
	);
	const dotPlanes = [BACKDROP.x0 - BACKDROP.side, BACKDROP.x1].map((x0) =>
		wall(
			x0,
			x0 + BACKDROP.side,
			BACKDROP.y - 0.3,
			BACKDROP.z0,
			BACKDROP.z1,
			paint.dots.width,
			paint.dots.height,
		),
	);
	return {
		round: true,
		boards: paint.bands,
		ground: groundAt,
		floor: (ctx, cam, t) => {
			// The house lights down.
			ctx.fillStyle = "rgba(4, 8, 30, 0.72)";
			ctx.fillRect(0, 0, cam.viewW, cam.viewH);
			// The floor: dark, a pool of each team-colored light moving over it.
			fill(
				ctx,
				cam,
				[
					{ x: -13, y: -12, z: 0 },
					{ x: COURT_W + 13, y: -12, z: 0 },
					{ x: COURT_W + 13, y: 62, z: 0 },
					{ x: -13, y: 62, z: 0 },
				],
				"#16171d",
			);
			ctx.save();
			ctx.globalCompositeOperation = "lighter";
			for (let i = 0; i < SWEEPS; i++) {
				const at = sweepAt(i, t);
				const img = paint.glows[i % 2]!;
				drawTexturedPlane(
					ctx,
					cam,
					{
						origin: { x: at.x - SWEEP_R, y: at.y - SWEEP_R, z: 0 },
						alongX: { x: (2 * SWEEP_R) / img.width, y: 0, z: 0 },
						alongY: { x: 0, y: (2 * SWEEP_R) / img.height, z: 0 },
						w: img.width,
						h: img.height,
					},
					img,
					4,
					4,
				);
			}
			ctx.restore();
			// Behind it all, black; the LED wall, the board over it and the
			// panels either side; the arch over them.
			const called = t >= room.calledAt;
			drawMask(ctx, cam);
			drawTexturedPlane(ctx, cam, wallPlane, paint.wall, 10, 5);
			drawTexturedPlane(
				ctx,
				cam,
				boardPlane,
				called ? paint.boardIn : paint.board,
				8,
				2,
			);
			for (const sp of sidePlanes) {
				const facing =
					(cam.pos.x - sp.origin.x) * sp.n.x +
						(cam.pos.y - sp.origin.y) * sp.n.y >
					0;
				if (facing) {
					drawTexturedPlane(
						ctx,
						cam,
						sp,
						called ? paint.sideIn : paint.side,
						2,
						6,
					);
				}
			}
			drawArch(ctx, cam, paint.lightBox);
			// The stage: its floor lit from the wall behind it, its front.
			const back = project(cam, { x: MARK.x, y: STAGE.y0, z: STAGE.z });
			const front = project(cam, { x: MARK.x, y: STAGE.y1, z: STAGE.z });
			const sheen = ctx.createLinearGradient(0, back.y, 0, front.y);
			sheen.addColorStop(0, shade(paint.main, -0.55));
			sheen.addColorStop(1, "#101118");
			drawBox(
				ctx,
				cam,
				DECK.x0,
				DECK.x1,
				STAGE.y0,
				STAGE.y1,
				0,
				STAGE.z,
				{ front: "#0a0b11", top: "#101118", side: "#08090d" },
				{ img: paint.fascia, cols: 8, rows: 1 },
			);
			if (cam.pos.z > STAGE.z) {
				fill(
					ctx,
					cam,
					[
						{ x: DECK.x0, y: STAGE.y0, z: STAGE.z },
						{ x: DECK.x1, y: STAGE.y0, z: STAGE.z },
						{ x: DECK.x1, y: STAGE.y1, z: STAGE.z },
						{ x: DECK.x0, y: STAGE.y1, z: STAGE.z },
					],
					sheen,
				);
			}
			// The podium's backdrop, stood on the stage behind it.
			for (const d of dotPlanes) {
				drawTexturedPlane(ctx, cam, d, paint.dots, 2, 6);
			}
			drawTexturedPlane(ctx, cam, backdropPlane, paint.backdrop, 2, 6);
			// Its steps: the furthest first, each a riser and a tread, an edge
			// of light along each.
			const tread = (STEPS.y1 - STAGE.y1) / STEPS.n;
			const rise = STAGE.z / STEPS.n;
			for (let i = STEPS.n - 1; i >= 0; i--) {
				const y0 = STAGE.y1 + (STEPS.n - 1 - i) * tread;
				const y1 = y0 + tread;
				const z1 = rise * (i + 1);
				drawBox(ctx, cam, STEPS.x0, STEPS.x1, y0, y1, 0, z1, {
					front: "#0c0d13",
					top: "#1a1b24",
					side: "#08090d",
				});
				fill(
					ctx,
					cam,
					[
						{ x: STEPS.x0, y: y1, z: z1 - 0.12 },
						{ x: STEPS.x1, y: y1, z: z1 - 0.12 },
						{ x: STEPS.x1, y: y1, z: z1 },
						{ x: STEPS.x0, y: y1, z: z1 },
					],
					paint.accent,
				);
			}
		},
		items: (ctx, cam, t) => {
			const items: { depth: number; draw: () => void }[] = [];
			const near = (p: Pt) => depthOf(cam, { x: p.x, y: p.y, z: 0 }) < NEAREST;
			for (const c of TABLES) {
				if (near(c)) {
					continue;
				}
				items.push({
					depth: depthOf(cam, { x: c.x, y: c.y, z: 3 }),
					draw: () => {
						drawTable(ctx, cam, c, paint);
					},
				});
			}
			// The chairs that the pick and his family get up out of - and
			// those at the tables there in the flesh.
			for (const c of [
				...room.families.flatMap((f) => f.chairs),
				...(room.near ?? []).flatMap((n) => n.chairs),
			]) {
				if (near(c)) {
					continue;
				}
				const back = {
					x: c.x - Math.cos(c.yaw) * 0.72,
					y: c.y - Math.sin(c.yaw) * 0.72,
				};
				for (const [part, p, nudge] of [
					["seat", c, 0.05],
					["back", back, 0],
				] as const) {
					items.push({
						depth: depthOf(cam, { x: p.x, y: p.y, z: 3 }) + nudge,
						draw: () => {
							drawChair(ctx, cam, c, 1.55, "#2a2b31", part);
						},
					});
				}
			}
			// The podium (not behind the camera, down among the tables: drawn
			// from behind it, it comes out turned inside out across the
			// picture).
			const pod = {
				x0: PODIUM.x - PODIUM.w / 2,
				x1: PODIUM.x + PODIUM.w / 2,
				y0: PODIUM.y - PODIUM.d / 2,
				y1: PODIUM.y + PODIUM.d / 2,
			};
			const podBehind = [pod.x0, pod.x1].some((x) =>
				[pod.y0, pod.y1].some((y) =>
					[STAGE.z, STAGE.z + PODIUM.h].some(
						(z) => depthOf(cam, { x, y, z }) < 0.5,
					),
				),
			);
			if (!podBehind) {
				items.push({
					depth: depthOf(cam, { x: PODIUM.x, y: pod.y1, z: 3 }),
					draw: () => {
						drawBox(
							ctx,
							cam,
							pod.x0,
							pod.x1,
							pod.y0,
							pod.y1,
							STAGE.z,
							STAGE.z + PODIUM.h,
							{ front: "#211d1c", top: "#2e2927", side: "#120f0e" },
							{ img: paint.podium, cols: 2, rows: 2 },
						);
					},
				});
			}
			// The people round the tables: sat, clapping, his family up.
			const smoothing = ctx.imageSmoothingEnabled;
			const upNow = room.upAt(t);
			const clapNow = room.clapAt(t);
			for (const gu of paint.guests) {
				if (near(gu.at)) {
					continue;
				}
				const p = project(cam, { x: gu.at.x, y: gu.at.y, z: 0 });
				const w = CELL_W * p.k;
				const h = CELL_H * p.k;
				if (
					p.x + w < 0 ||
					p.x - w > cam.viewW ||
					p.y < 0 ||
					p.y - h > cam.viewH
				) {
					continue;
				}
				const stood = gu.his && upNow;
				const img = gu.empty
					? paint.sat
					: stood
						? Math.floor(t / 280 + gu.rise * 7) % 2 === 1
							? paint.wave
							: paint.up
						: clapNow &&
							  gu.rise < 0.6 &&
							  Math.floor(t / 150 + gu.rise * 5) % 2 === 1
							? paint.clap
							: paint.sat;
				items.push({
					depth: depthOf(cam, { x: gu.at.x, y: gu.at.y, z: 3 }),
					draw: () => {
						ctx.imageSmoothingEnabled = true;
						ctx.drawImage(
							img,
							(gu.cell % COLS_N) * (cw + GAP),
							Math.floor(gu.cell / COLS_N) * (ch + GAP),
							cw,
							ch,
							p.x - w / 2,
							p.y - h,
							w,
							h,
						);
						ctx.imageSmoothingEnabled = smoothing;
					},
				});
			}
			return items;
		},
		over: (ctx, cam, t) => {
			drawBeams(ctx, cam, t);
			drawRig(ctx, cam);
			for (const j of JETS) {
				drawJet(ctx, cam, j, t - room.jetFrom);
			}
		},
	};
};
