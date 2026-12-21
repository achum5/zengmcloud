import {
	loadSource,
	makeCanvas,
	pen2d,
	type PicCanvas,
	type PicPen,
} from "./canvases.ts";
import { makeCourtRng } from "../courtRng.ts";
import { MARK, PODIUM, STAGE } from "./draftStage.ts";
import { lightness, shade } from "./figure.ts";
import { logoPicture } from "./logoPicture.ts";
import type { PicSlot, Room } from "./teamDay/room.ts";

// THE PICTURES IN THE DRAFT'S HALL (see draftHall.ts for the hall itself,
// tools/team-day/draft.py for where each of them is in it): the board,
// white, every pick of the round on it - its number, its team's logo, the
// man taken with it once he has been; under it the LED wall in the picking
// team's colors, its logo the size of a house; the tall panels either side,
// the team - and, once his name is read, the pick - on them; the screens in
// the corners, the ribbons round the stands, the podium's front and the
// stone behind it, the stage's front, the balls on the tables - and the
// people in the stands, rendered in Blender (see draft_people.py).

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

export type DraftHallInfo = {
	season: number;
	team: {
		region: string;
		name: string;
		abbrev: string;
		colors: [string, string, string];
	};
	// The team's logo, drawn big - if it can be.
	logo?: PicCanvas;
	// The board: every pick of the round - and each team's logo, small, for
	// it, those that could be had (see boardLogos).
	board: BoardRow[];
	logos?: Map<string, PicCanvas>;
	// The pick (a walk-out): his name, up on the panels once it is read.
	pick?: string;
};

// Each team's logo on the board, small: as many as can be had (a logo from
// a site that won't let it be read back goes without - see logoPicture).

export const boardLogos = async (
	rows: readonly { logo?: string }[],
): Promise<Map<string, PicCanvas>> => {
	const urls = [...new Set(rows.flatMap((r) => (r.logo ? [r.logo] : [])))];
	const got = await Promise.all(urls.map((u) => logoPicture(u, 64)));
	const out = new Map<string, PicCanvas>();
	urls.forEach((u, i) => {
		const c = got[i];
		if (c) {
			out.set(u, c);
		}
	});
	return out;
};

const canvas = (w: number, h: number) => {
	const c = makeCanvas();
	c.width = w;
	c.height = h;
	return c;
};

// One to paint w x h on, `k` times as many pixels each way.
const sheet = (w: number, h: number, k: number): [PicCanvas, PicPen] => {
	const c = canvas(Math.round(w * k), Math.round(h * k));
	const g = pen2d(c)!;
	g.scale(c.width / w, c.height / h);
	return [c, g];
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
	g: PicPen,
	logo: PicCanvas | undefined,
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
	g: PicPen,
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
const ledRows = (g: PicPen, w: number, h: number) => {
	g.fillStyle = "rgba(0, 0, 0, 0.18)";
	for (let y = 0; y < h; y += 3) {
		g.fillRect(0, y, w, 1);
	}
};

// The LED wall behind the stage (feet), up to the board.
const WALL = { x0: STAGE.x0 - 6, x1: STAGE.x1 + 6, z1: STAGE.z + 21 };
const WALL_PX = 10;

// The board (2019's), over the wall: how big it is (feet; draft.py BOARD).
const BOARD_FT = { w: 37, h: 10 };
const BOARD_PX = 32;

const paintWall = (
	k: number,
	info: DraftHallInfo,
	main: string,
	accent: string,
) => {
	const w = Math.round((WALL.x1 - WALL.x0) * WALL_PX);
	const h = Math.round((WALL.z1 - STAGE.z) * WALL_PX);
	const [c, g] = sheet(w, h, k);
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
// of dots of light all over them (feet; draft.py BG_W ...).
const BACKDROP_FT = { w: 2.7, h: 13, side: 4.6 };
const BACKDROP_PX = 24;

const paintBackdrop = (k: number) => {
	const w = Math.round(BACKDROP_FT.w * BACKDROP_PX);
	const h = Math.round(BACKDROP_FT.h * BACKDROP_PX);
	const [c, g] = sheet(w, h, k);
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

const paintDots = (k: number, main: string) => {
	const w = Math.round(BACKDROP_FT.side * BACKDROP_PX);
	const h = Math.round(BACKDROP_FT.h * BACKDROP_PX);
	const [c, g] = sheet(w, h, k);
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
			g.fillStyle = "rgba(255, 255, 255, 0.1)";
			g.beginPath();
			g.arc(x, y + 0.8, 2.1, 0, Math.PI * 2);
			g.fill();
			g.fillStyle = "rgba(0, 0, 0, 0.3)";
			g.beginPath();
			g.arc(x, y, 1.9, 0, Math.PI * 2);
			g.fill();
		}
	}
	return c;
};

// The podium: a dark wood lectern, two bands of brushed steel round its top,
// the team's logo small low on its front.
const paintPodium = (k: number, info: DraftHallInfo, main: string) => {
	const px = 24;
	const w = Math.round(PODIUM.w * px);
	const h = Math.round(PODIUM.h * px);
	const [c, g] = sheet(w, h, k);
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

// How wide the stage is built, out under the panels either side (feet).
const DECK_W = 70;

const FASCIA_PX = 12;

const paintFascia = (k: number, info: DraftHallInfo, main: string) => {
	const w = Math.round(DECK_W * FASCIA_PX);
	const h = Math.round(STAGE.z * FASCIA_PX);
	const [c, g] = sheet(w, h, k);
	g.fillStyle = "#0a0b11";
	g.fillRect(0, 0, w, h);
	// (The line of light along its lip is the stage's own - see draft.py: a
	// line of the team's color along the foot of it.)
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

// The panels: how big each is (feet; draft.py SIDE_Z), px to the foot.
const SIDE_FT = { w: 12.9, h: 22.4 };
const SIDE_PX = 16;

// The panels either side (2019's, where it had the league's stars; the
// 2026 broadcast's side screens): the team on the clock in its colors, its
// logo, its name - and once his name is read, his, the logo over it.
const paintSide = (
	k: number,
	info: DraftHallInfo,
	main: string,
	accent: string,
	pick: string | undefined,
) => {
	const w = Math.round(SIDE_FT.w * SIDE_PX);
	const h = Math.round(SIDE_FT.h * SIDE_PX);
	const [c, g] = sheet(w, h, k);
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
	g: PicPen,
	row: BoardRow,
	logos: Map<string, PicCanvas> | undefined,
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
	k: number,
	info: DraftHallInfo,
	main: string,
	accent: string,
	named: boolean,
) => {
	const w = Math.round(BOARD_FT.w * BOARD_PX);
	const h = Math.round(BOARD_FT.h * BOARD_PX);
	const [c, g] = sheet(w, h, k);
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
	// The team's colors down either end.
	const wedge = (left: boolean, col: string) => {
		const x0 = left ? frame : w - frame;
		const s = left ? 1 : -1;
		g.fillStyle = col;
		g.beginPath();
		g.moveTo(x0, frame);
		g.lineTo(x0 + s * 40, frame);
		g.lineTo(x0 + s * 22, frame + fh);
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

const paintBand = (
	k: number,
	w: number,
	h: number,
	pxPerFt: number,
	info: DraftHallInfo,
	main: string,
) => {
	const [c, g] = sheet(w, h, k);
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

// The screens hung in the corners either side of the stage: the team, big.
const paintCorner = (
	k: number,
	info: DraftHallInfo,
	main: string,
	accent: string,
) => {
	const w = 512;
	const h = 288;
	const [c, g] = sheet(w, h, k);
	const grad = g.createLinearGradient(0, 0, w, h);
	grad.addColorStop(0, shade(main, 0.15));
	grad.addColorStop(0.5, main);
	grad.addColorStop(1, shade(main, -0.5));
	g.fillStyle = grad;
	g.fillRect(0, 0, w, h);
	g.fillStyle = "rgba(0, 0, 0, 0.35)";
	g.fillRect(0, h * 0.74, w, h * 0.26);
	g.fillStyle = accent;
	g.fillRect(0, h * 0.74 - 5, w, 5);
	drawLogo(
		g,
		info.logo,
		w / 2,
		h * 0.37,
		h * 0.62,
		info.team.abbrev,
		inkOn(main),
	);
	g.fillStyle = "#ffffff";
	g.textAlign = "center";
	g.textBaseline = "middle";
	fitText(
		g,
		`${info.team.region} ${info.team.name}`.toUpperCase(),
		w / 2,
		h * 0.88,
		w * 0.88,
		40,
	);
	ledRows(g, w, h);
	return c;
};

// The gold ball on each table, all the way round it (across it once round,
// down it from pole to pole): its pebbles' dull gold, its seams - and the
// light from over it, painted on it: a ball that small has too little of the
// baked light to be round in it.
const BALL_TIP = { x: 0.5, y: 0.4 };
const paintBall = (k: number) => {
	const w = 128;
	const h = 64;
	const [c, g] = sheet(w, h, k);
	g.fillStyle = "#b98420";
	g.fillRect(0, 0, w, h);
	const rng = makeCourtRng("draft|ball");
	for (let i = 0; i < 900; i++) {
		g.fillStyle =
			rng() < 0.5 ? "rgba(255, 226, 140, 0.2)" : "rgba(80, 50, 5, 0.2)";
		g.fillRect(rng() * w, rng() * h, 1, 1);
	}
	g.strokeStyle = "#3d2807";
	g.lineWidth = 1.6;
	g.beginPath();
	g.moveTo(0, h / 2);
	g.lineTo(w, h / 2);
	for (const x of [0, w / 4, w / 2, (w * 3) / 4, w]) {
		g.moveTo(x, 0);
		// (The two either side bowed, as a ball's are.)
		const bow = x === w / 4 ? -9 : x === (w * 3) / 4 ? 9 : 0;
		g.quadraticCurveTo(x + bow, h / 2, x, h);
	}
	g.stroke();
	// (Turned over as it stands on its block - see draft.py ball.)
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const a = ((x + 0.5) / w) * Math.PI * 2;
			const b = ((y + 0.5) / h) * Math.PI;
			const dx = Math.sin(b) * Math.cos(a);
			const dy = Math.sin(b) * Math.sin(a);
			const dz = Math.cos(b);
			const up =
				dy * Math.sin(BALL_TIP.x) +
				(dz * Math.cos(BALL_TIP.y) - dx * Math.sin(BALL_TIP.y)) *
					Math.cos(BALL_TIP.x);
			const lit = ((up + 1) / 2) ** 1.4;
			g.globalAlpha = 0.86 * (1 - lit);
			g.fillStyle = "#0d0902";
			g.fillRect(x, y, 1, 1);
			if (up > 0.8) {
				g.globalAlpha = 0.75 * ((up - 0.8) / 0.2) ** 2;
				g.fillStyle = "#fff0c8";
				g.fillRect(x, y, 1, 1);
			}
		}
	}
	g.globalAlpha = 1;
	return c;
};

// ---- the people ---------------------------------------------------------------

// THE PEOPLE'S PICTURE (see draft_people.py, which prints these): the rows
// of the stands first, one under another, across all of it; then those at
// the far tables, each in a column of his own - sat, clapping, and both
// again from behind (`foot`, how far down each the floor under his chair
// is).
export const PEOPLE = {
	strip: { w: 2048, h: 48 },
	guests: { n: 40, y: 240, w: 38, h: 70, pxPerFt: 12, foot: 54 },
	poses: ["sat", "clap", "satBack", "clapBack"],
} as const;
export const loadPeople = () =>
	loadSource("/img/team-day/draft-people.webp").catch(() => undefined);
export type People = NonNullable<Awaited<ReturnType<typeof loadPeople>>>;

// Those at the far tables, in the room's light (warm, low: they are drawn
// as they are, not lit where they sit).
const ROOM_LIGHT = "#b3a392";
export const paintGuests = (people: People): PicCanvas => {
	const { n, y, w, h } = PEOPLE.guests;
	const c = canvas(n * w, h * PEOPLE.poses.length);
	const g = pen2d(c)!;
	g.drawImage(people, 0, -y);
	g.globalCompositeOperation = "source-atop";
	g.globalAlpha = 1;
	g.globalCompositeOperation = "multiply";
	g.fillStyle = ROOM_LIGHT;
	g.fillRect(0, 0, c.width, c.height);
	// (Nobody where nobody was.)
	g.globalCompositeOperation = "destination-in";
	g.drawImage(people, 0, -y);
	return c;
};

// ---- all of it, each in its place -----------------------------------------------

// What each of the hall's pictures is, as its script has them (see draft.py
// at_px): the board and the panels change once his name is read.
const CALLED: readonly string[] = ["screen0", "screen1"];

export type HallPictures = {
	pic: PicCanvas;
	// Over the board and the panels once his name is in.
	called?: { x: number; y: number; pic: PicCanvas };
};

export const paintHall = (
	info: DraftHallInfo,
	room: Pick<Room, "slots" | "atlas">,
	people: People | undefined,
	// How big, of the size the hall's script has them.
	scale: number,
): HallPictures => {
	const [main, accent] = ledColors(info.team.colors);
	const px = (v: number) => Math.round(v * scale);
	const pic = canvas(px(room.atlas[0]), px(room.atlas[1]));
	const put = (g: PicPen, s: PicSlot, img: PicCanvas, x0 = 0, y0 = 0) => {
		g.imageSmoothingEnabled = true;
		g.imageSmoothingQuality = "high";
		g.drawImage(
			img,
			px(s.x) - x0,
			px(s.y) - y0,
			px(s.x + s.w) - px(s.x),
			px(s.y + s.h) - px(s.y),
		);
	};
	const PAINTED: Record<string, () => PicCanvas> = {
		screen0: () => paintBoard(scale, info, main, accent, false),
		screen1: () => paintSide(scale, info, main, accent, undefined),
		screen2: () => paintWall(scale, info, main, accent),
		screen3: () => paintCorner(scale, info, main, accent),
		mural0: () => paintDots(scale, boldColor(info.team.colors, main)),
		backdrop0: () => paintBackdrop(scale),
		plate0: () => paintPodium(scale, info, main),
		plate1: () => paintBall(scale),
		skirt0: () => paintFascia(scale, info, main),
		banner0: () => {
			const s = room.slots.find((r) => r.kind === "banner")!;
			return paintBand(scale, s.w, s.h, 12, info, main);
		},
	};
	const g = pen2d(pic)!;
	for (const s of room.slots) {
		if (s.kind === "sheet") {
			const { w, h } = PEOPLE.strip;
			if (people) {
				g.drawImage(
					people,
					0,
					s.index * h,
					w,
					h,
					px(s.x),
					px(s.y),
					px(s.x + s.w) - px(s.x),
					px(s.y + s.h) - px(s.y),
				);
			}
			continue;
		}
		const img = PAINTED[`${s.kind}${s.index}`]?.();
		if (img) {
			put(g, s, img);
		}
	}
	if (info.pick === undefined) {
		return { pic };
	}
	const slots = room.slots.filter((s) =>
		CALLED.includes(`${s.kind}${s.index}`),
	);
	const x = px(Math.min(...slots.map((s) => s.x)));
	const y = px(Math.min(...slots.map((s) => s.y)));
	const over = canvas(
		px(Math.max(...slots.map((s) => s.x + s.w))) - x,
		px(Math.max(...slots.map((s) => s.y + s.h))) - y,
	);
	const o = pen2d(over)!;
	for (const s of slots) {
		put(
			o,
			s,
			s.index === 0
				? paintBoard(scale, info, main, accent, true)
				: paintSide(scale, info, main, accent, info.pick),
			x,
			y,
		);
	}
	return { pic, called: { x, y, pic: over } };
};
