import { leatherRgb, type RealBall } from "../../../../common/realBall.ts";
import type { Camera } from "./camera.ts";
import { qTurn, type Quat } from "./physics.ts";

// THE GAME BALL.
//
// A real game ball's look: tan, pebbled leather; eight panels between black
// channels - one channel round its middle, one at right angles to that, and
// the two curved ones either side, each crossing only the first; and on one
// side, inside a curved channel's ring, the maker's word in a fat black script
// edged in pale gold above the middle channel, and below it the league's
// round seal, OFFICIAL GAME BALL / GENUINE LEATHER and the commissioner's
// signature. (A made-up maker and league - nobody's real marks.) The same ball
// loose (arena.ts) and in his hands (sculpt.ts), turning with its spin.
//
// The ball's own frame: x out through the middle of the printed side (each
// curved channel rings x or -x), y square to the channel round its middle
// (up, on the print), z = x cross y.

export type RGB = [number, number, number];

// Today's leather (see BALL_ERAS), and the rubber in the channels.
export const LEATHER: RGB = [160, 82, 38];
export const CHANNEL: RGB = [27, 21, 18];

// THE LEATHER BY SEASON (the year it ends): a red brown till the late
// fifties, when the orange ball came in (first played at the college finals
// of 1958); a dull tan brown through the seventies (Wilson's, to 1983); a
// lighter tan orange (Spalding's, 1984 to 2021); and Wilson's again since,
// the deepest orange of them. Between two of these the way from one to the
// next. (As tools/court3d-ball/ball.py ERAS has them.)
export const BALL_ERAS: readonly (readonly [number, RGB])[] = [
	[1957, [124, 66, 38]],
	[1962, [146, 86, 48]],
	[1983, [146, 86, 48]],
	[1984, [158, 92, 48]],
	[2021, [158, 92, 48]],
	[2022, LEATHER],
];

// THE CHANNELS BY SEASON: grooves in the leather itself till the sixties,
// the black rubber of today's ball by the seventies - how much of it, the
// way from one to the other between.
export const RUBBER_FROM = 1962;
export const RUBBER_BY = 1970;
export const channelFor = (season: number | undefined, leather: RGB): RGB => {
	const t =
		season === undefined || !Number.isFinite(season)
			? 1
			: Math.min(
					1,
					Math.max(0, (season - RUBBER_FROM) / (RUBBER_BY - RUBBER_FROM)),
				);
	return leather.map((c, k) =>
		Math.round(c * 0.58 + (CHANNEL[k]! - c * 0.58) * t),
	) as RGB;
};

export const leatherFor = (season: number | undefined): RGB => {
	const last = BALL_ERAS.at(-1)!;
	if (season === undefined || !Number.isFinite(season)) {
		return last[1];
	}
	const first = BALL_ERAS[0]!;
	if (season <= first[0]) {
		return first[1];
	}
	for (let i = 1; i < BALL_ERAS.length; i++) {
		const [y1, c1] = BALL_ERAS[i]!;
		if (season <= y1) {
			const [y0, c0] = BALL_ERAS[i - 1]!;
			const t = (season - y0) / (y1 - y0);
			return c0.map((c, k) => Math.round(c + (c1[k]! - c) * t)) as RGB;
		}
	}
	return last[1];
};

// The season of the game being drawn (see Court3D): the ball's leather is
// that season's - or, if the league has the real ball of that season (see
// common/realBall.ts), its leather and its print.
let leatherNow: RGB = leatherFor(undefined);
let channelNow: RGB = CHANNEL;
// The print on it: "" the game's own (see paintPrint), or a real ball's
// picture's link.
let printNow = "";
export const setBallSeason = (season: number | undefined, real?: RealBall) => {
	leatherNow = leatherRgb(real?.leather) ?? leatherFor(season);
	channelNow = channelFor(season, leatherNow);
	printNow = real?.print ?? "";
};
export const ballLeather = (): RGB => leatherNow;
export const ballChannel = (): RGB => channelNow;

// THE PEBBLES (as ball.py has them): a cell of them 2 mm across on a ball
// 29.5 inches round - so many to its radius - each a dome 0.2 mm high.
export const PEBBLE_K = (29.5 * 25.4) / (2 * Math.PI) / 2.0;
export const PEBBLE_H = 0.2 / ((29.5 * 25.4) / (2 * Math.PI));

// ITS SHEEN under the arena's lights (see sculptGl.ts ballLit): the light
// over the floor in it - how tight (a Blinn power) and how strong, wide
// where its pebbles are too small to see and spread it, tighter off each
// pebble where they show; the rows of lights in its top as it turns to
// them, more at its edge; the rubber's share of it.
export const BALL_SHEEN = {
	wide: 14,
	wideK: 0.055,
	tight: 44,
	tightK: 0.12,
	roof: 0.015,
	roofEdge: 0.1,
	rubber: 0.3,
};
export const PRINT_INK: RGB = [33, 26, 23];
export const PRINT_EDGE: RGB = [201, 186, 160];

// The curved channel's angle off the x axis, by how far round the axis it is
// from the middle channel: nearest it (48 degrees) over the middle of the
// print, out to within 12 degrees of the channel at right angles where it
// crosses the middle one.
export const CURVE_NEAR = 0.84;
export const CURVE_OUT = 0.52;

// How far, in radians over the ball, a point on it is from the nearest
// channel.
export const channelDistance = (x: number, y: number, z: number): number => {
	const ax = Math.abs(x);
	const rho = Math.acos(Math.min(1, ax));
	const phi = Math.atan2(Math.abs(y), Math.abs(z));
	const c = Math.cos(phi);
	const want = CURVE_NEAR + CURVE_OUT * c * c;
	const slope = (CURVE_OUT * Math.sin(2 * phi)) / Math.max(0.2, Math.sin(rho));
	const curved = Math.abs(rho - want) / Math.sqrt(1 + slope * slope);
	return Math.min(Math.abs(y), ax, curved);
};

// The channels as lines on the ball (its frame), for a ball too small to
// paint a pixel at a time.
export const CHANNEL_LINES: [number, number, number][][] = (() => {
	const n = 64;
	const loop = (
		f: (a: number) => [number, number, number],
	): [number, number, number][] =>
		Array.from({ length: n + 1 }, (_, i) => f((i / n) * Math.PI * 2));
	const curved = (s: number) =>
		loop((a) => {
			const c = Math.cos(a);
			const rho = CURVE_NEAR + CURVE_OUT * c * c;
			return [
				s * Math.cos(rho),
				Math.sin(rho) * Math.sin(a),
				Math.sin(rho) * c,
			];
		});
	return [
		loop((a) => [Math.cos(a), 0, Math.sin(a)]),
		loop((a) => [0, Math.cos(a), Math.sin(a)]),
		curved(1),
		curved(-1),
	];
})();

// THE PRINT, laid out flat as it is seen square on: u across (to the right),
// v up, both in ball radii from the middle of the printed side - laid on the
// ball straight down onto it (so a point on the ball shows the print at its
// own u and v). Painted once in its colors, each texel's times how much of
// it is there (rgb premultiplied by a), and kept at a few sizes, halving, so
// a small ball reads the print at about its own size. A real ball's print
// is a picture laid out the same way: square, the ball's outline touching
// its four sides, the rest see-through.

export type PrintLevel = { n: number; rgba: Uint8Array };

const PRINT_N = 512;

const canvasOf = (n: number) => {
	if (typeof OffscreenCanvas !== "undefined") {
		return new OffscreenCanvas(n, n) as unknown as HTMLCanvasElement;
	}
	if (typeof document !== "undefined") {
		const cv = document.createElement("canvas");
		cv.width = n;
		cv.height = n;
		return cv;
	}
	return undefined;
};

// A path in SVG's absolute M, L, C, Q and Z, onto a canvas.
const trace = (g: CanvasRenderingContext2D, d: string) => {
	const t = d.trim().split(/[\s,]+/);
	let i = 0;
	const num = () => Number(t[i++]);
	while (i < t.length) {
		const op = t[i++];
		if (op === "M") {
			g.moveTo(num(), num());
		} else if (op === "L") {
			g.lineTo(num(), num());
		} else if (op === "C") {
			g.bezierCurveTo(num(), num(), num(), num(), num(), num());
		} else if (op === "Q") {
			g.quadraticCurveTo(num(), num(), num(), num());
		} else if (op === "Z") {
			g.closePath();
		}
	}
};

// The maker's word, a fat round script, along a baseline at 0 with its
// small letters 64 high: the strokes' middles.
const WORD_W = 318;
const WORD_STROKE = 24;
const WORD_EDGE = 5;
const WORD = [
	// S
	"M 66 -84 C 58 -98, 20 -100, 15 -78 C 10 -58, 62 -58, 62 -32 C 62 -6, 20 -4, 6 -22",
	// w
	"M 84 -50 C 82 -28, 88 -12, 101 -12 C 114 -12, 119 -26, 121 -42 C 123 -26, 128 -12, 141 -12 C 156 -12, 162 -30, 162 -52",
	// i
	"M 186 -50 C 184 -30, 182 -12, 196 -12 C 203 -12, 207 -16, 210 -22",
	// s
	"M 251 -48 C 244 -56, 220 -56, 222 -42 C 224 -30, 252 -32, 252 -22 C 252 -10, 226 -6, 214 -18",
	// h: up into its loop, straight down, and over
	"M 258 -20 C 270 -42, 290 -78, 289 -98 C 288 -114, 268 -112, 270 -90 C 271 -62, 271 -34, 270 -12",
	"M 271 -36 C 280 -54, 306 -60, 308 -40 C 309 -28, 306 -18, 316 -12",
];
const WORD_DOT: [number, number] = [190, -86];

// The league's seal: a round one, PRO across its middle between two
// stars (a made-up league's - nobody's mark), its middle at (SEAL_X,
// SEAL_Y) on the print.
const SEAL_X = 252;
const SEAL_Y = 352;
const SEAL_R = 40;

const SIGNATURE = [
	"M 304 372 C 312 350, 326 322, 336 322 C 346 322, 330 352, 322 366 C 336 352, 348 340, 352 346 C 356 352, 348 360, 358 356 C 368 352, 372 344, 378 348 C 382 352, 378 358, 386 356",
	"M 314 350 C 326 346, 340 342, 352 338",
	"M 392 364 C 400 342, 412 324, 420 326 C 428 328, 414 350, 410 360 C 420 350, 428 342, 432 346 C 436 350, 430 358, 438 356 C 446 352, 452 344, 458 334",
];

const paintPrint = (g: CanvasRenderingContext2D) => {
	const INK = "#ff0000";
	const EDGE = "#00ff00";
	g.lineCap = "round";
	g.lineJoin = "round";

	// The word: its pale edging everywhere first, then the black over it.
	g.save();
	g.translate(80, 214);
	g.scale(364 / WORD_W, 1.14);
	for (const [color, extra] of [
		[EDGE, WORD_EDGE * 2],
		[INK, 0],
	] as const) {
		g.strokeStyle = color;
		g.fillStyle = color;
		g.lineWidth = WORD_STROKE + extra;
		for (const d of WORD) {
			g.beginPath();
			trace(g, d);
			g.stroke();
		}
		g.beginPath();
		g.arc(
			WORD_DOT[0],
			WORD_DOT[1],
			(WORD_STROKE + extra) * 0.55,
			0,
			Math.PI * 2,
		);
		g.fill();
	}
	g.restore();

	// The seal, edged; a ring, its stars and the league's letters cut out
	// of it.
	g.save();
	g.translate(SEAL_X, SEAL_Y);
	g.beginPath();
	g.arc(0, 0, SEAL_R + 2, 0, Math.PI * 2);
	g.fillStyle = EDGE;
	g.fill();
	g.beginPath();
	g.arc(0, 0, SEAL_R, 0, Math.PI * 2);
	g.fillStyle = INK;
	g.fill();
	g.globalCompositeOperation = "destination-out";
	g.fillStyle = "#000";
	g.strokeStyle = "#000";
	g.lineWidth = 2.5;
	g.beginPath();
	g.arc(0, 0, SEAL_R - 6, 0, Math.PI * 2);
	g.stroke();
	const star = (x: number, y: number, r: number) => {
		g.beginPath();
		for (let k = 0; k < 10; k++) {
			const a = -Math.PI / 2 + (k * Math.PI) / 5;
			const l = k % 2 === 0 ? r : r * 0.42;
			g.lineTo(x + Math.cos(a) * l, y + Math.sin(a) * l);
		}
		g.closePath();
		g.fill();
	};
	star(0, -19, 8);
	star(0, 21, 8);
	g.font = `bold 22px "Arial Narrow", Arial, sans-serif`;
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.fillText("PRO", 0, 1, SEAL_R * 1.5);
	g.globalCompositeOperation = "source-over";
	g.restore();

	// The small print, narrow capitals: left of the seal, and under the
	// signature on its right.
	g.fillStyle = INK;
	g.strokeStyle = INK;
	g.textAlign = "center";
	g.textBaseline = "alphabetic";
	const line = (
		text: string,
		x: number,
		y: number,
		size: number,
		w: number,
	) => {
		g.font = `bold ${size}px "Arial Narrow", Arial, sans-serif`;
		g.fillText(text, x, y, w);
		// (Heavier than a bold.)
		g.lineWidth = size * 0.08;
		g.strokeText(text, x, y, w);
	};
	line("OFFICIAL GAME BALL", 148, 350, 24, 112);
	line("GENUINE LEATHER", 147, 377, 17, 72);
	line("COMMISSIONER", 380, 386, 17, 66);
	g.strokeStyle = INK;
	g.lineWidth = 2.8;
	for (const d of SIGNATURE) {
		g.beginPath();
		trace(g, d);
		g.stroke();
	}
};

// The levels of a print painted on cv, as they are: halving down to 16
// texels. own: painted by paintPrint, in its two marker colors (the black
// red, the edging green).
const levelsOf = (cv: HTMLCanvasElement, own: boolean): PrintLevel[] => {
	const levels: PrintLevel[] = [];
	let from = cv;
	for (let n = PRINT_N; n >= 16; n /= 2) {
		let at = from;
		if (n < PRINT_N) {
			at = canvasOf(n)!;
			const g = at.getContext("2d") as CanvasRenderingContext2D;
			g.imageSmoothingEnabled = true;
			g.imageSmoothingQuality = "high";
			g.drawImage(from, 0, 0, n, n);
			from = at;
		}
		const g = at.getContext("2d") as CanvasRenderingContext2D;
		const d = g.getImageData(0, 0, n, n).data;
		const rgba = new Uint8Array(n * n * 4);
		for (let i = 0; i < n * n; i++) {
			const o = i * 4;
			const a = d[o + 3]!;
			rgba[o + 3] = a;
			if (a === 0) {
				continue;
			}
			if (own) {
				const red = d[o]!;
				const green = d[o + 1]!;
				const ink = red + green > 0 ? red / (red + green) : 0;
				for (let k = 0; k < 3; k++) {
					rgba[o + k] = Math.round(
						((PRINT_INK[k]! * ink + PRINT_EDGE[k]! * (1 - ink)) * a) / 255,
					);
				}
			} else {
				for (let k = 0; k < 3; k++) {
					rgba[o + k] = Math.round((d[o + k]! * a) / 255);
				}
			}
		}
		levels.push({ n, rgba });
	}
	return levels;
};

// Each print had, by its link ("" the game's own): null if there's none to
// show (a real ball's picture still on its way, or not to be had).
const prints = new Map<string, PrintLevel[] | null>();

const ownPrint = (): PrintLevel[] | null => {
	try {
		const cv = canvasOf(PRINT_N);
		const g = cv?.getContext("2d") as CanvasRenderingContext2D | null;
		if (!cv || !g || typeof g.getImageData !== "function") {
			return null;
		}
		paintPrint(g);
		return levelsOf(cv, true);
	} catch {
		return null;
	}
};

const realPrint = async (url: string): Promise<PrintLevel[] | null> => {
	const r = await fetch(url);
	if (!r.ok) {
		throw new Error(`ball print: ${r.status}`);
	}
	const pic = await createImageBitmap(await r.blob());
	const cv = canvasOf(PRINT_N);
	const g = cv?.getContext("2d") as CanvasRenderingContext2D | null;
	if (!cv || !g) {
		return null;
	}
	g.imageSmoothingEnabled = true;
	g.imageSmoothingQuality = "high";
	g.drawImage(pic, 0, 0, PRINT_N, PRINT_N);
	pic.close();
	return levelsOf(cv, false);
};

// THE PRINT ON THE BALL NOW (see setBallSeason). A real ball's picture is
// fetched the first time it is asked for - none shown till it is in; the
// game's own if it can't be had.
export const printLevels = (): PrintLevel[] | null => {
	const key = printNow;
	const had = prints.get(key);
	if (had !== undefined) {
		return had;
	}
	if (key === "" || typeof fetch === "undefined") {
		const own = prints.get("") ?? ownPrint();
		prints.set("", own);
		prints.set(key, own);
		return own;
	}
	prints.set(key, null);
	realPrint(key)
		.then((levels) => {
			prints.set(key, levels ?? prints.get("") ?? ownPrint());
		})
		.catch(() => {
			prints.set(key, ownPrint());
		});
	return null;
};

// The print at (u, v), smoothly: its color times how much of it is there,
// and how much (into out[0] to out[3], 0 to 1).
const sampleAt = (lv: PrintLevel, u: number, v: number, out: Float64Array) => {
	const n = lv.n;
	const fx = ((u + 1) / 2) * n - 0.5;
	const fy = ((1 - v) / 2) * n - 0.5;
	const x0 = Math.floor(fx);
	const y0 = Math.floor(fy);
	if (x0 < 0 || y0 < 0 || x0 >= n - 1 || y0 >= n - 1) {
		out.fill(0);
		return;
	}
	const tx = fx - x0;
	const ty = fy - y0;
	const i = (y0 * n + x0) * 4;
	const j = i + n * 4;
	const w00 = (1 - tx) * (1 - ty);
	const w10 = tx * (1 - ty);
	const w01 = (1 - tx) * ty;
	const w11 = tx * ty;
	const { rgba } = lv;
	for (let k = 0; k < 4; k++) {
		out[k] =
			(rgba[i + k]! * w00 +
				rgba[i + 4 + k]! * w10 +
				rgba[j + k]! * w01 +
				rgba[j + 4 + k]! * w11) /
			255;
	}
};

const levelFor = (levels: PrintLevel[], radius: number): PrintLevel => {
	let best = levels[0]!;
	for (const lv of levels) {
		if (lv.n >= radius * 2) {
			best = lv;
		}
	}
	return best;
};

// Fine pebbling: a speck per cell of a grid over the ball, light or dark -
// never finer than a pixel and a half, or it would crawl as the ball turns.
const grainAt = (x: number, y: number, z: number, k: number): number => {
	let h =
		Math.imul(Math.floor(x * k), 0x27d4eb2d) ^
		Math.imul(Math.floor(y * k), 0x165667b1) ^
		Math.imul(Math.floor(z * k), 0x5bd1e995);
	h = Math.imul(h ^ (h >>> 15), 0x2c1b3c6d);
	h ^= h >>> 13;
	return ((h >>> 0) & 0xff) / 127.5 - 1;
};

// THE SURFACE at a point on the ball (its frame): its color before the light
// falls on it, into out. radius: the ball's in pixels; pixel: the angle over
// the ball one pixel spans there.
export type BallSurface = {
	levels: PrintLevel[] | null;
	level: PrintLevel | undefined;
	// The print's strength (it fades out on a ball too small to show it).
	printK: number;
	grainK: number;
	grainA: number;
	// The channels: half their width, in radians, and how dark (a ball a few
	// pixels across shows only a hint of them).
	half: number;
	seamK: number;
	cov: Float64Array;
};

export const surfaceFor = (radius: number): BallSurface => {
	const levels = printLevels();
	return {
		levels,
		level: levels ? levelFor(levels, radius) : undefined,
		printK: Math.min(1, Math.max(0, (radius - 4) / 6)),
		grainK: Math.min(70, radius / 1.5),
		grainA: radius > 5 ? 0.06 : 0,
		half: Math.max(0.016, 0.55 / radius),
		seamK: Math.min(1, Math.max(0.4, radius / 7)),
		cov: new Float64Array(4),
	};
};

export const ballSurface = (
	s: BallSurface,
	x: number,
	y: number,
	z: number,
	pixel: number,
	out: Float64Array,
) => {
	let r = leatherNow[0];
	let g = leatherNow[1];
	let b = leatherNow[2];
	if (s.level && s.printK > 0 && (x > 0.12 || x < -0.12)) {
		// The printed side square on, the word alone on the other side.
		const front = x > 0;
		const u = front ? -z : z;
		if (front || y > 0.08) {
			sampleAt(s.level, u, y, s.cov);
			const k = s.printK;
			const all = s.cov[3]! * k;
			if (all > 0.001) {
				const left = 1 - all;
				r = r * left + s.cov[0]! * k * 255;
				g = g * left + s.cov[1]! * k * 255;
				b = b * left + s.cov[2]! * k * 255;
			}
		}
	}
	if (s.grainA > 0) {
		const k = 1 + grainAt(x, y, z, s.grainK) * s.grainA;
		r *= k;
		g *= k;
		b *= k;
	}
	const d = channelDistance(x, y, z);
	const reach = s.half + pixel * 0.5;
	if (d < reach) {
		const e = Math.min(1, (reach - d) / Math.max(pixel, 1e-3)) * s.seamK;
		r += (channelNow[0] - r) * e;
		g += (channelNow[1] - g) * e;
		b += (channelNow[2] - b) * e;
	}
	out[0] = r;
	out[1] = g;
	out[2] = b;
};

// HOW IT SITS. Its frame against the picture's (x right, y up, z out of the
// picture toward the camera): as it was in his hands - the printed side a
// little to the right of facing the camera, and tipped forward - and turned from
// there by its spin, about the level axis square to the way it goes (spin > 0
// rolls it on that way, the top going first; with no way given, toward the
// far basket). Columns: where the ball's x, y and z point in the picture.

type V3 = [number, number, number];

const turnAbout = (v: V3, a: V3, angle: number): V3 => {
	// Rodrigues.
	const c = Math.cos(angle);
	const s = Math.sin(angle);
	const d = v[0] * a[0] + v[1] * a[1] + v[2] * a[2];
	return [
		v[0] * c + (a[1] * v[2] - a[2] * v[1]) * s + a[0] * d * (1 - c),
		v[1] * c + (a[2] * v[0] - a[0] * v[2]) * s + a[1] * d * (1 - c),
		v[2] * c + (a[0] * v[1] - a[1] * v[0]) * s + a[2] * d * (1 - c),
	];
};

export const HELD: [V3, V3, V3] = (() => {
	// Square on: its x toward the camera, y up, z to the left.
	let cols: V3[] = [
		[0, 0, 1],
		[0, 1, 0],
		[-1, 0, 0],
	];
	for (const [axis, angle] of [
		[[0, 1, 0], 0.22],
		[[1, 0, 0], 0.12],
		[[0, 0, 1], -0.1],
	] as [V3, number][]) {
		cols = cols.map((c) => turnAbout(c, axis, angle));
	}
	return cols as [V3, V3, V3];
})();

// The picture's frame in the world, for this camera: right, up, toward it.
export const viewFrame = (cam: Camera): [V3, V3, V3] => {
	const R: V3 = [cam.right.x, cam.right.y, cam.right.z];
	const U: V3 = cam.upright ? [0, 0, 1] : [cam.up.x, cam.up.y, cam.up.z];
	let T: V3 = [-cam.fwd.x, -cam.fwd.y, -cam.fwd.z];
	const dr = T[0] * R[0] + T[1] * R[1] + T[2] * R[2];
	const du = T[0] * U[0] + T[1] * U[1] + T[2] * U[2];
	T = [
		T[0] - dr * R[0] - du * U[0],
		T[1] - dr * R[1] - du * U[1],
		T[2] - dr * R[2] - du * U[2],
	];
	const l = Math.hypot(T[0], T[1], T[2]) || 1;
	return [R, U, [T[0] / l, T[1] / l, T[2] / l]];
};

// The way across the floor (a yaw) a ball faces to show the camera its
// printed side as HELD has it: back toward the camera, square to its right.
export const facingCamera = (right: { x: number; y: number }) =>
	Math.atan2(right.y, right.x) - Math.PI / 2;

// Where its frame points in the picture with this much spin on it, going
// `way` (radians, across the floor from toward the far basket) - and, with
// `face`, its printed side turned to look that way across the floor (a yaw;
// see BallState) before it spins.
export const ballTurn = (
	frame: [V3, V3, V3],
	spin: number,
	way = 0,
	face?: number,
	// And then turned so, about axes fixed on the floor (see BallState turn).
	turn?: Quat,
): [V3, V3, V3] => {
	const [R, U, T] = frame;
	const held =
		face === undefined
			? HELD
			: HELD.map((c) =>
					turnAbout(c, [0, 1, 0], face - facingCamera({ x: R[0], y: R[1] })),
				);
	// The level axis square to the way it goes, in the picture.
	const wx = -Math.sin(way);
	const wy = Math.cos(way);
	const a: V3 = [
		R[0] * wx + R[1] * wy,
		U[0] * wx + U[1] * wy,
		T[0] * wx + T[1] * wy,
	];
	const l = Math.hypot(a[0], a[1], a[2]) || 1;
	const axis: V3 = [a[0] / l, a[1] / l, a[2] / l];
	const rolled = held.map((c) => turnAbout(c, axis, -spin)) as [V3, V3, V3];
	if (!turn) {
		return rolled;
	}
	// (Out of the picture's frame onto the floor, turned, and back.)
	return rolled.map((c) => {
		const [x, y, z] = qTurn(
			turn,
			R[0] * c[0] + U[0] * c[1] + T[0] * c[2],
			R[1] * c[0] + U[1] * c[1] + T[1] * c[2],
			R[2] * c[0] + U[2] * c[1] + T[2] * c[2],
		);
		return [
			R[0] * x + R[1] * y + R[2] * z,
			U[0] * x + U[1] * y + U[2] * z,
			T[0] * x + T[1] * y + T[2] * z,
		];
	}) as [V3, V3, V3];
};

// The mirror of the picture's frame in the floor: what a point on the ball's
// reflection shows of the ball itself.
export const floorMirror = (frame: [V3, V3, V3]): [V3, V3, V3] =>
	frame.map((a) =>
		frame.map((b) => a[0] * b[0] + a[1] * b[1] - a[2] * b[2]),
	) as [V3, V3, V3];

// THE LOOSE BALL, painted a pixel at a time onto a canvas of its own (one
// kept for each size) and laid into the picture: lit from up and to the left
// like everybody, darker toward its edge, with a soft shine off the leather.

export const LIGHT: V3 = (() => {
	const l: V3 = [-0.45, 0.7, 0.55];
	const n = Math.hypot(l[0], l[1], l[2]);
	return [l[0] / n, l[1] / n, l[2] / n];
})();
export const SHINE: V3 = (() => {
	const h: V3 = [LIGHT[0], LIGHT[1], LIGHT[2] + 1];
	const n = Math.hypot(h[0], h[1], h[2]);
	return [h[0] / n, h[1] / n, h[2] / n];
})();

type Scratch = {
	cv: HTMLCanvasElement;
	g: CanvasRenderingContext2D;
	img: ImageData;
};
const scratches = new Map<number, Scratch | null>();
const scratchOf = (n: number): Scratch | null => {
	let s = scratches.get(n);
	if (s !== undefined) {
		return s;
	}
	s = null;
	try {
		const cv = canvasOf(n);
		const g = cv?.getContext("2d") as CanvasRenderingContext2D | null;
		if (cv && g && typeof g.createImageData === "function") {
			s = { cv, g, img: g.createImageData(n, n) };
		}
	} catch {
		s = null;
	}
	scratches.set(n, s);
	return s;
};

const px = new Float64Array(3);

// (A ball right up against the camera painted no finer than this, and
// stretched.)
const PAINT_R_MOST = 90;

export const paintBall = (
	ctx: CanvasRenderingContext2D,
	cx0: number,
	cy0: number,
	r0: number,
	turn: [V3, V3, V3],
	mirror?: [V3, V3, V3],
): boolean => {
	if (typeof ctx.drawImage !== "function") {
		return false;
	}
	const scale = Math.min(1, PAINT_R_MOST / r0);
	const r = r0 * scale;
	const cx = cx0 * scale;
	const cy = cy0 * scale;
	const n = Math.ceil(r * 2) + 2;
	const s = scratchOf(n);
	if (!s) {
		return false;
	}
	const surface = surfaceFor(r);
	const x0 = Math.round(cx - n / 2);
	const y0 = Math.round(cy - n / 2);
	const d = s.img.data;
	const [X, Y, Z] = turn;
	for (let j = 0; j < n; j++) {
		const sy = (cy - (y0 + j + 0.5)) / r;
		for (let i = 0; i < n; i++) {
			const o = (j * n + i) * 4;
			const sx = (x0 + i + 0.5 - cx) / r;
			const q = sx * sx + sy * sy;
			const dist = Math.sqrt(q);
			const cover = Math.min(1, (1 - dist) * r + 0.5);
			if (cover <= 0) {
				d[o + 3] = 0;
				continue;
			}
			let nx: number;
			let ny: number;
			let nz: number;
			if (q < 1) {
				nx = sx;
				ny = sy;
				nz = Math.sqrt(1 - q);
			} else {
				nx = sx / dist;
				ny = sy / dist;
				nz = 0;
			}
			// (Seen in the floor: the ball's own point there.)
			let mx = nx;
			let my = ny;
			let mz = nz;
			if (mirror) {
				mx = mirror[0][0] * nx + mirror[0][1] * ny + mirror[0][2] * nz;
				my = mirror[1][0] * nx + mirror[1][1] * ny + mirror[1][2] * nz;
				mz = mirror[2][0] * nx + mirror[2][1] * ny + mirror[2][2] * nz;
			}
			const bx = mx * X[0] + my * X[1] + mz * X[2];
			const by = mx * Y[0] + my * Y[1] + mz * Y[2];
			const bz = mx * Z[0] + my * Z[1] + mz * Z[2];
			ballSurface(
				surface,
				bx,
				by,
				bz,
				1 / (r * Math.max(0.3, Math.sqrt(nz))),
				px,
			);
			const lam = Math.max(0, mx * LIGHT[0] + my * LIGHT[1] + mz * LIGHT[2]);
			const k = (0.55 + 0.55 * lam) * (0.8 + 0.2 * nz);
			const h = Math.max(0, mx * SHINE[0] + my * SHINE[1] + mz * SHINE[2]);
			const h2 = h * h;
			const h4 = h2 * h2;
			const shine = h4 * h4 * h4 * 0.22 * 255;
			d[o] = px[0]! * k + shine;
			d[o + 1] = px[1]! * k + shine * 0.92;
			d[o + 2] = px[2]! * k + shine * 0.82;
			d[o + 3] = 255 * cover;
		}
	}
	s.g.putImageData(s.img, 0, 0);
	if (scale < 1) {
		ctx.drawImage(s.cv, x0 / scale, y0 / scale, n / scale, n / scale);
	} else {
		ctx.drawImage(s.cv, x0, y0);
	}
	return true;
};
