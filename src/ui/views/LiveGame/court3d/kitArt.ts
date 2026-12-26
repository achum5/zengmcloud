import {
	canvasHere,
	isCanvas,
	loadSource,
	makeCanvas,
	pen2d,
	type PicSource,
	sourceDecoded,
} from "./canvases.ts";
import type { Kit } from "./figure.ts";
import { TEMPLATE_SEEN } from "./kitSeen.data.ts";
import { letGoOf } from "./letGo.ts";

// A TEAM'S OWN UNIFORM, FROM A PICTURE: its jersey and shorts laid out flat,
// the way a Minecraft skin is, and wrapped round every player who wears it.
//
// The picture is ART_W x ART_H (or two, three or four times that). The
// jersey is a band across the top and the shorts a band under it; each band
// is four panels side by side - his right side, his front, his left side,
// his back (seen from behind) - from the tops of his shoulders (the shorts:
// the top of the waistband) down to the hem. Every player wears the same
// picture, stretched to his build. His number and name are put on over it,
// in the colors of the swatches along the bottom - the team's own colors
// where a swatch is left clear - and so is the trim round the neck and
// armholes (see laidPixels). Clear parts of the picture are the color most
// of it is made in - the team's plain color, if most of it is clear (see
// dressKit).
//
// The template (kitTemplate.ts) draws its guides in ART_GUIDE magenta. Any
// of that left on a picture is painted over with the colors round it when
// the picture is read - so a guide line vanishes into whatever was painted
// either side of it - or left clear where nothing was.
//
// A picture ART_H_LETTERED tall (or two, three or four times that) has its
// own lettering too, under the swatches: a strip of settings the game keeps
// in it (where his number and name go, how big, the name's arch, whether
// the trim is the picture's own - see KitFit), then the team's number and
// name type, a character a cell, painted in its own colors and outlines.
// What it has a character for is set in it; a name with any character it
// hasn't, and a number or name on a picture with none, in the game's type.
//
// And one ART_H_BACK tall has his back number's digits in a row of their own
// under all that, for a jersey whose back number isn't his chest number
// again: one set in a logo or on a panel is made in colors that show up
// there (the Warriors' gold on their logo's blue), and the one on the plain
// cloth of his back is not (theirs the blue, on white).

export const ART_W = 256;
export const ART_H = 304;

// The panels across a band: his right side, his front, his left side, his
// back.
const SIDE_W = 32;
const FRONT_W = 96;
export const ART_PANELS = {
	right: { x: 0, w: SIDE_W },
	front: { x: SIDE_W, w: FRONT_W },
	left: { x: SIDE_W + FRONT_W, w: SIDE_W },
	back: { x: SIDE_W * 2 + FRONT_W, w: FRONT_W },
} as const;

export type ArtBand = { y: number; h: number };
export const ART_JERSEY: ArtBand = { y: 0, h: 128 };
export const ART_SHORTS: ArtBand = { y: 136, h: 136 };

// The swatches along the bottom, left to right: his number, the edge round
// it, his name, the trim - and, if the settings say so, the trim round his
// neck, where it isn't the armholes'. The trim's swatches are its bands
// from the jersey's edge in, top to bottom (one color, a trim of one).
export const ART_SWATCHES = {
	y: 280,
	size: 24,
	number: 8,
	numberEdge: 72,
	name: 136,
	trim: 200,
	neckTrim: 232,
} as const;

// The lettering, under the swatches of a picture that has it: the settings
// strip, and the rows of cells - the number's digits, the name's letters.
export const ART_H_LETTERED = 424;
export const ART_SETTINGS = { x: 8, y: 308, size: 8 } as const;
export type GlyphRow = {
	x: number;
	y: number;
	w: number;
	h: number;
	chars: string;
};
export const ART_DIGITS: GlyphRow = {
	x: 8,
	y: 328,
	w: 24,
	h: 32,
	chars: "0123456789",
};
export const ART_LETTERS: readonly GlyphRow[] = [
	{ x: 8, y: 372, w: 16, h: 20, chars: "ABCDEFGHIJKLMNO" },
	{ x: 8, y: 396, w: 16, h: 20, chars: "PQRSTUVWXYZ-'." },
];
// (His back number's, where they aren't the chest's.)
export const ART_H_BACK = 460;
export const ART_BACK_DIGITS: GlyphRow = { ...ART_DIGITS, y: 426 };

// THE MARKS ON HIS CHEST, DRAWN BIG: what is printed small by his neck - the
// maker's mark, a sponsor's patch, a tribute's - is a few pixels of the
// jersey, too few for a portrait of him, where it is most of what shows. So
// a picture may carry each again in the space between its swatches, at its
// true shape and as big as fits, and say in a strip of squares under the
// settings' where on the jersey it is printed (its box there: across from
// the front panel's edge, down, wide, tall). The 3D game has no use for
// them; a portrait takes the small one off and draws the big one in its
// place (see portraitJersey.ts).
export const ART_MARKS = {
	xs: [33, 97, 161],
	y: 280,
	w: 38,
	h: 24,
	squares: { x: 8, y: 318 },
} as const;
export type KitMark = {
	// The big one's box on the picture, in the picture's own pixels...
	drawn: readonly [x: number, y: number, w: number, h: number];
	// ... and the small one's on the jersey, in the template's.
	at: readonly [x: number, y: number, w: number, h: number];
};

// Where his number and name go and how big, against the usual (see
// LETTERING in sculpt.ts): sizes times the usual, heights in torso lengths
// up from the usual, the number on his chest across from his right edge of
// the front panel (-1) to his left (1), the name's arch from -1 (sagging) to
// 1 (an arch); and whether the trim round his neck and armholes is the
// game's (drawn along the jersey's edges as the trim swatch has it) or the
// picture's own - the game's this wide, times the usual (0, none), and the
// neck's from a swatch of its own or not. And the cut of its neck, as the
// real one is cut (none said: the game's V - see KitNeck).
export type KitFit = {
	numberSize: number;
	numberUp: number;
	numberAcross: number;
	backSize: number;
	backUp: number;
	nameSize: number;
	nameUp: number;
	nameArch: number;
	trim: "game" | "picture";
	trimWidth: number;
	neckTrim: boolean;
	// How far apart the letters of his name are set, in their own heights
	// (none said: LETTER_GAP).
	nameGap?: number;
	// Its chest number's size measured down a flat drawing of the jersey (a
	// strip from before the wider range), not set to look right on a man:
	// see chestSizeOf.
	drawn?: boolean;
	// No names on its back (most college jerseys): his number only.
	noName?: boolean;
	// No number on his chest (lettering down the front in its place, as on
	// some All-Star jerseys): his number on his back only.
	noChestNumber?: boolean;
	neck?: KitNeck;
};
// THE CUT OF A JERSEY'S NECK, as the real one is cut: in front, a scoop
// from the top of his shoulders `width` either side of the middle (times
// his shoulders' width - see sculpt.ts Cut) down to `depth` below them at
// the middle (times his height), as round as `round` says (1 a V, its
// sides straight; 2 round, half an ellipse; more, squarer; less, its sides
// bowed in) - and a point down the middle of it, `point` below his
// shoulders at its tip (none past the scoop if no lower), its sides
// straight up to the scoop, `pointIn` of the way out to `width` where they
// would reach his shoulders (a V-neck: as deep as its scoop, all the way
// out). Behind, a scoop `back` deep. Its trim this wide, times the usual
// (see KitFit.trimWidth).
export type KitNeck = {
	width: number;
	depth: number;
	round: number;
	point: number;
	pointIn: number;
	back: number;
	trim: number;
};
export const DEFAULT_FIT: KitFit = {
	numberSize: 1,
	numberUp: 0,
	numberAcross: 0,
	backSize: 1,
	backUp: 0,
	nameSize: 1,
	nameUp: 0,
	nameArch: 0,
	trim: "game",
	trimWidth: 1,
	neckTrim: false,
};

// How far apart a jersey's characters are set, in their own heights.
export const LETTER_GAP = 0.06;

// HOW BIG A REAL CHEST NUMBER IS on the court, whatever a picture was drawn
// from: in 27 game photos taken from straight ahead, ten of them NBA
// (2026-12-22), it stands 0.28 of the way from the bottom of the collar to
// the waistband and 0.35 of the chest's width under the arms; between the two
// on him (see ON_BACK in sculpt.ts), this much of LETTERING's size. What a
// jersey with none set has.
export const CHEST_USUAL = 0.72;
export const COURT_FIT: KitFit = { ...DEFAULT_FIT, numberSize: CHEST_USUAL };
// One measured down a flat drawing (KitFit.drawn) would come out small on
// him, his jersey being wide for its length, and drawings differ more than
// jerseys do: the usual one there measures CHEST_DRAWN, and one bigger or
// smaller is that much (a power) nearer to the usual.
const CHEST_DRAWN = 0.6;
const CHEST_GIVE = 0.5;
export const chestSizeOf = (fit: KitFit) =>
	fit.drawn
		? CHEST_USUAL * (fit.numberSize / CHEST_DRAWN) ** CHEST_GIVE
		: fit.numberSize;

export const ART_GUIDE = "#ff00ff";
const isGuide = (r: number, g: number, b: number) =>
	r >= 232 && g <= 40 && b >= 232;

export type Glyphs = Record<string, readonly [number, number, number, number]>;
export type KitArt = {
	// Tells pictures apart.
	id: string;
	// Its pixels, RGBA, `scale` times ART_W x ART_H.
	data: Uint8ClampedArray;
	scale: number;
	// The swatches' colors, where they're colored in.
	number?: string;
	numberEdge?: string;
	name?: string;
	trim?: string;
	// Its lettering: each character's box on the picture (in `data`'s own
	// pixels), and where his number and name go.
	glyphs?: Glyphs;
	// ... and those his back is set in, where its digits aren't the same.
	backGlyphs?: Glyphs;
	fit?: KitFit;
	// Its chest's marks, drawn big (see ART_MARKS).
	marks?: KitMark[];
};

// How a band wraps round him: the garment's half-width (a) and half-depth
// (b), where up him (U, feet) its band of the picture starts and stops, and
// the angle round him where his front and back panels give way to his sides
// - set so a foot is as many pixels on his sides as on his front.
export type ArtWrap = {
	a: number;
	b: number;
	top: number;
	bottom: number;
	band: ArtBand;
	turn: number;
	frontS: number;
	sideF: number;
};

export const artWrap = (
	a: number,
	b: number,
	top: number,
	bottom: number,
	band: ArtBand,
): ArtWrap => {
	const turn = Math.atan(((FRONT_W / SIDE_W) * b) / a);
	return {
		a,
		b,
		top,
		bottom,
		band,
		turn,
		frontS: a * Math.sin(turn),
		sideF: b * Math.cos(turn),
	};
};

const clampTo = (x: number, lo: number, hi: number) =>
	x < lo ? lo : x > hi ? hi : x;

// Where on the picture (in ART_W x ART_H pixels) a point on the garment is:
// U up him, S to his left and F forward of its middle, in feet. Its front
// and back are laid flat - how far across him, not how far round - so what
// is drawn there stands up straight however his chest curves. `notSide`
// keeps a point on the front or back (the inside of a leg of his shorts,
// which faces the other leg, not out to his side). Sets out[0], out[1].
export const artAt = (
	w: ArtWrap,
	U: number,
	S: number,
	F: number,
	notSide: boolean,
	out: Float64Array,
) => {
	const down = clampTo((w.top - U) / (w.top - w.bottom), 0, 1);
	out[1] = w.band.y + down * (w.band.h - 1);
	const phi = Math.abs(Math.atan2(S / w.a, F / w.b));
	let p: { x: number; w: number };
	let across: number;
	if (notSide || phi <= w.turn || phi >= Math.PI - w.turn) {
		const front = notSide ? F >= 0 : phi <= w.turn;
		p = front ? ART_PANELS.front : ART_PANELS.back;
		across = (front ? S : -S) / w.frontS;
	} else {
		// His right side seen from his right: his back to the left, his front
		// to the right. His left side the other way round.
		p = S < 0 ? ART_PANELS.right : ART_PANELS.left;
		across = (S < 0 ? F : -F) / w.sideF;
	}
	out[0] = clampTo(p.x + (across * 0.5 + 0.5) * p.w, p.x, p.x + p.w - 1);
};

// The picture's color at (x, y) - in ART_W x ART_H pixels, blended between
// them - into out (0-255). Returns how much of it there is: 0 where the
// picture is clear.
export const artColor = (
	art: Pick<KitArt, "data" | "scale">,
	x: number,
	y: number,
	out: Float64Array,
): number => {
	const s = art.scale;
	const W = ART_W * s;
	const px = clampTo(x * s + (s - 1) / 2, 0, W - 1);
	const py = clampTo(y * s + (s - 1) / 2, 0, ART_H * s - 1);
	const x0 = Math.floor(px);
	const y0 = Math.floor(py);
	const x1 = Math.min(W - 1, x0 + 1);
	const y1 = Math.min(ART_H * s - 1, y0 + 1);
	const fx = px - x0;
	const fy = py - y0;
	const d = art.data;
	const o00 = (y0 * W + x0) * 4;
	const o10 = (y0 * W + x1) * 4;
	const o01 = (y1 * W + x0) * 4;
	const o11 = (y1 * W + x1) * 4;
	const w00 = ((1 - fx) * (1 - fy) * d[o00 + 3]!) / 255;
	const w10 = (fx * (1 - fy) * d[o10 + 3]!) / 255;
	const w01 = ((1 - fx) * fy * d[o01 + 3]!) / 255;
	const w11 = (fx * fy * d[o11 + 3]!) / 255;
	const a = w00 + w10 + w01 + w11;
	if (a < 0.004) {
		return 0;
	}
	for (let c = 0; c < 3; c++) {
		out[c] =
			(d[o00 + c]! * w00 +
				d[o10 + c]! * w10 +
				d[o01 + c]! * w01 +
				d[o11 + c]! * w11) /
			a;
	}
	return a;
};

const hex = (r: number, g: number, b: number) =>
	`#${[r, g, b]
		.map((v) => Math.round(v).toString(16).padStart(2, "0"))
		.join("")}`;

// Whether a picture is the template's shape: ART_W x ART_H (or, lettered,
// ART_H_LETTERED - or ART_H_BACK, with a back number of its own), or two,
// three or four times it.
export const artScaleOf = (width: number, height: number) => {
	const scale = width / ART_W;
	return Number.isInteger(scale) &&
		scale >= 1 &&
		scale <= 4 &&
		[ART_H, ART_H_LETTERED, ART_H_BACK].some((h) => height === h * scale)
		? scale
		: undefined;
};

// THE SETTINGS STRIP: each setting a square of one color - its value in the
// red, the rest of 255 in the green (a check), a mark in the blue - after a
// first square that says the strip is there. After the trim's square, two
// that older pictures don't have: the chest number across him, and its size
// again over a wider range (down to a number inside a logo). Then three
// newer still: the back number's and the name's heights and the name's arch
// over wider ranges (a number up top with the name under it, a name arched
// like the real ones). Then the trim's width. (The trim's square: 1 the
// picture's own trim, 2 a neck trim of its own, 4 no names on its back, 8
// no number on his chest.)
const FIT_MARK = 0x5a;
const FIT_MAGIC = 0xa5;
const FIT_KEYS = [
	"numberSize",
	"numberUp",
	"backSize",
	"backUp",
	"nameSize",
	"nameUp",
	"nameArch",
] as const;
const sizeByte = (v: number) => Math.round((v - 0.5) * 170);
const upByte = (v: number) => Math.round(128 + v * 512);
const archByte = (v: number) => Math.round(128 + v * 127);
const toByte = (key: (typeof FIT_KEYS)[number], v: number) =>
	clampTo(
		key.endsWith("Size")
			? sizeByte(v)
			: key === "nameArch"
				? archByte(v)
				: upByte(v),
		0,
		255,
	);
const fromByte = (key: (typeof FIT_KEYS)[number], b: number) =>
	key.endsWith("Size")
		? 0.5 + b / 170
		: key === "nameArch"
			? clampTo((b - 128) / 127, -1, 1)
			: (b - 128) / 512;

// (How many squares the strip has: the first, the settings, the trim's, the
// two newer ones, the three newer still, the trim's width.)
export const FIT_SQUARES = FIT_KEYS.length + 8;
// Then its neck's cut, if the picture says (see KitNeck): its width, its
// depth, how round, its point's depth and how far out, its back's depth,
// its trim's width.
const NECK_KEYS = [
	"width",
	"depth",
	"round",
	"point",
	"pointIn",
	"back",
	"trim",
] as const;
export const NECK_SQUARES = NECK_KEYS.length;
// And, last, how far apart his name's letters are, if the picture says.
const GAP_SQUARE = FIT_SQUARES + NECK_SQUARES;
const GAP_MOST = 0.5;
const NECK_BYTES: Record<
	(typeof NECK_KEYS)[number],
	readonly [from: number, step: number]
> = {
	width: [0.3, 1 / 500],
	depth: [0, 1 / 2000],
	round: [0.5, 1 / 60],
	point: [0, 1 / 2000],
	pointIn: [0, 1 / 255],
	back: [0, 1 / 2000],
	trim: [0, 1 / 64],
};
const neckByte = (key: (typeof NECK_KEYS)[number], v: number) => {
	const [from, step] = NECK_BYTES[key];
	return clampTo(Math.round((v - from) / step), 0, 255);
};
const neckOf = (key: (typeof NECK_KEYS)[number], b: number) => {
	const [from, step] = NECK_BYTES[key];
	return from + b * step;
};
const NUMBER_SIZE_MIN = 0.2;
const WIDE_UP = 0.5;
const WIDE_ARCH = 4;
const acrossByte = (v: number) => clampTo(Math.round(128 + v * 127), 0, 255);
const wideSizeByte = (v: number) => clampTo(Math.round((v / 2) * 255), 0, 255);
const wideUpByte = (v: number) =>
	clampTo(Math.round(128 + (v / WIDE_UP) * 127), 0, 255);
const wideArchByte = (v: number) =>
	clampTo(Math.round(128 + (v / WIDE_ARCH) * 127), 0, 255);
// (The trim's width, times the usual: up to four, in 64ths.)
const TRIM_STEPS = 64;
const trimWidthByte = (v: number) =>
	clampTo(Math.round(v * TRIM_STEPS), 0, 255);

// The squares' bytes, in order.
const fitBytes = (fit: KitFit) => [
	FIT_MAGIC,
	...FIT_KEYS.map((key) => toByte(key, fit[key])),
	(fit.trim === "picture" ? 1 : 0) |
		(fit.neckTrim ? 2 : 0) |
		(fit.noName ? 4 : 0) |
		(fit.noChestNumber ? 8 : 0),
	acrossByte(fit.numberAcross),
	wideSizeByte(fit.numberSize),
	wideUpByte(fit.backUp),
	wideUpByte(fit.nameUp),
	wideArchByte(fit.nameArch),
	trimWidthByte(fit.trimWidth),
	...(fit.neck ? NECK_KEYS.map((key) => neckByte(key, fit.neck![key])) : []),
];

// One square of a strip: its byte in or out of a picture's pixels (the
// square's corner in the template's).
const writeSquare = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
	x: number,
	y: number,
	b: number,
) => {
	const S = ART_SETTINGS.size * scale;
	for (let yy = y * scale; yy < y * scale + S; yy++) {
		for (let xx = x * scale; xx < x * scale + S; xx++) {
			const o = (yy * width + xx) * 4;
			data[o] = b;
			data[o + 1] = 255 - b;
			data[o + 2] = FIT_MARK;
			data[o + 3] = 255;
		}
	}
};
const readSquare = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
	atX: number,
	atY: number,
): number | undefined => {
	const S = ART_SETTINGS.size * scale;
	const x0 = atX * scale + S / 4;
	const y0 = atY * scale + S / 4;
	let r = 0;
	let g = 0;
	let b = 0;
	let n = 0;
	for (let y = Math.floor(y0); y < y0 + S / 2; y++) {
		for (let x = Math.floor(x0); x < x0 + S / 2; x++) {
			const o = (y * width + x) * 4;
			if (data[o + 3]! < 200) {
				return undefined;
			}
			r += data[o]!;
			g += data[o + 1]!;
			b += data[o + 2]!;
			n++;
		}
	}
	r /= n;
	g /= n;
	b /= n;
	return Math.abs(r + g - 255) <= 8 && Math.abs(b - FIT_MARK) <= 12
		? Math.round((r + 255 - g) / 2)
		: undefined;
};

// A mark's box as its four squares, and back: each side from where, and how
// many of the template's pixels a step.
const MARK_BYTES = [
	[ART_PANELS.front.x, 0.4],
	[0, 0.25],
	[0, 1 / 6],
	[0, 1 / 6],
] as const;
const markSquare = (i: number, side: number) =>
	ART_MARKS.squares.x + (i * MARK_BYTES.length + side) * ART_SETTINGS.size;
export const writeMarkBox = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
	i: number,
	at: KitMark["at"],
) => {
	for (const [side, [from, step]] of MARK_BYTES.entries()) {
		writeSquare(
			data,
			width,
			scale,
			markSquare(i, side),
			ART_MARKS.squares.y,
			clampTo(Math.round((at[side]! - from) / step), 0, 255),
		);
	}
};

const readMarks = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
): KitMark[] => {
	const marks: KitMark[] = [];
	for (const [i, x0] of ART_MARKS.xs.entries()) {
		const at = MARK_BYTES.map(([from, step], side) => {
			const b = readSquare(
				data,
				width,
				scale,
				markSquare(i, side),
				ART_MARKS.squares.y,
			);
			return b === undefined ? Number.NaN : from + b * step;
		});
		if (at.some((v) => Number.isNaN(v)) || at[2]! <= 0 || at[3]! <= 0) {
			continue;
		}
		let left = Infinity;
		let right = -Infinity;
		let top = Infinity;
		let low = -Infinity;
		for (
			let y = ART_MARKS.y * scale;
			y < (ART_MARKS.y + ART_MARKS.h) * scale;
			y++
		) {
			for (let x = x0 * scale; x < (x0 + ART_MARKS.w) * scale; x++) {
				if (data[(y * width + x) * 4 + 3]! > 0) {
					left = Math.min(left, x);
					right = Math.max(right, x);
					top = Math.min(top, y);
					low = Math.max(low, y);
				}
			}
		}
		if (right >= left) {
			marks.push({
				drawn: [left, top, right - left + 1, low - top + 1],
				at: [at[0]!, at[1]!, at[2]!, at[3]!],
			});
		}
	}
	return marks;
};

// A KitFit written into a lettered picture's pixels (RGBA, ART_W * scale
// wide).
export const writeFit = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
	fit: KitFit,
) => {
	const S = ART_SETTINGS.size * scale;
	const clear = (from: number, n: number) => {
		const x0 = (ART_SETTINGS.x + from * ART_SETTINGS.size) * scale;
		const y0 = ART_SETTINGS.y * scale;
		for (let y = y0; y < y0 + S; y++) {
			data.fill(0, (y * width + x0) * 4, (y * width + x0 + n * S) * 4);
		}
	};
	// (No neck said: none left from before.)
	if (!fit.neck) {
		clear(FIT_SQUARES, NECK_SQUARES);
	}
	if (fit.nameGap === undefined) {
		clear(GAP_SQUARE, 1);
	}
	const square = (b: number, i: number) => {
		writeSquare(
			data,
			width,
			scale,
			ART_SETTINGS.x + i * ART_SETTINGS.size,
			ART_SETTINGS.y,
			b,
		);
	};
	fitBytes(fit).forEach(square);
	if (fit.nameGap !== undefined) {
		square(
			clampTo(Math.round((fit.nameGap / GAP_MOST) * 255), 0, 255),
			GAP_SQUARE,
		);
	}
	// (Its size still the drawing's: no square of the wider range, which says
	// it was set on a man.)
	if (fit.drawn) {
		clear(FIT_KEYS.length + 2, 2);
	}
};

// The KitFit in a lettered picture's pixels, if it has one.
export const readFit = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
): KitFit | undefined => {
	const byteAt = (i: number) =>
		readSquare(
			data,
			width,
			scale,
			ART_SETTINGS.x + i * ART_SETTINGS.size,
			ART_SETTINGS.y,
		);
	if (byteAt(0) !== FIT_MAGIC) {
		return undefined;
	}
	const fit: KitFit = { ...DEFAULT_FIT };
	for (const [i, key] of FIT_KEYS.entries()) {
		const b = byteAt(i + 1);
		if (b === undefined) {
			return undefined;
		}
		fit[key] = fromByte(key, b);
	}
	const flags = byteAt(FIT_KEYS.length + 1);
	if (flags === undefined) {
		return undefined;
	}
	fit.trim = flags & 1 ? "picture" : "game";
	fit.neckTrim = (flags & 2) !== 0;
	if (flags & 4) {
		fit.noName = true;
	}
	if (flags & 8) {
		fit.noChestNumber = true;
	}
	const across = byteAt(FIT_KEYS.length + 2);
	const wideSize = byteAt(FIT_KEYS.length + 3);
	if (across !== undefined && wideSize !== undefined) {
		fit.numberAcross = clampTo((across - 128) / 127, -1, 1);
		fit.numberSize = clampTo((wideSize * 2) / 255, NUMBER_SIZE_MIN, 2);
	} else {
		fit.drawn = true;
	}
	const wide = [4, 5, 6].map((i) => byteAt(FIT_KEYS.length + i));
	if (wide.every((b) => b !== undefined)) {
		const [backUp, nameUp, nameArch] = wide as number[];
		fit.backUp = ((backUp! - 128) / 127) * WIDE_UP;
		fit.nameUp = ((nameUp! - 128) / 127) * WIDE_UP;
		fit.nameArch = ((nameArch! - 128) / 127) * WIDE_ARCH;
	}
	const trimWidth = byteAt(FIT_KEYS.length + 7);
	if (trimWidth !== undefined) {
		fit.trimWidth = trimWidth / TRIM_STEPS;
	}
	const neck = NECK_KEYS.map((_, i) => byteAt(FIT_SQUARES + i));
	if (neck.every((b) => b !== undefined)) {
		fit.neck = Object.fromEntries(
			NECK_KEYS.map((key, i) => [key, neckOf(key, neck[i]!)]),
		) as KitNeck;
	}
	const nameGap = byteAt(GAP_SQUARE);
	if (nameGap !== undefined) {
		fit.nameGap = (nameGap / 255) * GAP_MOST;
	}
	return fit;
};

// The characters a lettered picture has in some of its rows (those of one
// kind together), each one's box (in its own pixels):
// as wide as what is painted in its cell, as tall as all the characters of
// its kind (so they stand on one line). A cell's background, if it was
// painted in (its corners all one color), is keyed out of it.
const glyphsOf = (
	data: Uint8ClampedArray,
	width: number,
	scale: number,
	kinds: (readonly GlyphRow[])[],
): Glyphs | undefined => {
	const out: Glyphs = {};
	const dist = (o: number, c: readonly number[]) =>
		Math.abs(data[o]! - c[0]!) +
		Math.abs(data[o + 1]! - c[1]!) +
		Math.abs(data[o + 2]! - c[2]!);
	for (const rows of kinds) {
		const found: { ch: string; x0: number; x1: number; top: number }[] = [];
		let relTop = Infinity;
		let relBottom = -Infinity;
		for (const row of rows) {
			for (const [i, ch] of [...row.chars].entries()) {
				const cx0 = (row.x + i * row.w) * scale + scale;
				const cy0 = row.y * scale + scale;
				const cx1 = (row.x + (i + 1) * row.w) * scale - scale;
				const cy1 = (row.y + row.h) * scale - scale;
				const corner = (x: number, y: number) => (y * width + x) * 4;
				const corners = [
					corner(cx0, cy0),
					corner(cx1 - 1, cy0),
					corner(cx0, cy1 - 1),
					corner(cx1 - 1, cy1 - 1),
				];
				let bg: number[] | undefined;
				if (
					corners.every((o) => data[o + 3]! > 200) &&
					corners.every((o) => !isGuide(data[o]!, data[o + 1]!, data[o + 2]!))
				) {
					const c0 = [
						data[corners[0]!]!,
						data[corners[0]! + 1]!,
						data[corners[0]! + 2]!,
					];
					if (corners.every((o) => dist(o, c0) < 40)) {
						bg = c0;
					}
				}
				let x0 = Infinity;
				let x1 = -Infinity;
				let y0 = Infinity;
				let y1 = -Infinity;
				for (let y = cy0; y < cy1; y++) {
					for (let x = cx0; x < cx1; x++) {
						const o = (y * width + x) * 4;
						if (bg && dist(o, bg) < 40) {
							data[o + 3] = 0;
							continue;
						}
						if (
							data[o + 3]! > 127 &&
							!isGuide(data[o]!, data[o + 1]!, data[o + 2]!)
						) {
							x0 = Math.min(x0, x);
							x1 = Math.max(x1, x);
							y0 = Math.min(y0, y);
							y1 = Math.max(y1, y);
						}
					}
				}
				if (x1 >= x0) {
					found.push({ ch, x0, x1, top: row.y * scale });
					relTop = Math.min(relTop, y0 - row.y * scale);
					relBottom = Math.max(relBottom, y1 - row.y * scale);
				}
			}
		}
		for (const f of found) {
			out[f.ch] = [
				f.x0,
				f.top + relTop,
				f.x1 - f.x0 + 1,
				relBottom - relTop + 1,
			];
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

// The template's guides, where they're left on a picture (RGBA, width x
// height, `scale` times the template): the paint round them over them, or
// clear where there's none.
export const clearGuides = (
	data: Uint8ClampedArray,
	width: number,
	height: number,
	scale: number,
) => {
	const guide = new Uint8Array(width * height);
	for (let i = 0; i < guide.length; i++) {
		const o = i * 4;
		if (data[o + 3]! > 0 && isGuide(data[o]!, data[o + 1]!, data[o + 2]!)) {
			guide[i] = 1;
		}
	}
	const R = 2 * scale;
	for (let y = 0; y < height; y++) {
		for (let x = 0; x < width; x++) {
			const i = y * width + x;
			if (!guide[i]) {
				continue;
			}
			if (y >= ART_H * scale) {
				// (In the lettering, clear - never the color of a character.)
				data[i * 4 + 3] = 0;
				continue;
			}
			let r = 0;
			let g = 0;
			let b = 0;
			let n = 0;
			for (
				let yy = Math.max(0, y - R);
				yy <= Math.min(height - 1, y + R);
				yy++
			) {
				for (
					let xx = Math.max(0, x - R);
					xx <= Math.min(width - 1, x + R);
					xx++
				) {
					const j = yy * width + xx;
					const o = j * 4;
					if (!guide[j] && data[o + 3]! > 127) {
						r += data[o]!;
						g += data[o + 1]!;
						b += data[o + 2]!;
						n++;
					}
				}
			}
			const o = i * 4;
			if (n > 0) {
				data[o] = r / n;
				data[o + 1] = g / n;
				data[o + 2] = b / n;
				data[o + 3] = 255;
			} else {
				data[o + 3] = 0;
			}
		}
	}
};

// A picture's pixels made into a KitArt - undefined if it isn't the
// template's shape.
export const kitArtFromPixels = (
	data: Uint8ClampedArray,
	width: number,
	height: number,
	id: string,
): KitArt | undefined => {
	const scale = artScaleOf(width, height);
	if (scale === undefined) {
		return undefined;
	}
	// A swatch's color: the middle of it, if that's colored in - the trim's,
	// its top (its outermost band: see ART_SWATCHES).
	const swatch = (x: number, top = false): string | undefined => {
		const S = ART_SWATCHES.size;
		let r = 0;
		let g = 0;
		let b = 0;
		let n = 0;
		const y0 = top ? 1 : S * 0.25 * scale;
		const y1 = top ? 1 + scale : S * 0.75 * scale;
		for (let y = y0; y < y1; y++) {
			for (let xx = S * 0.25 * scale; xx < S * 0.75 * scale; xx++) {
				const o = ((ART_SWATCHES.y * scale + y) * width + x * scale + xx) * 4;
				if (data[o + 3]! > 127) {
					r += data[o]!;
					g += data[o + 1]!;
					b += data[o + 2]!;
					n++;
				}
			}
		}
		return n > ((y1 - y0) * S * scale) / 4
			? hex(r / n, g / n, b / n)
			: undefined;
	};
	const number = swatch(ART_SWATCHES.number);
	const numberEdge = swatch(ART_SWATCHES.numberEdge);
	const name = swatch(ART_SWATCHES.name);
	const trim = swatch(ART_SWATCHES.trim, true);
	const lettered = height >= ART_H_LETTERED * scale;
	const fit = lettered ? readFit(data, width, scale) : undefined;
	const glyphs = lettered
		? glyphsOf(data, width, scale, [[ART_DIGITS], ART_LETTERS])
		: undefined;
	const backDigits =
		height === ART_H_BACK * scale
			? glyphsOf(data, width, scale, [[ART_BACK_DIGITS]])
			: undefined;
	const marks = lettered ? readMarks(data, width, scale) : [];
	clearGuides(data, width, height, scale);
	return {
		id,
		data,
		scale,
		...(number ? { number } : {}),
		...(numberEdge ? { numberEdge } : {}),
		...(name ? { name } : {}),
		...(trim ? { trim } : {}),
		...(glyphs ? { glyphs } : {}),
		...(backDigits ? { backGlyphs: { ...glyphs, ...backDigits } } : {}),
		...(fit ? { fit } : {}),
		...(marks.length > 0 ? { marks } : {}),
	};
};

// WHICH OF THE TEMPLATE'S PIXELS SHOW ON A PLAYER (1), WHICH THE TRIM ROUND
// HIS NECK AND ARMHOLES COVERS (2), AND WHICH NEVER SHOW (0): ART_W x ART_H,
// as the template every picture is painted on has them (kitSeen.data.ts).
let seenOnTemplate: Uint8Array | undefined;
export const templateSeen = (): Uint8Array => {
	if (!seenOnTemplate) {
		const seen = new Uint8Array(ART_W * ART_H);
		let i = 0;
		for (const [, v, n] of TEMPLATE_SEEN.matchAll(/([X-Z])([\da-z]+)/g)) {
			const k = Number.parseInt(n!, 36);
			seen.fill(v === "X" ? 0 : v === "Y" ? 1 : 2, i, i + k);
			i += k;
		}
		seenOnTemplate = seen;
	}
	return seenOnTemplate;
};

// A PICTURE AS IT IS LAID ON HIM: its jersey and shorts, and its swatches
// (RGBA, ART_W x ART_H, `scale` times). A picture is painted for the
// template's jersey and shorts, cut where the template cuts them - and what
// he wears is cut where it is cut (as cloth, see meshBody.ts; painted, see
// sculpt.ts: neither the template's to the pixel). So a trim the picture has
// along its neck and armholes is not laid on him, nor anything past it that
// is not his uniform: what is painted beside it goes on there (see
// fillPast), and his trim is the game's, drawn along his jersey's own
// edges (see sculptGl.ts torsoAt) - its bands as the trim swatch has them,
// or the picture's own trim's, with that swatch left clear.
const laidBy = (
	art: KitArt,
	fill: typeof fillPast,
): Uint8ClampedArray<ArrayBuffer> => {
	const s = art.scale;
	const data = new Uint8ClampedArray(
		art.data.subarray(0, ART_W * s * ART_H * s * 4),
	);
	const seen = templateSeen();
	const own = art.fit?.trim === "picture";
	if (own && !art.trim) {
		trimFromPicture(data, s, seen);
	}
	for (const band of [ART_JERSEY, ART_SHORTS]) {
		fill(data, s, band, seen, own);
	}
	return data;
};
const once = (fill: typeof fillPast) => {
	const had = new WeakMap<KitArt, Uint8ClampedArray>();
	return (art: KitArt) => {
		let data = had.get(art);
		if (!data) {
			data = laidBy(art, fill);
			had.set(art, data);
		}
		return data;
	};
};
export const laidPixels = once((...on) => fillPast(...on));
// ... made each time it is asked for, and not kept (5 MB a uniform): for what
// is painted from it once.
export const laidAnew = (art: KitArt): Uint8ClampedArray<ArrayBuffer> =>
	laidBy(art, fillPast);
// ... each pixel's color times how much of it there is (see sculptGl.ts
// artTexImage). Made each time it is asked for, neither it nor what it is
// made from kept: it is only ever sent to the card, once a card (10 MB a
// uniform, kept all game for nothing).
export const laidPremultiplied = (art: KitArt): Uint8Array => {
	const px = laidBy(art, fillPast);
	const data = new Uint8Array(px.buffer);
	for (let i = 0; i < px.length; i += 4) {
		const a = px[i + 3]!;
		if (a < 255) {
			data[i] = Math.round((px[i]! * a) / 255);
			data[i + 1] = Math.round((px[i + 1]! * a) / 255);
			data[i + 2] = Math.round((px[i + 2]! * a) / 255);
		}
	}
	return data;
};
// ... and for a portrait of him, which tells the marks by his neck from
// what of them is laid past it (see portraitJersey.ts marksOff).
export const laidNear = once((data, s, band, seen) =>
	fillNear(data, s, band, seen),
);

// WHAT OF A BAND (of `data`, `s` times the template) IS NOT LAID ON HIM, what
// is painted there run on from what is. Most pictures are painted right on
// through all of it - across their panels down his sides, where the template
// narrows to his waist and his uniform as cloth does not; under his trim, so
// that a collar cut higher than the template's shows no torn edge - and are
// laid as they are there: each piece of it by itself, unless most of what is
// painted there is nothing like what shows level with it, or up or down from
// it.
//
// Where one is not - a collar of its own drawn there, the template's guides,
// a plain color - each pixel is what is painted level with it or straight up
// or down from it, whichever runs on the evener where it is: a pinstripe goes
// on up to his armhole, a hoop on round to it. (Till 2026-12-22 all of it was
// the nearest that shows, whichever way that was, and a pinstripe that ended
// there a solid patch.)
const RUNS = 24;
const CARRIES_ON = 0.4;
const NEAR_COLOR = 40;
const fillPast = (
	data: Uint8ClampedArray,
	s: number,
	band: ArtBand,
	seen: Uint8Array,
	// (A trim of its own painted there: none of that is laid on him.)
	own: boolean,
) => {
	const W = ART_W * s;
	const end = band.y + band.h;
	// (The middle of a pixel of the template's, at the picture's own size.)
	const at = (x: number, y: number) =>
		((y * s + (s >> 1)) * W + x * s + (s >> 1)) * 4;
	const apart = (a: number, b: number) =>
		Math.max(
			Math.abs(data[a]! - data[b]!),
			Math.abs(data[a + 1]! - data[b + 1]!),
			Math.abs(data[a + 2]! - data[b + 2]!),
			Math.abs(data[a + 3]! - data[b + 3]!),
		);
	let good = new Uint8Array(ART_W * ART_H);
	for (let i = band.y * ART_W; i < end * ART_W; i++) {
		good[i] = seen[i] === 1 ? 1 : 0;
	}
	// How far from a pixel the nearest good one is, round him to his right or
	// his left (0, 1), up or down him (2, 3) - 0, none.
	const STEPS = [
		[-1, 0],
		[1, 0],
		[0, -1],
		[0, 1],
	] as const;
	const far = (x: number, y: number, way: number) => {
		const [dx, dy] = STEPS[way]!;
		for (let d = 1; d < ART_W; d++) {
			const yy = y + dy * d;
			if (yy < band.y || yy >= end) {
				return 0;
			}
			if (good[yy * ART_W + ((x + dx * d + ART_W * 2) % ART_W)]) {
				return d;
			}
		}
		return 0;
	};
	const there = (x: number, y: number, way: number, d: number) =>
		at((x + STEPS[way]![0] * d + ART_W * 4) % ART_W, y + STEPS[way]![1] * d);

	// Each piece of it that hangs together: his trim's first, then - next to
	// what of that is laid as it is - the rest.
	const had = good.slice();
	for (const kind of own ? [0] : [2, 0]) {
		const pieces: number[][] = [];
		for (let i = band.y * ART_W; i < end * ART_W; i++) {
			if (had[i] || seen[i] !== kind) {
				continue;
			}
			had[i] = 1;
			const piece = [i];
			for (const j of piece) {
				const x = j % ART_W;
				const y = (j - x) / ART_W;
				for (const [dx, dy] of STEPS) {
					const yy = y + dy;
					const k = yy * ART_W + ((x + dx + ART_W) % ART_W);
					if (yy >= band.y && yy < end && !had[k] && seen[k] === kind) {
						had[k] = 1;
						piece.push(k);
					}
				}
			}
			pieces.push(piece);
		}
		const laid = pieces.filter((piece) => {
			const same = piece.filter((i) => {
				const x = i % ART_W;
				const y = (i - x) / ART_W;
				return STEPS.some((_, way) => {
					const d = far(x, y, way);
					return d > 0 && apart(at(x, y), there(x, y, way, d)) < NEAR_COLOR;
				});
			});
			return same.length > piece.length * CARRIES_ON;
		});
		for (const i of laid.flat()) {
			good[i] = 1;
		}
	}

	// (Nor what is next to a pixel not laid on him.)
	const kept = good.slice();
	for (let y = band.y; y < end; y++) {
		for (let x = 0; x < ART_W; x++) {
			for (const [dx, dy] of STEPS) {
				const yy = y + dy;
				if (
					yy >= band.y &&
					yy < end &&
					!good[yy * ART_W + ((x + dx + ART_W) % ART_W)]
				) {
					kept[y * ART_W + x] = 0;
				}
			}
		}
	}
	good = kept;
	// (Again from what is filled, till all of it is: a pixel with nothing
	// that shows level with it or in line with it, up or down.)
	const pixels = new Uint32Array(data.buffer, data.byteOffset, data.length / 4);
	for (;;) {
		const fills: [x: number, y: number, way: number, d: number][] = [];
		for (let y = band.y; y < end; y++) {
			for (let x = 0; x < ART_W; x++) {
				if (good[y * ART_W + x]) {
					continue;
				}
				let best = Infinity;
				let from: [number, number] | undefined;
				for (let way = 0; way < 4; way++) {
					const d = far(x, y, way);
					if (d === 0) {
						continue;
					}
					// (How far what it runs on from is from one color, on from
					// there; and all else even, the nearest.)
					const first = there(x, y, way, d);
					let off = 0;
					let n = 0;
					for (let k = 1; k <= RUNS; k++) {
						const yy = y + STEPS[way]![1] * (d + k);
						if (yy < band.y || yy >= end) {
							break;
						}
						off += apart(first, there(x, y, way, d + k));
						n += 1;
					}
					const cost = off / Math.max(1, n) + d * 0.1;
					if (cost < best) {
						best = cost;
						from = [way, d];
					}
				}
				if (from) {
					fills.push([x, y, ...from]);
				}
			}
		}
		if (fills.length === 0) {
			return;
		}
		for (const [x, y, way, d] of fills) {
			const [dx, dy] = STEPS[way]!;
			const x0 = ((x + dx * d + ART_W * 2) % ART_W) * s;
			const y0 = (y + dy * d) * s;
			for (let r = 0; r < s; r++) {
				for (let c = 0; c < s; c++) {
					// (The edge of that pixel nearest this one, along the way.)
					const cc = dx === 0 ? c : dx < 0 ? s - 1 : 0;
					const rr = dy === 0 ? r : dy < 0 ? s - 1 : 0;
					pixels[(y * s + r) * W + x * s + c] =
						pixels[(y0 + rr) * W + x0 + cc]!;
				}
			}
			good[y * ART_W + x] = 1;
		}
	}
};

// The same for a portrait: over each pixel that is not laid on him, the
// color of the nearest that is - one of the template's
// pixels that shows, and so do those next to it.
const fillNear = (
	data: Uint8ClampedArray,
	s: number,
	band: ArtBand,
	seen: Uint8Array,
) => {
	const W = ART_W * s;
	const y0 = band.y * s;
	const n = W * band.h * s;
	const shows = (x: number, y: number) =>
		x < 0 ||
		x >= ART_W ||
		y < band.y ||
		y >= band.y + band.h ||
		seen[y * ART_W + x] === 1;
	const keep = new Uint8Array(ART_W * band.h);
	for (let y = band.y; y < band.y + band.h; y++) {
		for (let x = 0; x < ART_W; x++) {
			keep[(y - band.y) * ART_W + x] =
				seen[y * ART_W + x] === 1 &&
				shows(x - 1, y) &&
				shows(x + 1, y) &&
				shows(x, y - 1) &&
				shows(x, y + 1)
					? 1
					: 0;
		}
	}
	// (Out from what is kept, a ring at a time: each pixel the color of the
	// one it was reached from.)
	const from = new Int32Array(n).fill(-1);
	const queue = new Int32Array(n);
	let tail = 0;
	for (let i = 0; i < n; i++) {
		const x = i % W;
		const y = (i - x) / W;
		if (keep[Math.floor(y / s) * ART_W + Math.floor(x / s)]) {
			from[i] = i;
			queue[tail++] = i;
		}
	}
	if (tail === 0 || tail === n) {
		return;
	}
	const H = band.h * s;
	for (let head = 0; head < tail; head++) {
		const i = queue[head]!;
		const x = i % W;
		const y = (i - x) / W;
		for (let dy = -1; dy <= 1; dy++) {
			for (let dx = -1; dx <= 1; dx++) {
				const xx = x + dx;
				const yy = y + dy;
				if (xx < 0 || xx >= W || yy < 0 || yy >= H) {
					continue;
				}
				const j = yy * W + xx;
				if (from[j]! < 0) {
					from[j] = from[i]!;
					queue[tail++] = j;
				}
			}
		}
	}
	for (let i = 0; i < n; i++) {
		const f = from[i]!;
		if (f !== i && f >= 0) {
			data.copyWithin((y0 * W + i) * 4, (y0 * W + f) * 4, (y0 * W + f) * 4 + 4);
		}
	}
};

// (The trim swatch painted with the bands of the picture's own trim, from
// the jersey's edge in: each the color most of the trim has so far in.)
const TRIM_BANDS = 4;
const trimFromPicture = (
	data: Uint8ClampedArray,
	s: number,
	seen: Uint8Array,
) => {
	const W = ART_W * s;
	const band = ART_JERSEY;
	// How far each of the trim's pixels is from where the jersey never shows
	// and from where it shows (template pixels, a step at a time).
	const reach = (v: number) => {
		const d = new Int32Array(ART_W * band.h).fill(-1);
		const queue: number[] = [];
		for (let i = 0; i < d.length; i++) {
			if (seen[band.y * ART_W + i] === v) {
				d[i] = 0;
				queue.push(i);
			}
		}
		for (let head = 0; head < queue.length; head++) {
			const i = queue[head]!;
			const x = i % ART_W;
			for (const j of [
				x > 0 ? i - 1 : -1,
				x < ART_W - 1 ? i + 1 : -1,
				i - ART_W,
				i + ART_W,
			]) {
				if (j >= 0 && j < d.length && d[j]! < 0) {
					d[j] = d[i]! + 1;
					queue.push(j);
				}
			}
		}
		return d;
	};
	const out = reach(0);
	const inside = reach(1);
	const bands = Array.from({ length: TRIM_BANDS }, commonest);
	for (let i = 0; i < ART_W * band.h; i++) {
		if (seen[band.y * ART_W + i] !== 2 || out[i]! < 0 || inside[i]! < 0) {
			continue;
		}
		const k = Math.floor(
			((out[i]! - 0.5) / (out[i]! + inside[i]! - 1)) * TRIM_BANDS,
		);
		const x = i % ART_W;
		const y = band.y + (i - x) / ART_W;
		// (The middle of the pixel, at the picture's own size.)
		const o = ((y * s + (s >> 1)) * W + x * s + (s >> 1)) * 4;
		if (data[o + 3]! > 127) {
			bands[Math.min(TRIM_BANDS - 1, Math.max(0, k))]!.add(data, o);
		}
	}
	const colors = bands.map((b) => b.most());
	if (colors.every((c) => c === undefined)) {
		return;
	}
	const S = ART_SWATCHES.size;
	for (let r = 0; r < S * s; r++) {
		// (The band the paint reads this row of the swatch for - see
		// sculptGl.ts torsoAt - or the nearest the picture has.)
		let k = Math.min(
			TRIM_BANDS - 1,
			Math.max(0, Math.floor(((r / s - 1) / (S - 3)) * TRIM_BANDS)),
		);
		for (let d = 1; !colors[k]; d++) {
			k = colors[k - d] ? k - d : colors[k + d] ? k + d : k;
		}
		const c = colors[k]!;
		for (let x = 0; x < S * s; x++) {
			const o = ((ART_SWATCHES.y * s + r) * W + ART_SWATCHES.trim * s + x) * 4;
			data[o] = c[0]!;
			data[o + 1] = c[1]!;
			data[o + 2] = c[2]!;
			data[o + 3] = 255;
		}
	}
};

// The color most of some pixels are, near enough: each added (RGBA, at
// `o` in `d`), then the average of those in the commonest of the bins they
// fall in - and how many there were of those.
const commonest = () => {
	const bins = new Map<number, number[]>();
	return {
		add: (d: Uint8ClampedArray, o: number) => {
			const key =
				((d[o]! >> 4) << 8) | ((d[o + 1]! >> 4) << 4) | (d[o + 2]! >> 4);
			let bin = bins.get(key);
			if (!bin) {
				bin = [0, 0, 0, 0];
				bins.set(key, bin);
			}
			bin[0]! += d[o]!;
			bin[1]! += d[o + 1]!;
			bin[2]! += d[o + 2]!;
			bin[3]! += 1;
		},
		most: (): [number, number, number, number] | undefined => {
			let most: number[] | undefined;
			for (const bin of bins.values()) {
				if (!most || bin[3]! > most[3]!) {
					most = bin;
				}
			}
			return most
				? [
						most[0]! / most[3]!,
						most[1]! / most[3]!,
						most[2]! / most[3]!,
						most[3]!,
					]
				: undefined;
		},
	};
};

// A uniform's picture, loaded: one hosted elsewhere asked for as a picture
// we may read back (its host must allow it - CORS), since every pixel of it
// is read to dress the players.
export const loadKitPicture = async (url: string): Promise<PicSource> => {
	const img = await loadSource(url, { cors: /^https?:\/\//.test(url) });
	await sourceDecoded(img);
	return img;
};

// EACH SIDE'S UNIFORM DRAWN FROM A PICTURE, if its team has one: the
// visitors' away one, the home team's home one. A replay wears the ones worn
// that night (`away`, `home`: the teams with that night's looks laid over
// them) - or, where one of those has since been replaced, the team's own now
// (`now`: the box score's own [visitors' away, home's home]). Its links to
// them the league's (`links` - see the worker's getJerseySkins).
export const kitSkinChoices = (
	away: { jerseySkins?: { away?: unknown } } | undefined,
	home: { jerseySkins?: { home?: unknown } } | undefined,
	now: readonly [unknown, unknown],
): string[][] =>
	[
		[away?.jerseySkins?.away, now[0]],
		[home?.jerseySkins?.home, now[1]],
	].map((ids) => ids.filter((id): id is string => typeof id === "string"));
export const kitArtsFor = async (
	choices: string[][],
	links: (ids: string[]) => Promise<Record<string, string> | undefined>,
): Promise<[KitArt?, KitArt?]> => {
	const urls = await links([...new Set(choices.flat())]);
	const made = await Promise.all(
		choices.map(async (side) => {
			const id = side.find((choice) => urls?.[choice] !== undefined);
			if (id === undefined) {
				return undefined;
			}
			try {
				return await sharedArt(urls![id]!, id);
			} catch {
				return undefined;
			}
		}),
	);
	return [made[0], made[1]];
};

// (One picture wanted twice at once - the men in it and the jerseys on their
// hangers -, or again while any of it is still up: read once, the same one
// for both. Megabytes each, so kept by nothing here once nobody has it.)
const artsMade = new Map<string, WeakRef<KitArt>>();
const artsComing = new Map<string, Promise<KitArt | undefined>>();
const sharedArt = (
	url: string,
	id: string,
): Promise<KitArt | undefined> | KitArt | undefined => {
	const had = artsMade.get(id)?.deref();
	if (had) {
		return had;
	}
	let coming = artsComing.get(id);
	if (!coming) {
		coming = loadKitPicture(url)
			.then((img) => {
				const art = kitArtOf(img, id);
				if (art) {
					artsMade.set(id, new WeakRef(art));
				}
				return art;
			})
			.finally(() => {
				artsComing.delete(id);
			});
		artsComing.set(id, coming);
	}
	return coming;
};

// A loaded picture made into a KitArt (see kitArtFromPixels).
export const kitArtOf = (img: PicSource, id: string): KitArt | undefined => {
	if (artScaleOf(img.width, img.height) === undefined || !canvasHere()) {
		return undefined;
	}
	const w = img.width;
	const h = img.height;
	const cv = makeCanvas();
	cv.width = w;
	cv.height = h;
	const g = pen2d(cv, { willReadFrequently: true });
	if (!g) {
		return undefined;
	}
	g.drawImage(img, 0, 0);
	let pixels: Uint8ClampedArray;
	try {
		pixels = g.getImageData(0, 0, w, h).data;
	} catch {
		// (A picture from a host that won't let it be read back.)
		return undefined;
	} finally {
		// Read into its pixels: the picture and the canvas it was read off let
		// go of now (see letGo.ts) - 7 MB each, a uniform's picture, and two
		// uniforms come in as a game starts, while a phone is shortest of
		// memory. Left to be collected, they were kept well into the game.
		cv.width = 0;
		cv.height = 0;
		if (!isCanvas(img)) {
			letGoOf(img);
		}
	}
	return kitArtFromPixels(pixels, w, h, id);
};

// THE COLOR A PICTURE'S JERSEY OR SHORTS IS MADE IN: the one most of what
// shows of it on the template is (near enough) - none if more of it is
// clear, left the team's plain color.
const madeIn = new WeakMap<KitArt, (string | undefined)[]>();
export const madeInOf = (art: KitArt, band: ArtBand): string | undefined => {
	let colors = madeIn.get(art);
	if (!colors) {
		const s = art.scale;
		const W = ART_W * s;
		const seen = templateSeen();
		colors = [ART_JERSEY, ART_SHORTS].map(({ y: top, h }) => {
			const made = commonest();
			let clear = 0;
			for (let y = top; y < top + h; y++) {
				for (let x = 0; x < ART_W; x++) {
					if (seen[y * ART_W + x] !== 1) {
						continue;
					}
					const o = ((y * s + (s >> 1)) * W + x * s + (s >> 1)) * 4;
					if (art.data[o + 3]! > 127) {
						made.add(art.data, o);
					} else {
						clear++;
					}
				}
			}
			const c = made.most();
			return c && c[3] > clear ? hex(c[0], c[1], c[2]) : undefined;
		});
		madeIn.set(art, colors);
	}
	return colors[band === ART_SHORTS ? 1 : 0];
};

// A team's kit with its picture's lettering and trim - and the colors its
// jersey and shorts are made in (seen inside them, and wherever the
// picture is clear).
export const dressKit = (kit: Kit, art: KitArt | undefined): Kit =>
	art
		? {
				...kit,
				jersey: madeInOf(art, ART_JERSEY) ?? kit.jersey,
				shorts: madeInOf(art, ART_SHORTS) ?? kit.shorts,
				trim: art.trim ?? kit.trim,
				number: art.number ?? kit.number,
				numberEdge: art.numberEdge ?? kit.numberEdge,
				...(art.name ? { name: art.name } : {}),
			}
		: kit;
