import {
	BANNER_FONTS,
	type BannerFont,
} from "../../../../common/realBanners.ts";
import { makeCourtRng } from "../courtRng.ts";
import type { PicPen, PicSource } from "./canvases.ts";
import { shade } from "./figure.ts";
import {
	lettersWith,
	type PictureFont,
	pictureFontsIn,
} from "./pictureFonts.ts";

// WHAT IS ON THE LED BOARDS, LAID OUT AND LETTERED THE WAY A BUILDING'S
// BOARDS ARE. From broadcast frames of the table and the ribbons:
// - one design from end to end - never a block of one color, then of
//   another, or a word cut in two by the end of the board: a mark and its
//   name, whole, as many times as fit, evenly spread, and between them what
//   goes with it.
// - in display lettering, heavy and close: its capitals about half as high
//   as the board, each brand's in its own.
// - on its brand's flat color - or, the team's own, on its color with bands
//   of light and dark running through it.
// Every board in the building - the table, the walls, the ribbons, the ring
// and the screens over center court - is painted from here.

// ---- lettering ----------------------------------------------------------------

// A face the boards are lettered in: its font, the weight of it, and how
// high its capitals are for its size.
const FACES = {
	condensed: { font: "barlow", weight: 800, caps: 0.7 },
	compressed: { font: "gothic", weight: 400, caps: 0.72 },
	narrow: { font: "robotoC", weight: 700, caps: 0.71 },
	grotesque: { font: "archivo", weight: 900, caps: 0.69 },
	wide: { font: "russo", weight: 400, caps: 0.7 },
	round: { font: "spartan", weight: 800, caps: 0.7 },
	slab: { font: "robotoSlab", weight: 800, caps: 0.71 },
	serif: { font: "fraunces", weight: 900, caps: 0.7 },
} as const satisfies Record<
	string,
	{ font: BannerFont; weight: number; caps: number }
>;
export type BoardFace = keyof typeof FACES;
export const BOARD_FACES = Object.keys(FACES) as BoardFace[];

export type Letters = { face: BoardFace; italic?: boolean };

const PLAIN = "Arial, 'Helvetica Neue', sans-serif";
const fontOf = (l: Letters, px: number) => {
	const f = FACES[l.face];
	return `${l.italic ? "italic " : ""}${f.weight} ${Math.max(4, px).toFixed(1)}px ${lettersWith(BANNER_FONTS[f.font], PLAIN)}`;
};
// Its fonts in, for a picture to be lettered with (see pictureFonts.ts).
export const boardFacesIn = (faces: readonly BoardFace[]): Promise<void> =>
	pictureFontsIn(
		faces.flatMap((f): PictureFont[] =>
			f in FACES ? [BANNER_FONTS[FACES[f].font]] : [],
		),
	);

// THE CLOCKS' AND SCORES' DIGITS: a face whose digits are all as wide as
// each other - a clock running is not to jump from side to side.
export const digitsFace = (face: BoardFace): BoardFace =>
	face === "condensed" ? "narrow" : face;

// The building's own lettering, for its team's words and its scoreboard:
// one of these to a team, always the same one.
const HOUSE: BoardFace[] = ["condensed", "narrow", "condensed", "grotesque"];
export const houseFace = (
	team: { abbrev?: string; name?: string } | undefined,
): BoardFace => {
	const rng = makeCourtRng(`boards|${team?.abbrev ?? team?.name ?? ""}`);
	return HOUSE[Math.floor(rng() * HOUSE.length)]!;
};

// How wide `text` is with its capitals `caps` px high.
export const lettersWide = (
	ctx: PicPen,
	text: string,
	caps: number,
	l: Letters,
): number => {
	ctx.font = fontOf(l, caps / FACES[l.face].caps);
	return ctx.measureText(text).width;
};
// Written from `x` on, the middle of its capitals at `mid`.
export const letter = (
	ctx: PicPen,
	text: string,
	x: number,
	mid: number,
	caps: number,
	l: Letters,
	color: string,
) => {
	ctx.font = fontOf(l, caps / FACES[l.face].caps);
	ctx.textAlign = "left";
	ctx.textBaseline = "alphabetic";
	ctx.fillStyle = color;
	ctx.fillText(text, x, mid + caps / 2);
};

// ---- colors -------------------------------------------------------------------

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
// Lettering that reads on a background: white, or near-black on a light one.
export const inkOn = (bg: string) =>
	luminance(bg) > 0.62 ? "#111216" : "#ffffff";
// Of these colors, the first bright enough to be read on black, else white.
export const onBlack = (...colors: string[]) =>
	colors.find((c) => luminance(c) >= 0.35) ?? "#ffffff";

// ---- laid out along a board ---------------------------------------------------

// Something to go on a board: how wide it is, and it drawn from `x` on.
export type Piece = { wide: number; draw: (x: number) => void };

// A mark and its words side by side, as one piece.
export const sideBySide = (gap: number, pieces: Piece[]): Piece => ({
	wide:
		pieces.reduce((n, p) => n + p.wide, 0) +
		gap * Math.max(0, pieces.length - 1),
	draw: (x) => {
		let at = x;
		for (const p of pieces) {
			p.draw(at);
			at += p.wide + gap;
		}
	},
});

// How many of a thing `wide` go whole along `w`, at least `gap` for each.
export const howMany = (w: number, wide: number, gap: number) =>
	Math.max(1, Math.floor(w / (wide + gap)));

// One piece in the middle of a board.
export const centered = (w: number, piece: Piece) => {
	piece.draw((w - piece.wide) / 2);
};

// One piece over and over along a board, `between` going in each gap: as
// many as fit whole at least `gap` apart, spread evenly, as far from the
// ends as from each other. (Too short a board for that: the piece as many
// times as it goes without; or once, `between` beside it if there is room.)
export const along = (w: number, gap: number, main: Piece, between?: Piece) => {
	const most = (n: number, wide: number) => wide + gap * n <= w;
	let row: Piece[] = [];
	if (between) {
		const n = Math.floor(
			(w + between.wide + gap) / (main.wide + between.wide + 2 * gap),
		);
		if (n >= 2) {
			row = Array.from({ length: 2 * n - 1 }, (_, i) =>
				i % 2 ? between : main,
			);
		}
	}
	if (row.length === 0) {
		const n = Math.floor((w + gap) / (main.wide + gap));
		row =
			n >= 2
				? Array.from({ length: n }, () => main)
				: between && most(1, main.wide + between.wide)
					? [main, between]
					: [main];
	}
	const space = (w - row.reduce((n, p) => n + p.wide, 0)) / (row.length + 1);
	let x = space;
	for (const p of row) {
		p.draw(x);
		x += p.wide + space;
	}
};

// ---- the team's ground --------------------------------------------------------

const leaning = (
	ctx: PicPen,
	x: number,
	w: number,
	y0: number,
	y1: number,
	lean: number,
) => {
	ctx.beginPath();
	ctx.moveTo(x + lean, y0);
	ctx.lineTo(x + w + lean, y0);
	ctx.lineTo(x + w, y1);
	ctx.lineTo(x, y1);
	ctx.closePath();
	ctx.fill();
};

// The team's color from end to end, bands of it lighter and darker running
// through it: leaning ones, or long waves, one or the other to a building.
export const teamGround = (
	ctx: PicPen,
	w: number,
	h: number,
	main: string,
	seed: string,
) => {
	const rng = makeCourtRng(`ground|${seed}`);
	const waves = rng() < 0.4;
	const light = luminance(main) > 0.62;
	const g = ctx.createLinearGradient(0, 0, 0, h);
	g.addColorStop(0, shade(main, light ? 0.1 : 0.08));
	g.addColorStop(1, shade(main, -0.22));
	ctx.fillStyle = g;
	ctx.fillRect(0, 0, w, h);
	const up = shade(main, 0.22);
	const down = shade(main, -0.34);
	ctx.save();
	if (waves) {
		ctx.lineCap = "butt";
		const long = h * 11;
		const lines: [number, number, string, number][] = [
			[0.1, 0.34, down, 0.5],
			[0.85, 0.3, up, 0.42],
			[0.5, 0.12, down, 0.4],
			[0.2, 0.05, up, 0.5],
		];
		lines.forEach(([at, thick, color, alpha], k) => {
			ctx.globalAlpha = alpha;
			ctx.strokeStyle = color;
			ctx.lineWidth = Math.max(1, thick * h);
			ctx.beginPath();
			for (let x = -h; x <= w + h; x += h * 0.5) {
				const y =
					at * h +
					0.34 * h * Math.sin((x / long) * Math.PI * 2 + k * 1.3) +
					0.1 * h * Math.sin((x / long) * Math.PI * 4.6 + k * 2.1);
				if (x === -h) {
					ctx.moveTo(x, y);
				} else {
					ctx.lineTo(x, y);
				}
			}
			ctx.stroke();
		});
	} else {
		const lean = h * 0.7;
		for (let x = -h * 2; x < w + h;) {
			const wide = h * (0.5 + 2.2 * rng());
			ctx.globalAlpha = 0.2 + 0.35 * rng();
			ctx.fillStyle = rng() < 0.5 ? down : up;
			leaning(ctx, x, wide, 0, h, lean);
			x += wide + h * (0.4 + 1.6 * rng());
		}
	}
	ctx.restore();
};

// Panels the length of the board in two colors by turns, the line between
// them leaning, one `piece` in the middle of each (as `panel` has it for
// that color): the shouts - every one of them whole.
export const inPanels = (
	ctx: PicPen,
	w: number,
	h: number,
	gap: number,
	wide: number,
	panel: (i: number) => { ground: string; piece: Piece },
) => {
	const n = howMany(w, wide, gap);
	const pw = w / n;
	const lean = h * 0.5;
	const at = Array.from({ length: n }, (_, i) => panel(i));
	at.forEach(({ ground }, i) => {
		const x = i === 0 ? -lean : i * pw - lean / 2;
		const g = ctx.createLinearGradient(0, 0, 0, h);
		g.addColorStop(0, shade(ground, 0.06));
		g.addColorStop(1, shade(ground, -0.16));
		ctx.fillStyle = g;
		leaning(ctx, x, w - x + lean, 0, h, lean);
	});
	at.forEach(({ piece }, i) => {
		piece.draw(i * pw + (pw - piece.wide) / 2);
	});
};

// ---- pieces -------------------------------------------------------------------

export const wordsPiece = (
	ctx: PicPen,
	text: string,
	mid: number,
	caps: number,
	l: Letters,
	color: string,
): Piece => ({
	wide: lettersWide(ctx, text, caps, l),
	draw: (x) => letter(ctx, text, x, mid, caps, l, color),
});
// A picture fitted in a box `high` by at most `most` across.
export const picturePiece = (
	ctx: PicPen,
	pic: PicSource,
	mid: number,
	high: number,
	most = high * 1.6,
): Piece => {
	const k = Math.min(high / pic.height, most / pic.width);
	const w = pic.width * k;
	const h = pic.height * k;
	return {
		wide: w,
		draw: (x) => {
			ctx.imageSmoothingQuality = "high";
			ctx.drawImage(pic, x, mid - h / 2, w, h);
		},
	};
};
// A crowd's level meter: so many bars, higher and lower.
export const meterPiece = (
	ctx: PicPen,
	h: number,
	bars: number,
	colors: [string, string],
): Piece => {
	const step = h * 0.2;
	return {
		wide: bars * step - step * 0.35,
		draw: (x) => {
			for (let k = 0; k < bars; k++) {
				const high = h * (0.28 + 0.12 * ((k * 5 + 2) % 6));
				ctx.fillStyle = colors[k % 2]!;
				ctx.fillRect(x + k * step, h * 0.94 - high, step * 0.65, high);
			}
		},
	};
};
// Three leaning strokes, to set words apart.
export const strokesPiece = (
	ctx: PicPen,
	mid: number,
	high: number,
	color: string,
): Piece => {
	const thick = high * 0.2;
	const lean = high * 0.4;
	return {
		wide: thick * 5 + lean,
		draw: (x) => {
			ctx.fillStyle = color;
			for (let k = 0; k < 3; k++) {
				leaning(
					ctx,
					x + k * thick * 2,
					thick,
					mid - high / 2,
					mid + high / 2,
					lean,
				);
			}
		},
	};
};
