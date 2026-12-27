// BLOCK LETTERS AND NUMBERS, as a football jersey's are: each drawn as the
// lines down the middle of its strokes, in a box one wide and one tall (its
// corners cut off square), and stroked as thick as they are - so they are
// the same on every device, whatever type it has.

type Line = readonly (readonly [number, number])[];
// (How much of each corner is cut off: across, down.)
const X = 0.26;
const Y = 0.13;
const M = 0.48;
const LOOP: Line = [
	[X, 0],
	[1 - X, 0],
	[1, Y],
	[1, 1 - Y],
	[1 - X, 1],
	[X, 1],
	[0, 1 - Y],
	[0, Y],
	[X, 0],
	[1 - X, 0],
];
const SIX: Line = [
	[1, 0.24],
	[1, Y],
	[1 - X, 0],
	[X, 0],
	[0, Y],
	[0, 1 - Y],
	[X, 1],
	[1 - X, 1],
	[1, 1 - Y],
	[1, M + Y],
	[1 - X, M],
	[0, M],
];
const HALF_TURN = (l: Line): Line => l.map(([x, y]) => [1 - x, 1 - y] as const);
const HOOK: Line = [
	[0, 0.24],
	[0, Y],
	[X, 0],
	[1 - X, 0],
	[1, Y],
];
const FOOT: Line = [
	[1, 1 - Y],
	[1 - X, 1],
	[X, 1],
	[0, 1 - Y],
	[0, 0.76],
];
// (Each letter's lines, and how wide it is for its height, of the usual.)
const LETTERS: Record<string, readonly [number, ...Line[]]> = {
	"0": [1, LOOP],
	"1": [
		0.62,
		[
			[0, 0.17],
			[0.5, 0],
			[0.5, 1],
		],
		[
			[-0.1, 1],
			[1.1, 1],
		],
	],
	"2": [1, [...HOOK, [1, 0.36], [0, 0.84], [0, 1], [1, 1], [1, 0.86]]],
	"3": [
		1,
		[...HOOK, [1, M - Y], [1 - X, M], [0.42, M]],
		[[1 - X, M], [1, M + Y], ...FOOT],
	],
	"4": [
		1,
		[
			[0.74, 1],
			[0.74, 0],
			[0.56, 0],
			[0, 0.6],
			[0, 0.7],
			[1.08, 0.7],
		],
	],
	"5": [1, [[1, 0], [0, 0], [0, 0.42], [1 - X, 0.42], [1, 0.42 + Y], ...FOOT]],
	"6": [1, SIX],
	"7": [
		1,
		[
			[0, 0.17],
			[0, 0],
			[1, 0],
			[1, 0.12],
			[0.42, 1],
		],
	],
	"8": [
		1,
		[
			[X, 0],
			[1 - X, 0],
			[1, Y],
			[1, M - Y],
			[1 - X, M],
			[X, M],
			[0, M - Y],
			[0, Y],
			[X, 0],
			[1 - X, 0],
		],
		[
			[X, M],
			[0, M + Y],
			[0, 1 - Y],
			[X, 1],
			[1 - X, 1],
			[1, 1 - Y],
			[1, M + Y],
			[1 - X, M],
		],
	],
	"9": [1, HALF_TURN(SIX)],
	A: [
		1,
		[
			[0, 1],
			[0, Y * 1.6],
			[X, 0],
			[1 - X, 0],
			[1, Y * 1.6],
			[1, 1],
		],
		[
			[0, 0.6],
			[1, 0.6],
		],
	],
	B: [
		1,
		[
			[0, M],
			[0, 0],
			[1 - X, 0],
			[1, Y],
			[1, M - Y],
			[1 - X, M],
			[0, M],
			[0, 1],
			[1 - X, 1],
			[1, 1 - Y],
			[1, M + Y],
			[1 - X, M],
		],
	],
	C: [
		1,
		[
			[1, 0.26],
			[1, Y],
			[1 - X, 0],
			[X, 0],
			[0, Y],
			[0, 1 - Y],
			[X, 1],
			[1 - X, 1],
			[1, 1 - Y],
			[1, 0.74],
		],
	],
	D: [
		1,
		[
			[0, 0.5],
			[0, 0],
			[1 - X, 0],
			[1, Y],
			[1, 1 - Y],
			[1 - X, 1],
			[0, 1],
			[0, 0.5],
		],
	],
	E: [
		0.9,
		[
			[1, 0],
			[0, 0],
			[0, 1],
			[1, 1],
		],
		[
			[0, M],
			[0.8, M],
		],
	],
	F: [
		0.88,
		[
			[1, 0],
			[0, 0],
			[0, 1],
		],
		[
			[0, M],
			[0.8, M],
		],
	],
	G: [
		1,
		[
			[1, 0.26],
			[1, Y],
			[1 - X, 0],
			[X, 0],
			[0, Y],
			[0, 1 - Y],
			[X, 1],
			[1 - X, 1],
			[1, 1 - Y],
			[1, 0.56],
			[0.58, 0.56],
		],
	],
	H: [
		1,
		[
			[0, 0],
			[0, 1],
		],
		[
			[1, 0],
			[1, 1],
		],
		[
			[0, 0.5],
			[1, 0.5],
		],
	],
	I: [
		0.28,
		[
			[0.5, 0],
			[0.5, 1],
		],
	],
	J: [
		0.95,
		[
			[1, 0],
			[1, 1 - Y],
			[1 - X, 1],
			[X, 1],
			[0, 1 - Y],
			[0, 0.68],
		],
	],
	K: [
		1,
		[
			[0, 0],
			[0, 1],
		],
		[
			[1, 0],
			[0.1, 0.53],
		],
		[
			[0.32, 0.42],
			[1, 1],
		],
	],
	L: [
		0.86,
		[
			[0, 0],
			[0, 1],
			[1, 1],
		],
	],
	M: [
		1.3,
		[
			[0, 1],
			[0, 0],
			[0.5, 0.62],
			[1, 0],
			[1, 1],
		],
	],
	N: [
		1.05,
		[
			[0, 1],
			[0, 0],
			[1, 1],
			[1, 0],
		],
	],
	O: [1, LOOP],
	P: [
		1,
		[
			[0, 1],
			[0, 0],
			[1 - X, 0],
			[1, Y],
			[1, 0.55 - Y],
			[1 - X, 0.55],
			[0, 0.55],
		],
	],
	Q: [
		1,
		LOOP,
		[
			[0.6, 0.7],
			[1.08, 1.06],
		],
	],
	R: [
		1,
		[
			[0, 1],
			[0, 0],
			[1 - X, 0],
			[1, Y],
			[1, 0.52 - Y],
			[1 - X, 0.52],
			[0, 0.52],
		],
		[
			[0.52, 0.52],
			[1, 1],
		],
	],
	S: [
		1,
		[
			[1, 0.24],
			[1, Y],
			[1 - X, 0],
			[X, 0],
			[0, Y],
			[0, M - Y],
			[X, M],
			[1 - X, M],
			[1, M + Y],
			[1, 1 - Y],
			[1 - X, 1],
			[X, 1],
			[0, 1 - Y],
			[0, 0.76],
		],
	],
	T: [
		1,
		[
			[-0.04, 0],
			[1.04, 0],
		],
		[
			[0.5, 0],
			[0.5, 1],
		],
	],
	U: [
		1,
		[
			[0, 0],
			[0, 1 - Y],
			[X, 1],
			[1 - X, 1],
			[1, 1 - Y],
			[1, 0],
		],
	],
	V: [
		1.08,
		[
			[0, 0],
			[0.5, 1],
			[1, 0],
		],
	],
	W: [
		1.45,
		[
			[0, 0],
			[0.23, 1],
			[0.5, 0.28],
			[0.77, 1],
			[1, 0],
		],
	],
	X: [
		1.05,
		[
			[0, 0],
			[1, 1],
		],
		[
			[1, 0],
			[0, 1],
		],
	],
	Y: [
		1.05,
		[
			[0, 0],
			[0.5, 0.5],
			[1, 0],
		],
		[
			[0.5, 0.5],
			[0.5, 1],
		],
	],
	Z: [
		1,
		[
			[0, 0],
			[1, 0],
			[0, 1],
			[1, 1],
		],
	],
	"-": [
		0.5,
		[
			[0, 0.5],
			[1, 0.5],
		],
	],
	".": [
		0.2,
		[
			[0.4, 0.99],
			[0.6, 0.99],
		],
	],
	"'": [
		0.2,
		[
			[0.5, 0],
			[0.5, 0.22],
		],
	],
};
// How thick its strokes are, how wide a letter is (over its lines), and how
// far apart two are - of how tall it stands.
const THICK = 0.2;
const WIDE = 0.42;
const APART = 0.12;

// `str` set in them, its middle at x, cy, `tall` tall - no wider than
// `widest`, narrowed to it - in `color`, edged in `edge` (outside it).
export const blockText = (
	g: Pick<
		CanvasRenderingContext2D,
		| "save"
		| "restore"
		| "translate"
		| "scale"
		| "beginPath"
		| "moveTo"
		| "lineTo"
		| "stroke"
		| "strokeStyle"
		| "lineWidth"
		| "lineJoin"
		| "lineCap"
		| "miterLimit"
	>,
	str: string,
	x: number,
	cy: number,
	tall: number,
	widest: number,
	color: string,
	edge?: string,
	// (How much farther apart than usual: a name's, of its height.)
	apart = 0,
) => {
	const set = str
		.normalize("NFD")
		.replaceAll(/[\u0300-\u036F]/g, "")
		.toUpperCase();
	const wide = (ch: string) =>
		ch === " " ? 0.3 : (LETTERS[ch]?.[0] ?? 0) * WIDE;
	const gap = THICK + APART + apart;
	let all = -gap + THICK;
	for (const ch of set) {
		all += wide(ch) + gap;
	}
	if (!(all > 0)) {
		return;
	}
	const inner = tall * (1 - THICK);
	const kx = Math.min(1, widest / (all * tall));
	const lines = (extra: number, style: string) => {
		g.strokeStyle = style;
		g.lineWidth = tall * (THICK + extra);
		g.lineJoin = "miter";
		g.lineCap = "butt";
		g.miterLimit = 3;
		let at = -all / 2 + THICK / 2;
		for (const ch of set) {
			const w = wide(ch);
			for (const line of LETTERS[ch]?.slice(1) ?? []) {
				g.beginPath();
				const l = line as Line;
				// (Its ends squared off past their last point: a stroke's own
				// thickness, and an edge's.)
				const past = (
					a: readonly [number, number],
					b: readonly [number, number],
				) => {
					const dx = (b[0] - a[0]) * w * tall;
					const dy = (b[1] - a[1]) * inner;
					const d = Math.hypot(dx, dy) || 1;
					const by = (tall * (THICK * 0.5 + extra * 0.5)) / d;
					return [dx * by, dy * by] as const;
				};
				for (const [i, [px, py]] of l.entries()) {
					let X0 = (at + px * w) * tall;
					let Y0 = (py - 0.5) * inner;
					if (i === 0) {
						const [ax, ay] = past(l[1]!, l[0]!);
						X0 += ax;
						Y0 += ay;
						g.moveTo(X0, Y0);
					} else {
						if (i === l.length - 1) {
							const [ax, ay] = past(l[i - 1]!, l[i]!);
							X0 += ax;
							Y0 += ay;
						}
						g.lineTo(X0, Y0);
					}
				}
				g.stroke();
			}
			at += w + gap;
		}
	};
	g.save();
	g.translate(x, cy);
	g.scale(kx, 1);
	if (edge) {
		lines(0.085, edge);
	}
	lines(0, color);
	g.restore();
};
