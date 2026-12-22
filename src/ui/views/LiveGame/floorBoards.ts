// THE WOOD OF A DRAWN FLOOR, board by board (feet): strips three inches wide
// laid end to end, each its own shade of the floor's stain - most of them
// near it, a few a good deal darker or paler - as maple comes out of the
// tree. A piece of floor big enough not to be seen repeating, drawn once and
// laid over and over (see LiveCourt).
//
// - planks: boards along the court.
// - parquet: five-foot panels of them, turned one way and the other.
// - herringbone: short slats in zigzag rows.

export type BoardLaying = "planks" | "parquet" | "herringbone";
export type Boards = {
	w: number;
	h: number;
	// The boards of each shade: how far from the floor's own (-1 the darkest,
	// 1 the palest).
	shades: { by: number; d: string }[];
	// Between one panel and the next.
	seams?: string;
};

// [shade, how many of a hundred boards].
const SHADES: [number, number][] = [
	[-1, 5],
	[-0.6, 12],
	[-0.3, 20],
	[0, 26],
	[0.35, 20],
	[0.7, 12],
	[1, 5],
];
const WIDE = 0.25;

const at = (x: number) => String(Math.round(x * 100) / 100);

// (The same boards every time.)
const picker = (from: number) => {
	let seed = from;
	const next = () => {
		seed = (seed * 48271) % 2147483647;
		return seed / 2147483647;
	};
	const shade = () => {
		let left = next() * 100;
		return SHADES.findIndex(([, n]) => (left -= n) < 0);
	};
	return { next, shade };
};
const board = (x: number, y: number, w: number, h: number) =>
	`M${at(x)} ${at(y)}h${at(w)}v${at(h)}h${at(-w)}Z`;

const planks = (): Boards => {
	const w = 47;
	const h = 12.5;
	const { next, shade } = picker(7);
	const d = SHADES.map(() => "");
	for (let row = 0; row < h / WIDE; row++) {
		// (From somewhere along the first of them, the last going on into it.)
		const first = -next() * 4;
		for (let x = first; x < w + first;) {
			const left = w + first - x;
			const long = left < 6 ? left : 1.5 + next() * 4;
			const k = shade();
			for (const from of x < 0 ? [x, x + w] : [x]) {
				d[k] += board(from, row * WIDE, long, WIDE);
			}
			x += long;
		}
	}
	return { w, h, shades: SHADES.map(([by], i) => ({ by, d: d[i]! })) };
};

const PANEL = 5;
const parquet = (): Boards => {
	const across = 4;
	const { next, shade } = picker(11);
	const d = SHADES.map(() => "");
	let seams = "";
	for (let px = 0; px < across; px++) {
		for (let py = 0; py < across; py++) {
			const along = (px + py) % 2 === 0;
			const x0 = px * PANEL;
			const y0 = py * PANEL;
			for (let row = 0; row < PANEL / WIDE; row++) {
				for (let u = 0; u < PANEL;) {
					const long = Math.min(PANEL - u, 0.8 + next() * 3);
					d[shade()] += along
						? board(x0 + u, y0 + row * WIDE, long, WIDE)
						: board(x0 + row * WIDE, y0 + u, WIDE, long);
					u += long;
				}
			}
			seams += board(x0, y0, PANEL, 0.05) + board(x0, y0, 0.05, PANEL);
		}
	}
	const w = across * PANEL;
	return {
		w,
		h: w,
		shades: SHADES.map(([by], i) => ({ by, d: d[i]! })),
		seams,
	};
};

const herringbone = (): Boards => {
	const w = 20;
	const high = 2.5;
	const rows = 8;
	const slat = 0.4;
	const { shade } = picker(5);
	const d = SHADES.map(() => "");
	for (let row = 0; row < rows; row++) {
		const y = row * high;
		const lean = row % 2 === 0 ? high * 0.8 : -high * 0.8;
		for (let i = 0; i < Math.round(w / slat); i++) {
			const x = i * slat + (row % 2 === 0 ? 0 : high * 0.8);
			const k = shade();
			for (const from of [x, x - w]) {
				d[k] += `M${at(from)} ${at(y)}h${slat}l${at(lean)} ${high}h${-slat}Z`;
			}
		}
	}
	return {
		w,
		h: rows * high,
		shades: SHADES.map(([by], i) => ({ by, d: d[i]! })),
	};
};

const laid: Partial<Record<BoardLaying, Boards>> = {};
export const boardsOf = (laying: BoardLaying): Boards =>
	(laid[laying] ??= { planks, parquet, herringbone }[laying]());

// A board so far from the floor's stain: a darker one redder too, a paler
// one creamier, and further apart the darker the stain - pale maple is all
// but even, honey oak is not.
export const boardColor = (floor: string, by: number): string => {
	const n = Number.parseInt(floor.replace("#", ""), 16);
	if (!Number.isFinite(n)) {
		return floor;
	}
	const rgb = [(n >> 16) & 255, (n >> 8) & 255, n & 255];
	const light = (0.3 * rgb[0]! + 0.59 * rgb[1]! + 0.11 * rgb[2]!) / 255;
	const far = 0.07 + 0.16 * Math.max(0, Math.min(1, (0.9 - light) * 1.6));
	const most = [0.7, 1, 1.45];
	return `#${rgb
		.map((c, i) =>
			Math.round(Math.max(0, Math.min(255, c * (1 + by * far * most[i]!))))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;
};
