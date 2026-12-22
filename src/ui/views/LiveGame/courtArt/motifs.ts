import type { CourtMotif } from "../../../../common/courtArt.ts";
import { COURT_H, COURT_W, RIM_INSET } from "../courtSpots.ts";

// WHAT IS DRAWN ON A FLOOR (see common/courtArt.ts), as outlines, in the
// court's feet: x along it from the left baseline, y from the far sideline
// to the near one - so a skyline, a mountain, stands up from the near one, as
// TV sees it. Each fills the whole floor, apron and all; where it goes on it
// is cut out of that (see areas.ts).

export type Shape = {
	d: string;
	// How much of the art's own opacity it has.
	o?: number;
	// A line so many feet wide; left out, filled in.
	w?: number;
	// Its pieces that cross painted as one, not cut out of each other.
	one?: true;
	// Filled from a color to nothing instead: from the first point to the
	// second, or out from the first over so many feet.
	fade?: { x1: number; y1: number; x2: number; y2: number } | { r: number };
};
// (Drawn for the left half, the right half its mirror image.)
// (Each kept to its own half, where the two would cross.)
export type Drawing = { shapes: Shape[]; mirror?: boolean; half?: boolean };

// The floor and its apron, as far as a floor picture ever goes.
const X0 = -12;
const X1 = COURT_W + 12;
const Y0 = -8;
const Y1 = COURT_H + 8;
const CX = COURT_W / 2;
const CY = COURT_H / 2;
const { PI, cos, sin, floor, round, max, min, abs, hypot } = Math;

type P = readonly [number, number];
const n = (v: number) => {
	const r = round(v * 100) / 100;
	return Object.is(r, -0) ? "0" : String(r);
};
const line = (pts: P[]) =>
	`M${pts.map((p) => `${n(p[0])} ${n(p[1])}`).join("L")}`;
const poly = (pts: P[]) => `${line(pts)}Z`;
const disc = (x: number, y: number, r: number) =>
	`M${n(x - r)} ${n(y)}a${n(r)} ${n(r)} 0 1 0 ${n(2 * r)} 0a${n(r)} ${n(r)} 0 1 0 ${n(-2 * r)} 0Z`;
const rect = (x: number, y: number, w: number, h: number) =>
	`M${n(x)} ${n(y)}h${n(w)}v${n(h)}h${n(-w)}Z`;
const at = (x: number, y: number, r: number, a: number): P => [
	x + r * cos(a),
	y + r * sin(a),
];
// A line run through its points without a corner.
const smooth = (pts: P[], closed = false) => {
	const m = pts.length;
	const get = (i: number) =>
		closed ? pts[(i + m) % m]! : pts[max(0, min(m - 1, i))]!;
	let d = `M${n(pts[0]![0])} ${n(pts[0]![1])}`;
	for (let i = 0; i < (closed ? m : m - 1); i++) {
		const [a, b, c, e] = [get(i - 1), get(i), get(i + 1), get(i + 2)];
		d += `C${n(b[0] + (c[0] - a[0]) / 6)} ${n(b[1] + (c[1] - a[1]) / 6)} ${n(c[0] - (e[0] - b[0]) / 6)} ${n(c[1] - (e[1] - b[1]) / 6)} ${n(c[0])} ${n(c[1])}`;
	}
	return closed ? `${d}Z` : d;
};
// The same numbers every time.
const dice = (seed: number) => {
	let s = seed * 7919 + 17;
	return () => {
		s = (s * 1103515245 + 12345) % 2147483648;
		return s / 2147483648;
	};
};
const range = (count: number) => Array.from({ length: count }, (_, i) => i);

const wedges = (
	x: number,
	y: number,
	count: number,
	from: number,
	to: number,
) => {
	const step = (2 * PI) / count;
	return range(count)
		.map((i) => {
			const a = (i - 0.25) * step;
			return poly([
				at(x, y, from, a),
				at(x, y, to, a),
				at(x, y, to, a + step / 2),
				at(x, y, from, a + step / 2),
			]);
		})
		.join("");
};

// A border just inside the court's own lines, in the three feet between the
// sideline and the corner three: a tile, `u` feet long and up to a foot
// either side of its middle, repeated along each side.
const border = (
	size: number,
	tile: (u: number) => P[][],
	unit = 3,
	// (Along both sidelines, on the apron just outside them.)
	inset = -1.25,
): P[][] => {
	const out: P[][] = [];
	const sides: [P, P][] = [
		[
			[inset, inset],
			[COURT_W - inset, inset],
		],
		[
			[COURT_W - inset, COURT_H - inset],
			[inset, COURT_H - inset],
		],
	];
	for (const [a, b] of sides) {
		const long = hypot(b[0] - a[0], b[1] - a[1]) - 2;
		const dx = (b[0] - a[0]) / (long + 2);
		const dy = (b[1] - a[1]) / (long + 2);
		const many = max(1, round(long / (unit * size)));
		const u = long / many;
		for (let i = 0; i < many; i++) {
			for (const pts of tile(u)) {
				out.push(
					pts.map(([p, q]) => {
						const s = 1 + i * u + p;
						return [a[0] + dx * s - dy * q, a[1] + dy * s + dx * q] as const;
					}),
				);
			}
		}
	}
	return out;
};

// Rows of a tile over the whole floor, every other one set over by half.
const field = (
	w: number,
	h: number,
	stagger: boolean,
	draw: (x: number, y: number, i: number, j: number) => string,
) => {
	let d = "";
	const nx = Math.ceil((X1 - X0) / w / 2) + 1;
	const ny = Math.ceil((Y1 - Y0) / h / 2) + 1;
	for (let j = -ny; j <= ny; j++) {
		for (let i = -nx; i <= nx; i++) {
			d += draw(
				CX + (i + (stagger && j % 2 !== 0 ? 0.5 : 0)) * w,
				CY + j * h,
				i,
				j,
			);
		}
	}
	return d;
};

const star = (x: number, y: number, r: number, points = 5, inner = 0.4) =>
	poly(
		range(points * 2).map((i) =>
			at(x, y, i % 2 === 0 ? r : r * inner, -PI / 2 + (i * PI) / points),
		),
	);

// A leaf (or petal, or feather): from its root, so long, so wide, at `a`.
const leaf = (
	x: number,
	y: number,
	a: number,
	long: number,
	wide: number,
	tip = 0.62,
) => {
	const u = [cos(a), sin(a)] as const;
	const p = (s: number, t: number) =>
		`${n(x + u[0] * s - u[1] * t)} ${n(y + u[1] * s + u[0] * t)}`;
	return `M${p(0, 0)}C${p(long * 0.2, wide)} ${p(long * tip, wide)} ${p(long, 0)}C${p(long * tip, -wide)} ${p(long * 0.2, -wide)} ${p(0, 0)}Z`;
};

// A ridge line across the floor: its height over the near sideline.
const ridge = (seed: number, high: number, rough: number): P[] => {
	const r = dice(seed);
	let hs = [
		0.35 + 0.3 * r(),
		0.75 + 0.25 * r(),
		0.4 + 0.3 * r(),
		0.85 + 0.15 * r(),
		0.35 + 0.3 * r(),
	];
	let k = 0.32 * rough;
	for (let round = 0; round < 4; round++) {
		const next: number[] = [];
		for (const [i, h] of hs.entries()) {
			next.push(h);
			if (i < hs.length - 1) {
				next.push((h + hs[i + 1]!) / 2 + (r() - 0.5) * k);
			}
		}
		hs = next;
		k *= 0.55;
	}
	return hs.map((h, i) => [
		X0 + ((X1 - X0) * i) / (hs.length - 1),
		COURT_H - high * h,
	]);
};
const under = (pts: P[]) => poly([...pts, [X1, Y1], [X0, Y1]]);

// A tapering arm along a path: as wide as `wide` says, s from 0 to 1.
const arm = (
	path: (s: number) => P,
	wide: (s: number) => number,
	steps = 36,
) => {
	const left: P[] = [];
	const right: P[] = [];
	for (let i = 0; i <= steps; i++) {
		const s = i / steps;
		const p = path(s);
		const q = path(min(1, s + 0.004));
		const o = path(max(0, s - 0.004));
		const l = hypot(q[0] - o[0], q[1] - o[1]) || 1;
		const w = wide(s) / 2;
		const nx = (-(q[1] - o[1]) / l) * w;
		const ny = ((q[0] - o[0]) / l) * w;
		left.push([p[0] + nx, p[1] + ny]);
		right.unshift([p[0] - nx, p[1] - ny]);
	}
	return smooth([...left, ...right], true);
};

const facetTone = [0.25, 0.5, 0.75, 1];

type Draw = (size: number) => Drawing;
export const MOTIFS: Record<Exclude<CourtMotif, "logo" | "skyline">, Draw> = {
	solid: () => ({ shapes: [{ d: rect(X0, Y0, X1 - X0, Y1 - Y0) }] }),
	fadeEnds: (s) => ({
		shapes: [
			{
				d: rect(X0, Y0, CX - X0, Y1 - Y0),
				fade: { x1: 0, y1: 0, x2: min(CX, 38 * s), y2: 0 },
			},
		],
		mirror: true,
	}),
	fadeCenter: (s) => ({
		shapes: [
			{
				d: rect(X0, Y0, CX - X0, Y1 - Y0),
				fade: { x1: CX, y1: 0, x2: max(-12, CX - 34 * s), y2: 0 },
			},
		],
		mirror: true,
	}),
	fadeNear: (s) => ({
		shapes: [
			{
				d: rect(X0, Y0, X1 - X0, Y1 - Y0),
				fade: { x1: 0, y1: COURT_H, x2: 0, y2: COURT_H - 40 * s },
			},
		],
	}),
	glow: (s) => ({ shapes: [{ d: disc(CX, CY, 34 * s), fade: { r: 34 * s } }] }),

	rays: (s) => ({ shapes: [{ d: wedges(CX, CY, round(32 / s), 0, 90) }] }),
	rimRays: (s) => ({
		shapes: [{ d: wedges(RIM_INSET, CY, round(44 / s), 0, 70) }],
		mirror: true,
		half: true,
	}),
	ripples: (s) => ({
		shapes: range(18).map((i) => ({
			d: disc(CX, CY, 8.5 + i * 3.4 * s),
			w: max(0.3, 1.5 - i * 0.05),
			o: max(0.25, 1 - i * 0.055),
		})),
	}),
	rimRipples: (s) => ({
		shapes: range(10).map((i) => ({
			d: disc(RIM_INSET, CY, 5.6 + i * 2.1 * s),
			w: 0.8,
		})),
		mirror: true,
	}),
	sunset: (s) => {
		const r = 18.5 * s;
		let d = "";
		let y = -r;
		const chord = (v: number) => Math.sqrt(max(0, r * r - v * v));
		const slice = (a: number, b: number) => {
			const k = 30;
			const right = range(k + 1).map((i): P => {
				const v = a + ((b - a) * (1 - cos((PI * i) / k))) / 2;
				return [CX + chord(v), CY + v];
			});
			const left = right.map(([x, v]): P => [2 * CX - x, v]).reverse();
			return poly([...right, ...left]);
		};
		// (Whole down past the middle, then in slats, each thinner than the last.)
		d += slice(y, r * 0.02);
		y = r * 0.02;
		for (const [gap, bar] of [
			[0.05, 0.15],
			[0.07, 0.13],
			[0.09, 0.11],
			[0.11, 0.09],
			[0.12, 0.06],
		] as const) {
			d += slice(y + gap * r, min(r, y + (gap + bar) * r));
			y += (gap + bar) * r;
		}
		return { shapes: [{ d }] };
	},
	arches: (s) => ({
		shapes: range(7).map((i) => {
			const high = (45 - i * 5.4) * s;
			const half = (40 - i * 5) * s;
			return {
				d: smooth(
					range(41).map((k): P => {
						const u = k / 20 - 1;
						return [
							CX + half * u,
							COURT_H + 2 - high * (1 - Math.cosh(2 * u) / Math.cosh(2)) * 1.36,
						];
					}),
				),
				w: i === 0 ? 2.6 : 1.3,
				o: 1 - i * 0.1,
			};
		}),
	}),

	chevrons: (s) => {
		const pitch = 7 * s;
		const w = pitch / 2;
		const deep = 13;
		return {
			shapes: [
				{
					d: range(Math.ceil(80 / pitch) + 3)
						.map((i) => {
							const x = CX - deep - w / 2 - (i - 3) * pitch;
							return poly([
								[x, Y0],
								[x + w, Y0],
								[x + w + deep * 1.32, CY],
								[x + w, Y1],
								[x, Y1],
								[x + deep * 1.32, CY],
							]);
						})
						.join(""),
				},
			],
			mirror: true,
			half: true,
		};
	},
	slants: (s) => {
		const pitch = 6 * s;
		return {
			shapes: [
				{
					d: range(Math.ceil(150 / pitch))
						.map((i) => {
							const x = -60 + i * pitch;
							return poly([
								[x, Y1],
								[x + pitch / 2, Y1],
								[x + pitch / 2 + 40, Y0],
								[x + 40, Y0],
							]);
						})
						.join(""),
				},
			],
			mirror: true,
			half: true,
		};
	},
	pinstripes: (s) => ({
		shapes: [
			{
				d: range(Math.ceil(66 / (2 * s)))
					.map((i) => `M${X0} ${n(CY - 32 * s + s + i * 2 * s)}H${X1}`)
					.join(""),
				w: 0.24,
			},
		],
	}),
	bars: (s) => {
		let x = CX - 9;
		let d = "";
		for (let i = 0; i < 9; i++) {
			const w = (2 + i * 0.45) * s;
			d += rect(x - w, Y0, w, Y1 - Y0);
			x -= w + (4.2 - i * 0.28) * s;
		}
		return { shapes: [{ d }], mirror: true };
	},
	streaks: (s) => {
		const r = dice(5);
		const shapes: Shape[] = [0.45, 0.7, 1].map((o) => ({ d: "", o }));
		for (let y = Y0; y < Y1; y += 1.15 * s) {
			const from = X0 - 2 + r() * 8;
			const long = 16 + r() * 30;
			const h = (0.25 + r() * 0.7) * s;
			shapes[floor(r() * 3)]!.d += poly([
				[from, y],
				[from + long * 0.6, y],
				[from + long, y + h / 2],
				[from + long * 0.6, y + h],
				[from, y + h],
			]);
		}
		return { shapes, mirror: true };
	},
	checkers: (s) => {
		const q = 2.5 * s;
		const cols = Math.ceil(44 / q);
		return {
			shapes: range(cols).map((i) => {
				let d = "";
				for (let j = Math.floor((Y0 - CY) / q); j * q < Y1 - CY; j++) {
					if ((i + j) % 2 === 0) {
						d += rect(i * q, CY + j * q, q, q);
					}
				}
				return { d, o: max(0.03, 1 - i / cols) };
			}),
			mirror: true,
		};
	},
	argyle: (s) => {
		const w = 8 * s;
		const h = 12.5 * s;
		return {
			shapes: [
				{
					d: field(w, h / 2, true, (x, y, _, j) =>
						j % 2 === 0
							? poly([
									[x, y - h / 2],
									[x + w / 2, y],
									[x, y + h / 2],
									[x - w / 2, y],
								])
							: "",
					),
					o: 0.8,
				},
				{
					d: field(
						w,
						h,
						false,
						(x, y) =>
							`M${n(x)} ${n(y)}l${n(w)} ${n(h)}M${n(x + w)} ${n(y)}l${n(-w)} ${n(h)}`,
					),
					w: 0.2,
				},
			],
		};
	},
	tartan: (s) => {
		const set = 13 * s;
		const strips = [
			[0, 4.4, 0.5],
			[6.2, 0.8, 0.8],
			[7.9, 0.8, 0.8],
			[10.4, 0.35, 1],
		] as const;
		const shapes: Shape[] = [];
		for (const [from, wide, o] of strips) {
			let across = "";
			let along = "";
			for (let i = -6; i <= 6; i++) {
				along += rect(X0, CY + (i * set + (from - 2.2) * s), X1 - X0, wide * s);
				across += rect(
					CX + (i * set + (from - 2.2) * s),
					Y0,
					wide * s,
					Y1 - Y0,
				);
			}
			shapes.push({ d: along, o }, { d: across, o });
		}
		return { shapes };
	},
	lattice: (s) => {
		const w = 6 * s;
		const h = 7.5 * s;
		return {
			shapes: [
				{
					d: field(
						w,
						h,
						false,
						(x, y) =>
							`M${n(x)} ${n(y)}l${n(w)} ${n(h)}M${n(x + w)} ${n(y)}l${n(-w)} ${n(h)}`,
					),
					w: 0.22,
				},
				// (A lily in every diamond.)
				{
					d: field(w, h / 2, true, (x, y) => {
						const k = 1.25 * s;
						return (
							leaf(x, y + k * 0.5, -PI / 2, k * 1.7, k * 0.5) +
							leaf(
								x - k * 0.1,
								y + k * 0.45,
								-PI / 2 - 0.85,
								k * 1.15,
								k * 0.34,
							) +
							leaf(
								x + k * 0.1,
								y + k * 0.45,
								-PI / 2 + 0.85,
								k * 1.15,
								k * 0.34,
							) +
							rect(x - k * 0.6, y + k * 0.42, k * 1.2, k * 0.2) +
							leaf(x, y + k * 0.6, PI / 2, k * 0.7, k * 0.24)
						);
					}),
				},
			],
		};
	},
	hex: (s) => ({
		shapes: [
			{
				d: field(2.6 * s * Math.sqrt(3), 3.9 * s, true, (x, y) =>
					poly(range(6).map((i) => at(x, y, 2.35 * s, PI / 6 + (i * PI) / 3))),
				),
				w: 0.28,
			},
		],
	}),
	hexFade: (s) => {
		const r = dice(3);
		const tones = ["", "", "", ""];
		field(2.6 * s * Math.sqrt(3), 3.9 * s, true, (x, y) => {
			const out = min(1, abs(x - CX) / 44);
			const v = out * 1.25 - 0.28 + (r() - 0.5) * 0.55;
			if (v > 0.08) {
				tones[min(3, floor(v * 4))] += poly(
					range(6).map((i) => at(x, y, 2.4 * s, PI / 6 + (i * PI) / 3)),
				);
			}
			return "";
		});
		return { shapes: tones.map((d, i) => ({ d, o: facetTone[i]! })) };
	},
	facets: (s) => {
		const r = dice(9);
		const q = 7.5 * s;
		const nx = Math.ceil((X1 - X0) / q) + 2;
		const ny = Math.ceil((Y1 - Y0) / q) + 2;
		const pts = range(ny).map((j) =>
			range(nx).map((i): P => [
				X0 - q + (i + (r() - 0.5) * 0.8) * q,
				Y0 - q + (j + (r() - 0.5) * 0.8) * q,
			]),
		);
		const tones = ["", "", "", ""];
		for (let j = 0; j < ny - 1; j++) {
			for (let i = 0; i < nx - 1; i++) {
				const [a, b, c, e] = [
					pts[j]![i]!,
					pts[j]![i + 1]!,
					pts[j + 1]![i + 1]!,
					pts[j + 1]![i]!,
				];
				for (const t of r() < 0.5
					? [
							[a, b, c],
							[a, c, e],
						]
					: [
							[a, b, e],
							[b, c, e],
						]) {
					const v = floor(r() * 5);
					if (v < 4) {
						tones[v] += poly(t);
					}
				}
			}
		}
		return { shapes: tones.map((d, i) => ({ d, o: facetTone[i]! })) };
	},
	bricks: (s) => {
		const w = 5 * s;
		const h = 2 * s;
		return {
			shapes: [
				{
					d: field(w, h, true, (x, y) =>
						rect(x - w / 2 + 0.12, y - h / 2 + 0.12, w - 0.24, h - 0.24),
					),
				},
			],
		};
	},
	seigaiha: (s) => {
		const r = 4 * s;
		return {
			shapes: [0.95, 0.68, 0.41].map((k) => ({
				d: scaleArcs(r, k),
				w: 0.42 * s,
			})),
		};
	},
	scales: (s) => {
		const w = 4.6 * s;
		const h = 3.1 * s;
		return {
			shapes: [
				{
					d: field(
						w,
						h,
						true,
						(x, y) =>
							`M${n(x - w / 2)} ${n(y - h)}C${n(x - w / 2)} ${n(y + h * 0.1)} ${n(x - w * 0.18)} ${n(y + h * 0.55)} ${n(x)} ${n(y + h)}C${n(x + w * 0.18)} ${n(y + h * 0.55)} ${n(x + w / 2)} ${n(y + h * 0.1)} ${n(x + w / 2)} ${n(y - h)}`,
					),
					w: 0.3,
				},
				{
					d: field(w, h, true, (x, y) =>
						leaf(x, y - h * 0.35, PI / 2, h * 0.95, w * 0.17, 0.5),
					),
					o: 0.6,
				},
			],
		};
	},
	deco: (s) => {
		const r = 5 * s;
		return {
			shapes: [
				{ d: scaleArcs(r, 0.97), w: 0.4 * s },
				{
					d: field(2 * r, r / 2, true, (x, y) =>
						range(7)
							.map((i) => {
								const a = -PI / 2 + ((i - 3) * PI) / 9.4;
								// (As far down as the fans in front leave it to be seen.)
								const from = 0.42 + 0.1 * abs(i - 3);
								return poly([
									at(x, y, r * from, a - 0.025),
									at(x, y, r * 0.86, a - 0.075),
									at(x, y, r * 0.86, a + 0.075),
									at(x, y, r * from, a + 0.025),
								]);
							})
							.join(""),
					),
				},
			],
		};
	},
	girih: (s) => {
		const q = 7 * s;
		const star8 = (x: number, y: number) => {
			const r = q * 0.5;
			return poly(
				range(16).map((i) =>
					at(x, y, i % 2 === 0 ? r : r * 0.765, (i * PI) / 8),
				),
			);
		};
		return {
			shapes: [
				{ d: field(q, q, false, star8), w: 0.3 },
				{
					d: field(q, q, false, (x, y) =>
						poly(
							range(16).map((i) =>
								at(x, y, i % 2 === 0 ? q * 0.27 : q * 0.18, (i * PI) / 8),
							),
						),
					),
					o: 0.75,
				},
				{
					d: field(q, q, false, (x, y) =>
						poly([
							[x + q / 2, y + q * 0.5 - q * 0.17],
							[x + q / 2 + q * 0.17, y + q / 2],
							[x + q / 2, y + q * 0.67],
							[x + q / 2 - q * 0.17, y + q / 2],
						]),
					),
					w: 0.3,
				},
			],
		};
	},
	azulejo: (s) => {
		const q = 6 * s;
		return {
			shapes: [
				{
					d: field(
						q,
						q,
						false,
						(x, y) =>
							range(4)
								.map((i) =>
									leaf(x, y, PI / 4 + (i * PI) / 2, q * 0.6, q * 0.15),
								)
								.join("") +
							range(4)
								.map((i) => leaf(x, y, (i * PI) / 2, q * 0.36, q * 0.07))
								.join(""),
					),
				},
				{
					d: field(q, q, false, (x, y) => disc(x + q / 2, y + q / 2, q * 0.24)),
					w: 0.3,
				},
				{
					d: field(
						q,
						q,
						false,
						(x, y) =>
							disc(x + q / 2, y, q * 0.07) + disc(x, y + q / 2, q * 0.07),
					),
				},
			],
		};
	},
	textile: (s) => {
		// Columns of stepped diamonds by each baseline, and thin stripes.
		const u = 1.04 * s;
		const stepped = (x: number, y: number, k: number) => {
			let d = "";
			for (let j = -k; j <= k; j++) {
				const half = (k - abs(j) + 0.5) * u;
				d += rect(x - half, y + (j - 0.5) * u, half * 2, u);
			}
			return d;
		};
		let a = "";
		let b = "";
		for (let col = 0; col < 3; col++) {
			const x = 3.2 + col * 13 * s;
			for (let j = -4; j <= 4; j++) {
				const y = CY + (j + (col % 2) / 2) * u * 9;
				a += stepped(x, y, 4);
				b += stepped(x, y, 1);
			}
		}
		const stripes = range(3)
			.map(
				(col) =>
					rect(3.2 + (col * 13 + 6.1) * s, Y0, 0.35, Y1 - Y0) +
					rect(3.2 + (col * 13 + 6.9) * s, Y0, 0.35, Y1 - Y0),
			)
			.join("");
		return { shapes: [{ d: a, o: 0.6 }, { d: b + stripes }], mirror: true };
	},
	steps: (s) => {
		// One great stepped diamond over center court, ring inside ring.
		const u = 2.1 * s;
		const outline = (k: number) => {
			const pts: P[] = [];
			const quarter = range(k + 1).flatMap((i): P[] => [
				[(k - i + 0.5) * u * 1.55, (i - 0.5) * u],
				[(k - i + 0.5) * u * 1.55, (i + 0.5) * u],
			]);
			const q1 = quarter.filter((p) => p[1] > 0);
			pts.push(
				...q1,
				...q1.map(([x, y]): P => [-x, y]).reverse(),
				...q1.map(([x, y]): P => [-x, -y]),
				...q1.map(([x, y]): P => [x, -y]).reverse(),
			);
			return poly(pts.map(([x, y]) => [CX + x, CY + y]));
		};
		return {
			shapes: [12, 9, 6].map((k, i) => ({
				d: outline(k) + outline(k - 1),
				o: 1 - i * 0.12,
			})),
		};
	},
	meander: (s) => ({
		shapes: [
			{
				d: border(
					s,
					(u) => [
						[
							[0, 0.75],
							[0, -0.75],
							[u * 0.8, -0.75],
							[u * 0.8, 0.35],
							[u * 0.36, 0.35],
							[u * 0.36, -0.2],
							[u * 0.55, -0.2],
						],
						[
							[u * 0.0, 0.75],
							[u, 0.75],
						],
					],
					2.3,
				)
					.map(line)
					.join(""),
				w: 0.27,
			},
		],
	}),
	diamonds: (s) => ({
		shapes: [
			{
				d: border(
					s,
					(u) => [
						[
							[u / 2, -0.85],
							[u * 0.92, 0],
							[u / 2, 0.85],
							[u * 0.08, 0],
						],
					],
					3,
				)
					.map(poly)
					.join(""),
			},
			{
				d: border(
					s,
					(u) => [
						[
							[0, -0.45],
							[u * 0.12, 0],
							[0, 0.45],
							[-u * 0.12, 0],
						],
					],
					3,
				)
					.map(poly)
					.join(""),
				o: 0.6,
			},
		],
	}),
	rope: (s) => ({
		shapes: [
			{
				// (Each strand laid slantwise over the next.)
				d: border(
					s,
					(u) => [
						range(16).map((k): P => {
							const a = (k / 16) * 2 * PI;
							const [p, q] = [cos(a) * 1.06, sin(a) * 0.36];
							return [u / 2 + p * 0.72 + q * 0.7, -p * 0.7 + q * 0.72];
						}),
					],
					1,
				)
					.map(poly)
					.join(""),
			},
		],
	}),

	mountains: (s) => ({
		shapes: [
			{ d: under(ridge(4, 37 * s, 1.1)), o: 0.35 },
			{ d: under(ridge(11, 26 * s, 1)), o: 0.5 },
			{ d: under(ridge(23, 15 * s, 0.8)), o: 1 },
		],
	}),
	waves: (s) => ({
		shapes: range(5).map((i) => {
			const y = COURT_H - (27 - i * 5.6) * s;
			const long = 23 - i * 2.4;
			const pts = range(60).map((k): P => {
				const x = X0 + (k * (X1 - X0)) / 59;
				return [
					x,
					y +
						sin(((x - CX) / long + i * 0.37) * 2 * PI) * (2.5 - i * 0.22) * s +
						sin((x / long) * 1.7 * PI + i) * 0.7,
				];
			});
			return {
				d: `${smooth(pts)}L${X1} ${Y1}L${X0} ${Y1}Z`,
				o: 0.3 + i * 0.12,
			};
		}),
	}),
	topo: (s) => {
		const f = (x: number, y: number) => {
			const [u, v] = [x / s, y / s];
			return (
				sin(u * 0.105 + 1.3 * sin(v * 0.07)) +
				sin(v * 0.13 + 0.9 * cos(u * 0.055)) +
				0.5 * sin((u + v) * 0.16) +
				0.35 * sin((u - 1.7 * v) * 0.21)
			);
		};
		const q = 1.25;
		const nx = Math.ceil((X1 - X0) / q);
		const ny = Math.ceil((Y1 - Y0) / q);
		const v = range(ny + 1).map((j) =>
			range(nx + 1).map((i) => f(X0 + i * q, Y0 + j * q)),
		);
		const shapes: Shape[] = [];
		for (const [k, level] of range(9)
			.map((i) => -2.1 + i * 0.52)
			.entries()) {
			const next = new Map<string, P[]>();
			const key = (p: P) => `${n(p[0])},${n(p[1])}`;
			for (let j = 0; j < ny; j++) {
				for (let i = 0; i < nx; i++) {
					const corner: [number, number, number][] = [
						[0, 0, v[j]![i]!],
						[1, 0, v[j]![i + 1]!],
						[1, 1, v[j + 1]![i + 1]!],
						[0, 1, v[j + 1]![i]!],
					];
					const cuts: P[] = [];
					for (let e = 0; e < 4; e++) {
						const [a, b] = [corner[e]!, corner[(e + 1) % 4]!];
						if (a[2] < level !== b[2] < level) {
							const t = (level - a[2]) / (b[2] - a[2]);
							cuts.push([
								X0 + (i + a[0] + (b[0] - a[0]) * t) * q,
								Y0 + (j + a[1] + (b[1] - a[1]) * t) * q,
							]);
						}
					}
					for (let e = 0; e + 1 < cuts.length; e += 2) {
						for (const [a, b] of [
							[cuts[e]!, cuts[e + 1]!],
							[cuts[e + 1]!, cuts[e]!],
						] as const) {
							const had = next.get(key(a));
							if (had) {
								had.push(b);
							} else {
								next.set(key(a), [b]);
							}
						}
					}
				}
			}
			// (Its pieces joined up into lines.)
			let d = "";
			const starts = [...next.entries()]
				.sort((a, b) => a[1].length - b[1].length)
				.map(([p]) => p);
			for (const start of starts) {
				let from = start;
				const pts: P[] = [];
				for (;;) {
					const to = next.get(from)?.pop();
					if (!to) {
						break;
					}
					if (pts.length === 0) {
						pts.push(from.split(",").map(Number) as unknown as P);
					}
					const back = next.get(key(to))!;
					back.splice(
						back.findIndex((p) => key(p) === from),
						1,
					);
					pts.push(to);
					from = key(to);
				}
				if (pts.length > 2) {
					d += line(pts);
				}
			}
			shapes.push({ d, w: k % 4 === 0 ? 0.42 : 0.22 });
		}
		return { shapes };
	},
	treeRings: (s) => {
		const shapes: Shape[] = [];
		const r = dice(8);
		let out = 7.5;
		for (let i = 0; i < 26 && out < 72; i++) {
			out += (1.1 + r() * 1.7) * s;
			shapes.push({
				d: smooth(
					range(40).map((k) => {
						const a = (k * 2 * PI) / 40;
						const wob =
							1 +
							0.045 * sin(3 * a + 1 + out * 0.03) +
							0.03 * sin(5 * a + out * 0.05) +
							0.018 * sin(9 * a + 2);
						return [
							CX + 1.28 * out * wob * cos(a),
							CY + 0.86 * out * wob * sin(a),
						] as const;
					}),
					true,
				),
				w: 0.22 + r() * 0.65,
				o: 0.55 + r() * 0.45,
			});
		}
		return { shapes };
	},

	flames: (s) => {
		const r = dice(6);
		const layer = (long: number, count: number, wide: number) => {
			const step = (Y1 - Y0) / count;
			let d = `M${X0} ${Y0}`;
			for (let i = 0; i < count; i++) {
				const y = Y0 + i * step;
				const l =
					long *
					(0.55 + 0.45 * r()) *
					(1 - 0.35 * abs((y + step / 2 - CY) / 33));
				const lick = (r() - 0.5) * step * 0.9;
				d += `L${n(2)} ${n(y)}C${n(l * 0.45)} ${n(y - step * 0.05)} ${n(l * 0.5)} ${n(y + step * wide + lick)} ${n(l)} ${n(y + step * 0.32 + lick)}C${n(l * 0.72)} ${n(y + step * 0.8 + lick * 0.4)} ${n(l * 0.4)} ${n(y + step * 0.62)} ${n(2.5)} ${n(y + step)}`;
			}
			return `${d}L${X0} ${Y1}Z`;
		};
		return {
			shapes: [
				{ d: layer(38 * s, 9, 0.75), o: 0.45 },
				{ d: layer(27 * s, 11, 0.7), o: 0.6 },
				{ d: layer(15 * s, 13, 0.65), o: 1 },
			],
			mirror: true,
		};
	},
	bolts: (s) => {
		const bolt = (x: number, y: number, k: number, turn: number) =>
			poly(
				(
					[
						[0.5, -11],
						[-3.4, 1.4],
						[-0.5, 1.1],
						[-2.6, 11],
						[3.6, -2.4],
						[0.6, -2.1],
						[3.4, -11],
					] as P[]
				).map(([a, b]) => [
					x + k * s * (a * cos(turn) - b * sin(turn)),
					y + k * s * (a * sin(turn) + b * cos(turn)),
				]),
			);
		return {
			shapes: [
				{ d: bolt(35.5, 25, 1.75, 0.32) },
				{ d: bolt(30, 9, 0.7, 0.32) + bolt(30.5, 42, 0.7, 0.32), o: 0.6 },
			],
			mirror: true,
		};
	},
	cyclone: (s) => ({
		shapes: range(6).map((i) => ({
			d: arm(
				(t) => {
					const r = 6 + 62 * t ** 1.25;
					return at(CX, CY, r, (i * PI) / 3 + 2.7 * Math.log(1 + 2.6 * t));
				},
				(t) => (0.5 + 12 * t) * s,
			),
			o: i % 2 === 0 ? 1 : 0.55,
		})),
	}),
	snow: (s) => {
		const r = dice(12);
		const flake = (x: number, y: number, k: number, turn: number) =>
			range(6)
				.map((i) => {
					const a = turn + (i * PI) / 3;
					const end = at(x, y, k, a);
					let d = line([[x, y], end]);
					for (const [t, l] of [
						[0.42, 0.3],
						[0.68, 0.24],
					] as const) {
						const p = at(x, y, k * t, a);
						d += line([
							at(p[0], p[1], k * l, a - PI / 3.4),
							p,
							at(p[0], p[1], k * l, a + PI / 3.4),
						]);
					}
					return d;
				})
				.join("");
		const placed: [number, number, number][] = [[CX, CY, 21]];
		const shapes: Shape[] = [{ d: flake(CX, CY, 21, 0), w: 0.9 }];
		for (let tries = 0; tries < 900 && placed.length < 46; tries++) {
			const k = [5.4, 3.6, 2.4][min(2, floor(placed.length / 9))]! * s;
			const [x, y] = [X0 + r() * (X1 - X0), Y0 + r() * (Y1 - Y0)];
			if (
				placed.every(
					([a, b, c]) => hypot(a - x, b - y) > (c === 21 ? 19 : c) + k + 0.8,
				)
			) {
				placed.push([x, y, k]);
				shapes.push({
					d: flake(x, y, k, r()),
					w: max(0.2, k * 0.075),
					o: 0.55 + 0.45 * r(),
				});
			}
		}
		return { shapes };
	},
	stars: (s) => ({
		shapes: [
			{ d: field(6.5 * s, 5.2 * s, true, (x, y) => star(x, y, 1.25 * s)) },
		],
	}),
	sparkles: (s) => {
		const r = dice(21);
		const shapes: Shape[] = [0.45, 0.75, 1].map((o) => ({ d: "", o }));
		for (let i = 0; i < 190 / s; i++) {
			const [x, y] = [X0 + r() * (X1 - X0), Y0 + r() * (Y1 - Y0)];
			const big = r();
			shapes[floor(r() * 3)]!.d +=
				big > 0.88
					? star(x, y, (1 + r()) * s, 4, 0.16)
					: disc(x, y, (0.12 + big * 0.2) * s);
		}
		return { shapes };
	},
	orbits: (s) => {
		const ring = (a: number, b: number, turn: number) => {
			const p = (t: number): P => [
				CX + a * cos(t) * cos(turn) - b * sin(t) * sin(turn),
				CY + a * cos(t) * sin(turn) + b * sin(t) * cos(turn),
			];
			return p;
		};
		const shapes: Shape[] = [];
		for (const [i, [a, b, t, ball]] of (
			[
				[18, 10.5, 0.7, 1.1],
				[27, 13.5, 3.6, 1.7],
				[36, 17, 5.5, 1.2],
				[46, 21, 2.45, 2.4],
				[58, 26, 0.35, 1.4],
			] as const
		).entries()) {
			const p = ring(a * s, b * s, -0.22);
			const [x, y] = p(t);
			shapes.push(
				{
					d: smooth(
						range(48).map((k) => p((k * PI) / 24)),
						true,
					),
					w: 0.28,
					o: 0.8,
				},
				{ d: disc(x, y, ball) },
			);
			if (i === 3) {
				shapes.push({
					d: smooth(
						range(24).map((k): P => {
							const u = (k * PI) / 12;
							return [
								x + 4.4 * cos(u) * 0.94 - 1.1 * sin(u) * -0.34,
								y + 4.4 * cos(u) * -0.34 + 1.1 * sin(u) * 0.94,
							];
						}),
						true,
					),
					w: 0.3,
				});
			}
		}
		return { shapes };
	},
	web: (s) => {
		const spokes = 22;
		const angle = (i: number) =>
			((i + 0.5) * 2 * PI) / spokes + 0.07 * sin(i * 2.3);
		let threads = "";
		for (let k = 0; k < 13; k++) {
			const r = (7.5 + k * 3.1 + k * k * 0.2) * s;
			for (let i = 0; i < spokes; i++) {
				const [a, b] = [at(CX, CY, r, angle(i)), at(CX, CY, r, angle(i + 1))];
				const m = at(CX, CY, r * 0.885, (angle(i) + angle(i + 1)) / 2);
				threads += `M${n(a[0])} ${n(a[1])}Q${n(m[0])} ${n(m[1])} ${n(b[0])} ${n(b[1])}`;
			}
		}
		return {
			shapes: [
				{
					d: range(spokes)
						.map((i) => line([[CX, CY], at(CX, CY, 80, angle(i))]))
						.join(""),
					w: 0.26,
				},
				{ d: threads, w: 0.24 },
			],
		};
	},

	wings: (s) => {
		const feathers = (
			many: number,
			long: number,
			wide: number,
			from: number,
			to: number,
		) =>
			range(many)
				.map((i) => {
					const t = i / (many - 1);
					const a = from + (to - from) * t;
					const l = long * (1 - 0.42 * t);
					return leaf(
						CX - 5 * s,
						CY + 6 * s - t * -5,
						a,
						l * s,
						wide * s,
						0.93,
					);
				})
				.join("");
		return {
			shapes: [
				{ d: feathers(9, 41, 2.5, PI + 0.52, PI - 0.5), o: 0.55 },
				{ d: feathers(8, 28, 2.1, PI + 0.6, PI - 0.55), o: 0.7 },
				{ d: feathers(7, 16.5, 1.7, PI + 0.68, PI - 0.6), o: 1 },
			],
			mirror: true,
		};
	},
	claws: (s) => ({
		shapes: [
			{
				d: range(4)
					.map((i) => {
						const long = [30, 37, 36, 28][i]! * s;
						const x = 20 + i * 5.4 * s;
						const y = [8, 5, 6.5, 10.5][i]!;
						return arm(
							(t) => [x + 7 - t * 12 * s + sin(t * PI) * 2.4, y + t * long],
							(t) => 2.5 * s * sin(PI * min(1, t * 0.94 + 0.06)) ** 0.8 + 0.05,
							20,
						);
					})
					.join(""),
			},
		],
		mirror: true,
	}),
	tentacles: (s) => {
		const curl = (
			x: number,
			y: number,
			a0: number,
			long: number,
			bend: number,
			wide: number,
		) => {
			// (Along a line that turns tighter and tighter.)
			const pts: P[] = [[x, y]];
			let a = a0;
			let [px, py] = [x, y];
			const steps = 70;
			for (let i = 0; i < steps; i++) {
				const t = i / steps;
				a += bend * (0.012 + 0.17 * t ** 2.2);
				px += (long / steps) * cos(a);
				py += (long / steps) * sin(a);
				pts.push([px, py]);
			}
			const path = (t: number): P => {
				const u = t * steps;
				const i = min(steps - 1, floor(u));
				return [
					pts[i]![0] + (pts[i + 1]![0] - pts[i]![0]) * (u - i),
					pts[i]![1] + (pts[i + 1]![1] - pts[i]![1]) * (u - i),
				];
			};
			return arm(path, (t) => wide * (1 - t) ** 0.8 + 0.25, 48);
		};
		return {
			shapes: [
				{
					d:
						curl(-4, 56, -0.9, 62 * s, 1, 6) +
						curl(24, 60, -1.75, 48 * s, 1, 5),
					one: true,
				},
				{
					d:
						curl(-6, 0, 0.55, 50 * s, -1, 5) +
						curl(26, -10, 1.75, 40 * s, -1, 4.4) +
						curl(40, 62, -1.35, 34 * s, -1, 4),
					o: 0.6,
					one: true,
				},
			],
			mirror: true,
		};
	},

	mandala: (s) => {
		const ring = (
			many: number,
			from: number,
			long: number,
			wide: number,
			off = 0,
		) =>
			range(many)
				.map((i) => {
					const a = ((i + off) * 2 * PI) / many;
					const p = at(CX, CY, from * s, a);
					return leaf(p[0], p[1], a, long * s, wide * s);
				})
				.join("");
		return {
			shapes: [
				{ d: ring(16, 26, 13, 4.1, 0.5), w: 0.4 },
				{ d: ring(16, 27.5, 8, 2.1, 0.5) },
				{ d: ring(16, 17, 13, 3.2), w: 0.4 },
				{ d: ring(16, 18.5, 8, 1.7) },
				{ d: ring(12, 8, 10, 2.8, 0.5), o: 0.85 },
				{ d: disc(CX, CY, 25.2 * s) + disc(CX, CY, 40.5 * s), w: 0.3 },
				{
					d: range(32)
						.map((i) => {
							const p = at(CX, CY, 43 * s, (i * PI) / 16);
							return disc(p[0], p[1], 0.8 * s);
						})
						.join(""),
				},
			],
		};
	},
	tulips: (s) => ({
		shapes: [
			{
				d: field(6.4 * s, 8.2 * s, true, (x, y) => {
					const k = 1.5 * s;
					const p = (a: number, b: number) =>
						`${n(x + a * k)} ${n(y - k + b * k)}`;
					return `M${p(-1.25, -1.5)}Q${p(-0.75, -1.2)} ${p(-0.6, -0.75)}Q${p(-0.35, -1.5)} ${p(0, -1.75)}Q${p(0.35, -1.5)} ${p(0.6, -0.75)}Q${p(0.75, -1.2)} ${p(1.25, -1.5)}C${p(1.5, 0.3)} ${p(0.85, 1.15)} ${p(0, 1.15)}C${p(-0.85, 1.15)} ${p(-1.5, 0.3)} ${p(-1.25, -1.5)}Z`;
				}),
			},
			{
				d: field(6.4 * s, 8.2 * s, true, (x, y) => {
					const k = 1.5 * s;
					return (
						rect(x - 0.1 * k, y + 0.1 * k, 0.2 * k, 2.6 * k) +
						leaf(x, y + 2.7 * k, -PI / 2 - 0.5, 2.1 * k, 0.28 * k) +
						leaf(x, y + 2.7 * k, -PI / 2 + 0.5, 2.1 * k, 0.28 * k)
					);
				}),
				o: 0.65,
			},
		],
	}),
	rose: (s) => ({
		// Petals folded one over another, turning as they open.
		shapes: range(9).map((k) => {
			const r = (3.4 + k * 2.75) * s;
			const petals = k < 3 ? 3 : 5;
			const turn = k * 0.68;
			return {
				d: smooth(
					range(petals * 8).map((i) => {
						const a = (i * 2 * PI) / (petals * 8);
						const u = ((a * petals) / (2 * PI)) % 1;
						return at(
							CX,
							CY,
							r * (0.86 + 0.2 * Math.abs(sin(u * PI)) ** 0.7),
							a + turn,
						);
					}),
					true,
				),
				w: 0.45 + k * 0.05,
			};
		}),
	}),
	palms: (s) => {
		const palm = (x: number, base: number, high: number, lean: number) => {
			const top: P = [x + lean, base - high];
			let d = arm(
				(t) => [x + lean * t * t, base - high * t],
				(t) => high * (0.052 - 0.026 * t),
				12,
			);
			for (const [a, l] of [
				[-0.15, 1],
				[0.35, 0.95],
				[0.85, 0.72],
				[-0.75, 0.86],
				[-1.3, 0.72],
				[-1.9, 0.76],
				[-2.45, 0.92],
				[-3.0, 1],
				[2.75, 0.95],
				[2.25, 0.7],
			] as const) {
				const long = high * 0.42 * l;
				const droop = high * 0.14;
				d += arm(
					(t) => [
						top[0] + cos(a) * long * t,
						top[1] + sin(a) * long * t + droop * t * t,
					],
					(t) => high * 0.062 * sin(PI * (0.12 + 0.86 * t)),
					10,
				);
			}
			return d;
		};
		return {
			shapes: [
				{ d: palm(31, 53, 40 * s, -3) },
				{ d: palm(20, 54, 31 * s, -4) + palm(8, 54, 36 * s, 3), o: 0.7 },
			],
			mirror: true,
		};
	},
	bamboo: (s) => {
		const r = dice(4);
		let stalks = "";
		let leaves = "";
		for (const [x, w] of [
			[3, 1.5],
			[9.5, 1.1],
			[15, 1.7],
			[22.5, 1.2],
			[28.5, 1.6],
			[35.5, 1.0],
		] as const) {
			let y = Y1;
			while (y > Y0) {
				const h = (6 + r() * 3) * s;
				stalks +=
					rect(x - (w * s) / 2, y - h + 0.3, w * s, h - 0.6) +
					rect(x - (w * s) / 2 - 0.2, y - 0.3, w * s + 0.4, 0.22);
				if (r() < 0.55) {
					const side = r() < 0.5 ? -1 : 1;
					for (const a of [0.15, 0.6, -0.35]) {
						leaves += leaf(
							x + (side * w * s) / 2,
							y,
							side > 0 ? a : PI - a,
							(3.6 + r() * 1.6) * s,
							0.5 * s,
						);
					}
				}
				y -= h;
			}
		}
		return { shapes: [{ d: stalks, o: 0.75 }, { d: leaves }], mirror: true };
	},
	laurel: (s) => {
		let d = "";
		for (let i = 0; i < 15; i++) {
			const a = PI / 2 + 0.16 + (i * 2.62) / 15;
			const p = at(CX, CY, 17 * s, a);
			const k = (5 - i * 0.13) * s;
			d +=
				leaf(p[0], p[1], a + PI / 2 + 0.5, k, k * 0.27) +
				leaf(p[0], p[1], a + PI / 2 - 0.5, k, k * 0.27);
		}
		const stem = range(24).map((i) =>
			at(CX, CY, 17 * s, PI / 2 + 0.03 + (i * 2.72) / 23),
		);
		return { shapes: [{ d }, { d: smooth(stem), w: 0.4 }], mirror: true };
	},

	staff: (s) => {
		const wave = (x: number) =>
			5.2 * sin(((x - 6) / 94) * 2 * PI) + 1.6 * sin((x / 31) * 2 * PI);
		const gap = 2.6 * s;
		const y = (x: number, k: number) =>
			CY + wave(x) + (k - 2) * gap * (1 + 0.22 * sin((x / 70) * 2 * PI));
		const lines = range(5)
			.map((k) =>
				smooth(
					range(40).map((i): P => {
						const x = X0 + (i * (X1 - X0)) / 39;
						return [x, y(x, k)];
					}),
				),
			)
			.join("");
		let notes = "";
		for (const [x, k, kind] of [
			[8, 3, 1],
			[17, 1, 2],
			[31, 2.5, 1],
			[66, 1.5, 2],
			[80, 3, 1],
			[89, 0.8, 1],
			[24.5, 3.6, 0],
			[73.5, 3.5, 0],
		] as const) {
			const [a, b, q] = [x, y(x, k), gap * 0.62];
			const head = (u: number, v: number) =>
				smooth(
					range(10).map((i) => {
						const t = (i * PI) / 5;
						return [
							u + 1.25 * q * cos(t) * 0.93 + 0.85 * q * sin(t) * 0.36,
							v - 1.25 * q * cos(t) * 0.36 + 0.85 * q * sin(t) * 0.93,
						] as const;
					}),
					true,
				);
			const up = gap * 3.1;
			notes += head(a, b) + rect(a + q * 1.0, b - up, 0.34, up);
			if (kind === 1) {
				notes += arm(
					(t) => [
						a + q + 0.2 + 2.6 * sin(t * PI * 0.62) * s,
						b - up + t * gap * 1.75,
					],
					(t) => 0.95 * (1 - t) + 0.15,
					12,
				);
			} else if (kind === 2) {
				const far = gap * 2.5;
				notes +=
					head(a + far, b - gap * 0.4) +
					rect(a + far + q, b - up - gap * 0.4, 0.34, up) +
					poly([
						[a + q, b - up],
						[a + far + q + 0.34, b - up - gap * 0.4],
						[a + far + q + 0.34, b - up + gap * 0.1],
						[a + q, b - up + gap * 0.5],
					]);
			}
		}
		return { shapes: [{ d: lines, w: 0.26 }, { d: notes }] };
	},
	guilloche: (s) => {
		const shapes: Shape[] = [];
		for (const [r, a, lobes, turns, w] of [
			[11.5, 3, 12, 8, 0.16],
			[21, 5, 18, 9, 0.17],
			[34, 7, 24, 9, 0.17],
		] as const) {
			let d = "";
			for (let k = 0; k < turns; k++) {
				d += smooth(
					range(lobes * 6).map((i) => {
						const t = (i * 2 * PI) / (lobes * 6);
						const q = (r + a * sin(lobes * t + (k * 2 * PI) / turns)) * s;
						return [CX + q * 1.18 * cos(t), CY + q * sin(t)] as const;
					}),
					true,
				);
			}
			shapes.push({ d, w });
		}
		return { shapes };
	},
	chip: (s) => {
		const seg = (from: number, to: number, a: number, b: number) => {
			const k = 6;
			return poly([
				...range(k + 1).map((i) => at(CX, CY, from * s, a + ((b - a) * i) / k)),
				...range(k + 1).map((i) => at(CX, CY, to * s, b - ((b - a) * i) / k)),
			]);
		};
		return {
			shapes: [
				{
					d: range(8)
						.map((i) => seg(17.2, 23.4, (i * PI) / 4 - 0.2, (i * PI) / 4 + 0.2))
						.join(""),
				},
				{ d: disc(CX, CY, 23.4 * s) + disc(CX, CY, 17.2 * s), w: 0.5 },
				{
					d: range(32)
						.map((i) => seg(14.3, 15.2, (i * PI) / 16, (i * PI) / 16 + 0.1))
						.join(""),
				},
				{
					d: range(8)
						.map((i) => {
							const p = at(CX, CY, 20.3 * s, (i * PI) / 4 + PI / 8);
							return poly([
								[p[0], p[1] - 1.5],
								[p[0] + 1.1, p[1]],
								[p[0], p[1] + 1.5],
								[p[0] - 1.1, p[1]],
							]);
						})
						.join(""),
				},
			],
		};
	},
	compass: (s) => {
		const point = (a: number, r: number, wide: number, side: 1 | -1) => {
			const tip = at(CX, CY, r * s, a);
			const hip = at(CX, CY, wide * s, a + (side * PI) / 8);
			return poly([[CX, CY], tip, hip]);
		};
		const four = (off: number, r: number, wide: number, side: 1 | -1) =>
			range(4)
				.map((i) => point(off + (i * PI) / 2, r, wide, side))
				.join("");
		return {
			shapes: [
				{ d: disc(CX, CY, 19 * s) + disc(CX, CY, 17.6 * s), w: 0.3 },
				{
					d: range(64)
						.map((i) =>
							line([
								at(CX, CY, 17.6 * s, (i * PI) / 32),
								at(CX, CY, 19 * s, (i * PI) / 32),
							]),
						)
						.join(""),
					w: 0.26,
				},
				{ d: four(PI / 4, 17, 6.5, 1), o: 0.8 },
				{ d: four(PI / 4, 17, 6.5, -1), o: 0.4 },
				{ d: four(0, 24, 7.6, 1) },
				{ d: four(0, 24, 7.6, -1), o: 0.5 },
			],
		};
	},
	wheels: (s) => {
		const wheel = (x: number, y: number, r: number) => [
			{ d: disc(x, y, r), w: r * 0.075 },
			{ d: disc(x, y, r * 0.9), w: 0.22 },
			{
				d: range(28)
					.map((i) => {
						const a = (i * PI) / 14;
						return line([
							at(x, y, r * 0.09, a + (i % 2 ? 1.2 : -1.2)),
							at(x, y, r * 0.9, a),
						]);
					})
					.join(""),
				w: 0.17,
			},
			{ d: disc(x, y, r * 0.09) },
		];
		return { shapes: [...wheel(26, 27, 17.5 * s)], mirror: true };
	},
	roads: (s) => {
		const w = 9.5 * s;
		const road = (
			a: number,
			from: number,
			to: number,
			half: number,
			off = 0,
		) => {
			const [u, v] = [cos(a), sin(a)];
			return poly(
				(
					[
						[from, off - half],
						[to, off - half],
						[to, off + half],
						[from, off + half],
					] as P[]
				).map(([p, q]) => [CX + u * p - v * q, CY + v * p + u * q]),
			);
		};
		const ways = [
			0,
			PI / 2,
			PI / 4,
			(3 * PI) / 4,
			PI,
			-PI / 2,
			(5 * PI) / 4,
			(7 * PI) / 4,
		];
		return {
			shapes: [
				{ d: ways.map((a) => road(a, 0, 90, w / 2)).join(""), o: 0.42 },
				{
					d: ways
						.map(
							(a) =>
								road(a, 14, 90, 0.16, w / 2 - 0.5) +
								road(a, 14, 90, 0.16, 0.5 - w / 2) +
								range(14)
									.map((i) => road(a, 14 + i * 4.6, 16.6 + i * 4.6, 0.2))
									.join(""),
						)
						.join(""),
				},
			],
		};
	},
	scope: (s) => ({
		shapes: [
			{ d: disc(CX, CY, 21 * s), w: 1.5 },
			{ d: disc(CX, CY, 14 * s) + disc(CX, CY, 31 * s), w: 0.4 },
			{
				d: [0, 1, 2, 3]
					.map((i) =>
						line([
							at(CX, CY, 8, (i * PI) / 2),
							at(CX, CY, 47 * s, (i * PI) / 2),
						]),
					)
					.join(""),
				w: 0.42,
			},
			{
				d: [0, 1, 2, 3]
					.map((i) =>
						range(11)
							.map((k) => {
								const p = at(CX, CY, (10 + k * 3) * s, (i * PI) / 2);
								const u = k % 2 ? 0.7 : 1.3;
								return i % 2
									? line([
											[p[0] - u, p[1]],
											[p[0] + u, p[1]],
										])
									: line([
											[p[0], p[1] - u],
											[p[0], p[1] + u],
										]);
							})
							.join(""),
					)
					.join(""),
				w: 0.32,
			},
			{
				d: [0, 1, 2, 3]
					.map((i) => {
						const a = (i * PI) / 2 + PI / 4;
						return poly([
							at(CX, CY, 21.8 * s, a - 0.05),
							at(CX, CY, 25 * s, a),
							at(CX, CY, 21.8 * s, a + 0.05),
						]);
					})
					.join(""),
			},
		],
	}),
	jack: (s) => {
		// The flag's own bands: the white of the cross and saltire, then their red.
		const w = 5 * s;
		const d = Math.atan2(COURT_H, COURT_W);
		const half = (a: number, side: number, off: number, h: number) => {
			const [u, v] = [cos(a), sin(a)];
			const [f, t] = side > 0 ? [w * 1.9, 90] : [-90, -w * 1.9];
			return poly(
				(
					[
						[f, off - h],
						[t, off - h],
						[t, off + h],
						[f, off + h],
					] as P[]
				).map(([p, q]) => [CX + u * p - v * q, CY + v * p + u * q]),
			);
		};
		return {
			shapes: [
				{
					d:
						rect(X0, CY - w * 0.6, X1 - X0, w * 1.2) +
						rect(CX - w * 0.6, Y0, w * 1.2, CY - w * 0.6 - Y0) +
						rect(CX - w * 0.6, CY + w * 0.6, w * 1.2, Y1),
				},
				{
					d:
						half(d, 1, w * 0.33, w * 0.2) +
						half(d, -1, -w * 0.33, w * 0.2) +
						half(-d, 1, w * 0.33, w * 0.2) +
						half(-d, -1, -w * 0.33, w * 0.2),
				},
				{
					d:
						line([
							[X0, CY - w],
							[CX - w, CY - w],
							[CX - w, Y0],
						]) +
						line([
							[X1, CY - w],
							[CX + w, CY - w],
							[CX + w, Y0],
						]) +
						line([
							[X0, CY + w],
							[CX - w, CY + w],
							[CX - w, Y1],
						]) +
						line([
							[X1, CY + w],
							[CX + w, CY + w],
							[CX + w, Y1],
						]),
					w: 0.4,
				},
			],
		};
	},
	pyramids: (s) => {
		const one = (x: number, half: number, high: number): Shape[] => {
			const [top, foot] = [COURT_H - high * s, COURT_H + 1];
			return [
				{
					d: poly([
						[x, top],
						[x + half * s * 0.36, foot],
						[x - half * s, foot],
					]),
					o: 0.55,
				},
				{
					d: poly([
						[x, top],
						[x + half * s, foot],
						[x + half * s * 0.36, foot],
					]),
				},
			];
		};
		return {
			shapes: [...one(16, 27, 27), ...one(79, 24, 23), ...one(47, 38, 41)],
		};
	},

	cracks: (s) => {
		const r = dice(14);
		const crack = (
			x: number,
			y: number,
			a: number,
			long: number,
			wide: number,
			deep: number,
		): string => {
			const pts: P[] = [[x, y]];
			let [px, py] = [x, y];
			let d = "";
			const steps = max(4, round(long / 3.6));
			for (let i = 0; i < steps; i++) {
				const turn = a + (i % 2 ? 1 : -1) * (0.35 + r() * 0.5);
				px += (long / steps) * cos(turn) * 1.15;
				py += (long / steps) * sin(turn) * 1.15;
				pts.push([px, py]);
				if (deep > 0 && r() < 0.55 && i > 0) {
					d += crack(
						px,
						py,
						a + (r() < 0.5 ? 1 : -1) * (0.7 + r() * 0.5),
						long * 0.42,
						wide * 0.5,
						deep - 1,
					);
				}
			}
			const m = pts.length - 1;
			const edge = (side: number) =>
				pts.map(([u, v], i): P => {
					const h = (wide / 2) * (1 - i / m) * (0.7 + 0.6 * r());
					return [u - sin(a) * h * side, v + cos(a) * h * side];
				});
			return d + poly([...edge(1), ...edge(-1).reverse()]);
		};
		return {
			shapes: [
				{
					d:
						crack(CX, CY, -PI / 2 + 0.25, 40 * s, 3.6 * s, 2) +
						crack(CX, CY, PI / 2 + 0.25, 40 * s, 3.6 * s, 2) +
						crack(CX, CY, PI + 0.25, 46 * s, 2.8 * s, 2) +
						crack(CX, CY, 0.2, 46 * s, 2.8 * s, 2),
				},
			],
		};
	},
	seismic: (s) => {
		const r = dice(2);
		return {
			shapes: [-1, 0, 1].map((k) => ({
				d: line(
					range(237).map((i): P => {
						const x = X0 + i / 2;
						const near =
							Math.exp(-(((x - CX) / 17) ** 2)) +
							0.35 * Math.exp(-(((abs(x - CX) - 32) / 5) ** 2));
						return [
							x,
							CY +
								k * 15 +
								(i % 2 ? 1 : -1) *
									(0.25 + (4 + 7 * r()) * near) *
									s *
									(k === 0 ? 1.25 : 0.7),
						];
					}),
				),
				w: 0.34,
				o: k === 0 ? 1 : 0.6,
			})),
		};
	},
	splatter: (s) => {
		const r = dice(31);
		const blob = (x: number, y: number, k: number, arms: number) => {
			const pts: P[] = [];
			for (let i = 0; i < arms; i++) {
				const a = (i * 2 * PI) / arms + (r() - 0.5) * 0.1;
				const out = k * (1.1 + r() ** 2.2 * 1.5);
				const w = PI / arms;
				pts.push(
					at(x, y, k * (0.72 + 0.1 * r()), a - w * 0.8),
					at(x, y, out * 0.86, a - w * 0.16),
					at(x, y, out, a),
					at(x, y, out * 0.86, a + w * 0.16),
				);
			}
			return smooth(pts, true);
		};
		let d = blob(CX, CY, 13.5 * s, 21);
		for (let i = 0; i < 90; i++) {
			const a = r() * 2 * PI;
			const far = (22 + r() ** 1.5 * 36) * s;
			const p = at(CX, CY, far, a);
			d +=
				r() < 0.4
					? leaf(p[0], p[1], a, 1.5 + r() * 3.4, 0.3 + r() * 0.4)
					: disc(p[0], p[1], 0.25 + r() * r() * 1.5);
		}
		return {
			shapes: [
				{ d },
				{
					d:
						blob(13, 10, 3.6 * s, 13) +
						blob(83, 41, 4.4 * s, 13) +
						blob(17, 43, 2.6 * s, 11) +
						blob(80, 8, 2.8 * s, 11),
					o: 0.7,
				},
			],
		};
	},
	drips: (s) => {
		const r = dice(16);
		let d = `M${X0} ${Y0}`;
		let x = X0;
		while (x < X1) {
			const w = 2 + r() * 1.7;
			const gap = 1.6 + r() * 1.5;
			const h = (3.5 + r() ** 1.6 * 17) * s;
			d += `L${n(x)} ${n(2.4 * s)}q${n(gap / 2)} ${n(-gap * 0.75)} ${n(gap)} 0`;
			d += `v${n(h)}a${n(w / 2)} ${n(w / 2)} 0 0 0 ${n(w)} 0v${n(-h)}`;
			x += w + gap;
		}
		return { shapes: [{ d: `${d}L${X1} ${Y0}Z` }] };
	},
	holes: (s) => {
		const r = dice(19);
		const placed: [number, number, number][] = [];
		let d = "";
		for (let tries = 0; tries < 1600 && placed.length < 70; tries++) {
			const k =
				[5, 3.4, 2.1, 1.2][min(3, floor(placed.length / 11))]! *
				(0.8 + 0.4 * r()) *
				s;
			const [x, y] = [X0 + r() * (X1 - X0), Y0 + r() * (Y1 - Y0)];
			if (placed.every(([a, b, c]) => hypot(a - x, b - y) > c + k + 0.9)) {
				placed.push([x, y, k]);
				d += disc(x, y, k);
			}
		}
		return { shapes: [{ d }] };
	},
	sprinkles: (s) => {
		const r = dice(27);
		const placed: P[] = [];
		const shapes: Shape[] = [0.6, 0.8, 1].map((o) => ({ d: "", o }));
		for (let tries = 0; tries < 2600 && placed.length < 330; tries++) {
			const [x, y] = [X0 + r() * (X1 - X0), Y0 + r() * (Y1 - Y0)];
			if (placed.every(([a, b]) => hypot(a - x, b - y) > 2.9 * s)) {
				placed.push([x, y]);
				shapes[floor(r() * 3)]!.d += leaf(
					x,
					y,
					r() * 2 * PI,
					1.9 * s,
					0.62 * s,
					0.75,
				);
			}
		}
		return { shapes };
	},
	beams: (s) => ({
		shapes: (
			[
				[4, 0.62, 0.5],
				[20, 0.42, 0.75],
				[10, 1.02, 0.4],
			] as const
		).map(([x, a, o]) => ({
			d: poly([
				[x - 0.6, Y0],
				[x + 0.6, Y0],
				[x + 80 * Math.tan(a + 0.1 * s), Y0 + 80],
				[x + 80 * Math.tan(a - 0.1 * s), Y0 + 80],
			]),
			o,
		})),
		mirror: true,
	}),
};

// The upper arc of every scale in rows of them, as much of it as the scales
// in front leave to be seen: each a circle of `r`, its rows half of that
// apart, the arc `k` of the way out.
function scaleArcs(r: number, k: number) {
	const hidden = (px: number, py: number, x: number, y: number) =>
		(
			[
				[x - r, y + r / 2],
				[x + r, y + r / 2],
				[x, y + r],
			] as const
		).some(([a, b]) => hypot(px - a, py - b) < r * 0.985);
	// (The same for every one of them: worked out once.)
	const arc: P[][] = [];
	let run: P[] = [];
	for (let i = 0; i <= 60; i++) {
		const p = at(0, 0, r * k, -PI + (i * PI) / 60);
		if (hidden(p[0], p[1], 0, 0)) {
			if (run.length > 1) {
				arc.push(run);
			}
			run = [];
		} else {
			run.push(p);
		}
	}
	if (run.length > 1) {
		arc.push(run);
	}
	return field(2 * r, r / 2, true, (x, y) =>
		arc
			.map((pts) => {
				const [a, b] = [pts[0]!, pts.at(-1)!];
				return `M${n(x + a[0])} ${n(y + a[1])}A${n(r * k)} ${n(r * k)} 0 0 1 ${n(x + b[0])} ${n(y + b[1])}`;
			})
			.join(""),
	);
}
