import { parseColor } from "./color.ts";
import type { Pt3 } from "./geometry.ts";

// WHAT STANDS ON THE FIELD, put together out of flat sides, blocks, drums and
// poles into one mesh (see gridironGear.ts, gridironSticks.ts).

// THE BALL, by the rule book: 11 to 11 1/4 inches long, 21 round the middle
// (half its length, half its width) - and how high its tee stands it (feet).
export const BALL = { half: 0.463, round: 0.279 } as const;
export const TEE_H = 0.16;

// A corner: where, which way it faces, its color, and how solid - 1; under it,
// see-through so much (the dark on the turf); over it, the net.
export const FLOATS = 10;
export const NET = 2;
export type Mesh = { v: number[]; solid: number[]; clear: number[] };
export type C3 = readonly [number, number, number];
export const rgb1 = (c: string): C3 => {
	const [r, g, b] = parseColor(c);
	return [r / 255, g / 255, b / 255];
};
export const put = (m: Mesh, p: Pt3, n: Pt3, c: C3, a: number) => {
	m.v.push(p.x, p.y, p.z, n.x, n.y, n.z, c[0], c[1], c[2], a);
	return m.v.length / FLOATS - 1;
};
export const sheet = (
	m: Mesh,
	[a, b, c, d]: readonly [Pt3, Pt3, Pt3, Pt3],
	n: Pt3,
	col: C3,
	alpha = 1,
) => {
	const i = put(m, a, n, col, alpha);
	put(m, b, n, col, alpha);
	put(m, c, n, col, alpha);
	put(m, d, n, col, alpha);
	(alpha === 1 ? m.solid : m.clear).push(i, i + 1, i + 2, i, i + 2, i + 3);
};
// (From its least corner to its greatest.)
export const block = (m: Mesh, lo: C3, hi: C3, side: string, top = side) => {
	const p = (x: 0 | 1, y: 0 | 1, z: 0 | 1): Pt3 => ({
		x: x ? hi[0] : lo[0],
		y: y ? hi[1] : lo[1],
		z: z ? hi[2] : lo[2],
	});
	const s = rgb1(side);
	const at = (x: number, y: number, z: number): Pt3 => ({ x, y, z });
	sheet(
		m,
		[p(0, 0, 1), p(1, 0, 1), p(1, 1, 1), p(0, 1, 1)],
		at(0, 0, 1),
		rgb1(top),
	);
	sheet(m, [p(0, 0, 0), p(1, 0, 0), p(1, 0, 1), p(0, 0, 1)], at(0, -1, 0), s);
	sheet(m, [p(1, 1, 0), p(0, 1, 0), p(0, 1, 1), p(1, 1, 1)], at(0, 1, 0), s);
	sheet(m, [p(0, 1, 0), p(0, 0, 0), p(0, 0, 1), p(0, 1, 1)], at(-1, 0, 0), s);
	sheet(m, [p(1, 0, 0), p(1, 1, 0), p(1, 1, 1), p(1, 0, 1)], at(1, 0, 0), s);
};
// (Stood on its end: so big round, closed on top.)
export const drum = (
	m: Mesh,
	at: Pt3,
	r: number,
	h: number,
	color: string,
	round = 14,
	r1 = r,
) => {
	const c = rgb1(color);
	const up: Pt3 = { x: 0, y: 0, z: 1 };
	const mid = put(m, { ...at, z: at.z + h }, up, c, 1);
	for (let k = 0; k <= round; k++) {
		const a = (k / round) * 2 * Math.PI;
		const n: Pt3 = { x: Math.cos(a), y: Math.sin(a), z: 0 };
		const top = { x: at.x + n.x * r1, y: at.y + n.y * r1, z: at.z + h };
		const i = put(
			m,
			{ x: at.x + n.x * r, y: at.y + n.y * r, z: at.z },
			n,
			c,
			1,
		);
		put(m, top, n, c, 1);
		put(m, top, up, c, 1);
		if (k < round) {
			m.solid.push(i, i + 3, i + 1, i + 3, i + 4, i + 1, mid, i + 2, i + 5);
		}
	}
};
// (A pole from one place to another.)
export const pole = (m: Mesh, a: Pt3, b: Pt3, r: number, color: string) => {
	const l = Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z);
	const w = { x: (b.x - a.x) / l, y: (b.y - a.y) / l, z: (b.z - a.z) / l };
	const o = Math.abs(w.z) > 0.9 ? { x: 1, y: 0, z: 0 } : { x: 0, y: 0, z: 1 };
	const cross = (p: Pt3, q: Pt3): Pt3 => ({
		x: p.y * q.z - p.z * q.y,
		y: p.z * q.x - p.x * q.z,
		z: p.x * q.y - p.y * q.x,
	});
	const u0 = cross(w, o);
	const ul = Math.hypot(u0.x, u0.y, u0.z);
	const u = { x: u0.x / ul, y: u0.y / ul, z: u0.z / ul };
	const v = cross(w, u);
	const c = rgb1(color);
	const round = 8;
	for (let k = 0; k <= round; k++) {
		const t = (k / round) * 2 * Math.PI;
		const n = {
			x: u.x * Math.cos(t) + v.x * Math.sin(t),
			y: u.y * Math.cos(t) + v.y * Math.sin(t),
			z: u.z * Math.cos(t) + v.z * Math.sin(t),
		};
		const i = put(
			m,
			{ x: a.x + n.x * r, y: a.y + n.y * r, z: a.z + n.z * r },
			n,
			c,
			1,
		);
		put(m, { x: b.x + n.x * r, y: b.y + n.y * r, z: b.z + n.z * r }, n, c, 1);
		if (k < round) {
			m.solid.push(i, i + 2, i + 1, i + 2, i + 3, i + 1);
		}
	}
};
// THE DARK ON THE TURF under a thing from (x0, y0) to (x1, y1): so dark under
// it, gone so far out from it.
export const DARK: C3 = [0, 0, 0];
export const under = (
	m: Mesh,
	x0: number,
	y0: number,
	x1: number,
	y1: number,
	far: number,
	dark: number,
) => {
	const xs = [x0 - far, x0, x1, x1 + far];
	const ys = [y0 - far, y0, y1, y1 + far];
	const up = { x: 0, y: 0, z: 1 };
	const first = m.v.length / FLOATS;
	for (const [j, y] of ys.entries()) {
		for (const [i, x] of xs.entries()) {
			const inside = (i === 1 || i === 2) && (j === 1 || j === 2);
			put(m, { x, y, z: 0.02 }, up, DARK, inside ? dark : 0);
		}
	}
	for (let j = 0; j < 3; j++) {
		for (let i = 0; i < 3; i++) {
			const a = first + j * 4 + i;
			// (Each corner's cut the way that rounds it off.)
			m.clear.push(
				...((i + j) % 2 === 0
					? [a, a + 1, a + 4, a + 1, a + 5, a + 4]
					: [a, a + 1, a + 5, a, a + 5, a + 4]),
			);
		}
	}
};
