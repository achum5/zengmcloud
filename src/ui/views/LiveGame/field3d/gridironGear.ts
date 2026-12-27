import { bowlMatrix } from "../court3d/bowlData.ts";
import type { Camera } from "../court3d/camera.ts";
import { compileSoon } from "../court3d/gpu/gl.ts";
import { parseColor, shade } from "./color.ts";
import {
	BENCH_OFF,
	FIELD_W,
	MID_X,
	TEAM_AREA,
	type Pt3,
	type Side,
} from "./geometry.ts";
import { BENCHES, NET_OFF, NET_W, netX, sidelineOf } from "./sideline.ts";

// WHAT STANDS ON THE SIDELINES (the men on them, see gridironSideline.ts):
// each team's benches, long, closed in down to the turf, a back to them with
// its color along the top; a drinks table at either end of them under a cloth
// in that color, two orange coolers and the cups on it; the kickers' net at
// the end of the team area; and at its other end, back behind the benches, the
// blue medical tent. All of it one mesh, drawn in one go, each with the dark
// it stands in on the turf under it.

// A bench: its seat as high as the men sat on it are (see poses.ts "sit",
// their hips a little back of the front of it - sideline.ts), so deep; its
// back so thick, so high.
export const SEAT_Z = 1.34;
export const SEAT_D = 1.6;
const BACK_D = 0.22;
const BACK_Z = 3.15;
const GRAPHITE = "#2b2d33";
const SEAT = "#d9dadb";
// The drinks tables: from here to here along the field, this deep, this high.
const TABLES = [
	[MID_X - 62, MID_X - 56],
	[MID_X + 32, MID_X + 38],
] as const;
const TABLE_D = 2.6;
const TABLE_Z = 2.5;
const COOLER = { in: 1.1, r: 0.56, h: 1.45 };
const CUPS = { r: 0.13, h: 0.42 };
const NET_H = 8;
// The tent, a barrel of blue cloth over its hoops: its middle this far in from
// the end of the team area, from here to here back off the sideline.
const TENT = { in: 12, off: [BENCH_OFF + 3, BENCH_OFF + 10.5], l: 10, h: 7.2 };
const TENT_BLUE = "#2c5fae";

// A corner: where, which way it faces, its color, and how solid - 1; under it,
// see-through so much (the dark on the turf); over it, the net.
const FLOATS = 10;
const NET = 2;
type Mesh = { v: number[]; solid: number[]; clear: number[] };
type C3 = readonly [number, number, number];
const rgb1 = (c: string): C3 => {
	const [r, g, b] = parseColor(c);
	return [r / 255, g / 255, b / 255];
};
const put = (m: Mesh, p: Pt3, n: Pt3, c: C3, a: number) => {
	m.v.push(p.x, p.y, p.z, n.x, n.y, n.z, c[0], c[1], c[2], a);
	return m.v.length / FLOATS - 1;
};
const sheet = (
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
const block = (m: Mesh, lo: C3, hi: C3, side: string, top = side) => {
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
const drum = (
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
const pole = (m: Mesh, a: Pt3, b: Pt3, r: number, color: string) => {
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
const DARK: C3 = [0, 0, 0];
const under = (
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

// All of it, each side's in its own colors (road, home).
export const gearMesh = (colors: readonly [string, string]): Mesh => {
	const m: Mesh = { v: [], solid: [], clear: [] };
	for (const team of [0, 1] as Side[]) {
		const line = sidelineOf(team);
		const out = line === 0 ? -1 : 1;
		const y = (off: number) => (line === 0 ? -off : FIELD_W + off);
		const main = colors[team];
		// (Between two distances off the sideline, whichever is the lesser y.)
		const between = (
			x0: number,
			x1: number,
			off0: number,
			off1: number,
			z0: number,
			z1: number,
			side: string,
			top?: string,
		) => {
			const a = Math.min(y(off0), y(off1));
			const b = Math.max(y(off0), y(off1));
			block(m, [x0, a, z0], [x1, b, z1], side, top);
		};
		const shadow = (
			x0: number,
			x1: number,
			off0: number,
			off1: number,
			far: number,
			dark: number,
		) => {
			under(
				m,
				x0,
				Math.min(y(off0), y(off1)),
				x1,
				Math.max(y(off0), y(off1)),
				far,
				dark,
			);
		};
		for (const [x0, x1] of BENCHES) {
			const b0 = BENCH_OFF;
			const b1 = BENCH_OFF + SEAT_D;
			shadow(x0, x1, b0, b1 + BACK_D, 1.5, 0.5);
			// (Its foot in from the edge of the seat over it.)
			between(x0 + 0.25, x1 - 0.25, b0 + 0.3, b1, 0, SEAT_Z - 0.16, GRAPHITE);
			between(x0, x1, b0, b1, SEAT_Z - 0.16, SEAT_Z, shade(SEAT, -0.25), SEAT);
			between(x0, x1, b1, b1 + BACK_D, 0, BACK_Z - 0.5, GRAPHITE);
			between(
				x0,
				x1,
				b1 - 0.02,
				b1 + BACK_D + 0.02,
				BACK_Z - 0.5,
				BACK_Z,
				main,
			);
		}
		for (const [x0, x1] of TABLES) {
			const t0 = BENCH_OFF;
			const t1 = BENCH_OFF + TABLE_D;
			const mid = y((t0 + t1) / 2);
			shadow(x0, x1, t0, t1, 1.2, 0.5);
			between(x0, x1, t0, t1, 0, TABLE_Z, main, "#ecebe6");
			for (const x of [x0 + COOLER.in, x1 - COOLER.in]) {
				const at = { x, y: mid, z: TABLE_Z };
				drum(m, at, COOLER.r * 0.92, COOLER.h, "#ee6d14", 16, COOLER.r);
				drum(
					m,
					{ ...at, z: at.z + COOLER.h },
					COOLER.r * 1.05,
					0.2,
					"#f2f0e8",
					16,
				);
			}
			for (let k = 0; k < 10; k++) {
				drum(
					m,
					{
						x: (x0 + x1) / 2 + ((k % 5) - 2) * 0.34,
						y: mid + (k < 5 ? -0.24 : 0.24),
						z: TABLE_Z,
					},
					CUPS.r * 0.8,
					CUPS.h,
					"#2fa84f",
					7,
					CUPS.r,
				);
			}
		}
		// The net, leaned back a little on its two legs.
		const nx = netX(line);
		const n0 = nx - NET_W / 2;
		const n1 = nx + NET_W / 2;
		const foot = y(NET_OFF);
		const top = foot + out * 0.9;
		const legs = foot + out * 3.4;
		for (const x of [n0, n1]) {
			pole(m, { x, y: foot, z: 0 }, { x, y: top, z: NET_H }, 0.09, GRAPHITE);
			pole(m, { x, y: legs, z: 0 }, { x, y: top, z: NET_H }, 0.07, GRAPHITE);
			pole(m, { x, y: foot, z: 0.1 }, { x, y: legs, z: 0.1 }, 0.07, GRAPHITE);
		}
		pole(
			m,
			{ x: n0, y: top, z: NET_H },
			{ x: n1, y: top, z: NET_H },
			0.09,
			GRAPHITE,
		);
		sheet(
			m,
			[
				{ x: n0, y: foot, z: 0 },
				{ x: n1, y: foot, z: 0 },
				{ x: n1, y: top, z: NET_H },
				{ x: n0, y: top, z: NET_H },
			],
			{ x: 0, y: -out, z: 0 },
			[0.03, 0.03, 0.035],
			NET,
		);
		// The tent: round over from its front edge to its back, its ends closed.
		const tx = line === 0 ? TEAM_AREA[1] - TENT.in : TEAM_AREA[0] + TENT.in;
		const x0 = tx - TENT.l / 2;
		const x1 = tx + TENT.l / 2;
		const [o0, o1] = TENT.off as [number, number];
		shadow(x0, x1, o0, o1, 1.6, 0.5);
		const ROUND = 14;
		const arc = (k: number) => {
			const a = (k / ROUND) * Math.PI;
			// (Squarer than a circle: up nearly straight, then over.)
			const c = Math.cos(a);
			const s = Math.sin(a);
			const q = 0.72;
			const f = Math.sign(c) * Math.abs(c) ** q;
			return {
				y: y((o0 + o1) / 2 - f * ((o1 - o0) / 2)),
				z: TENT.h * s ** q,
			};
		};
		const blue = rgb1(TENT_BLUE);
		const center = y((o0 + o1) / 2);
		for (let k = 0; k < ROUND; k++) {
			const a = arc(k);
			const b = arc(k + 1);
			const l = Math.hypot(b.y - a.y, b.z - a.z);
			let n = { x: 0, y: -(b.z - a.z) / l, z: (b.y - a.y) / l };
			if (n.y * ((a.y + b.y) / 2 - center) + n.z * ((a.z + b.z) / 2) < 0) {
				n = { x: 0, y: -n.y, z: -n.z };
			}
			sheet(
				m,
				[
					{ x: x0, ...a },
					{ x: x1, ...a },
					{ x: x1, ...b },
					{ x: x0, ...b },
				],
				n,
				blue,
			);
			for (const [x, nxOut] of [
				[x0, -1],
				[x1, 1],
			] as const) {
				sheet(
					m,
					[
						{ x, y: a.y, z: 0 },
						{ x, y: b.y, z: 0 },
						{ x, ...b },
						{ x, ...a },
					],
					{ x: nxOut, y: 0, z: 0 },
					rgb1(shade(TENT_BLUE, -0.12)),
				);
			}
			// (Its hoops, showing through the cloth.)
			for (const x of [x0, x0 + TENT.l / 3, x1 - TENT.l / 3, x1]) {
				pole(m, { x, ...a }, { x, ...b }, 0.08, shade(TENT_BLUE, -0.35));
			}
		}
	}
	return m;
};

const VERT = `#version 300 es
precision highp float;
layout(location = 0) in vec3 aAt;
layout(location = 1) in vec3 aNor;
layout(location = 2) in vec4 aCol;
uniform mat4 uView;
out vec3 vN;
out vec3 vW;
out vec4 vC;
void main() {
	vN = aNor;
	vW = aAt;
	vC = aCol;
	gl_Position = uView * vec4(aAt, 1.0);
}`;
// (Lit as what else stands on the field is: see gridironBowl.ts SOLID_FRAG.)
const FRAG = `#version 300 es
precision highp float;
in vec3 vN;
in vec3 vW;
in vec4 vC;
uniform vec3 uEye;
out vec4 oCol;
float cord(float x) {
	float px = max(fwidth(x), 1e-4);
	float d = abs(fract(x / 0.5 + 0.5) - 0.5) * 0.5;
	return mix(clamp((0.02 + 0.5 * px - d) / px, 0.0, 1.0), 0.13, smoothstep(0.12, 0.34, px));
}
void main() {
	if (vC.a > 1.5) {
		float a = 0.85 * max(cord(vW.x), cord(vW.z)) + 0.06;
		oCol = vec4(vC.rgb * a, a);
		return;
	}
	if (vC.a < 0.999) {
		oCol = vec4(vC.rgb * vC.a, vC.a);
		return;
	}
	vec3 n = normalize(vN);
	vec3 V = normalize(uEye - vW);
	if (dot(n, V) < 0.0) {
		n = -n;
	}
	vec3 k1 = normalize(vec3(-0.35, 0.55, 0.75));
	vec3 k2 = normalize(vec3(0.45, -0.6, 0.65));
	float lit = 0.3 + 0.12 * n.z + 0.62 * max(0.0, dot(n, k1)) + 0.4 * max(0.0, dot(n, k2));
	// (Darker down by the turf, which keeps the light off it.)
	lit *= mix(0.72, 1.0, smoothstep(0.0, 1.4, vW.z));
	vec3 c = vC.rgb * lit * 1.12;
	c += 0.08 * (pow(max(0.0, dot(n, normalize(k1 + V))), 24.0) + 0.7 * pow(max(0.0, dot(n, normalize(k2 + V))), 24.0));
	oCol = vec4(c, 1.0);
}`;

export type GridironGear = {
	draw: (cam: Camera, view?: Float32Array) => boolean;
};
export const makeGear = (
	gl: WebGL2RenderingContext,
	colors: readonly [string, string],
): GridironGear => {
	const soon = compileSoon(gl, VERT, FRAG);
	const m = gearMesh(colors);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
	gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(m.v), gl.STATIC_DRAW);
	for (const [i, n, at] of [
		[0, 3, 0],
		[1, 3, 3],
		[2, 4, 6],
	] as const) {
		gl.enableVertexAttribArray(i);
		gl.vertexAttribPointer(i, n, gl.FLOAT, false, FLOATS * 4, at * 4);
	}
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
	gl.bufferData(
		gl.ELEMENT_ARRAY_BUFFER,
		new Uint16Array([...m.solid, ...m.clear]),
		gl.STATIC_DRAW,
	);
	gl.bindVertexArray(null);
	const solid = m.solid.length;
	const clear = m.clear.length;
	return {
		draw: (cam, view = bowlMatrix(cam)) => {
			const pr = soon();
			if (!pr) {
				return false;
			}
			gl.useProgram(pr.p);
			gl.uniformMatrix4fv(pr.u("uView"), false, view);
			gl.uniform3f(pr.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
			gl.bindVertexArray(vao);
			gl.drawElements(gl.TRIANGLES, solid, gl.UNSIGNED_SHORT, 0);
			gl.enable(gl.BLEND);
			gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
			gl.depthMask(false);
			gl.enable(gl.POLYGON_OFFSET_FILL);
			gl.polygonOffset(-2, -8);
			gl.drawElements(gl.TRIANGLES, clear, gl.UNSIGNED_SHORT, solid * 2);
			gl.disable(gl.POLYGON_OFFSET_FILL);
			gl.depthMask(true);
			gl.disable(gl.BLEND);
			gl.bindVertexArray(null);
			return true;
		},
	};
};
