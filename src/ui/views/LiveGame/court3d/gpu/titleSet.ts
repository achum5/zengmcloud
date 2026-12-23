import { STAGE, STAND, STEPS } from "../titleStage.ts";
import type { TrophyPart, TrophyShape } from "../trophyShape.ts";
import { compileSoon, type Prog } from "./gl.ts";

// WHERE THE TROPHY IS PRESENTED, ON THE CARD (see titleStage.ts): the stage
// carried out onto the floor - its deck, its black skirt in folds, the
// steps up each end and their rails - the stand on it, the wall behind it
// at a college one, and THE TROPHY, wherever whoever has it has it: gold as
// a mirror is, the lights over the floor and the dark of the building in
// it (worked out from which way it faces, no picture of the building
// needed). All of it made here, once, the first time a title is near.
//
// And the house lights down: everything drawn before it (the building, the
// floor) dimmed at once, less and less toward the stage.

const FLOATS = 7;
// What a point is of (its last number).
const OF = {
	deck: 0,
	skirt: 1,
	rail: 2,
	stand: 3,
	gold: 4,
	dark: 5,
	silver: 6,
	wood: 7,
	wall: 8,
	screen: 9,
	shade: 10,
	seam: 11,
} as const;
type V = [number, number, number];

class Mesh {
	pts: number[] = [];
	idx: number[] = [];
	at(p: V, n: V, of: number): number {
		this.pts.push(...p, ...n, of);
		return this.pts.length / FLOATS - 1;
	}
	quad(a: V, b: V, c: V, d: V, n: V, of: number) {
		const i = this.at(a, n, of);
		this.at(b, n, of);
		this.at(c, n, of);
		this.at(d, n, of);
		this.idx.push(i, i + 1, i + 2, i, i + 2, i + 3);
	}
	box(a: V, b: V, of: number, top = of) {
		const [x0, y0, z0] = a;
		const [x1, y1, z1] = b;
		this.quad(
			[x0, y0, z1],
			[x1, y0, z1],
			[x1, y1, z1],
			[x0, y1, z1],
			[0, 0, 1],
			top,
		);
		this.quad(
			[x0, y1, z0],
			[x1, y1, z0],
			[x1, y1, z1],
			[x0, y1, z1],
			[0, 1, 0],
			of,
		);
		this.quad(
			[x0, y0, z0],
			[x1, y0, z0],
			[x1, y0, z1],
			[x0, y0, z1],
			[0, -1, 0],
			of,
		);
		this.quad(
			[x0, y0, z0],
			[x0, y1, z0],
			[x0, y1, z1],
			[x0, y0, z1],
			[-1, 0, 0],
			of,
		);
		this.quad(
			[x1, y0, z0],
			[x1, y1, z0],
			[x1, y1, z1],
			[x1, y0, z1],
			[1, 0, 0],
			of,
		);
	}
	// A round bar through points.
	bar(path: V[], r: number, of: number, sides = 6, closed = false) {
		const n = path.length;
		const rows: number[][] = [];
		for (let i = 0; i < n; i++) {
			const p = path[i]!;
			const a = path[closed ? (i + n - 1) % n : Math.max(0, i - 1)]!;
			const b = path[closed ? (i + 1) % n : Math.min(n - 1, i + 1)]!;
			const d = unit([b[0] - a[0], b[1] - a[1], b[2] - a[2]]);
			const up: V = Math.abs(d[2]) > 0.9 ? [1, 0, 0] : [0, 0, 1];
			const s = unit(cross(d, up));
			const u = cross(s, d);
			const row: number[] = [];
			for (let k = 0; k < sides; k++) {
				const t = (k / sides) * Math.PI * 2;
				const nn: V = [0, 1, 2].map(
					(j) => s[j]! * Math.cos(t) + u[j]! * Math.sin(t),
				) as V;
				row.push(
					this.at(
						[p[0] + nn[0] * r, p[1] + nn[1] * r, p[2] + nn[2] * r],
						nn,
						of,
					),
				);
			}
			rows.push(row);
		}
		for (let i = 0; i < (closed ? n : n - 1); i++) {
			this.strip(rows[i]!, rows[(i + 1) % n]!);
		}
	}
	// Two rows round, joined.
	strip(a: number[], b: number[]) {
		const n = a.length;
		for (let k = 0; k < n; k++) {
			const m = (k + 1) % n;
			this.idx.push(a[k]!, a[m]!, b[m]!, a[k]!, b[m]!, b[k]!);
		}
	}
	// Turned about its middle: an outline from its foot up; or square, its
	// corners rounded.
	turned(
		line: readonly [number, number][],
		of: number,
		sides: number,
		round: (t: number) => { k: number; n: number } = (t) => ({ k: 1, n: t }),
	) {
		for (let i = 0; i + 1 < line.length; i++) {
			const [r0, z0] = line[i]!;
			const [r1, z1] = line[i + 1]!;
			const l = Math.hypot(z1 - z0, r0 - r1) || 1;
			const out = (z1 - z0) / l;
			const up = (r0 - r1) / l;
			// (Smooth over a gentle bend of the outline, an edge at a sharp one.)
			const soft = (a: number, b: number, c: number): [number, number] => {
				const p = line[a];
				const q = line[b];
				const s = line[c];
				if (!p || !q || !s) {
					return [out, up];
				}
				const la = Math.hypot(s[1] - q[1], q[0] - s[0]) || 1;
				const o = (s[1] - q[1]) / la;
				const u = (q[0] - s[0]) / la;
				if (o * out + u * up < 0.72) {
					return [out, up];
				}
				const m = Math.hypot(o + out, u + up) || 1;
				return [(o + out) / m, (u + up) / m];
			};
			const na = soft(i - 1, i - 1, i);
			const nb = soft(i + 1, i + 1, i + 2);
			const rows: number[][] = [[], []];
			for (let k = 0; k < sides; k++) {
				const t = (k / sides) * Math.PI * 2;
				const { k: kk, n } = round(t);
				for (const [j, r, z, nn] of [
					[0, r0, z0, na],
					[1, r1, z1, nb],
				] as const) {
					rows[j]!.push(
						this.at(
							[Math.cos(t) * r * kk, Math.sin(t) * r * kk, z],
							[Math.cos(n) * nn[0], Math.sin(n) * nn[0], nn[1]],
							of,
						),
					);
				}
			}
			this.strip(rows[0]!, rows[1]!);
		}
	}
}
const cross = (a: V, b: V): V => [
	a[1] * b[2] - a[2] * b[1],
	a[2] * b[0] - a[0] * b[2],
	a[0] * b[1] - a[1] * b[0],
];
const unit = (a: V): V => {
	const l = Math.hypot(...a) || 1;
	return [a[0] / l, a[1] / l, a[2] / l];
};

// THE STAGE, THE STAND, THE WALL.
const WALL = { x0: 34, x1: 60, y: 15.6, z0: 2, z1: 13 } as const;
const stageMesh = (college: boolean): Mesh => {
	const m = new Mesh();
	const { x0, x1, y0, y1, z } = STAGE;
	m.quad(
		[x0, y0, z],
		[x1, y0, z],
		[x1, y1, z],
		[x0, y1, z],
		[0, 0, 1],
		OF.deck,
	);
	// (Its edge: a lip a little out over the skirt.)
	m.box(
		[x0 - 0.06, y1 - 0.02, z - 0.22],
		[x1 + 0.06, y1 + 0.07, z + 0.02],
		OF.stand,
	);
	m.box([x0 - 0.07, y0, z - 0.22], [x0 + 0.02, y1, z + 0.02], OF.stand);
	m.box([x1 - 0.02, y0, z - 0.22], [x1 + 0.07, y1, z + 0.02], OF.stand);
	// Its skirt, in folds.
	const folds = (
		a: [number, number],
		b: [number, number],
		n: number,
		out: [number, number],
	) => {
		let last: number[] | undefined;
		for (let k = 0; k <= n * 4; k++) {
			const u = k / (n * 4);
			const w = Math.sin(k * (Math.PI / 2));
			const bend = Math.cos(k * (Math.PI / 2));
			const x = a[0] + (b[0] - a[0]) * u + out[0] * w * 0.05;
			const y = a[1] + (b[1] - a[1]) * u + out[1] * w * 0.05;
			const along = unit([b[0] - a[0], b[1] - a[1], 0]);
			const nn = unit([
				out[0] - along[0] * bend * 0.8,
				out[1] - along[1] * bend * 0.8,
				0,
			]);
			const now = [
				m.at([x, y, 0], nn, OF.skirt),
				m.at([x, y, z - 0.1], nn, OF.skirt),
			];
			if (last) {
				m.idx.push(last[0]!, now[0]!, now[1]!, last[0]!, now[1]!, last[1]!);
			}
			last = now;
		}
	};
	folds([x0, y1], [x1, y1], 46, [0, 1]);
	folds([x0, y0], [x0, y1], 22, [-1, 0]);
	folds([x1, y0], [x1, y1], 22, [1, 0]);
	// The steps up each end, a rail each side of them.
	for (const side of [-1, 1] as const) {
		const edge = side < 0 ? x0 : x1;
		const ya = STEPS.y - STEPS.wide / 2;
		const yb = STEPS.y + STEPS.wide / 2;
		for (let k = 0; k < STEPS.n; k++) {
			const h = (z * (STEPS.n - k)) / (STEPS.n + 1);
			const xa = edge + side * STEPS.run * k;
			const xb = edge + side * STEPS.run * (k + 1);
			m.box(
				[Math.min(xa, xb), ya, 0],
				[Math.max(xa, xb), yb, h],
				OF.stand,
				OF.deck,
			);
		}
		for (const y of [ya + 0.08, yb - 0.08]) {
			const foot = edge + side * STEPS.run * (STEPS.n - 0.3);
			m.bar(
				[
					[foot, y, 0],
					[foot, y, 3.3],
					[edge + side * 0.1, y, z + 3],
					[edge + side * 0.1, y, z - 0.6],
				],
				0.055,
				OF.rail,
			);
		}
	}
	// The stand the trophy waits on.
	const w = STAND.wide / 2;
	m.box(
		[STAND.x - w, STAND.y - w * 0.8, z],
		[STAND.x + w, STAND.y + w * 0.8, z + STAND.z],
		OF.stand,
	);
	if (college) {
		m.box(
			[WALL.x0 - 0.2, WALL.y - 0.7, 0],
			[WALL.x1 + 0.2, WALL.y - 0.02, WALL.z1 + 0.2],
			OF.wall,
		);
		m.quad(
			[WALL.x0, WALL.y, WALL.z0],
			[WALL.x1, WALL.y, WALL.z0],
			[WALL.x1, WALL.y, WALL.z1],
			[WALL.x0, WALL.y, WALL.z1],
			[0, 1, 0],
			OF.screen,
		);
	}
	return m;
};
// (The shade of it on the floor: darkest at its foot, gone so far out - how
// dark in a point's normal's first number.)
const shadeMesh = (): Mesh => {
	const m = new Mesh();
	const { x0, x1, y0, y1 } = STAGE;
	const out = 3.2;
	const ring = (d: number): [number, number][] => [
		[x0 - d, y0 - d],
		[x1 + d, y0 - d],
		[x1 + d, y1 + d],
		[x0 - d, y1 + d],
	];
	const a = ring(0).map(([x, y]) => m.at([x, y, 0.02], [0.75, 0, 0], OF.shade));
	const b = ring(out).map(([x, y]) => m.at([x, y, 0.02], [0, 0, 0], OF.shade));
	m.strip(a, b);
	return m;
};

// THE TROPHY, as it is described.
// (How far out an outline is so high up it.)
const outAt = (line: readonly [number, number][], z: number) => {
	for (let i = 0; i + 1 < line.length; i++) {
		const [ra, za] = line[i]!;
		const [rb, zb] = line[i + 1]!;
		if (z <= zb + 1e-9) {
			return ra + ((rb - ra) * Math.max(0, z - za)) / (zb - za || 1);
		}
	}
	return line.at(-1)![0];
};
const trophyMesh = (shape: TrophyShape): Mesh => {
	const m = new Mesh();
	const tipped = (p: TrophyPart, from: number) => {
		if (!p.tip) {
			return;
		}
		const a = (p.tip * Math.PI) / 180;
		const c = Math.cos(a);
		const s = Math.sin(a);
		const foot = p.kind === "ball" ? p.at![0] - p.r! : p.line![0]![1];
		for (let i = from; i < m.pts.length; i += FLOATS) {
			const z = m.pts[i + 2]! - foot;
			const y = m.pts[i + 1]!;
			m.pts[i + 1] = y * c + z * s;
			m.pts[i + 2] = foot - y * s + z * c;
			const nz = m.pts[i + 5]!;
			const ny = m.pts[i + 4]!;
			m.pts[i + 4] = ny * c + nz * s;
			m.pts[i + 5] = -ny * s + nz * c;
		}
	};
	// (Its top on a slant, more of it the higher up it.)
	const slanted = (p: TrophyPart, from: number) => {
		if (!p.slant || !p.line) {
			return;
		}
		const k = Math.tan((p.slant * Math.PI) / 180);
		const foot = p.line[0]![1];
		const high = Math.max(...p.line.map(([, z]) => z)) - foot || 1;
		for (let i = from; i < m.pts.length; i += FLOATS) {
			const u = Math.max(0, m.pts[i + 2]! - foot) / high;
			m.pts[i + 2]! += k * m.pts[i]! * u * u;
		}
	};
	for (const p of shape.parts) {
		const from = m.pts.length;
		const of = OF[p.of];
		if (p.kind === "round") {
			m.turned(p.line!, of, 40);
		} else if (p.kind === "square") {
			// (A square of the same half-width, its corners rounded.)
			const pw = 2 + 10 * (1 - Math.min(1, (p.corner ?? 0) * 4));
			m.turned(p.line!, of, 64, (t) => {
				const c = Math.abs(Math.cos(t));
				const s = Math.abs(Math.sin(t));
				const k = (c ** pw + s ** pw) ** (-1 / pw);
				const nx = Math.sign(Math.cos(t)) * (c * k) ** (pw - 1);
				const ny = Math.sign(Math.sin(t)) * (s * k) ** (pw - 1);
				return { k, n: Math.atan2(ny, nx) };
			});
		} else if (p.kind === "net") {
			const line = p.line!;
			const z0 = line[0]![1];
			const z1 = line.at(-1)![1];
			const rAt = (z: number) => outAt(line, z);
			const wires = Math.round(p.wires ?? 8);
			const rings = Math.round(p.rings ?? 5);
			const steps = rings * 5;
			// (All the way round, or only so far round each way from the front.)
			const span = ((p.front ?? 180) / 180) * Math.PI;
			const whole = p.front === undefined;
			for (let k = 0; k < wires; k++) {
				for (const way of [1, -1]) {
					const path: V[] = [];
					for (let i = 0; i <= steps; i++) {
						const u = i / steps;
						const z = z0 + (z1 - z0) * u;
						// (In and out to the cord beside it, not round and round.)
						const zig = Math.abs((((u * rings) / 2) % 1) * 2 - 1) - 0.5;
						const at = k + 0.5 + 0.5 * way * zig * 2 * 0.96;
						const a = whole
							? (at / wires) * Math.PI * 2
							: Math.PI / 2 + ((at / wires) * 2 - 1) * span;
						const r = rAt(z) + (p.thick ?? 0.012) * 0.4;
						path.push([Math.cos(a) * r, Math.sin(a) * r, z]);
					}
					m.bar(path, p.thick ?? 0.012, of, 5);
				}
			}
		} else if (p.kind === "cord") {
			const thick = p.thick ?? 0.012;
			const path: V[] = [];
			const at = p.path!;
			for (let i = 0; i + 1 < at.length; i++) {
				// (Round it, not through it.)
				for (let n = i === 0 ? 0 : 1; n <= 6; n++) {
					const deg = at[i]![0] + ((at[i + 1]![0] - at[i]![0]) * n) / 6;
					// (Rounded over at each point of it, as a cord hangs.)
					const u = n / 6;
					const z =
						at[i]![1] + (at[i + 1]![1] - at[i]![1]) * u * u * (3 - 2 * u);
					const a = Math.PI / 2 - (deg * Math.PI) / 180;
					const r = outAt(p.line!, z);
					path.push([Math.cos(a) * r, Math.sin(a) * r, z]);
				}
			}
			m.bar(path, thick, of, 6);
		} else {
			const r = p.r!;
			const [z, y, x = 0] = p.at!;
			const n = 22;
			const line: [number, number][] = [];
			for (let i = 0; i <= n; i++) {
				const a = -Math.PI / 2 + (Math.PI * i) / n;
				line.push([Math.max(0, Math.cos(a) * r), z + Math.sin(a) * r]);
			}
			m.turned(line, of, 36);
			// (Its seams: a ring round it each way, and one round each side.)
			const seams: V[][] = [];
			const ring = (f: (t: number) => V) => {
				const path: V[] = [];
				for (let k = 0; k < 36; k++) {
					const q = f((k / 36) * Math.PI * 2);
					const u = unit(q);
					path.push([u[0] * r, u[1] * r, z + u[2] * r]);
				}
				seams.push(path);
			};
			ring((t) => [Math.cos(t), Math.sin(t), 0.25 * Math.cos(t)]);
			ring((t) => [0, Math.cos(t), Math.sin(t)]);
			for (const s of [-1, 1]) {
				ring((t) => [
					s * (0.62 + 0.22 * Math.cos(2 * t)),
					Math.cos(t),
					Math.sin(t),
				]);
			}
			for (const path of seams) {
				m.bar(path, r * 0.017, OF.seam, 4, true);
			}
			for (let i = from; i < m.pts.length; i += FLOATS) {
				m.pts[i]! += x;
				m.pts[i + 1]! += y;
			}
		}
		slanted(p, from);
		tipped(p, from);
	}
	return m;
};

const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in float aOf;
uniform mat4 uM;
uniform vec3 uO;
uniform vec3 uX;
uniform vec3 uY;
uniform vec3 uZ;
out vec3 vW;
out vec3 vN;
out vec3 vP;
flat out int vOf;
void main() {
	vec3 w = uO + uX * aPos.x + uY * aPos.y + uZ * aPos.z;
	vW = w;
	vP = aPos;
	vN = uX * aNor.x + uY * aNor.y + uZ * aNor.z;
	vOf = int(aOf + 0.5);
	gl_Position = uM * vec4(w, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vW;
in vec3 vN;
in vec3 vP;
flat in int vOf;
uniform vec3 uEye;
uniform sampler2D uPic;
uniform vec4 uWall;
uniform vec3 uTeam;
out vec4 oCol;
// The building as a mirror up there sees it: the dark of it, the rows of
// lights over the floor, the lit stage under it and the people round it.
vec3 house(vec3 d) {
	float up = d.z;
	vec3 c = mix(vec3(0.05, 0.045, 0.05), vec3(0.10, 0.10, 0.13), smoothstep(-0.1, 0.5, up));
	// (The crowd: flecks, the team's color through them.)
	float a = atan(d.y, d.x);
	float band = smoothstep(-0.12, 0.0, up) * (1.0 - smoothstep(0.22, 0.5, up));
	float f = fract(sin(dot(floor(vec2(a * 22.0, up * 26.0)), vec2(12.99, 78.23))) * 43758.5);
	c += band * (0.10 + 0.25 * f * f) * mix(vec3(0.9, 0.8, 0.7), uTeam, 0.35);
	// (The lights: two rows of them each side, soft at their edges.)
	float rows = smoothstep(0.50, 0.58, up) * (1.0 - smoothstep(0.64, 0.72, up));
	float lamp = smoothstep(0.25, 0.75, 0.5 + 0.5 * sin(a * 11.0));
	c += rows * lamp * vec3(2.6, 2.5, 2.3);
	c += smoothstep(0.88, 0.97, up) * vec3(1.9, 1.85, 1.75);
	// (Round it, tall and soft: the cameras' own lights and the lit ways in
	// between the dark of the stands - what runs down the side of anything
	// polished.)
	float side = (1.0 - smoothstep(0.30, 0.55, up)) * smoothstep(-0.65, -0.35, up);
	float tall = smoothstep(0.45, 0.95, 0.5 + 0.5 * sin(a * 3.0 + 0.9)) + 0.6 * smoothstep(0.7, 0.98, 0.5 + 0.5 * sin(a * 7.0 + 2.1));
	c += side * tall * vec3(0.95, 0.9, 0.8);
	// (Down: the men's shirts and the floor, lit.)
	c += (1.0 - smoothstep(-0.55, -0.05, up)) * vec3(0.30, 0.22, 0.14);
	c += (1.0 - smoothstep(-0.95, -0.7, up)) * vec3(0.16, 0.12, 0.08);
	return c;
}
void main() {
	vec3 see = normalize(uEye - vW);
	vec3 n = normalize(vN);
	if (dot(n, see) < 0.0) {
		n = -n;
	}
	if (vOf == ${OF.shade}) {
		oCol = vec4(0.0, 0.0, 0.0, vN.x);
		return;
	}
	if (vOf == ${OF.screen}) {
		vec2 q = (vP.xz - uWall.xy) / (uWall.zw - uWall.xy);
		oCol = vec4(texture(uPic, vec2(q.x, 1.0 - q.y)).rgb, 1.0);
		return;
	}
	vec3 key = normalize(vec3(-0.25, 0.75, 1.1));
	float d = max(0.0, dot(n, key));
	float top = 0.5 + 0.5 * n.z;
	vec3 h = normalize(key + see);
	vec3 c;
	if (vOf == ${OF.gold} || vOf == ${OF.silver} || vOf == ${OF.seam}) {
		vec3 r = reflect(-see, n);
		float fres = pow(1.0 - max(0.0, dot(n, see)), 5.0);
		vec3 f0 = vOf == ${OF.silver} ? vec3(0.93, 0.9, 0.84) : vOf == ${OF.seam} ? vec3(0.42, 0.28, 0.1) : vec3(1.0, 0.77, 0.38);
		vec3 f = mix(f0, vec3(1.0), fres * 0.7);
		c = f * (house(r) * 0.95 + 0.17 + 0.25 * d) + f0 * pow(max(0.0, dot(n, h)), 90.0) * 1.6;
		c = c / (1.0 + 0.22 * c);
	} else if (vOf == ${OF.rail}) {
		c = vec3(0.30, 0.31, 0.33) * (0.35 + 0.9 * d) + 0.35 * pow(max(0.0, dot(n, h)), 40.0);
	} else if (vOf == ${OF.wood}) {
		float g = sin(vP.x * 60.0 + sin(vP.y * 13.0 + vP.z * 7.0) * 2.0);
		c = vec3(0.30, 0.16, 0.08) * (0.9 + 0.12 * g) * (0.4 + 0.95 * d) + 0.12 * pow(max(0.0, dot(n, h)), 30.0);
	} else if (vOf == ${OF.dark}) {
		vec3 r = reflect(-see, n);
		c = vec3(0.045, 0.042, 0.045) * (0.6 + d) + house(r) * 0.10;
	} else {
		vec3 k = vOf == ${OF.deck} ? vec3(0.13, 0.13, 0.14) : vOf == ${OF.skirt} ? vec3(0.055, 0.055, 0.062) : vOf == ${OF.wall} ? vec3(0.03) : vec3(0.05, 0.05, 0.056);
		float low = vOf == ${OF.skirt} ? 0.55 + 0.45 * clamp(vP.z / 2.4, 0.0, 1.0) : 1.0;
		c = k * (0.45 + 0.35 * top + 1.0 * d) * low;
		if (vOf == ${OF.stand}) {
			c += 0.10 * pow(max(0.0, dot(n, h)), 24.0);
		}
	}
	oCol = vec4(clamp(c, 0.0, 1.0), 1.0);
}`;
// THE HOUSE LIGHTS DOWN, over all that is drawn so far.
const DIM_VERT = `#version 300 es
precision highp float;
out vec2 vQ;
void main() {
	vQ = vec2(gl_VertexID & 1, gl_VertexID >> 1) * 2.0 - 1.0;
	gl_Position = vec4(vQ, 0.0, 1.0);
}`;
const DIM_FRAG = `#version 300 es
precision mediump float;
in vec2 vQ;
uniform vec4 uAt;
uniform float uBy;
out vec4 oCol;
void main() {
	float d = length((vQ - uAt.xy) / uAt.zw);
	float k = uBy * mix(0.30, 0.74, smoothstep(0.35, 1.5, d));
	oCol = vec4(vec3(0.012, 0.012, 0.03) * k, k);
}`;

type Part = { vao: WebGLVertexArrayObject; n: number };
type Card = {
	prog: () => Prog | null | undefined;
	dim: () => Prog | null | undefined;
	flat: WebGLVertexArrayObject;
	stage?: Part & { college: boolean };
	shade?: Part;
	trophy?: Part & { of: TrophyShape };
	pic?: { tex: WebGLTexture; of: object };
};
const LOCS = ["aPos", "aNor", "aOf"];
const cards = new WeakMap<WebGL2RenderingContext, Card>();
const put = (gl: WebGL2RenderingContext, m: Mesh): Part => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const pts = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, pts);
	gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(m.pts), gl.STATIC_DRAW);
	for (const [k, size, at] of [
		[0, 3, 0],
		[1, 3, 12],
		[2, 1, 24],
	] as const) {
		gl.enableVertexAttribArray(k);
		gl.vertexAttribPointer(k, size, gl.FLOAT, false, FLOATS * 4, at);
	}
	const idx = gl.createBuffer();
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, idx);
	gl.bufferData(
		gl.ELEMENT_ARRAY_BUFFER,
		new Uint16Array(m.idx),
		gl.STATIC_DRAW,
	);
	gl.bindVertexArray(null);
	return { vao, n: m.idx.length };
};

export type TitleSet = {
	college: boolean;
	trophy: TrophyShape;
	// Where it is: its foot, and its own across, ahead and up.
	at?: { o: V; x: V; y: V; z: V };
	// A college one's wall: what is on it.
	wall?: HTMLCanvasElement | OffscreenCanvas;
	team: readonly [number, number, number];
	// How far the house lights are down.
	down: number;
	// (Not to be drawn yet: got ready.)
	ahead?: true;
};
// All of it ready on this card, or on its way (asked for ahead).
export const titleSetReady = (
	gl: WebGL2RenderingContext,
	s: TitleSet,
): boolean => {
	let c = cards.get(gl);
	if (!c) {
		c = {
			prog: compileSoon(gl, VERT, FRAG, LOCS),
			dim: compileSoon(gl, DIM_VERT, DIM_FRAG),
			flat: gl.createVertexArray(),
		};
		cards.set(gl, c);
	}
	if (!c.prog() || !c.dim()) {
		return false;
	}
	// (A piece of it a frame, while it is not wanted yet.)
	if (!c.stage || c.stage.college !== s.college) {
		c.stage = { ...put(gl, stageMesh(s.college)), college: s.college };
		c.shade = put(gl, shadeMesh());
		if (s.ahead) {
			return false;
		}
	}
	if (!c.trophy || c.trophy.of !== s.trophy) {
		c.trophy = { ...put(gl, trophyMesh(s.trophy)), of: s.trophy };
	}
	return true;
};

// The house lights down over what is drawn so far, and the stage on it.
export const titleStageDraw = (
	gl: WebGL2RenderingContext,
	s: TitleSet,
	m: Float32Array,
	eye: { x: number; y: number; z: number },
	// (Only so much of it - see Frame.titleParts.)
	parts: { house?: true; stage?: true } = { house: true, stage: true },
) => {
	const c = cards.get(gl);
	const prog = c?.prog();
	const dim = c?.dim();
	if (!c?.stage || !prog || !dim) {
		return;
	}
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.disable(gl.CULL_FACE);
	if (s.down > 0 && parts.house) {
		gl.disable(gl.DEPTH_TEST);
		gl.bindVertexArray(c.flat);
		gl.useProgram(dim.p);
		// (Where the stage is on the picture, and how big it is there.)
		const to = (x: number, y: number, z: number) => {
			const w = m[3]! * x + m[7]! * y + m[11]! * z + m[15]!;
			return w > 1
				? ([
						(m[0]! * x + m[4]! * y + m[8]! * z + m[12]!) / w,
						(m[1]! * x + m[5]! * y + m[9]! * z + m[13]!) / w,
					] as const)
				: undefined;
		};
		const mid = to((STAGE.x0 + STAGE.x1) / 2, (STAGE.y0 + STAGE.y1) / 2, 4);
		const end = to(STAGE.x1, (STAGE.y0 + STAGE.y1) / 2, 4);
		const r = mid && end ? Math.max(0.25, Math.abs(end[0] - mid[0])) : 1;
		gl.uniform4f(
			dim.u("uAt"),
			mid?.[0] ?? 0,
			mid?.[1] ?? 0,
			r * 1.25,
			Math.max(0.35, r * 1.05),
		);
		gl.uniform1f(dim.u("uBy"), s.down);
		gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
		gl.enable(gl.DEPTH_TEST);
	}
	if (!parts.stage) {
		gl.bindVertexArray(null);
		return;
	}
	const { u } = prog;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uM"), false, m);
	gl.uniform3f(u("uEye"), eye.x, eye.y, eye.z);
	gl.uniform3f(u("uTeam"), s.team[0], s.team[1], s.team[2]);
	gl.uniform4f(u("uWall"), WALL.x0, WALL.z0, WALL.x1, WALL.z1);
	gl.uniform3f(u("uO"), 0, 0, 0);
	gl.uniform3f(u("uX"), 1, 0, 0);
	gl.uniform3f(u("uY"), 0, 1, 0);
	gl.uniform3f(u("uZ"), 0, 0, 1);
	gl.uniform1i(u("uPic"), 0);
	if (s.wall) {
		gl.activeTexture(gl.TEXTURE0);
		if (c.pic?.of !== s.wall) {
			const tex = c.pic?.tex ?? gl.createTexture();
			gl.bindTexture(gl.TEXTURE_2D, tex);
			gl.texImage2D(
				gl.TEXTURE_2D,
				0,
				gl.RGBA,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				s.wall,
			);
			gl.generateMipmap(gl.TEXTURE_2D);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_MIN_FILTER,
				gl.LINEAR_MIPMAP_LINEAR,
			);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
			c.pic = { tex, of: s.wall };
		} else {
			gl.bindTexture(gl.TEXTURE_2D, c.pic.tex);
		}
	}
	gl.depthFunc(gl.LEQUAL);
	if (c.shade) {
		gl.depthMask(false);
		gl.bindVertexArray(c.shade.vao);
		gl.drawElements(gl.TRIANGLES, c.shade.n, gl.UNSIGNED_SHORT, 0);
	}
	gl.disable(gl.BLEND);
	gl.depthMask(true);
	gl.bindVertexArray(c.stage.vao);
	gl.drawElements(gl.TRIANGLES, c.stage.n, gl.UNSIGNED_SHORT, 0);
	gl.bindVertexArray(null);
};
// The trophy, wherever it is.
export const trophyDraw = (
	gl: WebGL2RenderingContext,
	s: TitleSet,
	m: Float32Array,
	eye: { x: number; y: number; z: number },
) => {
	const c = cards.get(gl);
	const prog = c?.prog();
	if (!c?.trophy || !prog || !s.at) {
		return;
	}
	const { u } = prog;
	const { o, x, y, z } = s.at;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uM"), false, m);
	gl.uniform3f(u("uEye"), eye.x, eye.y, eye.z);
	gl.uniform3f(u("uTeam"), s.team[0], s.team[1], s.team[2]);
	gl.uniform3f(u("uO"), ...o);
	gl.uniform3f(u("uX"), ...x);
	gl.uniform3f(u("uY"), ...y);
	gl.uniform3f(u("uZ"), ...z);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.bindVertexArray(c.trophy.vao);
	gl.drawElements(gl.TRIANGLES, c.trophy.n, gl.UNSIGNED_SHORT, 0);
	gl.bindVertexArray(null);
};
