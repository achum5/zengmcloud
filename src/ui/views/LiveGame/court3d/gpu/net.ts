import { BUILDING_LIT } from "../lamps.ts";
import { REAL_CLOTH, REAL_LIT } from "../meshGl.ts";
import { compileSoon, type Prog } from "./gl.ts";

// THE NETS BUILT IN BLENDER (see tools/court3d-arena/net.py), drawn by the
// card under the rims built with the baskets (see props.ts): each point of
// its cords on two of its knots - the knots where the game has them this
// moment (see netShape.ts netKnots), the cords between them as thick as
// they are, wherever that puts them - lit as the men are (its own shade
// from the rest of it and the rim, baked).

export type Net = {
	cols: number;
	rows: number;
	// The knots at rest (x, y, z, feet round the middle of the rim).
	knots: Float32Array;
	points: number;
	unit: number;
	// The points as the file has them (see net.py), and the triangles.
	data: Uint8Array;
	index: Uint16Array;
};

const STRIDE = 16;
export const parseNet = (buf: ArrayBuffer): Net => {
	const v = new DataView(buf);
	const magic = String.fromCharCode(
		v.getUint8(0),
		v.getUint8(1),
		v.getUint8(2),
	);
	if (magic !== "NET" || v.getUint32(4, true) !== 1) {
		throw new Error("not a net");
	}
	const knots = v.getUint32(8, true);
	const points = v.getUint32(12, true);
	const indices = v.getUint32(16, true);
	const cols = v.getUint32(20, true);
	const rows = v.getUint32(24, true);
	const unit = v.getFloat32(28, true);
	let at = 32;
	const k = new Float32Array(buf.slice(at, at + knots * 12));
	at += knots * 12;
	const data = new Uint8Array(buf.slice(at, at + points * STRIDE));
	at += points * STRIDE;
	const index = new Uint16Array(buf.slice(at, at + indices * 2));
	if (knots !== cols * (rows + 1) || index.length !== indices) {
		throw new Error("a net cut short");
	}
	return { cols, rows, knots: k, points, unit, data, index };
};

// THE NET FAR OFF, each cord of it flat to the camera (see VERT uFlat): a cord
// thinner than it may be on the picture is a line of one width there whatever
// its shape, and all of them round, their knots tied, were 3,200 faces of a
// net a thumbnail wide - 288 so. In the same points as the rest of it: four to
// a cord, how thick it is (feet, half) where they have which way out they are.
export const flatNet = (net: Net): Pick<Net, "data" | "index" | "points"> => {
	const v = new DataView(
		net.data.buffer,
		net.data.byteOffset,
		net.data.byteLength,
	);
	const cords = new Map<
		string,
		{ a: number; b: number; light: number; thick: number; n: number }
	>();
	for (let i = 0; i < net.points; i++) {
		const o = i * STRIDE;
		const a = v.getUint16(o, true);
		const b = v.getUint16(o + 2, true);
		if (a === b) {
			continue;
		}
		const key = `${a} ${b}`;
		const c = cords.get(key) ?? { a, b, light: 0, thick: 0, n: 0 };
		c.light += v.getUint8(o + 5);
		c.thick += Math.hypot(v.getInt16(o + 8, true), v.getInt16(o + 10, true));
		c.n += 1;
		cords.set(key, c);
	}
	const data = new Uint8Array(cords.size * 4 * STRIDE);
	const index = new Uint16Array(cords.size * 6);
	const out = new DataView(data.buffer);
	let k = 0;
	for (const { a, b, light, thick, n } of cords.values()) {
		for (let c = 0; c < 4; c++) {
			const o = (k * 4 + c) * STRIDE;
			out.setUint16(o, a, true);
			out.setUint16(o + 2, b, true);
			out.setUint8(o + 4, c < 2 ? 0 : 255);
			out.setUint8(o + 5, Math.round(light / n));
			out.setInt16(o + 6, Math.round(thick / n) * (c % 2 ? 1 : -1), true);
		}
		index.set(
			[0, 1, 2, 2, 1, 3].map((c) => k * 4 + c),
			k * 6,
		);
		k += 1;
	}
	return { data, index, points: k * 4 };
};

// (Fetched once a visit: bump v when net.py's export is run again.)
const FILE = { name: "net", v: 1 };
const RETRY_MS = 30_000;
let loaded: Net | undefined;
let loading = false;
let failed: number | undefined;
const loadNet = (): Net | undefined => {
	if (
		!loaded &&
		!loading &&
		(failed === undefined || performance.now() - failed > RETRY_MS)
	) {
		loading = true;
		void (async () => {
			try {
				const r = await fetch(`/img/arena/${FILE.name}.bin?v=${FILE.v}`);
				if (!r.ok) {
					throw new Error("none");
				}
				loaded = parseNet(await r.arrayBuffer());
			} catch {
				failed = performance.now();
			}
			loading = false;
		})();
	}
	return loaded;
};
// (Asked for, before there is a card for it.)
export const netFetch = () => {
	loadNet();
};

// Each cord as thin as it is - but never thinner on the picture than
// CORD_MIN_CSS (CSS px: about as much to the eye on a phone as on a desktop;
// never under a pixel - see netDraw `minPx`), the thinner it really is the
// less of it showing, though more than its share, as a camera's picture has
// a net far off - a pale haze: a cord a third as thick as that about half as
// strong (CORD_INK).
export const CORD_MIN_CSS = 0.45;
const CORD_INK = 0.6;
// The cord's color (sRGB, 0-255).
const CORD = [246, 246, 243];
export const MAX_KNOTS = 96;

const VERT = `#version 300 es
precision highp float;
in uvec2 aK;
in vec2 aFa;
in vec3 aOff;
in vec3 aNor;
uniform mat4 uM;
uniform vec3 uK[${MAX_KNOTS * 2}];
uniform vec3 uC[2];
uniform int uKnots;
uniform float uUnit;
uniform vec2 uView;
uniform float uMinPx;
// Each cord flat to the camera, as wide as uMinPx (see flatNet): the way to
// the camera, then, and its right.
uniform int uFlat;
uniform vec3 uToward;
uniform vec3 uRight;
out vec3 vN;
out float vLight;
out float vCover;
void main() {
	int side = gl_InstanceID;
	int a = int(aK.x) + side * uKnots;
	int b = int(aK.y) + side * uKnots;
	vec3 ka = uK[a];
	vec3 kb = uK[b];
	float f = aFa.x;
	vec3 c = mix(ka, kb, f);
	if (uFlat == 1) {
		float thick = abs(aOff.x) * uUnit;
		vec4 at = uM * vec4(c, 1.0);
		vec4 out1 = uM * vec4(c + uRight * thick, 1.0);
		vec4 a4 = uM * vec4(ka, 1.0);
		vec4 b4 = uM * vec4(kb, 1.0);
		float half1 = length((out1.xy / out1.w - at.xy / at.w) * uView * 0.5);
		float half2 = max(half1, uMinPx * 0.5);
		vec2 along = (b4.xy / b4.w - a4.xy / a4.w) * uView;
		float l = length(along);
		vec2 side1 = l > 1e-4 ? vec2(-along.y, along.x) / l : vec2(1.0, 0.0);
		vCover = pow(half1 / half2, ${CORD_INK.toFixed(2)});
		vN = uToward;
		vLight = aFa.y;
		gl_Position = vec4(
			at.xy + side1 * sign(aOff.x) * half2 * 2.0 / uView * at.w, at.zw);
		return;
	}
	// (Its frame, as net.py made it: along the cord - down, at a knot -
	// across it, out of the net.)
	vec3 d = a == b ? vec3(0.0, 0.0, -1.0) : normalize(kb - ka);
	vec3 e = vec3(c.xy - uC[side].xy, 0.0);
	e = length(e) > 1e-5 ? normalize(e) : vec3(1.0, 0.0, 0.0);
	vec3 n1 = normalize(cross(e, d));
	vec3 n2 = cross(d, n1);
	vec3 o = aOff * uUnit;
	vec3 off = d * o.x + n1 * o.y + n2 * o.z;
	vec3 p = c + off;
	// (Too thin on the picture: as thick as uMinPx, the less of it showing.)
	vec4 cc = uM * vec4(c, 1.0);
	vec4 pc = uM * vec4(p, 1.0);
	float px = length((pc.xy / pc.w - cc.xy / cc.w) * uView * 0.5);
	float grow = px > 1e-4 ? max(1.0, uMinPx * 0.5 / px) : 1.0;
	vCover = pow(1.0 / grow, ${CORD_INK.toFixed(2)});
	p = c + off * grow;
	vN = d * aNor.x + n1 * aNor.y + n2 * aNor.z;
	vLight = aFa.y;
	gl_Position = uM * vec4(p, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in float vLight;
in float vCover;
uniform vec3 uToward;
uniform vec3 uRight;
uniform vec3 uTint;
out vec4 oCol;
${REAL_LIT}
void main() {
	vec3 n = normalize(vN);
	if (dot(n, uToward) < -0.2) {
		n = -n;
	}
	vec3 c = realLit(
		vec3(${CORD.map((v) => v.toFixed(1)).join(", ")}),
		n,
		uToward,
		uRight,
		vec3(0.0, 0.0, 1.0),
		${REAL_CLOTH},
		vec2(mix(0.45, 1.0, vLight), mix(0.65, 1.0, vLight))
	) / 255.0;
	float a = clamp(vCover, 0.0, 1.0);
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint * a, a);
}`;
const LOCS = ["aK", "aFa", "aOff", "aNor"];

export type NetGl = {
	prog: Prog;
	net: Net;
	vao: WebGLVertexArrayObject;
	// (And far off, each cord flat: see flatNet.)
	flat: { vao: WebGLVertexArrayObject; count: number };
	// The knots of both, where they are this frame.
	knots: Float32Array;
	lost: boolean;
};

const start = (gl: WebGL2RenderingContext, net: Net, prog: Prog): NetGl => {
	const onto = ({ data, index }: Pick<Net, "data" | "index">) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const pts = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, pts);
		gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
		gl.enableVertexAttribArray(0);
		gl.vertexAttribIPointer(0, 2, gl.UNSIGNED_SHORT, STRIDE, 0);
		gl.enableVertexAttribArray(1);
		gl.vertexAttribPointer(1, 2, gl.UNSIGNED_BYTE, true, STRIDE, 4);
		gl.enableVertexAttribArray(2);
		gl.vertexAttribPointer(2, 3, gl.SHORT, false, STRIDE, 6);
		gl.enableVertexAttribArray(3);
		gl.vertexAttribPointer(3, 3, gl.BYTE, true, STRIDE, 12);
		const idx = gl.createBuffer();
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, idx);
		gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, index, gl.STATIC_DRAW);
		gl.bindVertexArray(null);
		return vao;
	};
	const flat = flatNet(net);
	const g: NetGl = {
		prog,
		net,
		vao: onto(net),
		flat: { vao: onto(flat), count: flat.index.length },
		knots: new Float32Array(net.knots.length * 2),
		lost: false,
	};
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		g.lost = true;
	});
	return g;
};

const cards = new WeakMap<
	WebGL2RenderingContext,
	{ prog: () => Prog | null | undefined; g?: NetGl | null }
>();

// The nets ready to be drawn on this card, or not yet (fetched the first
// time asked for; undefined meanwhile, or where they can't be).
export const netReady = (gl: WebGL2RenderingContext): NetGl | undefined => {
	let c = cards.get(gl);
	if (!c) {
		c = { prog: compileSoon(gl, VERT, FRAG, LOCS) };
		cards.set(gl, c);
	}
	if (c.g === undefined) {
		const net = loadNet();
		if (!net) {
			return undefined;
		}
		const prog = c.prog();
		if (prog === undefined) {
			return undefined;
		}
		try {
			c.g =
				prog && net.knots.length / 3 <= MAX_KNOTS ? start(gl, net, prog) : null;
		} catch {
			c.g = null;
		}
		// (Drawn from the next frame on, not in the one that sent it.)
		return undefined;
	}
	return c.g && !c.g.lost ? c.g : undefined;
};

// (How thick a cord is, across: feet. As thick on the picture as it may be
// thin, or near it, it is drawn round.)
export const CORD_THICK = 0.022;
const FLAT_UNDER = 0.8;

// DRAWN: the nets in sight, solid where their cords are thick enough on the picture
// (the thinner, the fainter), written so what is drawn after goes behind
// what of them is in front of it. `knots` each net's where they are (see
// netShape.ts), `rims` the middle of each rim; `toward` the way to the
// camera across the floor, `right` the camera's right; `view` the picture's
// size (px), `minPx` how thin a cord may be on it (px: see CORD_MIN_CSS);
// `tint` a room's light on them.
export const netDraw = (
	gl: WebGL2RenderingContext,
	g: NetGl,
	m: Float32Array,
	knots: readonly Float32Array[],
	rims: readonly (readonly number[])[],
	toward: readonly [number, number, number],
	right: readonly [number, number, number],
	view: readonly [number, number],
	minPx: number,
	tint: readonly number[],
) => {
	const n = g.net.knots.length;
	for (const [k, at] of knots.entries()) {
		g.knots.set(at.subarray(0, n), k * n);
	}
	const { prog } = g;
	const u = prog.u;
	const least = Math.max(0.9, minPx);
	// (How many pixels a foot is at each rim: across, by the camera's right.)
	const pxFt = rims.map((at) => {
		const on = (d: number) => {
			const [x, y, z] = [0, 1, 2].map((k) => at[k]! + right[k]! * d) as [
				number,
				number,
				number,
			];
			const w = m[3]! * x + m[7]! * y + m[11]! * z + m[15]!;
			return w > 0.1
				? ((m[0]! * x + m[4]! * y + m[8]! * z + m[12]!) / w) * (view[0] / 2)
				: Infinity;
		};
		return Math.abs(on(0.5) - on(-0.5));
	});
	const flat = pxFt.every((px) => px * CORD_THICK < least * FLAT_UNDER);
	gl.useProgram(prog.p);
	gl.bindVertexArray(flat ? g.flat.vao : g.vao);
	gl.uniform1i(u("uFlat"), flat ? 1 : 0);
	gl.uniformMatrix4fv(u("uM"), false, m);
	gl.uniform3fv(u("uK"), g.knots);
	gl.uniform3fv(u("uC"), rims.flat());
	gl.uniform1i(u("uKnots"), n / 3);
	gl.uniform1f(u("uUnit"), g.net.unit);
	gl.uniform2f(u("uView"), view[0], view[1]);
	gl.uniform1f(u("uMinPx"), least);
	gl.uniform3f(u("uToward"), toward[0], toward[1], toward[2]);
	gl.uniform3f(u("uRight"), right[0], right[1], right[2]);
	gl.uniform4fv(u("uLamps"), BUILDING_LIT);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.CULL_FACE);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.depthMask(true);
	gl.drawElementsInstanced(
		gl.TRIANGLES,
		flat ? g.flat.count : g.net.index.length,
		gl.UNSIGNED_SHORT,
		0,
		knots.length,
	);
	gl.disable(gl.BLEND);
	gl.bindVertexArray(null);
};
