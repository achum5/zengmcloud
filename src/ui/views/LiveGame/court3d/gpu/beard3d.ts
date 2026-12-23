import {
	BEARD_POINT,
	beardStyle,
	BROW,
	BROWS_ID,
	type HeadBeard,
} from "../beard3d.ts";
import { RIG_GLSL, rigAtRest } from "../faceRig.ts";
import { FACE_UNITS_UNIT } from "./faceGl.ts";
import type { HeadDeep } from "../headGeo.ts";
import { REAL_HAIR, REAL_LEATHER, REAL_LIT } from "../meshGl.ts";
import { attrib, buffer, compileSoon, type Prog } from "./gl.ts";
import {
	ownBind,
	ownBlock,
	ownInt,
	ownOne,
	ownPut,
	ownRows,
	ownSend,
	type OwnRows,
} from "./ownBlock.ts";
import type { HeadDrawn } from "./heads3d.ts";

// HIS BEARD ON THE GRAPHICS CARD (see beard3d.ts): real hair grown out of
// his own skin, on his head's own mesh where it grows - turned, moved and
// lit as his head is (see heads3d.ts headPose, meshGl.ts realLit).
//
// IN LAYERS (fur shells - Lengyel, Praun, Finkelstein, Hoppe 2001), as his
// hair is (see hair3d.ts): his skin there drawn again and again, each a
// little further out, each with fewer of the hairs reaching so far - so
// it stands off his face as thick as it grows, has a soft edge against
// what is behind it and its own little shadows, and lies down his face as
// a beard does, its hairs leaning the way they grow (down his cheeks and
// chin, back under his jaw); a long one's layers hang lower and lower off
// his chin.
// (From so far down his face to so far - faces.js units from its middle -
// up his sideburns, it is shorter and shorter: into his hair, no ledge.)
// It moves as his face does (see faceRig.ts): down with his chin, up with
// his brows.
const TOP = [10, 75] as const;
const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in vec2 aChart;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
uniform sampler2D uChart;
// Where its chart is: its corner, and one over its size (faces.js units).
uniform vec4 uChartAt;
// How far it stands off his face, how far a long one hangs below his chin
// (faces.js units); how many layers, the first drawn of these.
uniform float uLen;
uniform float uHang;
uniform int uLayers;
uniform int uFirst;
// Combed the way its chart says (its second byte: see beard3d.ts browsBuild
// - his brows), lying so far over; or a beard's, down his face.
uniform int uComb;
uniform int uCoil;
uniform float uLean;
out vec3 vN;
out vec3 vT;
out vec3 vP;
out vec2 vC;
out float vH;
out float vG;
${RIG_GLSL}
void main() {
	float h = uLayers > 1 ? float(gl_InstanceID + uFirst) / float(uLayers - 1) : 0.0;
	vec2 c = (aChart - uChartAt.xy) * uChartAt.zw;
	vec2 ch = textureLod(uChart, c, 0.0).rg;
	// (The way he faces there now, as his skin has gone: see faceRig.ts.)
	vec3 at;
	vec3 ax;
	vec3 ay;
	float turn;
	rigFrame(aPos, 1.0, at, ax, ay, turn);
	vec3 n = normalize(rigFaces(aNor, ax, ay, turn));
	// The way it grows: down his face; under his jaw, back toward his
	// throat - or as combed.
	vec3 down = vec3(0.0, 1.0, 0.0);
	vec3 t = down - n * dot(down, n);
	float tl = length(t);
	vec3 back = vec3(0.0, 0.4, -1.0);
	t = tl > 0.2 ? t / tl : normalize(back - n * dot(back, n));
	if (uComb == 1) {
		float a = (ch.g * 2.0 - 1.0) * 3.14159265;
		vec3 d = vec3(cos(a), sin(a), 0.0);
		vec3 dt = d - n * dot(d, n);
		float dl = length(dt);
		t = dl > 1e-3 ? dt / dl : t;
	}
	// (Shorter at its edges, where it thins out.)
	float len = uLen * mix(0.4, 1.0, smoothstep(0.05, 0.7, ch.r)) *
		// (Up his sideburns, shorter and shorter into his hair.)
		(uComb == 1 ? 1.0 : mix(0.3, 1.0, smoothstep(${TOP[0].toFixed(1)}, ${TOP[1].toFixed(1)}, aPos.y)));
	float hang = uComb == 1 ? 0.0 : uHang * ch.g;
	vec3 q = at + n * (${(0.7).toFixed(2)} + 0.07 * min(length(at - aPos), 12.0) + h * len) + t * (h * h * len * uLean) +
		down * (h * hang);
	vec3 p = uMid + uTurn * q;
	vG = uComb == 1 ? 0.0 : ch.g * step(1.0, uHang);
	// (Hanging, lit as the front of the mass of it is - down and out of his
	// face - not as each layer of it, edge on, would be.)
	vN = uTurn * normalize(mix(n, normalize(vec3(0.0, 0.45, 1.0)), smoothstep(0.0, 0.5, vG) * 0.85));
	vT = uTurn * t;
	// (Its hairs leaning the way they grow, layer on layer out - combed,
	// along the way they lie.)
	vP = aPos - t * (h * (len + hang) * 0.85);
	if (uCoil == 2) {
		// (Curls: each a ball of it, wherever it is, not drawn out along the
		// way it hangs.)
		vP = aPos + n * (h * len) + down * (h * hang);
	}
	if (uComb == 1) {
		vec3 p0 = aPos - t * (h * len * uLean * 0.85);
		vP = vec3(dot(p0, cross(n, t)), dot(p0, t), dot(p0, n));
	}
	vC = c;
	vH = h;
	float cs = cos(uAt.w);
	float sn = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * cs + p.y * sn,
		uAt.y + p.x * sn - p.y * cs,
		uAt.z + p.z,
		1.0
	);
}`;
const f1 = (v: number) => v.toFixed(4);
// (The noise its hairs are cut from: so many to a side, tiled.)
const NOISE = 64;
// (Curls to be seen: so many times as big as tight ones, from a gap between
// them to the middle of one so far apart in the noise they are cut from.)
const CURLS = { big: 2.4, from: 0.2, to: 0.66 };
// (His beard's edge wanders in and out so far at most, faces.js units.)
const EDGE_WOBBLE = 3;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler3D;
in vec3 vN;
in vec3 vT;
in vec3 vP;
in vec2 vC;
in float vH;
// How much of a long one's hang there is here (0 - 1).
in float vG;
uniform sampler2D uChart;
uniform sampler3D uNoise;
uniform mat3 uSee;
uniform vec3 uHair;
uniform vec3 uTint;
// Curled tight (1), in curls each to be seen (2) or lying straight (0).
uniform int uCoil;
// His brows (see VERT uComb): finer hairs, his skin between them.
uniform int uComb;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}
void main() {
	float d = texture(uChart, vC).r;
	if (d < 0.02) {
		oCol = vec4(0.0);
		return;
	}
	// (Its edge in and out a little, as a beard's is grown - not a line
	// drawn round it.)
	float wob = texture(uNoise, vP / (${NOISE}.0 * 7.0) + 0.21).r;
	// (No further than EDGE_WOBBLE: where it thins out over more of him - up
	// the side of his face - as much more or less of it was teeth.)
	float thins = length(vec2(dFdx(d), dFdy(d))) / max(length(vec2(length(dFdx(vP)), length(dFdy(vP)))), 1e-4);
	d = clamp(d + (wob - 0.5) * 2.0 * min(0.9 * d * (1.0 - d), ${f1(EDGE_WOBBLE)} * thins), 0.0, 1.0);
	// Its hairs at this layer: those that reach out so far. Straight, each
	// a long thin one down his face; curled, little knots.
	vec3 at = uCoil > 0
		? vP * vec3(1.0 / 1.1, 1.0 / 1.3, 1.0 / 1.1) * (uCoil == 2 ? ${f1(1 / CURLS.big)} : 1.0)
		: uComb == 1
			? vP * vec3(1.0 / ${f1(BROW.hair.across)}, 1.0 / ${f1(BROW.hair.along)}, 1.0 / ${f1(BROW.hair.across)})
			: vP * vec3(1.0 / 0.9, 1.0 / 3.2, 1.0 / 0.9);
	at /= ${NOISE}.0;
	float g = texture(uNoise, at).r;
	float g2 = texture(uNoise, at * 0.31 + 0.37).r;
	// (Clumped: hairs together in locks, curls in knots.)
	float strand = uCoil == 2
		? smoothstep(${f1(CURLS.from)}, ${f1(CURLS.to)}, g * 0.35 + g2 * 0.65)
		: g * 0.7 + g2 * 0.3;
	float full = smoothstep(0.04, 0.7, d);
	float a;
	if (uComb == 1) {
		// (His brows: a hair where its noise is over so much - as many as
		// it is dense - the same hair layer on layer out, lying along; his
		// skin between them.)
		float over = 1.0 - ${f1(BROW.hairs.dense)} * d;
		a = smoothstep(over, over + ${f1(BROW.hairs.soft)}, strand) *
			(vH <= 0.0 ? ${f1(BROW.hairs.root)} : ${f1(BROW.hairs.out)} * (1.0 - vH * 0.6)) *
			smoothstep(0.02, 0.3, d);
	} else if (vH <= 0.0) {
		// (At his skin, the roots of it: as dense as it is - its edge
		// ragged, hair by hair.)
		a = clamp((d - 0.2 + (strand - 0.5) * 0.55) * 2.4, 0.0, 1.0) * 0.94;
	} else {
		// (Hanging, a mass of it - only its ends thin out.)
		float reach = mix(strand * mix(0.45, 1.06, d), uCoil == 2 ? 0.4 + strand * 0.65 : 0.55 + strand * 0.5, smoothstep(0.05, 0.4, vG));
		a = smoothstep(vH - 0.12, vH + 0.03, reach) * full;
	}
	if (a < 0.02) {
		oCol = vec4(0.0);
		return;
	}
	vec3 n = normalize(vN);
	vec3 v = uSee[2];
	// (Down among it, in the shade of the rest: its roots dark, its ends in
	// the light.)
	float ao = uComb == 1
		? mix(${f1(BROW.shade[0])}, ${f1(BROW.shade[1])}, vH)
		: mix(0.38, 1.0, vH * vH * (3.0 - 2.0 * vH));
	vec3 alb = uHair * mix(0.82, 1.18, g);
	vec3 c = alb;
	if (uReal == 1) {
		c = realLit(alb * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), ${REAL_HAIR}, vec2(ao, mix(1.0, ao, 0.6))) / 255.0;
		// Its sheen along each hair (Kajiya-Kay, two of it as real hair has -
		// Marschner 2003), broken up hair by hair; curls catch it only here
		// and there.
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 K = lampWay(uLamps[0].xyz, v, uSee[0], up);
		vec3 hh = normalize(K + v);
		vec3 T = vT - n * dot(vT, n);
		float tl = length(T);
		if (tl > 1e-4) {
			T /= tl;
			float jig = (g - 0.5) * 0.6;
			float t1 = dot(normalize(T + n * (0.1 + jig)), hh);
			float t2 = dot(normalize(T - n * (0.2 - jig)), hh);
			float s1 = pow(sqrt(max(0.0, 1.0 - t1 * t1)), 80.0);
			float s2 = pow(sqrt(max(0.0, 1.0 - t2 * t2)), 20.0);
			float lit = clamp(dot(n, K) * 0.7 + 0.3, 0.0, 1.0) * ao * uLamps[2].w;
			float glint = uCoil > 0 ? smoothstep(0.55, 0.85, g) * 0.7 : 1.0;
			c += (vec3(s1) * 0.1 + sqrt(uHair) * s2 * 0.12) * lit * glint *
				(uComb == 1 ? ${f1(BROW.sheen)} : 1.0);
		}
	} else {
		c *= mix(0.6, 1.0, ao);
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint * a, a);
}`;

// HIS BRAIDS (see beard3d.ts HeadBeard `braids`): each as made in Blender
// (tools/heads/beard/braid.py), hung from his chin, posed and lit as his
// head is - its hair with a sheen along each strand of it, its bead shiny.
const BRAID_VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in vec3 aTan;
in float aKind;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
// Its top (faces.js units, in his head) and how long.
uniform vec4 uTop;
out vec3 vN;
out vec3 vT;
out vec3 vQ;
out float vKind;
${RIG_GLSL}
void main() {
	// (Its top on his chin, as his face is now.)
	vec3 q = rigged(uTop.xyz, -1.0, 1.0) + aPos * uTop.w;
	vec3 p = uMid + uTurn * q;
	vN = uTurn * aNor;
	vT = uTurn * aTan;
	vQ = aPos;
	vKind = aKind;
	float cs = cos(uAt.w);
	float sn = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * cs + p.y * sn,
		uAt.y + p.x * sn - p.y * cs,
		uAt.z + p.z,
		1.0
	);
}`;
const BRAID_FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vT;
in vec3 vQ;
in float vKind;
uniform mat3 uSee;
uniform vec3 uHair;
uniform vec3 uBead;
uniform vec3 uTint;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}
void main() {
	vec3 n = normalize(vN);
	vec3 v = uSee[2];
	if (dot(n, v) < 0.0) {
		n = -n;
	}
	bool bead = vKind > 0.5;
	// (Its hair a little lighter or darker strand by strand, across it.)
	float g = fract(sin(dot(floor(vQ * vec3(90.0, 14.0, 90.0)), vec3(12.9898, 78.233, 37.719))) * 43758.5453);
	vec3 alb = bead ? uBead : uHair * mix(0.85, 1.12, g);
	vec3 c = alb;
	if (uReal == 1) {
		c = realLit(alb * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), bead ? ${REAL_LEATHER} : ${REAL_HAIR}, vec2(1.0)) / 255.0;
		if (!bead) {
			vec3 up = vec3(0.0, 0.0, 1.0);
			vec3 K = lampWay(uLamps[0].xyz, v, uSee[0], up);
			vec3 hh = normalize(K + v);
			vec3 T = normalize(vT - n * dot(vT, n) + 1e-5);
			float t2 = dot(normalize(T - n * 0.15), hh);
			float s2 = pow(sqrt(max(0.0, 1.0 - t2 * t2)), 24.0);
			c += sqrt(uHair) * s2 * 0.14 * clamp(dot(n, K) * 0.7 + 0.3, 0.0, 1.0) * uLamps[2].w;
		}
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;
const BRAID_LOCS = ["aPos", "aNor", "aTan", "aKind"] as const;
const BRAID_POINT = 10;
type BraidGl = { vao: WebGLVertexArrayObject; n: number };
// (Its mesh, fetched once when first wanted: none yet, or none to be had.)
let braidMesh: { points: Float32Array; idx: Uint16Array } | null | undefined;
const loadBraid = () => {
	if (braidMesh !== undefined) {
		return;
	}
	braidMesh = null;
	void fetch("/img/heads/braid.bin")
		.then((r) => (r.ok ? r.arrayBuffer() : Promise.reject(new Error())))
		.then((b) => {
			const v = new DataView(b);
			if (v.getUint32(0, true) !== 0x31445242) {
				return;
			}
			const n = v.getUint32(4, true);
			const m = v.getUint32(8, true);
			braidMesh = {
				points: new Float32Array(b, 12, n * BRAID_POINT),
				idx: new Uint16Array(
					b.slice(12 + n * BRAID_POINT * 4, 12 + n * BRAID_POINT * 4 + m * 2),
				),
			};
		})
		.catch(() => {});
};

// So many layers, near to far (see heads3d.ts headLod): far off, two; a
// long one more, as far again as it hangs (one, a head a few pixels
// across). His brows, short hair, fewer: one, at his skin, so far off.
const LAYERS = [12, 7, 3, 2] as const;
const BROW_LAYERS = [7, 4, 2, 1] as const;
const LONG_FAR = [3, 3, 3, 1] as const;
const LONG = 26;
const LONG_MOST = 16;
const UNIT = 0;
const NOISE_UNIT = 2;
const LOCS = ["aPos", "aNor", "aChart"] as const;

type Made = {
	vaos: { vao: WebGLVertexArrayObject; n: number }[];
	bufs: WebGLBuffer[];
	chart: WebGLTexture;
};
export type BeardsGl = {
	prog: () => Prog | null | undefined;
	// (Each head's own of what his beard and brows are drawn by, a block
	// each - see BEARD_OWN: once its program is made.)
	own?: OwnRows;
	braidProg: () => Prog | null | undefined;
	braid?: BraidGl;
	made: Map<HeadBeard, Made>;
	noise: WebGLTexture | null;
};

// The noise its hairs are cut from: each point its own (tiled; blurred to
// grey far off, so a beard far off is smooth, not sparkling).
export const noiseOnto = (gl: WebGL2RenderingContext) => {
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + NOISE_UNIT);
	gl.bindTexture(gl.TEXTURE_3D, t);
	const n = NOISE;
	const d = new Uint8Array(n * n * n);
	let x = 0x2545f491;
	for (let i = 0; i < d.length; i++) {
		x ^= x << 13;
		x ^= x >>> 17;
		x ^= x << 5;
		d[i] = (x >>> 0) & 255;
	}
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.texImage3D(
		gl.TEXTURE_3D,
		0,
		gl.R8,
		n,
		n,
		n,
		0,
		gl.RED,
		gl.UNSIGNED_BYTE,
		d,
	);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 4);
	gl.generateMipmap(gl.TEXTURE_3D);
	gl.texParameteri(
		gl.TEXTURE_3D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_3D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	for (const w of [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T, gl.TEXTURE_WRAP_R]) {
		gl.texParameteri(gl.TEXTURE_3D, w, gl.REPEAT);
	}
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	return t;
};

// (What is each head's own of what his beard and brows are drawn by: see
// heads3d.ts HEAD_OWN.)
const BEARD_OWN = [
	"uAt",
	"uMid",
	"uTurn",
	"uChartAt",
	"uLen",
	"uHang",
	"uLayers",
	"uComb",
	"uLean",
	"uRig",
	"uSee",
	"uLamps",
	"uHair",
	"uCoil",
] as const;
const BEARD_BINDING = 4;
const BEARD_BLOCK = ownBlock("Beard", BEARD_OWN, [VERT, FRAG]);
export const beardsOnto = (gl: WebGL2RenderingContext): BeardsGl => ({
	prog: compileSoon(gl, BEARD_BLOCK.srcs[0]!, BEARD_BLOCK.srcs[1]!, LOCS),
	braidProg: compileSoon(gl, BRAID_VERT, BRAID_FRAG, BRAID_LOCS),
	made: new Map(),
	noise: null,
});

const make = (gl: WebGL2RenderingContext, prog: Prog, b: HeadBeard): Made => {
	gl.bindVertexArray(null);
	const chart = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	gl.bindTexture(gl.TEXTURE_2D, chart);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RG8,
		b.chart.w,
		b.chart.h,
		0,
		gl.RG,
		gl.UNSIGNED_BYTE,
		b.chart.data,
	);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 4);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	const bufs: WebGLBuffer[] = [];
	const vaos = b.lods.map((l) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const pts = buffer(gl, l.points);
		const stride = BEARD_POINT * 4;
		attrib(gl, prog, "aPos", pts, 3, stride, 0);
		attrib(gl, prog, "aNor", pts, 3, stride, 12);
		attrib(gl, prog, "aChart", pts, 2, stride, 24);
		const idx = buffer(gl, l.idx, gl.ELEMENT_ARRAY_BUFFER);
		bufs.push(pts, idx);
		gl.bindVertexArray(null);
		return { vao, n: l.idx.length };
	});
	return { vaos, bufs, chart };
};
const drop = (gl: WebGL2RenderingContext, m: Made) => {
	for (const v of m.vaos) {
		gl.deleteVertexArray(v.vao);
	}
	for (const b of m.bufs) {
		gl.deleteBuffer(b);
	}
	gl.deleteTexture(m.chart);
};
// (Let go with the head it was on - see heads3d.ts.)
export const beardDrop = (
	gl: WebGL2RenderingContext,
	h: BeardsGl,
	deep: HeadDeep,
) => {
	for (const b of [deep.beard, deep.brows]) {
		const m = b && h.made.get(b);
		if (b && m) {
			drop(gl, m);
			h.made.delete(b);
		}
	}
};

// THEIR BEARDS, of the heads just drawn (see heads3d.ts headsDeepDraw: the
// same heads, the same way, each at the mesh his head was drawn with).
export const beardsDraw = (
	gl: WebGL2RenderingContext,
	h: BeardsGl,
	heads: readonly HeadDrawn[],
	lods: readonly number[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
) => {
	const prog = h.prog();
	if (!prog) {
		return;
	}
	h.own ??= ownRows(gl, prog.p, BEARD_BLOCK.block, BEARD_BINDING);
	const { own } = h;
	if (!own) {
		return;
	}
	// (Each one's own into his block - see ownBlock.ts: his beard's, his
	// brows' - all of them to the card in one go.)
	const draws: {
		chart: WebGLTexture;
		vao: WebGLVertexArrayObject;
		n: number;
		layers: number;
	}[] = [];
	for (let f = 0; f < heads.length * 2; f++) {
		const k = f >> 1;
		const head = heads[k]!;
		const b = f & 1 ? head.deep.brows : head.deep.beard;
		if (!b) {
			continue;
		}
		const brows = b.id === BROWS_ID;
		const style = brows ? undefined : beardStyle(b);
		if (!brows && !style) {
			continue;
		}
		let m = h.made.get(b);
		if (!m) {
			m = make(gl, prog, b);
			h.made.set(b, m);
		}
		const lod = Math.min(lods[k] ?? 0, m.vaos.length - 1);
		const v = m.vaos[lod]!;
		if (v.n === 0) {
			continue;
		}
		const at = draws.length;
		const c = b.chart;
		ownPut(own, at, "uChartAt", [
			c.x0,
			c.y0,
			1 / (c.w * c.step),
			1 / (c.h * c.step),
		]);
		const { pose, see } = head;
		ownPut(own, at, "uAt", head.at);
		ownPut(own, at, "uMid", pose.subarray(0, 3), 3);
		ownPut(own, at, "uTurn", pose.subarray(3, 12), 3);
		ownPut(own, at, "uSee", see, 3);
		ownPut(own, at, "uLamps", head.lit);
		ownPut(own, at, "uRig", head.face ?? rigAtRest(head.deep.rig));
		ownPut(
			own,
			at,
			"uHair",
			[b.color[0] / 255, b.color[1] / 255, b.color[2] / 255],
			3,
		);
		ownInt(own, at, "uCoil", b.curls ? 2 : b.coil ? 1 : 0);
		const hang = style?.hang?.len ?? 0;
		ownOne(own, at, "uLen", style?.len ?? BROW.len);
		ownOne(own, at, "uHang", hang);
		ownInt(own, at, "uComb", brows ? 1 : 0);
		ownOne(own, at, "uLean", brows ? BROW.lean : 0.6);
		// (As coarse a mesh as it is: a head made small's - see headGeo.ts
		// HEAD_SMALL.)
		const far = lod + Math.max(0, (head.deep.first ?? 0) - 1);
		const layers = brows
			? BROW_LAYERS[Math.min(far, BROW_LAYERS.length - 1)]!
			: LAYERS[Math.min(far, LAYERS.length - 1)]! +
				(far === 0
					? Math.min(LONG_MOST, Math.round((hang / LONG) * 6))
					: hang > LONG
						? LONG_FAR[Math.min(far, LONG_FAR.length - 1)]!
						: 0);
		ownInt(own, at, "uLayers", layers);
		draws.push({ chart: m.chart, vao: v.vao, n: v.n, layers });
	}
	if (draws.length > 0) {
		ownSend(gl, own, draws.length);
		h.noise ??= noiseOnto(gl);
		const { u } = prog;
		gl.useProgram(prog.p);
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		gl.uniformMatrix4fv(u("uView"), false, view);
		gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
		gl.uniform1i(u("uReal"), real ? 1 : 0);
		gl.uniform1i(u("uChart"), UNIT);
		gl.uniform1i(u("uNoise"), NOISE_UNIT);
		gl.uniform1i(u("uUnits"), FACE_UNITS_UNIT);
		gl.activeTexture(gl.TEXTURE0 + NOISE_UNIT);
		gl.bindTexture(gl.TEXTURE_3D, h.noise);
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		// (Near to far, each layer over the last: the first, at his skin, as
		// deep as he is - all of theirs; then those over it, see-through,
		// hiding nothing drawn after them.)
		gl.uniform1i(u("uFirst"), 0);
		gl.enable(gl.POLYGON_OFFSET_FILL);
		gl.polygonOffset(-1, -2);
		for (const [k, d] of draws.entries()) {
			gl.bindTexture(gl.TEXTURE_2D, d.chart);
			ownBind(gl, own, k);
			gl.bindVertexArray(d.vao);
			gl.drawElements(gl.TRIANGLES, d.n, gl.UNSIGNED_SHORT, 0);
		}
		gl.disable(gl.POLYGON_OFFSET_FILL);
		gl.depthMask(false);
		gl.uniform1i(u("uFirst"), 1);
		for (const [k, d] of draws.entries()) {
			if (d.layers <= 1) {
				continue;
			}
			gl.bindTexture(gl.TEXTURE_2D, d.chart);
			ownBind(gl, own, k);
			gl.bindVertexArray(d.vao);
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				d.n,
				gl.UNSIGNED_SHORT,
				0,
				d.layers - 1,
			);
		}
		gl.depthMask(true);
		gl.bindVertexArray(null);
		gl.disable(gl.BLEND);
	}
	// Their braids, after (solid).
	if (!heads.some((head) => head.deep.beard?.braids)) {
		return;
	}
	loadBraid();
	const bp = h.braidProg();
	if (!bp || !braidMesh) {
		return;
	}
	if (!h.braid) {
		gl.bindVertexArray(null);
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const pts = buffer(gl, braidMesh.points);
		const stride = BRAID_POINT * 4;
		attrib(gl, bp, "aPos", pts, 3, stride, 0);
		attrib(gl, bp, "aNor", pts, 3, stride, 12);
		attrib(gl, bp, "aTan", pts, 3, stride, 24);
		attrib(gl, bp, "aKind", pts, 1, stride, 36);
		buffer(gl, braidMesh.idx, gl.ELEMENT_ARRAY_BUFFER);
		gl.bindVertexArray(null);
		h.braid = { vao, n: braidMesh.idx.length };
	}
	const { u } = bp;
	gl.useProgram(bp.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uUnits"), FACE_UNITS_UNIT);
	gl.bindVertexArray(h.braid.vao);
	for (const head of heads) {
		const b = head.deep.beard;
		const br = b?.braids;
		if (!b || !br) {
			continue;
		}
		const { at, pose, see } = head;
		gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
		gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
		gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
		gl.uniformMatrix3fv(u("uSee"), false, see);
		gl.uniform4fv(u("uLamps"), head.lit);
		gl.uniform4fv(u("uRig"), head.face ?? rigAtRest(head.deep.rig));
		gl.uniform3f(
			u("uHair"),
			b.color[0] / 255,
			b.color[1] / 255,
			b.color[2] / 255,
		);
		gl.uniform3f(
			u("uBead"),
			br.bead[0] / 255,
			br.bead[1] / 255,
			br.bead[2] / 255,
		);
		for (const t of br.at) {
			gl.uniform4f(u("uTop"), t[0], t[1], t[2], br.len);
			gl.drawElements(gl.TRIANGLES, h.braid.n, gl.UNSIGNED_SHORT, 0);
		}
	}
	gl.bindVertexArray(null);
};
