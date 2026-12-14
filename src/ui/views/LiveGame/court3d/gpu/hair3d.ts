import type { PicSource } from "../canvases.ts";
import { headHair } from "../faces.ts";
import type { HeadDeep } from "../headGeo.ts";
import {
	BAND_ROUND,
	type BandKind,
	bandMesh,
	bandOf,
	fitHair,
	HAIR3D,
	type HairData,
	hairLoaded,
	hairPartsOf,
	hairUnderBand,
	HAIR_MID,
	hairFuzz,
	hairWide,
	skullOfHead,
} from "../hair3d.ts";
import { REAL_CLOTH, REAL_HAIR, REAL_LIT } from "../meshGl.ts";
import { KEY_LEFT, KEY_TOWARD } from "../meshOcclude.ts";
import { compileSoon, css, type Prog } from "./gl.ts";
import { type HeadDrawn, headLod } from "./heads3d.ts";

// HIS HAIR ON THE GRAPHICS CARD (see hair3d.ts): drawn on his head with
// depth, turned and moved as it is (see heads3d.ts headPose), lit by the
// building's lights as he is (meshGl.ts realLit) - each curl and lock from
// its picture, a sheen along the way it is combed, his skin through it where
// it is faded. And his headband over it.

// IN LAYERS (fur shells - Lengyel, Praun, Finkelstein, Hoppe 2001): the
// shape made in Blender drawn again and again, each a little further out
// along it, each with less of it there - strands lying along the way it is
// combed, or coils - so it has depth, a soft edge against what is behind it
// and its own little shadows, as hair has, not a solid shape painted.
const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec4 aNC;
in vec2 aUv;
in vec4 aFlow;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
// (Across: widened and turned as his drawing is - see hair3d.ts fitHair.)
uniform float uSx;
// How far out its last layer is (faces.js units), how many layers, and
// which layer the first drawn of these is.
uniform float uLen;
uniform int uLayers;
uniform int uFirst;
uniform vec3 uKind;
out vec2 vUv;
out vec3 vN;
out vec3 vT;
out float vCover;
out float vSeen;
// (Where on him, in his own frame - the strands fixed to him as he turns.)
out vec3 vP;
out vec3 vTl;
out float vH;
void main() {
	float cover = aNC.w * 0.5 + 0.5;
	vec3 nl = normalize(aNC.xyz * vec3(1.0 / uSx, 1.0, 1.0));
	float h = uLayers > 1 ? float(gl_InstanceID + uFirst) / float(uLayers - 1) : 0.0;
	// (Faded to stubble, it stands off his skin only as far as stubble.)
	vec3 q = aPos + nl * (h * uLen * mix(0.25, 1.0, cover));
	vec3 p = uMid + uTurn * q;
	vUv = aUv;
	vN = uTurn * nl;
	vT = uTurn * (aFlow.xyz * vec3(uSx, 1.0, 1.0));
	vTl = aFlow.xyz;
	// (Each strand the same strand layer on layer out, only thinner: so
	// its pattern is read where it grows from - a coil wanders a little.)
	vP = aPos + nl * (h * uLen * 0.3 * uKind.x);
	vH = h;
	vCover = cover;
	vSeen = aFlow.w * 0.5 + 0.5;
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
const f1 = (v: number) => v.toFixed(4);
// (The noise its strands and coils are cut from: so many to a side, tiled.)
const NOISE = 64;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler3D;
in vec2 vUv;
in vec3 vN;
in vec3 vT;
in float vCover;
// How much of it is seen over his skin: none where it goes under his skin,
// so its edge is a soft line whatever the triangles there make of it.
in float vSeen;
in vec3 vP;
in vec3 vTl;
in float vH;
uniform sampler2D uPic;
uniform sampler3D uNoise;
uniform mat3 uTurn;
uniform mat3 uSee;
uniform float uSx;
uniform vec3 uHair;
uniform vec3 uTint;
// How much of a sheen along it, and how bright it is.
uniform vec2 uSheen;
// Coils (1) or strands (0); how wide each (faces.js units); how much of it
// there is between them.
uniform vec3 uKind;
// The whorl it is combed out from (the way from the middle of his skull,
// uMid0), as his drawing is turned.
uniform vec3 uWhorl;
uniform vec3 uMid0;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}
void main() {
	// (Nothing of it drawn where nothing of it is seen - left as it was,
	// never thrown out: a phone's card checks what is hidden only for what
	// is never thrown out.)
	float seen = clamp(vSeen, 0.0, 1.0);
	if (seen < 0.03) {
		oCol = vec4(0.0);
		return;
	}
	float cover = clamp(vCover, 0.0, 1.0);
	// Its strands (or coils) at this layer: those that reach out so far.
	vec3 tl = vTl;
	float tll = length(tl);
	tl = tll > 1e-3 ? tl / tll : vec3(0.0);
	float scale = 1.0 / (uKind.y * ${NOISE}.0);
	vec3 at = vP * scale;
	float g;
	if (uKind.x > 0.5) {
		g = texture(uNoise, at).r;
	} else {
		// (Strands: each its own way round from the whorl it is combed
		// from, running on out from it - as it is combed (see pack.py
		// flow_of) - so each runs a long way, converging at the whorl.)
		vec3 d = normalize(vP - uMid0);
		vec3 A = normalize(cross(uWhorl, abs(uWhorl.x) < 0.9 ? vec3(1.0, 0.0, 0.0) : vec3(0.0, 1.0, 0.0)));
		vec3 B = cross(uWhorl, A);
		float psi = acos(clamp(dot(d, uWhorl), -1.0, 1.0));
		float phi = atan(dot(d, B), dot(d, A));
		float K = 150.0 / uKind.y;
		at = vec3(K * cos(phi), K * sin(phi), psi * 7.0) / ${NOISE}.0;
		g = texture(uNoise, at).r;
	}
	float g2 = texture(uNoise, at * vec3(0.3, 0.3, 0.6) + 0.5).r;
	// (Clumped: strands together in locks, coils in little knots.)
	float strand = g * 0.72 + g2 * 0.28;
	float a = 1.0;
	if (vH > 0.0) {
		float reach = vH * mix(0.95, 1.0 - uKind.z * 0.5, vH);
		a = smoothstep(reach - 0.1, reach + 0.04, strand);
		if (a < 0.02) {
			oCol = vec4(0.0);
			return;
		}
	}
	vec4 t = texture(uPic, vUv);
	// (Its normal as baked, widened and turned as he is.)
	// (Half of it the shape it is in each lock, half the shape of the whole:
	// the strands drawn over it are its detail now, and where two pieces of
	// its picture meet is never a line across his head.)
	vec3 n = normalize(
		normalize(uTurn * ((t.xyz * 2.0 - 1.0) * vec3(1.0 / uSx, 1.0, 1.0))) +
			normalize(vN)
	);
	vec3 v = uSee[2];
	if (dot(n, v) < -0.25) {
		n = -n;
	}
	float ao = mix(1.0, t.a, 0.75);
	// (Down among it, in the shade of the rest: its roots dark, its ends
	// in the light - as much as there is of it over him.)
	float deep = mix(0.42, 1.0, vH * vH * (3.0 - 2.0 * vH));
	ao *= mix(1.0, deep, cover);
	// (Each strand a little lighter or darker than the next.)
	vec3 alb = uHair * mix(0.88, 1.12, g);
	vec3 c = alb;
	if (uReal == 1) {
		c = realLit(
			alb * 255.0,
			n,
			v,
			uSee[0],
			vec3(0.0, 0.0, 1.0),
			${REAL_HAIR},
			vec2(ao, mix(1.0, ao, 0.6))
		) / 255.0;
		// Its sheen along each strand (Kajiya-Kay, two of it as real hair
		// has - Marschner 2003: white off its outside, and its own color
		// back out of it, nearer its root), broken up strand by strand.
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 hv = v - up * dot(v, up);
		float hl = length(hv);
		hv = hl > 1e-4 ? hv / hl : vec3(0.0);
		vec3 side = normalize(uSee[0] - up * dot(uSee[0], up));
		vec3 K = normalize(up + hv * ${f1(KEY_TOWARD)} - side * ${f1(KEY_LEFT)});
		vec3 h = normalize(K + v);
		vec3 T = vT - n * dot(vT, n);
		float tl2 = length(T);
		if (tl2 > 1e-4 && uSheen.x > 0.0) {
			T /= tl2;
			float jig = (g - 0.5) * 0.5;
			float th1 = dot(normalize(T + n * (0.1 + jig)), h);
			float th2 = dot(normalize(T - n * (0.2 - jig)), h);
			float s1 = pow(sqrt(max(0.0, 1.0 - th1 * th1)), 90.0);
			float s2 = pow(sqrt(max(0.0, 1.0 - th2 * th2)), 24.0);
			float lit = clamp(dot(n, K) * 0.7 + 0.3, 0.0, 1.0) * ao;
			// (Coils catch it only here and there, a glint each.)
			float glint = uKind.x > 0.5 ? smoothstep(0.55, 0.85, g) * 0.8 : 1.0;
			c += (vec3(s1) * 0.2 + sqrt(uHair) * s2 * 0.16) * uSheen.x * uSheen.y * lit * glint * smoothstep(0.9, 1.0, cover);
		}
	} else {
		c *= mix(0.6, 1.0, ao);
	}
	// (Faded down to his skin: so much of it over his skin, his own skin
	// between - so a fade is his skin darkened by it, never a line where
	// it ends.)
	float o = seen * a * cover;
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint * o, o);
}`;

// HIS HEADBAND (see hair3d.ts bandMesh): cloth, his team's color with a
// stripe of its second along it, a little shade where it meets his head.
const BAND_VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in vec2 aLook;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
out vec3 vN;
out vec2 vLook;
void main() {
	vec3 p = uMid + uTurn * aPos;
	vN = uTurn * aNor;
	vLook = aLook;
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
const BAND_FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec2 vLook;
uniform mat3 uSee;
uniform vec3 uBand;
uniform vec3 uStripe;
uniform vec3 uTint;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}
void main() {
	vec3 c = vLook.x > 0.5 ? uStripe : uBand;
	vec3 n = normalize(vN);
	float ao = mix(0.72, 1.0, clamp(vLook.y, 0.0, 1.0));
	if (uReal == 1) {
		c = realLit(c * 255.0, n, uSee[2], uSee[0], vec3(0.0, 0.0, 1.0), ${REAL_CLOTH}, vec2(ao, mix(1.0, ao, 0.5))) / 255.0;
	} else {
		c *= ao;
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;

type StyleGl = {
	pic: WebGLTexture;
	lods: {
		nc: WebGLBuffer;
		uv: WebGLBuffer;
		flow: WebGLBuffer;
		idx: WebGLBuffer;
		count: number;
	}[];
};
type Fitted = {
	id: string;
	vaos: WebGLVertexArrayObject[];
	bufs: WebGLBuffer[];
	// (Where round his headband it lies on this hair - see hairUnderBand.)
	under?: Float32Array;
};
type BandGl = {
	vao: WebGLVertexArrayObject;
	bufs: WebGLBuffer[];
	count: number;
	// (The parts of his hair it was made over.)
	over: string;
};
// ALL HE WEARS: each part of his hair (his haircut, what hangs behind his
// head), and his headband.
type Worn = {
	parts: (Fitted | undefined)[];
	band?: BandGl;
	seen: number;
};
export type HairGl = {
	prog: () => Prog | null | undefined;
	bandProg: () => Prog | null | undefined;
	styles: Map<HairData, StyleGl | null>;
	heads: Map<HeadDeep, Worn>;
	frame: number;
	noise: WebGLTexture | null;
};

// (Locations fixed, so one vertex array serves each head.)
const LOCS = ["aPos", "aNC", "aUv", "aFlow"] as const;
const BAND_LOCS = ["aPos", "aNor", "aLook"] as const;
// A head of hair let go once not drawn for so many frames.
const KEPT = 600;
// So many heads fitted with their hair a frame, at most; a haircut's picture
// sent to the card a frame, at most (a phone stalls on many at once).
const FITS_A_FRAME = 2;
const UNIT = 0;
const NOISE_UNIT = 1;
// So many layers of it, near to far (see headLod): far off, one is all
// that shows.
const LAYERS = [10, 5, 1];

// The noise its strands are cut from: each point of it its own (tiled; a
// little of the next in between, and blurred to grey far off, so far-off
// hair is smooth, not sparkling).
const noiseOnto = (gl: WebGL2RenderingContext) => {
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + NOISE_UNIT);
	gl.bindTexture(gl.TEXTURE_3D, t);
	const n = NOISE;
	const d = new Uint8Array(n * n * n);
	let x = 0x9e3779b9;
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

export const hairOnto = (gl: WebGL2RenderingContext): HairGl => ({
	prog: compileSoon(gl, VERT, FRAG, LOCS),
	bandProg: compileSoon(gl, BAND_VERT, BAND_FRAG, BAND_LOCS),
	styles: new Map(),
	heads: new Map(),
	frame: 0,
	noise: noiseOnto(gl),
});

const styleOf = (
	gl: WebGL2RenderingContext,
	data: HairData,
	pic: PicSource,
): StyleGl | null => {
	try {
		// (No head's vertex array bound while its triangles are sent: they
		// would be taken for that head's.)
		gl.bindVertexArray(null);
		const t = gl.createTexture();
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pic);
		gl.pixelStorei(
			gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
			gl.BROWSER_DEFAULT_WEBGL,
		);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		const make = (arr: ArrayBufferView, target: number = gl.ARRAY_BUFFER) => {
			const b = gl.createBuffer();
			gl.bindBuffer(target, b);
			gl.bufferData(target, arr, gl.STATIC_DRAW);
			return b;
		};
		const lods = data.lods.map((l) => ({
			nc: make(l.norCover),
			uv: make(l.uv),
			flow: make(l.flow),
			idx: make(l.idx, gl.ELEMENT_ARRAY_BUFFER),
			count: l.idx.length,
		}));
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, null);
		return { pic: t, lods };
	} catch {
		return null;
	}
};

const fit = (
	gl: WebGL2RenderingContext,
	id: string,
	data: HairData,
	style: StyleGl,
	deep: HeadDeep,
	flip: boolean,
): Fitted | undefined => {
	const skull = skullOf(deep);
	const face = deep.face;
	if (!skull || !face) {
		return undefined;
	}
	const band = bandOf(face);
	let under: Float32Array | undefined;
	const bufs: WebGLBuffer[] = [];
	const vaos = data.lods.map((lod, i) => {
		const s = style.lods[i]!;
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const pos = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, pos);
		const fitted = fitHair(data, lod, skull, face.fatness, flip, band);
		if (band && i === 0) {
			under = new Float32Array(BAND_ROUND);
			hairUnderBand(fitted, lod, skull, band, under);
		}
		gl.bufferData(gl.ARRAY_BUFFER, fitted, gl.STATIC_DRAW);
		gl.enableVertexAttribArray(0);
		gl.vertexAttribPointer(0, 3, gl.FLOAT, false, 12, 0);
		gl.bindBuffer(gl.ARRAY_BUFFER, s.nc);
		gl.enableVertexAttribArray(1);
		gl.vertexAttribPointer(1, 4, gl.BYTE, true, 4, 0);
		gl.bindBuffer(gl.ARRAY_BUFFER, s.uv);
		gl.enableVertexAttribArray(2);
		gl.vertexAttribPointer(2, 2, gl.UNSIGNED_SHORT, true, 4, 0);
		gl.bindBuffer(gl.ARRAY_BUFFER, s.flow);
		gl.enableVertexAttribArray(3);
		gl.vertexAttribPointer(3, 4, gl.BYTE, true, 4, 0);
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, s.idx);
		bufs.push(pos);
		return vao;
	});
	gl.bindVertexArray(null);
	return { id, vaos, bufs, under };
};

// (His skull, read once for all he wears.)
const skulls = new WeakMap<HeadDeep, Float32Array | null>();
const skullOf = (deep: HeadDeep) => {
	let s = skulls.get(deep);
	if (s === undefined) {
		s = skullOfHead(deep.meshes) ?? null;
		skulls.set(deep, s);
	}
	return s ?? undefined;
};

const bandOnto = (
	gl: WebGL2RenderingContext,
	deep: HeadDeep,
	kind: BandKind,
	parts: readonly Fitted[],
): BandGl | undefined => {
	const skull = skullOf(deep);
	if (!skull) {
		return undefined;
	}
	const had = new Float32Array(BAND_ROUND);
	for (const f of parts) {
		if (f.under) {
			for (let i = 0; i < BAND_ROUND; i++) {
				had[i] = Math.max(had[i]!, f.under[i]!);
			}
		}
	}
	const m = bandMesh(skull, kind, had);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const bufs: WebGLBuffer[] = [];
	const attr = (
		arr: ArrayBufferView,
		loc: number,
		size: number,
		type: number,
		norm: boolean,
	) => {
		const b = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, b);
		gl.bufferData(gl.ARRAY_BUFFER, arr, gl.STATIC_DRAW);
		gl.enableVertexAttribArray(loc);
		gl.vertexAttribPointer(loc, size, type, norm, 0, 0);
		bufs.push(b);
	};
	attr(m.pos, 0, 3, gl.FLOAT, false);
	attr(m.nor, 1, 3, gl.FLOAT, false);
	attr(m.look, 2, 2, gl.UNSIGNED_BYTE, true);
	const ib = gl.createBuffer();
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, ib);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, m.idx, gl.STATIC_DRAW);
	bufs.push(ib);
	gl.bindVertexArray(null);
	return {
		vao,
		bufs,
		count: m.idx.length,
		over: parts.map((f) => f.id).join(),
	};
};

const dropFitted = (gl: WebGL2RenderingContext, f: Fitted) => {
	for (const v of f.vaos) {
		gl.deleteVertexArray(v);
	}
	for (const b of f.bufs) {
		gl.deleteBuffer(b);
	}
};
const dropBand = (gl: WebGL2RenderingContext, b: BandGl) => {
	gl.deleteVertexArray(b.vao);
	for (const x of b.bufs) {
		gl.deleteBuffer(x);
	}
};
const dropWorn = (gl: WebGL2RenderingContext, w: Worn) => {
	for (const f of w.parts) {
		if (f) {
			dropFitted(gl, f);
		}
	}
	if (w.band) {
		dropBand(gl, w.band);
	}
};

export const hairDrop = (gl: WebGL2RenderingContext, h: HairGl) => {
	for (const w of h.heads.values()) {
		dropWorn(gl, w);
	}
	h.heads.clear();
	for (const s of h.styles.values()) {
		if (s) {
			gl.deleteTexture(s.pic);
			for (const l of s.lods) {
				gl.deleteBuffer(l.nc);
				gl.deleteBuffer(l.uv);
				gl.deleteBuffer(l.flow);
				gl.deleteBuffer(l.idx);
			}
		}
	}
	h.styles.clear();
	if (h.noise) {
		gl.deleteTexture(h.noise);
		h.noise = null;
	}
	for (const p of [h.prog(), h.bandProg()]) {
		if (p) {
			gl.deleteProgram(p.p);
		}
	}
};

// THEIR HAIR, those of the heads just drawn whose heads were built bald for
// it (see heads3d.ts headsDeepDraw: the same heads, the same way).
export const hairDraw = (
	gl: WebGL2RenderingContext,
	h: HairGl,
	heads: readonly HeadDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
) => {
	h.frame += 1;
	const prog = h.prog();
	if (!prog) {
		return;
	}
	let fits = 0;
	let sent = false;
	let used = false;
	// (Their headbands after all their hair: one program, then the other.)
	const bands: [HeadDrawn, BandGl][] = [];
	for (const head of heads) {
		const { deep } = head;
		const face = deep.face;
		if (!deep.bare || !face) {
			continue;
		}
		const ids = hairPartsOf(face);
		if (!ids) {
			continue;
		}
		let worn = h.heads.get(deep);
		if (!worn) {
			worn = { parts: [], seen: 0 };
			h.heads.set(deep, worn);
		}
		worn.seen = h.frame;
		let all = true;
		for (let pi = 0; pi < ids.length; pi++) {
			const id = ids[pi]!;
			const got = hairLoaded(id);
			if (!got) {
				all = false;
				continue;
			}
			let style = h.styles.get(got.data);
			if (style === undefined) {
				if (sent) {
					all = false;
					continue;
				}
				sent = true;
				style = styleOf(gl, got.data, got.pic);
				h.styles.set(got.data, style);
			}
			if (!style) {
				all = false;
				continue;
			}
			// (His haircut turns as his drawing's does; what hangs behind his
			// head does not.)
			const flip = pi === 0 && face.hair?.flip === true;
			let f = worn.parts[pi];
			if (!f || f.id !== id) {
				if (fits >= FITS_A_FRAME) {
					all = false;
					continue;
				}
				fits += 1;
				const made = fit(gl, id, got.data, style, deep, flip);
				if (!made) {
					all = false;
					continue;
				}
				if (f) {
					dropFitted(gl, f);
				}
				f = made;
				worn.parts[pi] = f;
			}
			if (!used) {
				used = true;
				const { u } = prog;
				gl.useProgram(prog.p);
				gl.enable(gl.BLEND);
				gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
				gl.uniformMatrix4fv(u("uView"), false, view);
				gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
				gl.uniform1i(u("uReal"), real ? 1 : 0);
				gl.uniform1i(u("uPic"), UNIT);
				gl.uniform1i(u("uNoise"), NOISE_UNIT);
				gl.activeTexture(gl.TEXTURE0 + NOISE_UNIT);
				gl.bindTexture(gl.TEXTURE_3D, h.noise);
				gl.activeTexture(gl.TEXTURE0 + UNIT);
			}
			const { u } = prog;
			const lod = headLod(head.r, f.vaos.length);
			const wide = hairWide(face.fatness) * (flip ? -1 : 1);
			const hair = css(face.hair?.color || "#1f1612");
			gl.bindTexture(gl.TEXTURE_2D, style.pic);
			gl.bindVertexArray(f.vaos[lod]!);
			const { at, pose, see } = head;
			gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
			gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
			gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
			gl.uniformMatrix3fv(u("uSee"), false, see);
			gl.uniform1f(u("uSx"), wide);
			gl.uniform3f(u("uHair"), hair[0], hair[1], hair[2]);
			gl.uniform2f(u("uSheen"), got.data.aniso, got.data.shine);
			const fz = hairFuzz(id);
			const layers = LAYERS[Math.min(lod, LAYERS.length - 1)]!;
			gl.uniform1f(u("uLen"), fz.len);
			gl.uniform1i(u("uLayers"), layers);
			gl.uniform3f(u("uKind"), fz.coil ? 1 : 0, fz.size, fz.fill);
			const [wx, wy, wz] = fz.whorl;
			gl.uniform3f(u("uWhorl"), flip ? -wx : wx, wy, wz);
			gl.uniform3f(u("uMid0"), HAIR_MID[0], HAIR_MID[1], HAIR_MID[2]);
			// (Near to far, each layer over the last: the first, on him, as
			// deep as he is; those over it see-through, hiding nothing drawn
			// after them.)
			const count = style.lods[lod]!.count;
			gl.uniform1i(u("uFirst"), 0);
			gl.drawElements(gl.TRIANGLES, count, gl.UNSIGNED_SHORT, 0);
			if (layers > 1) {
				gl.depthMask(false);
				gl.uniform1i(u("uFirst"), 1);
				gl.drawElementsInstanced(
					gl.TRIANGLES,
					count,
					gl.UNSIGNED_SHORT,
					0,
					layers - 1,
				);
				gl.depthMask(true);
			}
		}
		// His headband, once all his hair is on (made over it as it is).
		const kind = bandOf(face);
		if (kind && all) {
			const parts = worn.parts.slice(0, ids.length) as Fitted[];
			const over = parts.map((f) => f.id).join();
			if (worn.band?.over !== over && fits < FITS_A_FRAME) {
				fits += 1;
				if (worn.band) {
					dropBand(gl, worn.band);
				}
				worn.band = bandOnto(gl, deep, kind, parts);
			}
			if (worn.band?.over === over) {
				bands.push([head, worn.band]);
			}
		}
	}
	gl.bindVertexArray(null);
	if (used) {
		gl.disable(gl.BLEND);
	}
	const bp = bands.length > 0 ? h.bandProg() : undefined;
	if (bp) {
		const { u } = bp;
		gl.useProgram(bp.p);
		gl.uniformMatrix4fv(u("uView"), false, view);
		gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
		gl.uniform1i(u("uReal"), real ? 1 : 0);
		for (const [head, band] of bands) {
			const colors = head.deep.colors;
			const c = css(colors?.[0] || "#ffffff");
			const st = css(colors?.[1] || "#ffffff");
			const { at, pose, see } = head;
			gl.bindVertexArray(band.vao);
			gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
			gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
			gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
			gl.uniformMatrix3fv(u("uSee"), false, see);
			gl.uniform3f(u("uBand"), c[0], c[1], c[2]);
			gl.uniform3f(u("uStripe"), st[0], st[1], st[2]);
			gl.drawElements(gl.TRIANGLES, band.count, gl.UNSIGNED_SHORT, 0);
		}
		gl.bindVertexArray(null);
	}
	if (h.frame % 120 === 0) {
		for (const [deep, w] of h.heads) {
			if (h.frame - w.seen > KEPT) {
				dropWorn(gl, w);
				h.heads.delete(deep);
			}
		}
	}
};

// His head built bald under hair of its own, for a haircut made here (and
// fetched as soon as it is known he has it).
headHair.elsewhere = (face) => {
	if (!HAIR3D.on) {
		return false;
	}
	const ids = hairPartsOf(face);
	if (!ids) {
		return false;
	}
	for (const id of ids) {
		hairLoaded(id);
	}
	return true;
};
