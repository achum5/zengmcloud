import type { V3 } from "../poses.ts";
import {
	BUMP_STEP,
	HEAD_POINT,
	type HeadDeep,
	PIC_BEARD,
	PIC_CLOTH,
	PIC_HAIR,
	PIC_SKIN,
} from "../headGeo.ts";
import { REAL_CLOTH, REAL_HAIR, REAL_LIT, REAL_SKIN } from "../meshGl.ts";
import { FACE_LIFT } from "../sculpt.ts";
import { attrib, buffer, compile, type Prog } from "./gl.ts";

// THE MEN'S HEADS WITH DEPTH, ON THE GRAPHICS CARD (a trial - see look.ts
// `head3d`, headGeo.ts): each man's head a mesh of its own, made from his
// face's drawing, set on his neck and turned as his head is - there in the
// picture as the rest of him is (nearer or further than his own arm, a
// point at a time), lit by the building's lights as the rest of him is
// (see meshGl.ts realLit). In place of his head's picture stood up on a
// card (see scene.ts headsDraw), for a man whose face has one.

// How much of the way to level his head is held whatever his neck does
// (his eyes on the play, not on the floor as he leans into his stance); how
// much of the way up to the camera it is turned when he faces it (as the
// court's drawn head always is, all the way); and how far it is tipped
// down, bowed right over (degrees - see figure.ts bowOf).
const HEAD_LEVEL = 0.8;
const HEAD_TO_CAMERA = 0.45;
const HEAD_BOW = 42;
// (His face's drawing: crown to chin, 400 of its units, this many of his
// head's radius - see figure.ts drawHead.)
const FACE_TALL = 2.45;

const unit3 = (v: V3, or: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u);
	return l > 1e-9 ? { f: v.f / l, s: v.s / l, u: v.u / l } : or;
};
const mix3 = (a: V3, b: V3, t: number): V3 => ({
	f: a.f + (b.f - a.f) * t,
	s: a.s + (b.s - a.s) * t,
	u: a.u + (b.u - a.u) * t,
});
const dot3 = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
// (`a` with none of `d` left in it.)
const off3 = (a: V3, d: V3): V3 => {
	const k = dot3(a, d);
	return { f: a.f - d.f * k, s: a.s - d.s * k, u: a.u - d.u * k };
};

// WHERE HIS HEAD IS AND HOW IT IS TURNED, in his own frame (forward, his
// side, up - feet): the middle of his face, and where a step across his
// face's drawing, down it and out of it toward whoever looks at it each
// take a point of his head (a faces.js unit each) - twelve numbers, into
// `out`. `neck`: his neck as posed - along it, forward, his left (see
// meshBody.ts poseBones); `look`: how far his head is turned on it
// (degrees); `toward`: the way to the camera; `bow`: his head bowed (to 1)
// or tipped back (to -1); `mid`: the middle of his head.
export const headPose = (
	neck: { a: V3; f: V3; s: V3 },
	look: number,
	toward: V3,
	bow: number,
	mid: V3,
	headR: number,
	out: Float32Array,
) => {
	const th = (look * Math.PI) / 180;
	const c = Math.cos(th);
	const sn = Math.sin(th);
	// (Turned the way the court's own head is - see figure.ts drawHead: to
	// his right, as the degrees go up.)
	const f0 = {
		f: neck.f.f * c - neck.s.f * sn,
		s: neck.f.s * c - neck.s.s * sn,
		u: neck.f.u * c - neck.s.u * sn,
	};
	const fh = unit3({ f: f0.f, s: f0.s, u: 0 }, { f: 1, s: 0, u: 0 });
	const tw = unit3({ f: toward.f, s: toward.s, u: 0 }, { f: 1, s: 0, u: 0 });
	const facing = Math.max(0, dot3(fh, tw));
	const up = Math.asin(Math.max(-1, Math.min(1, toward.u)));
	const back = Math.tan(HEAD_TO_CAMERA * up * facing);
	const want = unit3(
		{ f: -fh.f * back, s: -fh.s * back, u: 1 },
		{ f: 0, s: 0, u: 1 },
	);
	let a = unit3(mix3(neck.a, want, HEAD_LEVEL), want);
	let f = unit3(off3(f0, a), fh);
	// (Bowed: the crown of his head forward, his face down.)
	const tip = (Math.max(-1, Math.min(1, bow)) * HEAD_BOW * Math.PI) / 180;
	if (tip !== 0) {
		const ct = Math.cos(tip);
		const st = Math.sin(tip);
		const a1 = {
			f: a.f * ct + f.f * st,
			s: a.s * ct + f.s * st,
			u: a.u * ct + f.u * st,
		};
		f = {
			f: f.f * ct - a.f * st,
			s: f.s * ct - a.s * st,
			u: f.u * ct - a.u * st,
		};
		a = a1;
	}
	// (His left: as his neck has it, square to the other two.)
	const l0 = {
		f: neck.s.f * c + neck.f.f * sn,
		s: neck.s.s * c + neck.f.s * sn,
		u: neck.s.u * c + neck.f.u * sn,
	};
	const l = unit3(off3(off3(l0, a), f), { f: 0, s: 1, u: 0 });
	const S = (FACE_TALL * headR) / 400;
	const lift = FACE_LIFT * headR;
	out[0] = mid.f + a.f * lift;
	out[1] = mid.s + a.s * lift;
	out[2] = mid.u + a.u * lift;
	// (Across his face's drawing is his left; down it, down him; out of it,
	// the way he faces.)
	out.set([l.f * S, l.s * S, l.u * S], 3);
	out.set([-a.f * S, -a.s * S, -a.u * S], 6);
	out.set([f.f * S, f.s * S, f.u * S], 9);
};

// Which of his head's meshes (see headGeo.ts HEAD_CELLS: the finest first)
// for a head so big on the picture (its radius, px).
const FINER = [40, 14] as const;
export const headLod = (r: number, meshes: number) =>
	Math.min(meshes - 1, r >= FINER[0] ? 0 : r >= FINER[1] ? 1 : 2);

const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in vec4 aUv;
in float aBack;
uniform mat4 uView;
// Where he stands and which way he faces; the middle of his face in his
// frame, and his head's turn there (see headPose).
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
out vec3 vN;
out vec4 vUv;
out float vBack;
out float vFace;
void main() {
	vec3 p = uMid + uTurn * aPos;
	vN = uTurn * aNor;
	vUv = aUv;
	vBack = aBack;
	vFace = aNor.z;
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
// (A point of what is drawn on his skin within this of his skin's color is
// his skin: an eye, a line of his face, no more than cloth.)
const SKIN_NEAR = 0.22;
// His face's drawing on him where he faces as his face does, the sides of
// his head plain (see headGeo.ts plainAt) where he faces so far from it -
// between, the one into the other.
const FACE_SIDE = [0.35, 0.75] as const;
// The fine of his face (see headGeo.ts HeadDeep.bump) in the light on it,
// on a head so big on the picture (its radius, px) - all of it from so
// big.
const FINE_R = [10, 24] as const;
const pic = (v: number) => (v / 255).toFixed(3);
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec4 vUv;
in float vBack;
in float vFace;
uniform sampler2D uPic;
uniform sampler2D uBump;
// (The picture's across, the fine's - and how much of the fine.)
uniform float uBumpU;
uniform float uFine;
uniform mat3 uTurn;
// The camera's right, down and toward it, in his frame (see men.ts).
uniform mat3 uSee;
uniform vec3 uTint;
uniform vec3 uSkin;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}
void main() {
	// (The sides of his head under the back of it on the picture - behind
	// his ears, the back of him, with no beard: see PIC_BEARD.)
	float front = smoothstep(${FACE_SIDE[0]}, ${FACE_SIDE[1]}, vFace);
	float behind = step(0.5, vBack);
	float back = max(vBack - behind, 0.0);
	vec4 side = texture(uPic, vUv.zw + vec2(0.0, 0.5));
	float shorn = behind *
		smoothstep(${pic(PIC_BEARD - 22)}, ${pic(PIC_BEARD - 8)}, side.a) *
		smoothstep(0.0, 0.1, (1.0 - side.a) * ${(255 / (PIC_SKIN - PIC_BEARD)).toFixed(4)});
	// (His skin as on the picture: its top right - see headGeo.ts
	// EAR_SWATCH.)
	vec3 skin = texelFetch(uPic, ivec2(textureSize(uPic, 0).x - 1, 0), 0).rgb;
	side = mix(side, vec4(skin, 1.0), shorn);
	vec4 t = mix(mix(side, texture(uPic, vUv.xy), front), texture(uPic, vUv.zw), back);
	// (An ear: its color off its own strip of the picture, as it is - not
	// from a smaller copy of the picture, there blurred into what is beside
	// it, where its color changes fast across it: dark lines round its bowl
	// and down its root.)
	if (vBack < -0.5) {
		t = textureLod(uPic, vUv.xy, 0.0);
	}
	vec3 c = t.rgb;
	int mat = t.a > ${pic((PIC_SKIN + PIC_HAIR) / 2)}
		? (distance(c, uSkin) < ${SKIN_NEAR} ? ${REAL_SKIN} : ${REAL_CLOTH})
		: t.a > ${pic((PIC_HAIR + PIC_CLOTH) / 2)} ? ${REAL_HAIR} : ${REAL_CLOTH};
	vec3 n = normalize(vN);
	// (The fine of his face, the front of him: how steep it is across his
	// drawing and down it, over his head's own way there.)
	if (uFine > 0.0) {
		vec2 g = (texture(uBump, vec2(vUv.x * uBumpU, vUv.y)).rg * 255.0 - 128.0) *
			${BUMP_STEP.toFixed(6)};
		n = normalize(n - uTurn * vec3(g * (uFine * front * (1.0 - back)), 0.0));
	}
	// (A sheet of him - a lock of hair - seen from behind; not his ears,
	// each with its own back - see headGeo.ts earMeshes.)
	if (vBack > -0.5 && dot(n, uSee[2]) < -0.25) {
		n = -n;
	}
	if (uReal == 1) {
		c = realLit(
			c * 255.0,
			n,
			uSee[2],
			uSee[0],
			vec3(0.0, 0.0, 1.0),
			mat,
			vec2(1.0)
		) / 255.0;
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;

type Made = {
	tex: WebGLTexture;
	bump: WebGLTexture;
	bufs: WebGLBuffer[];
	lods: { vao: WebGLVertexArrayObject; n: number }[];
	seen: number;
};
export type HeadsGl = {
	prog: Prog;
	made: Map<HeadDeep, Made>;
	frame: number;
};
// (A head not drawn for so many frames is let go.)
const KEPT = 600;
// (The picture it is colored from, and the fine of it: their own places
// among the card's.)
const UNIT = 0;
const BUMP_UNIT = 1;

export const headsOnto = (gl: WebGL2RenderingContext): HeadsGl | undefined => {
	const prog = compile(gl, VERT, FRAG);
	return prog ? { prog, made: new Map(), frame: 0 } : undefined;
};
const drop = (gl: WebGL2RenderingContext, m: Made) => {
	gl.deleteTexture(m.tex);
	gl.deleteTexture(m.bump);
	for (const b of m.bufs) {
		gl.deleteBuffer(b);
	}
	for (const l of m.lods) {
		gl.deleteVertexArray(l.vao);
	}
};
export const headsDrop = (gl: WebGL2RenderingContext, h: HeadsGl) => {
	for (const m of h.made.values()) {
		drop(gl, m);
	}
	h.made.clear();
	gl.deleteProgram(h.prog.p);
};
const make = (gl: WebGL2RenderingContext, h: HeadsGl, deep: HeadDeep): Made => {
	const tex = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		deep.pic.w,
		deep.pic.h,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(deep.pic.data.buffer),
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
	const bump = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + BUMP_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, bump);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RG8,
		deep.bump.w,
		deep.bump.h,
		0,
		gl.RG,
		gl.UNSIGNED_BYTE,
		deep.bump.data,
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
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	const bufs: WebGLBuffer[] = [];
	const lods = deep.meshes.map((m) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		// (His ears with his head, after it.)
		const all = new Float32Array(m.points.length + m.ears.points.length);
		all.set(m.points);
		all.set(m.ears.points, m.points.length);
		const at = m.points.length / HEAD_POINT;
		const order = new Uint16Array(m.idx.length + m.ears.idx.length);
		order.set(m.idx);
		for (let i = 0; i < m.ears.idx.length; i++) {
			order[m.idx.length + i] = m.ears.idx[i]! + at;
		}
		const pts = buffer(gl, all);
		const stride = HEAD_POINT * 4;
		attrib(gl, h.prog, "aPos", pts, 3, stride, 0);
		attrib(gl, h.prog, "aNor", pts, 3, stride, 12);
		attrib(gl, h.prog, "aUv", pts, 4, stride, 24);
		attrib(gl, h.prog, "aBack", pts, 1, stride, 40);
		const idx = buffer(gl, order, gl.ELEMENT_ARRAY_BUFFER);
		bufs.push(pts, idx);
		return { vao, n: order.length };
	});
	gl.bindVertexArray(null);
	return { tex, bump, bufs, lods, seen: h.frame };
};

// A head to draw: whose, where he stands and which way he faces, his
// head's place and turn (see headPose), the camera's axes in his frame
// (see men.ts readyMan `see`), his skin's color (0 - 1), and how big his
// head is on the picture (its radius, px).
export type HeadDrawn = {
	deep: HeadDeep;
	at: readonly [number, number, number, number];
	pose: Float32Array;
	see: Float32Array;
	skin: readonly number[];
	r: number;
};
export const headsDeepDraw = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	heads: readonly HeadDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
) => {
	h.frame += 1;
	if (heads.length === 0) {
		return;
	}
	const { u } = h.prog;
	gl.useProgram(h.prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uPic"), UNIT);
	gl.uniform1i(u("uBump"), BUMP_UNIT);
	for (const head of heads) {
		let m = h.made.get(head.deep);
		if (!m) {
			m = make(gl, h, head.deep);
			h.made.set(head.deep, m);
			gl.useProgram(h.prog.p);
		}
		m.seen = h.frame;
		const lod = m.lods[headLod(head.r, m.lods.length)]!;
		const fine = Math.max(
			0,
			Math.min(1, (head.r - FINE_R[0]) / (FINE_R[1] - FINE_R[0])),
		);
		if (fine > 0) {
			gl.activeTexture(gl.TEXTURE0 + BUMP_UNIT);
			gl.bindTexture(gl.TEXTURE_2D, m.bump);
		}
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		gl.bindTexture(gl.TEXTURE_2D, m.tex);
		gl.uniform1f(u("uFine"), fine);
		gl.uniform1f(u("uBumpU"), head.deep.pic.w / head.deep.bump.w);
		gl.bindVertexArray(lod.vao);
		const { at, pose, see, skin } = head;
		gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
		gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
		gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
		gl.uniformMatrix3fv(u("uSee"), false, see);
		gl.uniform3f(u("uSkin"), skin[0]!, skin[1]!, skin[2]!);
		gl.drawElements(gl.TRIANGLES, lod.n, gl.UNSIGNED_SHORT, 0);
	}
	gl.bindVertexArray(null);
	if (h.frame % 120 === 0) {
		for (const [deep, m] of h.made) {
			if (h.frame - m.seen > KEPT) {
				drop(gl, m);
				h.made.delete(deep);
			}
		}
	}
};
