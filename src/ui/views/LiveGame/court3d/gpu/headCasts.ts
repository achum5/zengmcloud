import { CAST, CAST_POINTS, type HeadCast } from "../headCast.ts";
import { LIT_FLOATS } from "../lamps.ts";
import { HEAD_OF } from "../meshOcclude.ts";
import { REAL_CLOTH, REAL_LIT, REAL_SKIN } from "../meshGl.ts";
import { SKIN_REGION_GLSL } from "../skin.ts";
import { compileSoon, type Prog } from "./gl.ts";
import type { HeadDrawn } from "./heads3d.ts";
import { MAN_BONES_UNIT, MAN_SHADE_GLSL } from "./men.ts";
import { type OnCard, putOn, takeOff, using } from "./turns.ts";

// THE HEADS SEEN SMALL, ALL DRAWN AT ONCE (see headCast.ts): every cast's
// points are in the same order, so they share one list of faces; each one's
// points are a row of one picture on the card and its color a page of
// another, and what is its man's own - where he stands, his head's turn, his
// light - is his place in one block. So a sheet of them is a call to the
// card, not four or five a head.

// (So many heads to a sheet, and as many to a block of what is their own:
// 16 KB of it, the least any card has to take.)
const SHEET = 32;
const BLOCK = 64;
const OWN = 64;
const vs = (v: number) => v.toFixed(5);

// (What is each one's own: see `put`.)
const OWN_GLSL = `struct One {
	highp vec4 at;
	highp vec4 mid;
	highp vec4 turn[3];
	highp vec4 see[3];
	highp vec4 lamps[${LIT_FLOATS / 4}];
	highp vec4 rest;
};
layout(std140) uniform Casts {
	One uOne[${BLOCK}];
};
`;
const VERT = () => `#version 300 es
precision highp float;
precision highp int;
precision highp isampler2D;
${OWN_GLSL}
uniform isampler2D uShapes;
uniform mat4 uView;
uniform int uShade;
flat out int vI;
flat out float vPage;
out vec3 vN;
out vec2 vUv;
out vec2 vShade;
#define uMRow int(uOne[gl_InstanceID].turn[1].w)
${MAN_SHADE_GLSL.replace("uniform int uMRow;", "")}
void main() {
	vI = gl_InstanceID;
	vec4 at = uOne[vI].at;
	mat3 turn = mat3(uOne[vI].turn[0].xyz, uOne[vI].turn[1].xyz, uOne[vI].turn[2].xyz);
	float page = uOne[vI].turn[0].w;
	ivec4 g = texelFetch(uShapes, ivec2(gl_VertexID, int(page)), 0);
	int way = g.w + 32768;
	vec2 o = vec2(float(way >> 8), float(way & 255)) / 127.5 - 1.0;
	vec3 n = vec3(o, 1.0 - abs(o.x) - abs(o.y));
	if (n.z < 0.0) {
		n.xy = (1.0 - abs(n.yx)) * vec2(n.x < 0.0 ? -1.0 : 1.0, n.y < 0.0 ? -1.0 : 1.0);
	}
	vec3 p = uOne[vI].mid.xyz + turn * (vec3(g.xyz) / ${vs(CAST.unit)});
	vN = turn * normalize(n);
	vShade = uShade == 1 ? manShade(p, normalize(vN), ${HEAD_OF}) : vec2(1.0);
	vPage = page;
	vUv = vec2(
		float(gl_VertexID % ${CAST.across + 1}) / ${vs(CAST.across)},
		float(gl_VertexID / ${CAST.across + 1}) / ${vs(CAST.down)}
	);
	float c = cos(at.w);
	float s = sin(at.w);
	gl_Position = uView * vec4(
		at.x + p.x * c + p.y * s,
		at.y + p.x * s - p.y * c,
		at.z + p.z,
		1.0
	);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2DArray;
${OWN_GLSL}
uniform sampler2DArray uPics;
uniform vec3 uTint;
uniform int uReal;
flat in int vI;
flat in float vPage;
in vec3 vN;
in vec2 vUv;
in vec2 vShade;
out vec4 oCol;
#define uLamps uOne[vI].lamps
${REAL_LIT.replace(/uniform vec4 uLamps\[\d+];/, "")}
void main() {
	vec4 t = texture(uPics, vec3(vUv, vPage), -0.8);
	vec3 c = t.rgb;
	vec3 v = uOne[vI].see[2].xyz;
	vec3 n = normalize(vN);
	// (Never quite edge on: see heads3d.ts FRAG.)
	n = normalize(n - v * min(dot(n, v) - 0.22, 0.0));
	bool skin = t.a > 0.5;
	if (skin) {
		skinRegion = ${SKIN_REGION_GLSL.plain};
		skinHeat = uOne[vI].mid.w;
		c = toneThere(c * 255.0, skinRegion, skinHeat) / 255.0;
	}
	if (uReal == 1) {
		c = realLit(c * 255.0, n, v, uOne[vI].see[0].xyz, vec3(0.0, 0.0, 1.0),
			skin ? ${REAL_SKIN} : ${REAL_CLOTH}, vShade) / 255.0;
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;

const PIC_UNIT = 0;
// (Whole numbers, so on a unit nothing else reads: left on one that a
// program after them has a picture of colors on, the card draws nothing with
// that program - see men.ts drawAllHands.)
const SHAPE_UNIT = 12;
const BINDING = 5;

type Sheet = {
	pics: WebGLTexture;
	shapes: WebGLTexture;
	// (Its pages with nothing on them, the last of these the next to go.)
	free: number[];
	dirty: boolean;
};
type Page = { sheet: number; page: number; seen: number; on: OnCard };
export type CastsGl = {
	prog: () => Prog | null | undefined;
	sheets: Sheet[];
	at: Map<HeadCast, Page>;
	frame: number;
	own?: { buf: WebGLBuffer; f: Float32Array; room: number };
	// (Its faces, as many as each size of head has - see SIZES: where each
	// list of them starts, and how many.)
	faces?: {
		vao: WebGLVertexArrayObject;
		buf: WebGLBuffer;
		from: number[];
		n: number[];
	};
};
export const castsOnto = (gl: WebGL2RenderingContext): CastsGl => ({
	prog: compileSoon(gl, VERT(), FRAG, []),
	sheets: [],
	at: new Map(),
	frame: 0,
});
// (What draws them made: till it is, their heads' drawings.)
export const castsReady = (h: CastsGl): boolean => !!h.prog();

const facesOf = (over: number, by: number) => {
	const out: number[] = [];
	const { across, down } = CAST;
	const n = (i: number, j: number) => j * (across + 1) + i;
	for (let j = 0; j < down; j += by) {
		for (let i = 0; i < across; i += over) {
			const a = n(i, j);
			const b = n(i + over, j);
			const c = n(i + over, j + by);
			const d = n(i, j + by);
			if (j > 0) {
				out.push(a, b, c);
			}
			if (j + by < down) {
				out.push(a, c, d);
			}
		}
	}
	return out;
};
const levels = Math.floor(Math.log2(Math.max(CAST.pic.w, CAST.pic.h))) + 1;
const sheetOnto = (gl: WebGL2RenderingContext): Sheet => {
	const pics = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + PIC_UNIT);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, pics);
	gl.texStorage3D(
		gl.TEXTURE_2D_ARRAY,
		levels,
		gl.RGBA8,
		CAST.pic.w,
		CAST.pic.h,
		SHEET,
	);
	gl.texParameteri(
		gl.TEXTURE_2D_ARRAY,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_WRAP_S, gl.REPEAT);
	gl.texParameteri(gl.TEXTURE_2D_ARRAY, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, null);
	const shapes = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + SHAPE_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, shapes);
	gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA16I, CAST_POINTS, SHEET);
	for (const [k, v] of [
		[gl.TEXTURE_MIN_FILTER, gl.NEAREST],
		[gl.TEXTURE_MAG_FILTER, gl.NEAREST],
		[gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE],
		[gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE],
	] as const) {
		gl.texParameteri(gl.TEXTURE_2D, k, v);
	}
	return {
		pics,
		shapes,
		free: Array.from({ length: SHEET }, (_, i) => SHEET - 1 - i),
		dirty: false,
	};
};
// (A page with nothing on it - or, all of them taken, that of a head not
// drawn for so many frames.)
const KEPT = 600;
const freePage = (gl: WebGL2RenderingContext, h: CastsGl) => {
	let open = h.sheets.findIndex((s) => s.free.length > 0);
	if (open < 0) {
		for (const { sheet, seen, on } of h.at.values()) {
			if (h.frame - seen > KEPT) {
				takeOff(on);
				open = sheet;
				break;
			}
		}
	}
	if (open < 0) {
		open = h.sheets.push(sheetOnto(gl)) - 1;
	}
	return { sheet: open, page: h.sheets[open]!.free.pop()! };
};
const pageOf = (
	gl: WebGL2RenderingContext,
	h: CastsGl,
	cast: HeadCast,
): Page => {
	const was = h.at.get(cast);
	if (was) {
		was.seen = h.frame;
		using(gl, was.on);
		return was;
	}
	const { sheet, page } = freePage(gl, h);
	const s = h.sheets[sheet]!;
	s.dirty = true;
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.activeTexture(gl.TEXTURE0 + PIC_UNIT);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, s.pics);
	gl.texSubImage3D(
		gl.TEXTURE_2D_ARRAY,
		0,
		0,
		0,
		page,
		CAST.pic.w,
		CAST.pic.h,
		1,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		cast.pic,
	);
	gl.activeTexture(gl.TEXTURE0 + SHAPE_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, s.shapes);
	gl.texSubImage2D(
		gl.TEXTURE_2D,
		0,
		0,
		page,
		CAST_POINTS,
		1,
		gl.RGBA_INTEGER,
		gl.SHORT,
		cast.points,
	);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 4);
	const at: Page = {
		sheet,
		page,
		seen: h.frame,
		on: putOn(gl, () => {
			h.at.delete(cast);
			s.free.push(page);
		}),
	};
	h.at.set(cast, at);
	return at;
};

// (How many of its points a head has faces between, so big on the picture
// (its radius, px) and over: every so many of them round him and down him. So
// many that his outline is within a quarter of a pixel of a round one's: any
// more were faces smaller than the pixels they are on, and those cost a
// phone's card the most of all.)
const SIZES = [
	{ r: 40, over: 1, by: 1 },
	{ r: 20, over: 1, by: 2 },
	{ r: 7.5, over: 2, by: 2 },
	{ r: 0, over: 4, by: 3 },
] as const;
const sizeOf = (r: number) => {
	for (let i = 0; i < SIZES.length; i++) {
		if (r >= SIZES[i]!.r) {
			return i;
		}
	}
	return -1;
};

export const castsDraw = (
	gl: WebGL2RenderingContext,
	h: CastsGl,
	heads: readonly { cast: HeadCast; head: HeadDrawn }[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
	bones: WebGLTexture | null,
) => {
	const prog = h.prog();
	if (!prog || heads.length === 0) {
		return;
	}
	h.frame += 1;
	gl.bindVertexArray(null);
	if (!h.faces) {
		const lists = SIZES.map((s) => facesOf(s.over, s.by));
		const n = lists.map((l) => l.length);
		const from = n.map((_, i) => n.slice(0, i).reduce((x, y) => x + y, 0));
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const buf = gl.createBuffer();
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, buf);
		gl.bufferData(
			gl.ELEMENT_ARRAY_BUFFER,
			new Uint16Array(lists.flat()),
			gl.STATIC_DRAW,
		);
		gl.bindVertexArray(null);
		h.faces = { vao, buf, from, n };
	}
	// (Each to the call it is drawn in: its sheet, how many faces.)
	const calls = new Map<number, { page: number; head: HeadDrawn }[]>();
	for (const { cast, head } of heads) {
		const { sheet, page } = pageOf(gl, h, cast);
		const k = sheet * SIZES.length + sizeOf(head.r);
		const list = calls.get(k) ?? [];
		list.push({ page, head });
		calls.set(k, list);
	}
	for (const s of h.sheets) {
		if (s.dirty) {
			s.dirty = false;
			gl.activeTexture(gl.TEXTURE0 + PIC_UNIT);
			gl.bindTexture(gl.TEXTURE_2D_ARRAY, s.pics);
			gl.generateMipmap(gl.TEXTURE_2D_ARRAY);
		}
	}
	if (!h.own || h.own.room < heads.length) {
		const room = Math.max(64, heads.length * 2);
		if (h.own) {
			gl.deleteBuffer(h.own.buf);
		}
		const buf = gl.createBuffer();
		gl.bindBuffer(gl.UNIFORM_BUFFER, buf);
		gl.bufferData(gl.UNIFORM_BUFFER, (room + BLOCK) * OWN * 4, gl.DYNAMIC_DRAW);
		h.own = { buf, f: new Float32Array(room * OWN), room };
	}
	const { f, buf } = h.own;
	let n = 0;
	for (const list of calls.values()) {
		for (const { page, head } of list) {
			const o = n * OWN;
			const { at, pose, see, lit } = head;
			f.set(at, o);
			f[o + 4] = pose[0]!;
			f[o + 5] = pose[1]!;
			f[o + 6] = pose[2]!;
			f[o + 7] = head.heat;
			for (let c = 0; c < 3; c++) {
				for (let k = 0; k < 3; k++) {
					f[o + 8 + c * 4 + k] = pose[3 + c * 3 + k]!;
					f[o + 20 + c * 4 + k] = see[c * 3 + k]!;
				}
			}
			f[o + 11] = page;
			f[o + 15] = head.row;
			f.set(lit.subarray(0, LIT_FLOATS), o + 32);
			n += 1;
		}
	}
	gl.bindBuffer(gl.UNIFORM_BUFFER, buf);
	gl.bufferSubData(gl.UNIFORM_BUFFER, 0, f, 0, n * OWN);
	const { u } = prog;
	gl.useProgram(prog.p);
	gl.uniformBlockBinding(
		prog.p,
		gl.getUniformBlockIndex(prog.p, "Casts"),
		BINDING,
	);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uPics"), PIC_UNIT);
	gl.uniform1i(u("uShapes"), SHAPE_UNIT);
	const shade = real && bones !== null;
	gl.uniform1i(u("uShade"), shade ? 1 : 0);
	gl.uniform1i(u("uBones"), MAN_BONES_UNIT);
	if (shade) {
		gl.activeTexture(gl.TEXTURE0 + MAN_BONES_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, bones);
	}
	gl.bindVertexArray(h.faces.vao);
	let from = 0;
	for (const [k, list] of calls) {
		const s = h.sheets[Math.floor(k / SIZES.length)]!;
		const size = k % SIZES.length;
		gl.activeTexture(gl.TEXTURE0 + SHAPE_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, s.shapes);
		gl.activeTexture(gl.TEXTURE0 + PIC_UNIT);
		gl.bindTexture(gl.TEXTURE_2D_ARRAY, s.pics);
		gl.bindBufferRange(
			gl.UNIFORM_BUFFER,
			BINDING,
			buf,
			from * OWN * 4,
			BLOCK * OWN * 4,
		);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			h.faces.n[size]!,
			gl.UNSIGNED_SHORT,
			h.faces.from[size]! * 2,
			list.length,
		);
		from += list.length;
	}
	gl.bindVertexArray(null);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, null);
};
export const castsDrop = (gl: WebGL2RenderingContext, h: CastsGl) => {
	for (const s of h.sheets) {
		gl.deleteTexture(s.pics);
		gl.deleteTexture(s.shapes);
	}
	h.sheets = [];
	h.at.clear();
	if (h.own) {
		gl.deleteBuffer(h.own.buf);
		h.own = undefined;
	}
	if (h.faces) {
		gl.deleteVertexArray(h.faces.vao);
		gl.deleteBuffer(h.faces.buf);
		h.faces = undefined;
	}
	const prog = h.prog();
	if (prog) {
		gl.deleteProgram(prog.p);
	}
};
