import type { HeadDeep } from "../headGeo.ts";
import { WEAR_OF, WEAR_POINT, type HeadWear } from "../headWear.ts";
import { REAL_CLOTH, REAL_LEATHER, REAL_LIT } from "../meshGl.ts";
import { HEAD_OF } from "../meshOcclude.ts";
import { seenPx } from "../resolution.ts";
import { compileSoon, type Prog } from "./gl.ts";
import type { HeadDrawn } from "./heads3d.ts";
import { MARK_GLSL, MARK_OF } from "../gearMarks.ts";
import type { ShoeArt } from "../shoeArt.ts";
import { MAN_BONES_UNIT, MAN_SHADE_GLSL, MARKS_UNIT } from "./men.ts";

// WHAT HE WEARS ON HIS HEAD ON THE GRAPHICS CARD (see headWear.ts): turned
// and moved as his head is (see heads3d.ts headPose), lit as he is - the
// loops of a headband's terry where he is near enough to see them, the
// shine on a mask, the lenses of his goggles seen through.

const vert = () => `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
in vec3 aPos;
in vec4 aNor;
in vec4 aInk;
in vec2 aOn;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
uniform int uShade;
out vec3 vN;
out vec4 vInk;
out vec2 vOn;
out vec2 vShade;
${MAN_SHADE_GLSL}
void main() {
	vec3 p = uMid + uTurn * aPos;
	vN = uTurn * aNor.xyz;
	vInk = vec4(aInk.rgb, aInk.a * 255.0);
	vOn = aOn;
	vShade = uShade == 1 ? manShade(p, normalize(vN), ${HEAD_OF}) : vec2(1.0);
	// (In the shade of its own edge, back at its foot.)
	vShade *= mix(0.5, 1.0, max(aNor.w, 0.0));
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
// (How big the square a mark on it is in the middle of is, of its half width.)
const BAND_MARK = "1.35";
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec4 vInk;
in vec2 vOn;
in vec2 vShade;
uniform mat3 uSee;
uniform vec3 uTint;
uniform int uReal;
// The marks on his headband: how far round it is, from its middle to its edge
// (0: none on it).
uniform vec2 uBand;
uniform highp sampler2D uMarks;
out vec4 oCol;
${REAL_LIT}
${MARK_GLSL}float grain(vec2 p) {
	vec2 i = floor(p);
	vec2 u = fract(p);
	u = u * u * (3.0 - 2.0 * u);
	vec4 h = fract(sin(vec4(
		dot(i, vec2(127.1, 311.7)),
		dot(i + vec2(1.0, 0.0), vec2(127.1, 311.7)),
		dot(i + vec2(0.0, 1.0), vec2(127.1, 311.7)),
		dot(i + vec2(1.0, 1.0), vec2(127.1, 311.7))
	)) * 43758.5453);
	return mix(mix(h.x, h.y, u.x), mix(h.z, h.w, u.x), u.y);
}
void main() {
	int of = int(vInk.a + 0.5);
	vec3 c = vInk.rgb;
	vec3 n = normalize(vN);
	vec3 v = uSee[2];
	if (dot(n, v) < 0.0) {
		n = -n;
	}
	float px = length(fwidth(vOn));
	bool dark = dot(c, vec3(0.2126, 0.7152, 0.0722)) < 0.35;
	if (of == ${WEAR_OF.terry}) {
		if (uBand.x > 0.0) {
			// (Over his forehead, and halfway round from it.)
			bool behind = abs(vOn.x - uBand.x * 0.5) < uBand.x * 0.25;
			float x = behind ? vOn.x - uBand.x * 0.5 : vOn.x > uBand.x * 0.5 ? vOn.x - uBand.x : vOn.x;
			float size = uBand.y * ${BAND_MARK};
			c = markOn(c, uMarks, behind ? ${MARK_OF.bandBack} : ${MARK_OF.bandFront}, vec2(x, vOn.y) / size, px / size, 1.0);
		}
		// Terry, knit in ribs up and down it.
		float near = 1.0 - smoothstep(0.7, 1.8, px);
		if (near > 0.0) {
			vec2 q = vec2(vOn.x * 0.55, vOn.y * 0.8);
			float g = grain(q);
			c *= 1.0 + (dark ? 0.5 : 0.13) * (g - 0.55) * near;
			n = normalize(n + 0.5 * near * vec3(grain(q + vec2(0.5, 0.0)) - g, 0.0, grain(q + vec2(0.0, 0.5)) - g));
		}
		float ribs = 1.0 - smoothstep(1.2, 3.0, px);
		c *= 1.0 + (dark ? 0.16 : 0.035) * ribs * (cos(vOn.x * ${(2 * Math.PI) / 7}) - 0.4);
	} else if (of == ${WEAR_OF.elastic}) {
		// Webbing: fine ribs along it.
		float ribs = 1.0 - smoothstep(0.8, 2.0, px);
		c *= 1.0 + 0.5 * ribs * (0.5 * cos(vOn.y * ${(2 * Math.PI) / 4.4}) - 0.1);
	}
	float a = 1.0;
	vec3 shine = vec3(0.0);
	if (of >= ${WEAR_OF.hard}) {
		// (Hard and smooth: the lights over him sharp in it, the bright of
		// the building along its edges.)
		vec3 up = vec3(0.0, 0.0, 1.0);
		float edge = pow(1.0 - max(0.0, dot(n, v)), 3.0);
		vec3 h1 = normalize(normalize(up + 0.55 * v + 0.35 * uSee[0]) + v);
		vec3 h2 = normalize(normalize(up + 0.55 * v - 0.5 * uSee[0]) + v);
		float s = pow(max(0.0, dot(n, h1)), 90.0) + 0.6 * pow(max(0.0, dot(n, h2)), 120.0);
		shine = vec3(0.55 * s + 0.16 * edge) * vShade.y;
		if (of == ${WEAR_OF.clear}) {
			a = 0.13 + 0.5 * edge;
		}
	}
	if (uReal == 1) {
		c = realLit(c * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), of == ${WEAR_OF.hard} ? ${REAL_LEATHER} : ${REAL_CLOTH}, vShade) / 255.0;
	}
	oCol = vec4((clamp(c, 0.0, 1.0) * a + shine) * uTint, min(1.0, a + max(shine.r, shine.g)));
}`;
const LOCS = ["aPos", "aNor", "aInk", "aOn"] as const;

type Made = {
	lods: { vao: WebGLVertexArrayObject; solid: number; clear: number }[];
	bufs: WebGLBuffer[];
};
export type WearsGl = {
	prog: () => Prog | null | undefined;
	made: Map<HeadWear, Made>;
};
export const wearsOnto = (gl: WebGL2RenderingContext): WearsGl => ({
	prog: compileSoon(gl, vert(), FRAG, LOCS),
	made: new Map(),
});

const make = (gl: WebGL2RenderingContext, wear: HeadWear): Made => {
	const bufs: WebGLBuffer[] = [];
	const lods = wear.lods.map(({ points, idx, solid }) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const p = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, p);
		gl.bufferData(gl.ARRAY_BUFFER, points, gl.STATIC_DRAW);
		const at = (
			loc: number,
			size: number,
			type: number,
			norm: boolean,
			from: number,
		) => {
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, norm, WEAR_POINT, from);
		};
		at(0, 3, gl.FLOAT, false, 0);
		at(1, 4, gl.BYTE, true, 12);
		at(2, 4, gl.UNSIGNED_BYTE, true, 16);
		at(3, 2, gl.FLOAT, false, 20);
		const i = gl.createBuffer();
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, i);
		gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, idx, gl.STATIC_DRAW);
		bufs.push(p, i);
		gl.bindVertexArray(null);
		return { vao, solid, clear: idx.length - solid };
	});
	return { lods, bufs };
};
export const wearDrop = (
	gl: WebGL2RenderingContext,
	h: WearsGl,
	deep: HeadDeep,
) => {
	const m = deep.wear && h.made.get(deep.wear);
	if (m) {
		for (const { vao } of m.lods) {
			gl.deleteVertexArray(vao);
		}
		for (const b of m.bufs) {
			gl.deleteBuffer(b);
		}
		h.made.delete(deep.wear!);
	}
};

// (As fine as it is made for a head so big round on the picture, px.)
const FINE_R = 36;
export const wearsDraw = (
	gl: WebGL2RenderingContext,
	h: WearsGl,
	heads: readonly HeadDrawn[],
	// (A sheet of marks put on the unit it is read off: see men.ts marksOn.)
	marksOn: (marks: ShoeArt) => void,
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
	bones: WebGLTexture | null,
) => {
	const on = heads.filter(({ deep }) => deep.wear);
	const prog = on.length > 0 ? h.prog() : undefined;
	if (!prog) {
		return;
	}
	const { u } = prog;
	const shade = real && bones !== null;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uShade"), shade ? 1 : 0);
	gl.uniform1i(u("uBones"), MAN_BONES_UNIT);
	gl.uniform1i(u("uMarks"), MARKS_UNIT);
	let sheet: ShoeArt | undefined;
	if (shade) {
		gl.activeTexture(gl.TEXTURE0 + MAN_BONES_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, bones);
	}
	for (const head of on) {
		const wear = head.deep.wear!;
		let m = h.made.get(wear);
		if (!m) {
			m = make(gl, wear);
			h.made.set(wear, m);
		}
		const { vao, solid, clear } =
			m.lods[seenPx(head.r) > FINE_R ? 0 : m.lods.length - 1]!;
		const { at, pose, see } = head;
		gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
		gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
		gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
		gl.uniformMatrix3fv(u("uSee"), false, see);
		gl.uniform4fv(u("uLamps"), head.lit);
		gl.uniform1i(u("uMRow"), head.row);
		const band = head.marks && wear.band;
		gl.uniform2f(u("uBand"), band?.round ?? 0, band?.half ?? 0);
		if (band && head.marks !== sheet) {
			marksOn(head.marks!);
			sheet = head.marks;
		}
		gl.bindVertexArray(vao);
		if (solid > 0) {
			gl.drawElements(gl.TRIANGLES, solid, gl.UNSIGNED_SHORT, 0);
		}
		if (clear > 0) {
			// (Seen through: over what is behind it, hiding nothing drawn
			// after.)
			gl.enable(gl.BLEND);
			gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
			gl.depthMask(false);
			gl.drawElements(gl.TRIANGLES, clear, gl.UNSIGNED_SHORT, solid * 2);
			gl.depthMask(true);
			gl.disable(gl.BLEND);
		}
	}
	gl.bindVertexArray(null);
};
