import {
	CUTS,
	FACE_CUT,
	FACE_FRONT,
	fuzzOf,
	type GrownEar,
	type HeadGrown,
	PIC_GROWN,
	SIDE,
} from "../hairGrown.ts";
import { type HairMass, MASS_POINT } from "../hairMass.ts";
import { REAL_HAIR, REAL_LIT } from "../meshGl.ts";
import { KEY_LEFT, KEY_TOWARD } from "../meshOcclude.ts";
import { compileSoon, type Prog } from "./gl.ts";
import type { HeadDrawn } from "./heads3d.ts";

// HIS HAIR ON THE GRAPHICS CARD (see hairGrown.ts): real hair grown out of
// his head where it grows - the mass of it round his skull (see
// hairMass.ts), turned, moved and lit as his head is (see heads3d.ts), and
// its hairs standing out of it.
//
// IN LAYERS (fur shells - Lengyel, Praun, Finkelstein, Hoppe 2001), as his
// beard is (see beard3d.ts): his head there drawn again and again, each a
// little further out, each with fewer of its hairs reaching so far - so it
// stands off his head as thick as it grows, its strands combed out from
// his crown (or coiled), a soft edge against whatever is behind it, its own
// little shadows down among it; its roots and the edge of it at his
// hairline, down a fade, thinning out hair by hair into his skin.

// HOW MUCH OF HIM IS HAIR AT A POINT OF HIS HEAD, from his head's picture
// there (see headGeo.ts): his hair where the picture has hair, as much of
// it as its color is his hair's and not his skin's (a fade: more and more
// his skin down it) - and the lines drawn on it his hair too.
const f = (v: number) => v.toFixed(4);
export const grownGlsl = (
	vertex = false,
	T = vertex ? "textureLod" : "texture",
	// (Where his skin's color is read from, if not the picture's own top
	// right - see heads3d.ts picSkin.)
	skin = "texelFetch(p, ivec2(textureSize(p, 0).x - 1, 0), 0).rgb",
) => `
// (How he is cut, round his ear - see grownSide.)
uniform vec4 uCut;
uniform vec4 uCut2;
uniform vec4 uEar;
// (His skin: the picture's top right - see headGeo.ts EAR_SWATCH.)
vec3 grownSkin(sampler2D p) {
	return ${skin};
}
float grownOf(vec4 t, vec3 skin, vec3 hair) {
	float a = t.a * 255.0;
	// (See hairGrown.ts picGrown.)
	return a < ${f(PIC_GROWN.cloth)} ? 0.0
		: a <= ${f(PIC_GROWN.fade[1] + 0.5)}
		? smoothstep(0.06, 0.8, (a - ${f(PIC_GROWN.fade[0])}) / ${f(PIC_GROWN.fade[1] - PIC_GROWN.fade[0])})
		: clamp((${f(PIC_GROWN.line[1])} - a) / ${f(PIC_GROWN.line[1] - PIC_GROWN.line[0])}, 0.0, 1.0);
}
// HOW MUCH HAIR ROUND THE SIDES AND BACK OF HIS HEAD (a point of it, q -
// faces.js units, as his head's points are): where a haircut of its kind
// grows - down in front of his ear to a sideburn, round over the top of
// his ear, down behind it to his nape, lower in the middle - not as his
// picture has it there (the sides of his head from in front, the back from
// behind: in front of his ear and behind it, the same of it). Faded:
// thinner and thinner down to his skin; bald on top; a strip down the
// middle, the sides faded; long, all of it down behind his ears.
// uCut: faded, bald on top, a strip, long (0 or 1; long but tied back,
// 0.5); uEar: the top of his
// ear (down), its front and its back (forward), how far down over his ear
// the cut comes.
float grownSide(vec3 q) {
	float top = uEar.x - ${f(SIDE.overEar)} + uEar.w;
	float a = degrees(atan(abs(q.x), q.z + 1e-4));
	float low;
	if (a < uEar.y) {
		low = mix(top, top + ${f(SIDE.burn.down)}, smoothstep(uEar.y + 1.0, uEar.y - ${f(SIDE.burn.from)}, a));
		low = mix(low, ${f(SIDE.temple.y)}, smoothstep(uEar.y - ${f(SIDE.temple.from)}, uEar.y - ${f(SIDE.temple.to)}, a));
		low = mix(low, ${f(SIDE.brow.y)}, smoothstep(uEar.y - ${f(SIDE.brow.from)}, uEar.y - ${f(SIDE.brow.to)}, a));
	} else if (a > uEar.z) {
		low = mix(top, ${f(SIDE.nape.y)}, smoothstep(uEar.z, uEar.z + ${f(SIDE.nape.back)}, a));
		low = mix(low, 1000.0, step(0.75, uCut.w));
	} else {
		low = mix(top, 1000.0, step(0.75, uCut.w) * smoothstep(uEar.y, uEar.z, a));
	}
	float d = 1.0 - smoothstep(low - ${f(SIDE.soft[0])}, low + ${f(SIDE.soft[1])}, q.y);
	d *= mix(1.0, mix(1.0, ${f(SIDE.fade.least)}, smoothstep(${f(SIDE.fade.top)}, min(max(low, ${f(SIDE.fade.edgeMost)}), ${f(SIDE.fade.nape)}), q.y)), uCut.x);
	float edge = mix(${f(SIDE.crown.front)}, ${f(SIDE.crown.back)}, smoothstep(${f(SIDE.crown.from)}, ${f(SIDE.crown.to)}, a));
	d *= mix(1.0, smoothstep(edge - ${f(SIDE.crown.soft)}, edge + ${f(SIDE.crown.soft)}, q.y), uCut.y);
	d *= mix(1.0, mix(${f(SIDE.strip.least)}, 1.0, 1.0 - smoothstep(${f(SIDE.strip.half)}, ${f(SIDE.strip.half + SIDE.strip.soft)}, abs(q.x))), uCut.z);
	return d;
}
// HOW MUCH OF HIM IS HAIR AT A POINT OF HIS HEAD: the drawing where he
// faces ahead (see grownOf), round the sides and back of him grownSide.
// (Long: as his picture has it all round - see headGeo.ts, its hair
// behind his head as drawn. Cut so short he is all but shaved: as
// grownSide has it in front too, not the drawing's thin hair.)
vec4 grownPic(sampler2D p, vec4 uv, float back, float face, float bias) {
	float front = smoothstep(0.35, 0.75, face);
	float behind = step(0.5, back);
	float b = max(back - behind, 0.0);
	vec4 side = ${T}(p, uv.zw + vec2(0.0, 0.5), bias);
	return mix(mix(side, ${T}(p, uv.xy, bias), front), ${T}(p, uv.zw, bias), b);
}
float grownAt(sampler2D p, vec4 uv, float back, float face, vec3 q, float bias, vec3 hair) {
	if (uCut.w > 0.25) {
		// (Long hair grown as cards hanging down round his face - see
		// hairCards.ts: none painted on his face below his hairline, where
		// the drawing has locks of it down over his cheeks.)
		float a = degrees(atan(abs(q.x), q.z + 1e-4));
		float cheek = back < 0.5 ? smoothstep(${f(LONG_FACE.y[0])}, ${f(LONG_FACE.y[1])}, q.y + ${f(LONG_FACE.temple)} * smoothstep(${f(LONG_FACE.az[0])}, ${f(LONG_FACE.az[1])}, a)) * (1.0 - smoothstep(${f(LONG_FACE.az[1])}, ${f(LONG_FACE.az[2])}, a)) : 0.0;
		return max(grownOf(grownPic(p, uv, back, face, bias), grownSkin(p), hair) * (1.0 - cheek), grownSide(q));
	}
	float front = back < 0.5 && uCut2.x < 0.5 ? smoothstep(${f(FACE_FRONT[0])}, ${f(FACE_FRONT[1])}, face) : 0.0;
	float side = grownSide(q);
	float df = front > 0.001
		? grownOf(${T}(p, uv.xy, bias), grownSkin(p), hair)
		: 0.0;
	// (See hairGrown.ts grownFront.)
	df = mix(df, min(df, side), uCut.y * (1.0 - smoothstep(${f(FACE_CUT[0])}, ${f(FACE_CUT[1])}, face)));
	return mix(side, df, front);
}
`;

// HOW HE IS CUT, for grownGlsl's uCut and uEar.
export const grownCut = (g: HeadGrown, ear: GrownEar) =>
	[
		[
			g.fade ? 1 : 0,
			g.crown ? 1 : 0,
			g.strip ? 1 : 0,
			g.long ? (g.tied ? 0.5 : 1) : 0,
		],
		[ear.top, ear.front, ear.back, ear.over],
		[g.thin ? 1 : 0, 0, 0, 0],
	] as const;

// (Long hair: his face clear of the drawing's hair below his brow, from
// so far down to so far, lower to the side of his face by so much - from
// so far round to so far, none past so far round: his ear.)
const LONG_FACE = { y: [-75, -55], temple: -60, az: [20, 60, 80] } as const;
// (So many layers, near to far - see heads3d.ts headLod.)
const LAYERS = [8, 5, 3] as const;
// (The noise its hairs are cut from: so many to a side.)
const NOISE = 64;
export const GROWN_NOISE_UNIT = 2;
const UNIT = 0;
export const GROWN_LOCS = [
	"aPos",
	"aNor",
	"aUv",
	"aBack",
	"aRoot",
	"aFace",
] as const;

// (A strand so many times as long as it is wide, in its noise.)
const STRAND_LONG = 7;
const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aNor;
in vec4 aUv;
in float aBack;
// (The root of its hair on his scalp, and which way his scalp faces there.)
in vec3 aRoot;
in float aFace;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
uniform sampler2D uPic;
uniform vec3 uHair;
// How far its hairs stand out of the mass of it, how flat they lie, how
// much they hang (see hairGrown.ts HairCut); where combed out from.
uniform float uLen;
uniform float uLie;
uniform float uFall;
uniform vec3 uWhorl;
uniform int uLayers;
uniform int uFirst;
out vec4 vUv;
out float vBack;
out float vFace;
out float vH;
out vec3 vN;
out vec3 vT;
out vec3 vS;
out vec3 vQ;
out vec3 vB;
${grownGlsl(true)}
void main() {
	float h = uLayers > 1 ? float(gl_InstanceID + uFirst) / float(uLayers - 1) : 0.0;
	vec3 n = normalize(aNor);
	// The way it is combed: out from its whorl along his head (and down,
	// as much as it hangs).
	vec3 w = aPos - uWhorl;
	vec3 t = w - n * dot(w, n);
	float tl = length(t);
	vec3 down = vec3(0.0, 1.0, 0.0);
	vec3 dn = down - n * dot(down, n);
	t = tl > 1e-3 ? t / tl : (length(dn) > 1e-3 ? normalize(dn) : vec3(0.0, 0.0, -1.0));
	if (uFall > 0.0 && length(dn) > 1e-3) {
		t = normalize(mix(t, normalize(dn), uFall * smoothstep(-0.2, 0.4, dot(normalize(w), down))));
	}
	// (Shorter where it thins out: his hairline, down a fade.)
	float d = grownAt(uPic, aUv, aBack, aFace, aRoot, 2.0, uHair);
	float len = uLen * mix(0.3, 1.0, smoothstep(0.05, 0.85, d));
	vec3 q = aPos + n * (h * len * mix(1.0, 0.55, uLie)) + t * (h * h * len * uLie * 0.9);
	vec3 p = uMid + uTurn * q;
	vN = uTurn * n;
	vT = uTurn * t;
	// Where in its strands: out from the whorl, round it - its hairs
	// leaning the way they are combed, layer on layer out.
	float far = length(w) - h * len * uLie * 0.85;
	// (Each hair so many times as long as it is wide.)
	vS = normalize(w) * 70.0 + vec3(0.31, 0.23, 0.17) * (far / ${STRAND_LONG.toFixed(1)});
	vQ = aPos - t * (h * len * uLie * 0.85) + n * (h * len * (1.0 - uLie));
	vUv = aUv;
	vBack = aBack;
	vFace = aFace;
	vH = h;
	vB = aRoot;
	float cs = cos(uAt.w);
	float sn = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * cs + p.y * sn,
		uAt.y + p.x * sn - p.y * cs,
		uAt.z + p.z,
		1.0
	);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler3D;
in vec4 vUv;
in float vBack;
in float vFace;
in float vH;
in vec3 vN;
in vec3 vT;
in vec3 vS;
in vec3 vQ;
in vec3 vB;
uniform sampler2D uPic;
uniform sampler3D uNoise;
uniform mat3 uSee;
uniform vec3 uHair;
uniform vec3 uTint;
uniform float uCoil;
uniform float uClump;
uniform float uRows;
uniform int uReal;
out vec4 oCol;
${REAL_LIT}${grownGlsl()}
void main() {
	float d = grownAt(uPic, vUv, vBack, vFace, vB, 0.5, uHair);
	// (Its edge in and out a little, hair by hair - not a line round it.)
	float wob = texture(uNoise, vQ / (${NOISE}.0 * 6.0) + 0.37).r;
	// (Not down a fade: there evenly shorter and thinner, no patches.)
	d = clamp(d + (wob - 0.5) * mix(1.1, 0.25, uCut.x) * d * (1.0 - d) * 2.0, 0.0, 1.0);
	if (d < 0.02) {
		oCol = vec4(0.0);
		return;
	}
	// Its hairs at this layer: those that reach out so far. Straight, long
	// thin strands out from its whorl, together in locks; coiled, little
	// knots, together in curls.
	float g = texture(uNoise, vS * vec3(1.0, 1.0, 1.0) / (${NOISE}.0 * 0.9)).r;
	float lock = texture(uNoise, vS / (${NOISE}.0 * 2.6 * uClump) + 0.53).r;
	float gc = texture(uNoise, vQ / (${NOISE}.0 * 1.2)).r;
	float curl = texture(uNoise, vQ / (${NOISE}.0 * 2.4 * uClump) + 0.19).r;
	// (Short down a fade, at his hairline: a stubble of it, no strands.)
	float iso = max(uCoil, 1.0 - smoothstep(0.3, 0.8, d));
	g = mix(g, gc, iso);
	lock = mix(lock, curl, iso);
	float strand = g * 0.6 + lock * 0.4;
	// (Cornrows: braids back over his head in rows, his scalp between.)
	if (uRows > 0.0) {
		// (Round his head from his middle - each row back over it.)
		float ar = atan(vB.x, -(vB.y + 30.0)) * 150.0;
		float r = abs(fract(ar / uRows) - 0.5) * 2.0;
		float braid = abs(fract(vB.z / (uRows * 0.8) + r * 0.5) - 0.5);
		d *= 1.0 - smoothstep(0.62, 0.86, r);
		strand = mix(strand, 1.0 - braid, 0.5) * (1.0 - r * 0.35);
	}
	// (Where it thins out - his hairline, down a fade - fewer of its hairs,
	// each as dark as any: so many of them as there is of it, not all of
	// them see-through.)
	// (Its hairs smaller than a pixel, far off: as much of each pixel as
	// there is of it, not some pixels hair and some not - no glitter.)
	float few = clamp((g - 0.5) * 2.4 + 0.5, 0.0, 1.0);
	float far = smoothstep(0.35, 1.1, mix(length(fwidth(vS)) / 0.9, length(fwidth(vQ)) / 1.2, iso));
	float full = mix(
		smoothstep(few - 0.12, few + 0.12, d * 1.15),
		smoothstep(0.04, 0.6, d),
		far
	);
	float a;
	if (vH <= 0.0) {
		// (At his head, its roots: as dense as it is - where it thins out,
		// so many of them; not patches, nor see-through.)
		a = full;
	} else {
		float reach = strand * mix(0.55, 1.08, d);
		a = smoothstep(vH - 0.1, vH + 0.04, reach) * full;
	}
	if (a < 0.02) {
		oCol = vec4(0.0);
		return;
	}
	vec3 n = normalize(vN);
	vec3 v = uSee[2];
	// (Down among it, in the shade of the rest: its roots dark, its ends in
	// the light.)
	// (Fair hair lets the light through it: its shade softer down among
	// it, the hairs of it less unlike one another.)
	float fair = smoothstep(0.25, 0.7, dot(uHair, vec3(0.3, 0.59, 0.11)));
	float ao = mix(mix(0.42, 0.66, fair), 1.0, smoothstep(0.0, 1.0, vH)) * mix(mix(0.75, 0.9, fair), 1.0, lock);
	// (Where it thins out, little over it to shade it.)
	ao = mix(ao, 0.85, 1.0 - smoothstep(0.3, 0.9, d));
	vec3 alb = uHair * mix(mix(0.8, 0.9, fair), mix(1.16, 1.08, fair), g);
	vec3 c = alb;
	if (uReal == 1) {
		c = realLit(alb * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), ${REAL_HAIR}, vec2(ao, mix(1.0, ao, 0.6))) / 255.0;
		// Its sheen along each hair (Kajiya-Kay, two of it - Marschner
		// 2003), broken up hair by hair; coils catch it here and there.
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 hv = v - up * dot(v, up);
		float hl = length(hv);
		hv = hl > 1e-4 ? hv / hl : vec3(0.0);
		vec3 side = normalize(uSee[0] - up * dot(uSee[0], up));
		vec3 K = normalize(up + hv * ${f(KEY_TOWARD)} - side * ${f(KEY_LEFT)});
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
			float lit = clamp(dot(n, K) * 0.7 + 0.3, 0.0, 1.0) * ao;
			float glint = mix(1.0, smoothstep(0.55, 0.85, g) * 0.6, uCoil);
			c += (vec3(s1) * 0.12 + sqrt(uHair) * s2 * 0.14) * lit * glint;
		}
	} else {
		c *= mix(0.6, 1.0, ao);
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint * a, a);
}`;

export type HairsGl = { prog: () => Prog | null | undefined };
export const hairsOnto = (gl: WebGL2RenderingContext): HairsGl => ({
	prog: compileSoon(gl, VERT, FRAG, GROWN_LOCS),
});

// A head's hair to draw: the head, its picture, the mesh his head was drawn
// with and its hair's triangles, as many layers as that mesh has.
export type HairDrawn = {
	head: HeadDrawn;
	grown: HeadGrown;
	ear: GrownEar;
	tex: WebGLTexture;
	vao: WebGLVertexArrayObject;
	n: number;
	lod: number;
};
export const hairsDraw = (
	gl: WebGL2RenderingContext,
	h: HairsGl,
	hairs: readonly HairDrawn[],
	noise: WebGLTexture,
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
) => {
	const prog = h.prog();
	if (!prog || hairs.length === 0) {
		return;
	}
	const { u } = prog;
	gl.useProgram(prog.p);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uPic"), UNIT);
	gl.uniform1i(u("uNoise"), GROWN_NOISE_UNIT);
	gl.activeTexture(gl.TEXTURE0 + GROWN_NOISE_UNIT);
	gl.bindTexture(gl.TEXTURE_3D, noise);
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	for (const hd of hairs) {
		const cut = CUTS[hd.grown.id];
		if (!cut || hd.n === 0) {
			continue;
		}
		const { at, pose, see } = hd.head;
		gl.bindTexture(gl.TEXTURE_2D, hd.tex);
		gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
		gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
		gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
		gl.uniformMatrix3fv(u("uSee"), false, see);
		const c = hd.grown.color;
		gl.uniform3f(u("uHair"), c[0] / 255, c[1] / 255, c[2] / 255);
		gl.uniform1f(u("uLen"), fuzzOf(cut));
		gl.uniform1f(u("uLie"), cut.lie);
		gl.uniform1f(u("uFall"), cut.fall ?? 0);
		gl.uniform3f(u("uWhorl"), cut.whorl[0], cut.whorl[1], cut.whorl[2]);
		gl.uniform1f(u("uCoil"), hd.grown.coil);
		gl.uniform1f(u("uClump"), cut.clump);
		gl.uniform1f(u("uRows"), cut.rows ?? 0);
		const [cu, ea, c2] = grownCut(hd.grown, hd.ear);
		gl.uniform4f(u("uCut"), ...cu);
		gl.uniform4f(u("uCut2"), ...c2);
		gl.uniform4f(u("uEar"), ...ea);
		const layers = LAYERS[Math.min(hd.lod, LAYERS.length - 1)]!;
		gl.uniform1i(u("uLayers"), layers);
		gl.bindVertexArray(hd.vao);
		gl.uniform1i(u("uFirst"), 0);
		gl.enable(gl.POLYGON_OFFSET_FILL);
		gl.polygonOffset(-1, -2);
		gl.drawElements(gl.TRIANGLES, hd.n, gl.UNSIGNED_SHORT, 0);
		gl.disable(gl.POLYGON_OFFSET_FILL);
		if (layers > 1) {
			gl.depthMask(false);
			gl.uniform1i(u("uFirst"), 1);
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				hd.n,
				gl.UNSIGNED_SHORT,
				0,
				layers - 1,
			);
			gl.depthMask(true);
		}
	}
	gl.bindVertexArray(null);
	gl.disable(gl.BLEND);
};

// HIS HAIR'S MASS ON THE GRAPHICS CARD, each of its meshes (see
// hairMass.ts): its points' numbers where the hairs' shaders take them
// (GROWN_LOCS, in order).
export const massVaos = (gl: WebGL2RenderingContext, mass: HairMass) =>
	mass.lods.map((l) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		const pts = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, pts);
		gl.bufferData(gl.ARRAY_BUFFER, l.points, gl.STATIC_DRAW);
		const stride = MASS_POINT * 4;
		(
			[
				[3, 0],
				[3, 12],
				[4, 24],
				[1, 40],
				[3, 44],
				[1, 56],
			] as const
		).forEach(([size, at], loc) => {
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, gl.FLOAT, false, stride, at);
		});
		const idx = gl.createBuffer();
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, idx);
		gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, l.idx, gl.STATIC_DRAW);
		gl.bindVertexArray(null);
		return { vao, n: l.idx.length, bufs: [pts, idx] };
	});
