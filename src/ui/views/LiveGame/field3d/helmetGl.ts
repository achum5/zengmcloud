import type { PicCanvas } from "../court3d/canvases.ts";
import { compileSoon, type Prog } from "../court3d/gpu/gl.ts";
import type { HeadDrawn } from "../court3d/gpu/heads3d.ts";
import { MAN_BONES_UNIT, MAN_SHADE_GLSL } from "../court3d/gpu/men.ts";
import { REAL_CLOTH, REAL_LEATHER, REAL_LIT } from "../court3d/meshGl.ts";
import { HAND_OF, HEAD_OF } from "../court3d/meshOcclude.ts";
import { seenPx } from "../court3d/resolution.ts";
import { parseColor } from "./color.ts";
import { capLods, type HelmetItem } from "./helmetCap.ts";
import type { MaskStyle } from "./kit.ts";

// HIS HELMET ON THE GRAPHICS CARD: made in Blender round the players' own
// heads (tools/court3d-football helmet.py: helmet.data.ts), one for
// everybody - every head as tall and as deep as every other, the helmet as
// much wider as he is - so all of them drawn off the same few points, each in
// his team's colors: its shell and the stripe over it, the logo on its sides,
// his facemask, his chin strap, a shield over his eyes. Turned and moved as
// his head is (see court3d/gpu/heads3d.ts headPose), lit as he is, and shiny.

export type HelmetFit = {
	shell: string;
	stripe?: string;
	stripeEdge?: string;
	mask: string;
	style: MaskStyle;
	strap?: string;
	visor?: "dark" | "clear";
	logo?: PicCanvas;
	// How wide his face is (his faces.js fatness, 0 - 1).
	fat?: number;
};

// (Where its stripe is, across from the middle; and the logo on its side:
// its middle - down, forward - and the most it is wide and tall. faces.js
// units, as his head: headGeo.ts.)
const STRIPE = { half: 15, edge: 7 };
const LOGO = { y: -92, z: -18, w: 172, h: 128 };
// (As fine as it is made for a head so big round on the picture, px.)
const FINE_R = [30, 11] as const;
const LOGO_UNIT = 0;

type Data = typeof import("./helmet.data.ts").HELMET_DATA;

// A phone's share for all the helmets, in faces (triangles). On a bigger
// machine there is no cap: see helmetsDraw's `coarse`.
export const PHONE_HELMETS = 30_000;

// Which level each helmet is drawn at, its size on screen cut down to fit the
// phone's share (helmetCap.ts). Every head that has a helmet, in order.
const itemsOf = (heads: readonly HeadDrawn[], d: Data): HelmetItem[] =>
	heads.map((head) => {
		const fit = head.own!.helmet!;
		const px = seenPx(head.r);
		return {
			px,
			at: px > FINE_R[0] ? 0 : px > FINE_R[1] ? 1 : 2,
			faces: d.lods.map(
				(L) =>
					(L.parts.base[1] +
						L.parts[fit.style][1] +
						(fit.visor !== undefined ? L.parts.visor[1] : 0)) /
					3,
			),
		};
	});
export const helmetLods = (
	heads: readonly HeadDrawn[],
	d: Data,
	most: number,
): number[] => capLods(itemsOf(heads, d), most);

let data: Data | undefined;
export const loadHelmet = async () => {
	data ??= (await import("./helmet.data.ts")).HELMET_DATA;
};

const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
const kind = (name: Data["kinds"][number], all: Data["kinds"]) =>
	all.indexOf(name);

const vert = (d: Data) => `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
in vec4 aPos;
in vec3 aNor;
in vec2 aOf;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
uniform float uWide;
uniform int uShade;
uniform int uOf;
out vec3 vN;
out vec3 vP;
flat out int vOf;
out vec2 vShade;
${MAN_SHADE_GLSL}
void main() {
	vP = aPos.xyz / ${f(d.pos)};
	vec3 p = uMid + uTurn * (vP * vec3(uWide, 1.0, 1.0));
	vN = uTurn * (aNor * vec3(1.0 / uWide, 1.0, 1.0));
	vOf = int(aOf.x + 0.5);
	vShade = uShade == 1 ? manShade(p, normalize(vN), uOf) : vec2(1.0);
	float lit = aOf.y / 255.0;
	vShade *= vec2(lit, smoothstep(0.1, 0.62, lit));
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;

const frag = (d: Data) => {
	const k = (name: Data["kinds"][number]) => kind(name, d.kinds);
	return `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vP;
flat in int vOf;
in vec2 vShade;
uniform mat3 uSee;
uniform vec3 uTint;
uniform int uReal;
uniform vec3 uShell;
uniform vec4 uStripe;
uniform vec4 uEdge;
uniform vec3 uMask;
uniform vec3 uStrap;
uniform float uVisor;
uniform highp sampler2D uLogo;
uniform vec4 uLogoAt;
out vec4 oCol;
${REAL_LIT}
// What is round him, as his shell gives it back: the ground, dark; the sky
// and the lights over the stands, brightest low over them.
vec3 round_(vec3 r) {
	float up = r.z;
	vec3 sky = mix(vec3(0.62, 0.68, 0.76), vec3(0.3, 0.36, 0.46), smoothstep(0.1, 0.9, up));
	vec3 stands = vec3(0.16, 0.16, 0.18);
	vec3 ground = vec3(0.1, 0.13, 0.09);
	vec3 c = mix(ground, stands, smoothstep(-0.16, 0.0, up));
	return mix(c, sky, smoothstep(0.16, 0.34, up));
}
float inked(float d, float px) {
	return clamp(d / max(px, 1e-4) + 0.5, 0.0, 1.0);
}
void main() {
	vec3 n = normalize(vN);
	vec3 v = uSee[2];
	if (dot(n, v) < 0.0 && vOf == ${k("visor")}) {
		n = -n;
	}
	vec3 c;
	// (How much of what is round him it gives back, looked at straight on; how
	// sharp the lights are in it.)
	float gloss = 0.0;
	float sharp = 60.0;
	int of = ${REAL_CLOTH};
	if (vOf == ${k("shell")}) {
		c = uShell;
		float x = abs(vP.x);
		float px = max(length(vec2(dFdx(vP.x), dFdy(vP.x))), 0.02);
		if (vP.y < 60.0) {
			float in_ = ${f(STRIPE.half)} - x;
			c = mix(c, uEdge.rgb, uEdge.a * inked(in_ + ${f(STRIPE.edge)}, px));
			c = mix(c, uStripe.rgb, uStripe.a * inked(in_, px));
		}
		if (uLogoAt.z > 0.0 && x > 60.0) {
			vec2 at = vec2((vP.x > 0.0 ? -1.0 : 1.0) * (vP.z - uLogoAt.y), vP.y - uLogoAt.x) / uLogoAt.zw + 0.5;
			if (all(greaterThan(at, vec2(0.0))) && all(lessThan(at, vec2(1.0)))) {
				vec4 t = texture(uLogo, at);
				c = c * (1.0 - t.a) + t.rgb;
			}
		}
		gloss = 0.05;
		sharp = 160.0;
		of = ${REAL_LEATHER};
	} else if (vOf == ${k("mask")}) {
		c = uMask;
		gloss = 0.04;
		of = ${REAL_LEATHER};
	} else if (vOf == ${k("trim")}) {
		c = vec3(0.075);
	} else if (vOf == ${k("pad")}) {
		c = vec3(0.11, 0.11, 0.12);
	} else if (vOf == ${k("strap")}) {
		c = uStrap;
	} else if (vOf == ${k("cup")}) {
		c = uStrap * 0.96;
		gloss = 0.025;
		of = ${REAL_LEATHER};
	} else if (vOf == ${k("clip")}) {
		c = vec3(0.13);
		gloss = 0.03;
		of = ${REAL_LEATHER};
	} else {
		c = vec3(0.03, 0.035, 0.05);
		gloss = 0.07;
		sharp = 220.0;
	}
	float a = 1.0;
	vec3 lit = c;
	if (uReal == 1) {
		lit = realLit(c * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), of, vShade) / 255.0;
	}
	if (gloss > 0.0) {
		float nv = max(0.0, dot(n, v));
		float back = gloss + (1.0 - gloss) * 0.55 * pow(1.0 - nv, 5.0);
		vec3 r = reflect(-v, n);
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 l1 = normalize(up * uLamps[0].x + normalize(v - up * v.z + 1e-4) * uLamps[0].y + uSee[0] * uLamps[0].z);
		vec3 l2 = normalize(up + 0.7 * v - 0.9 * uSee[0]);
		float s = pow(max(0.0, dot(r, l1)), sharp) + 0.45 * pow(max(0.0, dot(r, l2)), sharp * 1.4);
		vec3 on = round_(r) * back * mix(0.35, 1.0, vShade.x) + vec3(s * gloss * 9.0) * vShade.y;
		if (vOf == ${k("visor")}) {
			a = clamp(uVisor + back + s * 0.4, 0.0, 1.0);
			oCol = vec4((lit * uVisor + on) * uTint, a);
			return;
		}
		lit = lit * (1.0 - back) + on;
	}
	oCol = vec4(clamp(lit, 0.0, 1.0) * uTint, 1.0);
}`;
};
const LOCS = ["aPos", "aNor", "aOf"] as const;

type Lod = {
	vao: WebGLVertexArrayObject;
	parts: Data["lods"][number]["parts"];
};
type HelmetGl = {
	prog: () => Prog | null | undefined;
	lods: Lod[];
	logos: WeakMap<PicCanvas, WebGLTexture>;
};
const made = new WeakMap<WebGL2RenderingContext, HelmetGl>();

const bytes = (b64: string) => {
	const s = atob(b64);
	const out = new Uint8Array(s.length);
	for (let i = 0; i < s.length; i++) {
		out[i] = s.charCodeAt(i);
	}
	return out;
};
const onto = (gl: WebGL2RenderingContext, d: Data): HelmetGl => ({
	prog: compileSoon(gl, vert(d), frag(d), LOCS),
	lods: d.lods.map(({ points, idx, parts }) => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
		gl.bufferData(gl.ARRAY_BUFFER, bytes(points), gl.STATIC_DRAW);
		for (const [loc, size, type, norm, from] of [
			[0, 3, gl.SHORT, false, 0],
			[1, 3, gl.BYTE, true, 8],
			[2, 2, gl.UNSIGNED_BYTE, false, 6],
		] as const) {
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, norm, 12, from);
		}
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
		gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, bytes(idx), gl.STATIC_DRAW);
		gl.bindVertexArray(null);
		return { vao, parts };
	}),
	logos: new WeakMap(),
});
const logoOn = (gl: WebGL2RenderingContext, h: HelmetGl, pic: PicCanvas) => {
	let tex = h.logos.get(pic);
	if (!tex) {
		tex = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, tex);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pic);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		h.logos.set(pic, tex);
	}
	return tex;
};

// How much wider than the head it was made round his is, its padding as
// thick (heads so wide by how wide his face is: see headGeo.ts).
const PADS = 50;
const wideOf = (d: Data, fat = 0.5) =>
	(123 + 30 * fat + PADS) / (d.wide + PADS);

// (Whether they could be: their mesh in, what draws them made.)
// (What a phone's come to between them: see ownKit.ts facesOnHeads.)
export const helmetFaces = (every: readonly HeadDrawn[]): number => {
	const d = data;
	const heads = d ? every.filter(({ own }) => own?.helmet) : [];
	if (!d || heads.length === 0) {
		return 0;
	}
	const items = itemsOf(heads, d);
	return capLods(items, PHONE_HELMETS).reduce(
		(sum, li, i) => sum + items[i]!.faces[li]!,
		0,
	);
};
export const helmetsDraw = (
	gl: WebGL2RenderingContext,
	every: readonly HeadDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
	bones: WebGLTexture | null,
	coarse: boolean,
): boolean => {
	const heads = every.filter(({ own }) => own?.helmet);
	const d = data;
	if (heads.length === 0 || !d) {
		return heads.length === 0;
	}
	let h = made.get(gl);
	if (!h) {
		h = onto(gl, d);
		made.set(gl, h);
	}
	const prog = h.prog();
	if (!prog) {
		return false;
	}
	const { u } = prog;
	const shade = real && bones !== null;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uShade"), shade ? 1 : 0);
	gl.uniform1i(u("uBones"), MAN_BONES_UNIT);
	gl.uniform1i(u("uLogo"), LOGO_UNIT);
	if (shade) {
		gl.activeTexture(gl.TEXTURE0 + MAN_BONES_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, bones);
	}
	gl.activeTexture(gl.TEXTURE0 + LOGO_UNIT);
	const color = (name: string, c: string | undefined, four = false) => {
		const [r, g, b] = c ? parseColor(c) : [0, 0, 0];
		if (four) {
			gl.uniform4f(u(name), r / 255, g / 255, b / 255, c ? 1 : 0);
		} else {
			gl.uniform3f(u(name), r / 255, g / 255, b / 255);
		}
	};
	const pick = helmetLods(heads, d, coarse ? PHONE_HELMETS : Infinity);
	const shields: (() => void)[] = [];
	for (const [i, head] of heads.entries()) {
		const { at, see, off } = head;
		const pose = off ?? head.pose;
		const fit = head.own!.helmet!;
		const lod = h.lods[pick[i]!]!;
		const place = () => {
			gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
			gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
			gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
			gl.uniformMatrix3fv(u("uSee"), false, see);
			gl.uniform4fv(u("uLamps"), head.lit);
			gl.uniform1i(u("uMRow"), head.row);
			gl.uniform1i(u("uOf"), off ? (head.offHand ? HAND_OF[1] : 0) : HEAD_OF);
			gl.uniform1f(u("uWide"), wideOf(d, fit.fat));
			gl.bindVertexArray(lod.vao);
		};
		place();
		color("uShell", fit.shell);
		color("uStripe", fit.stripe, true);
		color("uEdge", fit.stripeEdge, true);
		color("uMask", fit.mask);
		color("uStrap", fit.strap ?? "#eeece6");
		const { logo } = fit;
		if (logo && logo.width > 0 && logo.height > 0) {
			const k = Math.min(LOGO.w / logo.width, LOGO.h / logo.height);
			gl.bindTexture(gl.TEXTURE_2D, logoOn(gl, h, logo));
			gl.uniform4f(
				u("uLogoAt"),
				LOGO.y,
				LOGO.z,
				logo.width * k,
				logo.height * k,
			);
		} else {
			gl.uniform4f(u("uLogoAt"), 0, 0, 0, 0);
		}
		for (const [from, n] of [lod.parts.base, lod.parts[fit.style]]) {
			gl.drawElements(gl.TRIANGLES, n, gl.UNSIGNED_SHORT, from * 2);
		}
		if (fit.visor) {
			const [from, n] = lod.parts.visor;
			shields.push(() => {
				place();
				gl.uniform1f(u("uVisor"), fit.visor === "dark" ? 0.86 : 0.05);
				gl.drawElements(gl.TRIANGLES, n, gl.UNSIGNED_SHORT, from * 2);
			});
		}
	}
	if (shields.length > 0) {
		// (Seen through: over what is behind them, hiding nothing after.)
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		gl.depthMask(false);
		for (const draw of shields) {
			draw();
		}
		gl.depthMask(true);
		gl.disable(gl.BLEND);
	}
	gl.bindVertexArray(null);
	return true;
};
