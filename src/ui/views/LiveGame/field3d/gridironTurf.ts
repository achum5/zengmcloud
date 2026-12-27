import {
	makeCanvas,
	pen2d,
	type PicCanvas,
	type PicSource,
} from "../court3d/canvases.ts";
import type { Camera } from "../court3d/camera.ts";
import { compileSoon, type ProgSoon } from "../court3d/gpu/gl.ts";
import type { TexturedPlane } from "../court3d/planes.ts";
import { makeCourtRng } from "../courtRng.ts";
import { parseColor } from "./color.ts";
import {
	END_ZONE_PLANES,
	MID_LOGO_PLANE,
	paintEndZone,
	paintMidLogo,
	paintNumbers,
	type FieldStyle,
} from "./fieldPaint.ts";
import {
	BORDER,
	COACH_LINE,
	FIELD_L,
	FIELD_W,
	GOAL_L,
	GOAL_R,
	HASH_IN,
	HASH_LEN,
	LIMIT_LINE,
	LINE_W,
	MID_Y,
	TEAM_AREA,
	YD,
} from "./geometry.ts";

// THE FIELD ON THE GRAPHICS CARD: one flat piece of ground, its grass worked
// out for every pixel - blades up close, mowed stripes from the stands - and
// its lines with it, crisp however near or far they are; what is painted on it
// (the end zones, the numbers, the logo: see fieldPaint.ts) laid over the same
// grass, so it all looks like paint on it.

// The grass, close up: one square of it this many feet across, over and over
// (and again bigger and turned, so that nobody sees it repeat).
const GRASS_PX = 512;
const GRASS_FT = 2.6;
const paintGrass = (seed: string): PicCanvas => {
	const c = makeCanvas(GRASS_PX, GRASS_PX);
	const g = pen2d(c)!;
	const rng = makeCourtRng(`blades|${seed}`);
	// (Dark down between the blades, and then the blades themselves, the
	// lowest first, each a thin stroke bent over its own way.)
	g.fillStyle = "#3c3c3c";
	g.fillRect(0, 0, GRASS_PX, GRASS_PX);
	g.lineCap = "round";
	const many = 15_000;
	const ft = GRASS_PX / GRASS_FT;
	for (let i = 0; i < many; i++) {
		const up = i / many;
		const x = rng() * GRASS_PX;
		const y = rng() * GRASS_PX;
		const long = (0.05 + 0.07 * rng()) * ft;
		// (Most of them lying the way it was mowed.)
		const way =
			Math.PI / 2 +
			(rng() + rng() + rng() - 1.5) * 1.9 +
			(rng() < 0.12 ? 2 : 0);
		const bend = (rng() - 0.5) * long * 0.7;
		const dx = Math.cos(way) * long;
		const dy = Math.sin(way) * long;
		const light = Math.round(70 + 105 * up + 58 * (rng() - 0.5));
		g.strokeStyle = `rgb(${light}, ${light}, ${light})`;
		g.lineWidth = (0.007 + 0.008 * rng()) * ft;
		// (Over the square's edges and in at the other side.)
		for (const ox of x < 40
			? [0, GRASS_PX]
			: x > GRASS_PX - 40
				? [0, -GRASS_PX]
				: [0]) {
			for (const oy of y < 40
				? [0, GRASS_PX]
				: y > GRASS_PX - 40
					? [0, -GRASS_PX]
					: [0]) {
				g.beginPath();
				g.moveTo(x + ox, y + oy);
				g.quadraticCurveTo(
					x + ox + dx / 2 - (dy / long) * bend,
					y + oy + dy / 2 + (dx / long) * bend,
					x + ox + dx,
					y + oy + dy,
				);
				g.stroke();
			}
		}
	}
	return c;
};

const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
// (Both programs': the grass at a spot - how light it is, 1 as it is all
// told - and the light over the field.)
const GROUND = `
uniform sampler2D uGrass;
uniform vec3 uEye;
uniform vec4 uBall;
float hash(vec2 p) {
	vec3 q = fract(vec3(p.xyx) * 0.1031);
	q += dot(q, q.yzx + 33.33);
	return fract((q.x + q.y) * q.z);
}
float noise(vec2 p) {
	vec2 i = floor(p);
	vec2 u = fract(p);
	u = u * u * (3.0 - 2.0 * u);
	return mix(mix(hash(i), hash(i + vec2(1.0, 0.0)), u.x),
		mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), u.x), u.y);
}
float blades(vec2 at) {
	float a = texture(uGrass, at / ${f(GRASS_FT)}).r;
	vec2 b = vec2(at.x * 0.8 - at.y * 0.6, at.x * 0.6 + at.y * 0.8);
	float c = texture(uGrass, b / ${f(GRASS_FT * 3.7)} + 0.37).r;
	return 1.0 + (a - 0.47) * 1.15 + (c - 0.47) * 0.5;
}
// (Worn and grown unevenly, in patches of a yard or two.)
float patches(vec2 at) {
	return (noise(at * 0.35) - 0.5) * 0.6 + (noise(at * 0.09 + 7.0) - 0.5) * 0.8;
}
// (The banks of lights: brightest over the middle of the field.)
float lights(vec2 at) {
	vec2 m = (at - vec2(${f(FIELD_L / 2)}, ${f(FIELD_W / 2)})) / vec2(330.0, 190.0);
	return 1.05 - 0.24 * smoothstep(0.1, 1.3, dot(m, m));
}
// (The ball's own shadow, or its two: darkest where it is low.)
float ballShade(vec2 at) {
	float up = max(0.0, uBall.z - 0.3);
	float soft = 0.32 + up * 0.09;
	float s = 0.0;
	vec2 a = at - uBall.xy - vec2(uBall.w, 0.0);
	s += exp(-dot(a, a) / (soft * soft)) * 0.62 / (1.0 + up * 0.5);
	return 1.0 - s;
}
`;
const VERT = `#version 300 es
precision highp float;
in vec2 aAt;
uniform mat4 uView;
uniform vec4 uOn;
out vec2 vAt;
out vec2 vOf;
void main() {
	vOf = aAt;
	vAt = uOn.xy + aAt * uOn.zw;
	gl_Position = uView * vec4(vAt, 0.0, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec2 vAt;
uniform vec3 uTurf;
uniform vec3 uAround;
uniform vec3 uLine;
uniform float uStripe;
out vec4 oCol;
${GROUND}
vec2 px;
// How much of this pixel is between a and b, along one way of it.
float inside(float x, float a, float b, float w) {
	return max(0.0, min(x + w * 0.5, b) - max(x - w * 0.5, a)) / w;
}
float box(vec2 p, vec4 b) {
	return inside(p.x, b.x, b.z, px.x) * inside(p.y, b.y, b.w, px.y);
}
void main() {
	vec2 p = vAt;
	px = max(fwidth(p), vec2(1e-3));
	bool on = p.x > ${f(-BORDER)} && p.x < ${f(FIELD_L + BORDER)} && p.y > ${f(-BORDER)} && p.y < ${f(FIELD_W + BORDER)};
	float grass = blades(p);
	float worn = patches(p);
	vec3 c = on ? uTurf : uAround;
	// Mowed: every five yards the blades lie the other way, and give back
	// more of the light, or less.
	float across = p.x / ${f(5 * YD)};
	float w = px.x / ${f(5 * YD)} + 0.012;
	float tri = abs(fract(across * 0.5) - 0.5) * 2.0 - 0.5;
	float lie = clamp(tri / w, -1.0, 1.0);
	c *= 1.0 + (on ? 1.0 : 0.4) * uStripe * lie;
	c *= 1.0 + 0.16 * worn;
	c.rg *= vec2(1.0 + 0.07 * worn, 1.0 + 0.015 * worn);
	c *= mix(1.0, grass, 0.92);
	// Its lines.
	float line = box(p, vec4(${[-BORDER, -BORDER, FIELD_L + BORDER, FIELD_W + BORDER].map(f).join(", ")}))
		- box(p, vec4(0.0, 0.0, ${f(FIELD_L)}, ${f(FIELD_W)}));
	line += box(p, vec4(${f(GOAL_L - 8 / 12)}, 0.0, ${f(GOAL_L)}, ${f(FIELD_W)}));
	line += box(p, vec4(${f(GOAL_R)}, 0.0, ${f(GOAL_R + 8 / 12)}, ${f(FIELD_W)}));
	if (p.x > ${f(GOAL_L + 1)} && p.x < ${f(GOAL_R - 1)}) {
		float yard = (p.x - ${f(GOAL_L)}) / ${f(YD)};
		float five = floor(yard / 5.0 + 0.5) * 5.0;
		float near = floor(yard + 0.5);
		float half_ = ${f(LINE_W / 2)};
		if (five > 0.5 && five < 99.5) {
			float d = p.x - ${f(GOAL_L)} - five * ${f(YD)};
			line += inside(d, -half_, half_, px.x) * inside(p.y, ${f(8 / 12)}, ${f(FIELD_W - 8 / 12)}, px.y);
		}
		float d = p.x - ${f(GOAL_L)} - near * ${f(YD)};
		float tick = inside(d, -half_, half_, px.x);
		if (mod(near, 5.0) > 0.5) {
			float y = min(p.y, ${f(FIELD_W)} - p.y);
			line += tick * (inside(y, ${f(8 / 12)}, ${f(8 / 12 + HASH_LEN)}, px.y)
				+ inside(y, ${f(HASH_IN - HASH_LEN)}, ${f(HASH_IN)}, px.y));
		}
		if (near < 2.5 && near > 1.5 || near > 97.5 && near < 98.5) {
			line += tick * inside(p.y, ${f(MID_Y - YD / 2)}, ${f(MID_Y + YD / 2)}, px.y);
		}
	}
	float off = max(-p.y, p.y - ${f(FIELD_W)});
	float yellow = 0.0;
	if (off > ${f(BORDER)}) {
		bool team = p.x > ${f(TEAM_AREA[0])} && p.x < ${f(TEAM_AREA[1])};
		yellow = team
			? inside(off, ${f(COACH_LINE)}, ${f(COACH_LINE + 8 / 12)}, px.y)
			: inside(off, ${f(LIMIT_LINE)}, ${f(LIMIT_LINE + 4 / 12)}, px.y) * step(fract(p.x / 6.0), 0.5);
	}
	// (Paint: on the tips of the blades, less of it down between them.)
	float held = 0.8 + 0.2 * smoothstep(0.6, 1.05, grass);
	vec3 paint = mix(uLine, vec3(0.93, 0.78, 0.13), yellow) * (0.86 + 0.14 * grass);
	c = mix(c, paint, clamp(line + yellow, 0.0, 1.0) * held);
	c *= lights(p) * ballShade(p);
	// (Far off, some of the light of the air in front of it.)
	float away = length(uEye - vec3(p, 0.0));
	c = mix(c, vec3(0.36, 0.42, 0.44), 0.1 * smoothstep(150.0, 600.0, away));
	oCol = vec4(c, 1.0);
}`;
const MARK = `#version 300 es
precision highp float;
precision highp int;
in vec2 vAt;
in vec2 vOf;
uniform sampler2D uPic;
uniform float uHeld;
out vec4 oCol;
${GROUND}
void main() {
	vec4 t = texture(uPic, vOf, -0.6);
	float grass = blades(vAt);
	float held = uHeld * (0.82 + 0.18 * smoothstep(0.6, 1.05, grass));
	vec3 c = t.rgb / max(t.a, 1e-3) * (0.8 + 0.2 * grass) * (1.0 + 0.05 * patches(vAt));
	oCol = vec4(c * lights(vAt) * ballShade(vAt), 1.0) * (t.a * held);
}`;

type Mark = {
	on: [number, number, number, number];
	tex: WebGLTexture;
	held: number;
};
export type Turf = {
	draw: (
		gl: WebGL2RenderingContext,
		cam: Camera,
		view: Float32Array,
		ball: { x: number; y: number; z: number } | undefined,
	) => boolean;
};

// A picture put on the card, all its sizes.
export const picTexture = (
	gl: WebGL2RenderingContext,
	pic: PicSource,
	how: { repeat?: boolean } = {},
): WebGLTexture => {
	const t = gl.createTexture()!;
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		pic as HTMLCanvasElement,
	);
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	gl.generateMipmap(gl.TEXTURE_2D);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	const wrap = how.repeat ? gl.REPEAT : gl.CLAMP_TO_EDGE;
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, wrap);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, wrap);
	const fine = gl.getExtension("EXT_texture_filter_anisotropic");
	if (fine) {
		gl.texParameterf(
			gl.TEXTURE_2D,
			fine.TEXTURE_MAX_ANISOTROPY_EXT,
			Math.min(8, gl.getParameter(fine.MAX_TEXTURE_MAX_ANISOTROPY_EXT)),
		);
	}
	gl.bindTexture(gl.TEXTURE_2D, null);
	return t;
};
export const rgb1 = (c: string): [number, number, number] => {
	const [r, g, b] = parseColor(c);
	return [r / 255, g / 255, b / 255];
};

// (Grass as a camera has it: the field's own green, less of a paint pot's.)
const grown = ([r, g, b]: readonly [number, number, number]) => {
	const l = 0.2126 * r + 0.7152 * g + 0.0722 * b;
	const k = 0.62;
	return [
		(l + (r - l) * k) * 1.02,
		(l + (g - l) * k) * 0.93,
		(l + (b - l) * k) * 0.84,
	] as const;
};

export const makeTurf = (
	gl: WebGL2RenderingContext,
	style: FieldStyle,
	seed: string,
	logo?: PicSource,
): Turf => {
	const progs: ProgSoon[] = [
		compileSoon(gl, VERT, FRAG, ["aAt"]),
		compileSoon(gl, VERT, MARK, ["aAt"]),
	];
	const grass = picTexture(gl, paintGrass(seed), { repeat: true });
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const buf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.bufferData(
		gl.ARRAY_BUFFER,
		new Float32Array([0, 0, 1, 0, 0, 1, 1, 1]),
		gl.STATIC_DRAW,
	);
	gl.enableVertexAttribArray(0);
	gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
	gl.bindVertexArray(null);
	const marks: Mark[] = [];
	const texs = new Map<PicSource, WebGLTexture>();
	const lay = (plane: TexturedPlane, pic: PicSource, held = 1) => {
		let tex = texs.get(pic);
		if (!tex) {
			tex = picTexture(gl, pic);
			texs.set(pic, tex);
		}
		marks.push({
			on: [
				plane.origin.x,
				plane.origin.y,
				plane.w * plane.alongX.x,
				plane.h * plane.alongY.y,
			],
			tex,
			held,
		});
	};
	lay(END_ZONE_PLANES[0], paintEndZone(style, 0));
	lay(END_ZONE_PLANES[1], paintEndZone(style, 1));
	if (logo) {
		lay(MID_LOGO_PLANE, paintMidLogo(logo), 0.95);
	}
	for (const m of paintNumbers(style)) {
		lay(m.plane, m.img);
	}
	const turf = grown(rgb1(style.turf));
	const around = grown(rgb1(style.surround));
	const line = rgb1(style.lines);
	return {
		draw: (_, cam, view, ball) => {
			const ground = progs[0]!();
			const mark = progs[1]!();
			if (!ground || !mark) {
				return false;
			}
			gl.bindVertexArray(vao);
			gl.activeTexture(gl.TEXTURE0);
			gl.bindTexture(gl.TEXTURE_2D, grass);
			const both = (p: typeof ground) => {
				gl.useProgram(p.p);
				gl.uniformMatrix4fv(p.u("uView"), false, view);
				gl.uniform1i(p.u("uGrass"), 0);
				gl.uniform3f(p.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
				gl.uniform4f(
					p.u("uBall"),
					ball?.x ?? -999,
					ball?.y ?? -999,
					ball?.z ?? 0,
					0,
				);
			};
			both(ground);
			gl.uniform4f(ground.u("uOn"), -140, -130, FIELD_L + 280, FIELD_W + 260);
			gl.uniform3f(ground.u("uTurf"), ...turf);
			gl.uniform3f(ground.u("uAround"), ...around);
			gl.uniform3f(ground.u("uLine"), ...line);
			gl.uniform1f(ground.u("uStripe"), style.stripe);
			gl.enable(gl.DEPTH_TEST);
			gl.depthMask(true);
			gl.disable(gl.BLEND);
			gl.disable(gl.CULL_FACE);
			gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
			both(mark);
			gl.enable(gl.BLEND);
			gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
			gl.depthMask(false);
			gl.disable(gl.DEPTH_TEST);
			gl.uniform1i(mark.u("uPic"), 1);
			gl.activeTexture(gl.TEXTURE1);
			for (const m of marks) {
				gl.bindTexture(gl.TEXTURE_2D, m.tex);
				gl.uniform4f(mark.u("uOn"), ...m.on);
				gl.uniform1f(mark.u("uHeld"), m.held);
				gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
			}
			gl.activeTexture(gl.TEXTURE0);
			gl.disable(gl.BLEND);
			gl.depthMask(true);
			gl.enable(gl.DEPTH_TEST);
			gl.bindVertexArray(null);
			return true;
		},
	};
};
