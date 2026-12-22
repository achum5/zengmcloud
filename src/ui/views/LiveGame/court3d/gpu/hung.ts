import type { Camera } from "../camera.ts";
import { bowlMatrix } from "../bowlData.ts";
import type { PicCanvas } from "../canvases.ts";
import type { Pt3 } from "../geometry.ts";
import { type Lamps, LIT_FLOATS, litBy } from "../lamps.ts";
import { REAL_CLOTH, REAL_LIT } from "../meshGl.ts";
import { sendPicture } from "./cardSize.ts";
import { buffer, compileSoon, type Prog } from "./gl.ts";

// A JERSEY HELD UP BY ITS SHOULDERS, ON THE GRAPHICS CARD: sewn and let hang
// from two hands by Blender's cloth (see tools/court3d-arena/jersey.py) -
// its neck sagging between them, its sides falling away, folds down from
// where it is held -, his team's own on it (see hungJersey.ts), lit as the
// men are (see meshGl.ts realLit), and there among them as it is: drawn
// before them, how near each point of it is kept, his hands in front of it
// and the rest of him behind. It swings as his hands bring it up.
//
// The file's shape: see jersey.py.

type Hung = {
	unit: number;
	apart: number;
	points: ArrayBuffer;
	index: Uint16Array;
	fine: number;
	coarse: number;
};
const HEADER = 28;
const POINT = 16;
export const parseHung = (buf: ArrayBuffer): Hung => {
	const dv = new DataView(buf);
	if (dv.getUint32(0, false) !== 0x48554e47 || dv.getUint32(4, true) !== 1) {
		throw new Error("not a hung jersey");
	}
	const n = dv.getUint32(8, true);
	const fine = dv.getUint32(12, true);
	const coarse = dv.getUint32(16, true);
	const end = HEADER + n * POINT;
	return {
		unit: dv.getFloat32(20, true),
		apart: dv.getFloat32(24, true),
		points: buf.slice(HEADER, end),
		index: new Uint16Array(buf.slice(end, end + (fine + coarse) * 2)),
		fine,
		coarse,
	};
};

// Fetched once a visit (bump v when its tool is run again).
const FILE = "/img/arena/jersey.bin?v=1";
let loaded: Hung | undefined;
let loading: Promise<void> | undefined;
export const loadHung = (): Promise<void> =>
	(loading ??= (async () => {
		try {
			const r = await fetch(FILE);
			if (r.ok) {
				loaded = parseHung(await r.arrayBuffer());
			}
		} catch {
			// (Asked for again the next time one is held up.)
			loading = undefined;
		}
	})());

const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec2 aUv;
in vec3 aNor;
in float aLight;
uniform mat4 uM;
uniform float uUnit;
// Where the middle of it is between his hands, the way across it from the
// hand on the left as its back is seen, the way its back faces, up it (each
// a foot of it long).
uniform vec3 uO;
uniform vec3 uX;
uniform vec3 uY;
uniform vec3 uZ;
// Swung: how far out its foot is, and across (feet).
uniform vec2 uSwing;
uniform float uFlip;
uniform float uLong;
// (As much bigger than it was sewn as his hands are farther apart.)
uniform float uGrown;
out vec3 vN;
out vec3 vW;
out vec2 vUv;
out float vLight;
flat out float vBack;
void main() {
	vec3 p = aPos * uUnit * uGrown;
	vec3 n = aNor;
	p.x *= uFlip;
	n.x *= uFlip;
	float down = max(0.0, -p.z / uLong);
	p.y += uSwing.x * down * down;
	p.x += uSwing.y * down * down;
	vec3 w = uO + uX * p.x + uY * p.y + uZ * p.z;
	vN = uX * n.x + uY * n.y + uZ * n.z;
	vW = w;
	vUv = vec2(uFlip < 0.0 ? 1.0 - aUv.x : aUv.x, aUv.y);
	float a = floor(aLight + 0.5);
	vBack = mod(a, 2.0) < 0.5 ? 1.0 : 0.0;
	vLight = floor(a / 2.0) / 127.0;
	gl_Position = uM * vec4(w, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vW;
in vec2 vUv;
in float vLight;
flat in float vBack;
uniform sampler2D uPic;
uniform vec3 uPlain;
uniform vec3 uToward;
uniform vec3 uRight;
uniform vec3 uTint;
uniform vec3 uEye;
out vec4 oCol;
${REAL_LIT}
void main() {
	vec3 n = normalize(vN);
	bool out_ = dot(n, uEye - vW) >= 0.0;
	vec3 pic = texture(uPic, vUv).rgb;
	// (Its back's own side painted; its inside, its front: its color.)
	vec3 a = out_ && vBack > 0.5 ? pic : uPlain * (out_ ? 1.0 : 0.72);
	if (!out_) {
		n = -n;
	}
	vec3 c = realLit(
		a * 255.0,
		n,
		uToward,
		uRight,
		vec3(0.0, 0.0, 1.0),
		${REAL_CLOTH},
		vec2(vLight, mix(1.0, vLight, 0.6))
	) / 255.0;
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;
const LIT = new Float32Array(LIT_FLOATS);
const LOCS = ["aPos", "aUv", "aNor", "aLight"];

type Card = {
	prog: () => Prog | null | undefined;
	vao?: WebGLVertexArrayObject;
	of?: Hung;
	pics: Map<PicCanvas, WebGLTexture>;
	lost?: boolean;
};
const cards = new WeakMap<WebGL2RenderingContext, Card>();

const start = (gl: WebGL2RenderingContext, h: Hung) => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	buffer(gl, new Uint8Array(h.points));
	const at = (
		k: number,
		size: number,
		type: number,
		normalized: boolean,
		offset: number,
	) => {
		gl.enableVertexAttribArray(k);
		gl.vertexAttribPointer(k, size, type, normalized, POINT, offset);
	};
	at(0, 3, gl.SHORT, false, 0);
	at(1, 2, gl.UNSIGNED_SHORT, true, 8);
	at(2, 3, gl.BYTE, true, 12);
	at(3, 1, gl.UNSIGNED_BYTE, false, 15);
	buffer(gl, h.index, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);
	return vao;
};

// One held up: the corner of it in each of his hands (in the room), what is
// on it and the color it is made in, how it swings (feet, at its foot: the
// way its back faces, and across it), which way round its folds are.
export type HungOne = {
	r: Pt3;
	l: Pt3;
	pic: PicCanvas;
	plain: string;
	swing: readonly [number, number];
	flip: boolean;
};

const rgb01 = (hex: string): [number, number, number] => {
	const n = Number.parseInt(hex.slice(1, 7), 16) || 0;
	return [((n >> 16) & 255) / 255, ((n >> 8) & 255) / 255, (n & 255) / 255];
};
// (Drawn as fine as it was sewn within this many feet of the camera, for
// the width of the picture there.)
const FINE_ACROSS = 13;

// DRAWN into the picture W x H, `tint` the room's light on the men (see
// scene.ts Venue.tint) and that room's `lamps`. False if it can't be yet.
export const hungDraw = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	ones: readonly HungOne[],
	tint: readonly number[],
	lamps?: Lamps,
): boolean => {
	let c = cards.get(gl);
	if (!c) {
		c = { prog: compileSoon(gl, VERT, FRAG, LOCS), pics: new Map() };
		cards.set(gl, c);
		const mine = c;
		gl.canvas.addEventListener?.("webglcontextlost", () => {
			mine.lost = true;
		});
	}
	if (c.lost) {
		return true;
	}
	void loadHung();
	const prog = c.prog();
	if (prog === null) {
		return true;
	}
	if (!prog || !loaded) {
		return false;
	}
	if (!c.vao || c.of !== loaded) {
		c.vao = start(gl, loaded);
		c.of = loaded;
	}
	const u = prog.u;
	gl.useProgram(prog.p);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.uniformMatrix4fv(u("uM"), false, bowlMatrix(cam));
	gl.uniform1f(u("uUnit"), loaded.unit);
	gl.uniform1f(u("uLong"), 2.5);
	gl.uniform3f(u("uTint"), tint[0] ?? 1, tint[1] ?? 1, tint[2] ?? 1);
	gl.uniform3f(u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
	const level = Math.hypot(cam.fwd.x, cam.fwd.y) || 1;
	const toward = [-cam.fwd.x / level, -cam.fwd.y / level, 0] as const;
	const right = [cam.right.x, cam.right.y, cam.right.z] as const;
	gl.uniform3f(u("uToward"), ...toward);
	gl.uniform3f(u("uRight"), ...right);
	gl.activeTexture(gl.TEXTURE0);
	gl.uniform1i(u("uPic"), 0);
	gl.bindVertexArray(c.vao);
	for (const one of ones) {
		// (His right hand on the left of it, its back seen: across it from
		// his right to his left.)
		const dx = one.l.x - one.r.x;
		const dy = one.l.y - one.r.y;
		const dz = one.l.z - one.r.z;
		const long = Math.hypot(dx, dy, dz) || 1;
		const flat = Math.hypot(dx, dy) || 1;
		const X = [dx / long, dy / long, dz / long] as const;
		// (Its back out from him, level; up it, up - it hangs.)
		const Y = [-dy / flat, dx / flat, 0] as const;
		const O = {
			x: (one.r.x + one.l.x) / 2,
			y: (one.r.y + one.l.y) / 2,
			z: (one.r.z + one.l.z) / 2 + 0.035,
		};
		gl.uniform3f(u("uO"), O.x, O.y, O.z);
		gl.uniform4fv(u("uLamps"), litBy(lamps, O, toward, right, LIT));
		gl.uniform3f(u("uX"), ...X);
		gl.uniform3f(u("uY"), ...Y);
		gl.uniform3f(u("uZ"), 0, 0, 1);
		gl.uniform2f(u("uSwing"), ...one.swing);
		gl.uniform1f(u("uGrown"), long / loaded.apart);
		gl.uniform1f(u("uFlip"), one.flip ? -1 : 1);
		gl.uniform3f(u("uPlain"), ...rgb01(one.plain));
		let tex = c.pics.get(one.pic);
		if (!tex) {
			tex = gl.createTexture();
			c.pics.set(one.pic, tex);
			gl.bindTexture(gl.TEXTURE_2D, tex);
			sendPicture(
				gl,
				tex,
				one.pic,
				(p) => {
					gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
					gl.texImage2D(
						gl.TEXTURE_2D,
						0,
						gl.RGBA,
						gl.RGBA,
						gl.UNSIGNED_BYTE,
						p,
					);
				},
				{ mips: true },
			);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_MIN_FILTER,
				gl.LINEAR_MIPMAP_LINEAR,
			);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		} else {
			gl.bindTexture(gl.TEXTURE_2D, tex);
		}
		const far = Math.hypot(cam.pos.x - O.x, cam.pos.y - O.y, cam.pos.z - O.z);
		const fine = far < FINE_ACROSS;
		gl.drawElements(
			gl.TRIANGLES,
			fine ? loaded.fine : loaded.coarse,
			gl.UNSIGNED_SHORT,
			fine ? 0 : loaded.fine * 2,
		);
	}
	gl.bindVertexArray(null);
	return true;
};
