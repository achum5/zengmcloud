// THE CARD'S OWN SPEED, CHECKED (for the log): the same small sums done
// on the card each time - a square of pixels, each worked out the same
// long way - and how long the card took over them, waited for. Like the
// page's speed check (see meter.ts), what it says is how fast the card is
// going, not how much the picture asks of it. (On Alex's iPhone,
// 2026-12-04, every game's frames took the card 8 to 10 ms for the first
// minute or so and 13 to 17 ms after that, with the same faces drawn, no
// faster at fewer pixels, and the card through each frame before the next
// was begun, every time it was asked: a card slowed by the phone itself, or
// one with more to do on the same picture - this tells which.)

import { compileSoon, type Prog } from "./gl.ts";

const SIZE = 256;
// (Each pixel's sums, so many times over.)
// (About 8 ms on Alex's iPhone: Safari tells the time to the ms, so a
// card a third slower shows as 3 ms more. At 800, 2 to 6 ms, too close to
// tell in a log of 2026-12-04.)
const ROUNDS = 1600;

const VERT = `#version 300 es
void main() {
	vec2 p = vec2(gl_VertexID == 1 ? 3.0 : -1.0, gl_VertexID == 2 ? 3.0 : -1.0);
	gl_Position = vec4(p, 0.0, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
uniform float uSeed;
out vec4 color;
void main() {
	vec4 v = vec4(gl_FragCoord.xy * 0.01, uSeed, 1.0);
	for (int i = 0; i < ${ROUNDS}; i++) {
		v = fract(v * 1.0007 + v.yzwx * 0.37 + 0.11);
	}
	color = v;
}`;

type Speed = {
	prog: () => Prog | null | undefined;
	fb: WebGLFramebuffer;
	tex: WebGLTexture;
	vao: WebGLVertexArrayObject;
};
const made = new WeakMap<WebGL2RenderingContext, Speed>();
const ONE = new Uint8Array(4);

// (Its program made while the card goes on drawing: see gl.ts compileSoon.)
const speedOf = (gl: WebGL2RenderingContext): Speed => {
	let s = made.get(gl);
	if (s) {
		return s;
	}
	const unit = gl.getParameter(gl.ACTIVE_TEXTURE) as number;
	const was = gl.getParameter(gl.TEXTURE_BINDING_2D) as WebGLTexture | null;
	const tex = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA8, SIZE, SIZE);
	gl.bindTexture(gl.TEXTURE_2D, was);
	gl.activeTexture(unit);
	const fbWas = gl.getParameter(
		gl.FRAMEBUFFER_BINDING,
	) as WebGLFramebuffer | null;
	const fb = gl.createFramebuffer();
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		tex,
		0,
	);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fbWas);
	s = {
		prog: compileSoon(gl, VERT, FRAG),
		fb,
		tex,
		vao: gl.createVertexArray(),
	};
	made.set(gl, s);
	return s;
};

const CAPS = [
	"SCISSOR_TEST",
	"DEPTH_TEST",
	"STENCIL_TEST",
	"BLEND",
	"CULL_FACE",
] as const;

// The card waited for first (see scene.ts waitCard), then the sums sent
// and waited for: ms. Everything it changed on the card put back as it was.
export const cardSpeed = (gl: WebGL2RenderingContext): number | undefined => {
	const s = speedOf(gl);
	const pr = s.prog();
	if (!pr) {
		return undefined;
	}
	const on = CAPS.map((c) => gl.isEnabled(gl[c]));
	const fb = gl.getParameter(gl.FRAMEBUFFER_BINDING) as WebGLFramebuffer | null;
	const view = gl.getParameter(gl.VIEWPORT) as Int32Array;
	const prog = gl.getParameter(gl.CURRENT_PROGRAM) as WebGLProgram | null;
	const vao = gl.getParameter(
		gl.VERTEX_ARRAY_BINDING,
	) as WebGLVertexArrayObject | null;
	const mask = gl.getParameter(gl.COLOR_WRITEMASK) as boolean[];
	for (const c of CAPS) {
		gl.disable(gl[c]);
	}
	gl.colorMask(true, true, true, true);
	gl.bindFramebuffer(gl.FRAMEBUFFER, s.fb);
	gl.viewport(0, 0, SIZE, SIZE);
	gl.useProgram(pr.p);
	gl.uniform1f(pr.u("uSeed"), Math.random());
	gl.bindVertexArray(s.vao);
	const from = performance.now();
	gl.drawArrays(gl.TRIANGLES, 0, 3);
	gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, ONE);
	const ms = performance.now() - from;
	gl.bindVertexArray(vao);
	gl.useProgram(prog);
	gl.viewport(view[0]!, view[1]!, view[2]!, view[3]!);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.colorMask(mask[0]!, mask[1]!, mask[2]!, mask[3]!);
	CAPS.forEach((c, i) => {
		if (on[i]) {
			gl.enable(gl[c]);
		}
	});
	return ms;
};
