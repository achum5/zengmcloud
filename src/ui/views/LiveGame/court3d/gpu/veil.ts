import { compile, type Prog } from "./gl.ts";

// THE BLACK THE PICTURE DIPS TO AND THE WHITE IT FLASHES TO, IN THE PICTURE
// ITSELF, where it is not the page that shows it (see courtThread.ts). On the
// page the two are laid over the canvas by the page (see Overlays.tsx), up in
// the same moment as the picture under them. From a thread of its own the
// picture is up whatever the page is at - and the page, at a cut, is at the
// most it has: the next play's lines drawn - so its black came a few frames
// after the cut it was to hide.

const VERT = `#version 300 es
void main() {
	vec2 p = vec2(float((gl_VertexID << 1) & 2), float(gl_VertexID & 2));
	gl_Position = vec4(p * 2.0 - 1.0, 0.0, 1.0);
}`;
const FRAG = `#version 300 es
precision mediump float;
uniform vec2 uVeil;
out vec4 o;
void main() {
	o = vec4(vec3(uVeil.x), uVeil.y);
}`;

const onCards = new WeakMap<
	WebGL2RenderingContext,
	{ prog: Prog; vao: WebGLVertexArrayObject } | null
>();

// How white over all, and how much of the picture is covered: black this much
// of the way, then white this much over that.
export const veilOf = (dip: number, flash: number): [number, number] => {
	const d = Math.min(1, Math.max(0, dip));
	const f = Math.min(1, Math.max(0, flash));
	return [f, 1 - (1 - d) * (1 - f)];
};

// Over all of the picture just drawn. (Made with the first frame, veiled or
// not: not at the first cut.)
export const drawVeil = (
	gl: WebGL2RenderingContext,
	w: number,
	h: number,
	dip: number,
	flash: number,
) => {
	let veil = onCards.get(gl);
	if (veil === undefined) {
		const prog = compile(gl, VERT, FRAG);
		const vao = gl.createVertexArray();
		veil = prog && vao ? { prog, vao } : null;
		onCards.set(gl, veil);
	}
	const [white, covered] = veilOf(dip, flash);
	if (!veil || covered < 1 / 512) {
		return;
	}
	gl.viewport(0, 0, w, h);
	gl.disable(gl.DEPTH_TEST);
	gl.disable(gl.STENCIL_TEST);
	gl.disable(gl.CULL_FACE);
	gl.disable(gl.SCISSOR_TEST);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.useProgram(veil.prog.p);
	gl.uniform2f(veil.prog.u("uVeil"), white, covered);
	gl.bindVertexArray(veil.vao);
	gl.drawArrays(gl.TRIANGLES, 0, 3);
	gl.bindVertexArray(null);
	gl.disable(gl.BLEND);
	gl.enable(gl.DEPTH_TEST);
};
