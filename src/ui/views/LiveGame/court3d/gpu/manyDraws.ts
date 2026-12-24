import { farOf } from "../far/farCard.ts";
import { countOf } from "./glCount.ts";
import { readyToDraw } from "./toldOnce.ts";

// DRAWS ONE AFTER THE OTHER WITH NOTHING TOLD THE CARD BETWEEN THEM, ASKED OF
// IT ALL AT ONCE where it can be (WEBGL_multi_draw: Safari 15, Chrome; not
// Firefox): one message for the twenty-eight kinds of people round the court,
// not one each. Where it can't, one by one, the same picture.

type Fn = (...a: any[]) => void;
type Multi = { multiDrawElementsInstancedWEBGL: Fn } | null;
// (`tried`: once - one Safari had it and took none of what it was given:
// WebKit's bug 238239, 2022. That card asked one by one from then on.)
type Way = { multi: Multi; tried: boolean };
const ways = new WeakMap<WebGL2RenderingContext, Way>();
const wayOf = (gl: WebGL2RenderingContext): Way => {
	let w = ways.get(gl);
	if (!w) {
		w = { multi: gl.getExtension("WEBGL_multi_draw") as Multi, tried: false };
		ways.set(gl, w);
	}
	return w;
};

// WHICH OF THEM IT IS, TOLD TO THE SHADER (gl_DrawID): so draws that each go
// by something else of their own - where what they draw stands - are one
// message too. A program that asks for it has DRAW_ID_GLSL first and goes by
// `drawId`; on a card that can't tell it (`drawIds` false), told before each
// (see draw's `each`). Asked of the card itself, once, as the first program
// that wants it is made: two points drawn on two pixels, each saying which it
// is - an answer it says it has and gives wrong would put every chair in the
// building in one place.
export const DRAW_ID_GLSL = (known: boolean) =>
	known
		? "#extension GL_ANGLE_multi_draw : require\n#define drawId gl_DrawID\n"
		: "uniform highp int drawId;\n";
const known = new WeakMap<WebGL2RenderingContext, boolean>();
export const drawIds = (gl: WebGL2RenderingContext): boolean => {
	let is = known.get(gl);
	if (is === undefined) {
		try {
			// (The card on the page's thread, not this one: asked there.)
			is = farOf(gl)?.drawIds ?? asked(gl);
		} catch {
			is = false;
		}
		known.set(gl, is);
	}
	return is;
};
const asked = (gl: WebGL2RenderingContext): boolean => {
	const way = wayOf(gl);
	if (!way.multi) {
		return false;
	}
	const p = gl.createProgram();
	const made: WebGLShader[] = [];
	for (const [type, src] of [
		[
			gl.VERTEX_SHADER,
			`#version 300 es
${DRAW_ID_GLSL(true)}
uniform highp int uOf[2];
flat out highp int vOf;
void main() {
	vOf = uOf[drawId] + gl_InstanceID;
	gl_Position = vec4(float(drawId) - 0.5, 0.0, 0.0, 1.0);
	gl_PointSize = 1.0;
}`,
		],
		[
			gl.FRAGMENT_SHADER,
			`#version 300 es
precision mediump float;
flat in highp int vOf;
out vec4 o;
void main() {
	o = vec4(float(vOf) / 255.0, 0.0, 0.0, 1.0);
}`,
		],
	] as const) {
		const sh = gl.createShader(type)!;
		gl.shaderSource(sh, src);
		gl.compileShader(sh);
		gl.attachShader(p, sh);
		made.push(sh);
	}
	gl.linkProgram(p);
	const tex = gl.createTexture();
	const fb = gl.createFramebuffer();
	const index = gl.createBuffer();
	const vao = gl.createVertexArray();
	const had = gl.getParameter(
		gl.FRAMEBUFFER_BINDING,
	) as WebGLFramebuffer | null;
	const view = gl.getParameter(gl.VIEWPORT) as Int32Array;
	const off = [gl.BLEND, gl.DEPTH_TEST, gl.CULL_FACE, gl.SCISSOR_TEST].filter(
		(k) => gl.isEnabled(k),
	);
	const out = new Uint8Array(8);
	try {
		if (!gl.getProgramParameter(p, gl.LINK_STATUS)) {
			return false;
		}
		for (const k of off) {
			gl.disable(k);
		}
		gl.bindTexture(gl.TEXTURE_2D, tex);
		gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA8, 2, 1);
		gl.bindTexture(gl.TEXTURE_2D, null);
		gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			tex,
			0,
		);
		gl.viewport(0, 0, 2, 1);
		gl.bindVertexArray(vao);
		gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, index);
		gl.bufferData(
			gl.ELEMENT_ARRAY_BUFFER,
			new Uint16Array([0, 0]),
			gl.STATIC_DRAW,
		);
		gl.useProgram(p);
		gl.uniform1iv(
			gl.getUniformLocation(p, "uOf[0]"),
			new Int32Array([70, 140]),
		);
		readyToDraw(gl);
		way.multi.multiDrawElementsInstancedWEBGL(
			gl.POINTS,
			new Int32Array([1, 1]),
			0,
			gl.UNSIGNED_SHORT,
			new Int32Array([0, 2]),
			0,
			// (The last of each on top: which of them is counted too.)
			new Int32Array([1, 3]),
			0,
			2,
		);
		gl.readPixels(0, 0, 2, 1, gl.RGBA, gl.UNSIGNED_BYTE, out);
		const is = gl.getError() === gl.NO_ERROR && out[0] === 70 && out[4] === 142;
		// (It took them, so it is never asked that again: a program that goes by
		// gl_DrawID has no other way to be drawn.)
		way.tried ||= is;
		return is;
	} finally {
		gl.bindVertexArray(null);
		gl.bindFramebuffer(gl.FRAMEBUFFER, had);
		gl.viewport(view[0]!, view[1]!, view[2]!, view[3]!);
		for (const k of off) {
			gl.enable(k);
		}
		gl.useProgram(null);
		gl.deleteProgram(p);
		for (const sh of made) {
			gl.deleteShader(sh);
		}
		gl.deleteVertexArray(vao);
		gl.deleteBuffer(index);
		gl.deleteFramebuffer(fb);
		gl.deleteTexture(tex);
	}
};

const MOST = 128;
export class ManyDraws {
	private n = 0;
	// (How many indices, where they start - bytes -, how many of it.)
	private readonly counts = new Int32Array(MOST);
	private readonly from = new Int32Array(MOST);
	private readonly many = new Int32Array(MOST);

	// (False: no room for another - what there is drawn first.)
	add(count: number, from: number, many: number): boolean {
		const { n } = this;
		if (n === MOST) {
			return false;
		}
		this.counts[n] = count;
		this.from[n] = from;
		this.many[n] = many;
		this.n += 1;
		return true;
	}

	// How many there are to draw.
	get size() {
		return this.n;
	}

	// All of them drawn, in the order they came - and none left. (For a program
	// that goes by which it is - see drawIds -: "known", or what tells it.)
	draw(
		gl: WebGL2RenderingContext,
		type: number,
		by?: "known" | ((i: number) => void),
	) {
		const { n, counts, from, many } = this;
		this.n = 0;
		const each = typeof by === "function" ? by : undefined;
		const way = !each && n > (by ? 0 : 1) ? wayOf(gl) : undefined;
		if (way?.multi) {
			if (!way.tried) {
				gl.getError();
			}
			readyToDraw(gl);
			way.multi.multiDrawElementsInstancedWEBGL(
				gl.TRIANGLES,
				counts,
				0,
				type,
				from,
				0,
				many,
				0,
				n,
			);
			const took = way.tried || gl.getError() === gl.NO_ERROR;
			way.tried = true;
			if (took) {
				const count = countOf(gl);
				if (count) {
					count.calls += 1;
					count.draws += n;
					for (let i = 0; i < n; i++) {
						count.faces += (counts[i]! / 3) * many[i]!;
					}
				}
				return;
			}
			way.multi = null;
		}
		for (let i = 0; i < n; i++) {
			each?.(i);
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				counts[i]!,
				type,
				from[i]!,
				many[i]!,
			);
		}
	}
}
