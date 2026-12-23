import { cameraSized } from "../camera.ts";
import type { BallState } from "../evaluate.ts";
import type { Frame, Venue } from "../scene.ts";

// A LONG LENS'S SHALLOW FOCUS, ON THE CARD: in close on one man (the
// lead-in's close-ups - see leadIn.ts), the picture drawn twice - first
// everything but him, small (half the picture's width and height, a
// quarter of its pixels: less work than the picture itself), into a picture
// of its own; that made soft (smaller again, a bell-shaped blur each way);
// then the picture itself: that soft one laid down over all of it, and him
// over it, sharp. Never anything read back off the picture as it is drawn
// (on a phone's card, the picture put away half drawn and fetched back).
// Today's drawing does it its own way (see scene.ts softenBehind).

export type Focus = {
	// What it is drawn into: the picture without him (its own depth and
	// stencil), then the two soft ones.
	fb: WebGLFramebuffer;
	tex: WebGLTexture;
	depth: WebGLRenderbuffer;
	w: number;
	h: number;
	soft: { fb: WebGLFramebuffer; tex: WebGLTexture }[];
	sw: number;
	sh: number;
	blur: WebGLProgram;
	lay: WebGLProgram;
	vao: WebGLVertexArrayObject;
	usedAt: number;
};

// Over the whole picture, one triangle, no vertices of its own.
const VERT = `#version 300 es
out vec2 vUv;
void main() {
	vec2 p = vec2(float((gl_VertexID << 1) & 2), float(gl_VertexID & 2));
	vUv = p;
	gl_Position = vec4(p * 2.0 - 1.0, 0.0, 1.0);
}`;
// Nine taps' worth of a bell curve, five reads (each between two pixels).
const BLUR = `#version 300 es
precision mediump float;
uniform sampler2D uPic;
uniform vec2 uStep;
in vec2 vUv;
out vec4 o;
void main() {
	vec4 c = texture(uPic, vUv) * 0.2270270270;
	vec2 a = uStep * 1.3846153846;
	vec2 b = uStep * 3.2307692308;
	c += (texture(uPic, vUv + a) + texture(uPic, vUv - a)) * 0.3162162162;
	c += (texture(uPic, vUv + b) + texture(uPic, vUv - b)) * 0.0702702703;
	o = vec4(c.rgb, 1.0);
}`;
const LAY = `#version 300 es
precision mediump float;
uniform sampler2D uPic;
in vec2 vUv;
out vec4 o;
void main() {
	o = vec4(texture(uPic, vUv).rgb, 1.0);
}`;

const program = (
	gl: WebGL2RenderingContext,
	frag: string,
): WebGLProgram | undefined => {
	const p = gl.createProgram();
	const vs = gl.createShader(gl.VERTEX_SHADER);
	const fs = gl.createShader(gl.FRAGMENT_SHADER);
	if (!p || !vs || !fs) {
		return undefined;
	}
	gl.shaderSource(vs, VERT);
	gl.compileShader(vs);
	gl.shaderSource(fs, frag);
	gl.compileShader(fs);
	gl.attachShader(p, vs);
	gl.attachShader(p, fs);
	gl.linkProgram(p);
	gl.deleteShader(vs);
	gl.deleteShader(fs);
	if (!gl.getProgramParameter(p, gl.LINK_STATUS)) {
		gl.deleteProgram(p);
		return undefined;
	}
	return p;
};

const texOf = (
	gl: WebGL2RenderingContext,
	w: number,
	h: number,
): WebGLTexture | null => {
	const tex = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA8, w, h);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.bindTexture(gl.TEXTURE_2D, null);
	return tex;
};

const onCards = new WeakMap<WebGL2RenderingContext, Focus | null>();

export const focusDrop = (gl: WebGL2RenderingContext) => {
	const fo = onCards.get(gl);
	onCards.delete(gl);
	if (!fo) {
		return;
	}
	gl.deleteFramebuffer(fo.fb);
	gl.deleteTexture(fo.tex);
	gl.deleteRenderbuffer(fo.depth);
	for (const s of fo.soft) {
		gl.deleteFramebuffer(s.fb);
		gl.deleteTexture(s.tex);
	}
	gl.deleteProgram(fo.blur);
	gl.deleteProgram(fo.lay);
	gl.deleteVertexArray(fo.vao);
};

// Ready for a picture `W` x `H` (made, or made again for a new size) -
// undefined if the card can't.
export const focusOnto = (
	gl: WebGL2RenderingContext,
	W: number,
	H: number,
): Focus | undefined => {
	const w = Math.max(1, Math.ceil(W / 2));
	const h = Math.max(1, Math.ceil(H / 2));
	let fo = onCards.get(gl);
	if (fo === null) {
		return undefined;
	}
	if (fo && (fo.w !== w || fo.h !== h)) {
		focusDrop(gl);
		fo = undefined;
	}
	if (fo) {
		fo.usedAt = performance.now();
		return fo;
	}
	const blur = program(gl, BLUR);
	const lay = program(gl, LAY);
	const vao = gl.createVertexArray();
	const fb = gl.createFramebuffer();
	const depth = gl.createRenderbuffer();
	const tex = texOf(gl, w, h);
	if (!blur || !lay || !vao || !fb || !depth || !tex) {
		onCards.set(gl, null);
		return undefined;
	}
	gl.bindRenderbuffer(gl.RENDERBUFFER, depth);
	gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH24_STENCIL8, w, h);
	gl.bindRenderbuffer(gl.RENDERBUFFER, null);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		tex,
		0,
	);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.DEPTH_STENCIL_ATTACHMENT,
		gl.RENDERBUFFER,
		depth,
	);
	let ok =
		gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
	const sw = Math.max(1, Math.ceil(w / 2));
	const sh = Math.max(1, Math.ceil(h / 2));
	const soft: Focus["soft"] = [];
	for (let k = 0; k < 2 && ok; k++) {
		const sfb = gl.createFramebuffer();
		const stex = texOf(gl, sw, sh);
		if (!sfb || !stex) {
			ok = false;
			break;
		}
		gl.bindFramebuffer(gl.FRAMEBUFFER, sfb);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			stex,
			0,
		);
		ok = gl.checkFramebufferStatus(gl.FRAMEBUFFER) === gl.FRAMEBUFFER_COMPLETE;
		soft.push({ fb: sfb, tex: stex });
	}
	gl.bindFramebuffer(gl.FRAMEBUFFER, null);
	fo = {
		fb,
		tex,
		depth,
		w,
		h,
		soft,
		sw,
		sh,
		blur,
		lay,
		vao,
		usedAt: performance.now(),
	};
	onCards.set(gl, fo);
	if (!ok) {
		focusDrop(gl);
		onCards.set(gl, null);
		return undefined;
	}
	return fo;
};

// Let go of, a while after the last close-up: a few MB on the card.
export const focusIdle = (gl: WebGL2RenderingContext, now: number) => {
	const fo = onCards.get(gl);
	if (fo && now - fo.usedAt > 4000) {
		focusDrop(gl);
	}
};

const pass = (
	gl: WebGL2RenderingContext,
	fo: Focus,
	from: WebGLTexture,
	to: { fb: WebGLFramebuffer },
	dx: number,
	dy: number,
) => {
	gl.bindFramebuffer(gl.FRAMEBUFFER, to.fb);
	gl.viewport(0, 0, fo.sw, fo.sh);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, from);
	gl.uniform2f(gl.getUniformLocation(fo.blur, "uStep"), dx, dy);
	gl.drawArrays(gl.TRIANGLES, 0, 3);
};

// The picture drawn without him made soft: `px`, about how far it is
// spread (the whole picture's pixels).
export const focusSoften = (
	gl: WebGL2RenderingContext,
	fo: Focus,
	px: number,
) => {
	gl.disable(gl.DEPTH_TEST);
	gl.disable(gl.STENCIL_TEST);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.disable(gl.SCISSOR_TEST);
	gl.depthMask(false);
	gl.useProgram(fo.blur);
	gl.uniform1i(gl.getUniformLocation(fo.blur, "uPic"), 0);
	gl.bindVertexArray(fo.vao);
	// (Its farthest reads `px` out - as shares of the picture across and
	// down, whatever the size of what is read.)
	const sx = px / (2 * fo.w) / 3.23;
	const sy = px / (2 * fo.h) / 3.23;
	const [a, b] = fo.soft as [Focus["soft"][0], Focus["soft"][0]];
	pass(gl, fo, fo.tex, a, sx, 0);
	pass(gl, fo, a.tex, b, 0, sy);
	// (Twice over for a wide spread: rounder.)
	if (px > 10) {
		pass(gl, fo, b.tex, a, sx, 0);
		pass(gl, fo, a.tex, b, 0, sy);
	}
	gl.bindVertexArray(null);
	gl.bindTexture(gl.TEXTURE_2D, null);
	gl.depthMask(true);
	gl.enable(gl.DEPTH_TEST);
};

// The room the man in focus is drawn in: the soft picture of everything
// else, laid down over all of the picture - nothing of it in front of him.
export const focusVenue = (fo: Focus): Venue => ({
	floor: () => {},
	items: () => [],
	focus: true,
	room: (gl, _cam, W, H) => {
		gl.viewport(0, 0, W, H);
		gl.disable(gl.DEPTH_TEST);
		gl.disable(gl.STENCIL_TEST);
		gl.disable(gl.BLEND);
		gl.disable(gl.CULL_FACE);
		gl.useProgram(fo.lay);
		gl.uniform1i(gl.getUniformLocation(fo.lay, "uPic"), 0);
		gl.bindVertexArray(fo.vao);
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, fo.soft[1]!.tex);
		gl.drawArrays(gl.TRIANGLES, 0, 3);
		gl.bindVertexArray(null);
		gl.bindTexture(gl.TEXTURE_2D, null);
		gl.enable(gl.DEPTH_TEST);
		gl.depthMask(true);
		gl.clear(gl.DEPTH_BUFFER_BIT | gl.STENCIL_BUFFER_BIT);
		return true;
	},
});

// The picture split for it: everything but them (and any ball one of them
// has), to go soft - seen at the size it is drawn, `fo`'s (its camera, and
// its pixels to a CSS pixel and to a pixel of lettering, made for that size:
// what is laid on the picture by where it is on it, the heads, the hands,
// the edges round the men, once worked out in the whole picture's pixels
// and drawn into the small one, came out twice as far from its corner and
// twice as big - heads with no men under them); and them (and their ball)
// alone, sharp over it. (Of the crew too, whoever of them is among them.)
export const focusSplit = (
	f: Frame,
	pids: number | readonly number[],
	fo: { w: number; h: number },
	// (Of a title: in close on two of them, the stage soft with the rest of
	// them who are on it.)
	close = false,
): [Frame, Frame] => {
	const on = new Set(typeof pids === "number" ? [pids] : pids);
	const { moment } = f;
	const them = moment.players.filter((p) => on.has(p.pid));
	const theirs = (b: BallState) =>
		(b.holder !== undefined && on.has(b.holder)) ||
		them.some((p) => b.z < 9 && Math.hypot(b.x - p.x, b.y - p.y) < 3);
	const all = [moment.ball, ...(moment.balls ?? [])];
	const mine = all.filter(theirs);
	const rest = all.filter((b) => !theirs(b));
	const away: BallState = { x: 5000, y: 20, z: 0.39 };
	const k = fo.w / f.cam.viewW;
	const back: Frame = {
		...f,
		blurred: true,
		cam: cameraSized(f.cam, fo.w, fo.h),
		textScale: f.textScale * k,
		...(f.cssPx !== undefined ? { cssPx: f.cssPx * k } : {}),
		moment: {
			...moment,
			players: moment.players.filter((p) => !on.has(p.pid)),
			ball: rest[0] ?? away,
			...(moment.balls ? { balls: rest.slice(1) } : {}),
		},
		...(f.crew ? { crew: f.crew.filter((c) => !on.has(c.st.pid)) } : {}),
	};
	delete back.soft;
	const front: Frame = {
		...f,
		moment: {
			...moment,
			players: them,
			ball: mine[0] ?? away,
			...(moment.balls ? { balls: mine.slice(1) } : {}),
		},
		crew: (f.crew ?? []).filter((c) => on.has(c.st.pid)),
		flashes: [],
		apart: true,
	};
	delete front.soft;
	// (A title's stage, and what is lit and thrown round it: with them.)
	if (f.title?.on) {
		back.titleParts = close ? { house: true, stage: true } : { house: true };
		back.flashes = [];
		front.titleParts = close ? { trophy: true } : { stage: true, trophy: true };
		front.flashes = f.flashes;
	}
	return [back, front];
};
