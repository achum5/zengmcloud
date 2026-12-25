// THE LITTLE THE GPU DRAWING NEEDS OF WEBGL2 ITSELF (see scene.ts): a
// program from its two shaders (its vertex shader's inputs each in the
// place given, if any - so one vertex array serves programs alike: see
// men.ts), a buffer, an attribute read from one.

export type Prog = {
	p: WebGLProgram;
	u: (name: string) => WebGLUniformLocation | null;
};

export type ProgSoon = (now?: boolean) => Prog | null | undefined;

export const compile = (
	gl: WebGL2RenderingContext,
	vert: string,
	frag: string,
	locs?: readonly string[],
): Prog | undefined => {
	const p = gl.createProgram();
	for (const [type, src] of [
		[gl.VERTEX_SHADER, vert],
		[gl.FRAGMENT_SHADER, frag],
	] as const) {
		const sh = gl.createShader(type);
		if (!sh) {
			return undefined;
		}
		gl.shaderSource(sh, src);
		gl.compileShader(sh);
		if (!gl.getShaderParameter(sh, gl.COMPILE_STATUS)) {
			console.warn("court gl:", gl.getShaderInfoLog(sh));
			return undefined;
		}
		gl.attachShader(p, sh);
	}
	for (const [i, name] of (locs ?? []).entries()) {
		gl.bindAttribLocation(p, i, name);
	}
	gl.linkProgram(p);
	if (!gl.getProgramParameter(p, gl.LINK_STATUS)) {
		console.warn("court gl:", gl.getProgramInfoLog(p));
		return undefined;
	}
	return progOf(gl, p);
};

const progOf = (gl: WebGL2RenderingContext, p: WebGLProgram): Prog => {
	const at = new Map<string, WebGLUniformLocation | null>();
	return {
		p,
		u: (name) => {
			if (!at.has(name)) {
				at.set(name, gl.getUniformLocation(p, name));
			}
			return at.get(name)!;
		},
	};
};

// Each card's programs asked for and still being made (see compileSoon,
// stillMaking).
const making = new WeakMap<WebGL2RenderingContext, Set<WebGLProgram>>();
type Parallel = { COMPLETION_STATUS_KHR: number } | null;

// Whether a program asked for on this card is still being made: drawn the
// first time once it is - on a phone, a frame of the card's own making it
// ready (see Court3D's warming: its first frames under black till none is).
export const stillMaking = (gl: WebGL2RenderingContext) => {
	const now = making.get(gl);
	if (!now || now.size === 0) {
		return false;
	}
	const ext = gl.getExtension("KHR_parallel_shader_compile") as Parallel;
	for (const p of now) {
		// (Or let go of since: done with.)
		if (
			!ext ||
			gl.getProgramParameter(p, ext.COMPLETION_STATUS_KHR) !== false
		) {
			now.delete(p);
		}
	}
	return now.size > 0;
};

// A program handed to the GPU to make while the card goes on drawing, for
// what comes in after the first frames (a phone stalls a frame for each
// one made at once - see props.ts): asked after, undefined while it is
// still being made (where the card can say so - otherwise the first time
// asked waits for it, as compile does; and so does one asked for `now`),
// null if it can't be.
export const compileSoon = (
	gl: WebGL2RenderingContext,
	vert: string,
	frag: string,
	locs?: readonly string[],
): ProgSoon => {
	const ext = gl.getExtension("KHR_parallel_shader_compile") as Parallel;
	const p = gl.createProgram();
	const shaders: WebGLShader[] = [];
	for (const [type, src] of [
		[gl.VERTEX_SHADER, vert],
		[gl.FRAGMENT_SHADER, frag],
	] as const) {
		const sh = gl.createShader(type);
		if (!sh) {
			return () => null;
		}
		gl.shaderSource(sh, src);
		gl.compileShader(sh);
		gl.attachShader(p, sh);
		shaders.push(sh);
	}
	for (const [i, name] of (locs ?? []).entries()) {
		gl.bindAttribLocation(p, i, name);
	}
	gl.linkProgram(p);
	if (ext) {
		let now = making.get(gl);
		if (!now) {
			now = new Set();
			making.set(gl, now);
		}
		now.add(p);
	}
	let made: Prog | null | undefined;
	return (now) => {
		if (made !== undefined) {
			return made;
		}
		if (!now && ext && !gl.getProgramParameter(p, ext.COMPLETION_STATUS_KHR)) {
			return undefined;
		}
		if (!gl.getProgramParameter(p, gl.LINK_STATUS)) {
			for (const sh of shaders) {
				const log = gl.getShaderInfoLog(sh);
				if (log) {
					console.warn("court gl:", log);
				}
			}
			console.warn("court gl:", gl.getProgramInfoLog(p));
			made = null;
			return made;
		}
		made = progOf(gl, p);
		return made;
	};
};

export const buffer = (
	gl: WebGL2RenderingContext,
	data: ArrayBufferView,
	target: number = gl.ARRAY_BUFFER,
) => {
	const b = gl.createBuffer();
	gl.bindBuffer(target, b);
	gl.bufferData(target, data, gl.STATIC_DRAW);
	return b;
};

export const attrib = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	name: string,
	buf: WebGLBuffer,
	size: number,
	stride: number,
	offset: number,
	// (Not floats: what they are - and whether each is a share of the most
	// it can be.)
	type: number = gl.FLOAT,
	share = false,
) => {
	const loc = gl.getAttribLocation(prog.p, name);
	if (loc < 0) {
		return;
	}
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.enableVertexAttribArray(loc);
	gl.vertexAttribPointer(loc, size, type, share, stride, offset);
};

// WHAT THERE ARE MANY OF, DRAWN FROM ONE OF THEM ON: WebGL draws so many of a
// thing only from the first of a list, so each place in the list it is drawn
// from has its points laid out for it once, the first time (`lay`, on the
// vertex array bound) - and is one thing to tell the card from then on, not
// where to read each of its numbers all over again every frame.
export class DrawnFrom {
	private readonly made = new Map<number, WebGLVertexArrayObject>();
	private readonly gl: WebGL2RenderingContext;
	private readonly lay: (first: number) => void;
	constructor(gl: WebGL2RenderingContext, lay: (first: number) => void) {
		this.gl = gl;
		this.lay = lay;
	}
	bind(first: number) {
		const had = this.made.get(first);
		if (had) {
			this.gl.bindVertexArray(had);
			return;
		}
		const vao = this.gl.createVertexArray();
		this.gl.bindVertexArray(vao);
		this.lay(first);
		this.made.set(first, vao);
	}
	drop() {
		for (const vao of this.made.values()) {
			this.gl.deleteVertexArray(vao);
		}
		this.made.clear();
	}
}

// A color as the shaders take it (0 - 1 each): "#rrggbb" or "#rgb".
export const rgb = (
	hex: string | undefined,
	or: string,
): [number, number, number] => {
	let h =
		hex && /^#(?:[\da-f]{3}){1,2}$/i.test(hex) ? hex.slice(1) : or.slice(1);
	if (h.length === 3) {
		h = [...h].map((c) => c + c).join("");
	}
	return [0, 2, 4].map((i) => Number.parseInt(h.slice(i, i + 2), 16) / 255) as [
		number,
		number,
		number,
	];
};

// Any color the page takes as the shaders do (0 - 1 each, and how solid):
// "#rgb", "#rrggbb", "rgb(...)", "rgba(...)" - black, if not one of those.
const colors = new Map<string, [number, number, number, number]>();
export const css = (c: string): readonly [number, number, number, number] => {
	let out = colors.get(c);
	if (!out) {
		const s = c.trim();
		const fn = /^rgba?\(([^)]*)\)$/i.exec(s);
		if (fn) {
			const v = fn[1]!
				.split(/[\s,/]+/)
				.filter(Boolean)
				.map(Number);
			out = [
				(v[0] ?? 0) / 255,
				(v[1] ?? 0) / 255,
				(v[2] ?? 0) / 255,
				v[3] ?? 1,
			];
		} else if (/^#(?:[\da-f]{3}){1,2}$/i.test(s)) {
			out = [...rgb(s, "#000"), 1];
		} else {
			out = [0, 0, 0, 1];
		}
		colors.set(c, out);
	}
	return out;
};

// Something read out of `fb` (copied into a picture, or handed back to the
// page), what was bound before bound again after. Bound for drawing too, not
// for reading alone: with the canvas itself left bound to be drawn into, a
// browser may wipe it at the first read of a new frame, then put its own
// canvas back in place of `fb` - what is hung on `fb` next is hung on the
// canvas, and nothing shows on it again till it changes size (black).
export const readFrom = (
	gl: WebGL2RenderingContext,
	fb: WebGLFramebuffer | null,
	read: () => void,
) => {
	const into = gl.getParameter(gl.DRAW_FRAMEBUFFER_BINDING);
	const from = gl.getParameter(gl.READ_FRAMEBUFFER_BINDING);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	read();
	gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, into);
	gl.bindFramebuffer(gl.READ_FRAMEBUFFER, from);
};

// THE PICTURE BOUND NOW, READ TRUE AT A SLANT: laid on the floor and looked
// at from low down, a picture shrinks far more one way than the other. Read
// from the smaller copy that suits the way it shrinks most, it is blurred
// the other way too (a line an inch or two wide smeared, a logo out of
// focus); read a few times along the slant instead, up to `most`, it is
// blurred neither way. (The card's own doing: only so many reads as the
// slant there needs, and no more of its memory.)
export const readAslant = (gl: WebGL2RenderingContext, most: number) => {
	const ext = gl.getExtension("EXT_texture_filter_anisotropic");
	if (ext) {
		gl.texParameterf(
			gl.TEXTURE_2D,
			ext.TEXTURE_MAX_ANISOTROPY_EXT,
			Math.min(
				most,
				gl.getParameter(ext.MAX_TEXTURE_MAX_ANISOTROPY_EXT) as number,
			),
		);
	}
};
