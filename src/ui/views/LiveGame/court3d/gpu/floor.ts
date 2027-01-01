import {
	canvasHere,
	makeCanvas,
	pen2d,
	type PicCanvas,
	type PicPen,
} from "../canvases.ts";
import { cutPaint } from "../cut.ts";
import { BOWL_FAR, BOWL_NEAR } from "../bowlData.ts";
import { depthOf, project, topDepth, type Camera } from "../camera.ts";
import { courtLineOutlines } from "../courtLines.ts";
import { LINE_W, type Strip } from "../../courtStrips.ts";
import {
	COURT_LINES,
	type CourtInk,
	courtInk,
	type CourtLineName,
	type CourtLinePart,
} from "../../../../../common/courtInks.ts";
import type { Pt3 } from "../geometry.ts";
import {
	drawable,
	drawableNow,
	onCard,
	paintedSize,
	sentToCard,
} from "../letGo.ts";
import type { Painter } from "../painter.ts";
import type { FrameItem } from "../scene.ts";
import { attrib, buffer, compile, css, readFrom, type Prog } from "./gl.ts";
import { sendPicture } from "./cardSize.ts";
import { ByMaker } from "./turns.ts";

// THE FLOOR ROUND THE COURT ON THE GRAPHICS CARD (see scene.ts dressFloor,
// told the same as the page's drawing is - painter.ts): each piece, as it
// comes, onto a list - flat shapes and pictures on planes where they are in
// the world, the people and things stood up facing the camera where they
// are on the picture, at their depth - then all of it drawn in that order,
// a few draws (one each run of pieces from one picture). And the court's
// lines, made once.

const VERT = `#version 300 es
in vec3 aPos;
in vec4 aCol;
in vec2 aUv;
uniform mat4 uM;
// (1: aPos already on the picture - x, y from -1 to 1, and its depth.)
uniform float uOn;
out vec4 vCol;
out vec2 vUv;
void main() {
	gl_Position = uOn > 0.5 ? vec4(aPos, 1.0) : uM * vec4(aPos, 1.0);
	vCol = aCol;
	vUv = aUv;
}`;
const FRAG = `#version 300 es
precision highp float;
in vec4 vCol;
in vec2 vUv;
uniform sampler2D uPic;
out vec4 o;
void main() {
	vec4 c = vCol * texture(uPic, vUv);
	if (c.a < 0.004) {
		discard;
	}
	o = c;
}`;

// THE COURT'S LINES, each point of the picture covered by as much of the
// paint as lies over it: how far it is from the line's middle (feet), and
// how far one pixel is there, across the line as the picture has it - so an
// edge is as smooth at any slant, and never the few steps the card's own
// smoothing has for it (four: a long line lying nearly along the picture's
// rows went down them in stairs). No thinner than a pixel, far off and
// nearly edge-on. Its strip laid that much wider than the paint for the
// edge to fall off in.
const f = (x: number) => x.toFixed(6);
// (Pixels past the paint's edge, and never more feet than this.)
const LINE_ROOM = 1.5;
const LINE_ROOM_FT = 2;
// (Each line its own color: see courtInks.ts.)
const PARTS: readonly CourtLinePart[] = [
	...(Object.keys(COURT_LINES) as CourtLineName[]),
	"inner",
];
const LINE_VERT = `#version 300 es
// (Its middle there, from it to the edge of the paint, which edge.)
in vec2 aMid;
in vec2 aOut;
in float aSide;
// (Which of the court's lines it is: see PARTS.)
in float aPart;
uniform mat4 uM;
// (Half the picture, pixels.)
uniform vec2 uHalf;
uniform vec4 uTints[${PARTS.length}];
out float vOff;
flat out vec4 vTint;
vec2 across(vec4 at, vec2 d) {
	vec4 q = uM * vec4(d, 0.0, 0.0);
	return (q.xy * at.w - at.xy * q.w) / (at.w * at.w) * uHalf;
}
void main() {
	vec4 at = uM * vec4(aMid + aOut, 0.0, 1.0);
	float room = 0.1;
	if (at.w > 0.5) {
		vec2 n = normalize(aOut);
		vec2 a = across(at, n);
		vec2 t = across(at, vec2(-n.y, n.x));
		float px = abs(a.x * t.y - a.y * t.x) / max(length(t), 1e-6);
		room = min(${f(LINE_ROOM)} / max(px, 1e-6), ${f(LINE_ROOM_FT)});
	}
	vTint = uTints[int(aPart + 0.5)];
	vOff = aSide * (${f(LINE_W / 2)} + room);
	gl_Position = uM * vec4(aMid + aOut * (1.0 + room * ${f(2 / LINE_W)}), 0.0, 1.0);
}`;
const LINE_FRAG = `#version 300 es
precision highp float;
in float vOff;
flat in vec4 vTint;
out vec4 o;
void main() {
	float px = max(length(vec2(dFdx(vOff), dFdy(vOff))), 1e-6);
	o = vTint * clamp((max(${f(LINE_W / 2)}, 0.5 * px) - abs(vOff)) / px + 0.5, 0.0, 1.0);
}`;

// Each point: where (3), its color (4, as strong as it is), where on its
// picture (2).
const STRIDE = 9;
type Run = {
	tex: WebGLTexture;
	// On the picture already (see VERT uOn).
	on: boolean;
	// Its light added to what is under it - as light adds up on a picture:
	// the brighter what is under it is already, the less it shows (a screen,
	// not a sum: on bare maple a board is a tint, on a dark apron a mirror).
	add: boolean;
	// Standing in front of the men drawn after it (see Painter.solid), or
	// of what is further off (the baskets: see itemsDraw).
	solid: boolean;
	first: number;
	count: number;
};
export type FloorGl = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	buf: WebGLBuffer;
	// Room on the card (points).
	room: number;
	data: Float32Array;
	n: number;
	runs: Run[];
	pics: ByMaker<PicCanvas, WebGLTexture>;
	white: WebGLTexture;
	// A pool of shadow (see floorPools), made the first time.
	pool?: WebGLTexture;
	// The widest and tallest picture the card takes.
	most: number;
	// The court's lines - a pro floor's, and a college floor's the first
	// time one is drawn - and the program that draws them.
	lineProg: Prog;
	lines: FloorLines;
	collegeLines?: FloorLines;
	// And this floor's, stopping at the logo laid over them (see CourtPicture
	// mid).
	ownLines?: FloorLines & { mid: readonly Strip[]; college: boolean };
};
type FloorLines = {
	vao: WebGLVertexArrayObject;
	buf: WebGLBuffer;
	n: number;
};

export const floorOnto = (gl: WebGL2RenderingContext): FloorGl | undefined => {
	const prog = compile(gl, VERT, FRAG);
	const lineProg = compile(gl, LINE_VERT, LINE_FRAG);
	if (!prog || !lineProg) {
		return undefined;
	}
	gl.bindVertexArray(null);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const room = 4096;
	const buf = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, buf);
	gl.bufferData(gl.ARRAY_BUFFER, room * STRIDE * 4, gl.DYNAMIC_DRAW);
	attrib(gl, prog, "aPos", buf, 3, STRIDE * 4, 0);
	attrib(gl, prog, "aCol", buf, 4, STRIDE * 4, 12);
	attrib(gl, prog, "aUv", buf, 2, STRIDE * 4, 28);
	gl.bindVertexArray(null);
	const white = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, white);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array([255, 255, 255, 255]),
	);
	return {
		prog,
		vao,
		buf,
		room,
		data: new Float32Array(room * STRIDE),
		n: 0,
		runs: [],
		pics: new ByMaker(),
		white,
		most: gl.getParameter(gl.MAX_TEXTURE_SIZE) as number,
		lineProg,
		lines: linesOnto(gl, lineProg),
	};
};

// The lines (see courtLines.ts): each strip of paint in pieces, a piece from
// each point to the next.
const LINE_STRIDE = 6;
const linesOnto = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	college = false,
	mid?: readonly Strip[],
): FloorLines => {
	const pts: number[] = [];
	for (const { strip, left, right } of courtLineOutlines(college, mid)) {
		const n = left.length;
		const part = PARTS.indexOf(strip.part);
		const at = (i: number, side: 1 | -1) => {
			const mid = strip.pts[i]!;
			const edge = (side === 1 ? left : right)[i]!;
			pts.push(mid.x, mid.y, edge.x - mid.x, edge.y - mid.y, side, part);
		};
		for (let i = 0; i < (strip.closed ? n : n - 1); i++) {
			const j = (i + 1) % n;
			at(i, 1);
			at(j, 1);
			at(j, -1);
			at(i, 1);
			at(j, -1);
			at(i, -1);
		}
	}
	gl.bindVertexArray(null);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const buf = buffer(gl, new Float32Array(pts));
	attrib(gl, prog, "aMid", buf, 2, LINE_STRIDE * 4, 0);
	attrib(gl, prog, "aOut", buf, 2, LINE_STRIDE * 4, 8);
	attrib(gl, prog, "aSide", buf, 1, LINE_STRIDE * 4, 16);
	attrib(gl, prog, "aPart", buf, 1, LINE_STRIDE * 4, 20);
	gl.bindVertexArray(null);
	return { vao, buf, n: pts.length / LINE_STRIDE };
};

// A picture on the card - once, the first time it is wanted (fine down to
// small, if it is laid on a plane) - and the page's own let go of, if it is
// only ever drawn from the card's (see letGo.ts). Nothing, if the page's
// own is gone and this card hasn't it.
const picOf = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	img: PicCanvas,
	planed: boolean,
): WebGLTexture | undefined => {
	let t = fl.pics.get(gl, img);
	if (!t) {
		if (!drawableNow(img)) {
			return undefined;
		}
		t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			planed ? gl.LINEAR_MIPMAP_LINEAR : gl.LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		// (No finer than a frame here, nor than the step of detail has it:
		// see cardSize.ts.)
		sendPicture(
			gl,
			t,
			img,
			(pic) => {
				gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
				gl.texImage2D(
					gl.TEXTURE_2D,
					0,
					gl.RGBA,
					gl.RGBA,
					gl.UNSIGNED_BYTE,
					pic,
				);
				gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
			},
			{ mips: planed },
		);
		const made = t;
		fl.pics.put(gl, img, t, () => gl.deleteTexture(made));
		// (Let go of here too once the page is done with it - see letGo.ts.)
		onCard(gl, img, () => fl.pics.drop(img), fl.pics);
		sentToCard(img);
	}
	return t;
};

// A picture to be laid on a plane, onto the card now if it is new to it -
// ahead of the picture, not in the middle of it (see bowlGl.ts paint).
export const floorSent = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	img: PicCanvas,
) => {
	picOf(gl, fl, img, true);
};

// Room on the list for `n` more points.
const room = (fl: FloorGl, n: number) => {
	if ((fl.n + n) * STRIDE <= fl.data.length) {
		return;
	}
	const more = new Float32Array(
		Math.max(fl.data.length * 2, (fl.n + n) * STRIDE),
	);
	more.set(fl.data.subarray(0, fl.n * STRIDE));
	fl.data = more;
};
const runFor = (
	fl: FloorGl,
	tex: WebGLTexture,
	on: boolean,
	add: boolean,
	solid: boolean,
	n: number,
) => {
	room(fl, n);
	const last = fl.runs.at(-1);
	if (
		last &&
		last.tex === tex &&
		last.on === on &&
		last.add === add &&
		last.solid === solid
	) {
		last.count += n;
	} else {
		fl.runs.push({ tex, on, add, solid, first: fl.n, count: n });
	}
};
const point = (
	fl: FloorGl,
	x: number,
	y: number,
	z: number,
	c: readonly [number, number, number, number],
	u: number,
	v: number,
) => {
	const o = fl.n * STRIDE;
	const d = fl.data;
	d[o] = x;
	d[o + 1] = y;
	d[o + 2] = z;
	d[o + 3] = c[0];
	d[o + 4] = c[1];
	d[o + 5] = c[2];
	d[o + 6] = c[3];
	d[o + 7] = u;
	d[o + 8] = v;
	fl.n += 1;
};

// The card's painter for one frame's floor (see painter.ts): onto the list,
// for floorDraw.
export const floorPainter = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	cam: Camera,
): Painter => {
	fl.n = 0;
	fl.runs = [];
	const A = (BOWL_FAR + BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	const B = (-2 * BOWL_FAR * BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	// (All of it under the men, as on the page - but for what is said to
	// stand in front of them: see Painter.solid.)
	let solid = false;
	return {
		solid: (on) => {
			solid = on;
		},
		plane: (pl, img, _cols, _rows, alpha = 1, add = false) => {
			const tex = picOf(gl, fl, img, true);
			if (!tex) {
				return;
			}
			const c = [alpha, alpha, alpha, alpha] as const;
			const at = (u: number, v: number) => ({
				x: pl.origin.x + pl.alongX.x * u * pl.w + pl.alongY.x * v * pl.h,
				y: pl.origin.y + pl.alongX.y * u * pl.w + pl.alongY.y * v * pl.h,
				z: pl.origin.z + pl.alongX.z * u * pl.w + pl.alongY.z * v * pl.h,
			});
			runFor(fl, tex, false, add, solid && !add, 6);
			for (const [u, v] of [
				[0, 0],
				[1, 0],
				[1, 1],
				[0, 0],
				[1, 1],
				[0, 1],
			] as const) {
				const p = at(u, v);
				point(fl, p.x, p.y, p.z, c, u, v);
			}
		},
		poly: (pts, color) => {
			const [r, g, b, a] = css(color);
			if (a <= 0 || pts.length < 3) {
				return;
			}
			const c = [r * a, g * a, b * a, a] as const;
			const n = (pts.length - 2) * 3;
			runFor(fl, fl.white, false, false, solid, n);
			for (let i = 1; i < pts.length - 1; i++) {
				for (const p of [pts[0]!, pts[i]!, pts[i + 1]!]) {
					point(fl, p.x, p.y, p.z, c, 0, 0);
				}
			}
		},
		sprite: (img, sx, sy, sw, sh, dx, dy, dw, dh, depth, alpha = 1) => {
			const tex = picOf(gl, fl, img, false);
			if (!tex) {
				return;
			}
			const W = cam.viewW;
			const H = cam.viewH;
			const x0 = (dx / W) * 2 - 1;
			const x1 = ((dx + dw) / W) * 2 - 1;
			const y0 = 1 - (dy / H) * 2;
			const y1 = 1 - ((dy + dh) / H) * 2;
			// (A hair nearer than its foot, so the floor it is stood on never
			// shows through it.)
			const foot = depth === undefined ? 0 : Math.max(BOWL_NEAR, depth - 0.05);
			const z1 = depth === undefined ? 0 : A + B / foot;
			const z0 =
				depth === undefined
					? 0
					: A + B / Math.max(BOWL_NEAR, topDepth(cam, foot, dy, dh));
			const { w: iw, h: ih } = paintedSize(img);
			const u0 = sx / iw;
			const u1 = (sx + sw) / iw;
			const v0 = sy / ih;
			const v1 = (sy + sh) / ih;
			const c = [alpha, alpha, alpha, alpha] as const;
			runFor(fl, tex, true, false, solid && depth !== undefined, 6);
			point(fl, x0, y0, z0, c, u0, v0);
			point(fl, x1, y0, z0, c, u1, v0);
			point(fl, x1, y1, z1, c, u1, v1);
			point(fl, x0, y0, z0, c, u0, v0);
			point(fl, x1, y1, z1, c, u1, v1);
			point(fl, x0, y1, z1, c, u0, v1);
		},
		has: (img) => fl.pics.has(img) || drawable(img),
	};
};

// A SOFT POOL OF SHADOW (see arena.ts drawShadow) round each of these on the
// floor - (x, y) its middle, r its radius (feet), so dark - each over what is
// under it, after all else on the list. (`along`: longer one way than across,
// a shoe's - so far from its middle to its end that way, feet.)
const POOL_PX = 128;
const POOL_C: [number, number, number, number] = [0, 0, 0, 0];
export const floorPools = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	// (`z`: the floor's height under it - on a stage.)
	pools: readonly {
		x: number;
		y: number;
		z?: number;
		r: number;
		dark: number;
		along?: { x: number; y: number };
	}[],
) => {
	if (!fl.pool) {
		const t = gl.createTexture();
		const px = new Uint8Array(POOL_PX * POOL_PX * 4);
		for (let j = 0; j < POOL_PX; j++) {
			for (let i = 0; i < POOL_PX; i++) {
				const d = Math.hypot(
					((i + 0.5) / POOL_PX) * 2 - 1,
					((j + 0.5) / POOL_PX) * 2 - 1,
				);
				const a =
					d < 0.6
						? 0.5 + (0.3 - 0.5) * (d / 0.6)
						: 0.3 * (1 - Math.min(1, (d - 0.6) / 0.4));
				// (Black, its strength as it is laid over: premultiplied.)
				px[(j * POOL_PX + i) * 4 + 3] = Math.round(a * 255);
			}
		}
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA,
			POOL_PX,
			POOL_PX,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			px,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		fl.pool = t;
	}
	for (const { x, y, z: under = 0, r, dark, along } of pools) {
		if (dark <= 0.01) {
			continue;
		}
		POOL_C[0] = dark;
		POOL_C[1] = dark;
		POOL_C[2] = dark;
		POOL_C[3] = dark;
		const c = POOL_C;
		// (A hair over the floor.)
		const z = under + 0.005;
		runFor(fl, fl.pool, false, false, false, 6);
		// (Its end one way, its side.)
		const ex = along?.x ?? r;
		const ey = along?.y ?? 0;
		const long = Math.hypot(ex, ey) || 1;
		const sx = (-ey / long) * r;
		const sy = (ex / long) * r;
		point(fl, x - ex - sx, y - ey - sy, z, c, 0, 0);
		point(fl, x + ex - sx, y + ey - sy, z, c, 1, 0);
		point(fl, x + ex + sx, y + ey + sy, z, c, 1, 1);
		point(fl, x - ex - sx, y - ey - sy, z, c, 0, 0);
		point(fl, x + ex + sx, y + ey + sy, z, c, 1, 1);
		point(fl, x - ex + sx, y - ey + sy, z, c, 0, 1);
	}
};

// What is on the list, in order, each over what is under it - writing how
// far off it is where it stands in front of the men drawn after it (see
// Painter.solid); then the list emptied.
export const floorDraw = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	m: Float32Array,
	// (Behind what is nearer, already drawn - not simply over it.)
	tested = false,
) => {
	if (fl.n === 0) {
		return;
	}
	const { prog } = fl;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(prog.u("uM"), false, m);
	gl.uniform1i(prog.u("uPic"), 0);
	gl.bindVertexArray(fl.vao);
	gl.bindBuffer(gl.ARRAY_BUFFER, fl.buf);
	if (fl.n > fl.room) {
		fl.room = Math.max(fl.room * 2, fl.n);
		gl.bufferData(gl.ARRAY_BUFFER, fl.room * STRIDE * 4, gl.DYNAMIC_DRAW);
	}
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, fl.data, 0, fl.n * STRIDE);
	gl.enable(gl.BLEND);
	gl.depthFunc(tested ? gl.LEQUAL : gl.ALWAYS);
	gl.activeTexture(gl.TEXTURE0);
	// (Only what changes from one to the next told to the card.)
	let was: Run | undefined;
	for (const r of fl.runs) {
		if (r.tex !== was?.tex) {
			gl.bindTexture(gl.TEXTURE_2D, r.tex);
		}
		if (r.on !== was?.on) {
			gl.uniform1f(prog.u("uOn"), r.on ? 1 : 0);
		}
		if (r.add !== was?.add) {
			gl.blendFunc(
				gl.ONE,
				r.add ? gl.ONE_MINUS_SRC_COLOR : gl.ONE_MINUS_SRC_ALPHA,
			);
		}
		if (r.solid !== was?.solid) {
			gl.depthMask(r.solid);
		}
		gl.drawArrays(gl.TRIANGLES, r.first, r.count);
		was = r;
	}
	gl.depthMask(true);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.BLEND);
	gl.bindVertexArray(null);
	fl.n = 0;
	fl.runs = [];
};

// The court's lines (see courtLines.ts drawCourtLines), in their colors
// - `tested`: behind what stands on the floor nearer the camera, already
// drawn (the people courtside, the chairs), not over it.
export const linesDraw = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	m: Float32Array,
	// (The picture's size: the card's canvas may be another game's, too, and
	// bigger - see scene.ts gameSized.)
	size: { w: number; h: number },
	ink: CourtInk,
	college = false,
	tested = false,
	mid?: readonly Strip[],
) => {
	const prog = fl.lineProg;
	let lines = college
		? (fl.collegeLines ??= linesOnto(gl, prog, true))
		: fl.lines;
	if (mid) {
		const had = fl.ownLines;
		if (had?.mid !== mid || had.college !== college) {
			if (had) {
				gl.deleteVertexArray(had.vao);
				gl.deleteBuffer(had.buf);
			}
			fl.ownLines = { ...linesOnto(gl, prog, college, mid), mid, college };
		}
		lines = fl.ownLines!;
	}
	// (As the page has them: not quite solid.)
	const a = 0.92;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(prog.u("uM"), false, m);
	gl.uniform2f(prog.u("uHalf"), size.w / 2, size.h / 2);
	gl.bindVertexArray(lines.vao);
	const tints: number[] = [];
	for (const part of PARTS) {
		// (One that isn't on this floor: none of it.)
		const color = courtInk(ink, part);
		const [r, g, b] = css(color ?? "#000000");
		const k = color ? a : 0;
		tints.push(r * k, g * k, b * k, k);
	}
	gl.uniform4fv(prog.u("uTints"), tints);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.depthFunc(tested ? gl.LEQUAL : gl.ALWAYS);
	gl.depthMask(false);
	gl.drawArrays(gl.TRIANGLES, 0, lines.n);
	gl.depthMask(true);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.BLEND);
	gl.bindVertexArray(null);
};

// THE PAGE'S SHEET: all the page draws for the picture each frame - the
// baskets and the ball, what goes over everything, the heads drawn again
// (see gpu/scene.ts heads) - on one sheet, sent to the card once. (Each
// sheet sent on its own, on a phone, is a wait of its own - and the more of
// it sent, the longer.) Each put on it first (sheetPut); then all laid out
// close together, tallest first, and painted on it (sheetPaint); then sent
// (sheetSend).
export type PageSheet = {
	ctx: PicPen | null;
	tex: WebGLTexture;
	// (For copying out of it on the card: see sheetCopy.)
	fbo: WebGLFramebuffer;
	// The size of it on the card.
	w: number;
	h: number;
	// The widest and tallest picture the card takes.
	most: number;
	// This frame's: each put on it, and how far across and down any is.
	puts: Put[];
	wide: number;
	tall: number;
	// How it is sent (see SEND_WAYS): each tried by turns over the first
	// frames, timed, the quicker kept.
	way?: SendWay;
	tried: Record<SendWay, { ms: number; px: number; n: number }>;
	sends: number;
	// (Frames in a row it has been far bigger than it need be.)
	roomy: number;
};
// A piece of the picture `w` x `h` from (`x0`, `y0`), at (`sx`, `sy`) on the
// sheet once laid out (-1: no room): `draw` draws it, as on the picture.
export type Put = {
	x0: number;
	y0: number;
	w: number;
	h: number;
	sx: number;
	sy: number;
	draw: (ctx: PicPen) => void;
};
// The two ways of sending it: the canvas itself, or its pixels read off it.
// (Which is quicker is the browser's own business.)
type SendWay = "canvas" | "pixels";
const SEND_WAYS: readonly SendWay[] = ["canvas", "pixels"];
// (So many sends of each, tried, before one is kept.)
const SEND_TRIES = 30;
// (Left clear round each picture on it.)
export const SHEET_GAP = 2;
const GAP = SHEET_GAP;
// (Made a quarter bigger than it need be, so as not to be made again each
// frame; and smaller only after so many frames too big.)
const SHEET_ROOM = 1.25;
const SHEET_SHRINK = 30;
// (Kept off the graphics card by the browser - drawn by the page, read back
// each frame to go on the card, it would only have to be fetched back.)
export const sheetOnto = (gl: WebGL2RenderingContext): PageSheet => ({
	ctx: canvasHere() ? pen2d(makeCanvas(), { willReadFrequently: true }) : null,
	tex: gl.createTexture(),
	fbo: gl.createFramebuffer(),
	w: 0,
	h: 0,
	most: gl.getParameter(gl.MAX_TEXTURE_SIZE) as number,
	puts: [],
	wide: 0,
	tall: 0,
	tried: {
		canvas: { ms: 0, px: 0, n: 0 },
		pixels: { ms: 0, px: 0, n: 0 },
	},
	sends: 0,
	roomy: 0,
});
export const sheetBegin = (s: PageSheet) => {
	s.puts = [];
	s.wide = 0;
	s.tall = 0;
};
// It on the sheet, if there is room on the card for it.
export const sheetPut = (
	s: PageSheet,
	x0: number,
	y0: number,
	w: number,
	h: number,
	draw: Put["draw"],
): Put | undefined => {
	if (
		!s.ctx ||
		w <= 0 ||
		h <= 0 ||
		w + 2 * GAP > s.most ||
		h + 2 * GAP > s.most
	) {
		return undefined;
	}
	const put = { x0, y0, w, h, sx: -1, sy: -1, draw };
	s.puts.push(put);
	return put;
};
// Laid out in rows, tallest first, each row about as long as the sheet is
// tall.
const sheetLay = (s: PageSheet) => {
	let area = 0;
	let widest = 0;
	for (const p of s.puts) {
		area += (p.w + GAP) * (p.h + GAP);
		widest = Math.max(widest, p.w + 2 * GAP);
	}
	const across = Math.min(
		s.most,
		Math.max(widest, Math.ceil(Math.sqrt(area) * 1.15)),
	);
	let left = GAP;
	let top = GAP;
	let row = 0;
	for (const p of [...s.puts].sort((a, b) => b.h - a.h)) {
		if (left + p.w + GAP > across && left > GAP) {
			left = GAP;
			top += row + GAP;
			row = 0;
		}
		if (top + p.h + GAP > s.most) {
			continue;
		}
		p.sx = left;
		p.sy = top;
		left += p.w + GAP;
		row = Math.max(row, p.h);
		s.wide = Math.max(s.wide, left);
		s.tall = Math.max(s.tall, top + row + GAP);
	}
};
export const sheetPaint = (s: PageSheet) => {
	const ctx = s.ctx;
	if (!ctx || s.puts.length === 0) {
		return;
	}
	sheetLay(s);
	const cv = ctx.canvas;
	// (Made bigger when it must be; smaller again once it has been more than
	// twice as big as it need be for a while - the lights down for the
	// lineups take all of the picture, a frame of play a corner of it; and
	// sent from, all of it may be read, not only the part drawn on.)
	const w = Math.ceil((s.wide * SHEET_ROOM) / 64) * 64;
	const h = Math.ceil((s.tall * SHEET_ROOM) / 64) * 64;
	if (cv.width < s.wide || cv.height < s.tall) {
		cv.width = Math.max(cv.width, w);
		cv.height = Math.max(cv.height, h);
		s.roomy = 0;
	} else if (cv.width * cv.height > 2 * w * h) {
		s.roomy += 1;
		if (s.roomy > SHEET_SHRINK) {
			cv.width = w;
			cv.height = h;
			s.roomy = 0;
		}
	} else {
		s.roomy = 0;
	}
	ctx.setTransform(1, 0, 0, 1, 0, 0);
	ctx.clearRect(0, 0, s.wide, s.tall);
	for (const p of s.puts) {
		if (p.sx < 0) {
			continue;
		}
		ctx.save();
		ctx.setTransform(1, 0, 0, 1, p.sx - p.x0, p.sy - p.y0);
		cutPaint(ctx, { x: p.x0, y: p.y0, w: p.w, h: p.h }, p.draw);
		ctx.restore();
	}
};
// (The way it is sent this time: the one kept, or the next to try.)
const wayOf = (s: PageSheet): SendWay =>
	s.way ?? SEND_WAYS[s.sends % SEND_WAYS.length]!;
export const sheetSend = (gl: WebGL2RenderingContext, s: PageSheet) => {
	const ctx = s.ctx;
	if (!ctx || s.puts.length === 0 || s.wide === 0) {
		return;
	}
	const cv = ctx.canvas;
	gl.activeTexture(gl.TEXTURE0);
	// (On the card as big as the sheet, made so once; only the part of it
	// drawn on sent over each frame.)
	gl.bindTexture(gl.TEXTURE_2D, s.tex);
	if (s.w !== cv.width || s.h !== cv.height) {
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			cv.width,
			cv.height,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			null,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		s.w = cv.width;
		s.h = cv.height;
		readFrom(gl, s.fbo, () =>
			gl.framebufferTexture2D(
				gl.READ_FRAMEBUFFER,
				gl.COLOR_ATTACHMENT0,
				gl.TEXTURE_2D,
				s.tex,
				0,
			),
		);
	}
	const w = Math.min(s.wide, cv.width);
	const h = Math.min(s.tall, cv.height);
	const way = wayOf(s);
	const t0 = performance.now();
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
	if (way === "pixels") {
		gl.texSubImage2D(
			gl.TEXTURE_2D,
			0,
			0,
			0,
			w,
			h,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			ctx.getImageData(0, 0, w, h).data,
		);
	} else {
		gl.texSubImage2D(
			gl.TEXTURE_2D,
			0,
			0,
			0,
			w,
			h,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			cv,
		);
	}
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	if (!s.way) {
		const t = s.tried[way];
		t.ms += performance.now() - t0;
		t.px += w * h;
		t.n += 1;
		s.sends += 1;
		if (SEND_WAYS.every((x) => s.tried[x].n >= SEND_TRIES)) {
			const rate = (x: SendWay) => s.tried[x].ms / Math.max(1, s.tried[x].px);
			s.way = SEND_WAYS.reduce((a, b) => (rate(b) < rate(a) ? b : a));
		}
	}
};
// Which way it is sent, for the frame rate meter: 1 the canvas itself, 2
// its pixels (0: still trying both).
export const sheetWay = (s: PageSheet): number =>
	s.way === undefined ? 0 : SEND_WAYS.indexOf(s.way) + 1;
// Pieces of the sheet, once it is on the card, copied each into the corner
// of a picture of its own (made `w` x `h` if it is not), there for frames
// after - with the clear pixels after it each way on the sheet (see GAP),
// so its edges are soft into nothing, not into an old piece.
export const sheetCopy = (
	gl: WebGL2RenderingContext,
	s: PageSheet,
	into: readonly {
		put: Put;
		tex: WebGLTexture;
		made: boolean;
		w: number;
		h: number;
		filter: number;
		// (Where in it - its corner, none: from the corner.)
		x?: number;
		y?: number;
	}[],
) => {
	if (into.length === 0 || s.w === 0) {
		return;
	}
	gl.activeTexture(gl.TEXTURE0);
	readFrom(gl, s.fbo, () => {
		for (const { put, tex, made, w, h, filter, x = 0, y = 0 } of into) {
			if (put.sx < 0) {
				continue;
			}
			gl.bindTexture(gl.TEXTURE_2D, tex);
			if (!made) {
				gl.texImage2D(
					gl.TEXTURE_2D,
					0,
					gl.RGBA8,
					w,
					h,
					0,
					gl.RGBA,
					gl.UNSIGNED_BYTE,
					null,
				);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, filter);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, filter);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
			}
			gl.copyTexSubImage2D(
				gl.TEXTURE_2D,
				0,
				x,
				y,
				put.sx,
				put.sy,
				Math.min(put.w + GAP, w, s.w - put.sx),
				Math.min(put.h + GAP, h, s.h - put.sy),
			);
		}
	});
};

// THE BASKETS AND THE BALL WHERE NOBODY HAS IT (see scene.ts hoopsAndBalls),
// AND WHAT GOES OVER EVERYTHING: each drawn as the page draws it, onto the
// page's sheet; each stood where it is on the picture, as far off as it is
// put among the men - what is nearer in front of it, what is further
// behind.
// Where a box comes out on the picture: the part of it in front of the
// camera - each corner there, and where each line from one to a corner
// behind comes through (as near as the picture is drawn true: see
// camera.ts project) - nothing, if none of it is.
const NEAREST = 0.5;
const boxOn = (
	cam: Camera,
	box: readonly Pt3[],
): [number, number, number, number] => {
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	const take = (p: Pt3) => {
		const q = project(cam, p);
		x0 = Math.min(x0, q.x);
		y0 = Math.min(y0, q.y);
		x1 = Math.max(x1, q.x);
		y1 = Math.max(y1, q.y);
	};
	const d = box.map((p) => depthOf(cam, p));
	for (const [i, a] of box.entries()) {
		const da = d[i]!;
		if (da >= NEAREST) {
			take(a);
			continue;
		}
		for (const [j, b] of box.entries()) {
			const db = d[j]!;
			if (db >= NEAREST) {
				const u = (NEAREST - da) / (db - da);
				take({
					x: a.x + (b.x - a.x) * u,
					y: a.y + (b.y - a.y) * u,
					z: a.z + (b.z - a.z) * u,
				});
			}
		}
	}
	return [x0, y0, x1, y1];
};
// The part of the picture it is drawn in (all of it, if neither its box nor
// its part of the picture is said).
export const itemRect = (
	cam: Camera,
	it: FrameItem,
): [number, number, number, number] => {
	const W = cam.viewW;
	const H = cam.viewH;
	let [x0, y0, x1, y1] = it.rect ?? [0, 0, W, H];
	if (it.box) {
		[x0, y0, x1, y1] = boxOn(cam, it.box);
	}
	return [
		Math.max(0, Math.floor(x0) - 4),
		Math.max(0, Math.floor(y0) - 4),
		Math.min(W, Math.ceil(x1) + 4),
		Math.min(H, Math.ceil(y1) + 4),
	];
};
// Each on the sheet.
export type ItemPut = { it: FrameItem; put: Put };
export const itemsPut = (
	s: PageSheet,
	cam: Camera,
	items: readonly FrameItem[],
): ItemPut[] => {
	const out: ItemPut[] = [];
	for (const it of items) {
		const [x0, y0, x1, y1] = itemRect(cam, it);
		const put = sheetPut(s, x0, y0, x1 - x0, y1 - y0, it.draw);
		if (put) {
			out.push({ it, put });
		}
	}
	return out;
};
// And them on the picture, from the sheet once it is on the card.
export const itemsDraw = (
	gl: WebGL2RenderingContext,
	fl: FloorGl,
	m: Float32Array,
	cam: Camera,
	s: PageSheet,
	puts: readonly ItemPut[],
) => {
	if (puts.length === 0 || s.w === 0) {
		return;
	}
	const W = cam.viewW;
	const H = cam.viewH;
	const A = (BOWL_FAR + BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	const B = (-2 * BOWL_FAR * BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR);
	fl.n = 0;
	fl.runs = [];
	const one = [1, 1, 1, 1] as const;
	for (const { it, put: c } of puts) {
		if (c.sx < 0) {
			continue;
		}
		const X0 = (c.x0 / W) * 2 - 1;
		const X1 = ((c.x0 + c.w) / W) * 2 - 1;
		const Y0 = 1 - (c.y0 / H) * 2;
		const Y1 = 1 - ((c.y0 + c.h) / H) * 2;
		const z = A + B / Math.max(BOWL_NEAR, it.depth);
		const u0 = c.sx / s.w;
		const u1 = (c.sx + c.w) / s.w;
		const v0 = c.sy / s.h;
		const v1 = (c.sy + c.h) / s.h;
		runFor(fl, s.tex, true, false, true, 6);
		point(fl, X0, Y0, z, one, u0, v0);
		point(fl, X1, Y0, z, one, u1, v0);
		point(fl, X1, Y1, z, one, u1, v1);
		point(fl, X0, Y0, z, one, u0, v0);
		point(fl, X1, Y1, z, one, u1, v1);
		point(fl, X0, Y1, z, one, u0, v1);
	}
	floorDraw(gl, fl, m, true);
};
