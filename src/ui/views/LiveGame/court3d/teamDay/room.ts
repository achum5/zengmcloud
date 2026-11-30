import { bowlMatrix, TONE_URL } from "../bowlData.ts";
import type { Camera } from "../camera.ts";
import { buffer, compile, rgb, type Prog } from "../gpu/gl.ts";

// A ROOM OF ITS OWN, BUILT IN BLENDER (see tools/team-day/plane.py): the
// team plane's cabin, a locker room - drawn on the graphics card in place
// of the arena's bowl (see scene.ts Venue.room), the men in it after, in
// front of it or behind its seats as they are. Its light was baked by
// Cycles into a picture of the light alone (no colors: its seats and its
// cove glow take the team's when it is drawn): its own lights in the left
// half, the cove's in the right, white.
//
// The file, little-endian:
//   header: "ROOM", version, points, indices, seats (u32 each); feet a unit
//     of position, the brightest light, the brightest of the cove's (f32
//     each); bytes an index, the lightmap's size, anchors (u32 each)
//   anchors (f32 each: what they are is the room's own - see ROOMS)
//   points: x, y, z (i16 each, in units) and a pad; u, v (u16 each: the
//     logo's, the stitching's); its place in the lightmap (u16 each); its
//     material (u8: ROOM_MATERIALS) and three pads
//   indices: triangles, padded to 4
//   seats: x, y, z of the pan (i16 each, in units), the way it faces (i16:
//     -32767..32767 for -pi..pi); what is in it (u8: SEAT_KINDS), pads

// The materials, by number (as plane.py's MATS has them).
export const ROOM_MATERIALS = [
	"carpet",
	"wall",
	"bin",
	"seam",
	"psu",
	"ceiling",
	"cove",
	"downlight",
	"window",
	"reveal",
	"shade",
	"seat",
	"seatDark",
	"stitch",
	"logo",
	"console",
	"tableTop",
	"metal",
	"pillow",
	"partition",
	"wood",
	"exitSign",
	"galley",
	"galleyLight",
	"black",
	"bag",
	"cards",
	"domino",
	"readingLight",
	"strap",
	"pathLight",
	"screen",
] as const;
export type RoomMaterial = (typeof ROOM_MATERIALS)[number];
export const SEAT_KINDS = ["row", "club", "pillow", "bag"] as const;
export type SeatKind = (typeof SEAT_KINDS)[number];

export type RoomSeat = {
	x: number;
	y: number;
	// The top of its pan.
	z: number;
	// The way it faces (radians: 0 along x).
	angle: number;
	kind: SeatKind;
};

export type Room = {
	points: number;
	unit: number;
	pos: Int16Array;
	uv: Uint16Array;
	lm: Uint16Array;
	mat: Uint8Array;
	index: Uint16Array | Uint32Array;
	baseMax: number;
	coveMax: number;
	lmSize: number;
	anchors: number[];
	seats: RoomSeat[];
};

export const parseRoom = (buf: ArrayBuffer): Room => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "ROOM" || dv.getUint32(4, true) !== 1) {
		throw new Error("not a room");
	}
	const points = dv.getUint32(8, true);
	const nIdx = dv.getUint32(12, true);
	const nSeats = dv.getUint32(16, true);
	const unit = dv.getFloat32(20, true);
	const baseMax = dv.getFloat32(24, true);
	const coveMax = dv.getFloat32(28, true);
	const indexBytes = dv.getUint32(32, true);
	const lmSize = dv.getUint32(36, true);
	const nAnchors = dv.getUint32(40, true);
	let at = 44;
	const anchors: number[] = [];
	for (let i = 0; i < nAnchors; i++) {
		anchors.push(dv.getFloat32(at + i * 4, true));
	}
	at += nAnchors * 4;
	// (Copied out, so each starts where its kind must.)
	const pos = new Int16Array(buf.slice(at, at + points * 8));
	at += points * 8;
	const uv = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const lm = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const mat = new Uint8Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const index =
		indexBytes === 4
			? new Uint32Array(buf.slice(at, at + nIdx * 4))
			: new Uint16Array(buf.slice(at, at + nIdx * 2));
	at += Math.ceil((nIdx * indexBytes) / 4) * 4;
	const seats: RoomSeat[] = [];
	for (let i = 0; i < nSeats; i++) {
		const o = at + i * 8;
		seats.push({
			x: dv.getInt16(o, true) * unit,
			y: dv.getInt16(o + 2, true) * unit,
			z: dv.getInt16(o + 4, true) * unit,
			angle: (dv.getInt16(o + 6, true) / 32767) * Math.PI,
			kind: SEAT_KINDS[dv.getUint8(at + nSeats * 8 + i * 4)] ?? "row",
		});
	}
	return {
		points,
		unit,
		pos,
		uv,
		lm,
		mat,
		index,
		baseMax,
		coveMax,
		lmSize,
		anchors,
		seats,
	};
};

// A room and its light, fetched once a visit (bump the v when its script's
// export is run again: the browser keeps the old one otherwise).
export type RoomData = { room: Room; light: HTMLImageElement };
const ROOM_V = 1;
const loading = new Map<string, Promise<RoomData | undefined>>();
export const loadRoom = (name: string): Promise<RoomData | undefined> => {
	let p = loading.get(name);
	if (!p) {
		p = (async () => {
			try {
				const [buf, light] = await Promise.all([
					fetch(`/img/team-day/${name}.bin?v=${ROOM_V}`).then((r) =>
						r.ok ? r.arrayBuffer() : Promise.reject(new Error("none")),
					),
					new Promise<HTMLImageElement>((resolve, reject) => {
						const img = new Image();
						img.onload = () => resolve(img);
						img.onerror = reject;
						img.src = `/img/team-day/${name}-light.png?v=${ROOM_V}`;
					}),
				]);
				return { room: parseRoom(buf), light };
			} catch {
				loading.delete(name);
				return undefined;
			}
		})();
		loading.set(name, p);
	}
	return p;
};

// HOW IT LOOKS FOR A TEAM: each material's color ("#rrggbb") where it isn't
// the room's own, the glow of its cove, its logo (on the headrests, the
// bags - transparent round it).
export type RoomLook = {
	colors: Partial<Record<RoomMaterial, string>>;
	cove: string;
	logo?: HTMLCanvasElement;
};

// The room's own colors, and what gives off light of its own (color, and
// how bright).
const ALBEDO: Record<RoomMaterial, string> = {
	carpet: "#1c2230",
	wall: "#d9d6cf",
	bin: "#e3e0d9",
	seam: "#8f8c86",
	psu: "#c9c6bf",
	ceiling: "#ecebe6",
	cove: "#ffffff",
	downlight: "#ffffff",
	window: "#05070c",
	reveal: "#cfccc5",
	shade: "#e8e5de",
	seat: "#1d2a3a",
	seatDark: "#141b26",
	stitch: "#c4ced4",
	logo: "#c4ced4",
	console: "#d7d4cd",
	tableTop: "#202a36",
	metal: "#9a9da2",
	pillow: "#f2f1ee",
	partition: "#232831",
	wood: "#a8763f",
	exitSign: "#000000",
	galley: "#77746e",
	galleyLight: "#ffffff",
	black: "#0b0c0e",
	bag: "#1d2a3a",
	cards: "#f4f2ec",
	domino: "#111214",
	readingLight: "#ffffff",
	strap: "#b3262b",
	pathLight: "#ffffff",
	screen: "#0a0d12",
};
const EMIT: Partial<Record<RoomMaterial, [string, number]>> = {
	downlight: ["#ffd9a8", 3.5],
	exitSign: ["#ff3b2f", 2.2],
	galleyLight: ["#fff1dc", 3],
	readingLight: ["#fff4e0", 5],
	pathLight: ["#ffcf8a", 1.6],
	// (A little of the night on the glass.)
	window: ["#1a2233", 0.06],
};
// The cove's strip itself, lit: this much brighter than the light it casts.
const COVE_GLOW = 3.2;
const EXPOSURE = 2 ** 0.35;

const linear = (hex: string): [number, number, number] =>
	rgb(hex, "#000000").map((v) =>
		v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4,
	) as [number, number, number];

const N = ROOM_MATERIALS.length;
const id = (m: RoomMaterial) => ROOM_MATERIALS.indexOf(m);

// The table of colors (AgX, as the bowl's - see bowl.py export_tone): 33 a
// side, each color in stops from 2^LO to 2^HI.
const TONE_N = 33;
const TONE_LO = -12.47393;
const TONE_HI = 4.026069;

const VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
in vec2 aLm;
in float aMat;
uniform mat4 uM;
uniform float uUnit;
out vec2 vUv;
out vec2 vLm;
out vec3 vW;
flat out int vMat;
void main() {
	vec3 w = aPos * uUnit;
	gl_Position = uM * vec4(w, 1.0);
	vUv = aUv;
	vLm = aLm;
	vW = w;
	vMat = int(aMat + 0.5);
}`;
const FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vLm;
in vec3 vW;
flat in int vMat;
uniform sampler2D uLight;
uniform sampler2D uLogo;
uniform highp sampler3D uTone;
uniform vec3 uAlbedo[${N}];
uniform vec3 uEmit[${N}];
uniform float uBaseMax;
uniform float uCoveMax;
uniform vec3 uCove;
uniform float uHalf;
out vec4 o;
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}
float hash(vec2 p) {
	return fract(sin(dot(p, vec2(127.1, 311.7))) * 43758.5453);
}
void main() {
	float x = clamp(vLm.x, uHalf, 1.0 - uHalf) * 0.5;
	vec3 b = texture(uLight, vec2(x, vLm.y)).rgb;
	float cv = texture(uLight, vec2(0.5 + x, vLm.y)).r;
	vec3 light = b * b * uBaseMax + cv * cv * uCoveMax * uCove;
	vec3 alb = uAlbedo[vMat];
	if (vMat == ${id("logo")}) {
		vec4 l = texture(uLogo, vUv);
		alb = mix(uAlbedo[${id("seat")}], l.rgb, l.a);
	} else if (vMat == ${id("carpet")}) {
		// Its fleck, and its pile's slow unevenness.
		vec2 p = vW.xy * 9.0;
		float f = hash(floor(p));
		float big = hash(floor(vW.xy * 0.7));
		alb *= 0.8 + 0.45 * step(0.82, f) + 0.12 * big;
	}
	vec3 c = alb * light + uEmit[vMat];
	if (vMat == ${id("cove")}) {
		c = uCove * ${COVE_GLOW.toFixed(2)};
	}
	o = vec4(tone(c), 1.0);
}`;

type Card = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	room: Room;
	light: WebGLTexture;
	logo: WebGLTexture;
	logoOf?: HTMLCanvasElement;
	tone?: WebGLTexture;
	lost: boolean;
};

const cards = new WeakMap<WebGL2RenderingContext, Card | null>();
let toneImg: HTMLImageElement | undefined;

const tex2d = (gl: WebGL2RenderingContext) => {
	const t = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(4),
	);
	return t;
};

const start = (
	gl: WebGL2RenderingContext,
	data: RoomData,
): Card | undefined => {
	const prog = compile(gl, VERT, FRAG);
	if (!prog) {
		return undefined;
	}
	const { room } = data;
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const at = (
		name: string,
		arr: ArrayBufferView,
		size: number,
		type: number,
		normalized: boolean,
		stride: number,
	) => {
		const loc = gl.getAttribLocation(prog.p, name);
		const b = buffer(gl, arr);
		if (loc >= 0) {
			gl.bindBuffer(gl.ARRAY_BUFFER, b);
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, normalized, stride, 0);
		}
	};
	at("aPos", room.pos, 3, gl.SHORT, false, 8);
	at("aUv", room.uv, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aLm", room.lm, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aMat", room.mat, 1, gl.UNSIGNED_BYTE, false, 4);
	buffer(gl, room.index, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);

	// Its light: as it was baked, no color taken out of it.
	const light = tex2d(gl);
	gl.bindTexture(gl.TEXTURE_2D, light);
	gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
	gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB, gl.RGB, gl.UNSIGNED_BYTE, data.light);
	gl.pixelStorei(
		gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
		gl.BROWSER_DEFAULT_WEBGL,
	);

	const c: Card = { prog, vao, room, light, logo: tex2d(gl), lost: false };
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		c.lost = true;
	});
	return c;
};

// The table of colors, from its picture: once it is in.
const toneOf = (gl: WebGL2RenderingContext, c: Card) => {
	if (c.tone) {
		return c.tone;
	}
	if (!toneImg) {
		toneImg = new Image();
		toneImg.src = TONE_URL;
	}
	if (!toneImg.complete || toneImg.naturalWidth !== TONE_N * TONE_N) {
		return undefined;
	}
	const pic = document.createElement("canvas");
	pic.width = TONE_N * TONE_N;
	pic.height = TONE_N;
	const ctx = pic.getContext("2d")!;
	ctx.drawImage(toneImg, 0, 0);
	const px = ctx.getImageData(0, 0, pic.width, pic.height).data;
	const data = new Uint8Array(TONE_N * TONE_N * TONE_N * 4);
	for (let b = 0; b < TONE_N; b++) {
		for (let g = 0; g < TONE_N; g++) {
			for (let r = 0; r < TONE_N; r++) {
				const from = (g * pic.width + b * TONE_N + r) * 4;
				const to = ((b * TONE_N + g) * TONE_N + r) * 4;
				data[to] = px[from]!;
				data[to + 1] = px[from + 1]!;
				data[to + 2] = px[from + 2]!;
				data[to + 3] = 255;
			}
		}
	}
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, t);
	gl.texParameteri(gl.TEXTURE_3D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_3D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	for (const w of [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T, gl.TEXTURE_WRAP_R]) {
		gl.texParameteri(gl.TEXTURE_3D, w, gl.CLAMP_TO_EDGE);
	}
	gl.texImage3D(
		gl.TEXTURE_3D,
		0,
		gl.RGBA8,
		TONE_N,
		TONE_N,
		TONE_N,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		data,
	);
	c.tone = t;
	return t;
};

// THE ROOM ON THE CARD THE SCENE IS DRAWN ON (see gpu/scene.ts), first,
// into the picture W x H, with how near each point of it is - so the men
// drawn after go behind what is in front of them. False if it can't be yet.
export const paintRoomOn = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	data: RoomData,
	look: RoomLook,
	W: number,
	H: number,
): boolean => {
	let c = cards.get(gl);
	if (c === undefined || (c && c.room !== data.room)) {
		try {
			c = start(gl, data) ?? null;
		} catch {
			c = null;
		}
		cards.set(gl, c);
	}
	if (!c || c.lost) {
		return false;
	}
	const tone = toneOf(gl, c);
	if (!tone) {
		return false;
	}
	const { room } = c;
	gl.viewport(0, 0, W, H);
	gl.clearColor(0, 0, 0, 1);
	gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.useProgram(c.prog.p);
	gl.uniformMatrix4fv(c.prog.u("uM"), false, bowlMatrix(cam));
	gl.uniform1f(c.prog.u("uUnit"), room.unit);
	gl.uniform1f(c.prog.u("uBaseMax"), room.baseMax);
	gl.uniform1f(c.prog.u("uCoveMax"), room.coveMax);
	gl.uniform1f(c.prog.u("uHalf"), 0.5 / room.lmSize);
	gl.uniform3fv(c.prog.u("uCove"), linear(look.cove));
	const albedo = new Float32Array(N * 3);
	const emit = new Float32Array(N * 3);
	ROOM_MATERIALS.forEach((name, i) => {
		albedo.set(linear(look.colors[name] ?? ALBEDO[name]), i * 3);
		const e = EMIT[name];
		if (e) {
			const [r, g, b] = linear(e[0]);
			emit.set([r * e[1], g * e[1], b * e[1]], i * 3);
		}
	});
	gl.uniform3fv(c.prog.u("uAlbedo"), albedo);
	gl.uniform3fv(c.prog.u("uEmit"), emit);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, tone);
	gl.uniform1i(c.prog.u("uTone"), 0);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, c.light);
	gl.uniform1i(c.prog.u("uLight"), 1);
	gl.activeTexture(gl.TEXTURE2);
	gl.bindTexture(gl.TEXTURE_2D, c.logo);
	if (look.logo && c.logoOf !== look.logo) {
		c.logoOf = look.logo;
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		try {
			gl.texImage2D(
				gl.TEXTURE_2D,
				0,
				gl.RGBA,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				look.logo,
			);
			gl.generateMipmap(gl.TEXTURE_2D);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_MIN_FILTER,
				gl.LINEAR_MIPMAP_LINEAR,
			);
		} catch {
			// (A picture from somewhere that won't have it read: none.)
		}
	}
	gl.uniform1i(c.prog.u("uLogo"), 2);
	gl.bindVertexArray(c.vao);
	gl.drawElements(
		gl.TRIANGLES,
		room.index.length,
		room.index instanceof Uint32Array ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT,
		0,
	);
	gl.bindVertexArray(null);
	gl.activeTexture(gl.TEXTURE0);
	return true;
};
