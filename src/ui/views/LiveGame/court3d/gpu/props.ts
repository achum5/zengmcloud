import {
	loadSource,
	type PicCanvas,
	type PicSource,
	sourceDecoded,
} from "../canvases.ts";
import type { HoopRing } from "../arena.ts";
import { TONE_N, toneTexture } from "../toneTable.ts";
import { COURT_H, COURT_W, RIM_INSET } from "../../courtSpots.ts";
import { RIM_R, RIM_Z } from "../geometry.ts";
import { boxInSight } from "../bowlChunks.ts";
import { buffer, compileSoon, css, type Prog } from "./gl.ts";
import { fetchedAgain, sendPicture } from "./cardSize.ts";
import { KEEP_MS, letGoOf, unusedFor } from "../letGo.ts";

// THE THINGS STANDING ON THE ARENA'S FLOOR, BUILT IN BLENDER (see
// tools/court3d-arena/props.py) - the baskets (the stanchion, its steel arm
// and boom, the backboard and the shot clock's housing), the scorer's table
// (its LED face, its rail, the counter, the step and the curtain behind it)
// and the benches' chairs, and the seats on the floor (the chairs, the
// steps); and what is on the table and round the benches (extras.py: the
// monitors and laptops, the towels, the coolers, the bottles and cups) -
// each set its own file - drawn on
// the card among the men (see scene.ts), each point as near the camera as
// it is, so a man goes in front of the base or behind the column as he is.
// Their light was baked by Cycles under the bowl's court lights into a
// picture of the light alone (no colors in it: the pads take the home
// team's here). Left to the page's drawing (see scene.ts hoopsAndBalls):
// the rims and nets, the clocks' faces.
//
// The file, little-endian:
//   header: "PROP", version, points, opaque indices, see-through indices
//     (u32 each); feet a unit of position, the brightest light (f32 each);
//     bytes an index, the lightmap's size (u32 each)
//   points: x, y, z (i16 each, in units) and a pad; u, v (u16 each: a
//     panel's picture); its place in the lightmap (u16 each); its material
//     (u8: PROP_MATERIALS), which basket it is of (0 none, 1 the left, 2 the
//     right), how much it goes with that basket's shake and how much down
//     with its rim (u8 each, of 255)
//   indices: the opaque triangles, then the see-through, padded to 4
//   the opaque cut into pieces, each at a few levels of detail: see
//     tools/court3d-arena/propsPieces.mjs, run on it after (a file without:
//     drawn whole)

// The materials, by number (as props.py's MATS has them).
export const PROP_MATERIALS = [
	"pad",
	"print",
	"arm",
	"metal",
	"steel",
	"black",
	"frame",
	"paint",
	"glass",
	"screen",
	"screenOff",
	"bracket",
	"horn",
	"clock",
	"curtain",
	"glow",
	"lid",
	"bottle",
	"cap",
	"trim",
	"towel",
	"cooler",
	"tape",
] as const;
export type PropMaterial = (typeof PROP_MATERIALS)[number];

export type Props = {
	points: number;
	unit: number;
	pos: Int16Array;
	uv: Uint16Array;
	lm: Uint16Array;
	mat: Uint8Array;
	index: Uint16Array | Uint32Array;
	solid: number;
	clear: number;
	brightest: number;
	lmSize: number;
	pieces?: Pieces;
};
// THE OPAQUE FACES, A PIECE AT A TIME (see propsPieces.mjs): `n` of them,
// each with its box (feet, let out by PIECE_ROOM: a basket shakes), at each
// level so far off the finest (feet: `off`) - where in the indices each
// piece at each level starts, one after another (`at`, the last's end after
// it).
type Pieces = {
	n: number;
	off: number[];
	boxes: Float32Array[];
	at: Uint32Array;
};
const PIECE_ROOM = 1;
const PIECES = 0x53454350;
const parsePieces = (dv: DataView, from: number): Pieces | undefined => {
	if (from + 16 > dv.byteLength || dv.getUint32(from, true) !== PIECES) {
		return undefined;
	}
	const n = dv.getUint32(from + 4, true);
	const levels = dv.getUint32(from + 8, true);
	let at = from + 16;
	const off = Array.from({ length: levels }, (_, l) =>
		dv.getFloat32(at + l * 4, true),
	);
	at += levels * 4;
	const boxes = Array.from({ length: n }, (_, i) =>
		Float32Array.from(
			{ length: 6 },
			(_, c) =>
				dv.getFloat32(at + (i * 6 + c) * 4, true) +
				(c < 3 ? -PIECE_ROOM : PIECE_ROOM),
		),
	);
	at += n * 24;
	const starts = new Uint32Array(n * levels + 1);
	for (let i = 0; i < n * levels; i++) {
		starts[i + 1] = starts[i]! + dv.getUint32(at + i * 4, true);
	}
	return { n, off, boxes, at: starts };
};

export const parseProps = (buf: ArrayBuffer): Props => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "PROP" || dv.getUint32(4, true) !== 1) {
		throw new Error("not the arena's props");
	}
	const points = dv.getUint32(8, true);
	const solid = dv.getUint32(12, true);
	const clear = dv.getUint32(16, true);
	const unit = dv.getFloat32(20, true);
	const brightest = dv.getFloat32(24, true);
	const indexBytes = dv.getUint32(28, true);
	const lmSize = dv.getUint32(32, true);
	let at = 36;
	const pos = new Int16Array(buf.slice(at, at + points * 8));
	at += points * 8;
	const uv = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const lm = new Uint16Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const mat = new Uint8Array(buf.slice(at, at + points * 4));
	at += points * 4;
	const n = solid + clear;
	const index =
		indexBytes === 4
			? new Uint32Array(buf.slice(at, at + n * 4))
			: new Uint16Array(buf.slice(at, at + n * 2));
	const pieces = parsePieces(dv, at + ((n * indexBytes + 3) & ~3));
	return {
		points,
		unit,
		pos,
		uv,
		lm,
		mat,
		index,
		solid,
		clear,
		brightest,
		lmSize,
		...(pieces ? { pieces } : {}),
	};
};

// Each set's file (and its light beside it), fetched once a visit (bump
// its v when props.py's export is run again: the browser keeps the old one
// otherwise).
const FILES = {
	baskets: { name: "props", v: 4 },
	sideline: { name: "sideline", v: 4 },
	courtside: { name: "courtside", v: 5 },
	// What is on the table and round the benches (see extras.py).
	extras: { name: "extras", v: 2 },
};
export type PropSet = keyof typeof FILES;
type Loaded = { props: Props; light: PicSource; lightUrl: string };
const loads: Partial<
	Record<
		PropSet,
		{ loading?: Promise<Loaded | undefined>; loaded?: Loaded; failed?: number }
	>
> = {};
// (Not fetched again for so long after it couldn't be - offline, say.)
const RETRY_MS = 30_000;
// Its light let go of once the card that wants it has it (see letGo.ts):
// fetched again for the next - from the browser's own store, as a rule.
// (Or, where no card comes for it, once not asked for in a while.)
const letGoOfLoaded = (set: PropSet) => {
	const l = loads[set];
	if (l?.loaded) {
		letGoOf(l.loaded.light);
		loads[set] = undefined;
	}
};
const used: Partial<Record<PropSet, () => void>> = {};
const usedNow = (set: PropSet) => {
	(used[set] ??= unusedFor(KEEP_MS, () => letGoOfLoaded(set)))();
};
const load = (set: PropSet) => {
	const l = (loads[set] ??= {});
	const { name, v } = FILES[set];
	if (
		!l.loading &&
		l.failed !== undefined &&
		performance.now() - l.failed < RETRY_MS
	) {
		return undefined;
	}
	l.loading ??= (async () => {
		try {
			const lightUrl = `/img/arena/${name}-light.png?v=${v}`;
			const [buf, light] = await Promise.all([
				fetch(`/img/arena/${name}.bin?v=${v}`).then((r) =>
					r.ok ? r.arrayBuffer() : Promise.reject(new Error("none")),
				),
				loadSource(lightUrl, { raw: true }),
			]);
			// (Its picture made ready to send over now, not in the frame
			// that sends it.)
			await sourceDecoded(light);
			l.loaded = { props: parseProps(buf), light, lightUrl };
			usedNow(set);
			return l.loaded;
		} catch {
			// (Tried again a while after.)
			l.loading = undefined;
			l.failed = performance.now();
			return undefined;
		}
	})();
	return l.loading;
};

// HOW THEY LOOK TONIGHT: the home team's pad color, the picture printed on
// the pads and the one the lit boxes show, how each basket is ringing (the
// left's, the right's - see arena.ts hoopRing), and whether the lights
// round the glass are on (the period's clock run out). (The table's: its
// counter's top, its own top's picture, its face's.)
export type PropsLook = {
	pad: string;
	print: PicCanvas | undefined;
	screen: PicCanvas | undefined;
	rings: [HoopRing, HoopRing];
	out: boolean;
	// Each bench's team color (the road team's, the home team's).
	teams?: [string, string];
	// The drinks coolers' color; none of it drawn nearer the camera than
	// this (feet - a camera in among the seats sees past them).
	cooler?: string;
	near?: number;
	// The photographers' boxes' tape (see arena.ts photoTape).
	tape?: string;
	// How much of the light they were built in is on them (1): stood
	// somewhere dimmer than the arena - see scene.ts Venue.tint.
	light?: number;
	// The rims' bar never thinner on the picture than this (px across - see
	// RIM_MIN_CSS): in sight from far away. None: as built, however far.
	rimPx?: number;
};

// The rims' bar, from far away, at least this thick on the screen (CSS px:
// about as much to the eye on a phone as on a desktop) - up close, as thick
// as props.py built it (RIM_T, its radius, feet).
export const RIM_MIN_CSS = 1.2;
const RIM_T = 0.028;
// (But never more than so many times as thick: far off, a thin ring still,
// not a ring buoy.)
const RIM_GROW = 3;

// Their own colors (sRGB).
const ALBEDO: Record<PropMaterial, string> = {
	pad: "#1d428a",
	print: "#1d428a",
	arm: "#8e9299",
	metal: "#2a2c33",
	steel: "#8a8d94",
	black: "#111216",
	frame: "#18191d",
	paint: "#f4f4f2",
	glass: "#ffffff",
	screen: "#000000",
	screenOff: "#0c0d10",
	bracket: "#e0521c",
	horn: "#2a1210",
	clock: "#26282e",
	curtain: "#0b0b0e",
	glow: "#000000",
	lid: "#9a9890",
	bottle: "#c9d6de",
	cap: "#2d5fa8",
	trim: "#333a44",
	towel: "#f2f2ef",
	cooler: "#f07c1c",
	tape: "#111216",
};
// The lit box's picture given off this bright (as the bowl's boards are -
// see bowlGl.ts BOARD_GLOW); the lights round the glass at the horn.
const SCREEN_GLOW = 2.2;
const HORN_RED = [1, 0.06, 0.03].map((c) => c * 7);
// The monitors' and laptops' screens, toward the people at them.
const GLOW = [0.42, 0.55, 0.75];
// The glass: a little of the light round it on it, the rest seen through.
const GLASS_A = 0.14;
const GLASS_COLOR = [0.6, 0.7, 0.75];
const GLASS_SHEEN = 0.5;
const EXPOSURE = 2 ** -0.3;
const TONE_LO = -12.47393;
const TONE_HI = 4.026069;

const N = PROP_MATERIALS.length;
const id = (m: PropMaterial) => PROP_MATERIALS.indexOf(m);

const VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
in vec2 aLm;
in vec4 aMat;
uniform mat4 uM;
uniform float uUnit;
// Each basket's ringing: up, across, its rim bent down (feet).
uniform vec3 uRing[2];
// The rims' bar at least this thick on the picture (px; 0: as built), the
// picture this big (px).
uniform float uRimPx;
uniform vec2 uView;
out vec2 vUv;
out vec2 vLm;
out float vDepth;
flat out int vMat;
flat out int vSide;
void main() {
	vec3 w = aPos * uUnit;
	int g = int(aMat.y + 0.5);
	vSide = g - 1;
	if (g > 0 && uRimPx > 0.0 && int(aMat.x + 0.5) == ${id("bracket")}) {
		// (Its rim's bar, seen from far away: fattened round its own middle
		// till it is uRimPx across on the picture - or RIM_GROW times as
		// thick.)
		vec2 rc = vec2(g == 1 ? ${RIM_INSET.toFixed(3)} : ${(COURT_W - RIM_INSET).toFixed(3)}, ${(COURT_H / 2).toFixed(3)});
		vec2 a = w.xy - rc;
		float la = length(a);
		vec3 q = vec3(rc + (la > 1e-4 ? a / la : vec2(1.0, 0.0)) * ${RIM_R.toFixed(3)}, ${RIM_Z.toFixed(3)});
		vec3 o = w - q;
		vec4 qc = uM * vec4(q, 1.0);
		if (length(o) < ${(RIM_T * 1.6).toFixed(4)} && qc.w > 0.0) {
			vec2 qs = qc.xy / qc.w;
			float px = 0.0;
			for (int k = 0; k < 3; k++) {
				vec3 e = vec3(0.0);
				e[k] = ${(RIM_T * 2).toFixed(4)};
				vec4 ec = uM * vec4(q + e, 1.0);
				px = max(px, length((ec.xy / ec.w - qs) * uView * 0.5));
			}
			w = q + o * clamp(uRimPx / max(px, 1e-4), 1.0, ${RIM_GROW.toFixed(1)});
		}
	}
	if (g > 0) {
		vec3 r = g == 1 ? uRing[0] : uRing[1];
		float s = aMat.z / 255.0;
		float b = aMat.w / 255.0;
		w.y += r.y * (b > 0.0 ? 1.0 : s);
		w.z += r.x * s - r.z * b;
	}
	gl_Position = uM * vec4(w, 1.0);
	vDepth = gl_Position.w;
	vUv = aUv;
	vLm = aLm;
	vMat = int(aMat.x + 0.5);
}`;
const FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vLm;
in float vDepth;
flat in int vMat;
flat in int vSide;
uniform sampler2D uLight;
uniform sampler2D uPrint;
uniform sampler2D uScreen;
uniform highp sampler3D uTone;
uniform vec3 uAlbedo[${N}];
uniform vec3 uTeam[2];
uniform float uBright;
uniform float uHalf;
uniform float uOut;
uniform float uNear;
uniform int uClear;
out vec4 o;
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}
void main() {
	if (vDepth < uNear) {
		discard;
	}
	vec3 b = texture(uLight, clamp(vLm, uHalf, 1.0 - uHalf)).rgb;
	vec3 light = b * b * uBright;
	if (uClear == 1) {
		// (Glass: a faint sheen of what is round it over whatever is behind
		// it, as seen - its own bake sees through it.)
		float a = ${GLASS_A.toFixed(3)};
		o = vec4(vec3(${GLASS_COLOR.join(", ")}) * ${GLASS_SHEEN.toFixed(2)} * a, a);
		return;
	}
	vec3 c;
	if (vMat == ${id("print")}) {
		c = texture(uPrint, vUv).rgb * light;
	} else if (vMat == ${id("screen")}) {
		c = texture(uScreen, vUv).rgb * ${SCREEN_GLOW.toFixed(2)};
	} else if (vMat == ${id("trim")}) {
		c = (vSide > 0 ? uTeam[1] : uTeam[0]) * light;
	} else if (vMat == ${id("glow")}) {
		c = vec3(${GLOW.join(", ")});
	} else if (vMat == ${id("horn")} && uOut > 0.5) {
		c = vec3(${HORN_RED.map((v) => v.toFixed(3)).join(", ")});
	} else {
		c = uAlbedo[vMat] * light;
	}
	o = vec4(tone(c), 1.0);
}`;

export type PropsGl = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	props: Props;
	light: WebGLTexture;
	tone: WebGLTexture | undefined;
	blank: WebGLTexture;
	lost: boolean;
};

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
		new Uint8Array([40, 40, 44, 255]),
	);
	return t;
};

const start = (
	gl: WebGL2RenderingContext,
	data: Loaded,
	prog: Prog,
): PropsGl => {
	const { props } = data;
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
	at("aPos", props.pos, 3, gl.SHORT, false, 8);
	at("aUv", props.uv, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aLm", props.lm, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aMat", props.mat, 4, gl.UNSIGNED_BYTE, false, 4);
	buffer(gl, props.index, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);

	// Its light: as it was baked, no color taken out of it - smooth, as
	// coarse as the step of detail has the pictures round the game (see
	// cardSize.ts).
	const light = tex2d(gl);
	gl.bindTexture(gl.TEXTURE_2D, light);
	sendPicture(
		gl,
		light,
		data.light,
		(pic) => {
			gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
			gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB, gl.RGB, gl.UNSIGNED_BYTE, pic);
			gl.pixelStorei(
				gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
				gl.BROWSER_DEFAULT_WEBGL,
			);
		},
		{ fetch: () => fetchedAgain(data.lightUrl, { raw: true }) },
	);
	const p: PropsGl = {
		prog,
		vao,
		props,
		light,
		tone: undefined,
		blank: tex2d(gl),
		lost: false,
	};
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		p.lost = true;
	});
	return p;
};

// What every set on a card shares: the program that draws them (made
// while the card goes on drawing - see gl.ts compileSoon), the table of
// colors, and when a set was last sent over (one a frame at most: each is
// a frame's work on a phone).
type Shared = {
	prog: () => Prog | null | undefined;
	tone?: WebGLTexture;
	sent: number;
	// Each picture laid on them, sent over once for them all.
	pics: WeakMap<PicCanvas, WebGLTexture>;
};
const shared = new WeakMap<WebGL2RenderingContext, Shared>();
const sharedOf = (gl: WebGL2RenderingContext): Shared => {
	let s = shared.get(gl);
	if (!s) {
		s = {
			prog: compileSoon(gl, VERT, FRAG),
			sent: -Infinity,
			pics: new WeakMap(),
		};
		shared.set(gl, s);
	}
	return s;
};
const ONE_A_FRAME_MS = 40;

// The table of colors (AgX, as the bowl's - see bowl.py export_tone), from
// its picture once it is in.
const toneOf = (gl: WebGL2RenderingContext, p: PropsGl) => {
	if (p.tone) {
		return p.tone;
	}
	const s = sharedOf(gl);
	s.tone ??= toneTexture(gl);
	p.tone = s.tone;
	return p.tone;
};

// A picture laid on them, sent over the first time it is (as the bowl's
// boards are: its colors read back as light - see bowlGl.ts - and
// mipmapped, the panels small far off).
const picOf = (
	gl: WebGL2RenderingContext,
	p: PropsGl,
	pic: PicCanvas | undefined,
): WebGLTexture => (pic ? picSent(gl, pic) : p.blank);
// What a set shows (its print, its screen), onto the card now if it is new
// to it - ahead of the picture, not in the middle of it (see bowlGl.ts
// paint).
export const propsSend = (
	gl: WebGL2RenderingContext,
	look: PropsLook | undefined,
) => {
	if (look?.print) {
		picSent(gl, look.print);
	}
	if (look?.screen) {
		picSent(gl, look.screen);
	}
};
const picSent = (gl: WebGL2RenderingContext, pic: PicCanvas): WebGLTexture => {
	const pics = sharedOf(gl).pics;
	let t = pics.get(pic);
	if (!t) {
		t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.SRGB8_ALPHA8,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			pic,
		);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		pics.set(pic, t);
	}
	return t;
};

const cards = new WeakMap<
	WebGL2RenderingContext,
	Partial<Record<PropSet, PropsGl | null>>
>();

// A set ready to be drawn on this card, or not yet (fetched the first time
// it is asked for; undefined meanwhile, or where it can't be).
export const propsReady = (
	gl: WebGL2RenderingContext,
	set: PropSet = "baskets",
): PropsGl | undefined => {
	let on = cards.get(gl);
	if (!on) {
		on = {};
		cards.set(gl, on);
	}
	let p = on[set];
	if (p === undefined) {
		const s = sharedOf(gl);
		const loaded = loads[set]?.loaded;
		if (!loaded) {
			void load(set);
			return undefined;
		}
		const prog = s.prog();
		const now = performance.now();
		if (prog === undefined || now - s.sent < ONE_A_FRAME_MS) {
			return undefined;
		}
		s.sent = now;
		try {
			p = prog ? start(gl, loaded, prog) : null;
		} catch {
			p = null;
		}
		// (On the card now - its light, the four of them 16 MB of a phone's
		// page through the game's start, kept a minute till 2026-12-11.)
		if (p) {
			letGoOfLoaded(set);
		} else {
			usedNow(set);
		}
		on[set] = p;
		// (Its table of colors made the next time round, not with it.)
		return undefined;
	}
	if (!p || p.lost || !toneOf(gl, p)) {
		return undefined;
	}
	return p;
};

const linear = (c: string): [number, number, number] => {
	const [r, g, b] = css(c).map((v) =>
		v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4,
	);
	return [r!, g!, b!];
};

// What each program was last told (see propsDrawn): a program keeps what
// it is told from one frame to the next, the same for every set it draws -
// so nothing is told it twice. (On a phone's card each thing told it costs
// more than most of what it draws.)
type Told = {
	m: Float32Array;
	rings: Float32Array;
	f: Map<string, number>;
	albedo?: string;
	teams?: string;
	units?: true;
	viewW?: number;
	viewH?: number;
};
const told = new WeakMap<Prog, Told>();
const toldOf = (prog: Prog): Told => {
	let t = told.get(prog);
	if (!t) {
		t = {
			m: new Float32Array(16).fill(Number.NaN),
			rings: new Float32Array(6).fill(Number.NaN),
			f: new Map(),
		};
		told.set(prog, t);
	}
	return t;
};
// (Each pad, cooler and tape color's: worked out once.)
const albedos = new Map<string, Float32Array>();
const albedoOf = (key: string, look: PropsLook): Float32Array => {
	let albedo = albedos.get(key);
	if (!albedo) {
		albedo = new Float32Array(N * 3);
		for (const [i, name] of PROP_MATERIALS.entries()) {
			albedo.set(
				linear(
					name === "pad" || name === "print"
						? look.pad
						: name === "cooler"
							? (look.cooler ?? ALBEDO.cooler)
							: name === "tape"
								? (look.tape ?? ALBEDO.tape)
								: ALBEDO[name],
				),
				i * 3,
			);
		}
		if (albedos.size > 64) {
			albedos.clear();
		}
		albedos.set(key, albedo);
	}
	return albedo;
};
const tell = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	t: Told,
	name: string,
	v: number,
	int = false,
) => {
	if (t.f.get(name) === v) {
		return;
	}
	t.f.set(name, v);
	if (int) {
		gl.uniform1i(prog.u(name), v);
	} else {
		gl.uniform1f(prog.u(name), v);
	}
};
// (False: it was told them already.)
const changed = (was: Float32Array, now: ArrayLike<number>) => {
	let any = false;
	for (let i = 0; i < was.length; i++) {
		if (was[i] !== now[i]) {
			was[i] = now[i]!;
			any = true;
		}
	}
	return any;
};
const ringsNow = new Float32Array(6);

// WHICH OF ITS PIECES ARE IN THE CAMERA'S SIGHT, AND HOW FINE EACH IS DRAWN:
// the coarsest level that is still less than OFF_PX of the picture off the
// finest where the piece is nearest. (Every set drawn whole and at its
// finest, wherever the camera looked, was 88,000 faces of every frame - a
// phone's card gives a bottle's cap a few px. What is seen the same.) What
// is next to each other in the indices, drawn at once: `runs`, each its
// first index and how many. How many runs; nothing made for it.
const OFF_PX = 0.75;
const runs: number[] = [];
export const piecesInSight = (
	{ n, off, boxes, at }: Pieces,
	m: Float32Array,
	viewH: number,
	out: number[] = runs,
): number => {
	// (A foot across, this many px of the picture where it is a foot away.)
	const px = (Math.hypot(m[1]!, m[5]!, m[9]!) * viewH) / 2;
	let k = 0;
	for (let i = 0; i < n; i++) {
		const box = boxes[i]!;
		if (!boxInSight(m, box)) {
			continue;
		}
		const w =
			m[3]! * (m[3]! > 0 ? box[0]! : box[3]!) +
			m[7]! * (m[7]! > 0 ? box[1]! : box[4]!) +
			m[11]! * (m[11]! > 0 ? box[2]! : box[5]!) +
			m[15]!;
		let l = off.length - 1;
		while (l > 0 && off[l]! * px >= OFF_PX * w) {
			l -= 1;
		}
		const first = at[l * n + i]!;
		const many = at[l * n + i + 1]! - first;
		if (many === 0) {
			continue;
		}
		if (k > 0 && out[k * 2 - 2]! + out[k * 2 - 1]! === first) {
			out[k * 2 - 1]! += many;
		} else {
			out[k * 2] = first;
			out[k * 2 + 1] = many;
			k += 1;
		}
	}
	return k;
};

// DRAWN: what is solid of them (each point as near as it is, written so the
// men drawn after go behind what is in front of them), or the glass (seen
// through, over what is behind it) - of each set in turn, one after the
// other: the card set for them once, and each picture on them handed it
// only when it is another.
export const propsDrawn = (
	gl: WebGL2RenderingContext,
	sets: readonly (readonly [PropsGl, PropsLook])[],
	m: Float32Array,
	glass: boolean,
) => {
	const count = (p: PropsGl) => (glass ? p.props.clear : p.props.solid);
	if (!sets.some(([p]) => count(p) > 0)) {
		return;
	}
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.CULL_FACE);
	if (glass) {
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		gl.depthMask(false);
	} else {
		gl.disable(gl.BLEND);
		gl.depthMask(true);
	}
	let prog: Prog | undefined;
	// (What is on each texture unit, as far as is known in here.)
	const bound: (WebGLTexture | undefined)[] = [];
	let active = -1;
	const bind = (unit: number, target: number, tex: WebGLTexture) => {
		if (bound[unit] === tex) {
			return;
		}
		if (active !== unit) {
			gl.activeTexture(gl.TEXTURE0 + unit);
			active = unit;
		}
		gl.bindTexture(target, tex);
		bound[unit] = tex;
	};
	const { pics } = sharedOf(gl);
	for (const [p, look] of sets) {
		const n = count(p);
		if (n === 0) {
			continue;
		}
		const { props } = p;
		if (p.prog !== prog) {
			prog = p.prog;
			gl.useProgram(prog.p);
		}
		const t = toldOf(prog);
		if (changed(t.m, m)) {
			gl.uniformMatrix4fv(prog.u("uM"), false, m);
		}
		tell(gl, prog, t, "uUnit", props.unit);
		tell(gl, prog, t, "uBright", props.brightest * (look.light ?? 1));
		tell(gl, prog, t, "uHalf", 0.5 / props.lmSize);
		tell(gl, prog, t, "uOut", look.out ? 1 : 0);
		tell(gl, prog, t, "uNear", look.near ?? 0);
		tell(gl, prog, t, "uClear", glass ? 1 : 0, true);
		tell(gl, prog, t, "uRimPx", look.rimPx ?? 0);
		if (
			t.viewW !== gl.drawingBufferWidth ||
			t.viewH !== gl.drawingBufferHeight
		) {
			t.viewW = gl.drawingBufferWidth;
			t.viewH = gl.drawingBufferHeight;
			gl.uniform2f(prog.u("uView"), t.viewW, t.viewH);
		}
		for (const [i, r] of look.rings.entries()) {
			ringsNow[i * 3] = r.shake;
			ringsNow[i * 3 + 1] = r.rock;
			ringsNow[i * 3 + 2] = r.bend;
		}
		if (changed(t.rings, ringsNow)) {
			gl.uniform3fv(prog.u("uRing"), t.rings);
		}
		const albedo = `${look.pad}|${look.cooler ?? ""}|${look.tape ?? ""}`;
		if (t.albedo !== albedo) {
			gl.uniform3fv(prog.u("uAlbedo"), albedoOf(albedo, look));
			t.albedo = albedo;
		}
		const teams = look.teams?.join("|") ?? "";
		if (t.teams !== teams) {
			gl.uniform3fv(
				prog.u("uTeam"),
				(look.teams ?? [ALBEDO.trim, ALBEDO.trim]).flatMap(linear),
			);
			t.teams = teams;
		}
		if (!t.units) {
			gl.uniform1i(prog.u("uTone"), 0);
			gl.uniform1i(prog.u("uLight"), 1);
			gl.uniform1i(prog.u("uPrint"), 2);
			gl.uniform1i(prog.u("uScreen"), 3);
			t.units = true;
		}
		// (A picture sent over the first time it is, on the unit active
		// then: that unit's no longer known.)
		if (
			(look.print && !pics.has(look.print)) ||
			(look.screen && !pics.has(look.screen))
		) {
			bound[active] = undefined;
		}
		const print = picOf(gl, p, look.print);
		const screen = picOf(gl, p, look.screen);
		bind(0, gl.TEXTURE_3D, p.tone!);
		bind(1, gl.TEXTURE_2D, p.light);
		bind(2, gl.TEXTURE_2D, print);
		bind(3, gl.TEXTURE_2D, screen);
		gl.bindVertexArray(p.vao);
		const wide = props.index instanceof Uint32Array;
		const type = wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT;
		const bytes = wide ? 4 : 2;
		if (glass || !props.pieces) {
			gl.drawElements(gl.TRIANGLES, n, type, glass ? props.solid * bytes : 0);
			continue;
		}
		const many = piecesInSight(props.pieces, m, gl.drawingBufferHeight);
		for (let k = 0; k < many; k++) {
			gl.drawElements(
				gl.TRIANGLES,
				runs[k * 2 + 1]!,
				type,
				runs[k * 2]! * bytes,
			);
		}
	}
	gl.bindVertexArray(null);
	if (active !== 0) {
		gl.activeTexture(gl.TEXTURE0);
	}
	gl.disable(gl.BLEND);
	gl.depthMask(true);
};
// (One set.)
export const propsDraw = (
	gl: WebGL2RenderingContext,
	p: PropsGl,
	m: Float32Array,
	look: PropsLook,
	glass: boolean,
) => propsDrawn(gl, [[p, look]], m, glass);
