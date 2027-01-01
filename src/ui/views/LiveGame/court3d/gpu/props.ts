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
import { DRAW_ID_GLSL, drawIds, ManyDraws } from "./manyDraws.ts";
import { fetchedAgain, sendPicture } from "./cardSize.ts";
import { eyeOf, SHINE_GLSL, shineCopy, shineReady } from "./shine.ts";
import { leanNow } from "../detail.ts";
import { coarseHere } from "../here.ts";
import { seenPx } from "../resolution.ts";
import { SCREEN_GLSL } from "../screenLight.ts";
import { ByMaker, PerGame, putOn } from "./turns.ts";
import {
	drawableNow,
	KEEP_MS,
	letGoOf,
	onCard,
	sentToCard,
	unusedFor,
} from "../letGo.ts";

// THE THINGS STANDING ON THE ARENA'S FLOOR, BUILT IN BLENDER (see
// tools/court3d-arena/props.py) - the baskets (the stanchion, its steel arm
// and boom, the backboard and the shot clock's housing), the scorer's table
// (its LED face, its rail, the counter and the step behind it)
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
// The file: see tools/court3d-arena/propfile.py, and propsPieces.mjs, which
// cuts it into pieces: each drawn only where the camera sees it, and only as
// fine as it shows (see piecesInSight). (The baskets' has one of
// the two in it, the left: the right one is its mirror, the same points
// drawn again turned round. And the things there are many of - a chair, a
// bottle, a laptop - are each in it once, and where they all are: the same
// points drawn everywhere one stands - see Props.things.)
//
// HOW EACH TAKES THE LIGHT: what it is baked in, in its own color, and over
// that what it gives back of the building round it, as rough as it is (see
// shine.ts): steel, vinyl, plastic, the glass. That from the first step
// above the lean one up (see detail.ts) - a phone short of room draws the
// light alone.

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
	// What a thing there are many of is made of where each has its own (see
	// Props.copies); the home team's logo on the backs of the chairs.
	"any",
	"crest",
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
	// One of a pair: the other its mirror across the middle of the court.
	pair: boolean;
	// Its opaque faces, a piece at a time.
	pieces: Pieces;
	// The things there are many of: each kept once, about its own middle.
	things: Thing[];
	// Where each of them is (COPY_BYTES each): x, y, z (i16s), the way it
	// faces (two i8s), whose it is, its own material, its light (u8s).
	copies: Uint8Array;
	clear: number;
	brightest: number;
	lmSize: number;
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
// A THING THERE ARE MANY OF: where its indices start at each level and how
// many (as fine as Pieces.off has them), and the lots of it - near each
// other, one after another in Props.copies from `from` on, so many, the box
// round them all.
type Thing = {
	levels: { first: number; n: number }[];
	lots: { from: number; many: number; box: Float32Array }[];
};
const PIECE_ROOM = 1;
const PIECES = 0x53454350;

const COPY_BYTES = 12;
export const parseProps = (buf: ArrayBuffer): Props => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "PROP" || dv.getUint32(4, true) !== 2) {
		throw new Error("not the arena's props");
	}
	const points = dv.getUint32(8, true);
	const solid = dv.getUint32(12, true);
	const clear = dv.getUint32(16, true);
	const unit = dv.getFloat32(20, true);
	const brightest = dv.getFloat32(24, true);
	const indexBytes = dv.getUint32(28, true);
	const lmSize = dv.getUint32(32, true);
	const pair = (dv.getUint32(36, true) & 1) === 1;
	const kinds = dv.getUint32(40, true);
	const n = dv.getUint32(44, true);
	let at = 48;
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
			? new Uint32Array(buf.slice(at, at + n * 4))
			: new Uint16Array(buf.slice(at, at + n * 2));
	at += Math.ceil((n * indexBytes) / 4) * 4;
	const next = () => {
		at += 4;
		return dv.getUint32(at - 4, true);
	};
	const nextBox = (room: number) =>
		Float32Array.from({ length: 6 }, (_, c) => {
			at += 4;
			return dv.getFloat32(at - 4, true) + (c < 3 ? -room : room);
		});
	const starts: number[] = [];
	let standing = 0;
	for (let k = 0; k < kinds; k++) {
		starts.push(next());
		next();
		standing += next();
	}
	const copies = new Uint8Array(buf.slice(at, at + standing * COPY_BYTES));
	at += standing * COPY_BYTES;
	if (next() !== PIECES) {
		throw new Error("not cut into pieces: see propsPieces.mjs");
	}
	const count = next();
	const levels = next();
	next();
	const off = Array.from({ length: levels }, (_, l) =>
		dv.getFloat32(at + l * 4, true),
	);
	at += levels * 4;
	const boxes = Array.from({ length: count }, () => nextBox(PIECE_ROOM));
	const pieceAt = new Uint32Array(count * levels + 1);
	for (let i = 0; i < count * levels; i++) {
		pieceAt[i + 1] = pieceAt[i]! + next();
	}
	let from = 0;
	// (One that stands nowhere is the one before it made again for farther
	// off: among that one's levels already - see propsPieces.mjs.)
	const things = starts
		.map((start): Thing => {
			let first = start;
			return {
				levels: off.map(() => {
					const n = next();
					first += n;
					return { first: first - n, n };
				}),
				lots: Array.from({ length: next() }, () => {
					const many = next();
					from += many;
					return { from: from - many, many, box: nextBox(0) };
				}),
			};
		})
		.filter(({ lots }) => lots.length > 0);
	return {
		points,
		unit,
		pos,
		uv,
		lm,
		mat,
		index,
		solid,
		pair,
		pieces: { n: count, off, boxes, at: pieceAt },
		things,
		copies,
		clear,
		brightest,
		lmSize,
	};
};

// Each set's file (and its light beside it), fetched once a visit (bump
// its v when props.py's export is run again: the browser keeps the old one
// otherwise).
const FILES = {
	baskets: { name: "props", v: 8 },
	sideline: { name: "sideline", v: 9 },
	courtside: { name: "courtside", v: 9 },
	// What is on the table and round the benches (see extras.py).
	extras: { name: "extras", v: 7 },
	// Separate file and card caches. A shared set has its floor at zero.
	"barn-sideline": { name: "barn-sideline", v: 1 },
	"barn-courtside": { name: "barn-courtside", v: 1 },
	"barn-extras": { name: "barn-extras", v: 1 },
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

// (Its file asked for, before there is anything to draw it on.)
export const propsFetch = (set: PropSet) => {
	void load(set);
};

// HOW THEY LOOK TONIGHT: the home team's pad color, the picture printed on
// the pads and the one the lit boxes show, how each basket is ringing (the
// left's, the right's - see arena.ts hoopRing), and whether the lights
// round the glass are on (the period's clock run out). (The table's: its
// counter's top, its own top's picture, its face's.)
export type PropsLook = {
	pad: string;
	// The right basket's, where it isn't the left one's: its picture then two
	// side by side, one for each.
	padRight?: string;
	// How much of the light on it the pads' color gives back at the least (0:
	// as it is told).
	padLeast?: number;
	print: PicCanvas | undefined;
	screen: PicCanvas | undefined;
	// The logo on the backs of the chairs, alone (see arena.ts
	// paintChairCrest).
	crest?: PicCanvas;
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
	// More of the first thing there are many of (the sideline's: a bench's
	// chair), carried out onto the floor for now (see geometry.ts
	// huddleChairs).
	carried?: readonly StoodOut[];
	// What of the set stands in this box (x0, y0, z0, x1, y1, z1 - feet) isn't
	// there in this building (see farFloor.ts SECOND_ROW_BOX).
	without?: readonly Box[];
};
// One of them carried out: where its middle is, how high off the floor, the
// way it faces, which bench's it is (its number in PropsLook.teams: the end
// that bench is at) - and which of
// those that stand there it is, by where that stands: gone from there for as
// long as it is out.
export type StoodOut = {
	x: number;
	y: number;
	z: number;
	yaw: number;
	team: 0 | 1;
	from?: { x: number; y: number };
};
// The picture they are drawn into (px; none: the whole canvas's), and
// whether all of it is to be made soft after (see focus.ts): no finer than
// shows then.
type PropsView = { w: number; h: number; blurred?: boolean };

// The rims' bar, from far away, at least this thick on the screen (CSS px:
// about as much to the eye on a phone as on a desktop) - up close, as thick
// as props.py built it (RIM_T, its radius, feet).
export const RIM_MIN_CSS = 1.2;
const RIM_T = 0.028;
// (But never more than so many times as thick: far off, a thin ring still,
// not a ring buoy.)
const RIM_GROW = 3;

// Their own colors (sRGB).
export const ALBEDO: Record<PropMaterial, string> = {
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
	any: "#1d2a44",
	crest: "#111216",
};
// How rough each is, how much of a metal (what a metal gives back has its
// own color in it), and how much of its shine is left by its grain (1: as
// smooth as it is rough all over; cloth: none).
const SURFACE: Record<
	PropMaterial,
	[rough: number, metal: number, sheen?: number]
> = {
	pad: [0.42, 0],
	print: [0.42, 0],
	arm: [0.32, 0],
	metal: [0.38, 0.5],
	steel: [0.26, 0.8],
	black: [0.5, 0, 0.45],
	frame: [0.3, 0.3],
	paint: [0.4, 0],
	glass: [0.08, 0],
	screen: [0.3, 0, 0.4],
	screenOff: [0.14, 0],
	bracket: [0.34, 0],
	horn: [0.3, 0],
	clock: [0.42, 0],
	curtain: [1, 0, 0],
	glow: [0.3, 0],
	lid: [0.3, 0.5],
	bottle: [0.16, 0],
	cap: [0.3, 0],
	trim: [0.42, 0, 0.7],
	towel: [1, 0, 0],
	cooler: [0.24, 0],
	tape: [0.5, 0, 0.4],
	any: [0.42, 0, 0.7],
	crest: [0.5, 0, 0.45],
};
// The lights round the glass at the horn.
const HORN_RED = [1, 0.06, 0.03].map((c) => c * 7);
// The monitors' and laptops' screens, toward the people at them.
const GLOW = [0.42, 0.55, 0.75];
// The glass: a little of the light round it on it, the rest seen through.
const GLASS_A = 0.14;
const GLASS_COLOR = [0.6, 0.7, 0.75];
const GLASS_SHEEN = 0.5;
export const EXPOSURE = 2 ** -0.3;
export const TONE_LO = -12.47393;
export const TONE_HI = 4.026069;

const N = PROP_MATERIALS.length;
const id = (m: PropMaterial) => PROP_MATERIALS.indexOf(m);

// (Light on it from here up: nothing much over it.)
const OPEN_AT = 1 / 1.6;

// EACH SET IN ONE GO: what of it is in sight - its pieces, those of the other
// of a pair, each lot of a thing there are many of - asked of the card at once
// (see manyDraws.ts), each with where what it draws stands: uFrom, the first of
// so many of Props.copies; or AS_BUILT, where it was built (or its mirror).
const AS_BUILT = -1;
const MIRRORED = -2;
// (So many draws at once, and so many copies in a set, at the most.)
const DRAWS = 96;
const COPIES = 256;
const vertOf = (ids: boolean) => `#version 300 es
${DRAW_ID_GLSL(ids)}
in vec4 aPos;
in vec2 aUv;
in vec2 aLm;
in vec4 aMat;
// Each of what there are many of: where it is, the way it faces, whose it is,
// what it is made of, how much light is on it (as Props.copies has them).
layout(std140) uniform Copies { highp uvec4 uCopy[${COPIES}]; };
uniform highp int uFrom[${DRAWS}];
uniform mat4 uM;
// Each set's own: how much of a foot one of its places is, how bright its
// light is and half a pixel of it, and none of it nearer than this.
uniform vec4 uSet;
// Each basket's ringing: up, across, its rim bent down (feet).
uniform vec3 uRing[2];
// The rims' bar at least this thick on the picture (px; 0: as built), the
// picture this big (px).
uniform float uRimPx;
uniform float uTwo;
uniform vec2 uView;
uniform vec3 uEye;
out vec2 vUv;
out vec2 vLm;
out vec3 vN;
out vec3 vV;
flat out float vLit;
flat out int vMat;
// (What is under the logo on it: its chair's own.)
flat out int vOwn;
flat out int vSide;
void main() {
	vec3 w = aPos.xyz * uSet.x;
	int g = int(aMat.y + 0.5);
	int way = int(aPos.w);
	vec2 fold = vec2(float((way << 24) >> 24), float(way >> 8)) / 127.0;
	vec3 n = vec3(fold, 1.0 - abs(fold.x) - abs(fold.y));
	if (n.z < 0.0) {
		n.xy = (1.0 - abs(fold.yx)) * vec2(fold.x < 0.0 ? -1.0 : 1.0, fold.y < 0.0 ? -1.0 : 1.0);
	}
	vMat = int(aMat.x + 0.5);
	vOwn = vMat;
	vUv = aUv;
	vLit = 1.0;
	int from = uFrom[drawId];
	if (from >= 0) {
		uvec4 c = uCopy[from + gl_InstanceID];
		vec2 f = vec2(ivec2(int(c.y) << 8, int(c.y)) >> 24) / 127.0;
		vec3 at = vec3(ivec3(int(c.x) << 16, int(c.x), int(c.y) << 16) >> 16);
		uvec3 own = uvec3(c.z, c.z >> 8, c.z >> 16) & 255u;
		w = vec3(w.x * f.y + w.y * f.x, w.y * f.y - w.x * f.x, w.z) + at * uSet.x;
		n.xy = vec2(n.x * f.y + n.y * f.x, n.y * f.y - n.x * f.x);
		g = int(own.x);
		vOwn = int(own.y);
		vMat = vMat == ${id("any")} ? vOwn : vMat;
		vLit = float(own.z * own.z) / ${(96 * 96).toFixed(1)};
	} else if (from == ${MIRRORED}) {
		w.x = ${COURT_W.toFixed(1)} - w.x;
		n.x = -n.x;
		g = 2;
		// (What is on its panels read the right way round.)
		if (vMat == ${id("print")} || vMat == ${id("screen")}) {
			vUv.x = 1.0 - vUv.x;
		}
	}
	// (A basket's picture is two, one over the other: what is printed on
	// its pads, and what is on its arm by the glass - see arena.ts
	// paintBasketPrint.)
	if (g > 0 && vMat == ${id("print")}) {
		vUv.y = vUv.y * 0.5 + (aMat.z > 0.5 ? 0.5 : 0.0);
		vUv.x = uTwo > 0.5 ? (vUv.x + (g == 2 ? 1.0 : 0.0)) * 0.5 : vUv.x;
	}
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
	// (None of it at the camera: a corner nearer than that put behind the
	// front of what the card draws, which cuts it off there. Not pixel by
	// pixel in the paint below: a program that may leave a pixel out has a
	// phone's card paint every one of them, those hidden behind others too -
	// see men.ts menFrag.)
	if (gl_Position.w < uSet.w) {
		gl_Position.z = -2.0 * max(gl_Position.w, 1e-3);
	}
	vLm = aLm;
	vN = n;
	vV = uEye - w;
}`;
const FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vLm;
in vec3 vN;
in vec3 vV;
flat in float vLit;
flat in int vMat;
flat in int vOwn;
flat in int vSide;
uniform sampler2D uLight;
uniform sampler2D uPrint;
uniform sampler2D uScreen;
uniform sampler2D uCrest;
uniform highp sampler3D uTone;
// (The two teams' colors after what they are made of, then the right basket's
// pads.)
uniform vec3 uAlbedo[${N + 3}];
// How rough each is, how much of a metal, the copy of what is round it that
// is as rough (see shine.ts), and how much of its shine is left.
uniform vec4 uSurface[${N}];
// How much of what is round them they give back (0: none of it worked out).
uniform float uShown;
uniform vec4 uSet;
uniform float uOut;
uniform int uClear;
out vec4 o;
${SHINE_GLSL}
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}
${SCREEN_GLSL}
void main() {
	vec3 b = texture(uLight, clamp(vLm, uSet.z, 1.0 - uSet.z)).rgb;
	vec3 light = b * b * uSet.y * vLit;
	if (uClear == 1) {
		// (Glass: a faint sheen of what is round it over whatever is behind
		// it, as seen - its own bake sees through it.)
		float a = ${GLASS_A.toFixed(3)};
		o = vec4(vec3(${GLASS_COLOR.join(", ")}) * ${GLASS_SHEEN.toFixed(2)} * a, a);
		if (uShown > 0.0) {
			// (And what it gives back of the building, the more the more it is
			// seen along - over what is behind it.)
			vec3 v = normalize(vV);
			vec3 n = normalize(vN);
			float nv = abs(dot(n, v));
			float f = 0.04 + 0.6 * pow(1.0 - nv, 5.0);
			o += vec4(tone(shineFrom(n * sign(dot(n, v)), v, 0.0) * f * uShown), f);
		}
		return;
	}
	vec3 c;
	// (A logo: over the vinyl it is printed on.)
	vec4 logo = vMat == ${id("crest")} ? texture(uCrest, vUv) : vec4(0.0);
	int of = vMat == ${id("crest")} ? vOwn : vMat;
	of = of == ${id("pad")} && vSide > 0 ? ${N + 2} : of;
	if (vMat == ${id("print")}) {
		c = texture(uPrint, vUv).rgb * light;
	} else if (vMat == ${id("screen")}) {
		// (A board's: its own light - see screenLight.ts.)
		o = vec4(screenLit(texture(uScreen, vUv).rgb), 1.0);
		return;
	} else if (of == ${id("trim")}) {
		c = uAlbedo[vSide > 0 ? ${N + 1} : ${N}] * light;
	} else if (vMat == ${id("glow")}) {
		c = vec3(${GLOW.join(", ")});
	} else if (vMat == ${id("horn")} && uOut > 0.5) {
		c = vec3(${HORN_RED.map((v) => v.toFixed(3)).join(", ")});
	} else {
		c = uAlbedo[of] * light;
	}
	c = mix(c, logo.rgb * light, logo.a);
	if (uShown > 0.0) {
		vec4 s = uSurface[vMat];
		vec3 v = normalize(vV);
		vec3 n = normalize(vN);
		float nv = dot(n, v);
		n = nv < 0.0 ? -n : n;
		nv = abs(nv);
		vec3 own = uAlbedo[vMat];
		vec3 f = shineBack(mix(vec3(0.04), own, s.y), s.x, nv);
		// (Where little light reaches it - in under things -, little of the
		// building does to come back off it.)
		float open = clamp(dot(light, vec3(0.3333)) * ${OPEN_AT.toFixed(3)}, 0.0, 1.0);
		c = c * (1.0 - 0.7 * s.y) + shineFrom(n, v, s.z) * f * (open * s.w * uShown);
	}
	o = vec4(tone(c), 1.0);
}`;

type Carried = {
	copies: WebGLBuffer;
	of: readonly StoodOut[] | undefined;
	thing: Thing;
};
export type PropsGl = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	// (Where each of what there are many of stands, on the card - and those of
	// them carried off from there for now, by number: see goneFrom.)
	stood: WebGLBuffer;
	gone: number[];
	// Those of them carried out onto the floor (see PropsLook.carried): as
	// they were last written for the card, so many, the box round them.
	carried: PerGame<Carried>;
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
		// (Nothing of it: no logo, where there is none.)
		new Uint8Array([40, 40, 44, 0]),
	);
	return t;
};

// Where they stand as the block in the shader has them: four numbers each, as
// many as there is room for.
const copiesFor = (copies: Uint8Array): Uint8Array => {
	const n = copies.length / COPY_BYTES;
	if (n > COPIES) {
		throw new Error("more of them than there is room for: see COPIES");
	}
	const out = new Uint8Array(COPIES * 16);
	for (let i = 0; i < n; i++) {
		out.set(copies.subarray(i * COPY_BYTES, (i + 1) * COPY_BYTES), i * 16);
	}
	return out;
};
// (Which of the card's blocks of numbers theirs is: the men have 0.)
const COPIES_AT = 7;

const start = (
	gl: WebGL2RenderingContext,
	data: Loaded,
	prog: Prog,
): PropsGl => {
	const { props } = data;
	gl.uniformBlockBinding(
		prog.p,
		gl.getUniformBlockIndex(prog.p, "Copies"),
		COPIES_AT,
	);
	const pos = buffer(gl, props.pos);
	const uv = buffer(gl, props.uv);
	const lm = buffer(gl, props.lm);
	const mat = buffer(gl, props.mat);
	const index = gl.createBuffer();
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const at = (
		name: string,
		b: WebGLBuffer | null,
		size: number,
		type: number,
		normalized: boolean,
		stride: number,
	) => {
		const loc = gl.getAttribLocation(prog.p, name);
		if (loc >= 0) {
			gl.bindBuffer(gl.ARRAY_BUFFER, b);
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, normalized, stride, 0);
		}
	};
	at("aPos", pos, 4, gl.SHORT, false, 8);
	at("aUv", uv, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aLm", lm, 2, gl.UNSIGNED_SHORT, true, 4);
	at("aMat", mat, 4, gl.UNSIGNED_BYTE, false, 4);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, index);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, props.index, gl.STATIC_DRAW);
	gl.bindVertexArray(null);
	const stood = gl.createBuffer();
	gl.bindBuffer(gl.UNIFORM_BUFFER, stood);
	gl.bufferData(gl.UNIFORM_BUFFER, copiesFor(props.copies), gl.DYNAMIC_DRAW);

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
		{
			light: true,
			fetch: () => fetchedAgain(data.lightUrl, { raw: true }),
		},
	);
	const p: PropsGl = {
		prog,
		vao,
		stood,
		gone: [],
		carried: new PerGame(),
		props,
		light,
		tone: undefined,
		blank: (sharedOf(gl).blank ??= tex2d(gl)),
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
	// (What is laid on them where nothing is.)
	blank?: WebGLTexture;
	sent: number;
	// Each picture laid on them, sent over once for them all.
	pics: ByMaker<PicCanvas, WebGLTexture>;
};
const shared = new WeakMap<WebGL2RenderingContext, Shared>();
const sharedOf = (gl: WebGL2RenderingContext): Shared => {
	let s = shared.get(gl);
	if (!s) {
		s = {
			prog: compileSoon(gl, vertOf(drawIds(gl)), FRAG),
			sent: -Infinity,
			pics: new ByMaker(),
		};
		shared.set(gl, s);
	}
	return s;
};
const ONE_A_FRAME_MS = 40;

// The table of colors (AgX, as the bowl's - see bowl.py export_tone), from
// its picture once it is in.
const toneOf = (gl: WebGL2RenderingContext, p: PropsGl) =>
	(p.tone ??= toneOn(gl));
export const toneOn = (gl: WebGL2RenderingContext) =>
	(sharedOf(gl).tone ??= toneTexture(gl));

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
	if (look?.crest) {
		picSent(gl, look.crest);
	}
};
const picSent = (gl: WebGL2RenderingContext, pic: PicCanvas): WebGLTexture => {
	const pics = sharedOf(gl).pics;
	let t = pics.get(gl, pic);
	if (!t) {
		drawableNow(pic);
		const made = gl.createTexture();
		t = pics.put(gl, pic, made, () => gl.deleteTexture(made));
		onCard(gl, pic, () => pics.drop(pic), pics);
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
		sentToCard(pic);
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
	set: Float32Array;
	from: Int32Array;
	albedo?: string;
	units?: true;
	eye: Float32Array;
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
			set: new Float32Array(4).fill(Number.NaN),
			// (Nowhere any of them is.)
			from: new Int32Array(DRAWS).fill(-3),
			eye: new Float32Array(3).fill(Number.NaN),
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
		albedo = new Float32Array((N + 3) * 3);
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
		albedo.set(
			(look.teams ?? [ALBEDO.trim, ALBEDO.trim]).flatMap(linear),
			N * 3,
		);
		const least = look.padLeast ?? 0;
		albedo.set(linear(look.padRight ?? look.pad), (N + 2) * 3);
		for (const pad of [id("pad"), N + 2]) {
			for (let c = pad * 3; c < pad * 3 + 3; c++) {
				albedo[c] = least + (1 - least) * albedo[c]!;
			}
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
const setNow = new Float32Array(4);
const ringsNow = new Float32Array(6);
const eyeNow = new Float32Array(3);
const surfaces = new Float32Array(
	PROP_MATERIALS.flatMap((name) => {
		const [rough, metal, sheen = 1] = SURFACE[name];
		return [rough, metal, shineCopy(rough), sheen];
	}),
);

// WHICH OF ITS PIECES ARE IN THE CAMERA'S SIGHT, AND HOW FINE EACH IS DRAWN:
// the coarsest level that is still less than OFF_PX of the picture off the
// finest where the piece is nearest. (Every set drawn whole and at its
// finest, wherever the camera looked, was 88,000 faces of every frame - a
// phone's card gives a bottle's cap a few px. What is seen the same.) What
// is next to each other in the indices, drawn at once: `runs`, each its
// first index and how many. How many runs; nothing made for it.
// (A phone's, looked at from no nearer, three to four of its screen's to each
// of these: one of them.)
const OFF_PX = coarseHere() ? 1 : 0.75;
// (And in a picture made soft once it is drawn, this much.)
const OFF_PX_BLURRED = 3;
const levelOf = (
	off: readonly number[],
	m: Float32Array,
	box: Float32Array,
	px: number,
) => {
	const w =
		m[3]! * (m[3]! > 0 ? box[0]! : box[3]!) +
		m[7]! * (m[7]! > 0 ? box[1]! : box[4]!) +
		m[11]! * (m[11]! > 0 ? box[2]! : box[5]!) +
		m[15]!;
	let l = off.length - 1;
	while (l > 0 && off[l]! * px >= OFF_PX * w) {
		l -= 1;
	}
	return l;
};
// (Whether what is in this box stands in that one: the middle of it does, no
// piece and no lot part in and part out - see propsPieces.mjs.)
type Box = ArrayLike<number>;
const middleIn = (box: Box, of: Box): boolean => {
	for (let k = 0; k < 3; k++) {
		const mid = (of[k]! + of[k + 3]!) / 2;
		if (!(mid > box[k]! && mid < box[k + 3]!)) {
			return false;
		}
	}
	return true;
};
const standsIn = (boxes: readonly Box[] | undefined, of: Box) =>
	boxes !== undefined && boxes.some((box) => middleIn(box, of));

// (A foot across, this many px of the picture where it is a foot away.)
export const pxOf = (m: Float32Array, viewH: number) =>
	(Math.hypot(m[1]!, m[5]!, m[9]!) * viewH) / 2;
const runs: number[] = [];
export const piecesInSight = (
	{ n, off, boxes, at }: Pieces,
	m: Float32Array,
	viewH: number,
	out: number[] = runs,
	without?: readonly Box[],
): number => {
	const px = pxOf(m, viewH);
	let k = 0;
	for (let i = 0; i < n; i++) {
		const box = boxes[i]!;
		if (!boxInSight(m, box) || standsIn(without, box)) {
			continue;
		}
		const l = levelOf(off, m, box, px);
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

// The first thing there are many of, as so many more of them carried out
// onto the floor (see PropsLook.carried) - their places as Props.copies has
// them, made of what the first one stood where it belongs is, in as much
// light - and the box round them all.
export const carriedOut = (
	props: Pick<Props, "things" | "copies" | "unit">,
	at: readonly StoodOut[],
): { copies: Uint8Array; thing: Thing } | undefined => {
	const thing = props.things[0];
	const like = thing?.lots[0];
	if (!thing || !like || at.length === 0) {
		return undefined;
	}
	const copies = new Uint8Array(at.length * COPY_BYTES);
	const dv = new DataView(copies.buffer);
	const { box: b, from } = like;
	// (As far round its middle, and as high, as the ones that stand there
	// are: no further than the whole of their box is deep.)
	const deep = Math.min(b[3]! - b[0]!, b[4]! - b[1]!);
	// (Each team's a lot of its own: one huddle in sight, the other not.)
	const lots: Thing["lots"] = [];
	for (const [i, c] of at.entries()) {
		const o = i * COPY_BYTES;
		copies.set(
			props.copies.subarray(from * COPY_BYTES, (from + 1) * COPY_BYTES),
			o,
		);
		dv.setInt16(o, Math.round(c.x / props.unit), true);
		dv.setInt16(o + 2, Math.round(c.y / props.unit), true);
		dv.setInt16(
			o + 4,
			dv.getInt16(o + 4, true) + Math.round(c.z / props.unit),
			true,
		);
		dv.setInt8(o + 6, Math.round(Math.cos(c.yaw) * 127));
		dv.setInt8(o + 7, Math.round(Math.sin(c.yaw) * 127));
		copies[o + 8] = c.team + 1;
		if (i === 0 || at[i - 1]!.team !== c.team) {
			const box = [Infinity, Infinity, b[2]!, -Infinity, -Infinity, b[5]!];
			lots.push({ from: i, many: 0, box: new Float32Array(box) });
		}
		const lot = lots.at(-1)!;
		const { box } = lot;
		lot.many += 1;
		box[0] = Math.min(box[0]!, c.x - deep);
		box[1] = Math.min(box[1]!, c.y - deep);
		box[3] = Math.max(box[3]!, c.x + deep);
		box[4] = Math.max(box[4]!, c.y + deep);
		box[5] = Math.max(box[5]!, b[5]! + c.z);
	}
	return {
		copies,
		thing: { levels: thing.levels, lots },
	};
};
// Those of the first thing there are many of whose place is empty while they
// are out, by number: the one that stands nearest each `from`.
const NEAR_IT = 0.5;
export const goneFrom = (
	props: Pick<Props, "things" | "copies" | "unit">,
	at: readonly StoodOut[],
): number[] => {
	const { copies, unit } = props;
	const dv = new DataView(copies.buffer, copies.byteOffset);
	const out: number[] = [];
	for (const { from: P } of at) {
		if (!P) {
			continue;
		}
		for (const { from, many } of props.things[0]?.lots ?? []) {
			for (let i = from; i < from + many; i++) {
				const o = i * COPY_BYTES;
				if (
					Math.hypot(
						dv.getInt16(o, true) * unit - P.x,
						dv.getInt16(o + 2, true) * unit - P.y,
					) < NEAR_IT
				) {
					out.push(i);
				}
			}
		}
	}
	return out;
};
// (Out of sight, down under the floor.)
const AWAY = new Int16Array([-32_768, -32_768, -32_768]);
// Their places on the bench, on the card: empty for as long as they are out,
// the ones no longer out back in theirs. (Asked by each game drawn with it.)
const emptied = (
	gl: WebGL2RenderingContext,
	p: PropsGl,
	at: readonly StoodOut[] | undefined,
) => {
	if (!at && p.gone.length === 0) {
		return;
	}
	const gone = goneFrom(p.props, at ?? []);
	if (gone.join(" ") === p.gone.join(" ")) {
		return;
	}
	gl.bindBuffer(gl.UNIFORM_BUFFER, p.stood);
	for (const i of p.gone) {
		const o = i * COPY_BYTES;
		gl.bufferSubData(
			gl.UNIFORM_BUFFER,
			i * 16,
			p.props.copies.subarray(o, o + 6),
		);
	}
	for (const i of gone) {
		gl.bufferSubData(gl.UNIFORM_BUFFER, i * 16, AWAY);
	}
	p.gone = gone;
};
const carriedNow = (
	gl: WebGL2RenderingContext,
	p: PropsGl,
	at: readonly StoodOut[] | undefined,
): Carried | undefined => {
	const had = p.carried.get(gl);
	if (!at || had?.of === at) {
		return at && had;
	}
	const c = carriedOut(p.props, at);
	if (!c) {
		return undefined;
	}
	let copies = had?.copies;
	if (!copies) {
		const made = gl.createBuffer();
		copies = made;
		putOn(gl, () => gl.deleteBuffer(made));
	}
	gl.bindBuffer(gl.UNIFORM_BUFFER, copies);
	gl.bufferData(gl.UNIFORM_BUFFER, copiesFor(c.copies), gl.DYNAMIC_DRAW);
	return p.carried.set(gl, { copies, of: at, thing: c.thing });
};

// And of a thing there are many of, the lots of it in sight, each as fine as
// it shows (as piecesInSight): what stands one after another and is as fine,
// at once - `out`, each where it starts, how many, its level.
export const lotsInSight = (
	{ levels, lots }: Thing,
	off: readonly number[],
	m: Float32Array,
	viewH: number,
	out: number[] = runs,
	without?: readonly Box[],
): number => {
	const px = pxOf(m, viewH);
	let k = 0;
	for (const { from, many, box } of lots) {
		if (!boxInSight(m, box) || standsIn(without, box)) {
			continue;
		}
		const l = levelOf(off, m, box, px);
		if (levels[l]!.n === 0) {
			continue;
		}
		const was = (k - 1) * 3;
		if (k > 0 && out[was]! + out[was + 1]! === from && out[was + 2] === l) {
			out[was + 1]! += many;
		} else {
			out[k * 3] = from;
			out[k * 3 + 1] = many;
			out[k * 3 + 2] = l;
			k += 1;
		}
	}
	return k;
};

// (What the camera sees by, the arena mirrored end for end: whether it sees
// the other of a pair, asked of the one kept.)
const endForEnd = new Float32Array(16);
const mirrored = (m: Float32Array) => {
	endForEnd.set(m);
	for (let r = 0; r < 4; r++) {
		endForEnd[r] = -m[r]!;
		endForEnd[12 + r] = m[12 + r]! + COURT_W * m[r]!;
	}
	return endForEnd;
};

// DRAWN: what is solid of them (each point as near as it is, written so the
// men drawn after go behind what is in front of them), or the glass (seen
// through, over what is behind it) - of each set in turn, one after the
// other: the card set for them once, and each picture on them handed it
// only when it is another.
const draws = new ManyDraws();
const fromNow = new Int32Array(DRAWS);
// (One more draw in the go: where what it draws stands. More than there is
// room for: not drawn - more than twice what any set has.)
const drawToo = (count: number, at: number, many: number, from: number) => {
	const i = draws.size;
	if (i < DRAWS && draws.add(count, at, many)) {
		fromNow[i] = from;
	}
};
// What of a set is in sight, as so many draws.
const listed = (
	{ props }: PropsGl,
	things: readonly Thing[],
	m: Float32Array,
	fineH: number,
	glass: boolean,
	size: number,
	without: readonly Box[] | undefined,
) => {
	for (let as = 0; as < (props.pair ? 2 : 1); as++) {
		// (Its glass with its board: not where none of it is in sight.)
		const many = piecesInSight(
			props.pieces,
			as === 1 ? mirrored(m) : m,
			fineH,
			runs,
			without,
		);
		const from = as === 1 ? MIRRORED : AS_BUILT;
		if (glass) {
			if (many > 0) {
				drawToo(props.clear, props.solid * size, 1, from);
			}
			continue;
		}
		for (let k = 0; k < many; k++) {
			drawToo(runs[k * 2 + 1]!, runs[k * 2]! * size, 1, from);
		}
	}
	if (!glass) {
		lotsListed(props, things, m, fineH, size, without);
	}
};
// ... and all of those drawn, with where they stand.
const drawListed = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	t: Told,
	copies: WebGLBuffer,
	type: number,
) => {
	const n = draws.size;
	if (n === 0) {
		return;
	}
	gl.bindBufferBase(gl.UNIFORM_BUFFER, COPIES_AT, copies);
	let same = true;
	for (let i = 0; i < n; i++) {
		if (t.from[i] !== fromNow[i]) {
			t.from[i] = fromNow[i]!;
			same = false;
		}
	}
	if (!same) {
		gl.uniform1iv(prog.u("uFrom"), t.from.subarray(0, n));
	}
	const ids = drawIds(gl);
	draws.draw(
		gl,
		type,
		ids ? "known" : (i) => gl.uniform1i(prog.u("drawId"), i),
	);
};
const lotsListed = (
	props: Props,
	things: readonly Thing[],
	m: Float32Array,
	fineH: number,
	size: number,
	without?: readonly Box[],
) => {
	for (const thing of things) {
		const many = lotsInSight(thing, props.pieces.off, m, fineH, runs, without);
		for (let k = 0; k < many; k++) {
			const { first, n } = thing.levels[runs[k * 3 + 2]!]!;
			drawToo(n, first * size, runs[k * 3 + 1]!, runs[k * 3]!);
		}
	}
};
export const propsDrawn = (
	gl: WebGL2RenderingContext,
	sets: readonly (readonly [PropsGl, PropsLook])[],
	m: Float32Array,
	glass: boolean,
	view?: PropsView,
) => {
	if (!sets.some(([p]) => !glass || p.props.clear > 0)) {
		return;
	}
	// (The lean step - see detail.ts: in the light they were baked in alone.)
	const shine = leanNow() ? undefined : shineReady(gl);
	eyeOf(m, eyeNow);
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
	const viewW = view?.w ?? gl.drawingBufferWidth;
	const viewH = view?.h ?? gl.drawingBufferHeight;
	// (As big as it is to look at: see resolution.ts seenPx.)
	const fineH = seenPx(
		view?.blurred ? (viewH * OFF_PX) / OFF_PX_BLURRED : viewH,
	);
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
		if (glass && p.props.clear === 0) {
			continue;
		}
		const { props } = p;
		const wide = props.index instanceof Uint32Array;
		const type = wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT;
		const size = wide ? 4 : 2;
		let carried: Carried | undefined;
		if (!glass) {
			emptied(gl, p, look.carried);
			carried = carriedNow(gl, p, look.carried);
		}
		listed(p, props.things, m, fineH, glass, size, look.without);
		// (None of it in sight: the card told nothing.)
		if (draws.size === 0 && !carried) {
			continue;
		}
		if (p.prog !== prog) {
			prog = p.prog;
			gl.useProgram(prog.p);
		}
		const t = toldOf(prog);
		if (changed(t.m, m)) {
			gl.uniformMatrix4fv(prog.u("uM"), false, m);
		}
		if (changed(t.eye, eyeNow)) {
			gl.uniform3fv(prog.u("uEye"), eyeNow);
		}
		tell(gl, prog, t, "uShown", shine ? (look.light ?? 1) : 0);
		if (shine) {
			tell(gl, prog, t, "uShineMost", shine.brightest);
		}
		setNow[0] = props.unit;
		setNow[1] = props.brightest * (look.light ?? 1);
		setNow[2] = 0.5 / props.lmSize;
		setNow[3] = look.near ?? 0;
		if (changed(t.set, setNow)) {
			gl.uniform4fv(prog.u("uSet"), t.set);
		}
		tell(gl, prog, t, "uOut", look.out ? 1 : 0);
		tell(gl, prog, t, "uClear", glass ? 1 : 0, true);
		tell(gl, prog, t, "uRimPx", look.rimPx ?? 0);
		tell(gl, prog, t, "uTwo", look.padRight ? 1 : 0);
		if (t.viewW !== viewW || t.viewH !== viewH) {
			t.viewW = viewW;
			t.viewH = viewH;
			gl.uniform2f(prog.u("uView"), viewW, viewH);
		}
		for (const [i, r] of look.rings.entries()) {
			ringsNow[i * 3] = r.shake;
			ringsNow[i * 3 + 1] = r.rock;
			ringsNow[i * 3 + 2] = r.bend;
		}
		if (changed(t.rings, ringsNow)) {
			gl.uniform3fv(prog.u("uRing"), t.rings);
		}
		const albedo = `${look.pad}|${look.padRight ?? ""}|${look.padLeast ?? 0}|${look.cooler ?? ""}|${look.tape ?? ""}|${look.teams?.[0] ?? ""}|${look.teams?.[1] ?? ""}`;
		if (t.albedo !== albedo) {
			gl.uniform3fv(prog.u("uAlbedo"), albedoOf(albedo, look));
			t.albedo = albedo;
		}
		if (!t.units) {
			gl.uniform1i(prog.u("uTone"), 0);
			gl.uniform1i(prog.u("uLight"), 1);
			gl.uniform1i(prog.u("uPrint"), 2);
			gl.uniform1i(prog.u("uScreen"), 3);
			gl.uniform1i(prog.u("uShine"), 4);
			gl.uniform1i(prog.u("uCrest"), 5);
			gl.uniform4fv(prog.u("uSurface"), surfaces);
			t.units = true;
		}
		// (A picture sent over the first time it is, on the unit active
		// then: that unit's no longer known.)
		if (
			(look.print && !pics.has(look.print)) ||
			(look.screen && !pics.has(look.screen)) ||
			(look.crest && !pics.has(look.crest))
		) {
			bound[active] = undefined;
		}
		const print = picOf(gl, p, look.print);
		const screen = picOf(gl, p, look.screen);
		const crest = picOf(gl, p, look.crest);
		bind(0, gl.TEXTURE_3D, p.tone!);
		bind(1, gl.TEXTURE_2D, p.light);
		bind(2, gl.TEXTURE_2D, print);
		bind(3, gl.TEXTURE_2D, screen);
		bind(5, gl.TEXTURE_2D, crest);
		if (shine) {
			bind(4, gl.TEXTURE_2D, shine.tex);
		}
		gl.bindVertexArray(p.vao);
		drawListed(gl, prog, t, p.stood, type);
		if (carried) {
			lotsListed(props, [carried.thing], m, fineH, size);
			drawListed(gl, prog, t, carried.copies, type);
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
	view?: PropsView,
) => propsDrawn(gl, [[p, look]], m, glass, view);
