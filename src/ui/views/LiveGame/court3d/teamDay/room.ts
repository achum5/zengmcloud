import {
	type Fetched,
	fetchSource,
	type PicSource,
	type PicCanvas,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { coarseHere } from "../here.ts";
import { bowlMatrix } from "../bowlData.ts";
import { paintStreet, STREET_ROWS, type Strip, STRIPS } from "./street.ts";
import { TONE_N, toneTexture } from "../toneTable.ts";
import type { Camera } from "../camera.ts";
import { type CardPic, sendPicture } from "../gpu/cardSize.ts";
import { detailNow, detailTop } from "../detail.ts";
import { KEEP_MS, unusedFor } from "../letGo.ts";
import { buffer, compileSoon, rgb, type Prog } from "../gpu/gl.ts";
import type { VenueFloor } from "../scene.ts";
import {
	faceMatrix,
	GRAIN_UNIT,
	ROUND_ACROSS,
	type Round,
	roundOn,
	SURFACE_FRAG,
	SURFACE_VERT,
	type SurfaceName,
	tellSurfaces,
} from "./surfaces.ts";

// A ROOM OF ITS OWN, BUILT IN BLENDER (see tools/team-day/roomkit.py and
// each room's script - plane.py, locker.py ...): the team plane's cabin, a
// locker room - drawn on the graphics card in place of the arena's bowl
// (see scene.ts Venue.room), the men in it after, in front of it or behind
// its seats as they are. Its light was baked by Cycles into a picture of
// the light alone (no colors: its seats and its cove glow take the team's
// when it is drawn): its own lights in the left half, the cove's in the
// right, white (a room with no cove has no right half).
//
// The file (gzipped), little-endian:
//   header: "ROOM", version (3), points, indices, spots (u32 each); feet a
//     unit of position, the brightest light, the brightest of the cove's
//     (f32 each); bytes an index, the lightmap's size, anchors, materials,
//     slots, the atlas's width and height (u32 each)
//   anchors (f32 each: what they are is the room's own)
//   materials: their names, each ended by a 0, padded to 4
//   points: x, y, z (i16 each, in units), its material (u8) and its group
//     (u8: none, 0 - see RoomLook's hide); u, v (u16 each: the logo's or
//     the picture's - or, on what has none, the way it faces there and the
//     piece it is of: see tools/team-day/roomfile.py); its place in the
//     lightmap (u16 each). Each of those eight numbers down all the points,
//     as how far on it is from the last point's (zigzag), low bytes then
//     high ones
//   indices: each corner's point, as how far back from the next new one, in
//     three bytes the same way; padded to 4
//   spots: x, y, z (i16 each, in units), the way it faces (i16:
//     -32767..32767 for -pi..pi); then what each is (u8: the room's own
//     kinds) and pads
//   slots: kind (u8: PIC_KINDS), index (u8), a pad (u16); x, y, w, h (u16
//     each, px of the atlas)
//   pictures: a byte each material, 1 for one with a picture on it; padded
//     to 4
//   lots: how many; each lot's first index and how many of them (u32 each),
//     the least of x, y, z of what is in it and the most (i16 each, in
//     units) - the last ones what is big: its walls, its floor

// A place in it for someone (a seat, a stall): where, the way it faces
// (radians: 0 along x), and what it is (the room's script's kinds, by
// number).
export type RoomSpot = {
	x: number;
	y: number;
	z: number;
	angle: number;
	kind: number;
};

// THE PICTURES IN IT, painted by its scene: each a slot of the room's atlas.
export const PIC_KINDS = [
	"nameplate",
	"jersey",
	"board",
	"banner",
	"screen",
	"plate",
	"sheet",
	"backdrop",
	"skirt",
	"mural",
] as const;
export type PicKind = (typeof PIC_KINDS)[number];
export type PicSlot = {
	kind: PicKind;
	index: number;
	x: number;
	y: number;
	w: number;
	h: number;
};

export type Room = {
	points: number;
	unit: number;
	// x, y, z and the material's number in the low byte of the fourth.
	pos: Int16Array;
	uv: Uint16Array;
	lm: Uint16Array;
	index: Uint16Array | Uint32Array;
	baseMax: number;
	coveMax: number;
	lmSize: number;
	anchors: number[];
	materials: string[];
	spots: RoomSpot[];
	slots: PicSlot[];
	atlas: [number, number];
	// Its materials with a picture on them, a bit each.
	pictures: Uint32Array;
	lots: Lot[];
};
// Some of its triangles, near each other: which of the indices, and what is
// round them (feet); the group they are all of, if they are of one (see
// RoomLook.hide).
export type Lot = { first: number; count: number; box: Cut; group?: number };

// (Eight numbers a point: x, y, z, its material and group, u, v, and its
// place in the lightmap.)
const POINT_NUMBERS = 8;
const PICTURE_WORDS = 2;

export const parseRoom = (buf: ArrayBuffer): Room => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "ROOM" || dv.getUint32(4, true) !== 3) {
		throw new Error("not a room");
	}
	const u32 = (i: number) => dv.getUint32(8 + i * 4, true);
	const points = u32(0);
	const nIdx = u32(1);
	const nSpots = u32(2);
	const unit = dv.getFloat32(20, true);
	const baseMax = dv.getFloat32(24, true);
	const coveMax = dv.getFloat32(28, true);
	const indexBytes = dv.getUint32(32, true);
	const lmSize = dv.getUint32(36, true);
	const nAnchors = dv.getUint32(40, true);
	const nMats = dv.getUint32(44, true);
	const nSlots = dv.getUint32(48, true);
	const atlas: [number, number] = [
		dv.getUint32(52, true),
		dv.getUint32(56, true),
	];
	let at = 60;
	const anchors: number[] = [];
	for (let i = 0; i < nAnchors; i++) {
		anchors.push(dv.getFloat32(at + i * 4, true));
	}
	at += nAnchors * 4;
	const materials: string[] = [];
	let name = "";
	while (materials.length < nMats) {
		const ch = dv.getUint8(at++);
		if (ch === 0) {
			materials.push(name);
			name = "";
		} else {
			name += String.fromCharCode(ch);
		}
	}
	at = Math.ceil(at / 4) * 4;
	const b = new Uint8Array(buf);
	const pos = new Int16Array(points * 4);
	const uv = new Uint16Array(points * 2);
	const lm = new Uint16Array(points * 2);
	const into = [pos, pos, pos, pos, uv, uv, lm, lm];
	for (let k = 0; k < POINT_NUMBERS; k++) {
		const to = into[k]!;
		const every = to === pos ? 4 : 2;
		let v = 0;
		for (let i = 0, o = k % every; i < points; i++, o += every) {
			const z = b[at + i]! | (b[at + points + i]! << 8);
			v += (z >> 1) ^ -(z & 1);
			to[o] = v;
		}
		at += points * 2;
	}
	const index =
		indexBytes === 4 ? new Uint32Array(nIdx) : new Uint16Array(nIdx);
	let next = 0;
	for (let i = 0; i < nIdx; i++) {
		const v =
			next -
			(b[at + i]! | (b[at + nIdx + i]! << 8) | (b[at + 2 * nIdx + i]! << 16));
		index[i] = v;
		if (v === next) {
			next++;
		}
	}
	at = Math.ceil((at + nIdx * 3) / 4) * 4;
	const spots: RoomSpot[] = [];
	for (let i = 0; i < nSpots; i++) {
		const o = at + i * 8;
		spots.push({
			x: dv.getInt16(o, true) * unit,
			y: dv.getInt16(o + 2, true) * unit,
			z: dv.getInt16(o + 4, true) * unit,
			angle: (dv.getInt16(o + 6, true) / 32767) * Math.PI,
			kind: dv.getUint8(at + nSpots * 8 + i * 4),
		});
	}
	at += nSpots * 12;
	const slots: PicSlot[] = [];
	for (let i = 0; i < nSlots; i++) {
		const o = at + i * 12;
		slots.push({
			kind: PIC_KINDS[dv.getUint8(o)] ?? "plate",
			index: dv.getUint8(o + 1),
			x: dv.getUint16(o + 4, true),
			y: dv.getUint16(o + 6, true),
			w: dv.getUint16(o + 8, true),
			h: dv.getUint16(o + 10, true),
		});
	}
	at += nSlots * 12;
	const pictures = new Uint32Array(PICTURE_WORDS);
	for (let i = 0; i < nMats; i++) {
		if (b[at + i]) {
			pictures[i >> 5]! |= 1 << (i & 31);
		}
	}
	at += Math.ceil(nMats / 4) * 4;
	const lots: Lot[] = [];
	const nLots = dv.getUint32(at, true);
	for (let i = 0; i < nLots; i++) {
		const o = at + 4 + i * 20;
		const c = (k: number) => dv.getInt16(o + 8 + k * 2, true) * unit;
		const first = dv.getUint32(o, true);
		const count = dv.getUint32(o + 4, true);
		const groupAt = (k: number) => (pos[index[k]! * 4 + 3]! >> 8) & 255;
		let group = groupAt(first);
		for (let k = first; group && k < first + count; k += 3) {
			if (groupAt(k) !== group) {
				group = 0;
			}
		}
		lots.push({
			first,
			count,
			...(group ? { group } : {}),
			box: [c(0), c(3), c(1), c(4), c(2), c(5)],
		});
	}
	return {
		points,
		unit,
		pos,
		uv,
		lm,
		index,
		baseMax,
		coveMax,
		lmSize,
		anchors,
		materials,
		spots,
		slots,
		atlas,
		pictures,
		lots,
	};
};

// WHAT OF IT IS IN THE PICTURE: which runs of its indices to draw (the lots
// next to each other in one), by the picture's matrix - a lot is left out
// when all round it is past one side of the picture, or behind the camera -
// or all of it is of a group left out (`hide`: see RoomLook).
export const lotsIn = (
	lots: readonly Lot[],
	m: ArrayLike<number>,
	hide = 0,
) => {
	const runs: [first: number, count: number][] = [];
	for (const { first, count, box, group } of lots) {
		if (group && (hide >>> (group - 1)) & 1) {
			continue;
		}
		let out = 31;
		for (let k = 0; k < 8 && out; k++) {
			const x = box[k & 1]!;
			const y = box[2 + ((k >> 1) & 1)]!;
			const z = box[4 + (k >> 2)]!;
			const at = (i: number) =>
				m[i]! * x + m[i + 4]! * y + m[i + 8]! * z + m[i + 12]!;
			const w = at(3);
			const cx = at(0);
			const cy = at(1);
			out &=
				(cx < -w ? 1 : 0) |
				(cx > w ? 2 : 0) |
				(cy < -w ? 4 : 0) |
				(cy > w ? 8 : 0) |
				(w <= 0 ? 16 : 0);
		}
		if (out) {
			continue;
		}
		const last = runs.at(-1);
		if (last && last[0] + last[1] === first) {
			last[1] += count;
		} else {
			runs.push([first, count]);
		}
	}
	return runs;
};

// A room and its light, fetched once a visit (bump the v when a room's
// script's export is run again: the browser keeps the old one otherwise).
export type RoomData = { room: Room; lightUrl: string };
const ROOM_V = 13;
// ITS LIGHT, FROM ITS PICTURE: the page's own picture of it let go of once the
// card has it (see letGo.ts), and fetched again for the next card - from the
// browser's own store, as a rule. Every room that was looked at kept its own
// for as long as the page was open till 2026-12-29: 8 MB each, 24 MB of a
// phone's page in every game watched after three of them (Alex's iPhone, log
// VEZ48XQV).
const lights = new Map<
	string,
	{ img: Fetched; used: () => void; failed?: number }
>();
const letGoOfLight = (url: string) => {
	lights.get(url)?.img.drop();
	lights.delete(url);
};
// (Not fetched again for so long after it couldn't be - offline, say.)
const RETRY_MS = 30_000;
const lightFrom = (url: string) => {
	let l = lights.get(url);
	if (l?.img.failed) {
		l.failed ??= performance.now();
		if (performance.now() - l.failed > RETRY_MS) {
			letGoOfLight(url);
			l = undefined;
		}
	}
	if (!l) {
		l = {
			img: fetchSource(url, { raw: true }),
			used: unusedFor(KEEP_MS, () => letGoOfLight(url)),
		};
		lights.set(url, l);
	}
	l.used();
	return l.img;
};
const gunzipped = async (r: Response): Promise<ArrayBuffer> => {
	if (!r.ok) {
		throw new Error(`room: ${r.status}`);
	}
	const buf = await r.arrayBuffer();
	const b = new Uint8Array(buf, 0, 2);
	// (Gzipped, unless the server took that off on the way.)
	if (b[0] !== 0x1f || b[1] !== 0x8b) {
		return buf;
	}
	return new Response(
		new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip")),
	).arrayBuffer();
};
// (Kept here a while after it was last asked for, for the next picture of it;
// whoever shows it holds it meanwhile.)
const loading = new Map<
	string,
	{ room: Promise<RoomData | undefined>; used: () => void }
>();
export const loadRoom = (name: string): Promise<RoomData | undefined> => {
	let l = loading.get(name);
	if (!l) {
		const letGo = () => {
			loading.delete(name);
		};
		const lightUrl = `/img/team-day/${name}-light.webp?v=${ROOM_V}`;
		const room = (async () => {
			try {
				const light = lightFrom(lightUrl);
				const [buf] = await Promise.all([
					fetch(`/img/team-day/${name}.bin?v=${ROOM_V}`).then(gunzipped),
					// (Its pixels made ready off the page's thread, before it is
					// sent to the card.)
					light.decoded(),
				]);
				if (light.failed) {
					throw new Error("room: no light");
				}
				return { room: parseRoom(buf), lightUrl };
			} catch {
				letGo();
				return undefined;
			}
		})();
		l = { room, used: unusedFor(KEEP_MS, letGo) };
		loading.set(name, l);
	}
	l.used();
	return l.room;
};

// WHAT A ROOM IS MADE OF, by its materials' names (its scene's - see
// planeScene.ts PLANE_STYLE): each one's own color, and what gives off
// light of its own (color, and how bright); what shows the team's logo
// (over its own color, round it), a carpet's fleck, the cove's strip
// itself, a picture of the atlas (a nameplate, a hung jersey), a screen
// (a picture lit from behind).
export type RoomStyle = {
	albedo: Record<string, string>;
	emit?: Record<string, readonly [string, number]>;
	logo?: readonly string[];
	fleck?: readonly string[];
	strip?: readonly string[];
	pic?: readonly string[];
	// Its pictures are behind (or in front of) whoever its cameras are on: as
	// much out of focus as a fast lens would have them (see SOFT_FRAG).
	soft?: true;
	screen?: readonly string[];
	// Laid in small square tiles (a wall, a floor): how big each is (feet),
	// the color of the grout between them.
	tile?: Readonly<Record<string, readonly [size: number, grout: string]>>;
	// What is out of its windows, by the materials that are glass: seen past
	// them, further off than they are, and going by (see OUTSIDE).
	outside?: { of: readonly string[]; what: Outside };
	// What a thing of it is made of, where its name doesn't say (see
	// surfaces.ts MADE_OF).
	surface?: Readonly<Record<string, SurfaceName>>;
	// The walls round where its cameras are, floor and roof (from its
	// anchors): what the things in it show of it is on those. All of it, if
	// not said: a room with more to it past a window says.
	inside?: (anchors: number[]) => Cut;
	// (In stops, the whole room.)
	exposure?: number;
	// Its polished floor, the home court laid on it (a practice gym's).
	floor?: RoomFloor;
	// What gives off the room's own light: dimmed with it (see RoomLook's
	// lights).
	lamps?: readonly string[];
	// A camera stood outside it (a game's in its hall - see gymGame.ts):
	// the open middle of it (from its anchors), and whatever of it is
	// between that camera and there left out - its near wall, its roof -
	// so the floor and all round it are seen as a game's are in an arena.
	cut?: (anchors: number[]) => Cut;
};
// The open middle of a room, round its floor (feet): x, y and z from and
// to.
export type Cut = [
	x0: number,
	x1: number,
	y0: number,
	y1: number,
	z0: number,
	z1: number,
];

// THE HALL ROUND A POLISHED FLOOR, as much of it as shows in the floor (from
// the room's anchors - its script's): its walls; the lamps overhead, a grid
// of long ones - the first one's middle, how far apart, half of each one's
// size, how high, how many each way; up its walls, the top of the pads and
// the windows' band (in the long walls, those along x), the posts in front
// of it.
export type Hall = {
	box: [x0: number, x1: number, y0: number, y1: number];
	lamps: {
		x: number;
		y: number;
		dx: number;
		dy: number;
		hx: number;
		hy: number;
		z: number;
		nx: number;
		ny: number;
	};
	pad: number;
	windows: [from: number, to: number];
	// The posts down the long walls, in front of the windows: the first
	// one's x, how far apart, half of one's width.
	posts: [x: number, dx: number, half: number];
};
// A POLISHED WOOD FLOOR: which of the room's materials it is; what shows in
// it, by their names - the pads, the wall over them, the windows, the lamps,
// the roof - and how much light is on the walls and the roof (as the bake
// has them); how much of a mirror it is looked straight down on, and how
// rough (the tilt of its grain, radians: what shows in it is that much
// blurred, and drawn out toward whoever looks).
export type RoomFloor = {
	material: string;
	hall: (anchors: number[]) => Hall;
	pad: string;
	wall: string;
	window: string;
	lamp: string;
	roof: string;
	wallLight: number;
	roofLight: number;
	gloss: number;
	rough: number;
};
const ROLE_LOGO = 1;
const ROLE_FLECK = 2;
const ROLE_STRIP = 3;
const ROLE_PIC = 4;
const ROLE_SCREEN = 5;
const ROLE_FLOOR = 6;
const ROLE_TILE = 7;
const ROLE_OUTSIDE = 8;

// HOW IT LOOKS FOR A TEAM: each material's color ("#rrggbb") where it isn't
// the room's own, the glow of its cove, its logo (transparent round it), its
// pictures (the atlas, painted - a new canvas when they change).
export type RoomLook = {
	colors: Record<string, string>;
	cove: string;
	logo?: PicCanvas;
	pic?: PicCanvas;
	// Its groups left out (things the room was built with that are not
	// there today - an empty stall's jersey): bit g - 1 for group g.
	hide?: number;
	// How much of its own lights are on (1, all of them): the cove's - a
	// gym's windows - are as they are.
	lights?: number;
	// A piece of its pictures kept up to date (a gym's scoreboard, the game
	// on it - see gymGame.ts): put over them at x, y (atlas pixels) each
	// time it is changed (`v`).
	patch?: { x: number; y: number; pic: PicCanvas; v: number };
	// (Nothing over them yet, but there will be - see upload: the draft's
	// board, the pick's name to come.)
	patchLater?: true;
};

// The least light anything in a room gives back of what falls on it.
const LEAST_ALBEDO = 0.02;
// A carpet's fleck and its slow unevenness: how many times over the grain
// is laid in a foot (see surfaces.ts GRAIN).
const FLECK_FINE = 0.17;
const FLECK_MID = 0.06;
// The cove's strip itself, lit: this much brighter than the light it casts.
const COVE_GLOW = 3.2;
// A screen's picture, this bright.
const SCREEN_GLOW = 1.4;
// Tiles: the grout between two, this much of each one's width either side
// of the line; each tile a little lighter or darker than the next, by up
// to this much.
const GROUT = 0.035;
const TILE_VARY = 0.07;

const linear = (hex: string): [number, number, number] =>
	rgb(hex, "#000000").map((v) =>
		v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4,
	) as [number, number, number];

// A colored cove gives off less light than the white one it was baked
// with, the deeper its color the less (a red one a fraction of a light
// blue's): made up most of the way to this, never more than COVE_UP times -
// and what it casts a little less deep than the strip itself (it mixes
// with the room's own light on the way), so a red cove's room is not all
// red.
const COVE_LUM = 0.32;
const COVE_UP = 2.5;
const COVE_GRAY = 0.3;
export const coveLight = (hex: string): [number, number, number] => {
	const c = linear(hex);
	const lum = 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
	const k =
		lum <= 0 ? 1 : Math.min(COVE_UP, Math.max(1, (COVE_LUM / lum) ** 0.75));
	return c.map((v) => (v + (lum - v) * COVE_GRAY) * k) as [
		number,
		number,
		number,
	];
};

// The table of colors (AgX, as the bowl's - see bowl.py export_tone): 33 a
// side, each color in stops from 2^LO to 2^HI.
const TONE_LO = -12.47393;
const TONE_HI = 4.026069;

const vertOf = (plain: boolean) => `#version 300 es
in vec3 aPos;
in vec2 aUv;
in vec2 aLm;
in vec2 aMat;
uniform mat4 uM;
uniform float uUnit;
uniform highp uint uHide;
// All of it (0), its floor alone (1), or all but its floor (2).
uniform int uPart;
uniform int uFloor;
out vec2 vUv;
// (Never from past a piece's edge: what is next to it there is another's.
// Not when plain: worked out at each sample, all of the room costs more.)
${plain ? "" : "centroid "}out vec2 vLm;
out vec3 vW;
flat out int vMat;
${SURFACE_VERT(plain)}
void main() {
	vec3 w = aPos * uUnit;
	gl_Position = uM * vec4(w, 1.0);
	vUv = aUv;
	vLm = aLm;
	vW = w;
	vMat = int(aMat.x + 0.5);
	surface(vMat, aUv);
	// (A point's group, if it is in one: left out, nowhere in the picture.)
	int g = int(aMat.y + 0.5);
	if (g > 0 && ((uHide >> uint(g - 1)) & 1u) == 1u) {
		gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
	}
	if (uPart != 0 && (vMat == uFloor) != (uPart == 1)) {
		gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
	}
}`;
// A polished floor's part of it: the court's picture on the floor round it;
// and what shows in it - each point of it looked at from the eye, the way
// on from there up to the lamps or out to a wall. (A lamp a soft-edged
// patch of light, as blurred as the floor is rough: sideways only a little,
// toward the eye by much more - the long streaks lamps leave in a gym's
// floor.)
const FLOOR_FRAG = `
uniform sampler2D uCourt;
uniform sampler2D uAround;
uniform vec4 uCourtAt;
uniform vec4 uAroundAt;
uniform vec3 uApron;
uniform vec4 uHall;
uniform vec4 uLampAt;
uniform vec4 uLampOf;
uniform vec2 uLampN;
uniform vec3 uBands;
uniform vec3 uPosts;
uniform vec3 uPadC;
uniform vec3 uWallC;
uniform vec3 uWinC;
uniform vec3 uLampC;
uniform vec3 uRoofC;
uniform vec2 uGloss;
vec3 floorColor(vec2 q) {
	vec3 c = uApron;
	if (uAroundAt.z > 0.0) {
		c = lin(texture(uAround, (q - uAroundAt.xy) / uAroundAt.zw).rgb);
	}
	if (uCourtAt.z > 0.0) {
		vec2 u = (q - uCourtAt.xy) / uCourtAt.zw;
		vec4 l = texture(uCourt, u);
		float on = step(0.0, u.x) * step(u.x, 1.0) * step(0.0, u.y) * step(u.y, 1.0);
		c = mix(c, lin(l.rgb), l.a * on);
	}
	return c;
}
// (What shows in it at a point, and how much of a mirror it is there.)
vec4 floorShows(vec3 P) {
	vec3 V = P - uEye;
	float D = length(V);
	V /= D;
	vec3 R = vec3(V.xy, max(-V.z, 0.03));
	float plan = max(length(R.xy), 1e-4);
	vec2 a = R.xy / plan;
	float tx = abs(R.x) < 1e-5 ? 1e9 : ((R.x > 0.0 ? uHall.y : uHall.x) - P.x) / R.x;
	float ty = abs(R.y) < 1e-5 ? 1e9 : ((R.y > 0.0 ? uHall.w : uHall.z) - P.y) / R.y;
	float tw = min(tx, ty);
	float zw = R.z * tw;
	float tl = uLampOf.z / R.z;
	float reach = D + min(tw, tl);
	// Up and down, and sideways.
	float tall = 2.0 * uGloss.y * reach;
	float wide = tall * R.z;
	// The wall: its pads, the wall over them, its windows.
	vec3 wall = mix(uPadC, uWallC, smoothstep(uBands.x - tall, uBands.x + tall, zw));
	// (In the long walls alone - and a window's edge softer than a wall's:
	// its bars and posts are not in it.)
	float soft = tall * 1.6 + 0.8;
	// (And the posts down those walls stood in front of them: a dark line
	// through them each.)
	float wx = P.x + R.x * ty;
	float off = abs(mod(wx - uPosts.x + 0.5 * uPosts.y, uPosts.y) - 0.5 * uPosts.y);
	float blur = wide * 1.5 + 0.15;
	float post = mix(1.0, smoothstep(uPosts.z - blur, uPosts.z + blur, off), uPosts.z / (uPosts.z + blur));
	wall = mix(wall, uWinC * post, smoothstep(uBands.y - soft, uBands.y + soft, zw) * smoothstep(-0.06, 0.06, (tx - ty) / (tx + ty)));
	// The roof and its lamps, where the way on from here comes to them
	// (looked along from low down, most of a floor shows the walls: none of
	// this worked out there): each lamp a patch as blurred as that, those
	// round where it comes to (never drawn out further than those reach).
	float up = smoothstep(uLampOf.z - tall, uLampOf.z + tall, zw);
	vec3 shows = wall;
	if (up > 0.0) {
		vec2 L = P.xy + R.xy * tl;
		float along = min(tall / R.z, 10.0);
		float sx = uLampOf.x * 0.8;
		float sy = uLampOf.y * 0.8;
		float A = sx * sx + along * along * a.x * a.x + wide * wide * a.y * a.y;
		float C = sy * sy + along * along * a.y * a.y + wide * wide * a.x * a.x;
		float B = (along * along - wide * wide) * a.x * a.y;
		float det = max(A * C - B * B, 1e-6);
		vec2 g0 = floor((L - uLampAt.xy) / uLampAt.zw + 0.5);
		float lamps = 0.0;
		for (int j = -2; j <= 2; j++) {
			for (int i = -2; i <= 2; i++) {
				vec2 g = g0 + vec2(float(i), float(j));
				if (g.x < 0.0 || g.y < 0.0 || g.x > uLampN.x - 0.5 || g.y > uLampN.y - 0.5) {
					continue;
				}
				vec2 d = L - (uLampAt.xy + g * uLampAt.zw);
				// (Each let go by the edge of those looked at: none of
				// them there one moment and not the next.)
				vec2 e = 1.0 - smoothstep(vec2(1.4), vec2(2.5), abs(d / uLampAt.zw));
				lamps += e.x * e.y * exp(-0.5 * (C * d.x * d.x - 2.0 * B * d.x * d.y + A * d.y * d.y) / det);
			}
		}
		shows = mix(wall, uRoofC + uLampC * lamps * sx * sy / sqrt(det), up);
	}
	float f = 0.04 + 0.96 * pow(1.0 - R.z, 5.0);
	return vec4(shows, min(0.8, f * uGloss.x));
}
`;

// WHAT IS OUTSIDE A ROOM THAT MOVES, through its glass: worked out along the
// way on from the eye through each point of it, so that it slides behind the
// window's frame as the camera or the room goes, near things faster than
// far. A road by day (the bus going along -x): the street and its lanes, the
// trees along the pavement, the street's buildings, downtown past them.
// Flying by day: the blue going pale down to the haze, a deck of cloud
// under it. Flying by night: the last of the light along the edge of the
// world, towns' lights going by far below.
export type Outside = "road" | "day" | "night";
// (How fast, feet a second.)
const ROAD_SPEED = 44;
const c3 = (hex: string, k = 1) =>
	`vec3(${linear(hex)
		.map((v) => (v * k).toFixed(4))
		.join(", ")})`;
// (The road under the bus's floor, and the buildings each side of the middle
// of it, feet; how the street is lost in the
// distance.)
const ROAD_UNDER = 5;
const ROAD_WIDE = 33;
const ROAD_HAZE = c3("#dfe7ee", 1.25);
const outsideOf = (what: Outside) => {
	const start = `
vec3 outside(vec3 P) {
	vec3 V = normalize(P - uEye);
	float e = V.z / max(length(V.xy), 1e-3);`;
	if (what === "road") {
		const strip = (name: Strip, k: string, side: string, near: string) => {
			const { long, tall, at, high } = STRIPS[name];
			return `c = passing(c, P + V * (${k}), vec4(${[
				long,
				tall,
				at / STREET_ROWS,
				high / STREET_ROWS,
			]
				.map((v) => v.toFixed(5))
				.join(", ")}), ${side}, ${near});`;
		};
		return `
uniform sampler2D uStreet;
// (A strip of it - see street.ts STRIPS - over what is past it: \`at\`, where
// the way on from the eye comes to it.)
vec3 passing(vec3 c, vec3 at, vec4 s, float side, float near) {
	float up = (at.z + ${ROAD_UNDER.toFixed(1)}) / s.y;
	vec4 l = texture(uStreet, vec2((at.x - uTime * ${ROAD_SPEED.toFixed(1)}) / s.x + side, s.z + s.w * (1.0 - clamp(up, 0.0, 1.0))));
	return mix(c, mix(${ROAD_HAZE}, lin(l.rgb / max(l.a, 0.01)), near), l.a * step(0.0, up) * step(up, 1.0));
}
${start.trimStart()}
	vec3 haze = ${ROAD_HAZE};
	float side = V.y > 0.0 ? 0.0 : 0.43;
	float ay = max(abs(V.y), 0.03);
	float py = P.y * sign(V.y);
	vec3 c = mix(haze, ${c3("#7fb0e6", 1.3)}, smoothstep(0.02, 0.8, e));
	${strip("towers", "(520.0 - py) / ay", "side", "0.45")}
	${strip("houses", `(${ROAD_WIDE.toFixed(1)} - py) / ay`, "side", "clamp(1.02 - 0.012 / ay, 0.0, 1.0)")}
	// The ground: the road and its lanes, the pavement.
	if (V.z < -0.002) {
		float d = (-${ROAD_UNDER.toFixed(1)} - P.z) / V.z;
		vec2 g = P.xy + V.xy * d;
		float w = clamp(d * 0.004, 0.02, 1.0);
		float dash = smoothstep(0.5, 0.8, fract((g.x - uTime * ${ROAD_SPEED.toFixed(1)}) / 40.0));
		float lane = (1.0 - smoothstep(0.3, 0.3 + w, abs(abs(g.y) - 6.5))) * dash
			+ 1.0 - smoothstep(0.3, 0.3 + w, abs(abs(g.y) - 17.0));
		vec3 land = mix(${c3("#6f7276")}, ${c3("#f0eee6")}, min(lane, 1.0) * 0.8);
		land = mix(land, ${c3("#99958c")}, smoothstep(24.5, 24.5 + w, abs(g.y)));
		c = mix(c, mix(land * 0.95, haze, clamp(d / 2200.0, 0.0, 1.0)), step(abs(g.y), ${ROAD_WIDE.toFixed(1)}));
	}
	${strip("curb", "(24.0 - py) / ay", "side * 0.7", "clamp(1.02 - 0.01 / ay, 0.0, 1.0)")}
	return c;
}`;
	}
	if (what === "day") {
		return `${start}
	vec3 haze = ${c3("#eaf1f7", 1.15)};
	vec3 c = mix(haze, ${c3("#3f7fc8", 1.1)}, smoothstep(0.0, 0.55, e));
	if (e < 0.0) {
		vec2 g = V.xy / max(-V.z, 0.02) * 3.0 + vec2(-uTime * 0.05, 0.0);
		float n = noise(g) * 0.55 + noise(g * 2.3 + 4.0) * 0.3 + noise(g * 5.1) * 0.15;
		vec3 deck = mix(${c3("#8fa9c6")}, ${c3("#ffffff", 1.25)}, smoothstep(0.25, 0.7, n));
		c = mix(haze, deck, smoothstep(0.0, 0.3, -e));
	}
	return c;
}`;
	}
	return `${start}
	vec3 c = mix(${c3("#16213a", 0.9)}, ${c3("#04060c")}, smoothstep(0.02, 0.5, e));
	c += ${c3("#e0752c", 0.75)} * exp(-abs(e - 0.015) * 22.0) + ${c3("#7a3a4a", 0.3)} * exp(-abs(e - 0.06) * 9.0);
	if (e < 0.0) {
		vec2 g = V.xy / max(-V.z, 0.03) * 7.0 + vec2(-uTime * 0.12, 0.0);
		float town = smoothstep(0.52, 0.8, noise(g * 0.13 + 2.0));
		// (Each light round however far off it is, a little apart from its
		// neighbors; past where they can be told apart, their glow.)
		vec2 id = floor(g);
		vec2 o = fract(g) - 0.5 - (vec2(hash(id), hash(id + 7.0)) * 0.6 - 0.3);
		vec2 way = normalize(V.xy);
		o = vec2(dot(o, way) * -V.z, dot(o, vec2(-way.y, way.x)));
		float px = max(fwidth(g.x), fwidth(g.y));
		float light = (1.0 - smoothstep(0.025, 0.075, length(o))) * step(0.55 - 0.3 * town, hash(id + 3.0));
		vec3 warm = mix(${c3("#ffb765")}, ${c3("#fff2dc")}, step(0.7, hash(id + 5.0)));
		vec3 land = ${c3("#080b14")} + warm * light * (0.12 + 0.9 * town) * clamp(1.2 - px * 1.6, 0.0, 1.0) + ${c3("#ff9a4a", 0.06)} * town;
		c = mix(c, land, smoothstep(0.0, 0.08, -e));
	}
	return c;
}`;
};

// A PICTURE OUT OF FOCUS, as a lens in close has whatever is behind the man
// it is on - a press conference's backdrop: each point of it spread over a
// spot that grows with how far it is from the plane he is in, read off the
// sizes of it the card keeps (so it costs no more than sharp, near enough),
// four reads about the spot so none of their steps show - one, on a phone's.
// The lens a photographer's (FULL_FRAME feet across its film, open to F_STOP):
// one so long as fills its picture with him from that far off.
const FULL_FRAME = 0.118;
const F_STOP = 1.4;
const SOFT_FRAG = (plain: boolean) => `
// (Straight out from the camera, how far: a plane.)
uniform vec4 uOut;
// (How far off what it is on is; how wide a spot gets, in pixels, far
// behind him.)
uniform vec2 uFocus;
vec4 softPic() {
	vec2 dx = dFdx(vUv);
	vec2 dy = dFdy(vUv);
	float d = max(0.1, dot(uOut.xyz, vW) + uOut.w);
	float b = uFocus.y * abs(d - uFocus.x) / d;
	${
		plain
			? `float k = max(1.0, 0.7 * b);
	return textureGrad(uPic, vUv, dx * k, dy * k);`
			: `float k = max(1.0, 0.5 * b);
	vec2 p = dx * b * 0.25;
	vec2 q = dy * b * 0.25;
	return 0.25 * (textureGrad(uPic, vUv + p + q, dx * k, dy * k) +
		textureGrad(uPic, vUv + p - q, dx * k, dy * k) +
		textureGrad(uPic, vUv - p + q, dx * k, dy * k) +
		textureGrad(uPic, vUv - p - q, dx * k, dy * k));`
	}
}
`;
// What it takes for a camera, its picture so many pixels wide.
const tellSoft = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	cam: Camera,
	W: number,
) => {
	const { fwd, pos } = cam;
	const long = (FULL_FRAME * cam.f) / cam.viewW;
	const to = cam.to ?? 0;
	gl.uniform4f(
		prog.u("uOut"),
		fwd.x,
		fwd.y,
		fwd.z,
		-(fwd.x * pos.x + fwd.y * pos.y + fwd.z * pos.z),
	);
	gl.uniform2f(
		prog.u("uFocus"),
		to,
		to > 0 ? ((long / F_STOP) * cam.f * W) / cam.viewW / to : 0,
	);
};

const fragOf = (
	n: number,
	exposure: number,
	floor: boolean,
	tile: boolean,
	cut: boolean,
	outside: Outside | undefined,
	cove: boolean,
	plain: boolean,
	soft: boolean,
) => `#version 300 es
precision highp float;
in vec2 vUv;
${plain ? "" : "centroid "}in vec2 vLm;
in vec3 vW;
flat in int vMat;
uniform sampler2D uLight;
uniform sampler2D uLogo;
uniform sampler2D uPic;
uniform highp sampler3D uTone;
// Each material: its color and what it is (ROLE_*), the light it gives off.
uniform vec4 uMat[${n}];
uniform vec3 uEmit[${n}];
${tile ? `uniform vec4 uTile[${n}];` : ""}
uniform float uBaseMax;
uniform float uCoveMax;
uniform vec3 uCove;
uniform vec3 uStrip;
uniform float uHalf;
// (Its light as it is, not as a picture of it: for the room all round.)
uniform float uBare;
${SURFACE_FRAG(n, plain)}
${
	cut
		? `uniform int uCutOn;
uniform vec3 uCutLo;
uniform vec3 uCutHi;
uniform vec3 uCutEye;`
		: ""
}
out vec4 o;
vec3 tone(vec3 c) {
	vec3 t = clamp((log2(max(c * ${(2 ** exposure).toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return texture(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}).rgb;
}
vec3 lin(vec3 c) {
	return pow(c, vec3(2.2));
}
float hash(vec2 p) {
	return fract(sin(dot(p, vec2(127.1, 311.7))) * 43758.5453);
}
${floor ? FLOOR_FRAG : ""}
${
	outside
		? `uniform float uTime;
// (Smooth from one cell of it to the next: no squares.)
float noise(vec2 p) {
	vec2 i = floor(p);
	vec2 f = fract(p);
	f = f * f * (3.0 - 2.0 * f);
	return mix(
		mix(hash(i), hash(i + vec2(1.0, 0.0)), f.x),
		mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), f.x),
		f.y
	);
}
${outsideOf(outside)}`
		: ""
}
${soft ? SOFT_FRAG(plain) : ""}
void main() {
	${
		cut
			? `// (The camera outside it: nothing of it that the way from the camera
	// comes to before it is in the open middle of it - but its floor, and
	// what is past the open middle's far side, or its ends, from where the
	// camera is: none of that is ever in front of anything in it.)
	bvec2 past = bvec2(
		(vW.x < uCutLo.x && uCutEye.x >= uCutLo.x) ||
			(vW.x > uCutHi.x && uCutEye.x <= uCutHi.x),
		(vW.y < uCutLo.y && uCutEye.y >= uCutLo.y) ||
			(vW.y > uCutHi.y && uCutEye.y <= uCutHi.y));
	if (uCutOn == 1 && int(uMat[vMat].a + 0.5) != ${ROLE_FLOOR} && !any(past)) {
		vec3 d = vW - uCutEye;
		d = mix(d, vec3(1e-4), lessThan(abs(d), vec3(1e-4)));
		vec3 ta = (uCutLo - uCutEye) / d;
		vec3 tb = (uCutHi - uCutEye) / d;
		vec3 t0 = min(ta, tb);
		vec3 t1 = max(ta, tb);
		float tin = max(max(t0.x, t0.y), t0.z);
		float tout = min(min(t1.x, t1.y), t1.z);
		if (tin > tout || tin > 1.0) {
			discard;
		}
	}`
			: ""
	}
	${
		cove
			? `float x = clamp(vLm.x, uHalf, 1.0 - uHalf) * 0.5;
	vec3 b = texture(uLight, vec2(x, vLm.y)).rgb;
	float cv = texture(uLight, vec2(0.5 + x, vLm.y)).r;
	vec3 light = b * b * uBaseMax + cv * cv * uCoveMax * uCove;`
			: `vec3 b = texture(uLight, vLm).rgb;
	vec3 light = b * b * uBaseMax;`
	}
	vec4 m = uMat[vMat];
	vec3 alb = m.rgb;
	int role = int(m.a + 0.5);
	vec3 glow = uEmit[vMat];
	if (role == ${ROLE_LOGO}) {
		vec4 l = texture(uLogo, vUv);
		alb = mix(alb, lin(l.rgb), l.a);
	} else if (role == ${ROLE_FLECK}) {
		// Its fleck, its pile and its slow unevenness (see GRAIN: the card
		// lets go of what of it is too fine to see from here).
		vec2 q = vW.xy;
		float fine = texture(uGrain, q * ${FLECK_FINE.toFixed(3)}).a;
		float slow = texture(uGrain, q * ${FLECK_MID.toFixed(3)}).r;
		alb *= 0.74 + 0.34 * smoothstep(0.3, 0.85, fine) + 0.18 * slow;
	} else if (role == ${ROLE_PIC}) {
		vec4 l = ${soft ? "softPic()" : "texture(uPic, vUv)"};
		alb = mix(alb, lin(l.rgb), l.a);
	} else if (role == ${ROLE_SCREEN}) {
		vec4 l = texture(uPic, vUv);
		glow += lin(l.rgb) * l.a * ${SCREEN_GLOW.toFixed(2)};
	}${
		tile
			? ` else if (role == ${ROLE_TILE}) {
		// Its tiles, in the plane it is in (a floor, or a wall along x or
		// y), the grout between them - all of it let go to the grout's
		// share of it where it is too far off to see (it would only crawl).
		vec4 t = uTile[vMat];
		vec3 nrm = abs(normalize(cross(dFdx(vW), dFdy(vW))));
		vec2 q = (nrm.z > 0.7 ? vW.xy : nrm.x > nrm.y ? vW.yz : vW.xz) / t.a;
		vec2 px = fwidth(q);
		vec2 f = abs(fract(q) - 0.5);
		vec2 line = smoothstep(vec2(0.5 - ${GROUT.toFixed(3)}) - px, vec2(0.5 - ${GROUT.toFixed(3)}) + px, f);
		float near = clamp((0.4 - max(px.x, px.y)) / 0.25, 0.0, 1.0);
		float grout = mix(${(1 - (1 - 2 * GROUT) ** 2).toFixed(4)}, max(line.x, line.y), near);
		alb *= 1.0 + (hash(floor(q)) - 0.5) * ${(2 * TILE_VARY).toFixed(3)} * near;
		alb = mix(alb, t.rgb, grout);
	}`
			: ""
	}
	${floor ? `else if (role == ${ROLE_FLOOR}) { alb = floorColor(vW.xy); }` : ""}
	// (Nothing real is blacker than this, nor dyed so deep that it gives
	// back none of a color: a black chair, a black backdrop, a navy carpet
	// each still has a shape in the room's light.)
	alb = max(alb, vec3(${LEAST_ALBEDO.toFixed(3)}));
	vec3 c;
	if (role == ${ROLE_FLOOR}) {
		c = alb * light + glow;
	} else {
		${
			plain
				? "c = surfaceColor(vMat, alb) * light + glow;"
				: `Seen s = surfaceAt(vMat, alb, light);
		c = surfaceLit(s, alb, light) + glow;`
		}
	}
	${
		floor
			? `if (role == ${ROLE_FLOOR}) {
		vec4 s = floorShows(vec3(vW.xy, 0.0));
		c = mix(c, s.rgb, s.a);
	}`
			: ""
	}
	${outside ? `if (role == ${ROLE_OUTSIDE}) { c = outside(vW); }` : ""}
	if (role == ${ROLE_STRIP}) {
		c = uStrip * ${COVE_GLOW.toFixed(2)};
	}
	o = vec4(uBare > 0.5 ? min(c, vec3(60.0)) : tone(c), 1.0);
}`;

type Card = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	bufs: WebGLBuffer[];
	room: Room;
	style: RoomStyle;
	light: WebGLTexture;
	logo: WebGLTexture;
	logoOf?: PicCanvas;
	pic: WebGLTexture;
	picOf?: PicCanvas;
	patchOf?: PicCanvas;
	patchV?: number;
	// A polished floor's (see RoomFloor): the court's picture, the floor's
	// round it.
	court: WebGLTexture;
	courtOf?: PicCanvas;
	around: WebGLTexture;
	aroundOf?: PicCanvas;
	// What goes by outside, painted (see street.ts).
	street?: WebGLTexture;
	hall?: Hall;
	cut?: Cut;
	// The room all round, for what shines in it: drawn for this look, and
	// from where, the walls that is on.
	round?: Round;
	roundOf?: RoomLook;
	inside: Cut;
	mid: [number, number, number];
	lost: boolean;
};

const cards = new WeakMap<WebGL2RenderingContext, Card | null>();
const tones = new WeakMap<WebGL2RenderingContext, WebGLTexture>();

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

const roleOf = (style: RoomStyle, name: string) =>
	style.floor?.material === name
		? ROLE_FLOOR
		: style.logo?.includes(name)
			? ROLE_LOGO
			: style.fleck?.includes(name)
				? ROLE_FLECK
				: style.strip?.includes(name)
					? ROLE_STRIP
					: style.pic?.includes(name)
						? ROLE_PIC
						: style.screen?.includes(name)
							? ROLE_SCREEN
							: style.tile?.[name]
								? ROLE_TILE
								: style.outside?.of.includes(name)
									? ROLE_OUTSIDE
									: 0;

// The street outside a bus (see street.ts) on the card: carrying on round,
// its colors by how much of each point it covers, so that nothing dark is
// read from past its edges.
const STREET_ACROSS = 2048;
const STREET_ACROSS_PHONE = 1024;
const streetOn = (gl: WebGL2RenderingContext) => {
	const t = tex2d(gl);
	const pic = paintStreet(coarseHere() ? STREET_ACROSS_PHONE : STREET_ACROSS);
	if (pic) {
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pic);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		// (Seen mostly along the street, its fronts squeezed sideways: each
		// read as sharp as it is up and down.)
		const aniso = gl.getExtension("EXT_texture_filter_anisotropic");
		if (aniso) {
			gl.texParameterf(
				gl.TEXTURE_2D,
				aniso.TEXTURE_MAX_ANISOTROPY_EXT,
				Math.min(
					8,
					gl.getParameter(aniso.MAX_TEXTURE_MAX_ANISOTROPY_EXT) as number,
				),
			);
		}
		// (Read: its canvas let go of now, not when the page is next
		// cleared.)
		pic.width = 0;
		pic.height = 0;
	}
	return t;
};

// (Its program made while the card goes on drawing - nothing of the room
// drawn till it is: see paintRoomOn.)
const progSoon = (
	gl: WebGL2RenderingContext,
	data: RoomData,
	style: RoomStyle,
	plain: boolean,
) =>
	compileSoon(
		gl,
		vertOf(plain),
		fragOf(
			Math.max(1, data.room.materials.length),
			style.exposure ?? 0.35,
			!!style.floor,
			Object.keys(style.tile ?? {}).length > 0,
			!!style.cut,
			style.outside?.what,
			data.room.coveMax > 0,
			plain,
			!!style.soft,
		),
	);
// (Rooms drawn plainly or not whatever the step: for a test, a look at both.)
let plainRooms: boolean | undefined;
export const roomsPlain = (plain: boolean | undefined) => {
	plainRooms = plain;
};
const making = new WeakMap<
	WebGL2RenderingContext,
	{
		room: Room;
		style: RoomStyle;
		plain: boolean;
		made: () => Prog | null | undefined;
	}
>();

const boundsOf = ({ pos, unit }: Room): Cut => {
	const out: Cut = [
		Infinity,
		-Infinity,
		Infinity,
		-Infinity,
		Infinity,
		-Infinity,
	];
	for (let i = 0; i < pos.length; i++) {
		const k = i & 3;
		if (k < 3) {
			out[k * 2] = Math.min(out[k * 2]!, pos[i]! * unit);
			out[k * 2 + 1] = Math.max(out[k * 2 + 1]!, pos[i]! * unit);
		}
	}
	return out;
};
// (Its middle, over the heads of what stands in it.)
const MID_UP = 0.62;
const midOf = (c: Cut): [number, number, number] => [
	(c[0] + c[1]) / 2,
	(c[2] + c[3]) / 2,
	c[4] + (c[5] - c[4]) * MID_UP,
];

const start = (
	gl: WebGL2RenderingContext,
	room: Room,
	picture: PicSource,
	style: RoomStyle,
	prog: Prog,
	plain: boolean,
): Card | undefined => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const bufs: WebGLBuffer[] = [];
	const at = (
		name: string,
		b: WebGLBuffer,
		size: number,
		type: number,
		normalized: boolean,
		stride: number,
		offset: number,
	) => {
		const loc = gl.getAttribLocation(prog.p, name);
		if (loc >= 0) {
			gl.bindBuffer(gl.ARRAY_BUFFER, b);
			gl.enableVertexAttribArray(loc);
			gl.vertexAttribPointer(loc, size, type, normalized, stride, offset);
		}
	};
	const pos = buffer(gl, room.pos);
	const uv = buffer(gl, room.uv);
	const lm = buffer(gl, room.lm);
	bufs.push(pos, uv, lm);
	at("aPos", pos, 3, gl.SHORT, false, 8, 0);
	at("aMat", pos, 2, gl.UNSIGNED_BYTE, false, 8, 6);
	at("aUv", uv, 2, gl.UNSIGNED_SHORT, true, 4, 0);
	at("aLm", lm, 2, gl.UNSIGNED_SHORT, true, 4, 0);
	bufs.push(buffer(gl, room.index, gl.ELEMENT_ARRAY_BUFFER));
	gl.bindVertexArray(null);

	// Its light: as it was baked, no color taken out of it.
	const light = tex2d(gl);
	gl.bindTexture(gl.TEXTURE_2D, light);
	gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
	gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB, gl.RGB, gl.UNSIGNED_BYTE, picture);
	gl.pixelStorei(
		gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
		gl.BROWSER_DEFAULT_WEBGL,
	);

	const inside = style.inside?.(room.anchors) ?? boundsOf(room);
	const c: Card = {
		prog,
		vao,
		bufs,
		room,
		style,
		light,
		logo: tex2d(gl),
		pic: tex2d(gl),
		court: tex2d(gl),
		around: tex2d(gl),
		...(style.outside?.what === "road" ? { street: streetOn(gl) } : {}),
		...(style.floor ? { hall: style.floor.hall(room.anchors) } : {}),
		...(style.cut ? { cut: style.cut(room.anchors) } : {}),
		...(plain ? {} : { round: roundOn(gl) }),
		inside,
		mid: midOf(inside),
		lost: false,
	};
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		c.lost = true;
	});
	return c;
};

const stop = (gl: WebGL2RenderingContext, c: Card) => {
	if (c.lost) {
		return;
	}
	gl.deleteProgram(c.prog.p);
	gl.deleteVertexArray(c.vao);
	for (const b of c.bufs) {
		gl.deleteBuffer(b);
	}
	for (const t of [c.light, c.logo, c.pic, c.court, c.around]) {
		gl.deleteTexture(t);
	}
	if (c.street) {
		gl.deleteTexture(c.street);
	}
	if (c.round) {
		gl.deleteTexture(c.round.tex);
		gl.deleteFramebuffer(c.round.fb);
	}
};

// The table of colors, from its picture: once it is in.
const toneOf = (gl: WebGL2RenderingContext) => {
	const had = tones.get(gl);
	if (had) {
		return had;
	}
	const t = toneTexture(gl);
	if (t) {
		tones.set(gl, t);
	}
	return t;
};

// A picture put on the card if it is a new one, mipmapped: no finer than any
// frame here draws it, as the court itself is (see gpu/cardSize.ts) - the
// room is what the picture is of. (`whole`: at its own size, one with pieces
// put over it by where they are on it - see RoomLook.patch.)
const upload = (
	gl: WebGL2RenderingContext,
	t: WebGLTexture,
	pic: PicCanvas,
	whole = false,
) => {
	gl.bindTexture(gl.TEXTURE_2D, t);
	const put = (p: CardPic) => {
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, p);
	};
	try {
		if (whole) {
			put(pic);
			gl.generateMipmap(gl.TEXTURE_2D);
		} else {
			sendPicture(gl, t, pic, put, { plain: true, mips: true });
		}
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
	} catch {
		// (A picture from somewhere that won't have it read: none.)
	}
};

// A piece of its pictures put over them on the card (see RoomLook.patch):
// at each of the sizes the card keeps them at, made smaller here - not all
// of them made again by the card from the whole (on a phone, a frame's
// worth of its time, each time).
const PATCH_LEAST = 4;
const halves = new WeakMap<PicCanvas, PicCanvas[]>();
const patchOn = (
	gl: WebGL2RenderingContext,
	patch: NonNullable<RoomLook["patch"]>,
) => {
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	let chain = halves.get(patch.pic);
	if (!chain) {
		chain = [];
		halves.set(patch.pic, chain);
	}
	let src = patch.pic;
	for (let k = 0; ; k++) {
		gl.texSubImage2D(
			gl.TEXTURE_2D,
			k,
			patch.x >> k,
			patch.y >> k,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			src,
		);
		const w = src.width >> 1;
		const h = src.height >> 1;
		if (w < PATCH_LEAST || h < PATCH_LEAST) {
			return;
		}
		let half = chain[k];
		if (!half) {
			half = makeCanvas();
			half.width = w;
			half.height = h;
			chain[k] = half;
		}
		const g = pen2d(half);
		if (!g) {
			return;
		}
		g.imageSmoothingQuality = "high";
		g.drawImage(src, 0, 0, w, h);
		src = half;
	}
};

// THE ROOM ALL ROUND, from its middle, onto the card once a look: what the
// things in it that shine show of it (see surfaces.ts). All of it - its
// lamps, its walls in the team's colors - as it is, the light of it kept
// and not a picture of that.
const OPEN = 0.12;
// (What is left out of it for a while, or put over a picture of it, is no
// matter at that size.)
const seenAlike = (a: RoomLook, b: RoomLook) =>
	a === b ||
	(a.colors === b.colors &&
		a.cove === b.cove &&
		a.pic === b.pic &&
		(a.lights ?? 1) === (b.lights ?? 1));
const seenRound = (
	gl: WebGL2RenderingContext,
	c: Card,
	{ tex, fb }: Round,
	all: (m: Float32Array) => void,
) => {
	const was = gl.getParameter(gl.FRAMEBUFFER_BINDING);
	const deep = gl.createRenderbuffer();
	gl.bindRenderbuffer(gl.RENDERBUFFER, deep);
	gl.renderbufferStorage(
		gl.RENDERBUFFER,
		gl.DEPTH_COMPONENT16,
		ROUND_ACROSS,
		ROUND_ACROSS,
	);
	gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.DEPTH_ATTACHMENT,
		gl.RENDERBUFFER,
		deep,
	);
	gl.viewport(0, 0, ROUND_ACROSS, ROUND_ACROSS);
	gl.uniform1f(c.prog.u("uBare"), 1);
	gl.uniform1i(c.prog.u("uPart"), 0);
	gl.uniform1i(c.prog.u("uCutOn"), 0);
	const kept = gl.getParameter(gl.DEPTH_WRITEMASK);
	gl.depthMask(true);
	for (let k = 0; k < 6; k++) {
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_CUBE_MAP_POSITIVE_X + k,
			tex,
			0,
		);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
		all(faceMatrix(k, c.mid));
	}
	gl.depthMask(kept);
	gl.uniform1f(c.prog.u("uBare"), 0);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.DEPTH_ATTACHMENT,
		gl.RENDERBUFFER,
		null,
	);
	gl.bindFramebuffer(gl.FRAMEBUFFER, was);
	gl.deleteRenderbuffer(deep);
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, tex);
	gl.generateMipmap(gl.TEXTURE_CUBE_MAP);
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, null);
};

// THE ROOM ON THE CARD THE SCENE IS DRAWN ON (see gpu/scene.ts), first,
// into the picture W x H, with how near each point of it is - so the men
// drawn after go behind what is in front of them. False if it can't be yet.
// (`part`, a room with a polished floor's - see scene.ts Venue.court: its
// floor alone, first, the court's pictures on it and nothing kept of how
// near it is - what is laid over it after, and what shows in it under it,
// is all seen; then the rest of it, over that.)
export const paintRoomOn = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	data: RoomData,
	style: RoomStyle,
	look: RoomLook,
	W: number,
	H: number,
	part?: { floor: VenueFloor } | "rest",
	// (The scene's time, ms: what goes by outside.)
	t = 0,
): boolean => {
	let c = cards.get(gl);
	if (c === undefined || (c && (c.room !== data.room || c.style !== style))) {
		let soon = making.get(gl);
		if (!soon || soon.room !== data.room || soon.style !== style) {
			// (Below the top step - see detail.ts - for as long as it is up: a
			// phone's room costs what it did before anything in it shone.)
			const plain = plainRooms ?? detailNow() !== detailTop();
			soon = {
				room: data.room,
				style,
				plain,
				made: progSoon(gl, data, style, plain),
			};
			making.set(gl, soon);
		}
		const prog = soon.made();
		// (Its light too: gone from the page if another card has had it since.)
		const light = lightFrom(data.lightUrl).pic;
		if (prog === undefined || !light) {
			return false;
		}
		making.delete(gl);
		if (c) {
			stop(gl, c);
		}
		try {
			c = prog
				? (start(gl, data.room, light, style, prog, soon.plain) ?? null)
				: null;
		} catch {
			c = null;
		}
		cards.set(gl, c);
		letGoOfLight(data.lightUrl);
	}
	if (!c || c.lost) {
		return false;
	}
	const tone = toneOf(gl);
	if (!tone) {
		return false;
	}
	const { room } = c;
	const lights = look.lights ?? 1;
	gl.viewport(0, 0, W, H);
	gl.depthMask(true);
	if (part !== "rest") {
		gl.clearColor(0, 0, 0, 1);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
	}
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(part === undefined || part === "rest");
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.useProgram(c.prog.p);
	gl.uniform1f(c.prog.u("uUnit"), room.unit);
	gl.uniform1ui(c.prog.u("uHide"), (look.hide ?? 0) >>> 0);
	const partNow = part === undefined ? 0 : part === "rest" ? 2 : 1;
	gl.uniform1i(c.prog.u("uPart"), partNow);
	gl.uniform1i(
		c.prog.u("uFloor"),
		style.floor ? room.materials.indexOf(style.floor.material) : -1,
	);
	gl.uniform1f(c.prog.u("uBaseMax"), room.baseMax * lights);
	gl.uniform1f(c.prog.u("uCoveMax"), room.coveMax);
	gl.uniform1f(c.prog.u("uHalf"), 0.5 / room.lmSize);
	gl.uniform3fv(c.prog.u("uCove"), coveLight(look.cove));
	gl.uniform3fv(c.prog.u("uStrip"), linear(look.cove));
	let cutOn = 0;
	if (c.cut) {
		const [x0, x1, y0, y1, z0, z1] = c.cut;
		const { x, y, z } = cam.pos;
		cutOn = x < x0 || x > x1 || y < y0 || y > y1 || z < z0 || z > z1 ? 1 : 0;
		gl.uniform1i(c.prog.u("uCutOn"), cutOn);
		gl.uniform3f(c.prog.u("uCutLo"), x0, y0, z0);
		gl.uniform3f(c.prog.u("uCutHi"), x1, y1, z1);
		gl.uniform3f(c.prog.u("uCutEye"), x, y, z);
	}
	if (style.outside) {
		gl.uniform1f(c.prog.u("uTime"), t / 1000);
		gl.uniform3f(c.prog.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
		if (c.street) {
			// (Where a room with a floor of its own has its court.)
			gl.activeTexture(gl.TEXTURE4);
			gl.bindTexture(gl.TEXTURE_2D, c.street);
			gl.uniform1i(c.prog.u("uStreet"), 4);
		}
	}
	const n = room.materials.length;
	const mat = new Float32Array(Math.max(1, n) * 4);
	const emit = new Float32Array(Math.max(1, n) * 3);
	const tile = new Float32Array(Math.max(1, n) * 4);
	room.materials.forEach((name, i) => {
		const t = style.tile?.[name];
		if (t) {
			tile.set([...linear(t[1]), t[0]], i * 4);
		}
		mat.set(
			linear(look.colors[name] ?? style.albedo[name] ?? "#808080"),
			i * 4,
		);
		mat[i * 4 + 3] = roleOf(style, name);
		const e = style.emit?.[name];
		if (e) {
			const [r, g, b] = linear(e[0]);
			const k = e[1] * (style.lamps?.includes(name) ? lights : 1);
			emit.set([r * k, g * k, b * k], i * 3);
		}
	});
	gl.uniform4fv(c.prog.u("uMat"), mat);
	gl.uniform3fv(c.prog.u("uEmit"), emit);
	if (style.tile) {
		gl.uniform4fv(c.prog.u("uTile"), tile);
	}
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, tone);
	gl.uniform1i(c.prog.u("uTone"), 0);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, c.light);
	gl.uniform1i(c.prog.u("uLight"), 1);
	gl.activeTexture(gl.TEXTURE2);
	if (look.logo && c.logoOf !== look.logo) {
		c.logoOf = look.logo;
		upload(gl, c.logo, look.logo);
	}
	gl.bindTexture(gl.TEXTURE_2D, c.logo);
	gl.uniform1i(c.prog.u("uLogo"), 2);
	gl.activeTexture(gl.TEXTURE3);
	const patch = look.patch;
	// (Or as it was again, what was put over it gone.)
	if (look.pic && (c.picOf !== look.pic || (c.patchOf && !patch))) {
		c.picOf = look.pic;
		c.patchOf = undefined;
		upload(gl, c.pic, look.pic, !!patch || !!look.patchLater);
	}
	if (patch && look.pic && (c.patchOf !== patch.pic || c.patchV !== patch.v)) {
		c.patchOf = patch.pic;
		c.patchV = patch.v;
		gl.bindTexture(gl.TEXTURE_2D, c.pic);
		try {
			patchOn(gl, patch);
		} catch {
			// (As for the rest of them - see upload.)
		}
	}
	gl.bindTexture(gl.TEXTURE_2D, c.pic);
	gl.uniform1i(c.prog.u("uPic"), 3);
	if (style.soft) {
		tellSoft(gl, c.prog, cam, W);
	}
	const floor = style.floor;
	if (floor && c.hall && part !== undefined && part !== "rest") {
		const { court, around, apron } = part.floor;
		gl.activeTexture(gl.TEXTURE4);
		if (court && c.courtOf !== court.canvas) {
			c.courtOf = court.canvas;
			upload(gl, c.court, court.canvas);
		}
		gl.bindTexture(gl.TEXTURE_2D, c.court);
		gl.uniform1i(c.prog.u("uCourt"), 4);
		gl.activeTexture(gl.TEXTURE5);
		if (around && c.aroundOf !== around.canvas) {
			c.aroundOf = around.canvas;
			upload(gl, c.around, around.canvas);
		}
		gl.bindTexture(gl.TEXTURE_2D, c.around);
		gl.uniform1i(c.prog.u("uAround"), 5);
		gl.uniform4f(
			c.prog.u("uCourtAt"),
			court?.x ?? 0,
			court?.y ?? 0,
			court?.w ?? 0,
			court?.h ?? 0,
		);
		const r = around?.rect;
		gl.uniform4f(
			c.prog.u("uAroundAt"),
			r?.x0 ?? 0,
			r?.y0 ?? 0,
			r ? r.x1 - r.x0 : 0,
			r ? r.y1 - r.y0 : 0,
		);
		gl.uniform3fv(c.prog.u("uApron"), linear(apron));
		gl.uniform3f(c.prog.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
		const { box, lamps, pad, windows, posts } = c.hall;
		gl.uniform3f(c.prog.u("uPosts"), ...posts);
		gl.uniform4f(c.prog.u("uHall"), ...box);
		gl.uniform4f(c.prog.u("uLampAt"), lamps.x, lamps.y, lamps.dx, lamps.dy);
		gl.uniform4f(c.prog.u("uLampOf"), lamps.hx, lamps.hy, lamps.z, 0);
		gl.uniform2f(c.prog.u("uLampN"), lamps.nx, lamps.ny);
		gl.uniform3f(c.prog.u("uBands"), pad, windows[0], windows[1]);
		// (What is on the walls and the roof: their own light and, as much
		// again, the windows'.)
		const lit = (name: string, light: number) =>
			linear(look.colors[name] ?? style.albedo[name] ?? "#808080").map(
				(v) => v * light * (0.5 + 0.5 * lights),
			);
		const glow = (name: string, k: number) => {
			const e = style.emit?.[name];
			return e ? linear(e[0]).map((v) => v * e[1] * k) : [0, 0, 0];
		};
		gl.uniform3fv(c.prog.u("uPadC"), lit(floor.pad, floor.wallLight));
		gl.uniform3fv(c.prog.u("uWallC"), lit(floor.wall, floor.wallLight));
		gl.uniform3fv(c.prog.u("uRoofC"), lit(floor.roof, floor.roofLight));
		gl.uniform3fv(c.prog.u("uWinC"), glow(floor.window, 1));
		gl.uniform3fv(c.prog.u("uLampC"), glow(floor.lamp, lights));
		gl.uniform2f(c.prog.u("uGloss"), floor.gloss, floor.rough);
	}
	gl.uniform1uiv(c.prog.u("uPictures"), room.pictures);
	const { x: ex, y: ey, z: ez } = cam.pos;
	const surfaces = {
		names: room.materials,
		surface: style.surface,
		inside: c.inside,
		mid: c.mid,
		open: room.baseMax * lights * OPEN,
	};
	gl.bindVertexArray(c.vao);
	const wide = room.index instanceof Uint32Array;
	const all = (m: Float32Array) => {
		gl.uniformMatrix4fv(c.prog.u("uM"), false, m);
		for (const [first, count] of lotsIn(room.lots, m, look.hide)) {
			gl.drawElements(
				gl.TRIANGLES,
				count,
				wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT,
				first * (wide ? 4 : 2),
			);
		}
	};
	if (c.round && (!c.roundOf || !seenAlike(c.roundOf, look))) {
		c.roundOf = look;
		tellSurfaces(gl, c.prog, { ...surfaces, eye: c.mid, round: undefined });
		seenRound(gl, c, c.round, all);
		gl.viewport(0, 0, W, H);
		gl.uniform1i(c.prog.u("uCutOn"), cutOn);
		gl.uniform1i(c.prog.u("uPart"), partNow);
	}
	tellSurfaces(gl, c.prog, {
		...surfaces,
		eye: [ex, ey, ez],
		round: c.round?.tex,
	});
	all(bowlMatrix(cam));
	gl.bindVertexArray(null);
	for (const unit of [GRAIN_UNIT, GRAIN_UNIT + 1]) {
		gl.activeTexture(gl.TEXTURE0 + unit);
		gl.bindTexture(gl.TEXTURE_2D, null);
		gl.bindTexture(gl.TEXTURE_CUBE_MAP, null);
	}
	gl.activeTexture(gl.TEXTURE0);
	gl.depthMask(true);
	return true;
};
