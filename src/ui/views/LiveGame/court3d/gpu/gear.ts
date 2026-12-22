import { CAM_WRIST_R, camPoint, cameraDown } from "../cameraHold.ts";
import { nearInSight } from "../bowlChunks.ts";
import { COURT_W } from "../geometry.ts";
import { type Lamps, LIT_FLOATS, litBy } from "../lamps.ts";
import { REAL_CLOTH, REAL_FOAM, REAL_LEATHER, REAL_LIT } from "../meshGl.ts";
import type { PlayerState } from "../evaluate.ts";
import type { V3 } from "../poses.ts";
import { compileSoon, type Prog } from "./gl.ts";

// THE PHOTOGRAPHERS' GEAR, BUILT IN BLENDER (see tools/court3d-arena/
// gear.py), ON THE GRAPHICS CARD: the camera in each one's hands (a pro
// body, its 70-200 black or white, its hood on) - up to his eye as he
// shoots, rested on his knee between shots, as his hands have it (see
// cameraHold.ts); and what each keeps on the floor behind him along the
// baseline (his bag, a second body, the big white 400 on its foot, a
// laptop). There among the men as they are, each point as near the camera
// as it is; lit by the building's lights as the men are (see meshGl.ts
// realLit), each point with as much of the light from all round it as the
// rest of the piece leaves it (baked by Cycles) - and what stands on the
// floor with its shade on the floor round it. (In place of the camera the
// sprite's sculptor makes in his hands, where this is drawn - see
// scene.ts readied.)
//
// The file, little-endian:
//   header: "GEAR", version, pieces, points, indices (u32 each); feet a
//     unit of position (f32)
//   each piece: its name (16 bytes), its first index and how many, its
//     floor's first index and how many (u32 each); where the right hand
//     grips it, the left cradles it, the eye is to it (3 f32 each)
//   points: x, y, z (i16 each, in units), its material (u8: GEAR_MATERIALS,
//     255 the floor round it), its light (u8: how much of it is left it -
//     the floor's, how dark it is there); its normal (i8 x 3) and a pad
//   indices: u16, padded to 4
//
// And from the same program, the same way, what the men on the bench pick
// up (tools/court3d-arena/held.py, its own file): a squeeze bottle brought
// up to drink from, a towel - each in his hand as his hand has it (see
// benchHeld.ts); its body or the towel in his team's color. And what a man
// holds up in both hands to look at (see inHands.ts): his phone, his cards.

// The materials, by number (as gear.py's MATS has them - and held.py's,
// the same and four more).
export const GEAR_MATERIALS = [
	"body",
	"rubber",
	"lensBlack",
	"lensWhite",
	"metal",
	"glass",
	"screen",
	"hoodIn",
	"nylon",
	"webbing",
	"zip",
	"alu",
	"keys",
	"glow",
	"floor",
	"own",
	"ownHard",
	"white",
	"cardBack",
] as const;
type GearMaterial = (typeof GEAR_MATERIALS)[number];
const N = GEAR_MATERIALS.length;
// Each one's color (sRGB) and how the building's lights take to it (see
// meshGl.ts realLit: leather shines, cloth hardly).
const ALBEDO: Record<GearMaterial, [string, number]> = {
	body: ["#26272b", REAL_LEATHER],
	rubber: ["#161719", REAL_FOAM],
	lensBlack: ["#202124", REAL_LEATHER],
	lensWhite: ["#e2e0d8", REAL_LEATHER],
	metal: ["#a3a6ad", REAL_LEATHER],
	glass: ["#10192b", REAL_LEATHER],
	screen: ["#0b0c0f", REAL_LEATHER],
	hoodIn: ["#0a0a0b", REAL_CLOTH],
	nylon: ["#2a2b30", REAL_CLOTH],
	webbing: ["#34353b", REAL_CLOTH],
	zip: ["#6a6c71", REAL_LEATHER],
	alu: ["#b9bbbf", REAL_LEATHER],
	keys: ["#18191c", REAL_FOAM],
	glow: ["#6d8fbe", -1],
	floor: ["#000000", REAL_CLOTH],
	// (Each one's color its own - see OWN.)
	own: ["#808080", REAL_CLOTH],
	ownHard: ["#808080", REAL_LEATHER],
	white: ["#e8e8e4", REAL_LEATHER],
	cardBack: ["#2f4f9a", REAL_LEATHER],
};
// The materials colored as each one is (its team's), from its numbers
// (see PER_ONE): these two.
const OWN = GEAR_MATERIALS.indexOf("own");
// The floor round a piece: how dark the most of its shade is there.
const SHADE_A = 0.55;

export type GearPiece = {
	name: string;
	first: number;
	count: number;
	floorFirst: number;
	floorCount: number;
	grip: V3;
	cradle: V3;
	eye: V3;
};
export type Gear = {
	unit: number;
	pieces: GearPiece[];
	// x, y, z (i16) - material, light (u8) - normal (i8 x 3), a pad: 12
	// bytes a point.
	points: ArrayBuffer;
	index: Uint16Array;
};

export const parseGear = (buf: ArrayBuffer): Gear => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "GEAR" || dv.getUint32(4, true) !== 1) {
		throw new Error("not gear");
	}
	const n = dv.getUint32(8, true);
	const points = dv.getUint32(12, true);
	const indices = dv.getUint32(16, true);
	const unit = dv.getFloat32(20, true);
	let at = 24;
	const pieces: GearPiece[] = [];
	const v3 = (o: number): V3 => ({
		f: dv.getFloat32(o, true),
		s: dv.getFloat32(o + 4, true),
		u: dv.getFloat32(o + 8, true),
	});
	for (let i = 0; i < n; i++) {
		let name = "";
		for (let k = 0; k < 16; k++) {
			const c = dv.getUint8(at + k);
			if (c === 0) {
				break;
			}
			name += String.fromCharCode(c);
		}
		pieces.push({
			name,
			first: dv.getUint32(at + 16, true),
			count: dv.getUint32(at + 20, true),
			floorFirst: dv.getUint32(at + 24, true),
			floorCount: dv.getUint32(at + 28, true),
			grip: v3(at + 32),
			cradle: v3(at + 44),
			eye: v3(at + 56),
		});
		at += 68;
	}
	const pts = buf.slice(at, at + points * 12);
	at += points * 12;
	const index = new Uint16Array(buf.slice(at, at + indices * 2));
	return { unit, pieces, points: pts, index };
};

// Several files as one: each one's points and indices after the last's, its
// pieces where they are then. (One unit to a foot in them all.)
export const mergeGear = (gears: readonly Gear[]): Gear => {
	if (gears.length === 1) {
		return gears[0]!;
	}
	const unit = gears[0]!.unit;
	let points = 0;
	let indices = 0;
	for (const g of gears) {
		if (g.unit !== unit) {
			throw new Error("gear in other units");
		}
		points += g.points.byteLength / 12;
		indices += g.index.length;
	}
	if (points > 65536) {
		throw new Error("too much gear");
	}
	const pts = new Uint8Array(points * 12);
	const index = new Uint16Array(indices);
	const pieces: GearPiece[] = [];
	let p0 = 0;
	let i0 = 0;
	for (const g of gears) {
		pts.set(new Uint8Array(g.points), p0 * 12);
		for (let k = 0; k < g.index.length; k++) {
			index[i0 + k] = g.index[k]! + p0;
		}
		for (const pc of g.pieces) {
			pieces.push({
				...pc,
				first: pc.first + i0,
				floorFirst: pc.floorFirst + i0,
			});
		}
		p0 += g.points.byteLength / 12;
		i0 += g.index.length;
	}
	return { unit, pieces, points: pts.buffer, index };
};

// The files, each fetched once a visit (bump v when its tool's export is run
// again: the browser keeps the old one otherwise): the photographers' gear
// first - without it none of it is drawn (their cameras are the sculptor's
// then) - and what the bench picks up, if it comes.
const FILES = [
	{ name: "gear", v: 2 },
	{ name: "held", v: 6 },
] as const;
const files: { loading?: boolean; loaded?: Gear; failed?: number }[] =
	FILES.map(() => ({}));
const RETRY_MS = 30_000;
const load = () => {
	FILES.forEach((file, k) => {
		const f = files[k]!;
		if (
			f.loaded ||
			f.loading ||
			(f.failed !== undefined && performance.now() - f.failed < RETRY_MS)
		) {
			return;
		}
		f.loading = true;
		void (async () => {
			try {
				const r = await fetch(`/img/arena/${file.name}.bin?v=${file.v}`);
				if (!r.ok) {
					throw new Error("none");
				}
				f.loaded = parseGear(await r.arrayBuffer());
			} catch {
				f.failed = performance.now();
			}
			f.loading = false;
		})();
	});
};
// All of it in that can be, or undefined while any is on its way (or the
// photographers' is not in). (Put together once.)
let merged: Gear | undefined;
const loadedGear = (): Gear | undefined => {
	if (merged) {
		return merged;
	}
	load();
	if (
		!files[0]!.loaded ||
		files.some((f) => !f.loaded && f.failed === undefined)
	) {
		return undefined;
	}
	try {
		merged = mergeGear(files.flatMap((f) => (f.loaded ? [f.loaded] : [])));
	} catch {
		merged = files[0]!.loaded;
	}
	return merged;
};

// ---- where each piece is ------------------------------------------------------

// One piece where it is: where its man stands (or it does) and which way
// he faces (x, y, z, yaw - as a man's: see heads3d.ts), its middle in his
// frame and its own forward and up there - sixteen numbers; its own color
// (red, green, blue, 0 to 1: see OWN) the fourth of each of the last three
// fours.
export const PER_ONE = 16;
export type GearOne = { piece: string; at: Float32Array };

// THE CAMERA IN HIS HANDS: its grip in his right hand, its lens tipped down
// as far as he has it (up to his eye, level; rested on his knee, a little
// down; hung from his hand, well down - see cameraHold.ts), the way he
// faces. `q`: how much it is up and rested, as his pose has it; `wrist`
// his right wrist (his frame, his skeleton as posed).
export const heldAt = (
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw">,
	wrist: V3,
	q: { camera: number; cameraLap: number },
	out: Float32Array,
	o = 0,
) => {
	const down = cameraDown(q.camera, q.cameraLap);
	const off = camPoint({ f: 0, s: 0, u: 0 }, down, CAM_WRIST_R);
	const a = (down * Math.PI) / 180;
	const c = Math.cos(a);
	const sn = Math.sin(a);
	out[o] = st.x;
	out[o + 1] = st.y;
	out[o + 2] = st.z;
	out[o + 3] = st.yaw;
	out[o + 4] = wrist.f - off.f;
	out[o + 5] = wrist.s - off.s;
	out[o + 6] = wrist.u - off.u;
	out[o + 7] = 0;
	out[o + 8] = c;
	out[o + 9] = 0;
	out[o + 10] = -sn;
	out[o + 11] = 0;
	out[o + 12] = sn;
	out[o + 13] = 0;
	out[o + 14] = c;
	out[o + 15] = 0;
};

// WHAT EACH PHOTOGRAPHER KEEPS ON THE FLOOR, behind him in his box along the
// baseline (see arena.ts drawPhotoBoxes): his bag laid down along it, or
// the big white stood on its foot, or a laptop open toward him; and some a
// second body laid beside him. The same each time for the same man in the
// same place. `at` where he kneels (the left end's: x under COURT_W / 2);
// `k` as for heldPiece, his.
const BEHIND = { bag: 2.55, big: 1.6, laptop: 1.8, wide: 0.75 };
// (Each piece as fine as it shows: up close, or "Lo" from across the floor
// - `k` pixels to a foot where he is.)
const FINE_K = 26;
export const floorGearOf = (
	pid: number,
	at: { x: number; y: number },
	k: number | undefined,
) => {
	// (From across the floor, or he is out of the picture: each made
	// lighter.)
	const lo = k === undefined || k < FINE_K ? "Lo" : "";
	const r = rngOf(pid * 7919 + Math.round(at.y * 10));
	const left = at.x < COURT_W / 2;
	const back = left ? -1 : 1;
	// (He faces down the floor; across it, either way along the baseline.)
	const face = left ? 0 : Math.PI;
	const out: { piece: string; x: number; y: number; yaw: number }[] = [];
	const pick = r();
	const put = (piece: string, d: number, dy: number, yaw: number) =>
		out.push({ piece: piece + lo, x: at.x + back * d, y: at.y + dy, yaw });
	if (pick < 0.5) {
		put(
			"bag",
			BEHIND.bag,
			(r() - 0.5) * 0.4,
			Math.PI / 2 + (r() < 0.5 ? 0 : Math.PI) + (r() - 0.5) * 0.25,
		);
	} else if (pick < 0.72) {
		put(
			"floorBig",
			BEHIND.big,
			(r() - 0.5) * 0.3,
			Math.PI / 2 + (r() < 0.5 ? 0 : Math.PI) + (r() - 0.5) * 0.3,
		);
	} else if (pick < 0.86) {
		put("laptop", BEHIND.laptop, (r() - 0.5) * 0.4, face + (r() - 0.5) * 0.3);
	}
	if (r() < 0.45) {
		const side = r() < 0.5 ? -1 : 1;
		put("floorWide", BEHIND.wide, side * 0.95, face + side * (0.4 + r() * 0.5));
	}
	return out;
};
const rngOf = (seed: number) => {
	let s = (Math.abs(Math.floor(seed)) % 2147483646) + 1;
	return () => {
		s = (s * 16807) % 2147483647;
		return (s - 1) / 2147483646;
	};
};

// ---- on the card ---------------------------------------------------------------

const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec2 aMa;
in vec3 aNor;
in vec4 iAt;
in vec4 iO;
in vec4 iX;
in vec4 iZ;
uniform mat4 uM;
uniform float uUnit;
uniform float uLift;
out vec3 vN;
out vec3 vW;
out float vLight;
flat out int vMat;
flat out vec3 vOwn;
void main() {
	vec3 p = aPos * uUnit;
	vec3 X = iX.xyz;
	vec3 Z = iZ.xyz;
	vec3 Y = cross(Z, X);
	vec3 q = iO.xyz + X * p.x + Y * p.y + Z * p.z;
	vec3 n = X * aNor.x + Y * aNor.y + Z * aNor.z;
	float c = cos(iAt.w);
	float s = sin(iAt.w);
	vec3 w = vec3(iAt.x + q.x * c + q.y * s, iAt.y + q.x * s - q.y * c, iAt.z + q.z + uLift);
	vN = vec3(n.x * c + n.y * s, n.x * s - n.y * c, n.z);
	vW = w;
	vLight = aMa.y / 255.0;
	vMat = int(aMa.x + 0.5);
	vOwn = vec3(iO.w, iX.w, iZ.w);
	gl_Position = uM * vec4(w, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vW;
in float vLight;
flat in int vMat;
flat in vec3 vOwn;
uniform vec3 uAlb[${N}];
uniform int uKind[${N}];
uniform vec3 uToward;
uniform vec3 uRight;
uniform vec3 uTint;
uniform vec3 uEye;
uniform int uFloor;
out vec4 oCol;
${REAL_LIT}
void main() {
	if (uFloor == 1) {
		// (The floor round it: its shade, see-through.)
		oCol = vec4(0.0, 0.0, 0.0, vLight * ${SHADE_A.toFixed(2)});
		return;
	}
	vec3 a = vMat == ${OWN} || vMat == ${OWN + 1} ? vOwn : uAlb[vMat];
	int kind = uKind[vMat];
	vec3 c;
	if (kind < 0) {
		// (A screen: its own light.)
		c = a;
	} else {
		// (Its side the camera sees: a face seen from behind - a towel's
		// inside, a card's - lit as the side of it toward the camera.)
		vec3 n = normalize(vN);
		if (dot(n, uEye - vW) < 0.0) {
			n = -n;
		}
		c = realLit(
			a * 255.0,
			n,
			uToward,
			uRight,
			vec3(0.0, 0.0, 1.0),
			kind,
			vec2(vLight, mix(1.0, vLight, 0.5))
		) / 255.0;
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;
const LIT = new Float32Array(LIT_FLOATS);
const LOCS = ["aPos", "aMa", "aNor", "iAt", "iO", "iX", "iZ"];

export type GearGl = {
	prog: Prog;
	gear: Gear;
	pts: WebGLBuffer;
	idx: WebGLBuffer;
	inst: WebGLBuffer;
	// A vertex array for each place in `inst` a run of one piece begins at
	// (see vaoAt).
	at: Map<number, WebGLVertexArrayObject>;
	// Room for so many on the card at once; where they are put together
	// for it each frame.
	room: number;
	data: Float32Array;
	byName: Map<string, GearPiece>;
	alb: Float32Array;
	kind: Int32Array;
	lost: boolean;
};

// (Each the first time: a run of them drawn from its own place by binding
// its array - not each of the four columns pointed there again, as on a
// phone's card each costs more than the faces it draws.)
const vaoAt = (
	gl: WebGL2RenderingContext,
	g: Pick<GearGl, "pts" | "idx" | "inst" | "at">,
	first: number,
): WebGLVertexArrayObject => {
	let vao = g.at.get(first);
	if (vao) {
		return vao;
	}
	vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	gl.bindBuffer(gl.ARRAY_BUFFER, g.pts);
	gl.enableVertexAttribArray(0);
	gl.vertexAttribPointer(0, 3, gl.SHORT, false, 12, 0);
	gl.enableVertexAttribArray(1);
	gl.vertexAttribPointer(1, 2, gl.UNSIGNED_BYTE, false, 12, 6);
	gl.enableVertexAttribArray(2);
	gl.vertexAttribPointer(2, 3, gl.BYTE, true, 12, 8);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, g.idx);
	gl.bindBuffer(gl.ARRAY_BUFFER, g.inst);
	for (let k = 0; k < 4; k++) {
		gl.enableVertexAttribArray(3 + k);
		gl.vertexAttribPointer(
			3 + k,
			4,
			gl.FLOAT,
			false,
			PER_ONE * 4,
			first * PER_ONE * 4 + k * 16,
		);
		gl.vertexAttribDivisor(3 + k, 1);
	}
	g.at.set(first, vao);
	return vao;
};

const start = (gl: WebGL2RenderingContext, gear: Gear, prog: Prog): GearGl => {
	const pts = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, pts);
	gl.bufferData(gl.ARRAY_BUFFER, gear.points, gl.STATIC_DRAW);
	const idx = gl.createBuffer();
	// (Bound to the card's elements only in a vertex array: see vaoAt.)
	gl.bindVertexArray(null);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, idx);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, gear.index, gl.STATIC_DRAW);
	const inst = gl.createBuffer();
	// (A camera in each photographer's hands, two things at most on the
	// floor behind each: 20 of them, and the pre-game show's; and what the
	// men on the bench have in their hands.)
	const room = 112;
	gl.bindBuffer(gl.ARRAY_BUFFER, inst);
	gl.bufferData(gl.ARRAY_BUFFER, room * PER_ONE * 4, gl.DYNAMIC_DRAW);
	const alb = new Float32Array(N * 3);
	const kind = new Int32Array(N);
	GEAR_MATERIALS.forEach((m, i) => {
		const [hex, k] = ALBEDO[m];
		for (let j = 0; j < 3; j++) {
			alb[i * 3 + j] =
				Number.parseInt(hex.slice(1 + j * 2, 3 + j * 2), 16) / 255;
		}
		kind[i] = k;
	});
	const g: GearGl = {
		prog,
		gear,
		pts,
		idx,
		inst,
		at: new Map(),
		room,
		data: new Float32Array(room * PER_ONE),
		byName: new Map(gear.pieces.map((p) => [p.name, p])),
		alb,
		kind,
		lost: false,
	};
	gl.canvas.addEventListener?.("webglcontextlost", () => {
		g.lost = true;
	});
	return g;
};

// Each card's: the program (made while the card goes on drawing - see
// gl.ts compileSoon), then the gear sent over (in a frame of its own).
const cards = new WeakMap<
	WebGL2RenderingContext,
	{ prog: () => Prog | null | undefined; g?: GearGl | null }
>();

// The gear ready to be drawn on this card, or not yet (fetched the first
// time it is asked for; undefined meanwhile, or where it can't be).
export const gearReady = (gl: WebGL2RenderingContext): GearGl | undefined => {
	let c = cards.get(gl);
	if (!c) {
		c = { prog: compileSoon(gl, VERT, FRAG, LOCS) };
		cards.set(gl, c);
	}
	if (c.g === undefined) {
		const gear = loadedGear();
		if (!gear) {
			return undefined;
		}
		const prog = c.prog();
		if (prog === undefined) {
			return undefined;
		}
		try {
			c.g = prog ? start(gl, gear, prog) : null;
		} catch {
			c.g = null;
		}
		// (Drawn from the next frame on, not in the one that sent it.)
		return undefined;
	}
	return c.g && !c.g.lost ? c.g : undefined;
};

// (How far a piece may be from where its man stands, or it does, and how
// high: held out, on his way up.)
const REACH = 5;
const TALL = 11;
// DRAWN: the floor round what stands on it first (see-through, over the
// floor), then all of it solid, written so the men drawn after go behind
// what is in front of them. `ones` each piece where it is; `toward` the way
// to the camera across the floor, `right` the camera's right (the world's);
// `tint` a room's light on it (see scene.ts Venue.tint); `eye` where the
// camera is; `lamps` that room's own, if it has them (see lamps.ts) - as
// they are in the middle of all that is drawn.
export const gearDraw = (
	gl: WebGL2RenderingContext,
	g: GearGl,
	m: Float32Array,
	ones: readonly GearOne[],
	toward: readonly [number, number, number],
	right: readonly [number, number, number],
	tint: readonly number[],
	eye: { x: number; y: number; z: number },
	lamps?: Lamps,
) => {
	if (ones.length === 0) {
		return;
	}
	// (Each piece's together, as many of them as there are, in one go.)
	const groups = new Map<GearPiece, GearOne[]>();
	for (const one of ones) {
		const p = g.byName.get(one.piece);
		// (None at the end of the floor out of the camera's sight.)
		const { at } = one;
		if (!p || !nearInSight(m, at[0]!, at[1]!, at[2]!, REACH, 1, TALL)) {
			continue;
		}
		const list = groups.get(p) ?? [];
		list.push(one);
		groups.set(p, list);
	}
	if (groups.size === 0) {
		return;
	}
	const n = Math.min(g.room, ones.length);
	const { data } = g;
	const spans: { p: GearPiece; first: number; n: number }[] = [];
	let at = 0;
	const mid = { x: 0, y: 0, z: 0 };
	for (const [p, list] of groups) {
		const first = at;
		for (const one of list) {
			if (at >= n) {
				break;
			}
			data.set(one.at, at * PER_ONE);
			mid.x += one.at[0]!;
			mid.y += one.at[1]!;
			mid.z += one.at[2]!;
			at += 1;
		}
		if (at > first) {
			spans.push({ p, first, n: at - first });
		}
	}
	const { prog } = g;
	const u = prog.u;
	gl.useProgram(prog.p);
	gl.bindBuffer(gl.ARRAY_BUFFER, g.inst);
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, data, 0, at * PER_ONE);
	gl.uniformMatrix4fv(u("uM"), false, m);
	gl.uniform1f(u("uUnit"), g.gear.unit);
	gl.uniform3fv(u("uAlb"), g.alb);
	gl.uniform1iv(u("uKind"), g.kind);
	gl.uniform3f(u("uToward"), toward[0], toward[1], toward[2]);
	gl.uniform3f(u("uRight"), right[0], right[1], right[2]);
	mid.x /= at;
	mid.y /= at;
	mid.z /= at;
	gl.uniform4fv(u("uLamps"), litBy(lamps, mid, toward, right, LIT));
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform3f(u("uEye"), eye.x, eye.y, eye.z);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.CULL_FACE);
	let bound: WebGLVertexArrayObject | undefined;
	const point = (first: number) => {
		const vao = vaoAt(gl, g, first);
		if (vao !== bound) {
			gl.bindVertexArray(vao);
			bound = vao;
		}
	};
	// The floor round each: its shade, laid on the floor (lifted a hair off
	// it), not written.
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.depthMask(false);
	gl.uniform1i(u("uFloor"), 1);
	gl.uniform1f(u("uLift"), 0.02);
	for (const s of spans) {
		if (s.p.floorCount > 0) {
			point(s.first);
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				s.p.floorCount,
				gl.UNSIGNED_SHORT,
				s.p.floorFirst * 2,
				s.n,
			);
		}
	}
	gl.disable(gl.BLEND);
	gl.depthMask(true);
	gl.uniform1i(u("uFloor"), 0);
	gl.uniform1f(u("uLift"), 0);
	// (The other way round: the last one's array still bound.)
	for (let i = spans.length - 1; i >= 0; i--) {
		const s = spans[i]!;
		point(s.first);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			s.p.count,
			gl.UNSIGNED_SHORT,
			s.p.first * 2,
			s.n,
		);
	}
	gl.bindVertexArray(null);
};

// (The photographers: see crew.ts crewFor, their pids -21 on down.)
export const isPhotographer = (pid: number): boolean => pid <= -21 && pid > -41;

// His camera: its lens white or black (the same for the same man), as fine
// as it shows (`k`: pixels to a foot where he is - its lens a foot long).
export const heldPiece = (pid: number, k: number): string => {
	const white = ((Math.abs(pid) * 2654435761) >>> 0) % 100 < 45;
	return `${white ? "camWhite" : "camBlack"}${k >= FINE_K ? "" : "Lo"}`;
};
