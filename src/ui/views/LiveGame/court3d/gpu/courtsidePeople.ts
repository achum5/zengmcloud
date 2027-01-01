import { loadSource, type PicSource, sourceDecoded } from "../canvases.ts";
import { nearInSight } from "../bowlChunks.ts";
import {
	type Among,
	BODIES,
	breathOf,
	breathTo,
	COLORS,
	type Doing,
	doingFor,
	FRAMES,
	HEADS,
	peopleDo,
	type Person,
} from "../courtsidePeople.ts";
import { leanNow } from "../detail.ts";
import { seenPx } from "../resolution.ts";
import { coarseHere } from "../here.ts";
import type { Pt3 } from "../geometry.ts";
import { KEEP_MS, letGoOf, unusedFor } from "../letGo.ts";
import { sliced, type Sliced } from "../slices.ts";
import { TONE_N } from "../toneTable.ts";
import { fetchedAgain, sendPicture } from "./cardSize.ts";
import { buffer, compileSoon, css, type Prog } from "./gl.ts";
import { ManyDraws } from "./manyDraws.ts";
import {
	farthestOut,
	MIDDLE,
	MODE_HEAD,
	MODE_OWN,
	MODE_SHOES,
	N_OUT,
	pictureOf,
	stillKept,
	type Pictures,
	pictures,
	picturesFor,
	picturesTaken,
	wayOf,
} from "./peoplePictures.ts";
import { EXPOSURE, pxOf, TONE_HI, TONE_LO, toneOn } from "./props.ts";
import { eyeOf } from "./shine.ts";
import { PerGame, putOn } from "./turns.ts";

// THE PEOPLE COURTSIDE, ON THE CARD: those in the seats on the floor and at
// the scorer's table (see ../courtsidePeople.ts for who they are and what
// they do), made in Blender (tools/court3d-arena/courtsidePeople.py) and
// solid like the men, as near as they are, seen from anywhere - each a body
// in one of their poses, on its way to another, and a head turned where he
// looks.
//
// The points of each body in each pose are in a picture on the card (four
// 16-bit numbers each: where it is, and the light on it there, as Cycles
// had it), read by the point's number, twice, and mixed: nothing is worked
// out for a point by the page. Everybody made of the same body as fine is
// drawn at once.
//
// HOW FINE: the coarsest of each that is still less than OFF_PX of the
// picture off the finest where he is - 340 faces or 140 from the
// broadcast's camera, 1,050 nearer. Those three are all a phone short of room
// ever has (`base`: 0.4 MB to fetch, 1.5 MB on its card - where the
// pictures of them it had till 2026-12-22 were 23 MB). The finer two, and
// the picture of what is drawn on their clothes and faces, are fetched only
// above the lean step (see detail.ts), and let go of at it.

const VERSION = 3;
const BASE = `/img/arena/courtside-people.bin?v=${VERSION}`;
const FINE = `/img/arena/courtside-people-fine.bin?v=${VERSION}`;
const PICTURE = `/img/arena/courtside-people.webp?v=${VERSION}`;

// (The picture of their points this wide: as shifted.)
const WIDE_BITS = 11;
const WIDE = 1 << WIDE_BITS;
const N_BODIES = BODIES.length;
const N_MODELS = N_BODIES + HEADS.length;

// ---- the file --------------------------------------------------------------

type Meta = {
	unit: number;
	headUnit: number;
	light: number;
	frames: string[];
	models: {
		name: string;
		tall?: number;
		n: number;
		levels: number[];
		off: number[];
	}[];
};
export type PeopleFile = {
	meta: Meta;
	// Every point in every pose, one after another: a model's first pose
	// (all its points), its next.
	at: Int16Array;
	// What each point is - of which of the bodies or the heads, what of him,
	// what is drawn on him there (see aAux in the shader) - and where on
	// their picture.
	aux: Uint8Array;
	uv?: Uint16Array;
	index: Uint16Array | Uint32Array;
	models: {
		// Its first point's number, how many; where in `at` its poses are.
		first: number;
		n: number;
		start: number;
		// Each level: where in the indices, how many, how many of them last are
		// his legs, how far off (feet).
		levels: { first: number; n: number; legs: number; off: number }[];
		tall: number;
		// How far up a body comes in each pose, its hands over its head and
		// all - or a head from the middle of it, any way it is turned (feet).
		up: Float32Array;
		// How far out he comes in each pose, with his legs and without (the
		// first set's alone: see peoplePictures.ts farthestOut).
		out: Int16Array;
	}[];
	// Where each body's head is in each pose (feet), and the turn of it.
	necks: Float32Array[];
};
const NECK = 7;
const SAT = FRAMES.indexOf("sat");

const gunzipped = async (r: Response): Promise<ArrayBuffer> => {
	if (!r.ok) {
		throw new Error(`people: ${r.status}`);
	}
	const buf = await r.arrayBuffer();
	const b = new Uint8Array(buf, 0, 2);
	// (Gzipped, unless the server took that off on the way.)
	return b[0] === 0x1f && b[1] === 0x8b
		? new Response(
				new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer()
		: buf;
};

const opened = (buf: ArrayBuffer) => {
	const b = new Uint8Array(buf);
	const dv = new DataView(buf);
	if (
		String.fromCharCode(...b.subarray(0, 4)) !== "CSPL" ||
		dv.getUint32(4, true) !== 1
	) {
		throw new Error("not the people courtside");
	}
	const long = dv.getUint32(8, true);
	const meta = JSON.parse(
		new TextDecoder().decode(b.subarray(12, 12 + long)),
	) as Meta;
	if (
		meta.models.length !== N_MODELS ||
		meta.frames.length !== FRAMES.length ||
		meta.frames.some((f, i) => f !== FRAMES[i])
	) {
		throw new Error("not these people courtside");
	}
	return { b, meta, at: 12 + long };
};
// THE FILE READ, a model at a time (see slices.ts): each point is told by how
// far it is from one near it before it, and how that has changed since the
// pose before - small numbers, that zip well. `more`: the finer ones' file,
// whose points go on from where the first's end.
export function* peopleSteps(
	base: ArrayBuffer,
	more?: ArrayBuffer,
): Generator<unknown, PeopleFile, void> {
	const files = [opened(base), ...(more ? [opened(more)] : [])];
	const meta = files.at(-1)!.meta;
	const poses = (k: number) => (k < N_BODIES ? FRAMES.length : 1);
	const many = files[0]!.meta.models.map((_, k) =>
		files.reduce((a, f) => a + f.meta.models[k]!.n, 0),
	);
	const points = many.reduce((a, n) => a + n, 0);
	const texels = many.reduce((a, n, k) => a + n * poses(k), 0);
	const faces = meta.models.reduce(
		(a, m) => a + m.levels.reduce((x, n) => x + n, 0),
		0,
	);
	const out: PeopleFile = {
		meta,
		at: new Int16Array(Math.ceil(texels / WIDE) * WIDE * 4),
		aux: new Uint8Array(points * 4),
		...(more ? { uv: new Uint16Array(points * 2) } : {}),
		index: points > 65536 ? new Uint32Array(faces) : new Uint16Array(faces),
		models: [],
		necks: [],
	};
	let first = 0;
	let start = 0;
	let tris = 0;
	for (let k = 0; k < N_MODELS; k++) {
		const n = many[k]!;
		const P = poses(k);
		let done = 0;
		const levels: PeopleFile["models"][number]["levels"] = [];
		for (const [i, f] of files.entries()) {
			const { b } = f;
			const m = f.meta.models[k]!;
			// (The light on the first ones' points as they are up close, where
			// what is drawn on them is not theirs to show.)
			if (i === 1) {
				const li = new Uint8Array(done);
				for (let p = 0; p < P; p++) {
					for (let j = 0; j < done; j++) {
						li[j]! += b[f.at++]!;
						out.at[(start + p * n + j) * 4 + 3] = li[j]!;
					}
				}
			}
			const near = f.at;
			const low = near + m.n * 2;
			const high = low + m.n * P * 4;
			const was = new Int32Array(m.n);
			for (let axis = 0; axis < 4; axis++) {
				was.fill(0);
				for (let p = 0; p < P; p++) {
					const q = (axis * P + p) * m.n;
					const row = start + p * n;
					for (let j = 0; j < m.n; j++) {
						const z = b[low + q + j]! | (b[high + q + j]! << 8);
						const v = (was[j]! += z & 1 ? -((z + 1) >> 1) : z >> 1);
						const by = b[near + j * 2]! | (b[near + j * 2 + 1]! << 8);
						const at = (row + done + j) * 4 + axis;
						out.at[at] =
							done + j === 0 ? v : v + out.at[(row + by) * 4 + axis]!;
					}
				}
			}
			let at = high + m.n * P * 4;
			for (let c = 0; c < 4; c++) {
				for (let j = 0; j < m.n; j++) {
					out.aux[(first + done + j) * 4 + c] =
						(c === 0 ? (k < N_BODIES ? k : k - N_BODIES) << 4 : 0) + b[at++]!;
				}
			}
			const T = m.levels.reduce((a, x) => a + x, 0);
			if (i === files.length - 1) {
				for (let j = 0; j < T; j++) {
					out.index[tris + j] = first + (b[at + j]! | (b[at + T + j]! << 8));
				}
				for (const [l, x] of m.levels.entries()) {
					levels.push({
						first: tris,
						n: x,
						legs:
							k < N_BODIES
								? legsLast(
										out,
										tris,
										x,
										(v) =>
											out.at[(start + SAT * n + v - first) * 4 + 2]! *
												meta.unit <
											UNDER,
									)
								: 0,
						off: m.off[l]!,
					});
					tris += x;
				}
			}
			at += T * 2;
			if (i === 1) {
				for (let c = 0; c < 2; c++) {
					for (let j = 0; j < n; j++) {
						out.uv![(first + j) * 2 + c] = b[at]! | (b[at + 1]! << 8);
						at += 2;
					}
				}
			}
			f.at = at;
			done += m.n;
		}
		out.models.push({
			first,
			n,
			start,
			levels,
			tall: files[0]!.meta.models[k]!.tall ?? 1,
			up: upOf(
				out.at,
				start,
				n,
				P,
				k < N_BODIES ? undefined : meta.headUnit,
				meta.unit,
			),
			out: more ? NOT_ASKED : sizesOf(out, first, n, start, P, levels[0]!),
		});
		first += n;
		start += n * P;
		yield;
	}
	// Where their heads are.
	const { b, at } = files[0]!;
	const J = new Int16Array(
		b.slice(at, at + N_BODIES * FRAMES.length * 18).buffer,
	);
	for (let k = 0; k < N_BODIES; k++) {
		const o = new Float32Array(FRAMES.length * NECK);
		for (let p = 0; p < FRAMES.length; p++) {
			const j = (k * FRAMES.length + p) * 9;
			// (His left as the court has it: see `v.y` in the shader.)
			o[p * NECK] = J[j]! * meta.unit;
			o[p * NECK + 1] = -J[j + 1]! * meta.unit;
			o[p * NECK + 2] = J[j + 2]! * meta.unit;
			turned(
				o,
				p * NECK + 3,
				J[j + 6]! / 32000,
				-J[j + 7]! / 32000,
				J[j + 8]! / 32000,
				J[j + 3]! / 32000,
				-J[j + 4]! / 32000,
				J[j + 5]! / 32000,
			);
		}
		out.necks.push(o);
	}
	return out;
}

// How far out a model's points are (see PeopleFile out).
const NOT_ASKED = new Int16Array(0);
const sizesOf = (
	{ at, index }: Pick<PeopleFile, "at" | "index">,
	first: number,
	n: number,
	start: number,
	poses: number,
	level: PeopleFile["models"][number]["levels"][number],
) => {
	const all = Array.from({ length: n }, (_, j) => j);
	const upper = [
		...new Set(index.subarray(level.first, level.first + level.n - level.legs)),
	].map((v) => v - first);
	const out = new Int16Array(poses * 2 * N_OUT);
	for (let p = 0; p < poses; p++) {
		for (const [i, which] of [all, upper].entries()) {
			farthestOut(at, start + p * n, which, out, (p * 2 + i) * N_OUT);
		}
	}
	return out;
};

// How far up a model's points come (see PeopleFile up).
const upOf = (
	at: Int16Array,
	start: number,
	n: number,
	poses: number,
	head: number | undefined,
	unit: number,
) => {
	const up = new Float32Array(poses);
	for (let p = 0; p < poses; p++) {
		let most = 0;
		for (let j = start + p * n; j < start + (p + 1) * n; j++) {
			const z = at[j * 4 + 2]!;
			most = Math.max(
				most,
				head === undefined ? z : Math.hypot(at[j * 4]!, at[j * 4 + 1]!, z),
			);
		}
		up[p] = most * (head ?? unit);
	}
	return up;
};

// The `n` indices from `first` on, the faces of what is under him in his seat
// put last of them - any of his trousers and shoes, and all else down there
// sat (`low`: his ankles, the tail of his coat) - and how many those are.
// None of it is left of him, then, without them.
const LEGS = new Set([COLORS.indexOf("pants"), COLORS.indexOf("shoes")]);
const UNDER = 1.25;
const legsLast = (
	{ index, aux }: Pick<PeopleFile, "index" | "aux">,
	first: number,
	n: number,
	low: (point: number) => boolean,
) => {
	const rest: number[] = [];
	const legs: number[] = [];
	for (let i = first; i < first + n; i += 3) {
		const face = [index[i]!, index[i + 1]!, index[i + 2]!];
		(face.some((v) => LEGS.has(aux[v * 4]! & 15)) || face.every(low)
			? legs
			: rest
		).push(...face);
	}
	index.set(rest, first);
	index.set(legs, first + rest.length);
	return legs.length;
};

// The turn (a quaternion, at `i` of `o`) that takes ahead (x) to f and up
// (z) to u.
const turned = (
	o: Float32Array,
	i: number,
	fx: number,
	fy: number,
	fz: number,
	ux: number,
	uy: number,
	uz: number,
) => {
	const sx = uy * fz - uz * fy;
	const sy = uz * fx - ux * fz;
	const sz = ux * fy - uy * fx;
	// (By its biggest part, so none is worked out of next to nothing.)
	const t = fx + sy + uz;
	let x;
	let y;
	let z;
	let w;
	if (t > 0) {
		w = 1 + t;
		x = sz - uy;
		y = ux - fz;
		z = fy - sx;
	} else if (fx > sy && fx > uz) {
		x = 1 + fx - sy - uz;
		w = sz - uy;
		y = fy + sx;
		z = ux + fz;
	} else if (sy > uz) {
		y = 1 + sy - fx - uz;
		w = ux - fz;
		x = fy + sx;
		z = sz + uy;
	} else {
		z = 1 + uz - fx - sy;
		w = fy - sx;
		x = ux + fz;
		y = sz + uy;
	}
	const l = Math.hypot(x, y, z, w) || 1;
	o[i] = x / l;
	o[i + 1] = y / l;
	o[i + 2] = z / l;
	o[i + 3] = w / l;
};
// One turn, then another (b, then a): into `o`.
const after = (
	o: Float32Array,
	i: number,
	ax: number,
	ay: number,
	az: number,
	aw: number,
	bx: number,
	by: number,
	bz: number,
	bw: number,
) => {
	o[i] = aw * bx + ax * bw + ay * bz - az * by;
	o[i + 1] = aw * by - ax * bz + ay * bw + az * bx;
	o[i + 2] = aw * bz + ax * by - ay * bx + az * bw;
	o[i + 3] = aw * bw - ax * bx - ay * by - az * bz;
};

// ---- fetched ---------------------------------------------------------------

type Kind = "base" | "fine";
type Load = {
	bufs?: ArrayBuffer[];
	pic?: PicSource;
	made?: Sliced<PeopleFile>;
	failed?: number;
};
const loads: Partial<Record<Kind, Load>> = {};
const RETRY_MS = 30_000;
const letGoOfLoad = (kind: Kind) => {
	const l = loads[kind];
	if (l?.bufs) {
		if (l.pic) {
			letGoOf(l.pic);
		}
		loads[kind] = undefined;
	}
};
const used: Partial<Record<Kind, () => void>> = {};
const fetched = new Map<string, Promise<ArrayBuffer>>();
const bytes = (url: string) => {
	let p = fetched.get(url);
	if (!p) {
		p = fetch(url).then(gunzipped);
		fetched.set(url, p);
		const done = () => fetched.delete(url);
		p.then(done, done);
	}
	return p;
};
// What is read of a file, once it is (`now`: the rest of it there and then -
// under black); null, where it can't be had.
const loaded = (kind: Kind, now: boolean): PeopleFile | null | undefined => {
	let l = loads[kind];
	if (l?.failed !== undefined) {
		if (performance.now() - l.failed < RETRY_MS) {
			return null;
		}
		l = undefined;
	}
	if (!l) {
		const mine: Load = {};
		loads[kind] = mine;
		l = mine;
		void (async () => {
			try {
				const [pic, ...bufs] = await Promise.all([
					kind === "fine" ? loadSource(PICTURE, { raw: true }) : undefined,
					bytes(BASE),
					...(kind === "fine" ? [bytes(FINE)] : []),
				]);
				if (pic) {
					await sourceDecoded(pic);
				}
				mine.pic = pic;
				mine.made = sliced(() => peopleSteps(bufs[0]!, bufs[1]));
				mine.bufs = bufs;
			} catch {
				mine.failed = performance.now();
			}
		})();
	}
	if (!l.made) {
		return undefined;
	}
	(used[kind] ??= unusedFor(KEEP_MS, () => letGoOfLoad(kind)))();
	try {
		return l.made.ask(now);
	} catch {
		l.failed = performance.now();
		return null;
	}
};
// (The file they are all made from asked for, before there is a card for them.)
export const peopleFetch = () => {
	loaded("base", false);
};

// ---- on the card -----------------------------------------------------------

// So many of them at most in one picture (as many as fit in what the card
// takes at once: 16 KB).
const EACH = 48;
const MOST = 320;
const HALF = 16384;
// How much of the light they were made in is on them, in the arena.
const GAIN = 1.05;
// (And how many times that anybody's own can be told as, at the most: the
// building's - see standsLight.ts courtsideLight.)
export const LIT_MOST = 2;
// (Their colors a little less so than they are told, as the bowl's crowd's:
// see bowlGl.ts FAN3D_COLOR.)
const VIVID = 0.82;
// (And nothing worn, nor any hair, as dark as it is told: black cloth gives
// back some 3 in 100 of the light on it. Told #16171b it was 0.8, and those
// in the rows under the camera, their backs to it, were holes in the picture.)
const DARKEST = 0.022;
const WORN = `
vec3 worn(vec3 c) {
	c = mix(vec3(dot(c, vec3(0.2126, 0.7152, 0.0722))), c, ${VIVID.toFixed(2)});
	return c + ${DARKEST.toFixed(4)} * (1.0 - c);
}`;
// What is drawn on him there (his own color this much lighter or darker, its
// partner's share, white or red), and the light as the building's is seen.
const TONED = `
vec3 drawnOn(vec3 own, vec3 other, vec3 d) {
	vec3 c = mix(own, other, clamp(d.y, 0.0, 1.0)) * d.x;
	return d.z > 0.0 ? mix(c, vec3(0.72), min(d.z, 1.0)) : c * mix(vec3(1.0), vec3(0.5, 0.16, 0.15), min(-d.z, 1.0));
}
vec3 toned(vec3 c) {
	vec3 t = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	return textureLod(uTone, t * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}, 0.0).rgb;
}`;
// BENT FROM THE WAIST, out of somebody's way (see ../courtsidePeople.ts
// gives): his back over that way, all of it from this far above his waist
// (feet), what is under it as it was. Told in the 22 bits over how far he is
// from one pose to the other: how far ahead and across (8 each, from
// 128: none), and how high his waist is.
const BENT_STEP = 0.8 / 127;
const BENT_BY = BENT_STEP.toExponential(6);
const WAIST_STEP = 1 / 14;
const BENT_UP = WAIST_STEP.toExponential(6);
const BENT_OVER = 1.1;
const bentOf = (ahead: number, across: number, waist: number) => {
	const a = Math.round(ahead / BENT_STEP);
	const l = Math.round(across / BENT_STEP);
	return a === 0 && l === 0
		? 0
		: (Math.min(255, Math.max(0, a + 128)) |
				(Math.min(255, Math.max(0, l + 128)) << 8) |
				(Math.min(63, Math.max(0, Math.round(waist / WAIST_STEP))) << 16)) *
				1024;
};
const VERT = (fine: boolean) => `#version 300 es
precision highp float;
precision highp int;
precision highp isampler2D;
precision highp sampler3D;
struct One {
	// Where he is, how big (less than nothing: the other way round); the way
	// he is turned; his two poses' points, how far from one to the other (and,
	// over that, how he is bent from the waist: see BENT), which of them he is
	// (and, over that, how much of the light is on him).
	vec4 at;
	vec4 turn;
	uvec4 how;
};
layout(std140) uniform Cast { One uOf[${MOST}]; };
layout(location = 0) in vec4 aAux;
${fine ? "layout(location = 1) in vec2 aUv;" : ""}
uniform isampler2D uPoints;
uniform sampler2D uColors;
uniform sampler3D uTone;
uniform mat4 uM;
uniform float uUnit;
// The first of those made of each of them.
uniform int uFirst[16];
${
	fine
		? "out vec2 vUv; out float vLight; flat out vec3 vOwn; flat out vec3 vOther;"
		: "out vec3 vC;"
}
const int OTHER[10] = int[10](4, 2, 7, 3, 4, 9, 7, 7, 8, 9);
${WORN}
vec4 pointOf(uint from) {
	int i = int(from) + gl_VertexID;
	return vec4(texelFetch(uPoints, ivec2(i & ${WIDE - 1}, i >> ${WIDE_BITS}), 0));
}
vec3 colorOf(int part, int who) {
	vec3 c = part < 8 ? texelFetch(uColors, ivec2(part, who), 0).rgb : part == 8 ? vec3(0.012) : vec3(0.72);
	return worn(c);
}
${TONED}
void main() {
	int kind = int(aAux.x + 0.5);
	int part = kind & 15;
	One o = uOf[uFirst[kind >> 4] + gl_InstanceID];
	vec4 p = mix(pointOf(o.how.x), pointOf(o.how.y), float(o.how.z & 1023u) / 1023.0);
	vec3 v = p.xyz * uUnit * abs(o.at.w);
	v.y = o.at.w < 0.0 ? v.y : -v.y;
	uint bent = o.how.z >> 10;
	if (bent > 0u) {
		vec2 by = (vec2(bent & 255u, (bent >> 8) & 255u) - 128.0) * ${BENT_BY};
		float waist = float(bent >> 16) * ${BENT_UP};
		float all = length(by);
		float a = all * smoothstep(0.0, ${BENT_OVER.toFixed(2)}, v.z - waist);
		vec2 way = by / max(all, 1e-5);
		float up = v.z - waist;
		float along = dot(v.xy, way);
		v.xy += way * (along * cos(a) + up * sin(a) - along);
		v.z = waist + up * cos(a) - along * sin(a);
	}
	vec3 t = 2.0 * cross(o.turn.xyz, v);
	v += o.turn.w * t + cross(o.turn.xyz, t) + o.at.xyz;
	gl_Position = uM * vec4(v, 1.0);
	float light = p.w * p.w * ${((GAIN * LIT_MOST) / (110 * 110)).toExponential(6)};
	int who = int(o.how.w & 0xffffu);
	light *= float(o.how.w >> 16) / 65535.0;
	vec3 own = colorOf(part, who);
	vec3 other = colorOf(OTHER[part], who);
${
	fine
		? `	vUv = aUv;
	vLight = light;
	vOwn = own;
	vOther = other;`
		: `	vC = toned(drawnOn(own, other, vec3(aAux.y / 128.0, aAux.z / 255.0, aAux.w / 127.0 - ${(128 / 127).toFixed(6)})) * light);`
}
}`;
const FRAG = `#version 300 es
precision mediump float;
in vec3 vC;
out vec4 o;
void main() {
	o = vec4(vC, 1.0);
}`;
const FRAG_FINE = `#version 300 es
precision highp float;
precision highp sampler3D;
in vec2 vUv;
in float vLight;
flat in vec3 vOwn;
flat in vec3 vOther;
uniform sampler2D uDrawn;
uniform sampler3D uTone;
out vec4 o;
${TONED}
void main() {
	vec3 d = texture(uDrawn, vUv).rgb * vec3(${(255 / 128).toFixed(6)}, 1.0, ${(255 / 127).toFixed(6)}) - vec3(0.0, 0.0, ${(128 / 127).toFixed(6)});
	o = vec4(toned(drawnOn(vOwn, vOther, d) * vLight), 1.0);
}`;

type Set = {
	prog: Prog;
	vao: WebGLVertexArrayObject;
	points: WebGLTexture;
	drawn?: WebGLTexture;
	wide: boolean;
	models: PeopleFile["models"];
	buffers: WebGLBuffer[];
	// (What the program was last told.)
	m: Float32Array;
	unit: number;
};
export type PeopleGl = {
	base: Set;
	fine?: Set;
	unit: number;
	headUnit: number;
	necks: Float32Array[];
	cast: WebGLBuffer;
	// (A phone's: see peoplePictures.ts.)
	pictures?: Pictures;
	// What each game on the card has of its own of them.
	own: PerGame<Own>;
};
type Own = {
	// The colors of those last drawn, and whose they are.
	colors: WebGLTexture;
	colorsOf?: readonly Person[];
	// (How many steps coarser than the finest they were last drawn: see
	// MOST_FACES.)
	coarser: number;
	// Each of them as last worked out (see TURNS).
	kept?: Kept;
};
type Kept = {
	// (Where he is: see PLACED. In sight in the frame, and placed in it or
	// still there: the how manyeth it was - and which this is.)
	placed: Float64Array;
	inSight: Int32Array;
	there: Int32Array;
	frame: number;
	// (Whether it is his turn, and whether he was drawn as a picture: which
	// two, his and his head's, and whose place each was.)
	turn: Uint8Array;
	pictured: Uint8Array;
	slots: Int16Array;
	slotKeys: Int32Array;
	// (The camera then.)
	eye: Float32Array;
};
const keptFor = (n: number): Kept => ({
	placed: new Float64Array(n * PLACED),
	inSight: new Int32Array(n),
	there: new Int32Array(n),
	frame: 1,
	turn: new Uint8Array(n),
	pictured: new Uint8Array(n),
	slots: new Int16Array(n * 2).fill(-1),
	slotKeys: new Int32Array(n * 2),
	eye: new Float32Array(3),
});
const ownOf = (gl: WebGL2RenderingContext, p: PeopleGl): Own => {
	const had = p.own.get(gl);
	if (had) {
		return had;
	}
	const colors = picture(gl, false);
	putOn(gl, () => gl.deleteTexture(colors));
	return p.own.set(gl, { colors, coarser: 0 });
};
type Card = {
	progs: Partial<Record<Kind, () => Prog | null | undefined>>;
	people?: PeopleGl;
	lost: boolean;
};
const cards = new WeakMap<WebGL2RenderingContext, Card>();

const picture = (gl: WebGL2RenderingContext, smooth: boolean) => {
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, t);
	const how = smooth ? gl.LINEAR : gl.NEAREST;
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, how);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, how);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	return t;
};
const setOf = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	f: PeopleFile,
	pic: PicSource | undefined,
): Set => {
	const points = picture(gl, false);
	gl.pixelStorei(gl.UNPACK_FLIP_Y_WEBGL, false);
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA16I,
		WIDE,
		f.at.length / 4 / WIDE,
		0,
		gl.RGBA_INTEGER,
		gl.SHORT,
		f.at,
	);
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const buffers = [buffer(gl, f.aux)];
	gl.enableVertexAttribArray(0);
	gl.vertexAttribPointer(0, 4, gl.UNSIGNED_BYTE, false, 4, 0);
	if (f.uv) {
		buffers.push(buffer(gl, f.uv));
		gl.enableVertexAttribArray(1);
		gl.vertexAttribPointer(1, 2, gl.UNSIGNED_SHORT, true, 4, 0);
	}
	buffers.push(buffer(gl, f.index, gl.ELEMENT_ARRAY_BUFFER));
	gl.bindVertexArray(null);
	let drawn: WebGLTexture | undefined;
	if (pic) {
		drawn = picture(gl, true);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		sendPicture(
			gl,
			drawn,
			pic,
			(p) => {
				gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
				gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB, gl.RGB, gl.UNSIGNED_BYTE, p);
				gl.pixelStorei(
					gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
					gl.BROWSER_DEFAULT_WEBGL,
				);
			},
			{ mips: true, fetch: () => fetchedAgain(PICTURE, { raw: true }) },
		);
	}
	gl.useProgram(prog.p);
	gl.uniformBlockBinding(
		prog.p,
		gl.getUniformBlockIndex(prog.p, "Cast"),
		CAST_AT,
	);
	gl.uniform1i(prog.u("uPoints"), 0);
	gl.uniform1i(prog.u("uColors"), 1);
	gl.uniform1i(prog.u("uTone"), 2);
	if (drawn) {
		gl.uniform1i(prog.u("uDrawn"), 3);
	}
	return {
		prog,
		vao,
		points,
		...(drawn ? { drawn } : {}),
		wide: f.index instanceof Uint32Array,
		models: f.models,
		buffers,
		m: new Float32Array(16).fill(Number.NaN),
		unit: Number.NaN,
	};
};
// (Of the places the card has for such: the men's are the first.)
const CAST_AT = 3;
const dropSet = (gl: WebGL2RenderingContext, s: Set) => {
	gl.deleteTexture(s.points);
	if (s.drawn) {
		gl.deleteTexture(s.drawn);
	}
	for (const b of s.buffers) {
		gl.deleteBuffer(b);
	}
	gl.deleteVertexArray(s.vao);
};

const progFor = (gl: WebGL2RenderingContext, card: Card, kind: Kind) =>
	(card.progs[kind] ??= compileSoon(
		gl,
		VERT(kind === "fine"),
		kind === "fine" ? FRAG_FINE : FRAG,
	))();

// (Whose shirts and sleeves have a color of their own drawn on them.)
const OWN = new Set<(typeof BODIES)[number]>(["suit", "jersey", "jerseyW"]);

// THE PICTURES OF THEM ASKED FOR LAST FRAME TAKEN (see peoplePictures.ts),
// before anything of this one is drawn. True if the card was drawing into
// something of theirs.
export const peopleTaken = (gl: WebGL2RenderingContext, all: boolean) => {
	const p = cards.get(gl)?.people?.pictures;
	return !!p && picturesTaken(gl, p, all);
};

// THEM READY TO BE DRAWN ON THIS CARD, or not yet (fetched the first time it
// is asked) - or null, where they can't be had: nobody there then. `now`:
// what is in, read there and then - under black. Above the lean step the
// finer ones too, once they are in; at it, those let go of.
export const peopleReady = (
	gl: WebGL2RenderingContext,
	now = false,
): PeopleGl | null | undefined => {
	let card = cards.get(gl);
	if (!card) {
		const c: Card = { progs: {}, lost: false };
		cards.set(gl, c);
		card = c;
		gl.canvas.addEventListener?.("webglcontextlost", () => {
			c.lost = true;
		});
	}
	if (card.lost) {
		return null;
	}
	const { people } = card;
	if (!people) {
		const prog = progFor(gl, card, "base");
		const f = loaded("base", now);
		if (prog === null || f === null) {
			return null;
		}
		if (!prog || !f || !toneOn(gl)) {
			return undefined;
		}
		const cast = gl.createBuffer();
		gl.bindBuffer(gl.UNIFORM_BUFFER, cast);
		gl.bufferData(gl.UNIFORM_BUFFER, HALF * 2, gl.DYNAMIC_DRAW);
		const base = setOf(gl, prog, f, undefined);
		card.people = {
			base,
			...(coarseHere()
				? {
						pictures: picturesFor(
							gl,
							{
								...base,
								unit: f.meta.unit,
								headUnit: f.meta.headUnit,
								bodies: N_BODIES,
								own: BODIES.map((b) => OWN.has(b)),
							},
							WIDE_BITS,
							WORN,
							GAIN * LIT_MOST * (255 / 110) ** 2,
						),
					}
				: {}),
			unit: f.meta.unit,
			headUnit: f.meta.headUnit,
			necks: f.necks,
			cast,
			own: new PerGame(),
		};
		letGoOfLoad("base");
		return card.people;
	}
	if (leanNow()) {
		if (people.fine) {
			dropSet(gl, people.fine);
			people.fine = undefined;
		}
		// (Nor what was being read of them as it stepped down, its picture 16 MB
		// of the page: read again if it steps up.)
		letGoOfLoad("fine");
	} else if (!people.fine) {
		const prog = progFor(gl, card, "fine");
		const f = prog ? loaded("fine", now) : undefined;
		if (prog && f) {
			people.fine = setOf(gl, prog, f, loads.fine?.pic);
			letGoOfLoad("fine");
		}
	}
	return people;
};

// ---- drawn -----------------------------------------------------------------

// In front of the camera, none nearer than this (feet); and none this near a
// camera (along the floor) down this low among them - in a seat itself.
const NEAREST = 2.5;
// (Of the camera sat among them, in a seat of its own: see cameraView.ts.)
const NEAREST_SAT = 1.4;
const BY_CAMERA = 3;
const BY_LOW = 10;
// How far ahead of the middle of his seat he sits, as he was made (feet).
const AHEAD = 0.12;
// The middle of his head to where it turns on his neck (feet).
const PIVOT = 0.42;
const OFF_PX = 0.75;
const OFF_PX_BLURRED = 3;
// But no more faces than this for all of them together, however many are in
// sight: past it, each as far off as it takes (a phone looking along a
// baseline had a hundred of them near enough for the finest). On a computer,
// enough for the two hundred a broadcast's camera has in it, the near rows
// under it with them, to be some 2,000 each: with less, those nearest of all
// were made of 120.
const MOST_FACES = 420_000;
const MOST_FACES_PHONE = 16_000;
// (Those in the stands among them, who are drawn without their legs: fewer
// for as many of them.)
const MOST_FACES_STANDS = 12_000;
const COARSER = 1.25;
// (Their heads the last to go: this much finer than the rest of them - no
// more, or heads no finer to look at are all the rest of them pays for.)
const HEADS_FINER = 1.6;
// (From a seat among them, all that is ever seen of most of them is a head and
// shoulders over the row behind, the nearest of them an arm's length off: the
// faces there are go to those first, the ones further than so many feet off
// that much coarser than the rest, and to heads before the rest of them.)
const SAT_FINE = 6;
const HEADS_FINER_SAT = 3;
// Legs left out where nobody sees them are drawn by themselves for those
// who show theirs: worth it for no fewer faces than this.
const LEGS_WORTH = 1500;
// (Of the five: the finer set's two, then the first set's three.)
const LEVELS = 5;
const FINER = 2;

const castNow = new ArrayBuffer(HALF * 2);
const asFloat = new Float32Array(castNow);
const asInt = new Uint32Array(castNow);
const keys = new Int32Array(MOST * 2);
// (Any who may be in sight, before it is known what they are doing: see
// peopleDraw.)
const MOST_ASKED = MOST * 2;
const seen = new Int32Array(MOST_ASKED);
const toDo = new Int32Array(MOST_ASKED);
const away = new Float32Array(MOST_ASKED);
// (Those with no more than their heads in sight.)
const headOnly = new Uint8Array(MOST);
const firsts = new Int32Array(16);
const counts = new Int32Array(N_MODELS * LEVELS + 1);
// (How many of each of those are drawn legs and all.)
const whole = new Int32Array(N_MODELS * LEVELS);
const eye = new Float32Array(3);
const q = new Float32Array(4);

const doings = new WeakMap<readonly Person[], Doing>();
const doingOf = (people: readonly Person[]) => {
	let d = doings.get(people);
	if (!d) {
		d = doingFor(people);
		doings.set(people, d);
	}
	return d;
};

const levelOf = (
	p: PeopleGl,
	model: number,
	feet: number,
	px: number,
): number => {
	const far = p.base.models[model]!.levels;
	const { fine } = p;
	for (let l = far.length - 1; l > 0; l--) {
		if (far[l]!.off * px < feet) {
			return FINER + l;
		}
	}
	// (As many faces as the finer set's own next, which have what is drawn
	// on him too: those where there are any.)
	if (!fine) {
		return FINER;
	}
	return fine.models[model]!.levels[1]!.off * px < feet ? 1 : 0;
};

// Whoever's colors these are, on the card.
const colorsFor = (
	gl: WebGL2RenderingContext,
	p: Own,
	people: readonly Person[],
) => {
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, p.colors);
	if (p.colorsOf === people) {
		return;
	}
	p.colorsOf = people;
	p.kept = keptFor(people.length);
	const n = COLORS.length;
	const c = new Uint8Array(Math.max(1, people.length) * n * 4);
	for (const [i, { who }] of people.entries()) {
		for (const [k, name] of COLORS.entries()) {
			for (const [j, v] of css(who.colors[name]).entries()) {
				c[(i * n + k) * 4 + j] = Math.round(v * 255);
			}
		}
	}
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.SRGB8_ALPHA8,
		n,
		Math.max(1, people.length),
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		c,
	);
};

// (One of them's numbers, into the buffer: see One in the shader.)
const put = (
	at: number,
	// (Where he is and how he is turned: where in `placed`.)
	here: number,
	turn: number,
	size: number,
	from: number,
	to: number,
	part: number,
	who: number,
	light: number,
	bent = 0,
) => {
	const i = at / 4;
	asFloat[i] = placed[here]!;
	asFloat[i + 1] = placed[here + 1]!;
	asFloat[i + 2] = placed[here + 2]!;
	asFloat[i + 3] = size;
	asFloat[i + 4] = placed[turn]!;
	asFloat[i + 5] = placed[turn + 1]!;
	asFloat[i + 6] = placed[turn + 2]!;
	asFloat[i + 7] = placed[turn + 3]!;
	asInt[i + 8] = from;
	asInt[i + 9] = to;
	asInt[i + 10] = Math.round(Math.min(1, Math.max(0, part)) * 1023) + bent;
	asInt[i + 11] =
		who + 65536 * Math.round(Math.min(1, light / LIT_MOST) * 65535);
};

// WHERE EACH OF THOSE IN SIGHT IS NOW: the floor under him, how he is turned
// (a quaternion), the middle of his head, how that is; his two poses and how
// far from one to the other.
const TURNED = 3;
const HEAD_AT = 7;
const HEAD_TURNED = 10;
const FROM = 14;
const TO = 15;
const PART = 16;
const BENT = 17;
const PLACED = 18;
// (His waist this far under his neck, feet, as he was made.)
const WAIST = 1.75;
const HEAD_BENT = 0.8;
// (Of those being drawn, each at so many times his number: see Kept.)
let placed: Float64Array = new Float64Array(0);
const placeOne = (
	p: PeopleGl,
	{ at, face, who, cell }: Person,
	d: Doing,
	i: number,
	o: number,
) => {
	const from = d.from[i]!;
	const breath = breathOf(d, i, cell);
	const to = breath > 0 ? breathTo(from) : d.to[i]!;
	const part = breath > 0 ? breath : d.part[i]!;
	// The way he faces, and his leaning a little.
	const half = Math.atan2(face.y, face.x) / 2;
	const a = d.lean[i]! / 2;
	const b = d.over[i]! / 2;
	after(q, 0, 0, 0, Math.sin(half), Math.cos(half), b, a, 0, 1);
	const x = at.x + face.x * AHEAD;
	const y = at.y + face.y * AHEAD;
	placed[o] = x;
	placed[o + 1] = y;
	placed[o + 2] = at.z;
	placed.set(q, o + TURNED);
	placed[o + FROM] = from;
	placed[o + TO] = to;
	placed[o + PART] = part;
	// His head: where his neck has it, turned to what he looks at.
	const necks = p.necks[who.body]!;
	const A = from * NECK;
	const B = to * NECK;
	const flip = who.mirror ? -1 : 1;
	// (The one turn the short way round to the other.)
	const near =
		necks[A + 3]! * necks[B + 3]! +
			necks[A + 4]! * necks[B + 4]! +
			necks[A + 5]! * necks[B + 5]! +
			necks[A + 6]! * necks[B + 6]! <
		0
			? -1
			: 1;
	const by1 = 1 - part;
	const by2 = part * near;
	let hx = (necks[A + 3]! * by1 + necks[B + 3]! * by2) * flip;
	let hy = necks[A + 4]! * by1 + necks[B + 4]! * by2;
	let hz = (necks[A + 5]! * by1 + necks[B + 5]! * by2) * flip;
	let hw = necks[A + 6]! * by1 + necks[B + 6]! * by2;
	const hl = 1 / Math.hypot(hx, hy, hz, hw);
	hx *= hl;
	hy *= hl;
	hz *= hl;
	hw *= hl;
	const abs = who.size;
	// (Where it turns: down his neck, by how it is held.)
	const down = PIVOT * abs;
	const ux = 2 * (hx * hz + hw * hy);
	const uy = 2 * (hy * hz - hw * hx);
	const uz = 1 - 2 * (hx * hx + hy * hy);
	const nx = (necks[A + 0]! * by1 + necks[B + 0]! * part) * abs - ux * down;
	const ny =
		(necks[A + 1]! * by1 + necks[B + 1]! * part) * flip * abs - uy * down;
	const nz = (necks[A + 2]! * by1 + necks[B + 2]! * part) * abs - uz * down;
	const bx = q[0]!;
	const by = q[1]!;
	const bz = q[2]!;
	const bw = q[3]!;
	// (Bent over from the waist, his neck where that has it.)
	const bentA = d.bentA[i]!;
	// (His left is less than nothing across here.)
	const bentL = -d.bentL[i]!;
	let mx = nx;
	let my = ny;
	let mz = nz;
	// (And his head over with it, not quite as far: however it is turned.)
	let ox = 0;
	let oy = 0;
	let ow = 1;
	placed[o + BENT] = 0;
	if (bentA !== 0 || bentL !== 0) {
		const waist = Math.max(nz - WAIST * abs, 0);
		placed[o + BENT] = bentOf(bentA, bentL, waist);
		const all = Math.hypot(bentA, bentL);
		const wx = bentA / all;
		const wy = bentL / all;
		const c = Math.cos(all);
		const s = Math.sin(all);
		const along = nx * wx + ny * wy;
		const over = along * c + (nz - waist) * s - along;
		mx = nx + wx * over;
		my = ny + wy * over;
		mz = waist + (nz - waist) * c - along * s;
		const h2 = Math.sin((all * HEAD_BENT) / 2);
		ox = -wy * h2;
		oy = wx * h2;
		ow = Math.cos((all * HEAD_BENT) / 2);
	}
	// (Round to his left - less than nothing across, as the court has it -
	// then up.)
	const t = -d.turn[i]! / 2;
	const e = -d.nod[i]! / 2;
	const st = Math.sin(t);
	const ct = Math.cos(t);
	const se = Math.sin(e);
	const ce = Math.cos(e);
	after(q, 0, -st * se, ct * se, st * ce, ct * ce, hx, hy, hz, hw);
	if (ow !== 1) {
		after(q, 0, ox, oy, 0, ow, q[0]!, q[1]!, q[2]!, q[3]!);
	}
	const lx = q[0]!;
	const ly = q[1]!;
	const lz = q[2]!;
	const lw = q[3]!;
	const vx = mx + 2 * (lx * lz + lw * ly) * down;
	const vy = my + 2 * (ly * lz - lw * lx) * down;
	const vz = mz + (1 - 2 * (lx * lx + ly * ly)) * down;
	after(q, 0, bx, by, bz, bw, lx, ly, lz, lw);
	// (That much of him, turned as he is.)
	const cx = 2 * (by * vz - bz * vy);
	const cy = 2 * (bz * vx - bx * vz);
	const cz = 2 * (bx * vy - by * vx);
	placed[o + HEAD_AT] = x + vx + bw * cx + by * cz - bz * cy;
	placed[o + HEAD_AT + 1] = y + vy + bw * cy + bz * cx - bx * cz;
	placed[o + HEAD_AT + 2] = at.z + vz + bw * cz + bx * cy - by * cx;
	placed.set(q, o + HEAD_TURNED);
};

// ---- as a picture (see peoplePictures.ts) ----------------------------------

// A foot of him this many px of the picture or fewer: as good as he is, near
// enough. (Once drawn so, till he is that much nearer than it takes.)
const PICTURED_PX = 60;
const PICTURED_STAYS = 0.88;
// Those nearer than that no more than so many steps coarser than the finest
// (see fits), before the farthest of them are pictures too.
const COARSEST_NEAR = 4;
// ON A PHONE, THOSE WHO ARE PICTURES take turns, so many frames each: sat there
// or clapping, breathing and shifting about a little, nobody that small goes
// a quarter of a px in the time - two hundred of them worked out sixty times a
// second were a sixth of the page's work on a frame, 2026-12-25. Up out of his
// seat or down in it, somebody falling in among them, the camera somewhere
// else (feet): every frame, as those up close.
const TURNS = 3;
const EYE_JUMP = 2;
const SAT_POSES = FRAMES.indexOf("rise1");
const keptBody = new Int16Array(MOST);
const keptHead = new Int16Array(MOST);
const notHisBody = (s: number) => keptBody[s]! >= 0 || headOnly[s] === 1;

// Which way round he is seen (see wayOf): the way to the eye from the middle
// of him (`up` feet up him), in his own terms - those of him as he was made,
// if he is the other way round.
const seenFrom = (at: number, turn: number, up: number, mirror: boolean) => {
	const x = -placed[turn]!;
	const y = -placed[turn + 1]!;
	const z = -placed[turn + 2]!;
	const w = placed[turn + 3]!;
	let ox = eye[0]! - placed[at]! - 2 * (x * z - w * y) * up;
	let oy = eye[1]! - placed[at + 1]! - 2 * (y * z + w * x) * up;
	let oz = eye[2]! - placed[at + 2]! - (1 - 2 * (x * x + y * y)) * up;
	const l = 1 / (Math.sqrt(ox * ox + oy * oy + oz * oz) || 1);
	ox *= l;
	oy *= l;
	oz *= l;
	const tx = 2 * (y * oz - z * oy);
	const ty = 2 * (z * ox - x * oz);
	const tz = 2 * (x * oy - y * ox);
	const side = oy + w * ty + z * tx - x * tz;
	return wayOf(
		ox + w * tx + y * tz - z * ty,
		mirror ? -side : side,
		oz + w * tz + x * ty - y * tx,
	);
};

// The people in the seats, those at the table and those in the front rows
// of the near side's stands (see nearRowPeople.ts), one list, the stands'
// last: the same one for the same people, so what they are doing is kept
// from frame to frame.
const NOBODY: readonly Person[] = [];
type Lists = WeakMap<readonly Person[], readonly Person[]>;
const joined = new WeakMap<readonly Person[], Lists>();
const join = (a: readonly Person[], b: readonly Person[]) => {
	let withThem = joined.get(a);
	if (!withThem) {
		withThem = new WeakMap();
		joined.set(a, withThem);
	}
	let all = withThem.get(b);
	if (!all) {
		all = [...a, ...b];
		withThem.set(b, all);
	}
	return all;
};
export const everybody = (
	seated: readonly Person[] = NOBODY,
	table: readonly Person[] = NOBODY,
	stands: readonly Person[] = NOBODY,
): readonly Person[] => join(join(seated, table), stands);

export type PeopleNow = {
	// The wall clock (ms), the crowd now and just before (see crowdLag.ts),
	// whose fans give a hand (the visitors', the home side's), where the
	// ball is.
	now: number;
	lag: ArrayLike<number>;
	hands: readonly [boolean, boolean];
	look: Pt3 | undefined;
	// (Who is off his feet and in among them.)
	down?: Among;
};

// THEM ALL, as they are now: solid, each as near as he is (see props.ts
// propsDrawn, drawn with them).
export const peopleDraw = (
	gl: WebGL2RenderingContext,
	p: PeopleGl,
	people: readonly Person[],
	m: Float32Array,
	what: PeopleNow,
	// (`light`: how much of it there is down on the floor tonight - see
	// standsLight.ts. `rows`: so many of the stands' front rows, whoever wants his seat there
	// no less than `taken` in it, so much of the light on each row - see
	// nearRows.ts, bowlFans.ts takenAt.)
	// `sat`: the camera in a seat among them.
	view: {
		h: number;
		blurred?: boolean;
		light?: number;
		sat?: boolean;
		rows?: number;
		taken?: number;
		lit?: readonly number[];
	},
) => {
	const { light: down = 1, rows = 0, taken: still = 0, lit } = view;
	eyeOf(m, eye);
	const finest =
		pxOf(m, seenPx(view.h)) / (view.blurred ? OFF_PX_BLURRED : OFF_PX);
	const { sat } = view;
	const low = !sat && eye[2]! < BY_LOW;
	const nearest = sat ? NEAREST_SAT : NEAREST;
	// Who may be in sight, as far up as anyone ever comes.
	let asked = 0;
	for (let i = 0; i < people.length && asked < MOST_ASKED; i++) {
		const { at, row, want } = people[i]!;
		if (row !== undefined && (row >= rows || want! > still)) {
			continue;
		}
		const w = m[3]! * at.x + m[7]! * at.y + m[11]! * (at.z + 3) + m[15]!;
		if (
			w < nearest ||
			(low && Math.hypot(at.x - eye[0]!, at.y - eye[1]!) < BY_CAMERA) ||
			// (Of one in the stands, no more than shows over the seats behind.)
			!(row === undefined
				? nearInSight(m, at.x, at.y, at.z, 2.6, 0, 8.2)
				: nearInSight(m, at.x, at.y, at.z, 1.7, -2.4, 7.4))
		) {
			continue;
		}
		seen[asked] = i;
		away[asked] = Math.max(w - 1.5, 1);
		asked += 1;
	}
	if (asked === 0) {
		return;
	}
	const own = ownOf(gl, p);
	colorsFor(gl, own, people);
	const d = doingOf(people);
	// Whose turn it is (see TURNS).
	const kept = own.kept!;
	placed = kept.placed;
	const last = kept.frame;
	const now = last + 1;
	kept.frame = now;
	const all =
		!coarseHere() ||
		what.down !== undefined ||
		Math.hypot(
			eye[0]! - kept.eye[0]!,
			eye[1]! - kept.eye[1]!,
			eye[2]! - kept.eye[2]!,
		) > EYE_JUMP;
	kept.eye.set(eye);
	let turns = 0;
	for (let k = 0; k < asked; k++) {
		const i = seen[k]!;
		const turn =
			all ||
			(now + i) % TURNS === 0 ||
			kept.pictured[i] === 0 ||
			kept.inSight[i] !== last ||
			(d.from[i] !== d.to[i] && d.hz[i] === 0);
		kept.inSight[i] = now;
		kept.turn[i] = turn ? 1 : 0;
		if (turn) {
			toDo[turns] = i;
			turns += 1;
		}
	}
	peopleDo(
		people,
		d,
		what.now,
		what.lag,
		what.hands,
		what.look,
		turns,
		toDo,
		what.down,
	);
	// Who is, as far up as he comes in what he is doing: those sat along the
	// foot of the picture are mostly under it, up to their necks or over their
	// heads.
	let n = 0;
	for (let k = 0; k < asked && n < MOST; k++) {
		const i = seen[k]!;
		const { at, row, who } = people[i]!;
		const from = d.from[i]!;
		const to = d.to[i]!;
		const { up } = p.base.models[who.body]!;
		const necks = p.necks[who.body]!;
		const across = row === undefined ? 2.6 : 1.7;
		const under = row === undefined ? 0 : -2.4;
		const hisUp = Math.max(up[from]!, up[to]!) * who.size;
		const headUp =
			(Math.max(necks[from * NECK + 2]!, necks[to * NECK + 2]!) +
				p.base.models[N_BODIES + who.head]!.up[0]! *
					p.base.models[who.body]!.tall) *
			who.size;
		const him = nearInSight(m, at.x, at.y, at.z, across, under, hisUp);
		if (!him && !nearInSight(m, at.x, at.y, at.z, across, under, headUp)) {
			continue;
		}
		seen[n] = i;
		away[n] = away[k]!;
		headOnly[n] = him ? 0 : 1;
		n += 1;
	}
	if (n === 0) {
		return;
	}
	// Where each is, how he is turned, and his head.
	for (let s = 0; s < n; s++) {
		const i = seen[s]!;
		if (kept.turn[i] || kept.there[i] !== last) {
			kept.turn[i] = 1;
			placeOne(p, people[i]!, d, i, i * PLACED);
		}
		kept.there[i] = now;
	}
	// Those too small to look any different: a picture of each.
	const most = coarseHere()
		? rows > 0
			? MOST_FACES_STANDS
			: MOST_FACES_PHONE
		: MOST_FACES;
	const shot = p.pictures;
	const shown = shot?.progs.draw();
	pictures.begin();
	keptBody.fill(-1, 0, n);
	keptHead.fill(-1, 0, n);
	const foot = pxOf(m, view.h);
	// (The one he had, on a frame that is not his turn - if it is his yet.)
	const stillHis = (i: number, head: 0 | 1): number => {
		const slot = kept.turn[i] ? -1 : kept.slots[i * 2 + head]!;
		return slot >= 0 && stillKept(shot!, slot, kept.slotKeys[i * 2 + head]!)
			? slot
			: -1;
	};
	const nowHis = (i: number, head: 0 | 1, slot: number) => {
		kept.slots[i * 2 + head] = slot;
		if (slot >= 0) {
			kept.slotKeys[i * 2 + head] = shot!.keys[slot]!;
		}
		return slot;
	};
	const pictured = (feet: number) => {
		if (!shot || !shown || people.length > 4096) {
			return;
		}
		for (let s = 0; s < n; s++) {
			const i = seen[s]!;
			// (Nobody bent over: there is no picture of him so.)
			const as =
				away[s]! > feet * (kept.pictured[i] ? PICTURED_STAYS : 1) &&
				placed[i * PLACED + BENT] === 0;
			kept.pictured[i] = as ? 1 : 0;
			if (!as) {
				keptBody[s] = -1;
				keptHead[s] = -1;
				continue;
			}
			const { who, row } = people[i]!;
			const o = i * PLACED;
			if (keptBody[s]! < 0 && !headOnly[s]) {
				keptBody[s] = stillHis(i, 0);
			}
			if (keptBody[s]! < 0 && !headOnly[s]) {
				const slot = pictureOf(
					shot,
					who.body,
					placed[o + PART]! < 0.5 ? placed[o + FROM]! : placed[o + TO]!,
					seenFrom(o, o + TURNED, MIDDLE * who.size, who.mirror),
					row === undefined,
					foot / away[s]!,
				);
				keptBody[s] = nowHis(i, 0, slot);
			}
			if (keptHead[s]! < 0) {
				keptHead[s] = stillHis(i, 1);
			}
			if (keptHead[s]! < 0) {
				const slot = pictureOf(
					shot,
					N_BODIES + who.head,
					0,
					seenFrom(o + HEAD_AT, o + HEAD_TURNED, 0, who.mirror),
					true,
					foot / away[s]!,
				);
				keptHead[s] = nowHis(i, 1, slot);
			}
		}
	};
	// Then how fine each and his head are.
	// (Each and his head as fine as so many steps coarser than the finest
	// has them: whether that is few enough faces, or the fewest there are.)
	// (Those in the stands without their legs: all that is ever seen of them
	// is over the seats of the row behind.)
	const headsFiner = sat ? HEADS_FINER_SAT : HEADS_FINER;
	const fits = (step: number) => {
		const px = finest / COARSER ** step;
		counts.fill(0);
		whole.fill(0);
		let faces = 0;
		let least = true;
		for (let k = 0; k < n * 2; k++) {
			if (k & 1 ? keptHead[k >> 1]! >= 0 : notHisBody(k >> 1)) {
				continue;
			}
			const { who, row } = people[seen[k >> 1]!]!;
			const model = k & 1 ? N_BODIES + who.head : who.body;
			// (One bent out of somebody's way, no coarser for how many there
			// are: he is who is being looked at, and there is no picture.)
			const bent = placed[seen[k >> 1]! * PLACED + BENT] !== 0;
			const off = away[k >> 1]!;
			const l = levelOf(
				p,
				model,
				sat ? (off * off) / SAT_FINE : off,
				bent ? finest : k & 1 ? Math.min(finest, px * headsFiner) : px,
			);
			keys[k] = l * N_MODELS + model;
			counts[keys[k]!]! += 1;
			const level = (l < FINER ? p.fine! : p.base).models[model]!.levels[
				l < FINER ? l : l - FINER
			]!;
			faces += (row === undefined ? level.n : level.n - level.legs) / 3;
			if (row === undefined) {
				whole[keys[k]!]! += 1;
			}
			least &&= bent || l === LEVELS - 1;
		}
		return faces <= most || least;
	};
	// The finest that fits - looked for from where it was last frame, which
	// it nearly always still is. (Pictures of more of them, sooner than those
	// up close much coarser - how near they come told by the step itself, not
	// by how long it was looked for. From a seat, none nearer: a picture up
	// close is a blur next to a real head.)
	const tried = (step: number) => {
		const nearer = shot && !sat ? Math.max(0, step - COARSEST_NEAR + 1) : 0;
		pictured(Math.max(foot / PICTURED_PX / 1.2 ** nearer, NEAREST));
		return fits(step);
	};
	let step = Math.max(0, own.coarser - 1);
	if (tried(step)) {
		while (step > 0 && tried(step - 1)) {
			step -= 1;
		}
		if (step > 0) {
			tried(step);
		}
	} else {
		do {
			step += 1;
		} while (!tried(step));
	}
	own.coarser = step;
	// Each kind of body as fine together, the first of them here - the
	// bodies in the one half of the buffer, the heads in the other.
	let bodies = 0;
	let heads = 0;
	for (let k = 0; k < counts.length - 1; k++) {
		const many = counts[k]!;
		if (k % N_MODELS < N_BODIES) {
			counts[k] = bodies;
			bodies += many;
		} else {
			counts[k] = heads;
			heads += many;
		}
	}
	for (let s = 0; s < n; s++) {
		const i = seen[s]!;
		const { who, row, at, face } = people[i]!;
		const light = down * (row === undefined ? 1 : (lit?.[row] ?? 1));
		const size = who.mirror ? -who.size : who.size;
		const o = i * PLACED;
		const from = placed[o + FROM]!;
		// (Nearer the camera than his middle: his knees and his feet out in
		// front of him, over the seat he is in; from behind, all but in it.)
		let nearer = 0;
		if (keptBody[s]! >= 0 || keptHead[s]! >= 0) {
			const x = eye[0]! - at.x;
			const y = eye[1]! - at.y;
			const ahead = (x * face.x + y * face.y) / (Math.hypot(x, y) || 1);
			nearer =
				0.15 +
				(from < SAT_POSES ? 1.2 : 0.3) * Math.max(ahead, 0) +
				0.4 * Math.sqrt(Math.max(1 - ahead * ahead, 0));
		}
		if (keptBody[s]! >= 0) {
			pictures.add(
				shot!,
				keptBody[s]!,
				placed,
				o,
				o + TURNED,
				o,
				size,
				nearer,
				OWN.has(BODIES[who.body]!) ? MODE_OWN : MODE_SHOES,
				i,
				light / LIT_MOST,
			);
		} else if (!headOnly[s]) {
			const bodyKey = keys[s * 2]!;
			const set = bodyKey < FINER * N_MODELS ? p.fine! : p.base;
			const b = set.models[who.body]!;
			const points = b.start - b.first;
			put(
				counts[bodyKey]! * EACH,
				o,
				o + TURNED,
				size,
				points + from * b.n,
				points + placed[o + TO]! * b.n,
				placed[o + PART]!,
				i,
				light,
				placed[o + BENT]!,
			);
			counts[bodyKey]! += 1;
		}
		const { tall } = p.base.models[who.body]!;
		if (keptHead[s]! >= 0) {
			pictures.add(
				shot!,
				keptHead[s]!,
				placed,
				o + HEAD_AT,
				o + HEAD_TURNED,
				o,
				size * tall,
				nearer + 0.1,
				MODE_HEAD,
				i,
				light / LIT_MOST,
			);
			continue;
		}
		const headKey = keys[s * 2 + 1]!;
		const hs = headKey < FINER * N_MODELS ? p.fine! : p.base;
		const h = hs.models[N_BODIES + who.head]!;
		put(
			HALF + counts[headKey]! * EACH,
			o + HEAD_AT,
			o + HEAD_TURNED,
			size * tall,
			h.start - h.first,
			h.start - h.first,
			0,
			i,
			light,
		);
		counts[headKey]! += 1;
	}
	gl.bindBuffer(gl.UNIFORM_BUFFER, p.cast);
	gl.bufferData(gl.UNIFORM_BUFFER, castNow, gl.DYNAMIC_DRAW);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(true);
	gl.disable(gl.BLEND);
	gl.disable(gl.CULL_FACE);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, own.colors);
	gl.activeTexture(gl.TEXTURE2);
	gl.bindTexture(gl.TEXTURE_3D, toneOn(gl)!);
	const block = (heads: boolean) => {
		gl.bindBufferRange(
			gl.UNIFORM_BUFFER,
			CAST_AT,
			p.cast,
			heads ? HALF : 0,
			MOST * EACH,
		);
	};
	// (`counts` has where each kind ends now: it begins where the one before
	// it, of the bodies or of the heads, ended.)
	for (const heads of [false, true]) {
		block(heads);
		let first = 0;
		let on: Set | undefined;
		for (let l = 0; l < LEVELS; l++) {
			const set = l < FINER ? p.fine : p.base;
			if (!set) {
				continue;
			}
			const from = l * N_MODELS + (heads ? N_BODIES : 0);
			const kinds = heads ? HEADS.length : N_BODIES;
			let any = false;
			for (let k = 0; k < kinds; k++) {
				firsts[k] = first;
				any ||= counts[from + k]! > first;
				first = Math.max(first, counts[from + k]!);
			}
			if (!any) {
				continue;
			}
			if (on !== set) {
				on = set;
				taken(gl, set, m);
				const unit = heads ? p.headUnit : p.unit;
				if (set.unit !== unit) {
					set.unit = unit;
					gl.uniform1f(set.prog.u("uUnit"), unit);
				}
			}
			gl.uniform1iv(set.prog.u("uFirst"), firsts);
			for (let k = 0; k < kinds; k++) {
				const many = counts[from + k]! - firsts[k]!;
				if (many <= 0) {
					continue;
				}
				const level =
					set.models[heads ? N_BODIES + k : k]!.levels[
						l < FINER ? l : l - FINER
					]!;
				const draw = (from: number, n: number, people: number) => {
					if (n > 0 && people > 0) {
						draws.add(n, (level.first + from) * (set.wide ? 4 : 2), people);
					}
				};
				// (Those with legs first of them: see everybody.)
				const legged = whole[from + k]!;
				const spared = (level.legs / 3) * (many - legged);
				if (spared < (legged ? LEGS_WORTH : 1)) {
					draw(0, level.n, many);
				} else {
					const upper = level.n - level.legs;
					draw(0, upper, many);
					draw(upper, level.legs, legged);
				}
			}
			draws.draw(gl, set.wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT);
		}
	}
	if (shot && shown) {
		pictures.draw(gl, shot, shown, m, eye);
	}
	gl.bindVertexArray(null);
	gl.activeTexture(gl.TEXTURE0);
};
// (Each kind of them as fine as the rest: two draws of each at the most.)
const draws = new ManyDraws();
const taken = (gl: WebGL2RenderingContext, set: Set, m: Float32Array) => {
	gl.useProgram(set.prog.p);
	gl.bindVertexArray(set.vao);
	if (set.drawn) {
		gl.activeTexture(gl.TEXTURE3);
		gl.bindTexture(gl.TEXTURE_2D, set.drawn);
	}
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, set.points);
	if (set.m.some((v, i) => v !== m[i])) {
		set.m.set(m);
		gl.uniformMatrix4fv(set.prog.u("uM"), false, m);
	}
};
