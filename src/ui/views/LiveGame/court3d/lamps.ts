import type { Pt3 } from "./geometry.ts";
import { KEY_LEFT, KEY_TOWARD } from "./meshOcclude.ts";
import { LIGHTS } from "./skin.ts";

// THE LAMPS OF A PLACE, and what they put on whoever is in it. In a game the
// men are under the building's rows of lights (see skin.ts LIGHTS), the
// same wherever they stand; in a room of its own - a press conference, a
// plane, a locker room, a draft's stage (see scene.ts Venue) - under what
// lamps that room has, where they hang in it.
//
// Each man's share is worked out once a frame, where he is (litBy), and
// boiled down to what a cameraman would call it: a KEY (the lamps on the
// side of him the camera sees, as one: which way, what color, how soft), a
// BACK LIGHT (those behind him, on his edge), and the light off everything
// else (his front, the ceiling, the floor). His paint reads it (see
// meshGl.ts realLit) as the few numbers it is, whatever lamps the room has:
// no lamp costs a pixel anything.

type Rgb = readonly [number, number, number];

export type Lamp = {
	// Where it is (feet, the scene's) - or which way it is, from everywhere
	// in the room (a wall of windows, a grid of lamps in the ceiling).
	at?: readonly [number, number, number];
	way?: readonly [number, number, number];
	// A line of them, from `at` to here (a strip along a cabin, a row of
	// windows): as near him as it comes.
	to?: readonly [number, number, number];
	// Or set by the camera (a studio's): so far to its right, toward it, up.
	set?: readonly [number, number, number];
	// The light it gives (as LIGHTS: 1 a white light, 0.86 about the
	// building's over the floor) - `at` one, so many feet from it.
	color: Rgb;
	reach?: number;
	// How big it is (feet from its middle to its edge): the bigger, the
	// softer.
	size?: number;
	// Aimed: at a point, and all of it within the first of these from there
	// (feet), none past the second.
	aim?: {
		to: readonly [number, number, number];
		within: readonly [number, number];
	};
};
export type Lamps = {
	lamps: readonly Lamp[];
	// The light off the ceiling and off the floor, all round; and from in
	// front of him, off the room the camera is in.
	roof: Rgb;
	floor: Rgb;
	front: Rgb;
};

// WHAT HE IS LIT BY, as his paint has it: seven of four numbers. The key -
// which way (so much up, toward the camera, to its right) and how far round
// his skin it reaches; its color, and 1 if his eyes have its glint where it
// is (0: over him); the back light - which way, and how strong the key is
// (of the building's), for what of it shines off him; its color, and how much of it
// is on him, not only along his edge; then the light in front of him, off
// the roof and off the floor (the first's last: how light all of it is on a
// face turned to the camera, of the building's).
export const LIT_FLOATS = 28;
export const LIT_FACE = 19;
export const LIT_GLSL = `
uniform vec4 uLamps[${LIT_FLOATS / 4}];
// A way given as uLamps has them, in whatever frame these are.
vec3 lampWay(vec3 k, vec3 v, vec3 right, vec3 up) {
	vec3 hv = v - up * dot(v, up);
	float hl = length(hv);
	hv = hl > 1e-4 ? hv / hl : vec3(0.0);
	return up * k.x + hv * k.y + normalize(right - up * dot(right, up)) * k.z;
}
`;

const lum = (c: Rgb) => c[0] * 0.2126 + c[1] * 0.7152 + c[2] * 0.0722;
const LEVEL: Pt3 = { x: 0, y: 0, z: 0 };
// (Its way across the floor.)
const flat = (x: number, y: number, out: Pt3) => {
	const l = Math.hypot(x, y);
	out.x = l > 1e-4 ? x / l : 0;
	out.y = l > 1e-4 ? y / l : 0;
	return out;
};
const step = (a: number, b: number, x: number) => {
	const t = Math.min(1, Math.max(0, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};
const put = (out: Float32Array, k: number, c: ArrayLike<number>, g = 1) => {
	for (let i = 0; i < 3; i++) {
		out[k * 4 + i] = c[i]! * g;
	}
};
// A face turned to the camera, so lit: its light from the front, from all
// round, and from the key (see realLit).
const FACE_NK = 1.25;
const faceLight = (out: Float32Array) => {
	const at = (k: number) =>
		out[k * 4]! * 0.2126 + out[k * 4 + 1]! * 0.7152 + out[k * 4 + 2]! * 0.0722;
	const key = Math.max(0, (out[1]! + out[3]!) / (1 + out[3]!)) * FACE_NK;
	return at(4) + (at(5) + at(6)) / 2 + at(1) * key;
};

// (The building's: the same for everyone - see realLit.)
const underBuilding = (s0: number, out: Float32Array) => {
	const l = Math.sqrt(
		1 + KEY_TOWARD ** 2 + KEY_LEFT ** 2 - 2 * KEY_TOWARD * KEY_LEFT * s0,
	);
	out[0] = 1 / l;
	out[1] = KEY_TOWARD / l;
	out[2] = -KEY_LEFT / l;
	out[3] = LIGHTS.wrap;
	put(out, 1, LIGHTS.over, LIGHTS.gain);
	out[7] = 0;
	const b = Math.hypot(0.7, 1);
	out[8] = 0.7 / b;
	out[9] = -1 / b;
	out[10] = 0;
	out[11] = 1;
	// (A white edge, none of it on him: the lights across the court are far
	// off.)
	out[12] = 1;
	out[13] = 1;
	out[14] = 1;
	out[15] = 0;
	put(out, 4, LIGHTS.front, LIGHTS.gain);
	put(out, 5, LIGHTS.roof, LIGHTS.gain);
	put(out, 6, LIGHTS.floor, LIGHTS.gain);
	out[LIT_FACE] = 1;
	out[23] = 0;
	out[27] = 0;
	return out;
};
export const BUILDING_LIT = underBuilding(0, new Float32Array(LIT_FLOATS));
const FACE = faceLight(BUILDING_LIT);
const KEY_LUM = lum(LIGHTS.over) * LIGHTS.gain;

// (A lamp this far round to his front or his back - its way's part toward
// the camera - is a key, or a back light: the ones over him some of each.)
const FRONT = [-0.35, 0.35] as const;
// (How far round him the light of a lamp reaches for how big it looks from
// where he is, over LIGHTS.wrap; and for lamps all over the place.)
const SOFT = { size: 0.5, most: 0.3, spread: 0.35 } as const;
// (The light of a lamp on a ball of him, over all of it: a quarter.)
const SPREAD = 0.3;

const hv = { ...LEVEL };
const side = { ...LEVEL };
const sums = {
	key: new Float64Array(8),
	back: new Float64Array(8),
};
// Somebody (or something) at `at`, the camera that way from him (`toward`)
// and its `right` (all in the scene): what he is lit by, written into
// `out`. No lamps: the building's.
export const litBy = (
	place: Lamps | undefined,
	at: Pt3,
	toward: readonly [number, number, number],
	right: readonly [number, number, number],
	out: Float32Array,
): Float32Array => {
	flat(toward[0], toward[1], hv);
	flat(right[0], right[1], side);
	const s0 = hv.x * side.x + hv.y * side.y;
	if (!place) {
		return underBuilding(s0, out);
	}
	const { key, back } = sums;
	key.fill(0);
	back.fill(0);
	for (const lamp of place.lamps) {
		let x: number;
		let y: number;
		let z: number;
		let far = 1;
		let k = 1;
		if (lamp.at) {
			x = lamp.at[0] - at.x;
			y = lamp.at[1] - at.y;
			z = lamp.at[2] - at.z;
			if (lamp.to) {
				const dx = lamp.to[0] - lamp.at[0];
				const dy = lamp.to[1] - lamp.at[1];
				const dz = lamp.to[2] - lamp.at[2];
				const t = Math.min(
					1,
					Math.max(
						0,
						-(x * dx + y * dy + z * dz) / (dx * dx + dy * dy + dz * dz),
					),
				);
				x += dx * t;
				y += dy * t;
				z += dz * t;
			}
			far = Math.max(Math.hypot(x, y, z), 0.5);
			const reach = lamp.reach ?? 10;
			// (A line's light goes off with how far it is, not with that by
			// itself.)
			k = lamp.to
				? reach / Math.max(far, reach * 0.75)
				: (reach / Math.max(far, reach * 0.4)) ** 2;
		} else if (lamp.set) {
			const [r, t, u] = lamp.set;
			far = Math.hypot(r, t, u);
			x = side.x * r + hv.x * t;
			y = side.y * r + hv.y * t;
			z = u;
		} else {
			[x, y, z] = lamp.way ?? [0, 0, 1];
			far = Math.hypot(x, y, z) || 1;
		}
		x /= far;
		y /= far;
		z /= far;
		if (lamp.aim) {
			const { to, within } = lamp.aim;
			k *=
				1 -
				step(
					within[0],
					within[1],
					Math.hypot(at.x - to[0], at.y - to[1], (at.z - to[2]) * 0.5),
				);
		}
		if (k < 1e-3) {
			continue;
		}
		const l = lum(lamp.color) * k;
		const soft = lamp.at ? Math.min(1, (lamp.size ?? 0.5) / far) : 0.5;
		const f = step(FRONT[0], FRONT[1], x * hv.x + y * hv.y);
		for (const [s, w] of [
			[key, f],
			[back, 1 - f],
		] as const) {
			if (w > 0) {
				s[0]! += x * l * w;
				s[1]! += y * l * w;
				s[2]! += z * l * w;
				s[3]! += l * w;
				s[4]! += lamp.color[0] * k * w;
				s[5]! += lamp.color[1] * k * w;
				s[6]! += lamp.color[2] * k * w;
				s[7]! += soft * l * w;
			}
		}
	}
	put(out, 4, place.front);
	put(out, 5, place.roof);
	put(out, 6, place.floor);
	for (const [s, k] of [
		[key, 0],
		[back, 2],
	] as const) {
		const o = k * 4;
		const long = Math.hypot(s[0]!, s[1]!, s[2]!);
		if (long < 1e-4) {
			// (None there: over him, dark.)
			out[o] = 1;
			out[o + 1] = 0;
			out[o + 2] = 0;
			out[o + 3] = LIGHTS.wrap;
			put(out, k + 1, [0, 0, 0]);
			continue;
		}
		const x = s[0]! / long;
		const y = s[1]! / long;
		// (As much up, toward the camera and to its right as makes it: those
		// two not always quite square on to one another.)
		const a = x * hv.x + y * hv.y;
		const b = x * side.x + y * side.y;
		const det = Math.max(1 - s0 * s0, 0.05);
		out[o] = s[2]! / long;
		out[o + 1] = (a - s0 * b) / det;
		out[o + 2] = (b - s0 * a) / det;
		// (Lamps on every side of him are no one lamp: as much of their light
		// as pulls one way is it, the rest from all round him.)
		const one = long / s[3]!;
		put(out, k + 1, [s[4]!, s[5]!, s[6]!], one);
		for (let c = 0; c < 3; c++) {
			const rest = s[4 + c]! * (1 - one) * SPREAD;
			out[20 + c]! += rest;
			out[24 + c]! += rest * 0.5;
			if (k === 0) {
				out[16 + c]! += rest;
			}
		}
		out[o + 3] =
			LIGHTS.wrap +
			Math.min(
				SOFT.most,
				SOFT.size * (s[7]! / s[3]!) + SOFT.spread * (1 - one) - 0.2,
			);
	}
	// (What of the key shines on him, as bright as it is.)
	out[11] = (out[4]! * 0.2126 + out[5]! * 0.7152 + out[6]! * 0.0722) / KEY_LUM;
	out[7] = 1;
	out[15] = 1;
	out[LIT_FACE] = faceLight(out) / FACE;
	out[23] = 0;
	out[27] = 0;
	return out;
};
