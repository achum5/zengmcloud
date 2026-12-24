import { COURT_H, COURT_W } from "../../courtSpots.ts";
import { FLOOR_EDGE, FLOOR_LIGHTS } from "../arena.ts";
import { floorRing } from "../floorAround.ts";

// THE FLOOR AS IT IS LIT: the court's picture, and the floor round it, in
// the light baked on them and with what a varnished maple floor does with
// the lights over it - all in the one pass over each pixel of it that puts
// its picture down (the light was a second one, blended over all of it,
// till 2026-12-21, and the floor round the court was painted under the
// court too: a phone's card did the floor three times over).
//
// - Its boards (BOARD_FT wide, laid along the court, their ends anywhere):
//   each a shade of its own, and tipped a hair its own way - so a light in
//   the floor is not one clean spot, but broken up along the boards, as it
//   is on any real one. None where a board is less than a pixel, or on the
//   paint; how much of them there is, the picture's (see CourtPicture
//   boards): a floor whose picture has its own boards keeps those.
// - The lights in it: where the line from the eye, turned back up at the
//   floor, comes to the lights over the stands (see arena.ts FLOOR_LIGHTS)
//   - soft, drawn out toward the camera, more of them the lower it looks
//   across the floor (as any varnish). They slide along the floor as the
//   camera goes, as a reflection does.

// (Feet: a strip of an NBA floor is 2 1/4 inches; and about how long one
// runs before the next.)
const BOARD_FT = 2.25 / 12;
const BOARD_RUN = 5.2;
// How far from a board's own color its lightest and darkest are, all the
// way across; how far along the floor its tilt throws a light (feet, at the
// lights).
const BOARD_TONE = 0.075;
const BOARD_TIP = 1.5;
// The lights in the floor: how strong, how far off their row they still
// show (feet, at the lights: the length of the streak), how much of a gap
// there is between one lamp's and the next's.
const SHEEN = 0.3;
const SHEEN_LONG = 27;
const SHEEN_GAPS = 0.45;

const f = (x: number) => {
	const s = String(x);
	return /[.e]/.test(s) ? s : `${s}.0`;
};
const E = FLOOR_EDGE;
const L = FLOOR_LIGHTS;

export const FLOOR_VERT = `#version 300 es
in vec3 aPos;
in vec2 aUv;
uniform mat4 uM;
out vec2 vUv;
out vec2 vAt;
void main() {
	gl_Position = uM * vec4(aPos, 1.0);
	vUv = aUv;
	vAt = aPos.xy;
}`;
// (The baked light has the dark under each basket's stand in it: where the
// baskets hang, the floor there is as light as it is before the stands -
// this far out past the baseline, and this far either side of the middle.)
const STAND_SHADE = { out: 4.1, half: 2.75 };
export const FLOOR_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
in vec2 vAt;
uniform sampler2D uPic;
uniform vec4 uColor;
uniform float uPicOn;
// The light baked on the floor (over all of FLOOR_EDGE), once it is in: how
// much lighter or darker this building's floor is (0: not in yet).
uniform sampler2D uLight;
uniform float uLit;
// (1: no baskets stand on it - see STAND_SHADE.)
uniform float uBare;
// Where the camera is; how strong the lights are in the floor, and how
// much of its boards there is to see.
uniform vec3 uEye;
uniform float uSheen;
uniform float uBoards;
out vec4 o;
float hash(vec2 p) {
	vec3 q = fract(vec3(p.xyx) * 0.1031);
	q += dot(q, q.yzx + 33.33);
	return fract((q.x + q.y) * q.z);
}
void main() {
	vec4 c = uPicOn > 0.5 ? texture(uPic, vUv) : uColor;
	if (uSheen <= 0.0) {
		o = c;
		return;
	}
	// (A board's own number, 0 to 1 - a half where they are too small on the
	// picture to tell apart.)
	float across = vAt.y * ${f(1 / BOARD_FT)};
	float row = floor(across);
	float seen = clamp(1.7 - 1.3 * fwidth(across), 0.0, 1.0);
	float own = (hash(vec2(row, floor(vAt.x * ${f(1 / BOARD_RUN)} + hash(vec2(row, 7.0)) * 9.0))) - 0.5) * seen;
	// (Bare wood: paint covers the boards' own color, not their tilt.)
	float wood = clamp((c.r - c.b) * 5.0, 0.0, 1.0) * clamp(1.6 - (c.r - c.g) * 4.0, 0.0, 1.0);
	c.rgb *= 1.0 + own * ${f(BOARD_TONE)} * uBoards * mix(0.15, 1.0, wood);
	if (uLit > 0.0) {
		vec2 by = vAt;
		if (uBare > 0.5 && abs(by.y - ${f(COURT_H / 2)}) < ${f(STAND_SHADE.half)}) {
			by.x = clamp(by.x, ${f(-STAND_SHADE.out)}, ${f(COURT_W + STAND_SHADE.out)});
		}
		c.rgb *= texture(uLight, (by - vec2(${f(E.x0)}, ${f(E.y0)})) * vec2(${f(1 / (E.x1 - E.x0))}, ${f(1 / (E.y1 - E.y0))})).rgb * uLit;
	}
	vec3 v = vec3(vAt, 0.0) - uEye;
	vec2 up = vAt + v.xy * (${f(L.z)} / uEye.z);
	float off = min(abs(up.y - ${f(L.far)}), abs(up.y - ${f(L.near)})) * ${f(1 / SHEEN_LONG)};
	float lamp = 0.5 + 0.5 * cos((up.x - ${f(L.x0)} + own * ${f(BOARD_TIP)} * mix(0.4, 1.0, wood)) * ${f((2 * Math.PI) / L.gap)});
	// (More of it the flatter it is looked at: Schlick's, over what there is
	// from straight above.)
	float flat5 = 1.0 - uEye.z / length(v);
	float glare = uSheen * (0.55 + 3.0 * flat5 * flat5 * flat5);
	float sheen = exp(-off * off) * mix(${f(1 - SHEEN_GAPS)}, 1.0, lamp * lamp) * glare * (1.0 + own * 0.2);
	o = vec4(c.rgb + (vec3(1.0, 0.985, 0.95) - c.rgb * 0.8) * min(sheen, 0.85), 1.0);
}`;
export const FLOOR_SHEEN = SHEEN;

// THE FLOOR ROUND THE COURT, WITHOUT WHAT THE COURT'S PICTURE COVERS: from
// its outline (see floorRing) in to `hole` - a strip of points, an outer one
// and the inner one under it by turns, each side straight between two of
// them (a pair at each corner of either). All of it (a fan's points from its
// middle), with no hole.
type Rect = { x0: number; y0: number; x1: number; y1: number };
export const aroundStrip = (
	corner: number,
	hole: Rect | undefined,
): { pts: { x: number; y: number }[]; fan: boolean } => {
	const ring = floorRing(E, corner);
	const mid = { x: (E.x0 + E.x1) / 2, y: (E.y0 + E.y1) / 2 };
	if (!hole) {
		return { pts: [mid, ...ring, ring[0]!], fan: true };
	}
	// (Both outlines go once round the hole's middle.)
	const c = { x: (hole.x0 + hole.x1) / 2, y: (hole.y0 + hole.y1) / 2 };
	const corners = [
		{ x: hole.x0, y: hole.y0 },
		{ x: hole.x1, y: hole.y0 },
		{ x: hole.x1, y: hole.y1 },
		{ x: hole.x0, y: hole.y1 },
	];
	const angles = [
		...new Set(
			[...ring, ...corners].map((p) => Math.atan2(p.y - c.y, p.x - c.x)),
		),
	].sort((a, b) => a - b);
	const pts: { x: number; y: number }[] = [];
	for (const a of [...angles, angles[0]!]) {
		const d = { x: Math.cos(a), y: Math.sin(a) };
		// (Out along it to the outline: past the side of it it crosses.)
		let out = 0;
		for (let i = 0; i < ring.length; i++) {
			const p = ring[i]!;
			const q = ring[(i + 1) % ring.length]!;
			const ex = q.x - p.x;
			const ey = q.y - p.y;
			const den = d.x * ey - d.y * ex;
			if (Math.abs(den) < 1e-9) {
				continue;
			}
			const px = p.x - c.x;
			const py = p.y - c.y;
			const s = (px * ey - py * ex) / den;
			const u = (px * d.y - py * d.x) / den;
			if (s > 0 && u >= -1e-6 && u <= 1 + 1e-6) {
				out = Math.max(out, s);
			}
		}
		const inn = Math.min(
			(hole.x1 - hole.x0) / 2 / Math.max(Math.abs(d.x), 1e-9),
			(hole.y1 - hole.y0) / 2 / Math.max(Math.abs(d.y), 1e-9),
		);
		pts.push(
			{ x: c.x + d.x * out, y: c.y + d.y * out },
			{ x: c.x + d.x * inn, y: c.y + d.y * inn },
		);
	}
	return { pts, fan: false };
};
