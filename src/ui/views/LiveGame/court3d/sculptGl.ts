import { cardCanvas, gl2Of, type PicCanvas } from "./canvases.ts";
import type { Camera } from "./camera.ts";
import { FLAT, SIDES_END } from "./clothPrint.ts";
import type { PlayerState } from "./evaluate.ts";
import type { Look } from "./figure.ts";
import {
	BALL_SHEEN,
	CHANNEL,
	CURVE_NEAR,
	CURVE_OUT,
	facingCamera,
	HELD,
	LEATHER,
	PEBBLE_H,
	PEBBLE_K,
	type PrintLevel,
} from "./gameBall.ts";
import { BALL_MAP_N } from "./gpu/ballMap.ts";
import { KEY_LEFT, KEY_TOWARD } from "./meshOcclude.ts";
import { SKIN_REGION_GLSL } from "./skin.ts";
import {
	ART_H,
	ART_PANELS,
	ART_SWATCHES,
	ART_W,
	type ArtWrap,
	type KitArt,
	laidPremultiplied,
} from "./kitArt.ts";
import {
	CANVAS_STRIPE,
	EYELET,
	GARB,
	MESH_KINDS,
	MESH_SS,
	meshReady,
	SHOE_PANEL,
	SHOE_PART,
	SHOE_TONE,
	shoeShapeOf,
	TEE_HEM,
	THIGH_OUT,
} from "./meshBody.ts";
import {
	MESH_COL_UNIT,
	MESH_LAY,
	MESH_MAIN,
	MESH_VERT,
	meshDraw,
	type MeshDrawn,
	type MeshGl,
	meshGlOk,
	meshGlStart,
	REAL_CLOTH,
	REAL_LEATHER,
	REAL_SKIN,
	SHOE_UNIT,
} from "./meshGl.ts";
import type { Body } from "./poses.ts";
import {
	SEAM_ON_DARK,
	type ShoeArt,
	shoeArtFor,
	shoeTopOf,
} from "./shoeArt.ts";
import { SHOE_LONG } from "./shoeLook.ts";
import { SHOE_GLSL } from "./shoeLook.ts";
import { OWN_KIT } from "./ownKit.ts";
import { STAFF_GARB, STAFF_PAINT, STAFF_TIE } from "./staffWear.ts";
import {
	STREET_BOTTOM_GARB,
	STREET_CODE,
	STREET_GARB,
	STREET_INNER,
	STREET_JACKET_GARB,
	STREET_PAINT,
	STREET_STYLE,
	STREET_TOP_GARB,
} from "./streetWear.ts";
import {
	BACK_LIGHT,
	BALL,
	bigSheet,
	sheetPixels,
	sheetUploaded,
	build,
	CAM_BODY,
	CAM_BODY_RGB,
	CAM_LENS,
	CAM_LENS_RGB,
	CLOTH,
	FORE,
	G_ARM,
	G_BALL,
	G_FINGER,
	G_HAND,
	GROUPS,
	HAND,
	heldSurface,
	hemOf,
	LIGHT,
	MESH_KEEPS,
	NAIL,
	NECK,
	CLOTH_EDGE,
	NECK_OUT,
	NECK_RISE,
	NECK_SIDES,
	paletteOf,
	wornOn,
	RICH,
	RS,
	SHIN,
	SHINE_AT,
	SOCK_STRIPE,
	FINGER_LENS,
	HAND_L,
	TAPE,
	TAPE_RGB,
	TAPED_BONE,
	THUMB,
	SHOE,
	SHORTS,
	T_ZIP,
	THIGH,
	TONGUE,
	TONGUE_UP,
	TORSO,
	TOWEL,
	TOWEL_RGB,
	TURN_STEPS,
	UPPER,
	type Built,
	type RGB,
} from "./sculpt.ts";
import {
	ARM_PIECES,
	LEG_PIECES,
	SOCK_PIECE,
	UNDERSHIRT,
	WORN_GLSL,
	WORN_PIECES,
	wornReach,
} from "./worn.ts";

// HIS BODY UNDER HIS UNIFORM MADE AS CLOTH: bare this far in from the
// painted jersey's neck past its trim (heights - see kitCloth below).
export const KIT_UNDER = 0.012;
// (And his chest, his side and his shoulder this far in under it from its
// armholes: what shows in through them is him, however his shoulder goes
// - not a patch of his jersey's color on his skin where the painted one's
// armhole was drawn, the cloth's own edge off it.)
export const KIT_UNDER_ARM = 0.008;
// (How far up his torso the cloth's collar is cut behind, of it - however
// deep his chest, where the painted neck goes up with it.)
const NAPE = 1.033;

// ONE PLAYER, SCULPTED ON THE GRAPHICS CARD - the same body sculpt.ts makes
// a pixel at a time on the page, made there instead.
//
// Sculpting a man's new pose is most of what a frame costs (see sprite.ts
// and farm.ts): every pixel of his sprite asks every mass near it, on the
// page's thread or a hand's. The arithmetic is the same for every pixel,
// which is what a graphics card is for - so here his masses, as sculpt.ts
// builds them, are handed to it as numbers (a small table of them) and a
// fragment shader does shade's work and paint's for all his pixels at once:
// the nearest mass, the joints melting, what he wears there, the two tones
// of light, the fine line where he passes in front of himself. A second
// pass lays the dark rim round him (see sprite.ts rim) - his body on the
// left of the sheet, and beside it whatever goes over his head.
//
// Just the pixels round what is drawn of him are read back (a small sheet
// of them, top row first) and finished as the page's own picture of him is
// (see sprite.ts glShape) - his head drawn on him there.
//
// The page's own sculptor stays the word on what he looks like: this is
// held to it (see glAgrees), and is not used where it can't be - no WebGL2,
// a card that isn't one (software drawing would be slower than the page),
// the context lost - or where it turns out no faster (see glTook).

// ---- the table of masses ------------------------------------------------------

// A mass a row: thirteen texels of it (see packMasses). Under them, which
// joint melts which two groups (a row a group), and the joints.
const TEX_W = 16;
const MAX_MASSES = 112;
const JOIN_OF_ROW = MAX_MASSES;
const JOINS_ROW = JOIN_OF_ROW + GROUPS;
const JOINS_PER_ROW = TEX_W;
const MAX_JOINS = JOINS_PER_ROW * 4;
const TEX_H = JOINS_ROW + MAX_JOINS / JOINS_PER_ROW;
const RAD_AT = 6;

// ---- what else the shader is told (uP) ----------------------------------------

const names = [
	"RT",
	"DN",
	// (w: kap.)
	"TW",
	// zs, the fine line's width, how far a mass reaches, his height
	"MISC",
	// waist, band, strap, side
	"CUT0",
	// top, pit, neckIn, vAt
	"CUT1",
	// backAt, trim, his shin's length, sole
	"CUT2",
	// hipStripe, open, his torso's length, his thigh's
	"CUT3",
	// His jersey's neck (see sculpt.ts Cut): how round, its point's depth,
	// how far out it reaches, its trim's width (times the cut's: 0, the
	// armholes')
	"NECK",
	// hipW, ankleR, where a quarter-zip's zip stops, his shorts' hem
	"BODY",
	"PEL",
	"SPINE",
	"FW",
	// outfit, shirt, tie, stripes
	"FLAG0",
	// sides, zip, short sleeves, a picture wrapped round him
	"FLAG1",
	// no shirt, lettering, turned at the waist, the trim's width
	// (times the cut's; below 0, a picture with a neck trim of its own)
	"FLAG2",
	// up in front of his face: right arm, left arm, the ball; -
	"LATE",
	// the same color as his jersey: stripes, sides, tie, shirt
	"SAME0",
	// the same as his jersey: trim; as his skin: sock; sole as shoe; his shoes
	// leather, not knit
	"SAME1",
	// his skin showing (right, then left): upper arm, forearm, leg; -
	"SKIN_R",
	"SKIN_L",
	"C_JERSEY",
	"C_TRIM",
	"C_SHORTS",
	"C_BAND",
	"C_STRIPE",
	"C_SKIN",
	"C_PALM",
	"C_SOCK",
	"C_SHOE",
	"C_SOLE",
	"C_TREAD",
	"C_ACCENT",
	"C_LACES",
	"C_LEGS_R",
	"C_LEGS_L",
	"C_UPPER_R",
	"C_UPPER_L",
	"C_FORE_R",
	"C_FORE_L",
	"C_SHIRT",
	"C_TIE",
	"C_STRIPES",
	"C_SIDES",
	"C_LAPEL",
	"PN_R",
	"PN_L",
	// The ball in his hands: cos and sin of its turn, its print's strength,
	// its grain's fineness
	"HELD0",
	// its grain's strength, half a channel's width, how dark, the print's size
	"HELD1",
	// A wrap (jersey, then shorts): a, b, top, bottom
	"WJ0",
	// band y, band h, turn, frontS
	"WJ1",
	// sideF
	"WJ2",
	"WS0",
	"WS1",
	"WS2",
	// The picture: its scale, its width, the rows of it that are uniform
	"ART",
	// The lettering: the sheet's width and height, its pixels to a foot, aS
	"SHEET0",
	// u0, a row of the sheet on the big one, how many times it is shrunk
	"SHEET1",
	// His shoe and a real shoe's picture on it (see shoeArt.ts): how high
	// it stands at its collar, the picture's width (0: none) and height (less
	// than 0: it says whose color each place is, not which);
	// and how high again as a share of his height - less than 0 on canvas
	// shoes, not leather
	"SHOE_ART",
	// The stripes round the top of his socks: how many, the first's color and
	// the second's (each 0xRRGGBB); 1 if there are marks on his gear (see
	// gearMarks.ts)
	"SOCK",
	// WHAT HE WEARS ON HIS ARMS AND LEGS (see worn.ts): each piece's place
	// along the limb, its color (0xRRGGBB and 1 more, 0 none), what it is made
	// of - on his right arm, his right leg, his left arm, his left leg.
	"WORN",
	...Array.from(
		{ length: WORN_PIECES * 2 - 1 },
		(_, i) => `WORN${i + 1}` as const,
	),
	// From where to where anything at all is worn on his right arm and leg, and
	// on his left (see worn.ts wornReach).
	"REACH_R",
	"REACH_L",
	// The color of his tape (0xRRGGBB and 1 more, 0 white); the fingers taped
	// on his right hand and his left (see sculpt.ts tapedFinger); the color of
	// the T-shirt under his jersey (0xRRGGBB and 1 more, 0 none: see
	// meshBody.ts GARB)
	"MORE",
] as const;
type Name = (typeof names)[number];
const U = Object.fromEntries(names.map((n, i) => [n, i])) as Record<
	Name,
	number
>;
const NP = names.length;
// Where in a man's numbers (paintParams' params) the size his lettering's
// sheet is read at is: how many times the big sheet is shrunk (see
// gpu/men.ts SHEET_COARSE).
export const SHEET_LOD_AT = U.SHEET1 * 4 + 2;
// (And where what he wears on his arms and legs is: see worn.ts.)
export const WORN_AT = U.WORN;
export const REACH_AT = U.REACH_R;
export const MORE_AT = U.MORE;
// (Read this many sizes finer than that: a pixel of the sheet to each of the
// picture's is his number already half run together with what is round it -
// it falls between two of them, and the picture is smoothed again over the
// screen's, a third more of them on a phone. Finer still, it shimmers.)
const SHEET_SHARPER = 0.5;
// (And what he is in one color each: see gpu/men.ts drawCasts.)
export const COLOR_AT = {
	skin: U.C_SKIN * 4,
	top: U.C_JERSEY * 4,
	bottoms: U.C_SHORTS * 4,
	shoe: U.C_SHOE * 4,
} as const;

const f1 = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
// (A number for each of a player's street clothes - see streetWear.ts
// STREET_GARB - as GLSL, by garb: 0 for the rest.)
const byGarb = (m: Partial<Record<keyof typeof STREET_GARB, number>>) =>
	Object.entries(m).reduceRight(
		(rest, [g, x]) =>
			`garb == ${STREET_GARB[g as keyof typeof STREET_GARB]} ? ${f1(x!)} : (${rest})`,
		"0.0",
	);
// (A pebble's reach, a little over: see pebbles.)
const PEBBLE_REACH = 0.63;
const v3 = (c: readonly number[]) => `vec3(${c.map(f1).join(", ")})`;

const VERT = `#version 300 es
void main() {
	vec2 p = vec2(float((gl_VertexID << 1) & 2), float(gl_VertexID & 2));
	gl_Position = vec4(p * 2.0 - 1.0, 0.0, 1.0);
}`;

// The game ball (see gameBall.ts ballSurface): what the paint below has of
// it, and the loose ball's own (see gpu/pen.ts) - given uP[HELD0], uP[HELD1],
// uPrint and atan2s.
export const BALL_GLSL = `// ---- the game ball in his hands (see gameBall.ts ballSurface) -----------------

float channelDistance(vec3 p) {
	float ax = abs(p.x);
	float rho = acos(min(1.0, ax));
	float phi = atan2s(abs(p.y), abs(p.z));
	float c = cos(phi);
	float want = ${f1(CURVE_NEAR)} + ${f1(CURVE_OUT)} * c * c;
	float slope = (${f1(CURVE_OUT)} * sin(2.0 * phi)) / max(0.2, sin(rho));
	float curved = abs(rho - want) / sqrt(1.0 + slope * slope);
	return min(abs(p.y), min(ax, curved));
}
float grainAt(vec3 p, float k) {
	uint h = (uint(int(floor(p.x * k))) * 0x27d4eb2du)
		^ (uint(int(floor(p.y * k))) * 0x165667b1u)
		^ (uint(int(floor(p.z * k))) * 0x5bd1e995u);
	h = (h ^ (h >> 15)) * 0x2c1b3c6du;
	h ^= h >> 13;
	return float(h & 0xffu) / 127.5 - 1.0;
}
vec4 printAt(float u, float v) {
	float n = uP[HELD1].w;
	float fx = ((u + 1.0) / 2.0) * n - 0.5;
	float fy = ((1.0 - v) / 2.0) * n - 0.5;
	float x0 = floor(fx);
	float y0 = floor(fy);
	if (x0 < 0.0 || y0 < 0.0 || x0 >= n - 1.0 || y0 >= n - 1.0) {
		return vec4(0.0);
	}
	float tx = fx - x0;
	float ty = fy - y0;
	ivec2 at = ivec2(int(x0), int(y0));
	return texelFetch(uPrint, at, 0) * (1.0 - tx) * (1.0 - ty)
		+ texelFetch(uPrint, at + ivec2(1, 0), 0) * tx * (1.0 - ty)
		+ texelFetch(uPrint, at + ivec2(0, 1), 0) * (1.0 - tx) * ty
		+ texelFetch(uPrint, at + ivec2(1, 1), 0) * tx * ty;
}
// (The print laid on c at p - see gameBall.ts paintPrint.)
vec3 printOn(vec3 c, vec3 p) {
	float printK = uP[HELD0].z;
	if (uP[HELD1].w > 0.0 && printK > 0.0 && (p.x > 0.12 || p.x < -0.12)) {
		bool front = p.x > 0.0;
		float u = front ? -p.z : p.z;
		if (front || p.y > 0.08) {
			vec4 pr = printAt(u, p.y) * printK;
			if (pr.a > 0.001) {
				c = c * (1.0 - pr.a) + pr.rgb * 255.0;
			}
		}
	}
	return c;
}
vec3 ballSurface(vec3 p, float pixel) {
	vec3 c = printOn(${v3(LEATHER)}, p);
	if (uP[HELD1].x > 0.0) {
		c *= 1.0 + grainAt(p, uP[HELD0].w) * uP[HELD1].x;
	}
	float d = channelDistance(p);
	float reach = uP[HELD1].y + pixel * 0.5;
	if (d < reach) {
		float e = min(1.0, (reach - d) / max(pixel, 1e-3)) * uP[HELD1].z;
		c += (${v3(CHANNEL)} - c) * e;
	}
	return c;
}

// ---- the game ball as built in Blender (gpu/ballMap.ts), on the card ---------
#ifdef REAL_HANDS
#define BALL_MAP 1
#endif
#ifdef BALL_MAP
uniform highp samplerCube uBallMap;
// The leather's color (0 - 255: its season's - see gameBall.ts BALL_ERAS);
// w 1 once the map is on the card (till then its channels worked out here).
uniform vec4 uBallLeather;
// (Its channels' color: see gameBall.ts channelFor.)
uniform vec3 uBallChannel;
// (The ball in his hands, as paint leaves it for the light: which way it
// faces there, how much of it is leather, how much its pebbles show.)
vec3 ballNrm;
float ballLea;
float ballPeb;
#ifndef REAL_HANDS
// A pebble's place in its cell of them (0 - 1 each way).
vec3 pebbleAt(ivec3 c) {
	uvec3 q = uvec3(c) * uvec3(1597334673u, 3812015801u, 2798796415u);
	uint h = (q.x ^ q.y ^ q.z) * 1597334673u;
	return vec3(uvec3(h, h * 16807u, h * 48271u) >> 8u) / 16777216.0;
}
// THE PEBBLES at p (as ball.py raises them: a dome round each point of a
// cell, a crease where two meet): how they rise there, the ball's frame,
// per its radius; how high (1: a pebble's top).
vec4 pebbles(vec3 p) {
	vec3 q = p * ${f1(PEBBLE_K)};
	vec3 cf = floor(q);
	vec3 f = q - cf;
	ivec3 ci = ivec3(cf);
	float best = 1e9;
	vec3 bd = vec3(0.0);
	// (Only the cells a pebble's reach - 0.62 - gets into: one whose point
	// is further off than that raises nothing here, nearest or not. The
	// same pebbles, a good part of the work.)
	ivec3 lo = ivec3(lessThan(f, vec3(${f1(PEBBLE_REACH)}))) * -1;
	ivec3 hi = ivec3(greaterThan(f, vec3(${f1(1 - PEBBLE_REACH)})));
	for (int k = lo.z; k <= hi.z; k++) {
		for (int j = lo.y; j <= hi.y; j++) {
			for (int i = lo.x; i <= hi.x; i++) {
				ivec3 o = ivec3(i, j, k);
				vec3 d = vec3(o) + pebbleAt(ci + o) - f;
				float dd = dot(d, d);
				if (dd < best) {
					best = dd;
					bd = d;
				}
			}
		}
	}
	float dist = sqrt(best);
	float t = clamp((0.62 - dist) / 0.42, 0.0, 1.0);
	float rise = t > 0.0 && t < 1.0 && dist > 1e-5
		? 6.0 * t * (1.0 - t) / (0.42 * dist)
		: 0.0;
	return vec4(bd * rise * ${f1(PEBBLE_K)}, t * t * (3.0 - 2.0 * t));
}
#endif
// THE BALL AT p (a point on it, its frame): its color before the light
// (0 - 255); which way it faces there (its frame), how much of it is
// leather, how much its pebbles show (1: each a few pixels across - too
// small to see, they only spread its sheen: see ballLit). pixel: the
// angle one pixel spans there, the way it is foreshortened; fine, the
// other way (1 / its radius, px).
vec3 ballLook(vec3 p, float pixel, float fine, out vec3 n, out float leather, out float pebbled) {
	vec3 c;
	if (uBallLeather.w > 0.5) {
		// (Read as fine as the pixel is across its narrow way, a little
		// finer: the channels stay lines as long as they can.)
		vec4 m = textureLod(uBallMap, p, max(0.0, log2(fine * ${f1(BALL_MAP_N / 2)}) - 1.0));
		n = normalize(p + m.rgb * 2.0 - 1.0);
		leather = clamp(m.a * 1.25, 0.0, 1.0);
		c = mix(uBallChannel, uBallLeather.rgb, m.a * 1.25);
	} else {
		float d = channelDistance(p);
		float reach = uP[HELD1].y + pixel * 0.5;
		float e = d < reach ? min(1.0, (reach - d) / max(pixel, 1e-3)) * uP[HELD1].z : 0.0;
		n = p;
		leather = 1.0 - e;
		c = mix(uBallLeather.rgb, uBallChannel, e);
	}
	c = printOn(c, p);
	pebbled = 0.0;
#ifndef REAL_HANDS
	// (Not in his hands: the hands' paint kept lean - it is drawn over all
	// of each man's hands - and a ball held that near the camera is rare.)
	float cell = 1.0 / (${f1(PEBBLE_K)} * pixel);
	if (cell > 0.8 && leather > 0.01) {
		pebbled = smoothstep(0.8, 2.4, cell) * leather;
		vec4 pb = pebbles(p);
		vec3 g = pb.xyz * ${f1(PEBBLE_H)};
		n = normalize(n - (g - n * dot(g, n)) * pebbled);
		// (The creases between them a shade darker.)
		c *= 1.0 + (pb.w - 0.6) * 0.16 * pebbled;
	}
#endif
	return c;
}
// LIT AS THE BUILDING'S LIGHTS LIGHT IT - the lights that light the men
// (see meshGl.ts realLit: the same rows of them over the floor, the roof's
// light all round, the floor's warm light from under it, the lights across
// the court catching its far edge): c its color (0 - 255), n which way it
// faces there, v toward the camera, right and up - all in any one frame -
// leather and pebbled as ballLook has them. The leather's sheen soft and
// wide where its pebbles are too small to see (they spread it), the rows of
// lights over the floor in its top; the rubber all but dull. 0 - 255.
vec3 ballLit(vec3 c, vec3 n, vec3 v, vec3 right, vec3 up, float leather, float pebbled) {
	v = normalize(v);
	vec3 hv = v - up * dot(v, up);
	float hl = length(hv);
	hv = hl > 1e-4 ? hv / hl : vec3(0.0);
	vec3 side = normalize(right - up * dot(right, up));
	vec3 K = normalize(up + hv * ${f1(KEY_TOWARD)} - side * ${f1(KEY_LEFT)});
	vec3 F = normalize(hv + up * 0.3);
	vec3 B = normalize(up * 0.7 - hv);
	vec3 alb = pow(clamp(c / 255.0, 0.0, 1.0), vec3(2.2));
	float nk = dot(n, K);
	float key = max(0.0, (nk + 0.1) / 1.1);
	float fill = max(0.0, (dot(n, F) + 0.25) / 1.25);
	float u = dot(n, up);
	vec3 amb = mix(vec3(0.075, 0.06, 0.045), vec3(0.17, 0.175, 0.19), u * 0.5 + 0.5);
	vec3 col = alb * (amb + vec3(0.3, 0.3, 0.31) * fill + vec3(0.86, 0.84, 0.8) * key) * 1.12;
	float ndv = max(0.0, dot(n, v));
	float fr = pow(1.0 - ndv, 4.0);
	col += (alb * 0.6 + 0.4) * fr * max(0.0, dot(n, B)) * 0.16;
	float e = mix(${f1(BALL_SHEEN.wide)}, ${f1(BALL_SHEEN.tight)}, pebbled);
	vec3 h = normalize(K + v);
	float sp = pow(max(0.0, dot(n, h)), e) * (e + 8.0) / 25.0
		* mix(${f1(BALL_SHEEN.wideK)}, ${f1(BALL_SHEEN.tightK)}, pebbled);
	vec3 rr = reflect(-v, n);
	float roof = smoothstep(0.35, 1.0, dot(rr, up));
	col += vec3(0.95, 0.93, 0.88)
		* (sp * step(0.0, nk) + roof * (${f1(BALL_SHEEN.roof)} + ${f1(BALL_SHEEN.roofEdge)} * fr))
		* mix(${f1(BALL_SHEEN.rubber)}, 1.0, leather);
	vec3 over = max(col - 0.75, 0.0);
	col = min(col, 0.75) + 0.25 * (1.0 - exp(-over / 0.25));
	return pow(clamp(col, 0.0, 1.0), vec3(1.0 / 2.2)) * 255.0;
}
#endif

`;

// (What both of the card's sculptors are told - his masses' table, the
// sheets he is painted from, the numbers above - and the paint they share:
// see meshGl.ts for the other, and gpu/men.ts for the game drawn all in one
// picture.)
export const PAINT_HEAD = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
${names.map((n, i) => `#define ${n} ${i}`).join("\n")}
uniform sampler2D uM;
uniform sampler2D uSheet;
uniform sampler2D uArt;
uniform sampler2D uPrint;
uniform sampler2D uShoe;
uniform sampler2D uMarks;
uniform vec4 uP[${NP}];
uniform vec3 uT[${(TURN_STEPS + 1) * 3}];
uniform int uN;
precision highp usampler2D;
`;
export const PAINT_COMMON = `const float PI = 3.141592653589793;
const float ZT = 0.9;
const vec3 LIGHT = ${v3(LIGHT)};

vec4 M(int c, int i) { return texelFetch(uM, ivec2(c, i), 0); }
float RAD(int i, int j) {
	return texelFetch(uM, ivec2(${RAD_AT} + (j >> 2), i), 0)[j & 3];
}
float smin(float a, float b, float k) {
	float h = max(k - abs(a - b), 0.0) / k;
	return min(a, b) - (h * h * k) / 4.0;
}
float atan2s(float y, float x) {
	return (x == 0.0 && y == 0.0) ? 0.0 : atan(y, x);
}

struct Hit { float s; float z; float hx; float hy; float hn; float t; float r; };

// What mass i has to say about the pixel at p (false: nothing).
bool hit(int i, vec2 p, float margin, float zs, out Hit h, out vec4 m2) {
	vec4 m3 = M(3, i);
	if (p.x < m3.y - margin || p.x > m3.w + margin || p.y < m3.z - margin) {
		return false;
	}
	vec4 m4 = M(4, i);
	if (p.y > m4.x + margin) {
		return false;
	}
	vec4 m0 = M(0, i);
	vec4 m1 = M(1, i);
	float raw = m1.x > 1e-6
		? ((p.x - m0.x) * m0.z + (p.y - m0.y) * m0.w) / m1.x
		: 0.0;
	float t = clamp(raw, 0.0, 1.0);
	float ex = p.x - (m0.x + m0.z * t);
	float ey = p.y - (m0.y + m0.w * t);
	float dist = sqrt(ex * ex + ey * ey);
	float fi = t * ${f1(RS)};
	int i0 = int(fi);
	float r;
	if (i0 >= ${RS}) {
		r = RAD(i, ${RS});
	} else {
		float ra = RAD(i, i0);
		r = ra + (RAD(i, i0 + 1) - ra) * (fi - float(i0));
	}
	float s = dist - r;
	if (m3.x > 0.5 && raw > 1.0) {
		s = max(s, (raw - 1.0) * m1.y);
		dist = min(dist, r);
	}
	if (s > margin) {
		return false;
	}
	float qn = dist < r ? dist / r : 1.0;
	float nz = sqrt(max(0.0, 1.0 - qn * qn));
	m2 = M(2, i);
	float z = m1.z + (m1.w - m1.z) * t - (nz * r * zs) / m2.x;
	float inv = dist > 1e-6 ? qn / dist : 0.0;
	h = Hit(s, z, ex * inv, ey * inv, nz, t, r);
	return true;
}

// ---- the uniform's picture (see kitArt.ts artAt, artColor) --------------------

// How wide a pixel of the picture he is drawn on is, on him (feet; 0, not
// known - its finest), as whoever paints him works it out (see gpu/men.ts);
// and how many of the picture's own pixels a foot of him has where artAt
// last found (the more of them, if across and up him differ): the picture
// shrunk to so many of them a pixel (see artTexImage), so a man far off is
// his jersey's and his shorts' colors as they blend, not a scatter of its
// pixels one by one.
float artPx = 0.0;
float artRate = 0.0;
// (So much of a pixel past an edge of something painted on him, d feet in
// from it: all or none of it where how wide a pixel is there is not known.
// His edges against what is behind him are smoothed by the card; a line on
// him only by this.)
float inkIn(float d) {
	return artPx > 0.0 ? clamp(d / artPx + 0.5, 0.0, 1.0) : d >= 0.0 ? 1.0 : 0.0;
}
// (His jersey and his shorts as they were cut - see gpu/men.ts: how far
// round their picture he is there - see clothPrint.ts - and how far across
// its front or its back, its own pixels.)
bool asCut = false;
vec3 cutAt = vec3(0.0);
vec2 artAt(int w, float U_, float S, float F, bool notSide) {
	vec4 w0 = uP[w];
	vec4 w1 = uP[w + 1];
	float sideF = uP[w + 2].x;
	float down = clamp((w0.z - U_) / (w0.z - w0.w), 0.0, 1.0);
	float y = w1.x + down * (w1.y - 1.0);
	if (asCut) {
		artRate = max(
			${f1(ART_PANELS.front.w / 2)} / w1.w,
			abs((w1.y - 1.0) / (w0.z - w0.w))
		);
		// (Over his armholes his jersey's front and back meet; and so do a
		// leg of his shorts', inside it.)
		bool meet = w == WJ0
			? U_ > ${f1(SIDES_END)} * uP[CUT3].z
			: abs(S) - ${f1(THIGH_OUT)} * max(0.0, -U_) < ${f1(FLAT[0])} * w1.w;
		return vec2(
			meet
				? F >= 0.0
					? ${f1(ART_PANELS.front.x + ART_PANELS.front.w / 2)} + cutAt.z
					: ${f1(ART_PANELS.back.x + ART_PANELS.back.w / 2)} - cutAt.z
				: fract(atan2s(cutAt.y, cutAt.x) * ${f1(1 / (2 * Math.PI))}) * ${f1(ART_W)},
			y
		);
	}
	float phi = abs(atan2s(S / w0.x, F / w0.y));
	float px;
	float pw;
	float across;
	if (notSide || phi <= w1.z || phi >= PI - w1.z) {
		bool front = notSide ? F >= 0.0 : phi <= w1.z;
		px = front ? ${f1(ART_PANELS.front.x)} : ${f1(ART_PANELS.back.x)};
		pw = front ? ${f1(ART_PANELS.front.w)} : ${f1(ART_PANELS.back.w)};
		across = (front ? S : -S) / w1.w;
		artRate = pw * 0.5 / w1.w;
	} else {
		px = S < 0.0 ? ${f1(ART_PANELS.right.x)} : ${f1(ART_PANELS.left.x)};
		pw = S < 0.0 ? ${f1(ART_PANELS.right.w)} : ${f1(ART_PANELS.left.w)};
		across = (S < 0.0 ? F : -F) / sideF;
		artRate = pw * 0.5 / sideF;
	}
	artRate = max(artRate, abs((w1.y - 1.0) / (w0.z - w0.w)));
	return vec2(clamp(px + (across * 0.5 + 0.5) * pw, px, px + pw - 1.0), y);
}
// (rgb as it is painted, 0-255; a how much of it there is - at lod, the
// picture shrunk to half so many times: see artTexImage.)
vec4 artColor(vec2 at, float lod) {
	float s = uP[ART].x;
	vec4 c = textureLod(
		uArt,
		vec2(
			(at.x * s + s * 0.5) / uP[ART].y,
			clamp(at.y * s + s * 0.5, 0.5, uP[ART].z - 0.5) / uP[ART].z
		),
		lod
	);
	if (c.a < 0.004) {
		return vec4(0.0);
	}
	return vec4(c.rgb * 255.0 / c.a, c.a);
}
vec3 artOver(int w, float U_, float S, float F, bool notSide, vec3 c) {
	vec2 at = artAt(w, U_, S, F, notSide);
	vec4 a = artColor(at, artPx > 0.0 ? log2(max(1.0, artRate * uP[ART].x * artPx)) : 0.0);
	return a.a <= 0.0 ? c : c + (a.rgb - c) * a.a;
}

${BALL_GLSL}// ---- what he wears ------------------------------------------------------------

vec3 ink;
bool cloth;
// (So much lighter or darker there: see sculpt.ts CLOTH.)
float tone;
// Which part of his shoe a point of the mesh's shoe is on (meshBody.ts
// SHOE_PARTS) - and on its sole, how far above the outsole's top edge (on
// a panel which one, on an eyelet 1 at its hole), and how far up the sole:
// -1, a shoe of masses, painted round its axis.
int shoePart = -1;
float shoeTread = 0.0;
float shoeUp = 0.0;
// Which garment of his uniform a point of the mesh is in (meshBody.ts
// GARB): his jersey, his shorts, his thigh under them - -1, his body. And
// how far it is from the garment's open edges (heights: its neck and
// armholes, a jersey's).
int garb = -1;
float garbEdge = 9.0;
// (And a point of his uniform's shorts, where it is on them as he stands -
// his hips alone carrying it: see meshBody.ts meshTrunkOf.)
vec3 garbAt = vec3(0.0);
// AN OFFICIAL'S OR A COACH'S CLOTHES MADE AS CLOTH (see staffWear.ts): which
// (1 an official's, 2 a suit, 3 a quarter-zip; 0 none) and its two colors
// (0xRRGGBB and 1 more; 0 none - see staffOpt); what is painted where on a
// point of one (heights: see STAFF_PAINT); and how wide a pixel is there
// (feet).
int staff = 0;
float staffA = 0.0;
float staffB = 0.0;
float garbMark = 0.0;
// (And how far from its neck, a jersey's.)
float garbNeck = 9.0;
float staffPx = 0.0;
// HIS UNIFORM MADE AS CLOTH (see meshGl.ts KIT_CLOTH_OPT): his body under
// it painted as under it - no trim of its own; round his neck, his skin
// for a way in from the painted jersey's neck, past its trim (KIT_UNDER),
// where the cloth's sits lower and leaves him bare; and the rest the
// jersey, so that wherever he shows through it, it is what shows.
bool kitCloth = false;
// How far in under his jersey made as cloth a point of his trunk or his
// shoulder is (heights; 0 or less, out from under it - see meshBody.ts
// UNDER_IN).
float kitIn = 9.0;
vec3 hexRgb(float v) {
	return vec3(floor(v / 65536.0), mod(floor(v / 256.0), 256.0), mod(v, 256.0));
}
// How much of a pixel at x is on lines w wide every pitch (feet) - where
// they are too fine to see, as much as they cover of it.
float onLines(float x, float pitch, float w) {
	float d = abs(fract(x / pitch + 0.5) - 0.5) * pitch;
	float px = max(staffPx, 1e-4);
	float on = clamp((w * 0.5 - d) / px + 0.5, 0.0, 1.0);
	return mix(on, w / pitch, clamp(px / pitch * 2.0 - 0.5, 0.0, 1.0));
}
// How much of his elbow's or his knee's own skin a spot is, o off the
// joint: all of it round it, none so far off along the limb (l), either
// way. (Counted from the end of its own piece only, what of his shin's skin
// goes up past his knee was all of it, as far up as it went: a dark saw's
// edge round the back of his leg, 2026-12-21.)
float byJoint(vec3 o, vec3 l) {
	return clamp(1.0 - abs(dot(o, l)) / (dot(l, l) * ${f1(CLOTH.jointSpan)}), 0.0, 1.0);
}
// A suit's cloth at x across it and y up it (feet): its check (a 1970s
// plaid: a windowpane, a fainter line beside each of its lines) and its
// pinstripes, over c.
vec3 suitCloth(vec3 c, float x, float y) {
	if (staffA > 0.0) {
		vec3 k = hexRgb(staffA - 1.0);
		float a = max(onLines(x, 0.24, 0.018), onLines(y, 0.24, 0.018));
		float b = max(onLines(x + 0.035, 0.24, 0.008), onLines(y + 0.035, 0.24, 0.008));
		c = mix(c, k, max(a * 0.85, b * 0.45));
	}
	if (staffB > 0.0) {
		c = mix(c, hexRgb(staffB - 1.0), onLines(x, 0.05, 0.006) * 0.8);
	}
	return c;
}
// (A stripe so far round his thigh either side of straight out: how much of
// a pixel is on it, a point r from its middle, out of that to his side.)
float stripeIn(float side, float r) {
	return inkIn((side - 0.95 * r) * ${f1(1 / Math.sqrt(1 - 0.95 ** 2))});
}
// His uniform's shorts: the stripe down each side of them is sewn on them
// - on the side of his thigh as it hangs when he stands (out to his side
// as it goes down: THIGH_OUT), wherever his thigh is turned under them now.
// (A point of them as he stands: so far up his spine from his hips, to his
// left, forward.)
// How much of a pixel is on it.
float sideStripe(float U_, float S, float F) {
	float sg = S < 0.0 ? -1.0 : 1.0;
	vec3 q = vec3(U_, S - sg * uP[BODY].x, F);
	vec3 d = normalize(vec3(-1.0, sg * ${f1(THIGH_OUT)}, 0.0));
	vec3 o = q - d * dot(q, d);
	return stripeIn(o.y * sg, length(o));
}

// A PLAYER'S STREET CLOTHES MADE AS CLOTH (see streetWear.ts): told so by
// what he is drawn in (staff: STREET_CODE) - a top in his shirt's color, a
// bottom in his shorts'. What is painted on them, heights: see
// STREET_PAINT. (A line w wide d from where it runs: so much of a pixel
// there on it - a line too fine to see as faint as it is thin.)
float streetLine(float d, float w) {
	float px = max(staffPx / uP[MISC].w, 1e-5);
	return clamp((w * 0.5 - abs(d)) / px + 0.5, 0.0, 1.0) * min(1.0, w / px);
}
// (Ribbing - a sweatshirt's collar, hem and cuffs, a jogger's cuffs and
// waistband: a shade darker, its ribs round it - a the way round, n of
// them - where they are big enough to see.)
float streetRib(float a, float n) {
	float px = staffPx / uP[MISC].w;
	return -0.05 + 0.035 * sin(a * n) * clamp(1.0 - px / 0.0035, 0.0, 1.0);
}
// (What a jacket made with what it is worn over shows of that: see
// streetWear.ts STREET_OVER - in its own color; a T-shirt's collar, hem
// and cuffs.)
vec3 streetUnder() {
	return staffA > 0.0 ? hexRgb(staffA - 1.0) : vec3(236.0, 235.0, 230.0);
}
bool streetOver() {
	return garbMark < ${f1(STREET_INNER.at)}
		&& (${STREET_INNER.garbs.map((g) => `garb == ${g}`).join(" || ")});
}
float streetTeeEdge(float e) {
	return e < ${f1(TEE_HEM.width)}
		? -${f1(TEE_HEM.tone)}
		: e < ${f1(TEE_HEM.width + TEE_HEM.line)} ? -${f1(TEE_HEM.tone * 2.4)} : 0.0;
}
// (What else his top and his bottom are painted as: see streetWear.ts
// STREET_STYLE.)
int streetTopStyle() {
	return int(staffB + 0.5) & 15;
}
int streetBottomStyle() {
	return int(staffB + 0.5) >> 4;
}
// (Bands w wide every pitch, d across them: so much of a pixel on one - as
// faint as they are thin where too fine to see, as onLines.)
float streetBands(float d, float pitch, float w) {
	float px = max(staffPx / uP[MISC].w, 1e-5);
	float x = abs(fract(d / pitch + 0.5) - 0.5) * pitch;
	float on = clamp((w * 0.5 - x) / px + 0.5, 0.0, 1.0);
	return mix(on, w / pitch, clamp(px / pitch * 2.0 - 0.5, 0.0, 1.0));
}
// (A pocket sewn on - x across it from its side, y down it from its top -
// so wide, so tall: a shade lighter, stitched round its sides and its
// foot, its top turned over and hemmed. True on it.)
bool streetPocket(float x, float y, float w, float h) {
	float L = ${f1(STREET_PAINT.line)};
	if (x < -L || x > w + L || y < -L || y > h + L) {
		return false;
	}
	float across = step(0.0, x) * step(x, w);
	float sides = max(streetLine(x, L), streetLine(x - w, L)) * step(0.0, y) * step(y, h);
	tone -= 0.12 * max(sides, streetLine(y - h, L) * across)
		+ 0.16 * streetLine(y, L) * across
		+ 0.06 * streetLine(y - 0.006, L) * across;
	bool on = x > 0.0 && x < w && y > 0.0 && y < h;
	if (on) {
		tone += 0.025;
	}
	return on;
}
// (Its flap over its top, so tall, buttoned in its middle in this color.)
void streetFlap(float x, float y, float w, float h, vec3 button) {
	float L = ${f1(STREET_PAINT.line)};
	if (x < -L || x > w + L || y < -L || y > h + L * 2.0) {
		return;
	}
	if (x > 0.0 && x < w && y > 0.0 && y < h) {
		tone += 0.035;
	}
	tone -= 0.15 * max(
		max(streetLine(x, L), streetLine(x - w, L)) * step(0.0, y) * step(y, h),
		max(streetLine(y, L), streetLine(y - h - L * 0.5, L * 2.0)) * step(0.0, x) * step(x, w)
	);
	float b = length(vec2(x - w * 0.5, y - h * 0.6));
	float r = ${f1(STREET_PAINT.buttons[1])};
	if (b < r) {
		ink = button;
		tone = 0.04 - 0.15 * b / r;
	}
}
// (Round a limb - P on it, from A to B: how far along it from A; how far
// across it, and out, from the side of it away from him - his arm or his
// leg as it is at rest.)
vec3 streetRoundLimb(vec3 P, vec3 A, vec3 B) {
	vec3 ax = normalize(B - A);
	vec3 o = P - A;
	float along = dot(o, ax);
	vec3 r = o - ax * along;
	vec3 lat = vec3(0.0, A.y > uP[PEL].y ? 1.0 : -1.0, 0.0);
	vec3 w = lat - ax * dot(lat, ax);
	float wl = length(w);
	vec3 out_ = wl > 1e-3 ? w / wl : normalize(cross(ax, vec3(1.0, 0.0, 0.0)));
	return vec3(along, dot(r, normalize(cross(ax, out_))), dot(r, out_));
}
// (A zip up his middle - aS from it, u up him - from so high up him, its
// pull so high.)
void streetZip(float aS, float u, float from, float pullAt) {
	float px = staffPx / uP[MISC].w;
	float z = streetLine(aS, ${f1(STREET_PAINT.zip)}) * step(from, u);
	if (z > 0.0) {
		ink = mix(ink, ink * 0.5 + 12.0, z);
		tone = mix(tone, -0.02 + 0.06 * step(0.5, fract(u / 0.0026)) * clamp(1.0 - px / 0.0013, 0.0, 1.0), z);
	}
	float pull = length(vec2(aS * 1.6, u - pullAt));
	if (pull < 0.006) {
		ink = vec3(70.0, 70.0, 74.0);
		tone = 0.05;
	}
}
// A flannel's check, x round him and y up him (heights): his shirt's color
// checked in its trim's - all of it where they cross - a fine light line
// through each square.
vec3 streetCheck(float x, float y) {
	float p = ${f1(STREET_PAINT.check)};
	float a = streetBands(x, p, p * 0.5);
	float b = streetBands(y, p, p * 0.5);
	vec3 c = mix(uP[C_JERSEY].rgb, uP[C_TRIM].rgb, 0.45 * (a + b) + 0.1 * a * b);
	float f = max(streetBands(x + p * 0.5, p, 0.0024), streetBands(y + p * 0.5, p, 0.0024));
	return mix(c, c * 0.6 + 100.0, 0.3 * f);
}
// (How tall a jacket's ribbing is at its hem and cuffs - its binding, a
// quilted one's - and its knit or not.)
float streetRibOf() {
	return ${byGarb(STREET_PAINT.ribs)};
}
bool streetKnit() {
	return (garb == ${STREET_GARB.track} && streetTopStyle() != ${STREET_STYLE.top.quarterZip})
		|| garb == ${STREET_GARB.bomber} || garb == ${STREET_GARB.varsity};
}
// (A varsity jacket's ribbing striped round in the color of its sleeves, so
// far in from its edge.)
void streetVarsityRib(float e) {
	if (garb == ${STREET_GARB.varsity}) {
		float k = max(
			streetLine(e - ${f1(STREET_PAINT.varsityStripes[0])}, ${f1(STREET_PAINT.varsityStripes[2])}),
			streetLine(e - ${f1(STREET_PAINT.varsityStripes[1])}, ${f1(STREET_PAINT.varsityStripes[2])})
		);
		ink = mix(ink, uP[C_TRIM].rgb, k);
	}
}
// A jean jacket (see streetJacket): its twill, its collar, its waistband,
// the seam across his chest and back, its fronts double stitched in gold
// along each edge and buttoned on his right, its chest pockets' flaps.
void streetDenim(float u, float S, float F, float up) {
	float hgt = uP[MISC].w;
	float e = garbEdge;
	float L = ${f1(STREET_PAINT.line)};
	float aS = abs(S) / hgt;
	float px = staffPx / hgt;
	vec3 gold = vec3(196.0, 150.0, 86.0);
	float fine = clamp(1.0 - px / 0.0009, 0.0, 1.0);
	tone += 0.025 * sin((u + S / hgt) * 2600.0) * fine;
	float[4] O = float[4](${STREET_PAINT.denim.open.map(f1).join(", ")});
	if (up > -0.002) {
		tone = -0.03 - 0.1 * streetLine(up + 0.002, L);
		ink = mix(ink, gold, 0.7 * streetLine(e - 0.004, L));
		return;
	}
	float wb = u - O[3];
	float rib = streetRibOf();
	if (wb < rib) {
		tone -= 0.02;
	}
	float st = max(streetLine(wb - rib + 0.003, L), streetLine(wb - 0.003, L));
	float yoke = u - ${f1(STREET_PAINT.denim.yoke)};
	st = max(st, max(streetLine(yoke, L), streetLine(yoke - 0.004, L)));
	tone -= 0.06 * streetLine(yoke - 0.002, L) + 0.06 * streetLine(wb - rib, L);
	if (F > 0.0) {
		float t = clamp((O[1] - u) / (O[1] - O[3]), 0.0, 1.0);
		float d = aS - (O[0] + (O[2] - O[0]) * t);
		st = max(st, max(streetLine(d - 0.004, L), streetLine(d - 0.012, L)));
		// Its chest pockets' flaps.
		float[4] P_ = float[4](${STREET_PAINT.denim.flap.map(f1).join(", ")});
		float top = ${f1(STREET_PAINT.denim.yoke)} - P_[3];
		float x = aS - P_[0];
		float y = top - u;
		if (x > -L && x < P_[1] + L && y > -L && y < P_[2] + L) {
			float edge = max(
				max(streetLine(x, L), streetLine(x - P_[1], L)),
				max(streetLine(y, L), streetLine(y - P_[2], L))
			);
			if (x > 0.0 && x < P_[1] && y > 0.0 && y < P_[2]) {
				tone += 0.03;
			}
			tone -= 0.14 * edge;
			st = max(st, streetLine(y - P_[2] + 0.003, L) * step(0.0, x) * step(x, P_[1]));
			float b = length(vec2(x - P_[1] * 0.5, y - P_[2] * 0.6));
			if (b < 0.004) {
				ink = vec3(150.0, 108.0, 58.0);
				tone = 0.04 - 0.15 * b / 0.004;
				return;
			}
		}
		if (S < 0.0 && wb > rib * 0.5 && u < O[1] - 0.012) {
			float a = 0.055;
			float b = length(vec2(d - 0.008, (fract((wb - 0.008) / a) - 0.5) * a));
			if (b < 0.0045) {
				ink = vec3(150.0, 108.0, 58.0);
				tone = 0.04 - 0.15 * b / 0.0045;
				return;
			}
		}
	}
	ink = mix(ink, gold, 0.7 * st * fine + 0.35 * st * (1.0 - fine));
}
// A flannel shirt on a jean jacket's cut (see STREET_STYLE): checked, its
// collar turned down, stitched along its fronts and its hem, buttoned on
// his right; a seam across his back; its chest pockets cut across the
// check, a flap over each, buttoned.
void streetFlannel(float u, float S, float F, float up, float round) {
	float hgt = uP[MISC].w;
	float e = garbEdge;
	float L = ${f1(STREET_PAINT.line)};
	float aS = abs(S) / hgt;
	ink = streetCheck(round * ${f1(STREET_PAINT.chestR)}, u);
	if (up > -0.002) {
		tone = -0.02 - 0.1 * streetLine(up + 0.002, L) - 0.08 * streetLine(e - 0.005, L);
		return;
	}
	tone -= 0.08 * streetLine(e - 0.007, L);
	if (F <= 0.0) {
		tone -= 0.08 * streetLine(u - ${f1(STREET_PAINT.denim.yoke)}, L);
		return;
	}
	vec3 button = uP[C_TRIM].rgb * 0.75 + 30.0;
	float[4] P_ = float[4](${STREET_PAINT.denim.flap.map(f1).join(", ")});
	float x = aS - P_[0];
	float y = ${f1(STREET_PAINT.denim.yoke)} - P_[3] - u;
	if (streetPocket(x, y, P_[1], ${f1(STREET_PAINT.flannel.pocket)})) {
		ink = streetCheck((x + y) * 0.7071, (x - y) * 0.7071);
	}
	streetFlap(x, y, P_[1], P_[2], button);
	float[4] O = float[4](${STREET_PAINT.denim.open.map(f1).join(", ")});
	if (S < 0.0 && u > O[3] + 0.02 && u < O[1] - 0.012) {
		float t = clamp((O[1] - u) / (O[1] - O[3]), 0.0, 1.0);
		float d = aS - (O[0] + (O[2] - O[0]) * t);
		float a = ${f1(STREET_PAINT.buttons[0])};
		float r = ${f1(STREET_PAINT.buttons[1])};
		float b = length(vec2(d - 0.008, (fract((u - O[3] - 0.03) / a) - 0.5) * a));
		if (b < r) {
			ink = button;
			tone = 0.04 - 0.15 * b / r;
		}
	}
}
// A JACKET (see STREET_PAINT), on his trunk: its collar standing from where
// a crew collar is cut, its hem's ribbing or binding, zipped or snapped up
// his middle; a jean jacket open over a T-shirt, its seams and stitching.
void streetJacket(float U_, float S, float F, float round) {
	float hgt = uP[MISC].w;
	float e = garbEdge;
	float L = ${f1(STREET_PAINT.line)};
	float u = U_ / hgt + ${f1(STREET_PAINT.hipU)};
	float aS = abs(S) / hgt;
	if (streetOver()) {
		ink = streetUnder();
		tone = streetTeeEdge(e);
		return;
	}
	float up = u - (${f1(STREET_PAINT.crew[0])} - ${f1(STREET_PAINT.crew[1])} * F / hgt);
	float rib = streetRibOf();
	bool knit = streetKnit();
	if (garb == ${STREET_GARB.denim}) {
		if (streetTopStyle() == ${STREET_STYLE.top.flannel}) {
			streetFlannel(u, S, F, up, round);
		} else {
			streetDenim(u, S, F, up);
		}
		return;
	}
	if (up > -0.002) {
		// Its collar: knit and ribbed (a bomber's, a varsity's, a track
		// jacket's) or as the rest of it, sewn on at its foot, stitched round
		// its top.
		tone = knit ? streetRib(round, 140.0) : -0.02;
		tone -= 0.1 * streetLine(up + 0.002, L);
		if (!knit) {
			tone -= 0.06 * streetLine(e - 0.005, L);
		}
		streetVarsityRib(e);
	} else if (e < rib) {
		tone = knit ? streetRib(round, 140.0) : -0.04;
		streetVarsityRib(e);
	}
	tone -= 0.08 * streetLine(e - rib, L);
	if (F <= 0.0) {
		return;
	}
	if (garb == ${STREET_GARB.varsity}) {
		// Snapped up his middle: a placket either side of the snaps.
		float a = ${f1(STREET_PAINT.snaps.apart)};
		float d = length(vec2(aS, (fract((u - 0.47) / a) - 0.5) * a));
		float r = ${f1(STREET_PAINT.snaps.r)};
		tone -= 0.1 * streetLine(aS - 0.011, L);
		if (d < r && up < -0.004 && e > rib * 0.5) {
			ink = vec3(196.0, 194.0, 186.0);
			tone = 0.06 - 0.18 * d / r;
		}
		return;
	}
	// Zipped up his middle: its tape, its teeth (where big enough to see),
	// the pull at its top - a quarter-zip's down to its chest, stitched
	// either side of it and across its foot.
	float from = -1.0;
	if (garb == ${STREET_GARB.track} && streetTopStyle() == ${STREET_STYLE.top.quarterZip}) {
		from = ${f1(STREET_PAINT.quarterZip)};
		float on = step(from, u);
		tone -= 0.07 * streetLine(aS - 0.007, L) * on
			+ 0.1 * streetLine(u - from, L) * step(aS, 0.007);
	}
	streetZip(aS, u, from, ${f1(STREET_PAINT.crew[0])} + 0.01);
}
// His number and lettering where they are printed on him, over c: false
// where none are (see sculpt.ts bigSheet).
bool lettered(float U_, float S, float F, vec3 c) {
	if (uP[FLAG2].y < 0.5) {
		return false;
	}
	float sw = uP[SHEET0].x;
	float sAS = uP[SHEET0].w;
	float across = clamp(S / sAS, -1.0, 1.0);
	float th = F >= 0.0
		? asin(across)
		: (across < 0.0 ? -PI : PI) - asin(across);
	float x = mod(sw / 2.0 + th * sAS * uP[SHEET0].z, sw);
	float y = (uP[SHEET1].x - U_) * uP[SHEET0].z;
	if (y < 0.0 || y >= uP[SHEET0].y - 1.0) {
		return false;
	}
	vec4 t = textureLod(
		uSheet,
		vec2((x + 0.5) / sw, (y + 0.5) * uP[SHEET1].y),
		uP[SHEET1].z
	);
	if (t.a <= 0.004) {
		return false;
	}
	ink = c * (1.0 - t.a) + t.rgb * 255.0;
	return true;
}
// On his trunk: round, the way round him.
void streetTorso(float U_, float S, float F, float round) {
	cloth = true;
	float hgt = uP[MISC].w;
	float e = garbEdge;
	float mk = garbMark;
	float L = ${f1(STREET_PAINT.line)};
	if (garb >= ${STREET_BOTTOM_GARB[0]}) {
		ink = uP[C_SHORTS].rgb;
		tone = ${f1(CLOTH.shorts * 0.4)}
			* sin(round * ${f1(CLOTH.seat[0])} + U_ * ${f1(CLOTH.seat[1])});
		// Its waistband (a jean's stiff, the rest elastic, ribbed), a seam
		// along its foot.
		if (mk < ${f1(STREET_PAINT.band)}) {
			tone = garb == ${STREET_GARB.jeans} ? -0.04 : streetRib(round, 120.0);
		}
		tone -= 0.1 * streetLine(mk - ${f1(STREET_PAINT.band)}, L);
		float dn = mk - ${f1(STREET_PAINT.band)};
		int bs = streetBottomStyle();
		if (bs == ${STREET_STYLE.bottom.trackPants} && dn > 0.0 && abs(S) > abs(F)) {
			// Track pants' stripes, from under its band down his sides.
			float d = F / hgt;
			float w = ${f1(STREET_PAINT.legStripes[0])};
			float k = ${f1(STREET_PAINT.legStripes[1] / 2)};
			ink = mix(ink, uP[C_STRIPE].rgb, max(streetLine(d - k, w), streetLine(d + k, w)));
		}
		// A jean's fly: stitched down from its band beside his middle, round
		// at its foot - and down his middle, front and back, a seam. Its
		// pockets: in front cut round (chinos', slanting in), behind sewn on
		// (chinos', a welt across).
		if (garb == ${STREET_GARB.jeans}) {
			float x = S / hgt;
			float fly = F > 0.0 && dn > 0.0 && dn < 0.07
				? streetLine(x + 0.012 - 0.012 * smoothstep(0.045, 0.07, dn), L)
				: 0.0;
			tone -= 0.12 * max(fly, streetLine(x, L));
			if (dn <= 0.0) {
				return;
			}
			float r = abs(round) * ${f1(STREET_PAINT.hipR)};
			if (bs == ${STREET_STYLE.bottom.chinos}) {
				float[3] C_ = float[3](${STREET_PAINT.chinos.front.map(f1).join(", ")});
				float[3] B_ = float[3](${STREET_PAINT.chinos.back.map(f1).join(", ")});
				if (dn < C_[2]) {
					tone -= 0.14 * streetLine(r - mix(C_[0], C_[1], dn / C_[2]), L);
				}
				float welt = step(B_[0], r) * step(r, B_[0] + B_[1]);
				tone -= (0.16 * streetLine(dn - B_[2], L) + 0.06 * streetLine(dn - B_[2] - 0.004, L)) * welt;
				return;
			}
			float[3] J = float[3](${STREET_PAINT.jeans.front.map(f1).join(", ")});
			if (r < J[1] && dn < J[2]) {
				vec2 q = vec2((r - J[1]) / (J[1] - J[0]), dn / J[2]);
				tone -= 0.14 * streetLine((length(q) - 1.0) * min(J[1] - J[0], J[2]), L);
			}
			float[4] K = float[4](${STREET_PAINT.jeans.back.map(f1).join(", ")});
			streetPocket(r - K[0], dn - K[2], K[1], K[3]);
		}
		return;
	}
	ink = uP[C_JERSEY].rgb;
	tone = ${f1(CLOTH.jersey * 0.6)}
		* sin(round * ${f1(CLOTH.drape[0])} + U_ * ${f1(CLOTH.drape[2])});
	int ts = streetTopStyle();
	if (
		garb == ${STREET_GARB.tee}
		|| garb == ${STREET_GARB.shooter}
		|| (garb == ${STREET_GARB.crew} && (ts == ${STREET_STYLE.top.longSleeve} || ts == ${STREET_STYLE.top.printed}))
	) {
		// A T-shirt's collar's rib and its hem's stitching (as the one under
		// his jersey has them) - a long-sleeve's too; striped round him, or
		// a pocket over his heart.
		tone = e < ${f1(TEE_HEM.width)}
			? -${f1(TEE_HEM.tone)}
			: e < ${f1(TEE_HEM.width + TEE_HEM.line)} ? -${f1(TEE_HEM.tone * 2.4)} : tone;
		float u = U_ / hgt + ${f1(STREET_PAINT.hipU)};
		if (ts == ${STREET_STYLE.top.printed}) {
			// (His team's warm-up: its lettering printed on it, as on his
			// jersey - over his body, never folded into it.)
			lettered(U_, S, F, ink);
		} else if (ts == ${STREET_STYLE.top.striped} && e > ${f1(TEE_HEM.width)}) {
			ink = mix(ink, uP[C_TRIM].rgb, streetBands(u, ${f1(STREET_PAINT.teeStripes[0])}, ${f1(STREET_PAINT.teeStripes[1])}));
		} else if (ts == ${STREET_STYLE.top.pocket} && F > 0.0 && S > 0.0) {
			float[4] K = float[4](${STREET_PAINT.teePocket.map(f1).join(", ")});
			streetPocket(S / hgt - K[0], K[2] - u, K[1], K[3]);
		}
		return;
	}
	if (garb >= ${STREET_JACKET_GARB[0]} && garb < ${STREET_JACKET_GARB[1]}) {
		streetJacket(U_, S, F, round);
		return;
	}
	bool hood = garb == ${STREET_GARB.hoodie} && mk > 0.0;
	if (hood) {
		// A hoodie's hood, down: a shade darker in its folds, its rim
		// turned over, a seam where it is sewn on.
		tone = -0.03 - (e < 0.008 ? 0.04 : 0.0) - 0.1 * streetLine(mk, L);
		return;
	}
	// Ribbed at its collar and hem, a seam along each.
	if (e < ${f1(STREET_PAINT.rib)}) {
		tone = streetRib(round, 140.0);
	}
	tone -= 0.08 * streetLine(e - ${f1(STREET_PAINT.rib)}, L);
	if (garb != ${STREET_GARB.hoodie} || F <= 0.0) {
		return;
	}
	// Its strings, down from his throat either side of his middle.
	float aS = abs(S) / hgt;
	float down = (uP[CUT1].x - U_) / hgt - ${f1(STREET_PAINT.strings.from)};
	if (down > 0.0 && down < ${f1(STREET_PAINT.strings.long)}) {
		float on = streetLine(aS - ${f1(STREET_PAINT.strings.apart)}, ${f1(STREET_PAINT.strings.thick)});
		vec3 k = staffA > 0.0 ? hexRgb(staffA - 1.0) : ink * 0.82;
		if (down > ${f1(STREET_PAINT.strings.long - 0.008)}) {
			// (Its tips.)
			k *= 0.8;
		}
		ink = mix(ink, k, on);
		tone = mix(tone, 0.02, on);
	}
	if (ts == ${STREET_STYLE.top.zip}) {
		// (Zipped up: its pocket each side of the zip.)
		float u = U_ / hgt + ${f1(STREET_PAINT.hipU)};
		streetZip(aS, u, -1.0, ${f1(STREET_PAINT.crew[0])} - 0.03);
		if (aS < ${f1(STREET_PAINT.zip)}) {
			return;
		}
	}
	// Its pocket over its belly: so far over its hem, sewn on along its top
	// and its sides, its openings slanting in to its top.
	float up = e - ${f1(STREET_PAINT.pocket.over)};
	float T_ = ${f1(STREET_PAINT.pocket.tall)};
	float O_ = ${f1(STREET_PAINT.pocket.open)};
	float slant = clamp((up - (T_ - O_)) / O_, 0.0, 1.0);
	float hw = mix(${f1(STREET_PAINT.pocket.foot / 2)}, ${f1(STREET_PAINT.pocket.top / 2)}, slant);
	if (up > -L && up < T_ + L && aS < hw + L * 2.0) {
		float top = streetLine(up - T_, L) * step(aS, hw);
		float side = streetLine(aS - hw, L * (slant > 0.0 ? 2.5 : 1.0)) * step(0.0, up) * step(up, T_);
		float foot = streetLine(up, L) * step(aS, hw);
		if (up > 0.0 && up < T_ && aS < hw) {
			tone += 0.02;
		}
		tone -= 0.08 * max(top, foot) + (slant > 0.0 ? 0.22 : 0.08) * side;
	}
}
// A jacket's sleeve (a the way round it): a long-sleeve's it is worn over;
// a varsity's in the color of its trim, ribbed at its cuff in its own,
// striped; a track jacket's stripes down the outside of it; a jean
// jacket's buttoned cuff; a flannel's, checked.
void streetSleeve(vec3 P, vec3 A, vec3 B, float a) {
	float e = garbEdge;
	float L = ${f1(STREET_PAINT.line)};
	float hgt = uP[MISC].w;
	if (streetOver()) {
		ink = streetUnder();
		tone = streetTeeEdge(e);
		return;
	}
	float rib = streetRibOf();
	if (garb == ${STREET_GARB.varsity}) {
		ink = uP[C_TRIM].rgb;
		tone = 0.03;
	}
	if (garb == ${STREET_GARB.denim} && streetTopStyle() == ${STREET_STYLE.top.flannel}) {
		vec3 R_ = streetRoundLimb(P, A, B);
		ink = streetCheck(atan2s(R_.y, R_.z) * ${f1(STREET_PAINT.armR)}, R_.x / hgt);
		float c = ${f1(STREET_PAINT.flannel.cuff)};
		if (e < c) {
			tone -= 0.03;
		}
		tone -= 0.1 * streetLine(e - c, L) + 0.06 * streetLine(e - 0.004, L);
		return;
	}
	if (garb == ${STREET_GARB.denim}) {
		vec3 gold = vec3(196.0, 150.0, 86.0);
		float st = max(streetLine(e - rib + 0.003, L), streetLine(e - 0.003, L));
		ink = mix(ink, gold, 0.6 * st);
		tone -= 0.06 * streetLine(e - rib, L);
		return;
	}
	if (e < rib) {
		ink = uP[C_JERSEY].rgb;
		tone = streetKnit() ? streetRib(a, 36.0) : -0.04;
		streetVarsityRib(e);
	} else if (garb == ${STREET_GARB.track} && streetTopStyle() != ${STREET_STYLE.top.quarterZip}) {
		// (Down the outside of it, from his shoulder to its cuff: the side
		// of it away from him, his arm as it is at rest.)
		vec3 R_ = streetRoundLimb(P, A, B);
		float off = R_.y / hgt;
		float w = ${f1(STREET_PAINT.stripes.wide)};
		float k = ${f1(STREET_PAINT.stripes.apart / 2)};
		float on = max(streetLine(off - k, w), streetLine(off + k, w));
		ink = mix(ink, uP[C_TRIM].rgb, on * step(0.0, R_.z));
	}
	tone -= 0.08 * streetLine(e - rib, L);
}
// Down a limb (t along it from A, P on it): a sleeve, a leg - a thigh or
// not.
void streetLimb(vec3 P, vec3 A, vec3 B, float t, bool thigh) {
	cloth = true;
	vec3 o = P - A;
	float a = atan(o.y, o.x);
	float e = garbEdge;
	float L = ${f1(STREET_PAINT.line)};
	float hgt = uP[MISC].w;
	if (garb >= ${STREET_BOTTOM_GARB[0]}) {
		ink = uP[C_SHORTS].rgb;
		tone = ${f1(CLOTH.shorts * 0.6)} * sin(a * ${f1(CLOTH.legs[0])} + t * ${f1(CLOTH.legs[1])});
		int bs = streetBottomStyle();
		vec3 R_ = bs == 0 ? vec3(0.0) : streetRoundLimb(P, A, B);
		float off = R_.y / hgt;
		if (bs == ${STREET_STYLE.bottom.trackPants} && R_.z > 0.0) {
			// Track pants' stripes, down the outside of each leg.
			float w = ${f1(STREET_PAINT.legStripes[0])};
			float k = ${f1(STREET_PAINT.legStripes[1] / 2)};
			ink = mix(ink, uP[C_STRIPE].rgb, max(streetLine(off - k, w), streetLine(off + k, w)));
		} else if (bs == ${STREET_STYLE.bottom.cargo} && thigh && R_.z > 0.0) {
			// A cargo's pocket on the outside of his thigh, a flap over it.
			float[4] C_ = float[4](${STREET_PAINT.cargo.map(f1).join(", ")});
			float len = length(B - A) / hgt;
			float x = off + C_[2] * 0.5;
			float y = R_.x / hgt - C_[0] * len;
			streetPocket(x, y, C_[2], (C_[1] - C_[0]) * len);
			streetFlap(x, y, C_[2], C_[3], ink * 0.7);
		}
		if (garb == ${STREET_GARB.joggers}) {
			// Its cuffs ribbed.
			if (e < ${f1(STREET_PAINT.cuff)}) {
				tone = streetRib(a, 54.0);
			}
			tone -= 0.08 * streetLine(e - ${f1(STREET_PAINT.cuff)}, L);
		} else {
			// A jean's hem, or a pair of shorts', turned up and stitched.
			if (e < 0.012) {
				tone -= 0.03;
			}
			tone -= 0.1 * streetLine(e - 0.012, L);
		}
		return;
	}
	ink = uP[C_JERSEY].rgb;
	tone = 0.0;
	if (garb >= ${STREET_JACKET_GARB[0]} && garb < ${STREET_JACKET_GARB[1]}) {
		streetSleeve(P, A, B, a);
		return;
	}
	int ts = streetTopStyle();
	if (
		garb == ${STREET_GARB.tee}
		|| garb == ${STREET_GARB.shooter}
		|| (garb == ${STREET_GARB.crew} && (ts == ${STREET_STYLE.top.longSleeve} || ts == ${STREET_STYLE.top.printed}))
	) {
		tone = e < ${f1(TEE_HEM.width)}
			? -${f1(TEE_HEM.tone)}
			: e < ${f1(TEE_HEM.width + TEE_HEM.line)} ? -${f1(TEE_HEM.tone * 2.4)} : 0.0;
		if (ts == ${STREET_STYLE.top.striped} && e > ${f1(TEE_HEM.width)}) {
			// (Striped round his arm.)
			float along = dot(o, normalize(B - A)) / hgt;
			ink = mix(ink, uP[C_TRIM].rgb, streetBands(along, ${f1(STREET_PAINT.teeStripes[0])}, ${f1(STREET_PAINT.teeStripes[1])}));
		}
		return;
	}
	// A sweatshirt's or a hoodie's cuffs.
	if (e < ${f1(STREET_PAINT.rib)}) {
		tone = streetRib(a, 36.0);
	}
	tone -= 0.08 * streetLine(e - ${f1(STREET_PAINT.rib)}, L);
}

// The jersey, shirt or jacket at a point on his torso.
// How far a point of his jersey is from its neck (feet; < 0 in it), aS out
// from his middle, d below the tops of his shoulders, toFront how much of
// its front's cut there (see sculpt.ts neckDist, neckSides).
float neckDropAt(float aS, float neckIn, float vAt, float backAt, float toFront) {
	if (aS >= neckIn) {
		return 0.0;
	}
	float w = aS / neckIn;
	float bk = backAt * (1.0 - w * w);
	if (toFront <= 0.0) {
		return bk;
	}
	float p = uP[NECK].x;
	float scoop = vAt * pow(max(0.0, 1.0 - pow(max(w, 1e-6), p)), 1.0 / p);
	float fr = max(scoop, uP[NECK].y * max(0.0, 1.0 - aS / uP[NECK].z));
	return mix(bk, fr, toFront);
}
float neckWidthAt(float d, float neckIn, float vAt, float backAt, float toFront) {
	if (d <= 0.0) {
		return neckIn;
	}
	float bk = d < backAt ? neckIn * sqrt(1.0 - d / backAt) : 0.0;
	if (toFront <= 0.0) {
		return bk;
	}
	float p = uP[NECK].x;
	float scoop = d < vAt ? neckIn * pow(max(0.0, 1.0 - pow(d / vAt, p)), 1.0 / p) : 0.0;
	float point = d < uP[NECK].y ? uP[NECK].z * (1.0 - d / uP[NECK].y) : 0.0;
	return mix(bk, max(scoop, point), toFront);
}
float apartFrom(float a, float b) {
	return a <= 0.0 || b <= 0.0 ? 0.0 : a * b / sqrt(a * a + b * b);
}
float neckDist(float aS, float d, float neckIn, float vAt, float backAt, float toFront) {
	float out_ = aS - neckIn;
	float rise = (${f1(NECK_RISE)} * out_ + d) / ${f1(Math.hypot(1, NECK_RISE))};
	if (out_ >= 0.0 && d < 0.0) {
		// (Over the tops of his shoulders, never up the side of his neck:
		// see sculpt.ts NECK_RISE.)
		return rise;
	}
	float deepest = mix(backAt, max(vAt, uP[NECK].y), toFront);
	float drop = neckDropAt(out_ < 0.0 ? aS : max(0.0, neckIn - out_), neckIn, vAt, backAt, toFront);
	drop = out_ < 0.0 ? drop : -drop;
	float wd = neckWidthAt(d < deepest ? d : 2.0 * deepest - d, neckIn, vAt, backAt, toFront);
	wd = d < deepest ? wd : -wd;
	if (d < drop) {
		return -apartFrom(drop - d, wd - aS);
	}
	float beside = apartFrom(d - drop, aS - wd);
	return out_ > ${f1(NECK_RISE)} * d ? min(beside, rise) : beside;
}
// A color told as 0xRRGGBB.
vec3 rgbOf(float v) {
	return vec3(floor(v / 65536.0), mod(floor(v / 256.0), 256.0), mod(v, 256.0));
}
${WORN_GLSL}${SHOE_GLSL}void torsoAt(float U_, float S, float F) {
	cloth = true;
	bool outfit = uP[FLAG0].x > 0.5;
	bool shirt = uP[FLAG0].y > 0.5;
	bool wraps = uP[FLAG1].w > 0.5;
	float waist = uP[CUT0].x;
	float band = uP[CUT0].y;
	float strap = uP[CUT0].z;
	float side = uP[CUT0].w;
	float top = uP[CUT1].x;
	float pit = uP[CUT1].y;
	float neckIn = uP[CUT1].z;
	float vAt = uP[CUT1].w;
	float backAt = uP[CUT2].x;
	float trim = uP[CUT2].y;
	vec3 c;
	float hem = shirt ? -waist : waist;
	float round = atan2s(S, F);
	if (staff == ${STREET_CODE} && garb >= ${STREET_TOP_GARB[0]}) {
		streetTorso(U_, S, F, round);
		return;
	}
	// (His uniform's jersey all jersey, tucked in or hanging over his
	// waistband; its shorts all shorts, up to the top of their band.)
	bool jersey = garb == ${GARB.jersey};
	bool shorts = garb == ${GARB.shorts};
	// (An official's or a coach's clothes made as cloth: his trousers all
	// trousers up to their top, his belt round it; what he wears over them
	// all of it what it is - never his shorts, nor his skin where a painted
	// neck would be. Of the body under them, what shows is what is under
	// them: his shirt and tie in a suit's open front, his skin anywhere
	// else.)
	bool staffTop = garb == ${STAFF_GARB.refShirt}
		|| garb == ${STAFF_GARB.jacket}
		|| garb == ${STAFF_GARB.quarterZip};
	if (garb == ${STAFF_GARB.trousers}) {
		tone = ${f1(CLOTH.shorts * 0.4)}
			* sin(round * ${f1(CLOTH.seat[0])} + U_ * ${f1(CLOTH.seat[1])});
		ink = garbMark < ${f1(STAFF_PAINT.belt)} ? uP[C_BAND].rgb : uP[C_SHORTS].rgb;
		return;
	}
	// (A suit's collar and the shirt front in its jacket's V: white, his
	// tie's knot at the foot of his neck where his collar meets in front,
	// the tie down from it to his belt, each of his collar's points out and
	// down from beside the knot - and his neck above the collar bare, never
	// the shirt's.)
	float hgt = uP[MISC].w;
	float knotAt = top - ${f1(STAFF_TIE.knotAt)} * hgt;
	if (garb == ${STAFF_GARB.collar} || (staff == 2 && garb < 0 && U_ < knotAt)) {
		float aS = abs(S);
		float under = (knotAt - U_) / hgt;
		float knot = under / ${f1(STAFF_TIE.knot)};
		float wide = knot < 1.0
			? mix(${f1(STAFF_TIE.knotTop)}, ${f1(STAFF_TIE.knotFoot)}, max(0.0, knot))
			: min(
					${f1(STAFF_TIE.widest)},
					${f1(STAFF_TIE.blade)} + (under - ${f1(STAFF_TIE.knot)}) * ${f1(STAFF_TIE.widens)}
				);
		bool tie = F > 0.0
			&& under > -0.002
			&& aS < wide * hgt
			&& U_ > waist + band
			&& uP[FLAG0].z > 0.5;
		ink = tie ? uP[C_TIE].rgb : uP[C_SHIRT].rgb;
		if (tie && knot < 1.0) {
			// (The knot's foot in shadow, the tie out from under it.)
			ink *= 0.82 + 0.18 * smoothstep(1.0, 0.55, knot);
		} else if (!tie && F > 0.0 && garb == ${STAFF_GARB.collar}) {
			float edge = abs(
				aS / hgt - ${f1(STAFF_TIE.knotTop)} - max(0.0, under) * 0.75
			);
			float px = max(staffPx / hgt, 1e-5);
			float line = clamp(
				(${f1(STAFF_TIE.pointLine)} * 0.5 - edge) / px + 0.5,
				0.0,
				1.0
			) * step(under, ${f1(STAFF_TIE.point)});
			ink *= 1.0 - 0.3 * line;
		}
		return;
	}
	if (staff > 0 && garb < 0) {
		ink = uP[C_SKIN].rgb;
		cloth = false;
		return;
	}
	if (U_ < hem && !jersey && !staffTop) {
		// (Shorts made as cloth have folds of their own: none painted on
		// them - and so no line across his hips, where the ones round his
		// seat met the ones down each leg.)
		tone = shorts
			? 0.0
			: ${f1(CLOTH.shorts * 0.6)}
				* sin(round * ${f1(CLOTH.seat[0])} + U_ * ${f1(CLOTH.seat[1])});
		c = uP[C_SHORTS].rgb;
		if (wraps) {
			c = artOver(WS0, U_, S, F, false, c);
		} else if (!outfit || shorts) {
			c = mix(
				c,
				uP[C_STRIPE].rgb,
				shorts
					? sideStripe(U_, S, F)
					: abs(S) > uP[CUT3].x ? inkIn(0.08 - abs(F)) : 0.0
			);
		}
	} else if ((U_ < waist + band || shorts) && !shirt && !jersey && !staffTop) {
		c = wraps
			? artOver(WS0, U_, S, F, false, uP[C_BAND].rgb)
			: uP[C_BAND].rgb;
	} else {
		float aS = abs(S);
		float wN = min(1.0, aS / neckIn);
		bool front = F >= 0.0;
		// (Its front and its back, met at the sides of his neck: see
		// sculpt.ts NECK_SIDES.)
		float toFront = smoothstep(
			-${f1(NECK_SIDES)} * side,
			${f1(NECK_SIDES)} * side,
			F
		);
		float dNeck;
		if (outfit) {
			float neckDrop = (front ? backAt * 1.2 : backAt * 0.6) * (1.0 - wN * wN);
			float slope = (2.0 * backAt * wN) / neckIn;
			float below = (top - neckDrop - U_) / sqrt(1.0 + slope * slope);
			dNeck = aS >= neckIn
				? max(aS - neckIn, below)
				: below > 0.0
					? below
					: max(below, aS - neckIn);
		} else {
			dNeck = neckDist(aS, top - U_, neckIn, vAt, backAt, toFront);
		}
		float dArm = 1e30;
		if (!outfit) {
			float sx = min(aS, side);
			float uy = min(U_, top);
			float ea = side - strap;
			float eb = top - pit;
			float gx = (sx - side) / ea;
			float gy = (uy - top) / eb;
			float g = gx * gx + gy * gy - 1.0;
			float gl = 2.0 * length(vec2(gx / ea, gy / eb));
			dArm = g / (gl == 0.0 ? 1.0 : gl);
		}
		bool under = kitCloth && garb < 0;
		if (under) {
			dNeck -= trim * abs(uP[FLAG2].w) + ${f1(KIT_UNDER)} * uP[MISC].w
				+ (1.0 - toFront) * max(0.0, top - backAt - ${f1(NAPE)} * uP[CUT3].z);
			dArm = min(dArm, (kitIn - ${f1(KIT_UNDER_ARM)}) * uP[MISC].w);
		}
		if (jersey) {
			// (Its armholes cut where they are cut, its trim along them -
			// see tools/court3d-body/yoke.py; its neck as his team's is cut,
			// what is past it on him his skin: see neckDist.)
			dArm = garbMark * uP[MISC].w;
			// (In front as his team's is cut; behind him and over his shoulders
			// so far out from his neck, along the cloth - see sculpt.ts
			// neckOutOf - the two met in one line on the tops of them.)
			float f = F / uP[MISC].w;
			float out0 = uP[RT].w;
			float clear = garbNeck * uP[MISC].w - (f < ${f1(NECK_OUT.ridge)}
				? mix(out0, uP[DN].w, smoothstep(${f1(NECK_OUT.ridge)}, ${f1(NECK_OUT.behind)}, f))
				: mix(out0, ${f1(NECK_OUT.front)} * uP[MISC].w, smoothstep(${f1(NECK_OUT.ridge)}, ${f1(NECK_OUT.before)}, f)));
			float cutAt_ = neckDist(aS, top - U_, neckIn, vAt, backAt, 1.0);
			float by = clamp(0.5 + (clear - cutAt_) / ${f1(2 * NECK_OUT.round)}, 0.0, 1.0);
			dNeck = mix(
				clear,
				mix(clear, cutAt_, by) - ${f1(NECK_OUT.round)} * by * (1.0 - by),
				smoothstep(${f1(NECK_OUT.meet[0])}, ${f1(NECK_OUT.meet[1])}, f)
			);
		}
		float edge = min(dArm, dNeck);
		if (staffTop) {
			// (Cut where it is cut: its trim along its own edges - and all of
			// it cloth, a pixel only partly on it read as past its edge too:
			// his skin there was a dotted line down the edges of his jacket.)
			edge = max(0.0, garbEdge) * uP[MISC].w;
		}
		// (Round his neck, its own width if the picture says how it is cut -
		// see sculpt.ts Cut. Its neck's trim or its armholes', whichever he
		// is further into for its width: see sculpt.ts nearNeck.)
		float neckK = uP[NECK].w > 0.0 ? uP[NECK].w : 1.0;
		bool byNeck = dNeck <= dArm * neckK;
		float trimK = abs(uP[FLAG2].w) * (byNeck ? neckK : 1.0);
		if (!staffTop) {
			edge = byNeck ? dNeck : dArm;
		}
		// (No shirt on him: all of it him - see figure.ts Outfit.bare.)
		if (uP[FLAG2].x > 0.5) {
			edge = -1.0;
		}
		if (edge >= 0.0) {
			float low = clamp((top - U_) / (top - waist), 0.0, 1.0);
			float drape = sin(
					round * ${f1(CLOTH.drape[0])}
						+ ${f1(CLOTH.drape[1])} * sin(U_ * ${f1(CLOTH.drape[2])} + 0.7)
				)
				* (0.25 + 0.75 * low)
				* (0.45 + 0.55 * abs(sin(round)));
			float tuck = clamp(
				1.0 - (U_ - waist) / (${f1(CLOTH.gather[2])} * uP[CUT3].z),
				0.0,
				1.0
			);
			tone = ${f1(CLOTH.jersey)} * (
				0.7 * drape
				+ 0.5 * tuck
					* sin(round * ${f1(CLOTH.gather[0])} + U_ * ${f1(CLOTH.gather[1])})
			);
		}
		// (His trim, so wide in from his edge, and its color there: a pixel
		// past either side of it some of it still, as much as the pixel is
		// on it - see inkIn.)
		float trimW = outfit || under ? 0.0 : trim * trimK;
		float soft = trimW > 0.0
			? edge < 0.0 ? inkIn(edge + artPx * 0.5) : 1.0 - inkIn(edge - trimW - artPx * 0.5)
			: 0.0;
		// (Its edge has a thickness: turned over, it goes off into shade at
		// the very end of it, sewn down where its trim ends, and what is just
		// past it on him is in its shade. Close up only.)
		float near = max(0.0, 1.0 - artPx / ${f1(CLOTH_EDGE.seen)});
		if (jersey && !outfit && near > 0.0) {
			tone -= near * (edge < 0.0
				? ${f1(CLOTH_EDGE.shade)} * exp(edge / ${f1(CLOTH_EDGE.reach)})
				: ${f1(CLOTH_EDGE.turn)} * (1.0 - smoothstep(0.0, ${f1(CLOTH_EDGE.roll)}, edge))
					+ ${f1(CLOTH_EDGE.seam)} * (1.0 - smoothstep(0.0, ${f1(CLOTH_EDGE.sewn)}, abs(edge - trimW))));
		} else if (under && kitIn < 0.0 && aS > ${f1(CLOTH_EDGE.arm)} * side) {
			tone -= near * ${f1(CLOTH_EDGE.shade)} * exp(kitIn * uP[MISC].w / ${f1(CLOTH_EDGE.reach)});
		}
		vec3 band = uP[C_TRIM].rgb;
		if (soft > 0.0 && wraps) {
			// (Its bands, from his edge in, as his team's picture has
			// them in its trim swatch top to bottom - round his neck,
			// in its neck's, if it has one: see kitArt.ts.)
			float x = uP[FLAG2].w < 0.0 && byNeck
				? ${f1(ART_SWATCHES.neckTrim + ART_SWATCHES.size / 2)}
				: ${f1(ART_SWATCHES.trim + ART_SWATCHES.size / 2)};
			// (As much of each band as the pixel is on: read either side of
			// its middle, as far out as it is wide.)
			float rows = ${f1(ART_SWATCHES.size - 3)} / trimW;
			float wide = artPx * rows;
			float fine = log2(max(1.0, 0.5 * wide * uP[ART].x));
			float y = ${f1(ART_SWATCHES.y + 1)} + clamp(edge * rows - 0.25 * wide, 0.0, ${f1(ART_SWATCHES.size - 3)});
			float y1 = ${f1(ART_SWATCHES.y + 1)} + clamp(edge * rows + 0.25 * wide, 0.0, ${f1(ART_SWATCHES.size - 3)});
			vec4 a = 0.5 * (artColor(vec2(x, y), min(fine, 2.0)) + artColor(vec2(x, y1), min(fine, 2.0)));
			band = a.a <= 0.0 ? band : band + (a.rgb - band) * a.a;
		}
		if (edge < 0.0) {
			c = uP[C_SKIN].rgb;
			cloth = false;
			// (His jersey's collar round his neck - see
			// tools/court3d-body/collar.py - past its neck as his team's is
			// cut, over his T-shirt if he wears one: its color, up to where it
			// comes out over the collar.)
			if (staff == 0 && uP[MORE].w > 0.0) {
				bool bare = true;
				undershirt(
					wornKnown
						? collarIn(wornRest / uP[MISC].w, uP[MISC].w)
						: top - backAt * 0.8 - ${f1(UNDERSHIRT.neck[1])} * F - U_,
					rgbOf(uP[MORE].w - 1.0),
					c,
					bare
				);
				cloth = !bare;
			}
			c = mix(c, band, soft);
			cloth = cloth || soft > 0.5;
		} else if (edge < trimW) {
			// (The game's, his team's picture's own trim or not: none of a
			// picture is laid on him along its edges - see kitArt.ts
			// laidPixels.)
			c = band;
		} else {
			c = uP[C_JERSEY].rgb;
			bool isJersey = true;
			if (uP[FLAG0].w > 0.5) {
				float th = atan2s(S / (side * 0.8), F / (side * 0.4));
				if (mod(floor((th * side * 0.8) / 0.17 + 100.0), 2.0) == 0.0) {
					c = uP[C_STRIPES].rgb;
					isJersey = uP[SAME0].x > 0.5;
				}
				if (uP[FLAG1].x > 0.5 && abs(abs(th) - PI / 2.0) < 0.32) {
					c = uP[C_SIDES].rgb;
					isJersey = uP[SAME0].y > 0.5;
				}
			}
			if (shirt && front && !staffTop) {
				float depth = top - U_;
				float halfOpen = neckIn * max(0.0, 1.0 - depth / uP[CUT3].y);
				if (aS < halfOpen) {
					if (aS < neckIn * 0.16 + depth * 0.06 && uP[FLAG0].z > 0.5) {
						c = uP[C_TIE].rgb;
						isJersey = uP[SAME0].z > 0.5;
					} else {
						c = uP[C_SHIRT].rgb;
						isJersey = uP[SAME0].w > 0.5;
					}
				} else if (aS < halfOpen + trim * 1.6) {
					c = uP[C_LAPEL].rgb;
					isJersey = false;
				}
			} else if (uP[FLAG1].y > 0.5 && front && aS < trim * 0.6 && U_ > uP[BODY].z) {
				c = uP[C_TRIM].rgb;
				isJersey = uP[SAME1].x > 0.5;
			}
			if (garb == ${STAFF_GARB.refShirt}) {
				// (Today's: raglan sleeves, up over his shoulder to his
				// collar.)
				if (
					uP[FLAG1].x > 0.5
					&& (aS - neckIn * 1.1) / max(1e-4, side - neckIn * 1.1)
						> (top - U_) / max(1e-4, top - pit)
				) {
					c = S > 0.0 ? uP[C_UPPER_L].rgb : uP[C_UPPER_R].rgb;
				}
				// Its V-neck's trim: a band of each of its colors, from the
				// edge in.
				if (staffA > 0.0 && garbMark < ${f1(STAFF_PAINT.trim)}) {
					float k = garbMark / ${f1(STAFF_PAINT.trim)};
					c = staffB <= 0.0 || k < 0.34
						? hexRgb(staffA - 1.0)
						: k < 0.67 ? hexRgb(staffB - 1.0) : uP[C_TRIM].rgb;
				}
			} else if (garb == ${STAFF_GARB.jacket}) {
				c = suitCloth(c, round * side, U_);
				// Its lapels, rolled over: a shade darker, the crease along
				// their outer edge darker again.
				if (garbMark > 0.0) {
					c *= garbMark < ${f1(STAFF_PAINT.lapelEdge)} ? 0.62 : 0.86;
				}
			} else if (garb == ${STAFF_GARB.quarterZip} && garbEdge < 0.014 && U_ < pit) {
				// (Its hem ribbed.)
				tone = -0.05 + 0.04 * sin(round * 90.0);
			}
			// (Not over what he wears over it.)
			if (wraps && isJersey && !outfit) {
				c = artOver(WJ0, U_, S, F, false, c);
			}
			c = mix(c, band, soft);
			if (isJersey && lettered(U_, S, F, c)) {
				return;
			}
		}
	}
	ink = c;
}

// A real shoe's picture where a point of his shoe is: so far from heel (0)
// to toe (1), so high from the floor to his collar (1). (rgb as it is
// painted, 0-255; a how much of it there is.)
vec4 shoeArtColor(float u, float v) {
	float W = uP[SHOE_ART].y;
	float H = uP[SHOE_ART].x / max(abs(uP[SHOE_ART].w), 1e-4);
	// (As small as he is seen: a pixel of him to about one of the picture's.)
	float lod = max(0.0, log2(max(W * artPx / (${f1(SHOE_LONG)} * H), 1e-4)) - 0.4);
	vec4 c = textureLod(uShoe, vec2(u, 1.0 - v), lod);
	if (c.a < 0.004) {
		return vec4(0.0);
	}
	if (uP[SHOE_ART].z < 0.0) {
		// (Whose color it is: see shoeArt.ts shoePainted.)
		vec3 of = uP[C_SHOE].rgb;
		float seam = max(0.0, 1.0 - c.r - c.g - c.b) * ${f1(SEAM_ON_DARK * 255)}
			* clamp((90.0 - dot(of, vec3(0.2126, 0.7152, 0.0722))) / 50.0, 0.0, 1.0);
		return vec4(of * c.r + uP[C_ACCENT].rgb * c.g + uP[C_SOLE].rgb * c.b + seam, c.a);
	}
	return vec4(c.rgb * 255.0, c.a);
}

// Where a point of his trunk is: up his spine from his hips' middle, out to
// his left, forward.
vec3 onTrunk(vec3 P) {
	vec3 r0 = P - uP[PEL].xyz;
	vec3 spine = uP[SPINE].xyz;
	vec3 fw = uP[FW].xyz;
	if (uP[FLAG2].z > 0.5) {
		// Where it sat before he turned.
		float up0 = (r0.x * spine.x + r0.z * spine.z) / uP[CUT3].z;
		// (Between the two steps it is between, as near each as it is:
		// the nearer one's alone stepped his kit's edges across him.)
		float st = clamp(up0 * ${f1(TURN_STEPS)}, 0.0, ${f1(TURN_STEPS)});
		int k = int(min(floor(st), ${f1(TURN_STEPS - 1)})) * 3;
		r0 = mix(
			vec3(dot(uT[k], r0), dot(uT[k + 1], r0), dot(uT[k + 2], r0)),
			vec3(dot(uT[k + 3], r0), dot(uT[k + 4], r0), dot(uT[k + 5], r0)),
			st - float(k / 3)
		);
	}
	return vec3(
		r0.x * spine.x + r0.z * spine.z,
		r0.y,
		r0.x * fw.x + r0.z * fw.z
	);
}

void paint(vec4 m2, Hit h, vec3 P, vec3 A, vec3 B, float len) {
	wornOn = 0.0;
	int kind = int(m2.z + 0.5);
	if (asCut) {
		torsoAt(P.x, P.y, P.z);
		return;
	}
	int side = int(m2.w + 0.5);
	float t = h.t;
	vec4 skinOf = side == 0 ? uP[SKIN_R] : uP[SKIN_L];
	// (His clothes painted on him, his hips are his shorts' faces up to
	// about his waistband, whole faces of them: over the foot of his shirt
	// they are his trunk's, so it ends level round him - not along their
	// edges, torn. A thigh brought up in front of him stays his thigh.)
	bool hips = kind == ${SHORTS} && garb < 0 && uP[FLAG0].x > 0.5;
	vec3 r = hips || kind == ${TORSO} ? onTrunk(P) : vec3(0.0);
	if (
		kind == ${TORSO}
		|| (
			hips
			&& r.x >= (uP[FLAG0].y > 0.5 ? -uP[CUT0].x : uP[CUT0].x)
			&& r.z < uP[CUT0].w * 0.7
			&& t < 0.2
		)
	) {
		torsoAt(r.x, r.y, r.z);
	} else if (kind == ${SHORTS}) {
		cloth = true;
		vec3 l = B - A;
		float ll = length(l);
		if (ll == 0.0) { ll = 1.0; }
		vec3 o = P - A - l * t;
		float along = dot(o, l) / (ll * ll);
		o -= l * along;
		float ol = length(o);
		if (ol == 0.0) { ol = 1.0; }
		bool outfit = uP[FLAG0].x > 0.5;
		float striped = stripeIn(o.y * (side == 0 ? -1.0 : 1.0), ol);
		if (garb != ${GARB.shorts}) {
			tone = ${f1(CLOTH.shorts)}
				* sin(
					atan2s(o.y, o.x) * ${f1(CLOTH.legs[0])}
						+ t * ${f1(CLOTH.legs[1])}
						+ float(side) * ${f1(CLOTH.legs[2])}
				)
				* (0.35 + 0.65 * t);
		} else {
			// (Sewn on them: see sideStripe. Their folds are their own: none
			// painted on them.)
			vec3 r0 = garbAt - uP[PEL].xyz;
			striped = sideStripe(
				r0.x * uP[SPINE].x + r0.z * uP[SPINE].z,
				r0.y,
				r0.x * uP[FW].x + r0.z * uP[FW].z
			);
		}
		vec3 c = mix(
			uP[C_SHORTS].rgb,
			uP[C_STRIPE].rgb,
			outfit && garb != ${GARB.shorts} ? 0.0 : striped
		);
		if (uP[FLAG1].w > 0.5) {
			vec3 a = l / ll;
			vec3 x = vec3(-a.x * a.y, 1.0 - a.y * a.y, -a.z * a.y);
			float xl = length(x);
			if (xl == 0.0) { xl = 1.0; }
			x /= xl;
			float across = dot(o, x);
			float ahead = dot(o, cross(a, x));
			float outS = side == 0 ? -1.0 : 1.0;
			c = artOver(
				WS0,
				-(0.16 + (uP[BODY].w - 0.16) * (t + along)) * uP[CUT3].w,
				outS * uP[BODY].x + across,
				ahead,
				across * outS < 0.0,
				uP[C_SHORTS].rgb
			);
		}
		ink = c;
	} else if (
		(kind == ${UPPER} || kind == ${FORE} || kind == ${THIGH} || kind == ${SHIN})
		&& staff == ${STREET_CODE}
		&& garb >= ${STREET_TOP_GARB[0]}
	) {
		streetLimb(P, A, B, t, kind == ${THIGH});
	} else if (kind == ${UPPER} || kind == ${FORE}) {
		bool upper = kind == ${UPPER};
		vec3 c = upper
			? (side == 0 ? uP[C_UPPER_R].rgb : uP[C_UPPER_L].rgb)
			: (side == 0 ? uP[C_FORE_R].rgb : uP[C_FORE_L].rgb);
		bool skin = upper ? skinOf.x > 0.5 : skinOf.y > 0.5;
		if (uP[FLAG1].z > 0.5 && upper && t > 0.55 && garb < 0) {
			c = uP[C_SKIN].rgb;
			skin = true;
		}
		// (An official's or a coach's sleeves made as cloth: his arms under
		// them, where they show, bare; a suit's cloth all the way down, a
		// quarter-zip's cuffs ribbed.)
		if (staff > 0 && garb < 0) {
			c = uP[C_SKIN].rgb;
			skin = true;
		} else if (garb == ${STAFF_GARB.jacket}) {
			vec3 o = P - A - (B - A) * t;
			c = suitCloth(c, atan(o.y, o.x) * 0.13, t * length(B - A));
		} else if (garb == ${STAFF_GARB.quarterZip} && garbEdge < 0.014) {
			tone = -0.05 + 0.04 * sin(atan((P - A).y, (P - A).x) * 14.0);
		}
		float s = upper ? t : 1.0 + t;
		if (staff == 0 && garb < 0 && s > uP[REACH_R + side].x && s < uP[REACH_R + side].y) {
			// (What he wears on it: see worn.ts.)
			vec3 l = B - A;
			wear(WORN + side * ${WORN_PIECES}, ${ARM_PIECES}, s, l, P - A - l * t, false, c, skin);
		}
		cloth = !skin;
		if (skin) {
			float into = upper ? 1.0 - t : t;
			if (into < ${f1(CLOTH.jointSpan)}) {
#ifdef ONE_SKIN
				// (His elbow his skin's own there: see skin.ts SKIN_REGIONS.)
				skinRegion = mix(skinRegion, ${SKIN_REGION_GLSL.elbow}, byJoint(P - (upper ? B : A), B - A));
#else
				tone = -${f1(CLOTH.joint)} * (1.0 - into / ${f1(CLOTH.jointSpan)});
#endif
			}
		}
		ink = c;
	} else if (kind == ${THIGH} || kind == ${SHIN}) {
		vec3 c = side == 0 ? uP[C_LEGS_R].rgb : uP[C_LEGS_L].rgb;
		bool skin = skinOf.z > 0.5;
		float into = kind == ${THIGH} ? 1.0 - t : t;
		float s = kind == ${THIGH} ? t : 1.0 + t;
		if ((garb < 0 || garb == ${GARB.thigh}) && s > uP[REACH_R + side].z && s < uP[REACH_R + side].w) {
			// (What he wears on it: see worn.ts - and the stripes round the
			// top of his socks: see sculpt.ts sockStripeAt.)
			vec3 l = B - A;
			wear(
				WORN + side * ${WORN_PIECES} + ${ARM_PIECES}, ${LEG_PIECES},
				s, l, P - A - l * t, true, c, skin
			);
			vec4 sock = uP[WORN + side * ${WORN_PIECES} + ${ARM_PIECES + SOCK_PIECE}];
			vec4 brace = uP[WORN + side * ${WORN_PIECES} + ${ARM_PIECES + SOCK_PIECE + 1}];
			if (uP[SOCK].x > 0.0 && s > sock.x && (brace.z < 0.5 || s < brace.x)) {
				float x = s - sock.x - ${f1(SOCK_STRIPE.from)};
				float i = clamp(
					floor((x + ${f1(SOCK_STRIPE.gap / 2)}) / ${f1(SOCK_STRIPE.width + SOCK_STRIPE.gap)}),
					0.0,
					uP[SOCK].x - 1.0
				);
				x -= i * ${f1(SOCK_STRIPE.width + SOCK_STRIPE.gap)};
				c = mix(
					c,
					rgbOf(i == 1.0 ? uP[SOCK].z : uP[SOCK].y),
					inkIn(min(x, ${f1(SOCK_STRIPE.width)} - x) * wornLen)
				);
			}
		}
		cloth = !skin;
		if (skin) {
			if (into < ${f1(CLOTH.jointSpan)}) {
#ifdef ONE_SKIN
				skinRegion = mix(skinRegion, ${SKIN_REGION_GLSL.knee}, byJoint(P - (kind == ${THIGH} ? B : A), B - A));
#else
				tone = -${f1(CLOTH.joint)} * (1.0 - into / ${f1(CLOTH.jointSpan)});
#endif
			}
		}
		ink = c;
	} else if (kind == ${SHOE} && shoePart >= 0) {
		// The mesh's shoe, part by part (see shoeLook.ts): its upper (the
		// wing up its side, none on canvas), the panels over it, the midsole
		// and the outsole under it (a canvas shoe's stripe round its rubber),
		// the lining dark inside its collar, its eyelets, laces and pull tab.
		bool canvas = uP[SHOE_ART].w < 0.0;
		vec3 c = uP[C_SHOE].rgb;
		float v = P.z / uP[SHOE_ART].x;
		// (How far off the floor, heights; and out from the middle of it.)
		float tall = max(abs(uP[SHOE_ART].w), 1e-4);
		float h = v * tall;
		float H = uP[SHOE_ART].x / tall;
		vec2 way = normalize((B - A).xy + vec2(1e-6, 0.0));
		float side = dot((P - A).xy, vec2(-way.y, way.x));
		if (shoePart == ${SHOE_PART.sole}) {
			c = shoeTread < 0.0 ? uP[C_TREAD].rgb : uP[C_SOLE].rgb;
			if (
				canvas && shoeTread >= 0.0
				&& shoeUp > ${f1(CANVAS_STRIPE[0])} && shoeUp < ${f1(CANVAS_STRIPE[1])}
			) {
				c = uP[C_ACCENT].rgb;
			} else if (!canvas && shoeTread >= 0.0 && uP[SHOE_ART].y <= 0.0) {
				shoeSole(t, shoeUp);
			}
		} else if (shoePart == ${SHOE_PART.panel}) {
			bool stay = shoeTread > ${f1(SHOE_PANEL.stay - 0.5)};
			c = canvas && !stay
				? uP[C_SOLE].rgb
				: c * (stay ? ${f1(SHOE_TONE.stay)} : ${f1(SHOE_TONE.panel)});
		} else if (shoePart == ${SHOE_PART.eyelet}) {
			c = shoeTread > 0.5
				? vec3(${f1(EYELET.hole)})
				: canvas ? vec3(${f1(EYELET.metal)}) : mix(c, vec3(${f1(EYELET.dark)}), ${f1(EYELET.ring)});
		} else if (shoePart == ${SHOE_PART.lining}) {
			c = mix(uP[C_SHOE].rgb, vec3(24.0), 0.45);
		} else if (shoePart == ${SHOE_PART.lace}) {
			c = uP[C_LACES].rgb;
			// (A real shoe's laces as its picture has them, just under its top.)
			v -= 0.07;
		} else if (shoePart == ${SHOE_PART.tab}) {
			c = uP[C_ACCENT].rgb;
			shoeTab(h, H);
		} else if (shoePart == ${SHOE_PART.upper} && !canvas && uP[SHOE_ART].y <= 0.0) {
			c = shoeUpper(c, uP[C_ACCENT].rgb, t, h, tall, side, H, uP[SAME1].w > 0.5);
		}
		if (
			uP[SHOE_ART].y > 0.0
			&& shoePart != ${SHOE_PART.lining} && shoePart != ${SHOE_PART.eyelet}
		) {
			vec4 a = shoeArtColor(clamp(t, 0.0, 1.0), v);
			c += (a.rgb - c) * a.a;
			tone *= 1.0 - a.a;
		}
		cloth = true;
		ink = c;
	// (None of these on the mesh, in the game - see gpu/men.ts: its shoes are told
	// part by part, its hands painted by handPaint, what he holds drawn by
	// itself.)
#ifndef AS_CUT
	} else if (kind == ${SHOE}) {
		float sole = uP[CUT2].w;
		vec3 c = P.z < sole ? uP[C_SOLE].rgb : uP[C_SHOE].rgb;
		if (P.z < sole * 0.35) {
			c = uP[C_TREAD].rgb;
		} else if (P.z >= sole || uP[SAME1].z > 0.5) {
			vec3 l = B - A;
			float ll = length(l);
			if (ll == 0.0) { ll = 1.0; }
			if (ll > uP[BODY].y * 4.0) {
				vec3 o = P - A - l * t;
				float ol = length(o);
				if (ol == 0.0) { ol = 1.0; }
				float up = o.z / ol;
				float outS = abs(o.x * l.y - o.y * l.x) / (ll * ol);
				float mid = 0.42 - (0.5 * (t - 0.15)) / 0.7;
				float wide = 0.28 * (1.0 - abs(t - 0.5) * 1.6);
				if (outS > 0.5 && t > 0.15 && t < 0.85 && abs(up - mid) < wide) {
					c = uP[C_ACCENT].rgb;
				} else if (up > 0.78 && t > 0.38 && t < 0.72) {
					c = uP[C_LACES].rgb;
				}
			}
		}
		if (uP[SHOE_ART].y > 0.0) {
			vec4 a = shoeArtColor(clamp(t, 0.0, 1.0), P.z / uP[SHOE_ART].x);
			c += (a.rgb - c) * a.a;
		}
		cloth = true;
		ink = c;
	} else if (kind == ${TONGUE}) {
		vec3 o = P - A - (B - A) * t;
		float ol = length(o);
		if (ol == 0.0) { ol = 1.0; }
		ink = o.z / ol > ${f1(TONGUE_UP)} && t > 0.12 && t < 0.92
			? uP[C_LACES].rgb
			: uP[C_SHOE].rgb;
		cloth = true;
	} else if (kind == ${BALL}) {
		float hc = uP[HELD0].x;
		float hs = uP[HELD0].y;
		float nz = h.hn;
		vec3 n = vec3(h.hx * hc - nz * hs, -h.hy, nz * hc + h.hx * hs);
		vec3 b = vec3(dot(n, ${v3(HELD[0])}), dot(n, ${v3(HELD[1])}), dot(n, ${v3(HELD[2])}));
		float pixel = 1.0 / (h.r * max(0.3, sqrt(nz)));
#ifdef BALL_MAP
		// (Built in Blender: which way it faces there back from its frame to
		// the picture's, for the light - see SCULPT_AT.)
		vec3 nb;
		ink = ballLook(b, pixel, 1.0 / h.r, nb, ballLea, ballPeb);
		vec3 w = nb.x * ${v3(HELD[0])} + nb.y * ${v3(HELD[1])} + nb.z * ${v3(HELD[2])};
		ballNrm = vec3(w.x * hc + w.z * hs, -w.y, w.z * hc - w.x * hs);
#else
		ink = ballSurface(b, pixel);
#endif
	} else if (kind == ${CAM_BODY}) {
		ink = ${v3(CAM_BODY_RGB)};
	} else if (kind == ${TOWEL}) {
		ink = ${v3(TOWEL_RGB)};
	} else if (kind == ${NAIL}) {
		vec3 c = uP[C_SKIN].rgb;
#ifdef ONE_SKIN
		ink = c;
		skinRegion = ${SKIN_REGION_GLSL.nail};
#else
		ink = c + (uP[C_PALM].rgb - c) * 0.62 + vec3(6.0, 0.0, 0.0);
#endif
	} else if (kind == ${HAND}) {
		vec3 nb = h.hx * uP[RT].xyz + h.hy * uP[DN].xyz + h.hn * uP[TW].xyz;
		float inPalm = dot(nb, side == 0 ? uP[PN_R].xyz : uP[PN_L].xyz);
		vec3 c = uP[C_SKIN].rgb;
		float e = inPalm > 0.15 ? min(1.0, (inPalm - 0.15) / 0.25) : 0.0;
#ifdef ONE_SKIN
		ink = c;
		skinRegion = mix(${SKIN_REGION_GLSL.plain}, ${SKIN_REGION_GLSL.palm}, e);
#else
		ink = c + (uP[C_PALM].rgb - c) * e * 0.42;
#endif
		// Tape round a finger: its two bones nearest the knuckle.
		int finger = int(m2.y + 0.5) - ${G_FINGER} - side * 5;
		if (
			finger >= 0 && finger <= ${THUMB}
			&& ((int((side == 0 ? uP[MORE].y : uP[MORE].z) + 0.5) >> finger) & 1) == 1
			&& t > ${f1(TAPE.from)} && t < ${f1(TAPE.to)}
		) {
			float l = finger == 0 ? ${f1(FINGER_LENS[0])}
				: finger == 1 ? ${f1(FINGER_LENS[1])}
				: finger == 2 ? ${f1(FINGER_LENS[2])}
				: ${f1(FINGER_LENS[3])};
			if (
				finger == ${THUMB}
				|| length(B - A) > uP[MISC].w * ${f1(HAND_L * TAPED_BONE)} * l
			) {
				ink = uP[MORE].x > 0.0 ? rgbOf(uP[MORE].x - 1.0) : ${v3(TAPE_RGB)};
				cloth = true;
			}
		}
	} else if (kind == ${CAM_LENS}) {
		ink = ${v3(CAM_LENS_RGB)};
#endif
	} else {
		if (kind == ${NECK}) {
			float e = clamp(
				(t - ${f1(CLOTH.jaw[1])}) / ${f1(CLOTH.jaw[2] - CLOTH.jaw[1])},
				0.0,
				1.0
			);
			tone = -${f1(CLOTH.jaw[0])} * e * e * (3.0 - 2.0 * e);
#ifdef ONE_SKIN
			skinRegion = ${SKIN_REGION_GLSL.neck};
#endif
		}
		ink = uP[C_SKIN].rgb;
		if (kind == ${NECK} && wornKnown && staff == 0 && uP[MORE].w > 0.0) {
			bool bare = true;
			undershirt(collarIn(wornRest / uP[MISC].w, uP[MISC].w), rgbOf(uP[MORE].w - 1.0), ink, bare);
			cloth = !bare;
		}
	}
	if (wornOn > 0.0) {
		wornMade(ink);
	}
}

`;
// The sculptor's own work at a pixel: shade and paint (see sculpt.ts). (Here
// on the sprite's card, and in the game drawn all in one picture - see
// gpu/men.ts.)
export const SCULPT_AT = `// What his masses have to say about the pixel at p: how much of it they
// cover (0: none of it), and there the color they are (0 - 255), how near
// (feet), which group of him.
float sculptAt(vec2 p, out vec3 c, out float near, out int gf) {
	float zs = uP[MISC].x;
	float lineW = uP[MISC].y;
	float margin = uP[MISC].z;
	int best = -1;
	int least = -1;
	float bestZ = 1e30;
	float leastS = 1e30;
	Hit hb;
	Hit hl;
	vec4 mb;
	vec4 ml;
	Hit h;
	vec4 m2;
	for (int i = 0; i < uN; i++) {
		if (!hit(i, p, margin, zs, h, m2)) {
			continue;
		}
		if (h.s <= 0.0 && h.z < bestZ) {
			bestZ = h.z;
			best = i;
			hb = h;
			mb = m2;
		}
		if (h.s < leastS) {
			leastS = h.s;
			least = i;
			hl = h;
			ml = m2;
		}
	}
	if (least < 0 || leastS > 0.5 + margin) {
		return 0.0;
	}
	int f = best >= 0 ? best : least;
	Hit hf = hl;
	vec4 mf = ml;
	if (best >= 0) {
		hf = hb;
		mf = mb;
	}
	near = hf.z;
	gf = int(mf.y + 0.5);
	float S = hf.s;
	vec3 nrm = vec3(hf.hx, hf.hy, hf.hn);
	bool behind = false;
	float shadow = 0.0;
	float groove = 0.0;
	for (int j = 0; j < uN; j++) {
		if (j == f || !hit(j, p, margin, zs, h, m2)) {
			continue;
		}
		float dz = h.z - hf.z;
		float K = 0.0;
		int gj = int(m2.y + 0.5);
		if (gj == gf) {
			K = min(h.r, hf.r) * ${f1(RICH.melt)};
		} else {
			float ji = texelFetch(uM, ivec2(gj >> 2, ${JOIN_OF_ROW} + gf), 0)[gj & 3];
			if (ji >= 0.0) {
				int jn = int(ji + 0.5);
				vec4 at = texelFetch(
					uM,
					ivec2(jn % ${JOINS_PER_ROW}, ${JOINS_ROW} + jn / ${JOINS_PER_ROW}),
					0
				);
				float dj = length(p - at.xy);
				K = at.z * 0.45 * max(0.0, 1.0 - dj / at.z);
			}
		}
		if (K > 0.0 && dz < ZT && dz > -ZT) {
			K *= 1.0 - abs(dz) / ZT;
			float before = S;
			S = smin(S, h.s, K);
			float wgt = 1.0 - abs(h.s - before) / K;
			if (wgt > 0.0) {
				nrm += vec3(h.hx, h.hy, h.hn) * wgt;
				float bend = 1.0 - dot(vec3(h.hx, h.hy, h.hn), vec3(hf.hx, hf.hy, hf.hn));
				groove = max(groove, wgt * min(1.0, bend * ${f1(RICH.bend)}));
			}
		} else if (h.s < 0.0 && dz > 0.05) {
			behind = true;
		} else if (dz < -0.05 && h.s > 0.0) {
			float sw = lineW * 3.5;
			if (h.s < sw) {
				shadow = max(shadow, 1.0 - h.s / sw);
			}
		}
	}
	float cover = 0.5 - S;
	if (cover <= 0.0) {
		return 0.0;
	}
	float nl = length(nrm);
	vec3 sn = nrm / (nl == 0.0 ? 1.0 : nl);
	// The point on him this pixel shows (feet, his frame).
	vec4 m4 = M(4, f);
	vec4 m5 = M(5, f);
	vec3 A = m4.yzw;
	vec3 B = m5.xyz;
	float rf = hf.r / mf.x;
	vec3 tw = uP[TW].xyz;
	vec3 P = A + (B - A) * hf.t
		+ hf.hx * rf * uP[RT].xyz
		+ hf.hy * rf * uP[DN].xyz
		+ hf.hn * rf * vec3(tw.x, tw.y, tw.z + uP[TW].w);
	cloth = false;
	tone = 0.0;
#ifdef ONE_SKIN
	skinRegion = ${SKIN_REGION_GLSL.plain};
#endif
	paint(mf, hf, P, A, B, M(1, f).y);
	// (What in his hands is no skin of his, nor cloth: the ball, a camera,
	// a towel.)
	int held = int(mf.z + 0.5);
	bool bare = !cloth && held != ${BALL} && held != ${CAM_BODY} && held != ${CAM_LENS} && held != ${TOWEL};
#ifdef ONE_SKIN
	// (His skin's own there, and his work's flush in it: see skin.ts.)
	if (bare) {
		ink = toneThere(ink, skinRegion, skinHeat);
	}
#endif
	// Cloth hangs smoother over him than skin does.
	if (cloth) {
		sn = normalize(sn + vec3(0.0, 0.0, 0.35));
	}
	float lam = dot(sn, LIGHT);
	// Two tones, the step between them soft.
	float e = clamp((lam - 0.34) / 0.16, 0.0, 1.0);
	float lit = e * e * (3.0 - 2.0 * e);
	float dark = 1.0 - 0.22 * shadow;
	// Turned well away from the lights, darker still; the edge of him the
	// lights behind catch; his skin shining (see sculpt.ts RICH).
	float e2 = clamp((lam - ${f1(RICH.deepFrom)}) / ${f1(RICH.deepOver)}, 0.0, 1.0);
	float deep = 1.0 - e2 * e2 * (3.0 - 2.0 * e2);
	float e3 = clamp(
		(dot(sn, ${v3(BACK_LIGHT)}) - ${f1(RICH.backFrom)}) / ${f1(RICH.backOver)},
		0.0,
		1.0
	);
	float lift = e3 * e3 * (3.0 - 2.0 * e3) * (1.0 - lit)
		* (cloth ? ${f1(RICH.back[0])} : ${f1(RICH.back[1])});
	if (!cloth) {
		float e4 = clamp(
			(dot(sn, ${v3(SHINE_AT)}) - ${f1(RICH.shineFrom)}) / ${f1(RICH.shineOver)},
			0.0,
			1.0
		);
		lift += e4 * e4 * (3.0 - 2.0 * e4) * ${f1(RICH.shine)};
	}
#ifdef REAL_HANDS
	// (Lit as the building's lights light him, on the card - see gpu/look.ts:
	// no line round them.)
	if (uReal == 1) {
		vec3 upC = vec3(uP[RT].z, uP[DN].z, uP[TW].z);
#ifdef BALL_MAP
		// (The ball in his hands lit as the loose ball is: see BALL_GLSL.)
		if (int(mf.z + 0.5) == ${BALL}) {
			c = ballLit(ink, ballNrm, vec3(0.0, 0.0, 1.0), vec3(1.0, 0.0, 0.0), normalize(upC), ballLea, ballPeb) * dark;
			return cover;
		}
#endif
		c = realLit(
			ink * (1.0 + tone - groove * (cloth ? ${f1(RICH.groove[0])} : ${f1(RICH.groove[1])})),
			sn,
			vec3(0.0, 0.0, 1.0),
			vec3(1.0, 0.0, 0.0),
			normalize(upC),
			bare ? ${REAL_SKIN} : held == ${TOWEL} || cloth ? ${REAL_CLOTH} : ${REAL_LEATHER},
			// (His hands in the rest of him's shade, as the rest of him is:
			// see gpu/men.ts HANDS_FRAG.)
			int(mf.z + 0.5) == ${HAND} || int(mf.z + 0.5) == ${NAIL}
				? handShade(
					P,
					normalize(sn.x * uP[RT].xyz + sn.y * uP[DN].xyz + sn.z * uP[TW].xyz),
					mf.w
				)
				: vec2(1.0)
		) * dark;
		return cover;
	}
#endif
	c = cloth
		? ink * ((0.79 + 0.21 * lit - ${f1(RICH.deep[0])} * deep) * dark)
		// Skin in shadow warms.
		: ink * (vec3(0.84, 0.74, 0.72) + vec3(0.16, 0.26, 0.28) * lit
			- ${v3(RICH.deep.slice(1))} * deep) * dark;
	c *= 1.0 + tone
		- groove * (cloth ? ${f1(RICH.groove[0])} : ${f1(RICH.groove[1])});
	c += (255.0 - c) * lift;
	// A fine line where he passes in front of himself - and all round his
	// hands, so they read.
	int kind = int(mf.z + 0.5);
	if ((behind || kind == ${HAND} || kind == ${NAIL}) && S > -lineW) {
		c += (ink * 0.38 - c) * min(1.0, (S + lineW) / lineW);
	}
	return cover;
}
`;
// shade and paint (see sculpt.ts), a pixel of him at a time.
const FRAG = `${PAINT_HEAD}layout(location = 0) out vec4 oCol;
layout(location = 1) out vec4 oLate;
// His body from the mesh of a man, if he is drawn as one (see meshGl.ts):
// its colors and depths at ${MESH_SS} x ${MESH_SS} the sprite's pixels; the nearest and
// furthest of him there.
uniform int uMesh;
uniform sampler2D uMC;
uniform highp usampler2D uMZ;
// Where his hands are (and what is in them): none of the masses is
// anywhere else.
uniform vec4 uHand;

${PAINT_COMMON}// Up in front of his face: an arm, or the ball.
bool lateOf(int g) {
	bool right = g == ${G_ARM} || g == ${G_HAND}
		|| (g >= ${G_FINGER} && g < ${G_FINGER + 5});
	bool left = g == ${G_ARM + 1} || g == ${G_HAND + 1}
		|| (g >= ${G_FINGER + 5} && g < ${G_FINGER + 10});
	return (right && uP[LATE].x > 0.5)
		|| (left && uP[LATE].y > 0.5)
		|| (g == ${G_BALL} && uP[LATE].z > 0.5);
}
// The pixel of his body from the mesh (see meshGl.ts): its color, how much
// of the pixel he covers, how near, which part of him.
float meshA = 0.0;
float meshZ = 1e30;
vec3 meshC = vec3(0.0);
int meshG = -1;
void meshAt(vec2 p) {
	ivec2 q = ivec2(p);
	vec4 c = texelFetch(uMC, q, 0);
	if (c.a > 0.0) {
		uvec4 z = texelFetch(uMZ, q, 0);
		meshA = c.a;
		meshC = c.rgb * 255.0;
		meshZ = uintBitsToFloat(z.x);
		meshG = int(z.y);
	}
}
// Just his body there, if it is (nothing over it).
void meshOnly() {
	if (meshA <= 0.0) {
		discard;
	}
	oCol = vec4(meshC / 255.0, meshA);
	oLate = vec4(lateOf(meshG) ? 1.0 : 0.0, 0.0, 0.0, 1.0);
}

${SCULPT_AT}
void main() {
	vec2 p = gl_FragCoord.xy;
	if (uMesh == 1) {
		meshAt(p);
		if (p.x < uHand.x || p.y < uHand.y || p.x > uHand.z || p.y > uHand.w) {
			meshOnly();
			return;
		}
	}
	vec3 c;
	float near;
	int gf;
	float cover = sculptAt(p, c, near, gf);
	// (Nothing of the masses there, or behind his body: his body.)
	if (cover <= 0.0 || meshZ <= near) {
		meshOnly();
		return;
	}
	float a = min(1.0, cover);
	if (meshA > 0.0 && cover < 1.0) {
		// (Over his body: blended into it at its soft edge.)
		c = meshC + (c - meshC) * cover;
		a = max(meshA, cover);
	}
	oCol = vec4(clamp(c / 255.0, 0.0, 1.0), a);
	oLate = vec4(lateOf(gf) ? 1.0 : 0.0, 0.0, 0.0, 1.0);
}`;

// The dark rim (see sprite.ts rim) - round all of him, or round just what
// goes over his head - onto the sheet read back: his body at its left,
// what goes over his head beside it.
const SOLID = 140;
const RIM: RGB = [22, 15, 13];
const FRAG_RIM = `#version 300 es
precision highp float;
uniform sampler2D uC;
uniform sampler2D uL;
uniform int uOver;
// The sprite's size; where its left edge is on the sheet.
uniform vec4 uBox;
out vec4 o;
vec4 at(ivec2 p) {
	if (p.x < 0 || p.y < 0 || p.x >= int(uBox.x) || p.y >= int(uBox.y)) {
		return vec4(0.0);
	}
	vec4 c = texelFetch(uC, p, 0);
	if (uOver == 1 && texelFetch(uL, p, 0).r < 0.5) {
		return vec4(0.0);
	}
	return c;
}
bool solid(ivec2 p) { return at(p).a * 255.0 >= ${f1(SOLID - 0.5)}; }
void main() {
	ivec2 p = ivec2(int(gl_FragCoord.x - uBox.z), int(gl_FragCoord.y));
	vec4 c = at(p);
	if (c.a * 255.0 < ${f1(SOLID - 0.5)} && (
		solid(p + ivec2(-1, 0)) || solid(p + ivec2(1, 0)) ||
		solid(p + ivec2(0, -1)) || solid(p + ivec2(0, 1))
	)) {
		c = vec4(c.rgb * c.a + ${v3(RIM.map((v) => v / 255))} * (1.0 - c.a), 1.0);
	}
	o = c;
}`;

// ---- the card -----------------------------------------------------------------

type Gl = {
	gl: WebGL2RenderingContext;
	canvas: PicCanvas | OffscreenCanvas;
	shade: WebGLProgram;
	rim: WebGLProgram;
	uP: WebGLUniformLocation | null;
	uT: WebGLUniformLocation | null;
	uN: WebGLUniformLocation | null;
	uOver: WebGLUniformLocation | null;
	uBox: WebGLUniformLocation | null;
	uMesh: WebGLUniformLocation | null;
	uHand: WebGLUniformLocation | null;
	// What draws his body from the mesh of a man (see meshGl.ts): made the
	// first time one is drawn; null, if it can't be.
	mesh?: MeshGl | null;
	masses: WebGLTexture;
	blank: WebGLTexture;
	fbo: WebGLFramebuffer;
	col: WebGLTexture;
	late: WebGLTexture;
	// The sheet read back (twice fw x fh): his body rimmed, and beside it
	// what goes over his head.
	outFbo: WebGLFramebuffer;
	out: WebGLTexture;
	// The size of the two pictures he is shaded into.
	fw: number;
	fh: number;
	sheets: WeakMap<PicCanvas, WebGLTexture>;
	arts: WeakMap<KitArt, WebGLTexture>;
	shoes: WeakMap<ShoeArt, WebGLTexture>;
	prints: WeakMap<PrintLevel, WebGLTexture>;
};

// The biggest sheet: a man this many pixels across or tall is sculpted on
// the page.
const MAX_SIDE = 2048;
const GROW = 256;

let card: Gl | null | undefined;
// How long the card has taken over its first men (see glTook): how many,
// and the time - and the page, over some of the same; n < 0 once it has
// been judged.
const took = { n: 0, ms: 0, page: 0, pages: 0 };
// Lost, or found out: not used again this visit.
let off = false;

// What the browser was told (for whoever looks into a device that draws
// him wrong): "0" never, "1" whatever the card is.
// (A hand off the page has no storage of its own: it is told what the page
// was - see farm.ts.)
let told: string | null | undefined;
export const glTold = (v: string | null) => {
	told = v;
};
export const glAsked = (): string | null => {
	if (told !== undefined) {
		return told;
	}
	try {
		return globalThis.localStorage?.getItem("court3dGl") ?? null;
	} catch {
		return null;
	}
};
const asked = glAsked;
export const glForced = () => asked() === "1";

const compile = (
	gl: WebGL2RenderingContext,
	vert: string,
	frag: string,
): WebGLProgram | undefined => {
	const prog = gl.createProgram();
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
		gl.attachShader(prog, sh);
	}
	gl.linkProgram(prog);
	if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) {
		if (glForced()) {
			console.warn("court3d gl:", gl.getProgramInfoLog(prog));
		}
		return undefined;
	}
	return prog;
};

const texture = (gl: WebGL2RenderingContext, filter: number): WebGLTexture => {
	const t = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, filter);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, filter);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	return t;
};
// A REAL SHOE'S PICTURE (or the marks on his gear) onto the card, into the
// texture bound, and shrunk to half again and again under it: read as small as
// he is seen (see shoeArtColor, gearMarks.ts markOn).
export const shoeArtImage = (gl: WebGL2RenderingContext, art: ShoeArt) => {
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		art.w,
		art.h,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		art.data,
	);
	gl.generateMipmap(gl.TEXTURE_2D);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
};
// HIS TEAM'S PICTURE ONTO THE CARD, into the texture bound: each pixel's
// color times how much of it there is (so that blending two, a clear one
// adds none of its color), and the picture shrunk to half again and again
// under it, for a man so far off that a pixel of him has many of its own
// (see the shader's artColor). Round him, its left edge meets its right.
export const artTexImage = (gl: WebGL2RenderingContext, art: KitArt) => {
	const aw = ART_W * art.scale;
	const px = laidPremultiplied(art);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		aw,
		Math.floor(px.length / 4 / aw),
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		px,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.generateMipmap(gl.TEXTURE_2D);
};

// WHAT BECAME OF IT on this device, for whoever is sent a capture of the
// log (see glReport): why there is no card, or why it was given up.
let why = "";
const start = (): Gl | null => {
	const page = typeof document !== "undefined";
	if ((!page && typeof OffscreenCanvas === "undefined") || asked() === "0") {
		why = asked() === "0" ? "turned off" : "no canvas";
		return null;
	}
	// (Only for the context: nothing is drawn on it - see glSculpt's read.
	// Off the page, in a hand - see farm.ts - one of its own.)
	const canvas = cardCanvas();
	canvas.width = 1;
	canvas.height = 1;
	const gl = gl2Of(canvas, {
		alpha: true,
		premultipliedAlpha: true,
		antialias: false,
		depth: false,
		stencil: false,
		preserveDrawingBuffer: true,
		// (A card that is no card - the page's own sums are quicker.)
		failIfMajorPerformanceCaveat: !glForced(),
	});
	if (!gl) {
		why = "no webgl2";
		return null;
	}
	const shade = compile(gl, VERT, FRAG);
	const rim = compile(gl, VERT, FRAG_RIM);
	if (!shade || !rim) {
		why = "shader would not build";
		return null;
	}
	canvas.addEventListener("webglcontextlost", () => {
		off = true;
		why = "context lost";
	});
	gl.disable(gl.BLEND);
	gl.disable(gl.DEPTH_TEST);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	const masses = texture(gl, gl.NEAREST);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA32F,
		TEX_W,
		TEX_H,
		0,
		gl.RGBA,
		gl.FLOAT,
		null,
	);
	const blank = texture(gl, gl.NEAREST);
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
	gl.useProgram(shade);
	for (const [i, name] of ["uM", "uSheet", "uArt", "uPrint"].entries()) {
		gl.uniform1i(gl.getUniformLocation(shade, name), i);
	}
	// (Past the mesh's own - see meshGl.ts.)
	gl.uniform1i(gl.getUniformLocation(shade, "uMC"), MESH_COL_UNIT);
	gl.uniform1i(gl.getUniformLocation(shade, "uMZ"), MESH_COL_UNIT + 1);
	gl.uniform1i(gl.getUniformLocation(shade, "uShoe"), SHOE_UNIT);
	gl.uniform1i(gl.getUniformLocation(shade, "uMarks"), SHOE_UNIT + 1);
	gl.useProgram(rim);
	gl.uniform1i(gl.getUniformLocation(rim, "uC"), 0);
	gl.uniform1i(gl.getUniformLocation(rim, "uL"), 1);
	return {
		gl,
		canvas,
		shade,
		rim,
		uP: gl.getUniformLocation(shade, "uP"),
		uT: gl.getUniformLocation(shade, "uT"),
		uN: gl.getUniformLocation(shade, "uN"),
		uOver: gl.getUniformLocation(rim, "uOver"),
		uBox: gl.getUniformLocation(rim, "uBox"),
		uMesh: gl.getUniformLocation(shade, "uMesh"),
		uHand: gl.getUniformLocation(shade, "uHand"),
		masses,
		blank,
		fbo: gl.createFramebuffer(),
		col: texture(gl, gl.NEAREST),
		late: texture(gl, gl.NEAREST),
		outFbo: gl.createFramebuffer(),
		out: texture(gl, gl.NEAREST),
		fw: 0,
		fh: 0,
		sheets: new WeakMap(),
		arts: new WeakMap(),
		shoes: new WeakMap(),
		prints: new WeakMap(),
	};
};

// The card, if there is one to sculpt on.
export const glCard = (): Gl | undefined => {
	if (off) {
		return undefined;
	}
	if (card === undefined) {
		try {
			card = start();
		} catch {
			card = null;
			why = "threw starting";
		}
	}
	return card ?? undefined;
};
// No more of it this visit (see sprite.ts: it drew him wrong, or no
// faster).
export const glOff = (reason = "given up") => {
	off = true;
	why = reason;
};

// What draws his body from the mesh of a man (see meshGl.ts), once the mesh
// is there: made the first time it is wanted.
const MESH_HEAD = MESH_KINDS.includes("head");
const meshOf = (g: Gl): MeshGl | undefined => {
	if (g.mesh === undefined) {
		const lay = compile(g.gl, MESH_VERT, MESH_LAY);
		const shade = compile(
			g.gl,
			VERT,
			`${PAINT_HEAD}${PAINT_COMMON}${MESH_MAIN}`,
		);
		g.mesh = (lay && shade && meshGlStart(g.gl, lay, shade)) || null;
		if (!g.mesh && glForced()) {
			console.warn("court3d gl: no mesh");
		}
	}
	return g.mesh ?? undefined;
};

// Room on the sheet for a sprite w x h and what goes over his head beside
// it, and on the pictures he is shaded into.
const roomFor = (g: Gl, w: number, h: number) => {
	const { gl } = g;
	const up = (n: number) => Math.ceil(n / GROW) * GROW;
	if (g.fw < w || g.fh < h) {
		g.fw = Math.max(g.fw, up(w));
		g.fh = Math.max(g.fh, up(h));
		gl.bindFramebuffer(gl.FRAMEBUFFER, g.fbo);
		for (const [i, t] of [g.col, g.late].entries()) {
			gl.bindTexture(gl.TEXTURE_2D, t);
			gl.texImage2D(
				gl.TEXTURE_2D,
				0,
				gl.RGBA8,
				g.fw,
				g.fh,
				0,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				null,
			);
			gl.framebufferTexture2D(
				gl.FRAMEBUFFER,
				gl.COLOR_ATTACHMENT0 + i,
				gl.TEXTURE_2D,
				t,
				0,
			);
		}
		gl.drawBuffers([gl.COLOR_ATTACHMENT0, gl.COLOR_ATTACHMENT1]);
		gl.bindTexture(gl.TEXTURE_2D, g.out);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			g.fw * 2,
			g.fh,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			null,
		);
		gl.bindFramebuffer(gl.FRAMEBUFFER, g.outFbo);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			g.out,
			0,
		);
	}
};

// ---- him, as numbers ----------------------------------------------------------

const table = new Float32Array(TEX_W * TEX_H * 4);
const params = new Float32Array(NP * 4);
const twists = new Float32Array((TURN_STEPS + 1) * 9);

const set = (i: number, a = 0, b = 0, c = 0, d = 0) => {
	params[i * 4] = a;
	params[i * 4 + 1] = b;
	params[i * 4 + 2] = c;
	params[i * 4 + 3] = d;
};
const on = (x: unknown) => (x ? 1 : 0);
const wrap = (i: number, w: ArtWrap) => {
	set(i, w.a, w.b, w.top, w.bottom);
	set(i + 1, w.band.y, w.band.h, w.turn, w.frontS);
	set(i + 2, w.sideF);
};

// His masses as the sculptor is told them (see PAINT_COMMON M, RAD: a row
// each, then the joints) - just his hands and what is in them, if he is
// drawn as a man (`real`, his body from the mesh) - with the box round them
// (sprite pixels), the sculptor's line and reach, and the radius of the
// ball in his hands (0: none). Undefined if there are too many.
export const MASS_TABLE = { w: TEX_W, h: TEX_H } as const;
export const massTable = (b: Built, real: boolean) => {
	const masses = real
		? b.masses.filter((c) => MESH_KEEPS.has(c.kind))
		: b.masses;
	const n = masses.length;
	if (n > MAX_MASSES || b.joins.length > MAX_JOINS) {
		return undefined;
	}

	// His masses, a row each.
	const lineW = Math.max(0.7, 0.028 * b.k);
	const margin = lineW * 3.5 + 1;
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	let ball = 0;
	for (let i = 0; i < n; i++) {
		const c = masses[i]!;
		const o = i * TEX_W * 4;
		table[o] = c.ax;
		table[o + 1] = c.ay;
		table[o + 2] = c.dx;
		table[o + 3] = c.dy;
		table[o + 4] = c.l2;
		table[o + 5] = c.len;
		table[o + 6] = c.za;
		table[o + 7] = c.zb;
		table[o + 8] = c.k;
		table[o + 9] = c.group;
		table[o + 10] = c.kind;
		table[o + 11] = c.side;
		table[o + 12] = c.flat ? 1 : 0;
		table[o + 13] = c.x0;
		table[o + 14] = c.y0;
		table[o + 15] = c.x1;
		table[o + 16] = c.y1;
		table[o + 17] = c.A.f;
		table[o + 18] = c.A.s;
		table[o + 19] = c.A.u;
		table[o + 20] = c.B.f;
		table[o + 21] = c.B.s;
		table[o + 22] = c.B.u;
		table.set(c.rad, o + RAD_AT * 4);
		x0 = Math.min(x0, c.x0);
		y0 = Math.min(y0, c.y0);
		x1 = Math.max(x1, c.x1);
		y1 = Math.max(y1, c.y1);
		if (c.kind === BALL) {
			ball = c.rad[0]!;
		}
	}
	// Which joint melts two groups together, and the joints.
	table.fill(-1, JOIN_OF_ROW * TEX_W * 4, JOINS_ROW * TEX_W * 4);
	b.joins.forEach((j, i) => {
		table[(JOIN_OF_ROW + j.a) * TEX_W * 4 + j.b] = i;
		table[(JOIN_OF_ROW + j.b) * TEX_W * 4 + j.a] = i;
		const o = (JOINS_ROW * TEX_W + i) * 4;
		table[o] = j.x;
		table[o + 1] = j.y;
		table[o + 2] = j.reach;
	});
	return { table, n, lineW, margin, ball, x0, y0, x1, y1 };
};

// The numbers the paint is told for him (uP, uT - see PAINT_COMMON), and
// what he is painted from: his lettering's sheet, his uniform's picture (if
// it is drawn from one), the print on the ball in his hands. `late`: what is
// up in front of his face drawn over his head; `lineW`, `margin` the
// sculptor's; `ball` the radius of the ball in his hands (0, none).
export const paintParams = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	b: Built,
	late: boolean,
	lineW: number,
	margin: number,
	ball: number,
) => {
	const pal = paletteOf(look);
	const outfit = look.outfit;
	const { rt, dn, tw, zs, kap } = b.frame;
	const cut = b.cut;
	const col = (i: number, c: RGB | undefined) => {
		if (c) {
			set(i, c[0], c[1], c[2]);
		} else {
			set(i);
		}
	};
	const same = (a: RGB | undefined, c: RGB) => on(a === c);
	set(U.RT, rt.f, rt.s, rt.u, cut.neckOut);
	set(U.DN, dn.f, dn.s, dn.u, cut.neckOutBack);
	set(U.TW, tw.f, tw.s, tw.u, kap);
	set(U.MISC, zs, lineW, margin, body.H);
	set(U.CUT0, cut.waist, cut.band, cut.strap, cut.side);
	set(U.CUT1, cut.top, cut.pit, cut.neckIn, cut.vAt);
	set(U.CUT2, cut.backAt, cut.trim, body.shin, cut.sole);
	set(U.CUT3, cut.hipStripe, cut.open, body.torso, body.thigh);
	set(U.NECK, cut.neckRound, cut.neckPoint, cut.neckPointIn, cut.neckTrim ?? 0);
	set(U.BODY, body.hipW, body.ankleR, cut.top - T_ZIP * cut.top, hemOf(look));
	set(U.PEL, b.pel.f, b.pel.s, b.pel.u);
	set(U.SPINE, b.spine.f, b.spine.s, b.spine.u);
	set(U.FW, b.fwd.f, b.fwd.s, b.fwd.u);
	const art = look.kitArt;
	const wraps = b.wraps && art ? b.wraps : undefined;
	const sheet = bigSheet(look, body, b.k * 1.2, cut.waist);
	set(U.FLAG0, on(outfit), on(pal.shirt), on(pal.tie), on(pal.stripes));
	set(
		U.FLAG1,
		on(pal.sides),
		on(outfit && !outfit.shirt && !outfit.plain && outfit.sleeves === "long"),
		on(outfit?.sleeves === "short"),
		on(wraps),
	);
	set(
		U.FLAG2,
		// (No shirt on him - see figure.ts Outfit.bare.)
		on(outfit?.bare),
		on(sheet),
		on(b.untwist),
		(art?.fit?.trimWidth ?? 1) * (wraps && art?.fit?.neckTrim ? -1 : 1),
	);
	set(
		U.LATE,
		on(late && b.late[0]),
		on(late && b.late[1]),
		on(late && b.late[2]),
	);
	set(
		U.SAME0,
		same(pal.stripes, pal.jersey),
		same(pal.sides, pal.jersey),
		same(pal.tie, pal.jersey),
		same(pal.shirt, pal.jersey),
	);
	set(
		U.SAME1,
		same(pal.trim, pal.jersey),
		same(pal.sock, pal.skin),
		same(pal.sole, pal.shoe),
		on(pal.shoeLeather),
	);
	for (const s of [0, 1] as const) {
		set(
			s === 0 ? U.SKIN_R : U.SKIN_L,
			same(pal.upper[s], pal.skin),
			same(pal.fore[s], pal.skin),
			same(pal.legs[s], pal.skin),
		);
	}
	col(U.C_JERSEY, pal.jersey);
	col(U.C_TRIM, pal.trim);
	col(U.C_SHORTS, pal.shorts);
	col(U.C_BAND, pal.band);
	col(U.C_STRIPE, pal.stripe);
	col(U.C_SKIN, pal.skin);
	col(U.C_PALM, pal.palm);
	col(U.C_SOCK, pal.sock);
	const stripes = pal.sockStripes;
	// (On his uniform's gear only.)
	const marks = look.street || outfit ? undefined : look.gear?.marks;
	const hex = (c: RGB | undefined) =>
		c
			? Math.round(c[0]) * 65536 + Math.round(c[1]) * 256 + Math.round(c[2])
			: 0;
	set(
		U.SOCK,
		stripes?.length ?? 0,
		hex(stripes?.[0]),
		hex(stripes?.[1] ?? stripes?.[0]),
		on(marks !== undefined),
	);
	// (1 more: 0 is none.)
	const worn = (c: RGB | undefined) => (c ? hex(c) + 1 : 0);
	set(
		U.MORE,
		pal.tapeColor === TAPE_RGB ? 0 : hex(pal.tapeColor) + 1,
		pal.tape[0],
		pal.tape[1],
		worn(pal.tee),
	);
	const on1 = wornOn(look, cut, body);
	for (const s of [0, 1] as const) {
		set(U.REACH_R + s, ...wornReach(on1.arms[s]), ...wornReach(on1.legs[s]));
		let at = U.WORN + s * WORN_PIECES;
		for (const pieces of [on1.arms[s], on1.legs[s]]) {
			for (const piece of pieces) {
				if (piece) {
					set(at, piece.from, piece.to, worn(piece.color), piece.fabric);
				} else {
					set(at);
				}
				at += 1;
			}
		}
	}
	col(U.C_SHOE, pal.shoe);
	col(U.C_SOLE, pal.sole);
	col(U.C_TREAD, pal.tread);
	col(U.C_ACCENT, pal.accent);
	col(U.C_LACES, pal.laces);
	col(U.C_LEGS_R, pal.legs[0]);
	col(U.C_LEGS_L, pal.legs[1]);
	col(U.C_UPPER_R, pal.upper[0]);
	col(U.C_UPPER_L, pal.upper[1]);
	col(U.C_FORE_R, pal.fore[0]);
	col(U.C_FORE_L, pal.fore[1]);
	col(U.C_SHIRT, pal.shirt);
	col(U.C_TIE, pal.tie);
	col(U.C_STRIPES, pal.stripes);
	col(U.C_SIDES, pal.sides);
	col(U.C_LAPEL, pal.lapel);
	if (look.own && !outfit && !look.street) {
		OWN_KIT?.params(look.own, (name, a, b1, c, d) => set(U[name], a, b1, c, d));
	}
	set(U.PN_R, b.pn[0].f, b.pn[0].s, b.pn[0].u);
	set(U.PN_L, b.pn[1].f, b.pn[1].s, b.pn[1].u);

	// The ball in his hands, and its print.
	let print: PrintLevel | undefined;
	if (ball > 0) {
		const heldTurn = st.yaw + (st.ballFace ?? 0) - facingCamera(cam.right);
		const s = heldSurface(ball);
		print = s.level;
		set(U.HELD0, Math.cos(heldTurn), Math.sin(heldTurn), s.printK, s.grainK);
		set(U.HELD1, s.grainA, s.half, s.seamK, print ? print.n : 0);
	} else {
		set(U.HELD0);
		set(U.HELD1);
	}
	if (wraps && art) {
		wrap(U.WJ0, wraps.jersey);
		wrap(U.WS0, wraps.shorts);
		set(U.ART, art.scale, ART_W * art.scale, ART_H * art.scale);
	}
	if (sheet) {
		set(U.SHEET0, sheet.w, sheet.h, sheet.ppf, sheet.aS);
		set(
			U.SHEET1,
			sheet.u0,
			sheet.bigPpf / sheet.ppf / sheet.bigH,
			Math.max(0, Math.log2(sheet.bigPpf / sheet.ppf) - SHEET_SHARPER),
		);
	}
	if (b.untwist) {
		twists.set(b.untwist);
	}
	// (Not in his street clothes, nor on the sculpted body: on that, a
	// shoe's points aren't where they are on the shoe.)
	const shape = shoeShapeOf(look.gear?.cut);
	const picked =
		look.real === true && !look.street && !outfit
			? look.gear?.shoeArt
			: undefined;
	const shoe = picked && shoeArtFor(picked, shape);
	const top = shoeTopOf(shape);
	set(
		U.SHOE_ART,
		body.H * top,
		shoe?.w ?? 0,
		(shoe?.h ?? 0) * (shoe?.paint ? -1 : 1),
		shape === "canvas" ? -top : top,
	);

	return {
		params,
		twists,
		sheet,
		art: wraps && art ? art : undefined,
		print,
		shoe,
		marks,
	};
};

export type GlSculpted = {
	// His picture read back from the card: x, y to x + w, y + h of it, top
	// row first, as an ImageData (sculpt.ts's colors, rimmed) - his body, or
	// what goes over his head (if anything does: `over`).
	read: (
		x: number,
		y: number,
		w: number,
		h: number,
		over?: boolean,
	) => ImageData | undefined;
	over: boolean;
	head: { x: number; y: number; r: number };
	// A box round everything drawn (sprite pixels, ends included) - no
	// tighter than it need be, nothing of him outside it.
	box: { x0: number; y0: number; x1: number; y1: number };
};

// HIS SPRITE, as sculpt has it (w x h of its pixels, each px screen pixels,
// its top left at (ox, oy) on the screen) - on the card's sheet. Nothing,
// if he is not one for the card: sculpt him on the page.
export const glSculpt = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px: number,
	ox: number,
	oy: number,
	w: number,
	h: number,
	// (His uniform as cloth: see meshGl.ts meshDraw.)
	cloth = true,
): GlSculpted | undefined => {
	const g = glCard();
	if (!g || w > MAX_SIDE / 2 || h > MAX_SIDE) {
		return undefined;
	}
	if (g.gl.isContextLost()) {
		off = true;
		why = "context lost";
		return undefined;
	}
	// (Drawn as a man - see sculpt.ts: his body from the mesh, here too, if
	// it can be; his hands, and what is in them, sculpted over it.)
	const real = look.real === true && meshReady();
	const mesh = real && meshGlOk() ? meshOf(g) : undefined;
	if (real && (!mesh || w * MESH_SS > MAX_SIDE || h * MESH_SS > MAX_SIDE)) {
		return undefined;
	}
	const b = build(cam, st, body, look, px, ox, oy, true);
	// (Drawn as a man whose head is in the mesh, his head is drawn with the
	// rest of him: nothing goes over it - see sculpt.ts.)
	const late = !(real && MESH_HEAD);
	const t = massTable(b, real);
	if (!t) {
		return undefined;
	}
	const { n, lineW, margin, ball, x0, y0, x1, y1 } = t;
	const { gl } = g;

	const {
		sheet,
		art: artOn,
		print,
		shoe,
		marks,
	} = paintParams(cam, st, body, look, b, late, lineW, margin, ball);
	const art = artOn;
	const wraps = artOn ? b.wraps : undefined;

	// What he is painted from.
	let sheetTex = g.blank;
	if (sheet) {
		let t = g.sheets.get(sheet.big);
		const pixels = t ? undefined : sheetPixels(sheet.big);
		if (!t && pixels) {
			t = texture(gl, gl.LINEAR);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_MIN_FILTER,
				gl.LINEAR_MIPMAP_LINEAR,
			);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
			gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
			gl.texImage2D(
				gl.TEXTURE_2D,
				0,
				gl.RGBA,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				pixels,
			);
			gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
			gl.generateMipmap(gl.TEXTURE_2D);
			g.sheets.set(sheet.big, t);
			sheetUploaded(sheet.big);
		}
		sheetTex = t ?? g.blank;
	}
	const wornTex = (art: ShoeArt | undefined) => {
		if (!art) {
			return g.blank;
		}
		let t = g.shoes.get(art);
		if (!t) {
			t = texture(gl, gl.LINEAR);
			shoeArtImage(gl, art);
			g.shoes.set(art, t);
		}
		return t;
	};
	const shoeTex = wornTex(shoe);
	const marksTex = wornTex(marks);
	let artTex = g.blank;
	if (wraps && art) {
		let t = g.arts.get(art);
		if (!t) {
			t = texture(gl, gl.LINEAR);
			artTexImage(gl, art);
			g.arts.set(art, t);
		}
		artTex = t;
	}
	let printTex = g.blank;
	if (print) {
		let t = g.prints.get(print);
		if (!t) {
			t = texture(gl, gl.NEAREST);
			gl.texImage2D(
				gl.TEXTURE_2D,
				0,
				gl.RGBA8,
				print.n,
				print.n,
				0,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				print.rgba,
			);
			g.prints.set(print, t);
		}
		printTex = t;
	}

	// (Nothing of him is outside this box: no pixel outside it is asked.)
	const box = {
		x0: Math.max(0, Math.floor(x0 - margin)),
		y0: Math.max(0, Math.floor(y0 - margin)),
		x1: Math.min(w - 1, Math.ceil(x1 + margin)),
		y1: Math.min(h - 1, Math.ceil(y1 + margin)),
	};
	if (!mesh && (box.x1 < box.x0 || box.y1 < box.y0)) {
		return undefined;
	}
	// (Drawn as a man, the masses are just his hands: what of him is not
	// near them is his body from the mesh alone.)
	const hand = { ...box };

	roomFor(g, w, h);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, g.masses);
	gl.texSubImage2D(
		gl.TEXTURE_2D,
		0,
		0,
		0,
		TEX_W,
		TEX_H,
		gl.RGBA,
		gl.FLOAT,
		table,
	);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, sheetTex);
	gl.activeTexture(gl.TEXTURE2);
	gl.bindTexture(gl.TEXTURE_2D, artTex);
	gl.activeTexture(gl.TEXTURE3);
	gl.bindTexture(gl.TEXTURE_2D, printTex);
	gl.activeTexture(gl.TEXTURE0 + SHOE_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, shoeTex);
	gl.activeTexture(gl.TEXTURE0 + SHOE_UNIT + 1);
	gl.bindTexture(gl.TEXTURE_2D, marksTex);
	// His body from the mesh, first.
	let drawn: MeshDrawn | undefined;
	if (mesh) {
		drawn = meshDraw(
			gl,
			mesh,
			b,
			cam,
			st,
			body,
			look,
			px,
			ox,
			oy,
			w,
			h,
			params,
			twists,
			cloth,
		);
		if (drawn) {
			box.x0 = Math.min(box.x0, drawn.box.x0);
			box.y0 = Math.min(box.y0, drawn.box.y0);
			box.x1 = Math.max(box.x1, drawn.box.x1);
			box.y1 = Math.max(box.y1, drawn.box.y1);
		}
		if (box.x1 < box.x0 || box.y1 < box.y0) {
			return undefined;
		}
	}
	// Shaded.
	gl.bindFramebuffer(gl.FRAMEBUFFER, g.fbo);
	gl.viewport(0, 0, w, h);
	gl.enable(gl.SCISSOR_TEST);
	gl.scissor(0, 0, w, h);
	gl.clearBufferfv(gl.COLOR, 0, [0, 0, 0, 0]);
	gl.clearBufferfv(gl.COLOR, 1, [0, 0, 0, 0]);
	gl.scissor(box.x0, box.y0, box.x1 - box.x0 + 1, box.y1 - box.y0 + 1);
	gl.useProgram(g.shade);
	if (mesh && drawn) {
		gl.activeTexture(gl.TEXTURE0 + MESH_COL_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, mesh.col);
		gl.activeTexture(gl.TEXTURE0 + MESH_COL_UNIT + 1);
		gl.bindTexture(gl.TEXTURE_2D, mesh.z);
		gl.uniform1i(g.uMesh, 1);
		gl.uniform4f(g.uHand, hand.x0, hand.y0, hand.x1 + 1, hand.y1 + 1);
	} else {
		gl.uniform1i(g.uMesh, 0);
	}
	gl.uniform4fv(g.uP, params);
	gl.uniform3fv(g.uT, twists);
	gl.uniform1i(g.uN, n);
	gl.drawArrays(gl.TRIANGLES, 0, 3);

	// Rimmed, onto the sheet read back: all of him, then what goes over his
	// head (just round what is drawn: nothing else is read).
	const over = late && b.late.some(Boolean);
	gl.bindFramebuffer(gl.FRAMEBUFFER, g.outFbo);
	gl.useProgram(g.rim);
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, g.col);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, g.late);
	const rx0 = Math.max(0, box.x0 - 1);
	const ry0 = Math.max(0, box.y0 - 1);
	const rx1 = Math.min(w, box.x1 + 2);
	const ry1 = Math.min(h, box.y1 + 2);
	for (const part of over ? [0, 1] : [0]) {
		gl.viewport(part * w, 0, w, h);
		gl.scissor(part * w + rx0, ry0, rx1 - rx0, ry1 - ry0);
		gl.uniform1i(g.uOver, part);
		gl.uniform4f(g.uBox, w, h, part * w, 0);
		gl.drawArrays(gl.TRIANGLES, 0, 3);
	}
	gl.disable(gl.SCISSOR_TEST);
	if (gl.isContextLost()) {
		off = true;
		why = "context lost";
		return undefined;
	}

	const sw = w;
	return {
		read: (x, y, rw, rh, late = false) => {
			if (rw <= 0 || rh <= 0 || gl.isContextLost()) {
				return undefined;
			}
			const img = new ImageData(rw, rh);
			gl.bindFramebuffer(gl.FRAMEBUFFER, g.outFbo);
			gl.readPixels(
				x + (late ? sw : 0),
				y,
				rw,
				rh,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				new Uint8Array(img.data.buffer),
			);
			return img;
		},
		over,
		head: b.head,
		box,
	};
};

// ---- whether it is any quicker ------------------------------------------------

// The card is timed over its first men against the page's own sculptor
// making some of the same ones (`page`: how long it takes over the man just
// made, ms): a card that is no quicker than the page - one that is no card
// at all, the browser doing its sums for it - is no help, and not used.
// (The first few are slow anywhere: the shader's first use.)
const WARM = 6;
const JUDGED = 30;
const EVERY = 5;
// (Far slower than the page a third of the way in: no need of the rest.)
const EARLY = 10;
const FAR = 2;
let timed = "";
// What became of the card on this device, in a line (see broadcast's
// capture of it): in use, never there, or given up - and why - and how it
// timed against the page.
export const glReport = (): string =>
	`${card === undefined ? "not tried" : card === null ? `none (${why})` : off ? `off (${why})` : "on"}${
		timed
			? `, timed ${timed}`
			: took.n >= 0 && card
				? `, timing (${took.n})`
				: ""
	}${asked() === null ? "" : `, asked ${asked()}`}`;
export const glTook = (ms: number, page: () => number) => {
	if (took.n < 0 || glForced()) {
		return;
	}
	took.n += 1;
	const judged = took.n - WARM;
	if (judged <= 0) {
		return;
	}
	took.ms += ms;
	if (judged % EVERY === 0) {
		took.page += page();
		took.pages += 1;
	}
	const slower = (by: number) =>
		took.pages > 0 && took.ms / judged > (took.page / took.pages) * by;
	if (judged === EARLY ? slower(FAR) : judged >= JUDGED) {
		timed = `${(took.ms / judged).toFixed(2)}ms a man, the page ${
			took.pages > 0 ? (took.page / took.pages).toFixed(2) : "?"
		}ms`;
		if (slower(judged >= JUDGED ? 1 : FAR)) {
			glOff("no quicker than the page");
		}
		took.n = -1;
	}
};
