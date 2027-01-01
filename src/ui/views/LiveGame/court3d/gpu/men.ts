import { keyWay } from "../keyLight.ts";
import type { PicCanvas } from "../canvases.ts";
import type { Camera } from "../camera.ts";
import {
	CLOTH_W,
	type ClothFit,
	type ClothKept,
	clothOn,
	clothTexels,
} from "../clothMoves.ts";
import { neckLook, type PlayerState } from "../evaluate.ts";
import type { FaceTex } from "../faces.ts";
import {
	bowOf,
	headRadius,
	deepNow,
	headWithDepth,
	underJaw,
} from "../figure.ts";
import type { Look } from "../dress.ts";
import { onTheCard, toHand } from "../forCard.ts";
import { ballChannel, ballLeather, type PrintLevel } from "../gameBall.ts";
import { printRound, sidesEndOf } from "../clothPrint.ts";
import { ART_PANELS, ART_W, type KitArt } from "../kitArt.ts";
import {
	CARRIED_MADE,
	SHOE_LAID,
	CLOTH_ON,
	DRAPE,
	DRAPE_BONES,
	facesIn,
	GARB,
	garbOf,
	inOwnCloth,
	inStaffWear,
	inStreetWear,
	type Mesh,
	MESH_BONES,
	PIECE_OF,
	MESH_KINDS,
	MESH_REST,
	meshData,
	streetLodsIn,
	meshLocals,
	meshMadeOf,
	meshRaised,
	meshTrunkOf,
	meshTurns,
	turnNeck,
	OVER_KIT_WEAR,
	OWN_WEAR,
	STREET_WEAR,
	SHOE_PANEL,
	SHOE_PART,
	shoeShapeOf,
	THIGH_OUT,
	TORSO_REST,
	unpack,
	WEARS,
	wearOf,
} from "../meshBody.ts";
import { type Lamps, LIT_FLOATS, litBy } from "../lamps.ts";
import {
	KIT_CLOTH_OPT,
	MESH_PAINT,
	OWN_KIT_OPT,
	meshFaceOf,
	meshPaintOf,
	REAL_CLOTH,
	REAL_FOAM,
	REAL_HIDE,
	REAL_LEATHER,
	REAL_LIT,
	REAL_SKIN,
} from "../meshGl.ts";
import {
	CAPSULE_FLOATS,
	CAPSULES,
	capsulesOf,
	HAND_OF,
	OCCLUDED_GLSL,
	partsOf,
	placeCapsules,
} from "../meshOcclude.ts";
import { LOOK } from "./look.ts";
import type { Body } from "../poses.ts";
import type { ShoeArt } from "../shoeArt.ts";
import { OWN_GARB, OWN_KIT } from "../ownKit.ts";
import { STAFF_GARB, STAFF_WEAR, staffOpt } from "../staffWear.ts";
import {
	LAP_UNDER,
	STREET_BOTTOM_GARB,
	STREET_GARB,
	STREET_INNER,
	streetOpt,
} from "../streetWear.ts";
import {
	build,
	type Built,
	hemOf,
	MESH_KEEPS,
	MESH_LAYERED,
	MESH_SHELLS,
	meshRig,
	type RigKept,
	rigKept,
	sheetAhead,
	sheetPixels,
	sheetUploaded,
	TYPICAL_BODY,
	wrapsFor,
} from "../sculpt.ts";
import { BOWL_FAR, BOWL_NEAR } from "../bowlData.ts";
import {
	MASS_TABLE,
	massTable,
	COLOR_AT,
	PAINT_COMMON,
	PAINT_HEAD,
	artTexImage,
	shoeArtImage,
	paintParams,
	SCULPT_AT,
	SHEET_LOD_AT,
	MORE_AT,
	REACH_AT,
	WORN_AT,
} from "../sculptGl.ts";
import { HEM_TODAY, shortsFlareFor } from "../shortsEra.ts";
import { ONE_SKIN_GLSL } from "../skin.ts";
import { OUTLINE, SHINE_BANDS } from "../sprite.ts";
import { ballMapOn } from "./ballMap.ts";
import { facesInOrderSteps } from "./faceOrder.ts";
import { attrib, buffer, compileSoon, readFrom, type Prog } from "./gl.ts";
import { headPose } from "./heads3d.ts";
import type { FaceKept } from "../faceLife.ts";
import { type Coarser, coarserSteps, type SeenAs } from "./lod.ts";
import { ByMaker } from "./turns.ts";
import { coarseHere } from "../here.ts";
import { detailNow } from "../detail.ts";
import { seenPx } from "../resolution.ts";
import { ARM_PIECES, LEG_PIECES, WORN_OUT_GLSL, WORN_PIECES } from "../worn.ts";

// THE MEN AS ONE MESH EACH, BENT AND PAINTED ON THE GRAPHICS CARD: the body
// as the court has it (see meshBody.ts), sent to the card once - each point,
// the pieces that hold it and where in each - and each frame only each
// man's pieces as posed, his body's and his fingers' (a row of numbers
// each: see BONE). The card does for every point of him what meshBody.ts
// skinned does - where it is, where his trunk alone carries it, his ribs
// kept under a raised arm - and for every pixel of him what the sprite's
// card does (see meshGl.ts MESH_PAINT):
// what he wears there, painted as sculpt.ts paints it (his jersey's cut and
// trim, his team's picture, his number and name, his shorts, socks, shoes,
// sleeves and bands), and lit the same.

const B = MESH_BONES.length;
// (His skull's piece, the last of his neck's three - see meshBody.ts
// turnNeck.)
const NECK_FROM = MESH_BONES.indexOf("neck1");
const HEAD_BONE = MESH_BONES.indexOf("head");
// His reflection in the floor, lit as a render has him: all of it from the
// floor to this far up him (of his height), none from this far - about as
// much of him in all as the steps of sprite.ts SHINE_BANDS show.
const SHINE_FADE = [0.04, 0.74] as const;
// (Drawn plainly - see drawCasts - how light he is, of his colors: what
// the lights leave of them on all of him, about.)
const FLAT_LIT = 0.8;
// (What is in a floor's polish is there in the place of the lit stands that
// would be: a white jersey is a pale streak down the maple, a dark one a
// dark streak, as on any broadcast - so much of him laid over the floor's own.
// Till 2026-12-23 he was only light added to it: plain in a dark apron or a
// painted lane, and nothing at all on bare maple, where the game is.)
// HIS SHADOW IS DARKEST AT HIS FEET, AND GONE BY SO FAR UP HIM (of his
// height): the lights over a floor are rows of lamps, not one - what is
// near the floor keeps all of them off it, what is further up only some of
// them, further apart. So much darker at his feet than CAST_ALPHA.
// (Out on a football field the lights are banks of them, far off to its sides:
// all of him keeps them off the grass, his shadow as long as he is.)
const CAST_NEAR = OWN_KIT ? 1.25 : 2.2;
const CAST_TOP = OWN_KIT ? 1.9 : 0.62;
// (The kinds of face that are his legs, hip to ankle: his trousers, when he
// is in them.)
const LEG_KINDS = MESH_KINDS.flatMap((k, i) =>
	/^(shorts|thigh|shin)[LR]$/.test(k) ? [i] : [],
);
// (And those a sleeve is on.)
const SLEEVE_KINDS = MESH_KINDS.flatMap((k, i) =>
	/^upper[LR]$/.test(k) ? [i] : [],
);
// How much of what a crease takes of the light from all round it (see
// meshBody.ts shade) it takes of the lights over him too.
const CREASE_KEY = 0.6;
// HIS NECK UNDER HIS HEAD: his head a mesh of its own (see heads3d.ts), set
// on his neck - the two in each other under his jaw and behind it, all but
// flat on each other there, so that where they cross his neck came out
// through his jaw in a ragged line (Alex, 2026-12-16). So his neck is drawn
// as if so much further from the camera than it is (heights), from none at
// its foot to all of it from so far up him (heights, at rest): his head
// over it wherever the two come close, as what he wears is over his skin -
// his jaw's own edge, smooth, the line between them.
const NECK_UNDER = { most: 0.01, from: 0.75, to: 0.79 } as const;
const NECK_K = MESH_KINDS.indexOf("neck");
// (How much thinner than his legs his thighs in his shorts are made -
// heights: tools/court3d-body/clothes.py THIGH_IN, and what the corners they
// are cut in leave: thinner still up in them than they are ever bare. Past
// where his bare leg begins, `under`, less and less of it: his leg over them
// there, no step between the two above his knee.)
const THIGH_THIN = {
	by: 0.005,
	at: [0.37, 0.3],
	under: [0.262, 0.29],
} as const;
// (His shorts kept off his thighs: never nearer than so much past his skin -
// heights - which is so much further out each foot up his thigh; from his
// hip, all of it so far down; and of a point part his thigh's, so many times
// its part.)
const THIGH_KEEPS = { gap: 0.003, taper: 0.13, from: 0.03, held: 2 } as const;
// (And a hand on them pressing them in, not through them: his hand from so
// far past his wrist to so far, so thick and so wide - heights: all of it to
// there, none from there on - its middle at most so far in under them;
// further in is none of it resting on them.)
const HAND_REST = {
	from: 0.015,
	to: 0.095,
	thick: 0.016,
	wide: [0.026, 0.048],
	in: 0.08,
} as const;
const HAND_BONES = [
	MESH_BONES.indexOf("handR"),
	MESH_BONES.indexOf("handL"),
] as const;
// (What of him his jersey lies on: his trunk, the foot of his neck, the
// tops of his arms.)
const KIT_ON = MESH_KINDS.flatMap((k, i) =>
	/^(torso|neck|upper)/.test(k) ? [i] : [],
);
const SHOE_KINDS = MESH_SHELLS.flatMap((s, k) => (s === "shoe" ? [k] : []));
// A piece's numbers, in texels: its turn and move (a dual quaternion, two),
// where it starts and how far it is stretched along, which way along it,
// forward, his left (and how far it is stretched round).
const BONE = 6;
// After his pieces' numbers, his own, in texels: where he stands and which
// way he faces; his height, how far each arm is raised (see meshRaised) and
// how dark his shadows are (0: none); the lean of each of his two shadows
// (see scene.ts castOf); how high the floor under him is (a stage), how
// much of his own shade on him as he is posed he is drawn with (see
// SHADE_TALL) and whether he is in trousers (1: see meshBody.ts
// hangTrousers); the way to the key light, in his frame, and what he wears
// (see meshBody.ts WEAR: 1 his uniform). Then his parts as rods, as posed
// (see meshOcclude.ts): each end a texel - where it is, and how thick there.
const OWN = 5;
const CAPS_AT = B * BONE + OWN;
// (And after those, how much of each way his jersey and shorts go as cloth
// he is in - see clothMoves.ts - four a texel.)
const CLOTH_AT = CAPS_AT + CAPSULES * 2;
const CLOTH_N = 32;
// (And last what he is, a color each, for his reflection drawn plainly: see
// drawCasts - his skin, his top, his bottoms, his shoes.)
const FLAT_AT = CLOTH_AT + CLOTH_N / 4;
const FLAT_OF = [COLOR_AT.skin, COLOR_AT.top, COLOR_AT.bottoms, COLOR_AT.shoe];
const ROW_W = FLAT_AT + FLAT_OF.length;
// A POINT OF HIM ON THE CARD, each of its numbers in no more room than it
// needs (2026-12-22: 212 bytes a point till then, every number a float -
// 100 now, some 40,000 points of him, and again for each length of shorts
// and cut of shoe on the floor). What is the same whatever he wears, in
// fours of bytes: see vertexOn. And where it is held (HELD, in twos): four
// places in its pieces' frames, each with the piece its trunk alone carries
// it with; and four in those, three of them with a part of where it was as
// made (see arrayFor) - in steps of LOCAL_STEP of his height.
const FIXED = 9;
const HELD = 32;
const LOCAL_STEP = 1 / 60_000;
const LOCAL_STEP_GLSL = LOCAL_STEP.toFixed(12);
// HIS SKIN UNDER HIS CLOTH, drawn as if so much further from the camera
// than it is (heights; from none at the cloth's edge to all of it so far in
// under it - see garments.py cover): nothing of him through his jersey or
// his shorts however he moves, as his neck is under his head (NECK_UNDER).
// His thighs, all of them in his shorts, more; and his legs from so far up
// (all of it from so far) where the hem swings.
const CLOTH_UNDER = {
	trunk: 0.006,
	// (Under his street clothes, looser on him, their sleeve drawn right up
	// past his armpit with his arm straight up: his trunk and the top of his
	// arm further in - all of it down to where a short sleeve ends, none by
	// his elbow: so far out to his side at rest, his arms out from it.)
	loose: 0.03,
	own: 0.022,
	neck: 0.055,
	collar: [0.742, 0.765],
	arm: [0.165, 0.195],
	in: 0.008,
	thigh: 0.016,
	leg: [0.17, 0.24],
	waist: [0.62, 0.66],
	// (His shorts under a top worn over his uniform - see OVER_KIT_WEAR -
	// from below its hem on up: their cloth moves, its hem over them does
	// not.)
	kit: 0.015,
	hem: [0.36, 0.39],
} as const;
// (Men drawn at most in a frame: rows of numbers on the card.)
const ROWS = 64;
export const MEN_ROWS = ROWS;
// What each point of him is held by, in the same places in every program
// that draws him (one vertex array serves them all - see gl.ts compile).
const LOCS = [
	"aBone",
	"aW",
	"aN",
	"aFace",
	"aMisc",
	"aL0",
	"aL1",
	"aL2",
	"aL3",
	"aC0",
	"aC1",
	"aC2",
	"aC3",
	"aShade",
] as const;

// His dark edge: each point of him so far out along its normal (feet), to
// see which way on the picture that is - and no edge on a face of him whose
// points face the camera more than this much of it (a face the pose has
// turned over, in the middle of his jersey: his edge is round him, where
// his points face across the picture).
const EDGE_OUT = 0.05;
const EDGE_TOWARD = 0.5;
// The inside of his uniform (seen up a leg of his shorts, in at an armhole):
// so much of its cloth's color, out of the light.
const INSIDE = 0.55;

// Which of his arms and legs each kind of face is of - 0 and 1 his arms, right
// and left, 2 and 3 his legs, and 4 more a hand's end of his forearm - and how
// far off him what he wears there stands at a point of it, `at` as he is
// posed and `y` as he is at rest: see worn.ts.
const kindsOf = (names: string[]) =>
	names.map((name) => MESH_KINDS.indexOf(name)).join(", ");
const STOOD_OFF = `const int LIMB_OF[${MESH_KINDS.length}] = int[${MESH_KINDS.length}](${MESH_KINDS.map(
	(name) => {
		const side = name.endsWith("L") ? 1 : 0;
		return /^(upper|fore)[LR]$/.test(name)
			? side
			: /^(thigh|shin)[LR]$/.test(name)
				? 2 + side
				: /^hand[LR]$/.test(name)
					? 4 + side
					: -1;
	},
).join(", ")});
const ivec4 LIMB_UPPER = ivec4(${kindsOf(["upperR", "upperL", "thighR", "thighL"])});
const ivec4 LIMB_LOWER = ivec4(${kindsOf(["foreR", "foreL", "shinR", "shinL"])});
${WORN_OUT_GLSL}float stoodOff(vec3 at, vec3 y, int limb) {
	// (Nothing on it: see worn.ts wornReach.)
	vec4 reach = uP[${REACH_AT} + (limb & 1)];
	bool leg = limb > 1;
	vec2 on = leg ? reach.zw : reach.xy;
	if (on.x > on.y) {
		return 0.0;
	}
	int u = LIMB_UPPER[limb] * 2;
	int l = LIMB_LOWER[limb] * 2;
	vec3 a = uMK[u + 1].xyz - uMK[u].xyz;
	vec3 b = uMK[l + 1].xyz - uMK[l].xyz;
	float al = length(a);
	float bl = length(b);
	bool lower = dot(at - uMK[l].xyz, a / al + b / bl) > 0.0;
	float s = lower
		? 1.0 + dot(at - uMK[l].xyz, b) / (bl * bl)
		: dot(at - uMK[u].xyz, a) / (al * al);
	return s < on.x || s > on.y ? 0.0 : wornOut(
		${WORN_AT} + (limb & 1) * ${WORN_PIECES} + (leg ? ${ARM_PIECES} : 0),
		leg ? ${LEG_PIECES} : ${ARM_PIECES},
		s,
		lower ? bl : al,
		y,
		leg
	);
}
`;

// EACH DRAWING OF HIM, his points bent as posed on the way (as meshBody.ts
// skinned does) - and of a batch of men at once, his row and theirs after
// it (see uFirst): every man on the floor's dark edge in one go, every
// shadow they cast in another. (Bent for each drawing: the bending is
// nothing to a card, where each drawing handed it is a wait on a phone.)
// A program each way he is drawn, working out of each point of him what
// that way draws and nothing else (2026-12-04 - one for all of them till
// then, `old`, kept for a test of the card: see bench.ts): `body` him, as
// he is lit, his own shade on him too; `shine` his reflection in the floor;
// `plain` his dark edge and his shadows, where he is and no more. Drawn one
// man at a time, him and his reflection read what is his alone of each
// point's numbers from his own block (see OWN_MORE) - the same numbers as
// in his row, not each fetched again for each point of him, his parts as
// rods (see meshOcclude.ts) 34 times over.
type VertKind = "old" | "body" | "shine" | "plain";
export const menVert = (kind: VertKind) => {
	const old = kind === "old";
	const body = kind === "body";
	const shine = kind === "shine";
	const plain = kind === "plain";
	// (What he is painted with worked out: not for his edge or shadows.)
	const painted = !plain;
	// (Batched, or in more than one mode.)
	const modes = old || plain;
	const blocked = body || shine;
	const out = (on: boolean, s: string) => (on ? s : "");
	return `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
in vec4 aBone;
in vec4 aW;
in vec3 aN;
in vec4 aFace;
// The kind of face it is in, how much it goes with his arm, how much it is
// kept to his trunk under a raised arm (255: all), and which arm (and two
// for the last of aShade's parts).
in vec4 aMisc;
// Where it is held in each piece's frame (in LOCAL_STEPs) - and the piece
// that carries it with his trunk alone...
in vec4 aL0;
in vec4 aL1;
in vec4 aL2;
in vec4 aL3;
// ... and where in that one's - and where it was as made, a point of his
// uniform, before it hung as cloth (forward, his left, up, from where it is
// at rest - see meshBody.ts paint): what is printed on it painted there,
// over its folds as a print is.
in vec4 aC0;
in vec4 aC1;
in vec4 aC2;
in vec4 aC3;
// How much of the light it keeps for the creases it is in, out of his
// uniform and in it (see meshBody.ts shade; 255: all), the parts of him it
// is of (a bit each - see meshOcclude.ts partsOf), and which point of his
// jersey and shorts as cloth it is (from 1; 0 none: see clothMoves.ts).
in vec4 aShade;
uniform mat4 uView;
// How far each of those goes, each way (see clothMoves.ts clothTexels).
uniform highp usampler2D uCloth;
// (How many points his jersey is, how many texels a point of it and one of
// his shorts, and the first of his shorts' numbers in his row, in texels;
// and how much of a normal each garment's steps are.)
uniform ivec4 uClothAt;
uniform vec2 uClothTurn;
// Each piece at rest: where it starts, along it, forward, his left.
uniform vec4 uRest[${B * 3}];
uniform sampler2D uBones;
${out(
	!blocked,
	`// His row (and each of a batch drawn at once, the next row on).
uniform int uFirst;
`,
)}${out(
		modes,
		`// Drawn as: 0 himself, 1 the dark edge round him (his back faces, a pixel
// out), 2 his shadows cast over the floor - both of them, each a man of
// the batch twice over, or only the one uCast (0 or 1) - 3 his reflection
// in it.
uniform int uMode;
uniform int uCast;
// A pixel, in the picture's -1 to 1.
uniform vec2 uPx;
`,
	)}${out(
		old,
		`// His own shade on him worked out as he is posed (see meshOcclude.ts): not
// for a man small on the picture (see SHADE_TALL).
uniform int uShade;
`,
	)}${out(blocked, OWN_BLOCK)}${out(
		old || shine,
		`// How far up him a point is (off the floor under him, feet).
out float vUp;
`,
	)}${out(
		painted,
		`out vec3 vP;
out vec3 vT;
out vec3 vN;
out vec4 vFace;
out float vArm;
flat out int vKind;
// How much of the light the rest of him leaves it: of the light from all
// round, and of the lights over him.
out vec2 vShade;
// Where it is on him at rest (feet: his sweat's patches stay where they
// are on him as he moves), and how worked up he is (see skin.ts heatAt).
out vec4 vSkin;
`,
	)}${out(
		!body,
		`// His height; how dark his shadow; a depth his and this shadow's alone (see
// PLAIN_FRAG).
flat out vec3 vMan;
`,
	)}${out(
		modes,
		`// His edge: how far from the camera the point faces (feet in ${EDGE_OUT} of
// its normal: under 0, toward it).
out float vAway;
`,
	)}${out(
		plain,
		`// His reflection drawn plainly, with his shadows (see drawCasts): its color
// there, and how strong (0: none).
uniform float uShine;
out vec4 vFlat;
// How far each of his points stands out from him (see LOD_SWELL).
uniform float uSwell;
`,
	)}int row;
float H;
vec4 bt(int b, int j) {
	return texelFetch(uBones, ivec2(b * ${BONE} + j, row), 0);
}
${
	blocked
		? `vec4 own(int j) {
	return uMe[j];
}
vec4 cap(int k, int e) {
	return uCaps[k * 2 + e];
}`
		: `vec4 own(int j) {
	return texelFetch(uBones, ivec2(${B * BONE} + j, row), 0);
}
vec4 cap(int k, int e) {
	return texelFetch(uBones, ivec2(${CAPS_AT} + k * 2 + e, row), 0);
}`
}
${out(old || body, `${OCCLUDED_GLSL}\n`)}${out(blocked, STOOD_OFF)}vec3 restAt(int b, vec3 l) {
	vec4 r0 = uRest[b * 3];
	vec4 r1 = uRest[b * 3 + 1];
	vec4 r2 = uRest[b * 3 + 2];
	vec2 st = vec2(bt(b, 2).w, bt(b, 3).w);
	return (r0.xyz + vec3(r0.w, r1.xy) * (l.x * st.x) +
		vec3(r1.zw, r2.x) * (l.y * st.y) + r2.yzw * (l.z * st.y)) * H;
}
// (A point of his shorts at p, so far off his thigh at rest - heights - and
// so much his thigh b's: in toward its middle as he sits - see meshBody.ts
// DRAPE.)
vec3 draped(vec3 p, int b, float w, float clear) {
	vec3 a = normalize(bt(b, 3).xyz);
	vec3 d = p - bt(b, 2).xyz;
	vec3 r = d - a * dot(d, a);
	float rl = length(r);
	if (rl < 1e-6) {
		return p;
	}
	float k = w
		* smoothstep(${DRAPE.flat[0]}, ${DRAPE.flat[1]}, 1.0 - abs(a.z))
		* smoothstep(${DRAPE.up[0].toFixed(1)}, ${DRAPE.up[1]}, r.z / rl);
	float pull = min(max(0.0, clear * ${DRAPE.keep} - ${DRAPE.gap}) * H * k, rl * 0.5);
	return p - r / rl * pull;
}
// (A point of his shorts gone from p to q, so far off his thigh at rest -
// heights - and so much his thigh b's: how much further it goes, in from a
// hand resting on it, and out of his thigh - see THIGH_KEEPS, HAND_REST.)
vec3 laid(vec3 p, vec3 q, int b, float w, float clear) {
	vec3 a = normalize(bt(b, 3).xyz);
	vec3 h = bt(b, 2).xyz;
	vec3 d = p - h;
	vec3 e = q - h;
	float down = dot(d, a);
	float now = dot(e, a);
	vec3 r = e - a * now;
	float rl = length(r);
	if (rl < 1e-6) {
		return vec3(0.0);
	}
	r /= rl;
	float to = rl;
	for (int i = 0; i < 2; i++) {
		int hand = i == 0 ? ${HAND_BONES[0]} : ${HAND_BONES[1]};
		vec3 along = normalize(bt(hand, 3).xyz);
		vec3 o = q - bt(hand, 2).xyz;
		o -= along * clamp(dot(o, along), ${HAND_REST.from} * H, ${HAND_REST.to} * H);
		float out1 = dot(o, r);
		float aside = length(o - r * out1) / H;
		if (aside < ${HAND_REST.wide[1]} && out1 < ${HAND_REST.in} * H) {
			to = min(to, rl - max(0.0, out1 + ${HAND_REST.thick} * H)
				* (1.0 - smoothstep(${HAND_REST.wide[0]}, ${HAND_REST.wide[1]}, aside)));
		}
	}
	vec3 hung = d - a * down;
	float ol = length(hung);
	float skin = ol - (clear - ${THIGH_KEEPS.gap}) * H
		+ ${THIGH_KEEPS.taper} * (down - now);
	// (Out the way it was hung on him, not the way it is off him now: gone in
	// past the middle of his thigh, that was out of the far side of it, and
	// the cloth between it and the next of it was in him - holes in his
	// shorts, his legs in them, as he ran.)
	vec3 on = r * to;
	if (ol > 1e-6) {
		hung /= ol;
		float out0 = dot(on, hung);
		float free = max(0.0, skin * abs(skin) - dot(on, on) + out0 * out0);
		on += hung * max(0.0, sqrt(free) - out0);
	}
	return (on - r * rl)
		* smoothstep(0.0, ${THIGH_KEEPS.from}, now / H) * min(1.0, w * ${THIGH_KEEPS.held.toFixed(1)});
}
// (Three numbers of 10 bits, each with its sign.)
vec3 tens(uint v) {
	return vec3(ivec3(int(v << 22), int(v << 12), int(v << 2)) >> 22) / 508.0;
}
// (How far point i of his jersey and shorts is off where it was hung, as he
// moves - heights, as he is at rest - and its normal there.)
void clothMoved(int i, inout vec3 to${out(painted, ", inout vec3 nl")}) {
	bool legs = i >= uClothAt.x;
	int per = legs ? uClothAt.z : uClothAt.y;
	int t = legs ? uClothAt.x * uClothAt.y + (i - uClothAt.x) * per : i * per;
	int from = ${CLOTH_AT} + (legs ? uClothAt.w : 0);
	for (int j = 0; j < per; j++) {
		vec4 four = texelFetch(uBones, ivec2(from + (j >> 1), row), 0);
		vec2 on = (j & 1) == 0 ? four.xy : four.zw;
		uvec4 way = texelFetch(uCloth, ivec2((t + j) & ${CLOTH_W - 1}, (t + j) / ${CLOTH_W}), 0);
		to += tens(way.x) * on.x + tens(way.z) * on.y;
${out(
	painted,
	`		nl += (tens(way.y) * on.x + tens(way.w) * on.y) *
			(legs ? uClothTurn.y : uClothTurn.x);
`,
)}	}
}
vec3 frameAt(int b, vec3 l) {
	vec4 h = bt(b, 2);
	vec4 a = bt(b, 3);
	return h.xyz + a.xyz * (l.x * h.w * H) + bt(b, 4).xyz * (l.y * a.w * H) +
		bt(b, 5).xyz * (l.z * a.w * H);
}
void main() {
${
	modes
		? `	bool both = uMode == 2 && uCast < 0;
	int each = ${plain ? "uShine > 0.0 ? 3 : 2" : "2"};
	int which = both ? gl_InstanceID % each : max(uCast, 0);
	row = uFirst + (both ? gl_InstanceID / each : gl_InstanceID);
${out(
	plain,
	`	// (His reflection the first of them: his shadows over it.)
	bool shone = both && each == 3 && which == 0;
	which -= both && each == 3 ? 1 : 0;
	vFlat = vec4(0.0);
`,
)}`
		: `	row = int(uWho[0].x + 0.5);
`
}	vec4 at = own(0);
	vec4 mi = own(1);
	H = mi.x;
	vec4 face = vec4(aFace.xy / 8.0, aFace.zw / 1000.0);
	int side = int(aMisc.w + 0.5);
${
	modes
		? `	vMan = vec3(H, ${plain ? "shone ? -1.0 : " : ""}mi.w, float(row * ${plain ? "4 + (shone ? 2 : which)" : "2 + which"} + 1) / ${plain ? 512 : 256}.0);
	vAway = 0.0;
	if (uMode == 2 && mi.w <= 0.0) {
		// (No shadow of him: off the picture.)
		gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
		return;
	}
`
		: shine
			? `	vMan = vec3(H, mi.w, float(row * 2 + 1) / 256.0);
`
			: ""
}${out(
		plain,
		`	// (Under a raised arm, his ribs where his trunk has them - and where
	// not, his trunk's frame not worked out at all.)
	float kept = aMisc.z / 255.0 * ((side & 1) == 1 ? mi.z : mi.y);
	bool carried = kept != 0.0;
`,
	)}	vec3 y = vec3(0.0);
	vec4 R = vec4(0.0);
	vec4 D = vec4(0.0);
	vec3 T = vec3(0.0);
	float tw = 0.0;
${out(painted, "\tvec3 cut = vec3(0.0);\n")}	vec4 q0 = bt(int(aBone.x + 0.5), 0);
	vec4 L[4] = vec4[4](aL0, aL1, aL2, aL3);
	vec4 C[4] = vec4[4](aC0, aC1, aC2, aC3);
	for (int k = 0; k < 4; k++) {
		float w = aW[k];
		if (w <= 0.0) {
			continue;
		}
		int b = int(aBone[k] + 0.5);
		vec4 r = bt(b, 0);
		vec4 d = bt(b, 1);
		float sg = dot(r, q0) < 0.0 ? -w : w;
		R += sg * r;
		D += sg * d;
		y += w * restAt(b, L[k].xyz * ${LOCAL_STEP_GLSL});
${
	plain
		? `		if (carried) {
			// (See meshBody.ts CARRIED_MADE.)
			T += w * frameAt(int(L[k].w + 0.5) & ${CARRIED_MADE - 1}, C[k].xyz * ${LOCAL_STEP_GLSL});
			tw += w;
		}
`
		: `		// (See meshBody.ts CARRIED_MADE.)
		int cb = int(L[k].w + 0.5) & ${CARRIED_MADE - 1};
		vec3 cl = C[k].xyz * ${LOCAL_STEP_GLSL};
		vec4 ch = bt(cb, 2);
		vec4 ca = bt(cb, 3);
		cl *= vec3(ch.w, ca.w, ca.w);
		T += w * (ch.xyz + H * (ca.xyz * cl.x + bt(cb, 4).xyz * cl.y +
			bt(cb, 5).xyz * cl.z));
		cut += w * cl;
		tw += w;
`
}	}
${out(
	!old,
	`	y += aN * (${plain ? "uSwell" : shine ? "uWho[0].w" : "uWho[0].z"} * H);
`,
)}	float n = length(R);
	R /= n;
	D /= n;
	vec3 qv = R.yzw;
	vec3 t = 2.0 * cross(qv, y);
	vec3 p = y + R.x * t + cross(qv, t) +
		2.0 * (R.x * D.yzw - D.x * qv + cross(qv, D.yzw));
${
	plain
		? `	if (carried) {
		T /= tw;
		p += (T - p) * kept;
	}
`
		: `	T /= tw;
	// (Under a raised arm, his ribs where his trunk has them.)
	float kept = aMisc.z / 255.0 * ((side & 1) == 1 ? mi.z : mi.y);
	p += (T - p) * kept;
`
}	// (His shorts' legs lying on his thighs as he sits: see draped. Not as
	// cloth that moves, which lies on them as it lay - see below.)
	float asCloth = max(0.0, -own(3).z);
	if (asCloth < 1.0 && face.w > 0.0 && face.y < 0.5 && abs(face.x - ${GARB.shorts}.0) < 0.5) {
		for (int k = 0; k < 4; k++) {
			int b = int(aBone[k] + 0.5);
			if (aW[k] > 0.0 && (b == ${DRAPE_BONES[0]} || b == ${DRAPE_BONES[1]})) {
				p = draped(p, b, aW[k] * (1.0 - asCloth), face.w * 0.01);
			}
		}
	}
	// (His jersey and his shorts as cloth on him: how far this point of them
	// is off where it was hung, and its normal's turn - see clothMoves.ts.
	// What is printed on it stays where it is on it: painted by where it was
	// hung, below. His shadow as it was hung: a third of the picture's size and
	// soft, an inch of cloth is nowhere in it.)
	vec3 moved = vec3(0.0);
${out(painted, "\tvec3 turned = aN;\n")}	int cloth = int(aShade.w + 0.5) - 1;
	if (cloth >= 0 && asCloth > 0.0${out(modes, plain ? " && uMode < 2" : " && uMode != 2")}) {
		clothMoved(cloth, moved${out(painted, ", turned")});
		moved *= H;
		vec3 tm = 2.0 * cross(qv, moved);
		moved += R.x * tm + cross(qv, tm);
		if (cloth >= uClothAt.x) {
			for (int k = 0; k < 4; k++) {
				int b = int(aBone[k] + 0.5);
				if (aW[k] > 0.0 && (b == ${DRAPE_BONES[0]} || b == ${DRAPE_BONES[1]})) {
					moved += laid(p, p + moved, b, aW[k], face.w * 0.01);
				}
			}
		}
	} else if (asCloth > 0.0 && face.y < 0.5 && abs(face.x - ${GARB.thigh}.0) < 0.5) {
		// (His thighs in his shorts, made thinner than his legs are, as thick
		// where they come out of them - see THIGH_THIN.)
		vec3 on = 2.0 * cross(qv, aN);
		moved = (aN + R.x * on + cross(qv, on)) * (${THIGH_THIN.by} * H * asCloth
			* (1.0 - smoothstep(${THIGH_THIN.at[1].toFixed(2)} * H, ${THIGH_THIN.at[0]} * H, y.z))
			* smoothstep(${THIGH_THIN.under[0]} * H, ${THIGH_THIN.under[1]} * H, y.z));
	}
${out(
	painted,
	`	vec3 tn = 2.0 * cross(qv, turned);
	vec3 nn = turned + R.x * tn + cross(qv, tn);
${out(
	blocked,
	`	// (What he wears on his arms and his legs, as thick as it is.)
	int limb = LIMB_OF[int(aMisc.x + 0.5)];
	if (limb >= 0 && (limb < 4 || face.y < -1.0) &&
		(face.y > 0.5 || face.x < ${GARB.jersey - 0.5} || abs(face.x - ${GARB.thigh}.0) < 0.5)) {
		moved += normalize(nn) * stoodOff(p, y / H, limb & 3);
	} else if (limb < 0 && uP[${MORE_AT}].w > 0.5 && (face.y > 0.5 || face.x < ${GARB.jersey - 0.5})) {
		moved += normalize(nn) * undershirtOut(collarIn(y / H, H));
	}
`,
)}	vec3 made = vec3(aC0.w, aC1.w, aC2.w) * ${LOCAL_STEP_GLSL};
	vec3 tp = 2.0 * cross(qv, made);
	vec3 pp = (made + R.x * tp + cross(qv, tp)) * H;
	vP = p + pp;
	// (His shoes painted where each point is on them stood flat.)
	vT = aL0.w > ${SHOE_LAID - 0.5}
		? aC0.xyz * (${LOCAL_STEP_GLSL} * H)
		: aL0.w > ${CARRIED_MADE - 0.5} ? T : T + pp;
	if (face.y < 0.5 && face.x > ${GARB.jersey - 0.5} && face.x < ${GARB.shorts + 0.5}) {
		// HIS JERSEY AND HIS SHORTS, painted where each point of them is as
		// they were cut, whatever he does in them (see meshGl.ts meshPaint):
		// up his spine from his hips, to his left and forward, him stood
		// straight - and how far round his team's picture it is (see
		// clothPrint.ts), and how far across its front or its back.
		cut /= tw;
		if (face.x > ${GARB.jersey + 0.5} && cut.x < 0.0) {
			cut.x *= bt(${DRAPE_BONES[0]}, 2).w / bt(${MESH_BONES.indexOf("pelvis")}, 2).w;
		}
		vT = cut.xzy * H;
		float round1 = aC3.w * ${(1 / PRINT_STEPS).toFixed(10)};
		float off = fract(round1 - ${PRINT_FRONT} + 0.5) * ${ART_W}.0 - ${ART_W / 2}.0;
		vP = vec3(
			cos(round1 * ${(2 * Math.PI).toFixed(6)}),
			sin(round1 * ${(2 * Math.PI).toFixed(6)}),
			sign(off) * min(min(abs(off), ${ART_W / 2}.0 - abs(off)), ${ART_PANELS.front.w / 2}.0));
	}
	vN = nn;
	vFace = face;
	vArm = aMisc.y / 255.0;
	vKind = int(aMisc.x + 0.5);
	vSkin = vec4(y, own(3).w);
${out(old || shine, "	vUp = p.z;\n")}	// (His creases' shade whatever he is drawn as; the rest of him's on him
	// only himself - not his reflection.)
	vec4 lit = own(4);
	vec4 more = own(3);
	// (In his uniform, its own; in anything else, out of it - an official's or a coach's clothes made as cloth
	// their own either way: see meshBody.ts loadMesh.)
	float crease = abs(lit.w - 1.0) < 0.5
		? aShade.y / 255.0
		: aShade.x / 255.0;
	// (His legs under shorts that move: shaded as they are bare, not where the
	// shorts lay over them as he stood.)
	if (asCloth > 0.0 && (${LEG_KINDS.map((k) => `vKind == ${k}`).join(" || ")})) {
		if (face.y < 0.5 && abs(face.x - ${GARB.thigh}.0) < 0.5) {
			crease = mix(crease, 1.0, asCloth);
		} else if (face.y > 0.5 || face.x < ${GARB.jersey}.0) {
			crease = mix(crease, aShade.x / 255.0, asCloth);
		}
	}
	// (In trousers, none of his shorts' creases or his bare legs': they hang
	// smooth over them.)
	if (more.z > 0.5 && (${LEG_KINDS.map((k) => `vKind == ${k}`).join(" || ")})) {
		crease = 1.0;
	}
	vShade = vec2(crease, 1.0 - ${CREASE_KEY} * (1.0 - crease));
${out(
	old || body,
	`	if (${old ? "uMode == 0 && uShade == 1" : "uWho[0].y > 0.5"}) {
		vShade *= mix(
			vec2(1.0),
			occluded(
				p + moved,
				normalize(nn),
				lit.xyz,
				int(aShade.z + 0.5) | ((side >> 1) << 16)),
			more.y);
	}
`,
)}`,
)}	// His frame on the floor: forward, his left, up.
	float c = cos(at.w);
	float s = sin(at.w);
	p += moved;
	vec3 w = vec3(at.x + p.x * c + p.y * s, at.y + p.x * s - p.y * c, at.z + p.z);
${
	modes
		? `	// (The floor under him: on a stage, its own.)
	float ground = own(3).x;
	${out(
		plain,
		`if (shone) {
		float up = (w.z - ground) / (H * 1.05);
		int kind = int(aMisc.x + 0.5);
		bool worn = face.y < 0.5 && face.x > ${GARB.jersey - 0.5};
		bool legs = abs(face.x - ${GARB.shorts}.0) < 0.5
			|| abs(face.x - ${STAFF_GARB.trousers}.0) < 0.5
			|| face.x > ${STREET_BOTTOM_GARB[0] - 0.5};
		int of = ${SHOE_KINDS.map((k) => `kind == ${k}`).join(" || ")} ? 3
			: !worn || abs(face.x - ${GARB.thigh}.0) < 0.5 ? 0 : legs ? 2 : 1;
		vFlat = vec4(
			texelFetch(uBones, ivec2(${FLAT_AT} + of, row), 0).rgb,
			uShine * (1.0 - smoothstep(${SHINE_FADE[0]}, ${SHINE_FADE[1]}, up)));
		w.z = 2.0 * ground - w.z;
	} else `,
	)}if (uMode == 2) {
		// (So far across the floor and toward the camera for each foot up.)
		vec4 cs = own(2);
		vAway = max(0.0, w.z - ground) / H;
		w = vec3(w.xy + (which == 0 ? cs.xy : cs.zw) * (w.z - ground), ground + 0.01);
	} else if (uMode == 3) {
		w.z = 2.0 * ground - w.z;
	}
`
		: shine
			? `	// (The floor under him: on a stage, its own.)
	float ground = own(3).x;
	w.z = 2.0 * ground - w.z;
`
			: ""
}	vec4 o = uView * vec4(w, 1.0);
${out(
	modes,
	`	if (uMode == 1) {
${out(
	plain,
	`		vec3 tn = 2.0 * cross(qv, aN);
		vec3 nn = aN + R.x * tn + cross(qv, tn);
`,
)}		vec3 wn = vec3(nn.x * c + nn.y * s, nn.x * s - nn.y * c, nn.z);
		vec4 out1 = uView * vec4(w + wn * ${EDGE_OUT}, 1.0);
		vAway = out1.w - o.w;
		vec2 d = out1.xy / out1.w - o.xy / o.w;
		float l = length(d / uPx);
		if (l > 0.0) {
			o.xy += d / l * o.w;
		}
	}
`,
)}${out(
		!shine,
		`	// (His neck under his head where the two come close, and his skin under
	// his jersey and his shorts - see NECK_UNDER, CLOTH_UNDER: as far from
	// the camera as if so much further along the way it looks.)
	float under = 0.0;
${out(modes, "	if (uMode <= 1) {\n")}	if (int(aMisc.x + 0.5) == ${NECK_K}) {
		under = ${NECK_UNDER.most} *
			smoothstep(${NECK_UNDER.from} * H, ${NECK_UNDER.to} * H, y.z);
	} else if (face.y < 0.5 && abs(face.x - ${GARB.thigh}.0) < 0.5) {
		under = ${CLOTH_UNDER.thigh};
	} else if (asCloth > 0.0 && (face.y > 0.5 || face.x < ${GARB.jersey}.0) &&
		(${LEG_KINDS.map((k) => `int(aMisc.x + 0.5) == ${k}`).join(" || ")})) {
		// (His leg just under their hem, as much of it as they swing over.)
		under = ${CLOTH_UNDER.thigh} *
			smoothstep(${CLOTH_UNDER.leg[0]} * H, ${CLOTH_UNDER.leg[1]} * H, y.z);
	}
	float wears = own(4).w;
	float loose = wears > ${STREET_WEAR - 0.5} ? ${CLOTH_UNDER.loose} : ${CLOTH_UNDER.trunk};
	// (Under his own clothes, too: his side in a T-shirt, his arm up.)
	if (face.z > 0.0 && (${KIT_ON.map((k) => `int(aMisc.x + 0.5) == ${k}`).join(" || ")}) &&
		(face.y > 0.5 || face.x < ${GARB.jersey}.0) &&
		(abs(wears - 1.0) < 0.5 || wears > ${STREET_WEAR - 0.5})) {
		// (All of it at his waist, where his jersey goes in his shorts.)
		under = max(under, loose * max(
			smoothstep(0.0, ${CLOTH_UNDER.in} * 100.0, face.z),
			1.0 - smoothstep(${CLOTH_UNDER.waist[0]} * H, ${CLOTH_UNDER.waist[1]} * H, y.z)));
	}
${
	OWN_KIT
		? `	// (In a sport's own top, all of his trunk, right up to its neck: that
	// stands on pads, and his chest swells under it.)
	if (abs(wears - ${OWN_WEAR}.0) < 0.5 && (face.y > 0.5 || face.x < ${GARB.jersey}.0) &&
		(${KIT_ON.map((k) => `int(aMisc.x + 0.5) == ${k}`).join(" || ")})) {
		under = max(under, mix(${CLOTH_UNDER.own}, ${CLOTH_UNDER.neck}, smoothstep(0.68 * H, 0.7 * H, y.z)));
	}
	if (abs(wears - ${OWN_WEAR}.0) < 0.5 && int(aMisc.x + 0.5) == ${NECK_K}) {
		// (And the foot of his neck, inside its collar.)
		under = max(under, ${CLOTH_UNDER.neck} *
			(1.0 - smoothstep(${CLOTH_UNDER.collar[0]} * H, ${CLOTH_UNDER.collar[1]} * H, y.z)));
	}
`
		: ""
}	if (wears > 1.5 && (face.y > 0.5 || face.x < ${GARB.jersey}.0) &&
		(${SLEEVE_KINDS.map((k) => `int(aMisc.x + 0.5) == ${k}`).join(" || ")})) {
		// (His shoulders and his arms down the sleeves of whatever else he
		// wears.)
		under = max(under, mix(${CLOTH_UNDER.trunk}, loose,
			1.0 - smoothstep(${CLOTH_UNDER.arm[0]} * H, ${CLOTH_UNDER.arm[1]} * H, abs(y.y))));
	}
	if (wears > ${OVER_KIT_WEAR - 0.5} && wears < ${WEARS - 0.5} &&
		face.y < 0.5 && abs(face.x - ${GARB.shorts}.0) < 0.5) {
		under = ${CLOTH_UNDER.kit} *
			smoothstep(${CLOTH_UNDER.hem[0]} * H, ${CLOTH_UNDER.hem[1]} * H, y.z);
	} else if (face.y < 0.5 && face.x > ${STREET_BOTTOM_GARB[0] - 0.5} &&
		face.x < ${STREET_BOTTOM_GARB[1] - 0.5}) {
		under = ${LAP_UNDER.most} *
			smoothstep(${LAP_UNDER.from} * H, ${LAP_UNDER.to} * H, y.z);
	} else if (face.y < 0.5 && abs(face.x - ${STAFF_GARB.trousers}.0) < 0.5 &&
		abs(wears - ${STAFF_WEAR.ref}.0) > 0.5) {
		// (A coach's under his jacket the same, but in front, where it is open
		// over the shirt that is in them - as an official's is all round.)
		under = ${LAP_UNDER.most} *
			smoothstep(${LAP_UNDER.from} * H, ${LAP_UNDER.to} * H, y.z) *
			(1.0 - smoothstep(0.01 * H, 0.03 * H, y.x));
	}
${out(modes, "	}\n")}	if (under > 0.0) {
		under *= H;
		vec3 ahead = vec3(uView[0][3], uView[1][3], uView[2][3]);
		if (dot(ahead, ahead) < 1e-12) {
			ahead = vec3(uView[0][2], uView[1][2], uView[2][2]);
		}
		vec4 ob = uView * vec4(w + normalize(ahead) * under, 1.0);
		o.z = ob.z / ob.w * o.w;
	}
`,
	)}	gl_Position = o;
}`;
};
// His dark edge, and his shadows: one color each. (A shadow drawn soft -
// see scene.ts softOf - has a depth his and that shadow's alone, so each
// of his shadows darkens a pixel once however many of its faces cover it,
// and those of a batch drawn at once each still darken it: see drawCasts.)
// (`old`: for menVert's old way, which draws no reflection with them.)
const plainFrag = (old = false) => `#version 300 es
precision highp float;
precision highp int;
uniform int uMode;
// His edge's color.
uniform vec4 uInk;
uniform int uOnce;
flat in vec3 vMan;
in float vAway;
${old ? "" : "in vec4 vFlat;\n"}out vec4 oCol;
void main() {
	gl_FragDepth = uOnce == 1 ? vMan.z : gl_FragCoord.z;
	if (uMode == 1) {
		// (See EDGE_TOWARD.)
		if (vAway < ${-EDGE_OUT * EDGE_TOWARD}) {
			discard;
		}
		oCol = vec4(uInk.rgb, 1.0);
		return;
	}
${
	old
		? ""
		: `	if (vMan.y < 0.0) {
		oCol = vec4(vFlat.rgb, 1.0) * vFlat.a;
		return;
	}
`
}	// (His shadow: see CAST_NEAR.)
	float near = max(0.0, 1.0 - vAway * ${(1 / CAST_TOP).toFixed(4)});
	oCol = vec4(0.0, 0.0, 0.0, vMan.y * ${CAST_NEAR.toFixed(2)} * near * near);
}`;
const PLAIN_FRAG = plainFrag();
// Him (`shine` false), and his reflection (true): two programs, so the one
// that draws him has no pixel it may leave out - a phone's card (Apple's)
// works out which of the men's pixels are hidden behind which before it
// paints any of them, unless a program might leave one out, as the
// reflection's does where it has faded away: then it paints every one of
// them, those hidden too. (One program for both till 2026-12-01.)
// (`old`: as both were till 2026-12-04, for menVert's old way.)
const menFrag = (
	shine: boolean,
	old = false,
) => `${PAINT_HEAD}${ONE_SKIN_GLSL}#define AS_CUT 1
${PAINT_COMMON}${MESH_PAINT}${REAL_LIT}
in vec3 vP;
in vec3 vT;
in vec3 vN;
in vec4 vFace;
in float vArm;
flat in int vKind;
in vec2 vShade;
in vec4 vSkin;
${
	shine || old
		? `in float vUp;
flat in vec3 vMan;
`
		: ""
}// The camera's right, down and toward it, in his frame.
uniform mat3 uSee;
uniform int uMode;
// His reflection: how strong.
uniform float uShine;
// (Plain, for a test of the card: see bench.ts.)
uniform int uPlain;
// The light where he is, over the court's (see menTint): white, on it.
uniform vec3 uTint;
// Lit as the building's lights light him (see look.ts, meshGl.ts realLit).
uniform int uReal;
out vec4 oCol;
// The color of his garb g from inside (see drawMan).
vec3 insideOf(int g) {
	return g == ${GARB.shorts} || g == ${STAFF_GARB.trousers}${OWN_KIT ? ` || g == ${OWN_GARB.legs}` : ""}
		|| (g >= ${STREET_BOTTOM_GARB[0]} && g < ${STREET_BOTTOM_GARB[1]})
		? uP[C_SHORTS].rgb
		: g == ${GARB.thigh}
			? uP[C_SKIN].rgb
			: g == ${STAFF_GARB.collar} ? uP[C_SHIRT].rgb : uP[C_JERSEY].rgb;
}
void main() {
	// (How wide a pixel is on him, for his team's picture: see sculptGl.ts
	// artPx.)
	artPx = max(length(dFdx(vT)), length(dFdy(vT)));
	// (His skin: see skin.ts.)
	skinHeat = vSkin.w;
	skinAt = vSkin.xyz;
	wornRest = vSkin.xyz;
	skinPx = length(fwidth(vSkin.xyz));
	wornKnown = true;
${
	shine
		? `	// (Upside down under him, his feet plain in it, his head hardly: in
	// steps, as today's picture of him is - see sprite.ts stamp. His
	// picture today is as tall as all of him drawn. Lit as a render has
	// him - see look.ts - fading away up him with no step in it, as a
	// polished floor shows what stands on it: see SHINE_FADE.)
	float h = vUp / (vMan.x * 1.05);
	float a = uShine * (
		uReal == 1
			? 1.0 - smoothstep(${SHINE_FADE[0]}, ${SHINE_FADE[1]}, h)
			: h < ${SHINE_BANDS[0]![0]} ? 1.0 : h < ${SHINE_BANDS[0]![0] + SHINE_BANDS[1]![0]} ? ${SHINE_BANDS[1]![1]} : 0.0
	);
	if (a <= 0.0) {
		discard;
	}`
		: "	const float a = 1.0;"
}
	if (uPlain == 1) {
		oCol = vec4(vec3(0.5) * a, a);
		return;
	}
	// (His uniform from inside - see drawMan. A face of it the pose has
	// turned over is no inside: its points face the camera still.)
	bool inside = uMode == 0 && !gl_FrontFacing && dot(vN, uSee[2]) < 0.0;
	int g = int(vFace.x + 0.5);
	// (Past his jersey's neck as his team's is cut, his skin: see
	// sculptGl.ts neckDist. meshPaint written once only: the card's
	// compiler makes a copy of all of it for each place it is called, and
	// iPhones would not make his program with two - 2026-12-04.)
	if (inside && g != ${GARB.jersey}) {
		oCol = vec4(clamp(insideOf(g) * ${INSIDE} / 255.0, 0.0, 1.0) * uTint * a, a);
		return;
	}
	meshPaint(vKind, vP, vT, vArm, vFace);
	// (His skin's own there, and his work's flush in it: see skin.ts.)
	if (!cloth) {
		ink = toneThere(ink, skinRegion, skinHeat);
	}
	if (inside) {
		vec3 c = cloth ? insideOf(g) : ink;
		oCol = vec4(clamp(c * ${INSIDE} / 255.0, 0.0, 1.0) * uTint * a, a);
		return;
	}
	vec3 col;
	if (uReal == 1) {
		// (What it is: his shoe's upper knit or leather, its panels leather -
		// canvas, cloth, with a rubber toe cap and heel patch - its sole foam.)
		int mat = cloth ? ${REAL_CLOTH} : ${REAL_SKIN};
		if (!${MESH_LAYERED} && SHELL[vKind] == 3) {
			int sp = int(vFace.x + 0.5);
			bool canvas = uP[SHOE_ART].w < 0.0;
			mat = sp == ${SHOE_PART.sole}
				? ${REAL_FOAM}
				: sp == ${SHOE_PART.lining} || sp == ${SHOE_PART.lace}
					? ${REAL_CLOTH}
					: canvas && (sp == ${SHOE_PART.panel} && vFace.z < ${SHOE_PANEL.stay - 0.5})
						? ${REAL_LEATHER}
						: sp == ${SHOE_PART.eyelet}
							? ${REAL_LEATHER}
							: canvas || (uP[SAME1].w < 0.5 && sp != ${SHOE_PART.panel})
								? ${REAL_CLOTH}
								: ${REAL_HIDE};
		}
		col = realLit(ink * (1.0 + tone), vN + wornLean, uSee[2], uSee[0], vec3(0.0, 0.0, 1.0), mat, vShade);
	} else {
		col = meshLit(normalize(vN + wornLean) * uSee);
	}
	oCol = vec4(clamp(col / 255.0, 0.0, 1.0) * uTint * a, a);
}`;
const FRAG = menFrag(false);
const SHINE_FRAG = menFrag(true);
// (Each program he is drawn with, as made: see menOnto, menWork.)
export const menPrograms = (): { vert: string; frag: string }[] => [
	{ vert: menVert("body"), frag: owned(FRAG) },
	{ vert: menVert("plain"), frag: PLAIN_FRAG },
	{ vert: menVert("shine"), frag: owned(SHINE_FRAG) },
	{ vert: menVert("old"), frag: owned(menFrag(false, true)) },
	{ vert: menVert("old"), frag: plainFrag(true) },
	{ vert: menVert("old"), frag: owned(menFrag(true, true)) },
];

// HIS HANDS, and what is in them, as the sprite's sculptor makes them (see
// sculptGl.ts SCULPT_AT): over a box of the picture round them, at its own
// pixels - each as near the camera as the sculptor has it there. (His
// masses read from his own layer of the one table all the men's are on:
// see menRows, rowed.)
const HANDS_VERT = `#version 300 es
uniform vec4 uBox;
uniform vec2 uSize;
uniform vec2 uShift;
const vec2 C[6] = vec2[6](
	vec2(0.0, 0.0), vec2(1.0, 0.0), vec2(1.0, 1.0),
	vec2(0.0, 0.0), vec2(1.0, 1.0), vec2(0.0, 1.0)
);
void main() {
	vec2 px = mix(uBox.xy, uBox.zw, C[gl_VertexID]) + uShift;
	gl_Position = vec4(px.x / uSize.x * 2.0 - 1.0, 1.0 - px.y / uSize.y * 2.0, 0.0, 1.0);
}`;
export const HANDS_FRAG = `${PAINT_HEAD}#define REAL_HANDS 1
${ONE_SKIN_GLSL}// Lit as the building's lights light him (see look.ts, meshGl.ts realLit).
uniform int uReal;
// His hands in the rest of him's shade as the rest of him is (see VERT
// vShade): 1 - worked out a pixel of them at a time from his parts as rods,
// in his row of the men's numbers (see menRows; uMRow is his).
uniform int uShade;
uniform sampler2D uBones;
// The picture's size; how far from the camera a depth of 1 is, and a depth
// of 0 (see bowlMatrix).
uniform vec2 uSize;
uniform vec2 uShift;
uniform highp sampler2DArray uMA;
uniform int uMRow;
// Which layer of uMA is his masses' (see menRows).
uniform int uMTable;
uniform vec3 uTint;
out vec4 oCol;
vec4 own(int j) {
	return texelFetch(uBones, ivec2(${B * BONE} + j, uMRow), 0);
}
vec4 cap(int k, int e) {
	return texelFetch(uBones, ivec2(${CAPS_AT} + k * 2 + e, uMRow), 0);
}
${OCCLUDED_GLSL}
// (A point of his hand and its normal, his frame; side: 0 his right, 1 his
// left.)
vec2 handShade(vec3 p, vec3 n, float side) {
	float much = uShade == 1 ? own(3).y : 0.0;
	if (much <= 0.0) {
		return vec2(1.0);
	}
	return mix(
		vec2(1.0),
		occluded(p, n, own(4).xyz, side > 0.5 ? ${HAND_OF[1]} : ${HAND_OF[0]}),
		much);
}
${PAINT_COMMON}${REAL_LIT}${SCULPT_AT}
void main() {
	vec2 p = vec2(gl_FragCoord.x, uSize.y - gl_FragCoord.y) - uShift;
	// (How worked up he is - see skin.ts heatAt - his sweat over his hands
	// all the one way: no beads of it.)
	skinHeat = own(3).w;
	skinPx = 1e3;
	vec3 c;
	float near;
	int g;
	float cover = sculptAt(p, c, near, g);
	if (cover <= 0.0) {
		discard;
	}
	float a = min(1.0, cover);
	oCol = vec4(clamp(c / 255.0, 0.0, 1.0) * uTint * a, a);
	gl_FragDepth = 0.5 * (${(BOWL_FAR + BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR)}
		+ ${(-2 * BOWL_FAR * BOWL_NEAR) / (BOWL_FAR - BOWL_NEAR)} / max(near, 0.5)) + 0.5;
}`;

// The sculptor's table of his masses read from his own layer of the one
// all the men's are on (see menRows): each texelFetch(uM, at, lod) of the
// shared paint made a texelFetch(uMA, ivec3(at, uMTable), lod).
export const rowed = (src: string): string => {
	const OPEN = "texelFetch(";
	let out = "";
	let i = 0;
	for (;;) {
		const at = src.indexOf(OPEN, i);
		if (at < 0) {
			return out + src.slice(i);
		}
		const args: string[] = [];
		let depth = 0;
		let from = at + OPEN.length;
		let end = -1;
		for (let j = from; j < src.length; j++) {
			const ch = src[j];
			if (ch === "(") {
				depth += 1;
			} else if (ch === ")") {
				if (depth === 0) {
					end = j;
					break;
				}
				depth -= 1;
			} else if (ch === "," && depth === 0) {
				args.push(src.slice(from, j));
				from = j + 1;
			}
		}
		if (end < 0) {
			return out + src.slice(i);
		}
		args.push(src.slice(from, end));
		out += src.slice(i, at);
		out +=
			args.length === 3 && args[0]!.trim() === "uM"
				? `texelFetch(uMA, ivec3(${rowed(args[1]!.trim())}, uMTable), ${args[2]!.trim()})`
				: `${OPEN}${args.map(rowed).join(",")})`;
		i = end + 1;
	}
};

// WHAT IS HIS ALONE OF WHAT HE IS PAINTED BY (see PAINT_HEAD, MESH_PAINT):
// on the card for all the men at once, a block each (see menRows) - not
// told over again each time he is drawn. The same block in each program
// that paints him (so laid out alike).
const OWN_PAINT = [
	"uP",
	"uT",
	"uN",
	"uMK",
	"uTex0",
	"uTex1",
	"uHair",
	"uOpt",
	"uSee",
	"uLamps",
];
// And what is his alone of each point's numbers (see menRows), for him and
// his reflection, drawn one man at a time (see menVert): his own (as in his
// row: where he stands, his height...), and his parts as rods - and which row
// is his, and whether his own shade is worked out on him (so nothing is told
// the card for each man but which block is his).
const OWN_MORE = [
	["vec4", "uWho", 1],
	["vec4", "uMe", OWN],
	["vec4", "uCaps", CAPSULES * 2],
] as const;
const DECL = /^uniform\s+(\w+)\s+(\w+)(\[\d+])?;[\t ]*$/gm;
const ownDecls = (src: string) =>
	[...src.matchAll(DECL)].filter((m) => OWN_PAINT.includes(m[2]!));
const OWN_BLOCK = `layout(std140) uniform Own {
${OWN_PAINT.map((name) => {
	const m = ownDecls(`${PAINT_HEAD}${MESH_PAINT}${FRAG}`).find(
		(d) => d[2] === name,
	);
	return m ? `\t${m[1]} ${m[2]}${m[3] ?? ""};` : "";
})
	.filter(Boolean)
	.join("\n")}
${OWN_MORE.map(([type, name, n]) => `\t${type} ${name}[${n}];`).join("\n")}
};
`;
// (The block where the first of them was told, the rest not told at all.)
export const owned = (src: string): string => {
	let first = true;
	return src.replace(DECL, (all, _type: string, name: string) => {
		if (!OWN_PAINT.includes(name)) {
			return all;
		}
		const was = first;
		first = false;
		return was ? OWN_BLOCK : "";
	});
};

// The texture units the men read (the court's picture is on 0).
const UNITS = {
	uSheet: 1,
	uArt: 2,
	uPrint: 3,
	uFeat: 4,
	uHairA: 5,
	uBones: 6,
	uM: 7,
	// (Past the masses' tables, on 8.)
	uShoe: 9,
	// How his jersey and his shorts go as cloth (see clothMoves.ts).
	uCloth: 11,
	// The ball in his hands as built in Blender (see ballMap.ts).
	uBallMap: 10,
	// The marks on his gear (see gearMarks.ts). (Past headCasts.ts's, on 12.)
	uMarks: 13,
} as const;
// (And every man's masses' table: see menRows.)
const TABLES_UNIT = 8;

// HIS OWN SHADE ON A PIECE OF HIM DRAWN APART (his head with depth - see
// heads3d.ts), as on the rest of him (see VERT vShade): from his parts as
// rods, in his row of the men's numbers (uMRow; all of them on uBones, on
// unit MAN_BONES_UNIT - see menRows). `of`: the parts the point is of (see
// meshOcclude.ts HEAD_OF). (1, 1: none - a man too small on the picture for
// it, see SHADE_TALL.)
export const MAN_BONES_UNIT = UNITS.uBones;
export const MARKS_UNIT = UNITS.uMarks;
export const MAN_SHADE_GLSL = `uniform sampler2D uBones;
uniform int uMRow;
vec4 own(int j) {
	return texelFetch(uBones, ivec2(${B * BONE} + j, uMRow), 0);
}
vec4 cap(int k, int e) {
	return texelFetch(uBones, ivec2(${CAPS_AT} + k * 2 + e, uMRow), 0);
}
${OCCLUDED_GLSL}
vec2 manShade(vec3 p, vec3 n, int of) {
	float much = own(3).y;
	return much > 0.0
		? mix(vec2(1.0), occluded(p, n, own(4).xyz, of), much)
		: vec2(1.0);
}
`;

// A list of his faces in `index`: where it starts (bytes) and how long it
// is - his uniform's own faces last in it, so many, from there (out of
// uniform, those seen from inside: see bothSides).
// (`shineAt`: the same faces again in the order they were made, for his
// reflection - see faceOrder.ts.)
type Faces = {
	at: number;
	count: number;
	cloth: number;
	clothAt: number;
	shineAt?: number;
};
// Points of him on the card (see menOnto), and faces of them: a vertex
// array for each length of his shorts (see arrayFor), its own points' and
// held by it - each made so (to be let go of when they change).
type PointSet = {
	fixed: WebGLBuffer;
	index: WebGLBuffer;
	type: number;
	from: Uint32Array;
	byHem: ByMaker<Float32Array, WebGLVertexArrayObject>;
	made?: [WebGLVertexArrayObject, WebGLBuffer][];
	// (Only the first so many of its points on the card yet, and faces of
	// them, in `index` (bytes): see wholeOnto.)
	first?: { points: number; faces: number };
};
// A PLAYER'S STREET CLOTHES (see meshBody.ts STREET_WEAR), each top with
// each bottom: his points in them and their faces on the card apart from
// the rest of what he wears - put there the first time a man is in them
// (none on most nights: nobody is out hurt in them), his coarser bodies in
// them after that, a little each frame (see streetReady, streetSoon). What
// is on the card, as sent: to put more onto it.
type StreetPoints = PointSet & {
	rows: Uint32Array;
	ix: Uint16Array | Uint32Array;
	made: [WebGLVertexArrayObject, WebGLBuffer][];
	soon: { wear: number; steps: Generator<undefined, Coarser[], undefined> }[];
};
type Works = { prog: Prog; plain: Prog; shine?: Prog };
export type MenGl = {
	// Him drawn as himself (painted: see FRAG); his edge and his shadows
	// (see PLAIN_FRAG); his hands. His reflection (see SHINE_FRAG), made
	// while the card goes on drawing - none till then.
	prog: Prog;
	plain: Prog;
	hands: Prog;
	shine?: Prog;
	shineSoon: () => Prog | null | undefined;
	// (Those he is drawn with as he is - see menVert - and those of the old
	// way, made for a test of the card when it starts: see menWork.)
	lean: Works;
	old?: {
		soon: (() => Prog | null | undefined)[];
		made?: Works | null;
	};
	// The light where the men are, as last told (see menTint).
	tint: readonly [number, number, number];
	// What is the same of every point whatever the length of his shorts...
	fixed: WebGLBuffer;
	index: WebGLBuffer;
	// For what he wears (see meshBody.ts WEAR: out of his uniform, in it),
	// the body's faces, then each coarser body's (see lod.ts, lodFor):
	// where each list starts in `index` (bytes), and how long it is.
	// (His uniform's own faces last in each: so many of it, from `clothAt`
	// - see drawMan.)
	wears: Faces[][];
	// (The whole body drawn for each man, or each a body coarser than he
	// would be, under a test of the card - see bench.ts.)
	full: boolean;
	coarse: number;
	// Whose shorts the shadows of all in each thing they wear are drawn in
	// (see drawCasts).
	castIn: Map<number, Float32Array>;
	// (None of his own shade on him as he is posed, under a test of the card.)
	unshaded: boolean;
	type: number;
	// ... and a vertex array for each length (see meshLocals).
	byHem: ByMaker<Float32Array, WebGLVertexArrayObject>;
	made?: PointSet["made"];
	// Each point of the mesh once for each kind of face it is in: which -
	// and how many of them are on the card, till the rest are wanted.
	from: Uint32Array;
	first?: PointSet["first"];
	// Each man's row of numbers (see ROW_W), all of them sent at once.
	bones: WebGLTexture;
	rows: Float32Array;
	// How far each point of his jersey and shorts goes, each way (see
	// clothMoves.ts).
	cloth: WebGLTexture;
	// What is his alone of what he is painted by (see OWN_PAINT): a block
	// each, all of them sent at once - where each of it goes in a block
	// (bytes), and a block's size (and the room for one, as the card has
	// them lined up).
	own: WebGLBuffer;
	ownF: Float32Array;
	ownI: Int32Array;
	ownAt: Record<string, { at: number; step: number }>;
	ownSize: number;
	ownStep: number;
	// (Whose is in each block, as last made ready: see ownPut.)
	ownHas: OwnHas[];
	// The masses (see massTable) of each man with hands to draw, a layer
	// each - and how many it has room for (see tablesFor).
	tables: WebGLTexture | undefined;
	tableRoom: number;
	blank: WebGLTexture;
	sheets: ByMaker<object, SheetOnCard>;
	// (Laid out ahead, to go on it a sheet a frame: see lettersAhead.)
	lettered: PicCanvas[];
	// (Those with all of them on the card, and frames counted for when they
	// were last wanted so: see SHEET_COARSE.)
	fineSheets: Set<SheetOnCard>;
	sheetFrame: number;
	arts: ByMaker<KitArt, WebGLTexture>;
	prints: ByMaker<PrintLevel, WebGLTexture>;
	faces: ByMaker<FaceTex, { feat: WebGLTexture; hair: WebGLTexture }>;
	shoes: ByMaker<ShoeArt, WebGLTexture>;
	// The vertex array bound, as far as is known (see menUnknown).
	vao?: WebGLVertexArrayObject;
	// Each point at rest (a man 1 foot tall), and his normal there: for what
	// he is drawn in that is put on the card only once a man is in it.
	rest: Float32Array;
	nrm: Float32Array;
	// A player's street clothes (see StreetPoints): none till a man is in
	// them.
	street?: StreetPoints;
	// What uShade was last told (see drawMan; -1 not yet).
	shade: number;
	// What is on each of the men's texture units, and the unit last made
	// active, as far as is known (see bind, menUnknown) - so nothing is sent
	// to the card twice.
	bound: (WebGLTexture | null)[];
	active: number;
};

// Each frame, and whenever something other than the men has had the card
// (its texture units may be anything; the active one is).
export const menUnknown = (g: MenGl, units: boolean) => {
	g.active = -1;
	g.vao = undefined;
	if (units) {
		g.bound.fill(null);
	}
};

type Known = Pick<MenGl, "bound" | "active">;
const tex = (
	gl: WebGL2RenderingContext,
	g: Known,
	unit: number,
	filter: number,
) => {
	const t = gl.createTexture();
	bind(gl, g, unit, t, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, filter);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, filter);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	return t;
};

// HOW COARSE A BODY HE IS DRAWN WITH: the whole body's faces (his shoes'
// laces and all, for him up close - 14,000 to 19,000 of them), then 6000,
// 2400 (his fingers still), 1100, 550, 350 (see lod.ts) - by how tall he is on
// the picture, so many pixels for each step: none of them faces over only
// a pixel or two, which cost a phone's card as much as faces over a dozen.
// (Alex's iPhone, 2026-12-02: thirty-odd men 70 to 130 pixels tall, at
// 1500 and 3000 faces each, were 8 of the 17 ms the card spent on a frame
// - a step coarser each, 4.5 ms less, hardly to be told apart.) His
// reflection and his shadows are drawn on a sheet a third the size (see
// scene.ts softOf), so by how tall he is THERE: down to 250 faces and then
// 120, steps for them alone. (Two steps coarser than him till 2026-12-23: a
// man 35 pixels tall on that sheet three times over in 300 to 750 faces,
// a fifth of all the faces in a phone's picture. And 3000, 1500, 750, 300
// and 150 till then, picked as he stood: as he plays, and by what is seen of
// him, a third fewer hold his outline better - see lodPoses.ts.)
const COARSER = [6000, 2400, 1100, 550, 350, 250, 120];
// A BODY OF FEW FACES IS A THIN ONE: their points are on him, so what is
// between them is cut in from the round of him - the coarser, the more. So
// each of its points stands out from him by so much (heights), his finest's
// first: him as thick as he is, measured over a game's poses with his finest
// beside each (2026-12-23 - his arms and legs were a tenth too thin at the
// 750 faces he had then, his shadow's a quarter).
const LOD_SWELL = [0, 0, 0.0005, 0.001, 0.002, 0.0035, 0.005, 0.01];
const swellOf = (lod: number) => LOD_SWELL[lod] ?? 0;
// (No man himself drawn with the last two.)
// (And his finest, on a phone, only for a man who all but fills the picture:
// its picture's pixels are three to a point of its screen - see heads3d.ts
// FINEST_PHONE. The backs of a press conference's reporters, twenty of them
// close by in a picture 140 points across, were 300,000 faces a frame.)
const LOD_TALL = [coarseHere() ? 860 : 322, 225, 140, 102, 80];
// (Held till he is a tenth past a step, so as not to flick between two.)
const LOD_HOLD = 1.1;
const levelAt = (tall: number, steps: readonly number[] = LOD_TALL) => {
	let k = 0;
	while (k < steps.length && tall < steps[k]!) {
		k += 1;
	}
	return k;
};
// (One drawn bigger than he is kept - see farMen.ts -: his body as coarse as
// it is for so tall a man as he is there.)
export const lodAt = (man: ManReady, px: number) => {
	man.own = levelAt(seenPx(px));
	man.lod = man.own;
};
const lodFor = (tall: number, was: number, steps?: readonly number[]) => {
	const now = levelAt(tall, steps);
	if (was < 0 || now === was) {
		return now;
	}
	return now < was
		? Math.min(was, levelAt(tall / LOD_HOLD, steps))
		: Math.max(was, levelAt(tall * LOD_HOLD, steps));
};
// (How many of the picture's pixels to one of the sheet his reflection and
// his shadows are drawn on, and the steps for how tall he is on that: as
// many faces to each pixel of him as his own.)
export const CAST_SHEET = 3;
const CAST_TALL = [...LOD_TALL, 64, 45];
// A PHONE'S FACES SHARED OUT AMONG THEM: up close - a man interviewed, all
// of them over the one who won it - every one of them is tall enough for his
// finest, a dozen of them six times the faces of the whole floor from up
// high (measured 2026-12-21: 190,000 to 31,000, and the frame twice as
// long), and up close is no time for a phone to be slower. So many between
// them, and past it a step coarser for whoever has the most of them to each
// of his pixels, till they are within it: the near ones finest still, the
// ones behind them the first to go - none of them to the coarsest.
export const PHONE_FACES = 44_000;
export const STAGE_FACES = 36_000;
// (And so many on any device between those only ever seen through a blur -
// everything but the man in close up, see focus.ts: nothing finer shows.)
export const BLURRED_FACES = 18_000;
// (And their heads made as coarsely as heads this share of their size.)
export const BLURRED_HEADS = 0.35;
const FINEST = 16_000;
const facesAt = (lod: number) => (lod === 0 ? FINEST : COARSER[lod - 1]!);
// (One that had been a step coarser stays the one: not two turn about.)
const SHARE_HOLD = 1.2;
export const shareFaces = (men: ManReady[], most: number) => {
	let all = 0;
	const was = men.map((man) => man.lod);
	for (const man of men) {
		man.lod = man.own;
		all += facesAt(man.lod);
	}
	while (all > most) {
		let next: ManReady | undefined;
		let top = 0;
		for (const [i, man] of men.entries()) {
			if (man.lod >= LOD_TALL.length - 1) {
				continue;
			}
			const tall = man.b.k * man.body.H;
			const d =
				(facesAt(man.lod) / (tall * tall)) *
				(was[i]! > man.lod ? SHARE_HOLD : 1);
			if (d > top) {
				top = d;
				next = man;
			}
		}
		if (!next) {
			return;
		}
		all -= facesAt(next.lod) - facesAt(next.lod + 1);
		next.lod += 1;
	}
};
// His own shade on him is worked out as he is posed (see meshOcclude.ts)
// for a man this many pixels tall or more: all of it from the second on,
// less and less of it down to the first (no step in it as he comes nearer),
// and under that his creases' shade only - a man small on the picture.
const SHADE_TALL = [70, 107] as const;
const shadeAt = (tall: number) =>
	Math.min(
		1,
		Math.max(0, (tall - SHADE_TALL[0]) / (SHADE_TALL[1] - SHADE_TALL[0])),
	);
const lodOf = (g: MenGl, wear: number, lod: number) => {
	const lods = g.wears[wear] ?? g.wears[0]!;
	return lods[g.full ? 0 : Math.min(lods.length - 1, lod + g.coarse)]!;
};
const castLod = (g: MenGl, man: ManReady) => lodOf(g, man.wear, man.castLod);
// What else it costs for a point to go onto another (see lod.ts): unlike
// bones moving them (so he bends where he did), unlike in how much they go
// with his arm (where his jersey is cut) or his chest as it goes up. (His
// fingers' bones his hand's, here: a man that small, his fingers as one -
// and his toes his foot's, his forearm's turned end his forearm's.)
const UNLIKE = 2e-4;
// (Nor a point of a jacket onto one of the shirt it is made as one cloth
// with, or the other way, at any cost: the shirt between its two open sides
// let go, the jacket closed over it in blocks. And off along their edge
// before away from it, by how far in from it each is.)
const INNER_ACROSS = 1;
const INNER_EDGE = 0.1;
const LIKE_BONE = MESH_BONES.map((name, b) =>
	/^(thumb|index|middle|ring|little)\d[LR]$/.test(name)
		? MESH_BONES.indexOf(`hand${name.slice(-1)}`)
		: PIECE_OF[b]!,
);
// (And his hands - each point as much as his hand and fingers hold it -
// made so much smaller round his wrist, as they are let go: in coarser
// bodies their faces go before his body's. Their points stay where they
// are.)
const HANDS_SMALLER = 0.6;
const smallerHands = (
	m: Mesh,
	rest: Float32Array,
	// (Where each piece starts, 12 numbers a piece: at rest, or in a pose.)
	bones: ArrayLike<number> = MESH_REST,
) => {
	const pos = rest.slice();
	for (let i = 0; i < m.n; i++) {
		for (const hb of HAND_BONES) {
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				w += LIKE_BONE[m.bone[j]!] === hb ? m.weight[j]! : 0;
			}
			if (w <= 0) {
				continue;
			}
			const k = 1 - (1 - HANDS_SMALLER) * w;
			for (let c = 0; c < 3; c++) {
				const at = bones[hb * 12 + c]!;
				pos[i * 3 + c] = at + (rest[i * 3 + c]! - at) * k;
			}
		}
	}
	return pos;
};
// (Made once for the mesh, in and out of his uniform.)
const coarser = new WeakMap<Mesh, Coarser[][]>();
const SHOE_KIND = MESH_KINDS.map((k) => k.startsWith("shoe"));
const LOD_LEFT_OFF = new Set<number>([
	SHOE_PART.lace,
	SHOE_PART.eyelet,
	SHOE_PART.tab,
]);
// (The same a little at a time: see lod.ts coarserSteps.)
function* coarserStepsOf(
	m: Mesh,
	rest: Float32Array,
	wear: number,
): Generator<undefined, Coarser[], undefined> {
	const had = coarser.get(m)?.[wear];
	if (had) {
		return had;
	}
	const { made } = yield* coarserWith(m, rest, wear, true);
	const all = coarser.get(m) ?? [];
	all[wear] = made;
	coarser.set(m, all);
	return made;
}
// HIS COARSER BODIES MADE ONCE, not on every device: each outfit's as this
// code makes them from the mesh as it is baked, kept in bodyLods.data.ts
// by tools/court3d-body/lods.ts - at every build, where the mesh is no
// longer the one they were made from (see bodyLods.test.ts, which holds
// them to it). On a phone they were two seconds and more of the page's
// thread at its first game, while the game's first part was being made
// (Alex's iPhone, 2026-12-15). Each is told by what it was made from (see lodKeySteps):
// where that is not the mesh as it is here, made here as before - the
// same bodies either way.
function* coarserWith(
	m: Mesh,
	rest: Float32Array,
	wear: number,
	baked: boolean,
	posed?: PosedAs,
): Generator<undefined, { key: string; made: Coarser[] }, undefined> {
	const faces = facesIn(m, wear);
	yield;
	// (His shoes' laces, eyelets and pull tab left off: a few pixels on a man
	// this small, and their edges would hold on to faces his body needs.)
	const kept: number[] = [];
	const kept3: number[] = [];
	for (let t = 0; t < faces.tris.length / 3; t++) {
		if ((t & 8191) === 8191) {
			yield;
		}
		const a = faces.tris[t * 3]!;
		if (SHOE_KIND[faces.kind[t]!] && LOD_LEFT_OFF.has(m.face[a * 4]! / 8)) {
			continue;
		}
		// (Nor a face that is none, two of its points the same one - what is
		// left where his jersey's neck was cut. Nothing of it to be seen, but
		// no point of it could be let go: 120 of a uniformed man's 750 faces,
		// and 232 with a T-shirt under it, till 2026-12-23.)
		const b = faces.tris[t * 3 + 1]!;
		const c = faces.tris[t * 3 + 2]!;
		if (a === b || b === c || c === a) {
			continue;
		}
		kept3.push(a, b, c);
		kept.push(faces.kind[t]!);
	}
	const tris = Uint32Array.from(kept3);
	const kind = Uint8Array.from(kept);
	const T = kind.length;
	const targets = COARSER.map((f) => Math.min(T, f));
	const n = lodPoints(m, wear);
	// (A player's street clothes', put on in the middle of a frame: by how
	// many points and faces he has alone - what they were made from held to
	// all of it by the test.)
	const quick =
		baked && inStreetWear(wear)
			? m.lods.find(
					(l) => l.wear === wear && l.key.startsWith(`${n}-${kind.length}-`),
				)?.key
			: undefined;
	const key = quick ?? (yield* lodKeySteps(m, n, tris, kind, targets));
	const was = baked ? bakedLods(m, key) : undefined;
	if (was) {
		return { key, made: was };
	}
	const w = new Float32Array(m.n * B);
	for (let i = 0; i < m.n; i++) {
		if ((i & 4095) === 4095) {
			yield;
		}
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			w[i * B + LIKE_BONE[m.bone[j]!]!]! += m.weight[j]!;
		}
	}
	yield;
	const layers = (i: number, j: number) => {
		const garb = m.face[i * 4]! >> 3;
		if (garb !== m.face[j * 4]! >> 3 || !STREET_INNER.garbs.includes(garb)) {
			return 0;
		}
		const a = m.face[i * 4 + 3]! / 1e5 - STREET_INNER.at;
		const b = m.face[j * 4 + 3]! / 1e5 - STREET_INNER.at;
		return a < 0 === b < 0 ? INNER_EDGE * Math.abs(a - b) : INNER_ACROSS;
	};
	const unlike = (i: number, j: number) => {
		let d = 0;
		for (let b = 0; b < B; b++) {
			d += Math.abs(w[i * B + b]! - w[j * B + b]!);
		}
		const arm = (m.arm[i]! - m.arm[j]!) / 255;
		const pit =
			m.pitSide[i] === m.pitSide[j]
				? m.pit[i]! - m.pit[j]!
				: m.pit[i]! + m.pit[j]!;
		return UNLIKE * (d * d + arm * arm + pit * pit) + layers(i, j);
	};
	const hands = smallerHands(m, rest);
	yield;
	const as = posed?.(m, wear, tris, kind);
	const made = yield* coarserSteps(
		hands,
		tris,
		kind,
		unlike,
		targets,
		as && {
			poses: as.poses.map(({ at, bones }) => smallerHands(m, at, bones)),
			seen: as.seen,
		},
	);
	return { key, made };
}
// (How he is held to his poses and what is seen of him in them, where he is
// made to be kept: see lodPoses.ts. A street outfit few wear, made in a game,
// goes by how he stands at rest.)
export type PosedAs = (
	m: Mesh,
	wear: number,
	tris: Uint32Array,
	kind: Uint8Array,
) => {
	poses: { at: Float32Array; bones: ArrayLike<number> }[];
	seen: SeenAs["seen"];
};
// (Which way of making them this is: another number whenever it, or the poses
// they are made by, changes - so those kept are made again.)
const LODS_MADE = 3;
// What his coarser bodies in an outfit are made from - each point's bones
// and where it is held in them, how much each goes with his arm (and
// which), what each is (his shoes' parts), his faces in it and how many
// each coarser body is to have - two runs of 32 bits over all of it: only
// numbers as they are baked, or counted from them, the same on any device
// to the bit (where he is at rest, and how much he stays with his trunk,
// are worked out from them with sines and the like, which may not be). The
// mesh's own, once (see `meshKeys`).
const meshKeys = new WeakMap<Mesh, Map<number, Uint32Array>>();
// (Told by the mesh there is of him in every sport, in anything but a sport's
// own uniform: the points of that, after all the rest, are none of his then,
// and his coarser bodies are the same ones - see streetLods.ts, whose are
// kept once.)
const lodPoints = (m: Mesh, wear: number) =>
	wear === OWN_WEAR ? m.n : m.ownFrom;
function* lodKeySteps(
	m: Mesh,
	n: number,
	tris: Uint32Array,
	kind: Uint8Array,
	targets: readonly number[],
): Generator<undefined, string, undefined> {
	let keys = meshKeys.get(m);
	if (!keys) {
		keys = new Map();
		meshKeys.set(m, keys);
	}
	let of = keys.get(n);
	if (!of) {
		of = Uint32Array.of(0x9747b28c, 0x811c9dc5);
		hashInto(of, Uint32Array.of(n));
		const held = m.start[n]!;
		for (const a of [
			m.start.subarray(0, n + 1),
			m.bone.subarray(0, held),
			m.weight.subarray(0, held),
			m.local.subarray(0, held * 3),
			m.arm.subarray(0, n),
			m.pitSide.subarray(0, n),
			m.face.subarray(0, n * 4),
		]) {
			yield* hashSteps(of, a);
		}
		keys.set(n, of);
	}
	const h = of.slice();
	yield* hashSteps(h, tris);
	yield* hashSteps(h, kind);
	hashInto(h, Uint32Array.from([LODS_MADE, ...targets]));
	const hex = (v: number) => v.toString(16).padStart(8, "0");
	return `${n}-${kind.length}-${hex(h[0]!)}${hex(h[1]!)}`;
}
// (Its bytes into the two runs, a piece at a time: see hashInto.)
function* hashSteps(
	h: Uint32Array,
	a: ArrayBufferView,
): Generator<undefined, void, undefined> {
	const PIECE = 1 << 18;
	for (let at = 0; at < a.byteLength; at += PIECE) {
		hashInto(
			h,
			new Uint8Array(
				a.buffer,
				a.byteOffset + at,
				Math.min(PIECE, a.byteLength - at),
			),
		);
		yield;
	}
	hashInto(h, Uint32Array.of(a.byteLength));
}
// (Four bytes at a time, as they lie: one run as MurmurHash3 has it, the
// other FNV's, turned.)
const hashInto = (h: Uint32Array, a: ArrayBufferView) => {
	const b = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
	let h1 = h[0]!;
	let h2 = h[1]!;
	const word = (v: number) => {
		let k = Math.imul(v, 0xcc9e2d51);
		k = (k << 15) | (k >>> 17);
		h1 ^= Math.imul(k, 0x1b873593);
		h1 = (h1 << 13) | (h1 >>> 19);
		h1 = (Math.imul(h1, 5) + 0xe6546b64) | 0;
		h2 = Math.imul(h2 ^ v, 0x01000193);
		h2 = (h2 << 7) | (h2 >>> 25);
	};
	const n4 = b.length & ~3;
	for (let i = 0; i < n4; i += 4) {
		word(b[i]! | (b[i + 1]! << 8) | (b[i + 2]! << 16) | (b[i + 3]! << 24));
	}
	for (let i = n4; i < b.length; i++) {
		word(b[i]!);
	}
	h[0] = h1;
	h[1] = h2;
};
// (Those kept for it, if they were made from it: see bodyLods.data.ts.)
const bakedLods = (m: Mesh, key: string): Coarser[] | undefined => {
	const b = m.lods.find((l) => l.key === key);
	if (!b) {
		return undefined;
	}
	const tris = b.wide
		? unpack(b.tris, (x) => new Uint32Array(x))
		: unpack(b.tris, (x) => new Uint16Array(x));
	const kind = unpack(b.kind, (x) => new Uint8Array(x));
	const out: Coarser[] = [];
	let at = 0;
	for (const c of b.counts) {
		out.push({
			tris: Uint32Array.from(tris.subarray(at * 3, (at + c) * 3)),
			kind: kind.slice(at, at + c),
		});
		at += c;
	}
	return out;
};
// (The outfits made coarser bodies of their own: none for one nobody is
// drawn in - see meshBody.ts inUniform, wearOf - or for a body baked
// without it, its men in another's.)
const ownLods = (m: Mesh, w: number) =>
	!(
		(m.only && !putOnLate(w) && !m.only.includes(w)) ||
		(w === 1 && !CLOTH_ON) ||
		(inStaffWear(w) && !m.staff?.[w - 2]) ||
		(w >= OVER_KIT_WEAR && (!m.street || !CLOTH_ON))
	);
// (Those kept: every outfit worn in a game's every frame - his uniform, out
// of it, an official's, a coach's - and the top worn over his uniform on the bench, half the men in sight in a
// broadcast's frame. Made in the game, those were his finest body, 16,000
// faces, till they were made a few ms a frame: a dozen seconds of every
// phone's game, the bench drawn as many faces as all the men on the floor
// (a game at a phone's size in the cloud, 2026-12-21). A player's street
// clothes, each top with each bottom, worn by few and seldom: made there.)
const KEPT_WEARS = [
	...Array.from({ length: STREET_WEAR }, (_, w) => w),
	...Array.from({ length: WEARS - OVER_KIT_WEAR }, (_, k) => OVER_KIT_WEAR + k),
];
// HIS COARSER BODIES AS THIS CODE MAKES THEM, whatever was kept (see
// bodyLods.test.ts) - or as a game has them, those kept if they were made
// from the same: each outfit's that has its own, and what they were made
// from.
export const coarserMadeHere = (
	m: Mesh,
	baked = false,
	wears: readonly number[] = m.only ?? KEPT_WEARS,
	posed?: PosedAs,
) => {
	const rest = restOf(m);
	const out: { wear: number; key: string; made: Coarser[] }[] = [];
	for (const wear of wears) {
		if (!ownLods(m, wear)) {
			continue;
		}
		const steps = coarserWith(m, rest, wear, baked, posed);
		for (;;) {
			const r = steps.next();
			if (r.done) {
				out.push({ wear, ...r.value });
				break;
			}
		}
	}
	return out;
};

// A POINT OF HIM ON THE CARD once for each kind of face it is in (where his
// shorts meet his thigh, twice): what of it is the same whatever he wears
// (`nrm`: his normals at rest) - and lists of faces of those points, one
// after another in one index (see Faces).
type Points = {
	at: Map<number, number>;
	rows: number[];
	from: number[];
	index: number[];
};
const noPoints = (): Points => ({
	at: new Map(),
	rows: [],
	from: [],
	index: [],
});
const K_ALL = MESH_KINDS.length;
// (One point's numbers, as they are packed: the pieces that hold it, a byte
// each, and how much, two; its normal, 10 bits a way; what face it is in -
// as Mesh.face has it - eight; its kind, its arm's, its trunk's and which
// side's, a byte each; its shade, its parts and its cloth, two each.)
const POINT = new Uint32Array(FIXED);
const POINT_8 = new Uint8Array(POINT.buffer);
const POINT_16 = new Uint16Array(POINT.buffer);
const POINT_16S = new Int16Array(POINT.buffer);
const KIND_AT = 24;
// (Which point of his jersey and shorts as cloth a point is: from 0; -1
// none of them.)
const clothPoint = (m: Mesh, i: number) => (m.clothPoint[i - m.nBare] ?? 0) - 1;
const vertexOn = (
	pts: Points,
	m: Mesh,
	nrm: Float32Array,
	i: number,
	kind: number,
) => {
	const key = i * K_ALL + kind;
	let v = pts.at.get(key);
	if (v === undefined) {
		v = pts.at.size;
		pts.at.set(key, v);
		pts.from.push(i);
		POINT.fill(0);
		let k = 0;
		for (let j = m.start[i]!; j < m.start[i + 1]! && k < 4; j++, k++) {
			POINT_8[k] = m.bone[j]!;
			POINT_16[2 + k] = Math.round(m.weight[j]! * 65_535);
		}
		// (Three of 10 bits.)
		for (let c = 0; c < 3; c++) {
			POINT[3]! |= (Math.round(nrm[i * 3 + c]! * 511) & 1023) << (c * 10);
		}
		for (let c = 0; c < 4; c++) {
			POINT_16S[8 + c] = m.face[i * 4 + c]!;
		}
		const parts = partsOf(m, i, kind);
		POINT_8[KIND_AT] = kind;
		POINT_8[25] = m.arm[i]!;
		POINT_8[26] = Math.round(m.pit[i]! * 255);
		POINT_8[27] = m.pitSide[i]! | ((parts >>> 16) << 1);
		POINT_16[14] = m.shade[i * 2]!;
		POINT_16[15] = m.shade[i * 2 + 1]!;
		POINT_16[16] = parts & 0xffff;
		POINT_16[17] = clothPoint(m, i) + 1;
		pts.rows.push(...POINT);
	}
	return v;
};
// THE INSIDE OF HIS CLOTHES is seen in at a collar or up a cuff or a hem,
// and no further: a face of his street clothes, or of a coach's, with none
// of its points so near an open edge of them (heights) is drawn from outside
// alone, as his skin is. (All of a shirt drawn from both sides was half again what
// everybody's bodies cost in a room of men in shirts.)
// (None of it on a phone's picture, where it is a pixel or two: a room of men
// in shirts took a tenth longer a frame with it, and looked the same.)
const INSIDE_SEEN = coarseHere() ? 0 : 0.045;
// (But a leg of his shorts, wide open round his thigh as he sits: all the
// way up it, as his uniform's are.)
const LEG_SEEN = 0.13;
// (`coarse`: a body for further off, from INSIDE_LOD on, where the inside of
// a collar is a pixel or two: none of them.)
const INSIDE_LOD = 2;
// (And from this one on none of the inside of his uniform either, so all of
// him drawn at once, his cloth no draw of its own: he is under a hundred
// pixels tall, up a leg of his shorts a pixel or two. Over 14 moments of a
// game at a phone's size, 100 of 600,000 pixels told it from both sides,
// 2026-12-23.)
const ONE_DRAW_LOD = 4;
const bothSides = (
	m: Mesh,
	tris: ArrayLike<number>,
	t: number,
	coarse: boolean,
) => {
	if (tris[t * 3]! < m.staffFrom) {
		return tris[t * 3]! >= m.nBare;
	}
	if (coarse) {
		return false;
	}
	const seen =
		(garbOf(m, tris[t * 3]!) === STREET_GARB.shorts ? LEG_SEEN : INSIDE_SEEN) *
		1e5;
	for (let c = 0; c < 3; c++) {
		// (How far each point is from one: see tools/court3d-body
		// streetwear.py and staffwear.py, faces4.)
		if (m.face[tris[t * 3 + c]! * 4 + 2]! < seen) {
			return true;
		}
	}
	return false;
};
// A list of faces (as keyed: see listedSteps) in two: those of the street's,
// the officials' and the coaches' clothes, then the rest of him.
const overThenUnder = (keys: number[], from: number): number[][] => {
	const over: number[] = [];
	const under: number[] = [];
	for (let i = 0; i < keys.length; i += 3) {
		const to = keys[i]! >= from * K_ALL ? over : under;
		to.push(keys[i]!, keys[i + 1]!, keys[i + 2]!);
	}
	return [over, under];
};
// (A list of faces onto the end of them all: his body's, then what he
// wears made as cloth.)
const listedOn = (
	pts: Points,
	m: Mesh,
	nrm: Float32Array,
	f: { tris: ArrayLike<number>; kind: ArrayLike<number> },
	// (Not a player's street clothes, put on in the middle of a frame: a
	// few men, on the bench.)
	ordered = true,
	coarse = false,
): Faces => {
	const steps = listedSteps(pts, m, nrm, f, ordered, coarse);
	for (;;) {
		const r = steps.next();
		if (r.done) {
			return r.value;
		}
	}
};
// (Each face's points as the kind of face it is - see vertexOn: those seen
// from one side only, then those seen from both.)
const keyedOf = (
	m: Mesh,
	f: { tris: ArrayLike<number>; kind: ArrayLike<number> },
	coarse: boolean,
) => {
	const keyed: [number[], number[]] = [[], []];
	for (let t = 0; t < f.kind.length; t++) {
		const list = keyed[bothSides(m, f.tris, t, coarse) ? 1 : 0];
		for (let c = 0; c < 3; c++) {
			list.push(f.tris[t * 3 + c]! * K_ALL + f.kind[t]!);
		}
	}
	return keyed;
};
// (The same a little at a time: see baseSteps.)
const LISTED_STEP = 8192;
function* listedSteps(
	pts: Points,
	m: Mesh,
	nrm: Float32Array,
	f: { tris: ArrayLike<number>; kind: ArrayLike<number> },
	ordered: boolean,
	coarse: boolean,
): Generator<undefined, Faces, undefined> {
	// (Its faces put in an order the card works each point out once, near
	// enough: see faceOrder.ts. Its points numbered in that order, those not
	// had before.)
	const keyed = keyedOf(m, f, coarse);
	yield;
	const lists: [number[], number[]] = [[], []];
	for (const k of [0, 1] as const) {
		// (What he wears over his skin, then his skin: what of him is under it
		// is behind what is painted already, and not worked out.)
		const keys: number[] = [];
		for (const part of overThenUnder(keyed[k], m.staffFrom)) {
			const own = ordered ? yield* facesInOrderSteps(part) : part;
			for (const key of own) {
				keys.push(key);
			}
			yield;
		}
		const list = lists[k];
		for (let i = 0; i < keys.length; i++) {
			if (i % LISTED_STEP === LISTED_STEP - 1) {
				yield;
			}
			const key = keys[i]!;
			list.push(vertexOn(pts, m, nrm, Math.floor(key / K_ALL), key % K_ALL));
		}
	}
	const { index } = pts;
	const l: Faces = {
		at: index.length,
		count: lists[0].length + lists[1].length,
		cloth: lists[1].length,
		clothAt: index.length + lists[0].length,
	};
	for (const list of lists) {
		for (const i of list) {
			index.push(i);
		}
	}
	return l;
}

// EACH POINT OF HIM AT REST, its normal, his rows and his lists of faces
// (see menOnto): the same on any card - made once for the mesh, a little at
// a time if need be (see menAhead).
type MenBase = {
	rest: Float32Array;
	nrm: Float32Array;
	rows: Uint32Array;
	index: Uint16Array | Uint32Array;
	from: Uint32Array;
	wears: Faces[][];
	wide: boolean;
	// (How many of its points, and bytes of its faces, all but his finest and
	// his reflection are drawn from: see wholeOnto.)
	first: { points: number; faces: number };
};
const bases = new WeakMap<Mesh, MenBase>();
function* baseSteps(m: Mesh): Generator<undefined, MenBase, undefined> {
	const rest = restOf(m);
	yield;
	const nrm = new Float32Array(m.n * 3);
	// (Every face once: his uniform's points are none of the body's.)
	const tris = m.all.tris;
	for (let t = 0; t < tris.length / 3; t++) {
		if (t % 4096 === 4095) {
			yield;
		}
		const a = tris[t * 3]! * 3;
		const b = tris[t * 3 + 1]! * 3;
		const c = tris[t * 3 + 2]! * 3;
		const ux = rest[b]! - rest[a]!;
		const uy = rest[b + 1]! - rest[a + 1]!;
		const uz = rest[b + 2]! - rest[a + 2]!;
		const vx = rest[c]! - rest[a]!;
		const vy = rest[c + 1]! - rest[a + 1]!;
		const vz = rest[c + 2]! - rest[a + 2]!;
		const nx = uy * vz - uz * vy;
		const ny = uz * vx - ux * vz;
		const nz = ux * vy - uy * vx;
		for (const o of [a, b, c]) {
			nrm[o]! += nx;
			nrm[o + 1]! += ny;
			nrm[o + 2]! += nz;
		}
	}
	// (Out of him, whichever way round the mesh's faces go: his trunk's
	// normals point away from his spine.)
	let out = 0;
	for (let i = 0; i < m.n; i++) {
		out += nrm[i * 3]! * rest[i * 3]! + nrm[i * 3 + 1]! * rest[i * 3 + 1]!;
	}
	const sign = out < 0 ? -1 : 1;
	for (let i = 0; i < m.n; i++) {
		const l =
			Math.hypot(nrm[i * 3]!, nrm[i * 3 + 1]!, nrm[i * 3 + 2]!) * sign || 1;
		nrm[i * 3]! /= l;
		nrm[i * 3 + 1]! /= l;
		nrm[i * 3 + 2]! /= l;
	}
	for (let k = 0; k < (m.lies?.at.length ?? 0); k++) {
		for (let c = 0; c < 3; c++) {
			nrm[m.lies!.at[k]! * 3 + c] = m.lies!.nrm[k * 3 + c]! / 127;
		}
	}
	// What he wears (see meshBody.ts WEAR): out of his uniform, and in it -
	// each its faces, then each coarser body's (see lod.ts): the same
	// points, each face's as the kind it is.
	const pts = noPoints();
	const wears: Faces[][] = [];
	const listed = (f: { tris: ArrayLike<number>; kind: ArrayLike<number> }) =>
		listedSteps(pts, m, nrm, f, true, false);
	const later: [number, Coarser[]][] = [];
	// (And each outfit of an official's or a coach's made as cloth: see
	// meshBody.ts wearOf.)
	// (None made for a body baked without them.)
	for (let w = 0; w < STREET_WEAR; w++) {
		if (!ownLods(m, w)) {
			// (Nobody in it: see meshBody.ts inUniform, wearOf.)
			wears.push(wears[0]!);
			continue;
		}
		const lods: Faces[] = [];
		const made = yield* coarserStepsOf(m, rest, w);
		for (const [i, c] of made.entries()) {
			const coarse = i + 1 >= INSIDE_LOD;
			lods.push(yield* listedSteps(pts, m, nrm, c, true, coarse));
			yield;
		}
		wears.push(lods);
		later.push([w, made]);
	}
	const { rows, index } = pts;
	const first = { points: pts.from.length, faces: index.length };
	// (Then what few pictures want, last of all, to be sent the card only
	// once one does - see wholeOnto: his coarser bodies' faces again as they
	// were made, for his reflection - drawn with no depth, each pixel the
	// first of his faces over it - and his finest, half of all his points.)
	for (const [w, made] of later) {
		for (const [i, c] of made.entries()) {
			wears[w]![i]!.shineAt = index.length;
			for (const list of keyedOf(m, c, i + 1 >= INSIDE_LOD)) {
				for (const key of list) {
					index.push(pts.at.get(key)!);
				}
			}
			yield;
		}
		wears[w]!.unshift(yield* listed(facesIn(m, w)));
		yield;
	}
	const wide = pts.at.size > 65535;
	first.faces *= wide ? 4 : 2;
	// (Where each list starts in the faces: bytes.)
	for (const lods of new Set(wears)) {
		for (const l of lods) {
			l.at *= wide ? 4 : 2;
			l.clothAt *= wide ? 4 : 2;
			if (l.shineAt !== undefined) {
				l.shineAt *= wide ? 4 : 2;
			}
		}
	}
	return {
		rest,
		nrm,
		rows: new Uint32Array(rows),
		index: wide ? new Uint32Array(index) : new Uint16Array(index),
		from: new Uint32Array(pts.from),
		wears,
		wide,
		first,
	};
}
const baseOf = (m: Mesh) => {
	const had = bases.get(m);
	if (had) {
		return had;
	}
	const steps = baseSteps(m);
	for (;;) {
		const r = steps.next();
		if (r.done) {
			bases.set(m, r.value);
			return r.value;
		}
	}
};
// Each point at rest (a man 1 foot tall), for its normal (once a mesh).
const rests = new WeakMap<Mesh, Float32Array>();
export const restOf = (m: Mesh) => {
	const had = rests.get(m);
	if (had) {
		return had;
	}
	const local = meshLocals();
	const R = MESH_REST;
	const rest = new Float32Array(m.n * 3);
	for (let i = 0; i < m.n; i++) {
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const b = m.bone[j]! * 12;
			const w = m.weight[j]!;
			for (let k = 0; k < 3; k++) {
				rest[i * 3 + k]! +=
					w *
					(R[b + k]! +
						R[b + 3 + k]! * local[j * 3]! +
						R[b + 6 + k]! * local[j * 3 + 1]! +
						R[b + 9 + k]! * local[j * 3 + 2]!);
			}
		}
	}
	rests.set(m, rest);
	return rest;
};

// HIM MADE AHEAD - his coarser bodies, his rows - a little at a time in the
// page's spare moments, before anybody is drawn: `idle` asks for one, and
// in it hands `work` how long is left of it (ms) - his making done there
// and then, in the time it was given (see betweenFrames.ts), not after
// whatever else was given time after it. So the first frame need not make
// it all at once (see menOnto) - on a phone, seconds of the page's thread.
// False if the mesh is not in.
//
// The making is the mesh's, kept here as long as the page is up; whose
// spare moments it is made in is the asker's, kept only while the asker
// is (`until`: aborted once it is gone - a court stopped) and never once
// he is made. (Kept as the last to ask for good, it was that court's
// frames kept whole - its scene, its canvases, its men's heads - for as
// long as the page was up: the first 3D shown on a page made the men, and
// every picture after it came up with that one's still held beside it.
// Alex's iPhone, build 0359: a play's clip, then the team's day, then his
// game - its start 336 canvases, 108 MB, the browser clearing through all
// of its memory seven times a second, the page gone.) Asked by nobody, a
// piece of the making waits for the next to ask, where it left off.
type Idle = (work: (left: () => number) => void) => void;
type Work = (left: () => number) => void;
type Asker = { idle: Idle | undefined; waiting: Work | undefined };
const askerIs = (asker: Asker, idle: Idle, until: AbortSignal | undefined) => {
	if (asker.idle === idle || until?.aborted) {
		return;
	}
	asker.idle = idle;
	until?.addEventListener(
		"abort",
		() => {
			if (asker.idle === idle) {
				asker.idle = undefined;
			}
		},
		{ once: true },
	);
	const waiting = asker.waiting;
	if (waiting) {
		asker.waiting = undefined;
		idle(waiting);
	}
};
export const menAhead = (idle: Idle, until?: AbortSignal): Promise<boolean> => {
	const m = meshData();
	if (!m) {
		return Promise.resolve(false);
	}
	if (bases.has(m)) {
		return Promise.resolve(true);
	}
	// (Once for the mesh, however many ask - in the spare moments of the
	// last to ask: whatever is held on him now, not the first to ask, which
	// may be gone.)
	const had = aheads.get(m);
	if (had) {
		askerIs(had.asker, idle, until);
		return had.going;
	}
	const asker: Asker = { idle: undefined, waiting: undefined };
	const going = new Promise<boolean>((resolve, reject) => {
		const steps = baseSteps(m);
		// (Done, one way or the other: nobody's spare moments kept.)
		const over = () => {
			asker.idle = undefined;
			asker.waiting = undefined;
		};
		const work: Work = (left) => {
			try {
				for (;;) {
					// (Made all at once meanwhile - see baseOf: done.)
					if (bases.has(m)) {
						over();
						resolve(true);
						return;
					}
					if (left() <= 0) {
						if (asker.idle) {
							asker.idle(work);
						} else {
							asker.waiting = work;
						}
						return;
					}
					const r = steps.next();
					aheadStep = performance.now();
					if (r.done) {
						bases.set(m, r.value);
						over();
						resolve(true);
						return;
					}
				}
			} catch (error) {
				// (Not to be waited on, then: see menAheadFailed.)
				unmade.add(m);
				over();
				reject(error);
			}
		};
		asker.waiting = work;
		askerIs(asker, idle, until);
	});
	aheads.set(m, { going, asker });
	return going;
};
const aheads = new WeakMap<Mesh, { going: Promise<boolean>; asker: Asker }>();
// (When a step of it was last taken: see menAheadLast.)
let aheadStep = -Infinity;
// When the men made ahead last came a step nearer (performance.now(); none
// yet: -Infinity) - waited on while they still do (see Court3D's warming).
export const menAheadLast = () => aheadStep;
// (Not to be made ahead: the first frame on the card makes him - see menOnto
// - as it would have with no time ahead to do it in.)
const unmade = new WeakSet<Mesh>();
export const menAheadFailed = (): boolean => {
	const m = meshData();
	return !!m && unmade.has(m);
};
// Whether he is made ahead (see menAhead): his first frame on the card no
// longer seconds of the page's thread.
export const menMadeAhead = (): boolean => {
	const m = meshData();
	return !!m && bases.has(m);
};
// (In, and not made ahead yet, but on his way: all of him at once on the card
// now, if he was asked for there.)
export const menOnTheWay = (): boolean =>
	!!meshData() && !menMadeAhead() && !menAheadFailed();

// (His programs being made on each card: see menOnto.)
const making = new WeakMap<
	WebGL2RenderingContext,
	(() => Prog | null | undefined)[]
>();

// (A card his programs won't go onto: not tried again each frame.)
const unable = new WeakSet<WebGL2RenderingContext>();
// The body onto the card: once, when the mesh is in (undefined till then).
// (Where his jersey's and his shorts' ways are on the card: see uClothAt.)
const clothTold = (
	gl: WebGL2RenderingContext,
	pr: Prog,
	cloth: ClothFit | undefined,
) => {
	const [jersey, shorts] = cloth?.garments ?? [];
	if (cloth && jersey && shorts) {
		gl.uniform4i(
			pr.u("uClothAt"),
			jersey.points,
			jersey.ways / 2,
			shorts.ways / 2,
			jersey.ways / 4,
		);
		gl.uniform2f(pr.u("uClothTurn"), cloth.data.turn[0]!, cloth.data.turn[1]!);
	}
};
export const menOnto = (gl: WebGL2RenderingContext): MenGl | undefined => {
	if (unable.has(gl)) {
		return undefined;
	}
	// (His programs made while the card goes on drawing - under black, at
	// first: see Court3D's warming - nobody drawn till they are. Asked for
	// before he is in: they go by nothing of him.)
	let soon = making.get(gl);
	if (!soon) {
		soon = [
			compileSoon(gl, menVert("body"), owned(FRAG), LOCS),
			compileSoon(gl, menVert("plain"), PLAIN_FRAG, LOCS),
			compileSoon(gl, HANDS_VERT, owned(rowed(HANDS_FRAG))),
		];
		making.set(gl, soon);
	}
	const [prog, plain, hands] = soon.map((made) => made());
	if (prog === null || plain === null || hands === null) {
		unable.add(gl);
		return undefined;
	}
	const m = meshData();
	if (!prog || !plain || !hands || !m) {
		return undefined;
	}
	const shineSoon = compileSoon(gl, menVert("shine"), owned(SHINE_FRAG), LOCS);
	// (Lit as on the court, till somewhere else says otherwise.)
	for (const p of [prog, hands]) {
		gl.useProgram(p.p);
		gl.uniform3f(p.u("uTint"), 1, 1, 1);
	}
	const R = MESH_REST;
	const base = toHand(baseOf(m));
	const { rest, nrm, rows, index, wide, first } = base;
	// (His wears' lists his own on this card: a player's street clothes'
	// put onto them as he is first in them - see streetReady.)
	const wears = [...base.wears];
	// (Its faces held by no vertex array till one is made - see arrayFor.)
	gl.bindVertexArray(null);
	const fixed = buffer(gl, rows.subarray(0, first.points * FIXED));
	const ix = buffer(
		gl,
		index.subarray(0, first.faces / index.BYTES_PER_ELEMENT),
		gl.ELEMENT_ARRAY_BUFFER,
	);
	onTheCard(base, ["rows", "index"]);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, null);
	for (const pr of [prog, plain]) {
		gl.useProgram(pr.p);
		gl.uniform4fv(pr.u("uRest"), new Float32Array(R));
		clothTold(gl, pr, m.cloth);
		for (const [name, unit] of Object.entries(UNITS)) {
			gl.uniform1i(pr.u(name), unit);
		}
	}
	gl.useProgram(hands.p);
	for (const [name, unit] of Object.entries(UNITS)) {
		gl.uniform1i(hands.u(name), unit);
	}
	gl.uniform1i(hands.u("uMA"), TABLES_UNIT);
	// What is his alone of his paint, a block each (see OWN_PAINT).
	const lay = ownLayout(gl, prog);
	if (!lay) {
		return undefined;
	}
	for (const pr of [prog, hands]) {
		const k = gl.getUniformBlockIndex(pr.p, "Own");
		if (k === gl.INVALID_INDEX) {
			return undefined;
		}
		gl.uniformBlockBinding(pr.p, k, 0);
	}
	const own = gl.createBuffer();
	gl.bindBuffer(gl.UNIFORM_BUFFER, own);
	gl.bufferData(gl.UNIFORM_BUFFER, lay.step * ROWS, gl.DYNAMIC_DRAW);
	gl.bindBuffer(gl.UNIFORM_BUFFER, null);
	const ownData = new ArrayBuffer(lay.step * ROWS);
	// (Nothing known on the units yet.)
	const known = { bound: [] as (WebGLTexture | null)[], active: -1 };
	const bones = tex(gl, known, UNITS.uBones, gl.NEAREST);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA32F,
		ROW_W,
		ROWS,
		0,
		gl.RGBA,
		gl.FLOAT,
		null,
	);
	// (How his jersey and shorts go as cloth: none, of a mesh with none.)
	const cloth = tex(gl, known, UNITS.uCloth, gl.NEAREST);
	const ways = m.cloth
		? clothTexels(m.cloth)
		: { w: 1, h: 1, data: new Uint32Array(4) };
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA32UI,
		ways.w,
		ways.h,
		0,
		gl.RGBA_INTEGER,
		gl.UNSIGNED_INT,
		ways.data,
	);
	const blank = tex(gl, known, UNITS.uM, gl.NEAREST);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA8,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(4),
	);
	return {
		prog,
		plain,
		hands,
		shineSoon,
		lean: { prog, plain },
		tint: [1, 1, 1],
		fixed,
		index: ix,
		wears,
		full: false,
		coarse: 0,
		castIn: new Map(),
		unshaded: false,
		type: wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT,
		byHem: new ByMaker(),
		made: [],
		from: base.from,
		first,
		rest,
		nrm,
		bones,
		cloth,
		rows: new Float32Array(ROW_W * ROWS * 4),
		own,
		ownF: new Float32Array(ownData),
		ownI: new Int32Array(ownData),
		ownAt: lay.at,
		ownSize: lay.size,
		ownStep: lay.step,
		ownHas: [],
		tables: undefined,
		tableRoom: 0,
		blank,
		sheets: new ByMaker(),
		lettered: [],
		fineSheets: new Set(),
		sheetFrame: 0,
		arts: new ByMaker(),
		prints: new ByMaker(),
		faces: new ByMaker(),
		shoes: new ByMaker(),
		bound: Object.values(UNITS)
			.map(() => null)
			.concat([null]),
		active: -1,
		shade: -1,
	};
};

// Where each of what is his alone goes in his block (bytes; and from one
// of an array, or a matrix's column, to the next), as the card lays it out;
// the block's size, and the room for one in a line of them.
const ownLayout = (gl: WebGL2RenderingContext, pr: Prog) => {
	const k = gl.getUniformBlockIndex(pr.p, "Own");
	if (k === gl.INVALID_INDEX) {
		return undefined;
	}
	const size = gl.getActiveUniformBlockParameter(
		pr.p,
		k,
		gl.UNIFORM_BLOCK_DATA_SIZE,
	) as number;
	const all = [...OWN_PAINT, ...OWN_MORE.map(([, name]) => name)];
	const names = all.map((n) => (OWN_BLOCK.includes(` ${n}[`) ? `${n}[0]` : n));
	const ix = (gl.getUniformIndices(pr.p, names) ?? []) as number[];
	const found = ix
		.map((i, j) => ({ i, name: all[j]! }))
		.filter(({ i }) => i !== gl.INVALID_INDEX);
	const list = found.map(({ i }) => i);
	const offsets = gl.getActiveUniforms(
		pr.p,
		list,
		gl.UNIFORM_OFFSET,
	) as number[];
	const arrays = gl.getActiveUniforms(
		pr.p,
		list,
		gl.UNIFORM_ARRAY_STRIDE,
	) as number[];
	const columns = gl.getActiveUniforms(
		pr.p,
		list,
		gl.UNIFORM_MATRIX_STRIDE,
	) as number[];
	const at: MenGl["ownAt"] = {};
	for (const [j, { name }] of found.entries()) {
		at[name] = {
			at: offsets[j]!,
			step: arrays[j]! || columns[j]! || 16,
		};
	}
	const align = Math.max(
		16,
		gl.getParameter(gl.UNIFORM_BUFFER_OFFSET_ALIGNMENT) as number,
	);
	return { at, size, step: Math.ceil(size / align) * align };
};

// The vertex array for shorts this long (made the first time), of these
// points.
const arrayFor = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	set: PointSet,
	LOCAL: Float32Array,
): WebGLVertexArrayObject => {
	const had = set.byHem.get(gl, LOCAL);
	if (had) {
		return had;
	}
	const m = meshData()!;
	const trunk = meshTrunkOf(LOCAL);
	// (Where each point of his uniform was as made, his shorts this long:
	// see meshBody.ts meshMadeOf.)
	const paint = meshMadeOf(LOCAL);
	const print = printOf(m);
	const n = set.first?.points ?? set.from.length;
	const data = new Int16Array(n * HELD);
	const steps = (v: number) => Math.round(v / LOCAL_STEP);
	for (let v = 0; v < n; v++) {
		const i = set.from[v]!;
		const o = v * HELD;
		let k = 0;
		for (let j = m.start[i]!; j < m.start[i + 1]! && k < 4; j++, k++) {
			for (let c = 0; c < 3; c++) {
				data[o + k * 4 + c] = steps(LOCAL[j * 3 + c]!);
				data[o + 16 + k * 4 + c] = steps(trunk.local[j * 3 + c]!);
			}
			data[o + k * 4 + 3] = trunk.bone[j]!;
		}
		for (let c = 0; c < 3; c++) {
			data[o + 16 + c * 4 + 3] = steps(paint[i * 3 + c]!);
		}
		data[o + 31] = print[i - m.nBare] ?? 0;
	}
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	// (Every program that draws him has them in the same places: see LOCS.)
	const at = (
		name: (typeof LOCS)[number],
		buf: WebGLBuffer,
		type: number,
		size: number,
		stride: number,
		offset: number,
		// (As a share of the most it can be.)
		share = false,
	) => attrib(gl, g.prog, name, buf, size, stride, offset, type, share);
	const S = FIXED * 4;
	at("aBone", set.fixed, gl.UNSIGNED_BYTE, 4, S, 0);
	at("aW", set.fixed, gl.UNSIGNED_SHORT, 4, S, 4, true);
	at("aN", set.fixed, gl.INT_2_10_10_10_REV, 4, S, 12, true);
	at("aFace", set.fixed, gl.SHORT, 4, S, 16);
	at("aMisc", set.fixed, gl.UNSIGNED_BYTE, 4, S, KIND_AT);
	at("aShade", set.fixed, gl.UNSIGNED_SHORT, 4, S, 28);
	const held = buffer(gl, data);
	for (const [k, name] of (["aL0", "aL1", "aL2", "aL3"] as const).entries()) {
		at(name, held, gl.SHORT, 4, HELD * 2, k * 8);
	}
	for (const [k, name] of (["aC0", "aC1", "aC2", "aC3"] as const).entries()) {
		at(name, held, gl.SHORT, 4, HELD * 2, 32 + k * 8);
	}
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, set.index);
	gl.bindVertexArray(null);
	gl.bindBuffer(gl.ARRAY_BUFFER, null);
	set.byHem.put(gl, LOCAL, vao, () => {
		gl.deleteVertexArray(vao);
		gl.deleteBuffer(held);
	});
	set.made?.push([vao, held]);
	return vao;
};
// How far round their team's picture each point of his jersey and his shorts
// is (see clothPrint.ts; of all the way, -0.5 to 0.5, in PRINT_STEPS): by
// the mesh, once.
const PRINT_STEPS = 65_534;
const PRINT_FRONT = (ART_PANELS.front.x + ART_PANELS.front.w / 2) / ART_W;
// (Where his shorts' legs part: the lowest of them so near his middle -
// heights.)
const FORK = 0.003;
const prints = new WeakMap<Mesh, Int16Array>();
const printOf = (m: Mesh): Int16Array => {
	const had = prints.get(m);
	if (had) {
		return had;
	}
	const LOCAL = meshLocals();
	const trunk = meshTrunkOf(LOCAL);
	const print = new Int16Array(m.n - m.nBare);
	const wraps = wrapsFor(TYPICAL_BODY);
	for (const garb of [GARB.jersey, GARB.shorts]) {
		const at: number[] = [];
		const points: number[] = [];
		let fork = 0;
		for (let i = m.nBare; i < m.n; i++) {
			if (garbOf(m, i) !== garb) {
				continue;
			}
			let u = 0;
			let f = 0;
			let s = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				const w = m.weight[j]!;
				u += w * trunk.local[j * 3]!;
				f += w * trunk.local[j * 3 + 1]!;
				s += w * trunk.local[j * 3 + 2]!;
			}
			if (garb === GARB.shorts && Math.abs(s) < FORK) {
				fork = Math.min(fork, u);
			}
			at.push(i - m.nBare);
			points.push(u, s, f);
		}
		if (garb === GARB.shorts) {
			// (Each leg of them straight down, from where they part: see
			// THIGH_OUT.)
			for (let i = 0; i < points.length; i += 3) {
				points[i + 1]! -=
					Math.sign(points[i + 1]!) *
					THIGH_OUT *
					Math.max(0, fork - points[i]!);
			}
		}
		const { a, b, turn, frontS } =
			garb === GARB.jersey ? wraps.jersey : wraps.shorts;
		const k = 1 / TYPICAL_BODY.H;
		const round = printRound(
			points,
			{ a: a * k, b: b * k, turn, frontS: frontS * k },
			garb === GARB.jersey ? sidesEndOf(TORSO_REST) : undefined,
		);
		for (const [j, i] of at.entries()) {
			const r = round[j]!;
			print[i] = Math.round((r < 0.5 ? r : r - 1) * PRINT_STEPS);
		}
	}
	prints.set(m, print);
	return print;
};
// A PLAYER'S STREET CLOTHES ONTO THE CARD (see StreetPoints): a top and a
// bottom of them, the first time a man is in them - his body in them at
// its finest, his coarser bodies in them to come (see streetSoon).
// (And a sport's own uniform the same way: see ownKit.ts.)
const putOnLate = (wear: number) => inStreetWear(wear) || wear === OWN_WEAR;
const streetReady = (gl: WebGL2RenderingContext, g: MenGl, wear: number) => {
	if (g.wears[wear] || !putOnLate(wear)) {
		return;
	}
	const m = meshData();
	if (!(wear === OWN_WEAR ? m?.own : m?.street) || !m) {
		return;
	}
	const s = g.street ?? {
		fixed: gl.createBuffer(),
		index: gl.createBuffer(),
		type: gl.UNSIGNED_SHORT,
		from: new Uint32Array(0),
		byHem: new ByMaker(),
		made: [],
		rows: new Uint32Array(0),
		ix: new Uint16Array(0),
		soon: [],
	};
	g.street = s;
	const pts = streetPoints(s);
	const l = listedOn(pts, m, g.nrm, facesIn(m, wear), false);
	streetSent(gl, g, s, pts, [l]);
	g.wears[wear] = [l];
	s.soon.push({ wear, steps: coarserStepsOf(m, g.rest, wear) });
};
// (Its points as they are on the card, to put more after: see Points.)
const streetPoints = (s: StreetPoints): Points => {
	const at = new Map<number, number>();
	for (let v = 0; v < s.from.length; v++) {
		const kind = (s.rows[v * FIXED + KIND_AT / 4]! >>> 0) & 255;
		at.set(s.from[v]! * K_ALL + kind, v);
	}
	return { at, rows: [], from: Array.from(s.from), index: Array.from(s.ix) };
};
// (And what was put onto them sent to the card: its points, if there are
// more - each vertex array of them made again as it is next drawn - and
// all its faces, the new lists' starts in bytes.)
const streetSent = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	s: StreetPoints,
	pts: Points,
	added: Faces[],
) => {
	const was = s.type === gl.UNSIGNED_INT ? 4 : 2;
	const wide = pts.from.length > 65535;
	const size = wide ? 4 : 2;
	gl.bindVertexArray(null);
	g.vao = undefined;
	if (pts.from.length > s.from.length) {
		const rows = new Uint32Array(s.rows.length + pts.rows.length);
		rows.set(s.rows);
		rows.set(pts.rows, s.rows.length);
		s.rows = rows;
		s.from = Uint32Array.from(pts.from);
		gl.bindBuffer(gl.ARRAY_BUFFER, s.fixed);
		gl.bufferData(gl.ARRAY_BUFFER, rows, gl.STATIC_DRAW);
		gl.bindBuffer(gl.ARRAY_BUFFER, null);
		for (const [vao, held] of s.made) {
			gl.deleteVertexArray(vao);
			gl.deleteBuffer(held);
		}
		s.made.length = 0;
		s.byHem = new ByMaker();
	}
	if (size !== was) {
		for (let w = 0; w < g.wears.length; w++) {
			if (putOnLate(w)) {
				for (const l of g.wears[w] ?? []) {
					l.at = (l.at / was) * size;
					l.clothAt = (l.clothAt / was) * size;
				}
			}
		}
	}
	for (const l of added) {
		l.at *= size;
		l.clothAt *= size;
	}
	s.type = wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT;
	s.ix = wide ? Uint32Array.from(pts.index) : Uint16Array.from(pts.index);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, s.index);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, s.ix, gl.STATIC_DRAW);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, null);
};
// His coarser bodies in them, made a little each frame - for so long, at
// most (ms) - and onto the card as each is made: till then, his finest.
const STREET_SOON_MS = 2;
const streetSoon = (gl: WebGL2RenderingContext, g: MenGl) => {
	const s = g.street;
	if (!s || s.soon.length === 0) {
		return;
	}
	const m = meshData();
	if (!m) {
		return;
	}
	const t0 = performance.now();
	while (s.soon.length > 0 && performance.now() - t0 < STREET_SOON_MS) {
		// (Those made once for every device before any made here - with the
		// mesh already, or fetched: all of those asked for at once, and
		// nothing made here till they are in.)
		const coming = s.soon.filter((j) => !!streetLodsIn(j.wear));
		const job =
			s.soon.find(
				(j) => !coming.includes(j) && m.lods.some((l) => l.wear === j.wear),
			) ?? (coming.length > 0 ? undefined : s.soon[0]!);
		if (!job) {
			return;
		}
		const r = job.steps.next();
		if (!r.done) {
			continue;
		}
		s.soon.splice(s.soon.indexOf(job), 1);
		const pts = streetPoints(s);
		// (Its finest there already.)
		const added = r.value.map((c, i) =>
			listedOn(pts, m, g.nrm, c, false, i + 1 >= INSIDE_LOD),
		);
		streetSent(gl, g, s, pts, added);
		g.wears[job.wear] = [...g.wears[job.wear]!, ...added];
	}
};
// (The points a man in this is drawn with: a player's street clothes' once
// they are on the card - see streetReady.)
const setOf = (g: MenGl, wear: number): PointSet =>
	g.street && putOnLate(wear) && g.wears[wear] ? g.street : g;
// THE REST OF HIM ONTO THE CARD: his finest body and his reflection, the
// first time either is drawn. A phone's game never does - his finest is for a
// man who all but fills the picture (see LOD_TALL), its floor reflects nobody
// (see detail.ts plain) - and they are half of what his points and faces
// take there. (Each vertex array made again as it is next drawn.)
const wholeOnto = (gl: WebGL2RenderingContext, g: MenGl) => {
	const m = meshData();
	if (!g.first || !m) {
		return;
	}
	const { rows, index } = toHand(baseOf(m));
	gl.bindVertexArray(null);
	g.vao = undefined;
	gl.bindBuffer(gl.ARRAY_BUFFER, g.fixed);
	gl.bufferData(gl.ARRAY_BUFFER, rows, gl.STATIC_DRAW);
	gl.bindBuffer(gl.ARRAY_BUFFER, null);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, g.index);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, index, gl.STATIC_DRAW);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, null);
	for (const [vao, held] of g.made ?? []) {
		gl.deleteVertexArray(vao);
		gl.deleteBuffer(held);
	}
	g.byHem = new ByMaker();
	g.made = undefined;
	g.first = undefined;
};
// (Bound, if not already - and the points' faces' type: to draw those from
// `at` on in them.)
const vaoFor = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	LOCAL: Float32Array,
	wear: number,
	at: number,
) => {
	const set = setOf(g, wear);
	if (set.first && at >= set.first.faces) {
		wholeOnto(gl, g);
	}
	const vao = arrayFor(gl, g, set, LOCAL);
	if (g.vao !== vao) {
		gl.bindVertexArray(vao);
		g.vao = vao;
	}
	return set.type;
};

// Each man, ready for the card: worked out for all of them before any is
// drawn (so the readout can tell the two apart - see meter.ts).
export type ManReady = {
	st: PlayerState;
	// Where he is shown: there - or on his way to it (see Frame.way): x, y,
	// z, which way he faces.
	here: [number, number, number, number];
	body: Body;
	look: Look;
	b: Built;
	// What his paint is told (see PAINT_COMMON, MESH_PAINT), and what from.
	params: Float32Array;
	twists: Float32Array;
	mk: Float32Array;
	see: Float32Array;
	// What he is lit by, where he is (see lamps.ts litBy).
	lit: Float32Array;
	raised: [number, number];
	local: Float32Array;
	sheet?: PicCanvas;
	art?: KitArt;
	print?: PrintLevel;
	shoe?: ShoeArt;
	marks?: ShoeArt;
	// His hands' masses (see massTable): how many, and the box round them
	// on the picture (none: x1 < x0).
	// (None till he has any: 36 KB, and most men never do. And which layer of
	// them on the card is his: see menRows.)
	table: Float32Array;
	layer: number;
	masses: number;
	box: { x0: number; y0: number; x1: number; y1: number };
	// How far the picture has gone, at his hands, since they were made (px:
	// a man made ready only every few frames - see scene.ts readied).
	shift: [number, number];
	// The radius of the ball in his hands (0: none).
	ball: number;
	// How far from the camera he is (for the nearest first).
	depth: number;
	// His row of numbers on the card this frame (see menRows; -1 none).
	row: number;
	// How coarse a body he is drawn with (see lodFor; -1 not yet), and in
	// what (see meshBody.ts WEAR: 1 his uniform, 0 not).
	lod: number;
	wear: number;
	// How coarse by how tall he is alone (`lod` coarser yet, a phone's faces
	// shared out: see shareFaces).
	own: number;
	// The same of his shadows and his reflection (see CAST_SHEET).
	castLod: number;
	// His two shadows: so far across the floor and toward the camera for
	// each foot up, each (see scene.ts castOf); how dark (0: none).
	cast: Float32Array;
	castA: number;
	// How high the floor under him is (feet): a stage's.
	ground: number;
	// His head with depth, if his face has one (see heads3d.ts headPose):
	// where it is and how it is turned, and how big on the picture (its
	// radius, px; 0: his head as the page draws it).
	head: Float32Array;
	headR: number;
	// His parts as rods, as posed, and the way to the key light (his frame):
	// his own shade on him worked out from them (see meshOcclude.ts) - so
	// much of it (see SHADE_TALL).
	caps: Float32Array;
	key: Float32Array;
	shade: number;
	trousers: boolean;
	// How worked up he is: his sweat, his flush (see skin.ts heatAt).
	heat: number;
	// His rig, made into each time he is made ready (see sculpt.ts
	// RigKept).
	rig: RigKept;
	// How his jersey and shorts are as cloth, in his uniform (see
	// clothMoves.ts).
	cloth?: ClothKept;
	// His face this frame, and his head as his eyes tip it (see
	// faceLife.ts faceFrame): set each frame he is drawn - and as his neck
	// went with it when he was last made ready (radians).
	face?: FaceKept;
	tilt: number;
	// How many times he has been made ready.
	made: number;
};
export const readyMan = (
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	into: ManReady | undefined,
	// The game's time (ms): how his cloth swings on after him goes by it
	// (none: him stood still so).
	now?: number,
	// The lamps of the room he is in, if it has its own (see lamps.ts).
	lamps?: Lamps,
): ManReady => {
	// His masses as the sprite's sculptor has them, at the picture's own
	// pixels (his hands, later), and his mesh's rig.
	const b = build(cam, st, body, look, 1, 0, 0, true, MESH_KEEPS);
	const hem = hemOf(look);
	// (Into his own rig as last made: nothing of it thrown away.)
	const kept = into?.rig ?? rigKept();
	const tilt = into?.face?.up ?? 0;
	const rig = meshRig(b, st, body, hem, kept, underJaw(look), tilt);
	const mk = meshPaintOf(rig);
	const t = massTable(b, true);
	const p = paintParams(
		cam,
		st,
		body,
		look,
		b,
		false,
		t?.lineW ?? 0,
		t?.margin ?? 0,
		t?.ball ?? 0,
	);
	const r: ManReady = into ?? {
		st,
		here: [st.x, st.y, st.z, st.yaw],
		body,
		look,
		b,
		params: new Float32Array(p.params.length),
		twists: new Float32Array(p.twists.length),
		mk: new Float32Array(mk.length),
		see: new Float32Array(9),
		lit: new Float32Array(LIT_FLOATS),
		raised: [0, 0],
		local: meshLocals(),
		table: NO_TABLE,
		layer: 0,
		masses: 0,
		box: { x0: 0, y0: 0, x1: -1, y1: -1 },
		shift: [0, 0],
		ball: 0,
		depth: 0,
		row: -1,
		lod: -1,
		own: -1,
		castLod: -1,
		wear: 0,
		cast: new Float32Array(4),
		castA: 0,
		ground: 0,
		head: new Float32Array(12),
		headR: 0,
		caps: new Float32Array(CAPSULES * CAPSULE_FLOATS),
		key: new Float32Array(3),
		shade: 0,
		trousers: false,
		heat: 0,
		rig: kept,
		tilt: 0,
		made: 0,
	};
	r.made += 1;
	r.st = st;
	r.tilt = tilt;
	r.body = body;
	r.look = look;
	r.b = b;
	r.params.set(p.params);
	r.twists.set(p.twists);
	r.mk.set(mk);
	const { rt, dn } = b.frame;
	const tw = rig.toward;
	r.see.set([rt.f, rt.s, rt.u, dn.f, dn.s, dn.u, tw.f, tw.s, tw.u]);
	r.raised = meshRaised(rig.posed);
	// What he wears (see meshBody.ts wearOf): in an official's or a
	// coach's clothes made as cloth, or his street clothes, all of him as it
	// was made under them.
	r.wear = wearOf(look);
	const cloth = inOwnCloth(r.wear);
	// (In trousers, his legs as they hang: see meshBody.ts hangTrousers.)
	r.trousers = look.outfit?.trousers === true && !cloth;
	// (His shoes as cut: see meshBody.ts ShoeShape.)
	r.local = meshLocals(
		cloth ? HEM_TODAY : hem,
		cloth ? 1 : shortsFlareFor(hem),
		r.trousers,
		shoeShapeOf(look.gear?.cut),
		cloth,
	);
	r.sheet = p.sheet?.big;
	r.art = p.art;
	r.print = p.print;
	r.shoe = p.shoe;
	r.marks = p.marks;
	r.masses = t?.n ?? 0;
	r.ball = t?.ball ?? 0;
	if (t && t.n > 0) {
		tableOf(r).set(t.table);
		r.box = {
			x0: Math.floor(t.x0 - t.margin),
			y0: Math.floor(t.y0 - t.margin),
			x1: Math.ceil(t.x1 + t.margin),
			y1: Math.ceil(t.y1 + t.margin),
		};
	} else {
		r.box = { x0: 0, y0: 0, x1: -1, y1: -1 };
	}
	r.depth = b.headDepth;
	// (As big as he is to look at: see resolution.ts seenPx.)
	const tall = seenPx(b.k * body.H);
	r.own = lodFor(tall, r.own);
	r.lod = r.own;
	r.castLod = lodFor(tall / CAST_SHEET, r.castLod, CAST_TALL);
	r.shade = shadeAt(tall);
	if (r.shade > 0) {
		placeCapsules(
			// (In trousers made as cloth, too, no hem of his shorts.)
			capsulesOf(meshData()!, r.local, r.trousers || cloth),
			rig.posed,
			body.H,
			headRadius(body, look),
			r.caps,
		);
	}
	// What he is lit by, where his head is (see lamps.ts).
	const top = rig.posed[HEAD_BONE]?.fr.h;
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const out = (f: number, side: number) =>
		[f * c + side * s, f * s - side * c] as const;
	const [hx, hy] = out(top?.f ?? 0, top?.s ?? 0);
	litBy(
		lamps,
		{ x: st.x + hx, y: st.y + hy, z: st.z + (top?.u ?? body.H * 0.9) },
		[...out(tw.f, tw.s), tw.u],
		[...out(rt.f, rt.s), rt.u],
		r.lit,
	);
	keyWay([tw.f, tw.s, tw.u], [rt.f, rt.s, rt.u], [0, 0, 1], r.key, r.lit);
	// (His face has one only where they are wanted: see look.ts `head3d`.)
	r.headR = 0;
	// (In a cap, only if his head with depth has it on - see capGeo.ts.)
	const deep = deepNow(look);
	if (deep && headWithDepth(look)) {
		headPose(kept.bones.neck, body.headR, r.head, deep.size);
		r.headR = body.headR * b.k * (deep.size?.k ?? 1);
	}
	const fit = meshData()?.cloth;
	r.cloth =
		fit && r.wear === 1
			? clothOn(
					fit,
					rig.posed,
					body.H,
					st,
					now,
					Math.min(1.15, (hemOf(look) / HEM_TODAY) ** 2),
					r.cloth,
				)
			: undefined;
	// His pieces as posed, a row of numbers (see BONE): `bones`, on the card
	// with the rest of the men's (see menRows).
	rowOf(r, meshTurns(rig.posed, body.H), rig.posed);
	return r;
};
// Not made ready again this frame (see scene.ts readied), but looking round:
// his head and his neck under it only, on the body he has.
const HEAD_LEAST = 0.15;
const TILT_LEAST = 0.015;
// (Whether it was - and his numbers as kept, if any, with it.)
export const headTurned = (
	r: ManReady,
	st: PlayerState,
	next?: ManNumbers,
): boolean => {
	const { look, body, b, rig } = r;
	const deep = deepNow(look);
	const tilt = r.face?.up ?? 0;
	if (
		!deep ||
		r.headR <= 0 ||
		(Math.abs((st.look ?? 0) - (r.st.look ?? 0)) <= HEAD_LEAST &&
			Math.abs(tilt - r.tilt) <= TILT_LEAST)
	) {
		return false;
	}
	const { bones } = rig;
	headPose(
		turnNeck(
			bones,
			b.sk,
			body.H,
			body.headR,
			neckLook(st),
			bowOf(b.q, body),
			tilt,
		),
		body.headR,
		r.head,
		deep.size,
	);
	const { posed } = bones;
	rowOf(
		r,
		meshTurns(posed, body.H, NECK_FROM, HEAD_BONE + 1),
		posed,
		NECK_FROM,
		HEAD_BONE + 1,
	);
	if (next) {
		next.head.set(r.head);
		const a = NECK_FROM * BONE * 4;
		next.bones.set(rowsOf.get(r)!.subarray(a, (HEAD_BONE + 1) * BONE * 4), a);
	}
	return true;
};
// (Each man's row, filled as he is made ready: see menRows.)
const rowsOf = new WeakMap<ManReady, Float32Array>();
const rowOf = (
	r: ManReady,
	dq: Float64Array,
	posed: ReturnType<typeof meshRig>["posed"],
	// (These of his pieces only.)
	from = 0,
	to = B,
) => {
	let o = rowsOf.get(r);
	if (!o) {
		o = new Float32Array(B * BONE * 4);
		rowsOf.set(r, o);
	}
	for (let i = from; i < to; i++) {
		const t = i * BONE * 4;
		for (let k = 0; k < 8; k++) {
			o[t + k] = dq[i * 8 + k]!;
		}
		// (Each number into its place, not a little array of four set in:
		// four of those for every piece of every man, every frame.)
		const { fr, ax, rad } = posed[i]!;
		o[t + 8] = fr.h.f;
		o[t + 9] = fr.h.s;
		o[t + 10] = fr.h.u;
		o[t + 11] = ax;
		o[t + 12] = fr.a.f;
		o[t + 13] = fr.a.s;
		o[t + 14] = fr.a.u;
		o[t + 15] = rad;
		o[t + 16] = fr.f.f;
		o[t + 17] = fr.f.s;
		o[t + 18] = fr.f.u;
		o[t + 19] = 0;
		o[t + 20] = fr.s.f;
		o[t + 21] = fr.s.s;
		o[t + 22] = fr.s.u;
		o[t + 23] = 0;
	}
};

// HIS BODY'S NUMBERS KEPT, as he is made ready at one moment and at the next,
// and him shown between the two (see poseBeat.ts): how each of his pieces
// lies, his head, his cloth, his parts as rods, his hands' masses.
export type ManNumbers = {
	bones: Float32Array;
	head: Float32Array;
	caps: Float32Array;
	key: Float32Array;
	raised: [number, number];
	cloth?: Float32Array;
	masses: number;
	table?: Float32Array;
	box: ManReady["box"];
};
const kept = (from: Float32Array, into: Float32Array | undefined) => {
	const to =
		into?.length === from.length ? into : new Float32Array(from.length);
	to.set(from);
	return to;
};
const NO_TABLE = new Float32Array(0);
const tableOf = (r: ManReady) => {
	if (r.table === NO_TABLE) {
		r.table = new Float32Array(MASS_TABLE.w * MASS_TABLE.h * 4);
	}
	return r.table;
};
export const numbersOf = (
	r: ManReady,
	into: ManNumbers | undefined,
): ManNumbers => ({
	bones: kept(rowsOf.get(r)!, into?.bones),
	head: kept(r.head, into?.head),
	caps: kept(r.caps, into?.caps),
	key: kept(r.key, into?.key),
	raised: r.raised,
	...(r.cloth ? { cloth: kept(r.cloth.on, into?.cloth) } : {}),
	masses: r.masses,
	...(r.masses > 0 ? { table: kept(r.table, into?.table) } : {}),
	box: r.box,
});
// (How far the piece of him that got the furthest went from the one to the
// other, ft.)
export const wentFrom = (a: ManNumbers, b: ManNumbers): number => {
	let most = 0;
	for (let t = 8; t < B * BONE * 4; t += BONE * 4) {
		const x = b.bones[t]! - a.bones[t]!;
		const y = b.bones[t + 1]! - a.bones[t + 1]!;
		const z = b.bones[t + 2]! - a.bones[t + 2]!;
		most = Math.max(most, x * x + y * y + z * z);
	}
	return Math.sqrt(most);
};
const mix = (
	to: Float32Array,
	a: Float32Array,
	b: Float32Array,
	k: number,
	n = to.length,
) => {
	for (let i = 0; i < n; i++) {
		to[i] = a[i]! + (b[i]! - a[i]!) * k;
	}
};
// (Which way each of his pieces lies, a turn: the short way round from the
// one to the other, and a whole turn still.)
const mixBones = (
	to: Float32Array,
	a: Float32Array,
	b: Float32Array,
	k: number,
) => {
	const on = 1 - k;
	for (let t = 0; t < B * BONE * 4; t += BONE * 4) {
		const dot =
			a[t]! * b[t]! +
			a[t + 1]! * b[t + 1]! +
			a[t + 2]! * b[t + 2]! +
			a[t + 3]! * b[t + 3]!;
		const s = dot < 0 ? -k : k;
		const r0 = a[t]! * on + b[t]! * s;
		const r1 = a[t + 1]! * on + b[t + 1]! * s;
		const r2 = a[t + 2]! * on + b[t + 2]! * s;
		const r3 = a[t + 3]! * on + b[t + 3]! * s;
		const l = 1 / Math.sqrt(r0 * r0 + r1 * r1 + r2 * r2 + r3 * r3 || 1);
		to[t] = r0 * l;
		to[t + 1] = r1 * l;
		to[t + 2] = r2 * l;
		to[t + 3] = r3 * l;
		for (let e = t + 4; e < t + 8; e++) {
			to[e] = (a[e]! * on + b[e]! * s) * l;
		}
		for (let e = t + 8; e < t + 12; e++) {
			to[e] = a[e]! + (b[e]! - a[e]!) * k;
		}
		// (His axes. The last of each row of four, his stretch round or none, is
		// no part of its turn.)
		for (let e = t + 12; e < t + 24; e += 4) {
			const x = a[e]! + (b[e]! - a[e]!) * k;
			const y = a[e + 1]! + (b[e + 1]! - a[e + 1]!) * k;
			const z = a[e + 2]! + (b[e + 2]! - a[e + 2]!) * k;
			const w = 1 / (Math.sqrt(x * x + y * y + z * z) || 1);
			to[e] = x * w;
			to[e + 1] = y * w;
			to[e + 2] = z * w;
			to[e + 3] = a[e + 3]! + (b[e + 3]! - a[e + 3]!) * k;
		}
	}
};
// His numbers put `k` of the way from `a` to `b` (1: there). His hands' masses
// are where they are on the picture: moved on with it since each was made
// (`shiftA`, `shiftB`: px).
const SAME_MASS = [8, 9, 10, 11, 12] as const;
export const numbersBetween = (
	r: ManReady,
	a: ManNumbers,
	b: ManNumbers,
	k: number,
	shiftA: readonly [number, number] = [0, 0],
	shiftB: readonly [number, number] = [0, 0],
) => {
	mixBones(rowsOf.get(r)!, a.bones, b.bones, k);
	mix(r.head, a.head, b.head, k);
	mix(r.caps, a.caps, b.caps, k);
	mix(r.key, a.key, b.key, k);
	r.raised = [
		a.raised[0] + (b.raised[0] - a.raised[0]) * k,
		a.raised[1] + (b.raised[1] - a.raised[1]) * k,
	];
	if (r.cloth && b.cloth) {
		mix(r.cloth.on, a.cloth ?? b.cloth, b.cloth, k);
	}
	if (!b.table) {
		return;
	}
	const row = MASS_TABLE.w * 4;
	let from = a.table && a.masses === b.masses ? a.table : b.table;
	// (The same things in his hands at both, or as they are at the next.)
	for (let i = 0; i < b.masses && from !== b.table; i++) {
		for (const e of SAME_MASS) {
			if (e !== 8 && from[i * row + e] !== b.table[i * row + e]) {
				from = b.table;
				break;
			}
		}
	}
	const own = from === b.table;
	tableOf(r);
	if (own && k >= 1) {
		r.table.set(b.table);
		r.box = b.box;
		return;
	}
	const sa = own ? shiftB : shiftA;
	r.table.set(b.table);
	mix(r.table, from, b.table, k, b.masses * row);
	const dx = sa[0] * (1 - k) + shiftB[0] * k;
	const dy = sa[1] * (1 - k) + shiftB[1] * k;
	for (let i = 0; i < b.masses; i++) {
		const t = i * row;
		r.table[t]! += dx;
		r.table[t + 1]! += dy;
		r.table[t + 13]! += dx;
		r.table[t + 14]! += dy;
		r.table[t + 15]! += dx;
		r.table[t + 16]! += dy;
	}
	const at = own ? b.box : a.box;
	r.box = {
		x0: Math.floor(at.x0 + (b.box.x0 - at.x0) * k + dx),
		y0: Math.floor(at.y0 + (b.box.y0 - at.y0) * k + dy),
		x1: Math.ceil(at.x1 + (b.box.x1 - at.x1) * k + dx),
		y1: Math.ceil(at.y1 + (b.box.y1 - at.y1) * k + dy),
	};
};

// All the men's numbers onto the card, each man a row (and a block of what
// is his alone of his paint, and a layer of his masses' table), set on him.
// The rows are in the order that has as many as can be drawn at once one
// after another (see runsOf): by what they wear (see meshBody.ts WEAR),
// those casting shadows before those casting none - sat down, at the table,
// in a room, more than a third of them - and by how coarse those are; then,
// for their edges, by the length of their shorts (each its own points) and
// how coarse they are themselves; the nearest first among those the same.
// Given back in that order.
export const rowOrder = (men: readonly ManReady[]): ManReady[] => {
	const turn = new Map<Float32Array, number>();
	for (const { local } of men) {
		turn.set(local, turn.get(local) ?? turn.size);
	}
	return [...men].sort(
		(a, b) =>
			a.wear - b.wear ||
			Number(b.castA > 0) - Number(a.castA > 0) ||
			(a.castA > 0 ? a.castLod - b.castLod : 0) ||
			turn.get(a.local)! - turn.get(b.local)! ||
			a.lod - b.lod,
	);
};
// Those one after another that go together, as [from, to).
export const runsOf = (
	men: readonly ManReady[],
	together: (a: ManReady, b: ManReady) => boolean,
): [number, number][] => {
	const runs: [number, number][] = [];
	for (let i = 0; i < men.length; i++) {
		if (i > 0 && together(men[i - 1]!, men[i]!)) {
			runs.at(-1)![1] = i + 1;
		} else {
			runs.push([i, i + 1]);
		}
	}
	return runs;
};
// (`send`: false, under test - see bench.ts - their numbers not sent to the
// card this frame, the last frame's drawn.)
export const menRows = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	men: readonly ManReady[],
	send = true,
): ManReady[] => {
	const n = Math.min(ROWS, men.length);
	// (A player's street clothes onto the card the first time a man is in
	// them, and his coarser bodies in them a little at a time.)
	for (let i = 0; i < n; i++) {
		streetReady(gl, g, men[i]!.wear);
	}
	streetSoon(gl, g);
	// (And what each is painted from onto the card the first time, here -
	// ahead of the picture, not in the middle of it: see bowlGl.ts paint.)
	g.sheetFrame += 1;
	for (let i = 0; i < n; i++) {
		picturesSent(gl, g, men[i]!);
	}
	const next = g.lettered.shift();
	if (next) {
		sheetOn(gl, g, next);
	}
	// (None kept whole at all at a step that reads none whole: the lean
	// step - see detail.ts.)
	sheetsLetGo(gl, g, detailNow().lettering === 0);
	const order = rowOrder(men.slice(0, n));
	for (const [row, man] of order.entries()) {
		man.row = row;
	}
	for (let i = n; i < men.length; i++) {
		men[i]!.row = -1;
	}
	if (n === 0 || !send) {
		return order;
	}
	// (Those with hands to draw - see drawAllHands: their masses sent, a layer
	// each, and only theirs. A game in the cloud, 2026-12-01: two or
	// three men of 39, and every layer up to the last of them sent - 9 to 32
	// of them, up to 1.1 MB a frame, most of all that went to the card.)
	massed.length = 0;
	for (let i = 0; i < n; i++) {
		const man = men[i]!;
		const k = man.row;
		const o = k * ROW_W * 4;
		const bones = rowsOf.get(man);
		if (bones) {
			g.rows.set(bones, o);
		}
		const { body, raised, cast } = man;
		const own = o + B * BONE * 4;
		g.rows.set(man.here, own);
		g.rows[own + 4] = body.H;
		g.rows[own + 5] = raised[0];
		g.rows[own + 6] = raised[1];
		g.rows[own + 7] = man.castA;
		g.rows.set(cast, own + 8);
		g.rows[own + 12] = man.ground;
		g.rows[own + 13] = man.shade;
		// (Trousers, 1; or how much he is in his cloth, under 0: asCloth.)
		g.rows[own + 14] = man.trousers ? 1 : -(man.cloth?.much ?? 0);
		g.rows[own + 15] = man.heat;
		g.rows.set(man.key, own + 16);
		g.rows[own + 19] = man.wear;
		if (man.shade > 0) {
			g.rows.set(man.caps, own + OWN * 4);
		}
		if (man.cloth) {
			g.rows.set(man.cloth.on, o + CLOTH_AT * 4);
		}
		for (let j = 0; j < FLAT_OF.length; j++) {
			const at = FLAT_OF[j]!;
			for (let c = 0; c < 3; c++) {
				g.rows[o + (FLAT_AT + j) * 4 + c] =
					(man.params[at + c]! / 255) * FLAT_LIT * g.tint[c]!;
			}
		}
		ownPut(g, k, man);
		ownRowPut(g, k, man, own, man.shade > 0);
		if (man.masses > 0) {
			man.layer = massed.length;
			massed.push(man);
		}
	}
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	gl.texSubImage2D(gl.TEXTURE_2D, 0, 0, 0, ROW_W, n, gl.RGBA, gl.FLOAT, g.rows);
	gl.bindBuffer(gl.UNIFORM_BUFFER, g.own);
	gl.bufferSubData(gl.UNIFORM_BUFFER, 0, g.ownF, 0, (n * g.ownStep) / 4);
	gl.bindBuffer(gl.UNIFORM_BUFFER, null);
	if (massed.length > 0) {
		tablesFor(gl, g, massed.length);
		for (const man of massed) {
			gl.texSubImage3D(
				gl.TEXTURE_2D_ARRAY,
				0,
				0,
				0,
				man.layer,
				MASS_TABLE.w,
				MASS_TABLE.h,
				1,
				gl.RGBA,
				gl.FLOAT,
				man.table,
			);
		}
	}
	return order;
};
const massed: ManReady[] = [];
// ROOM ON THE CARD FOR SO MANY MEN'S MASSES: two or three of those in a
// game's picture have hands to draw, whoever has the ball. (Room for every
// man there may be, on the card and again on the page, was 5 MB of a phone's
// - 2026-12-23.)
const TABLES_LEAST = 4;
const tablesFor = (gl: WebGL2RenderingContext, g: MenGl, n: number) => {
	gl.activeTexture(gl.TEXTURE0 + TABLES_UNIT);
	g.active = TABLES_UNIT;
	if (g.tables && n <= g.tableRoom) {
		gl.bindTexture(gl.TEXTURE_2D_ARRAY, g.tables);
		return;
	}
	gl.deleteTexture(g.tables ?? null);
	g.tables = gl.createTexture();
	g.tableRoom = Math.max(TABLES_LEAST, 2 ** Math.ceil(Math.log2(n)));
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, g.tables);
	for (const at of [gl.TEXTURE_MIN_FILTER, gl.TEXTURE_MAG_FILTER]) {
		gl.texParameteri(gl.TEXTURE_2D_ARRAY, at, gl.NEAREST);
	}
	for (const way of [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T]) {
		gl.texParameteri(gl.TEXTURE_2D_ARRAY, way, gl.CLAMP_TO_EDGE);
	}
	gl.texStorage3D(
		gl.TEXTURE_2D_ARRAY,
		1,
		gl.RGBA32F,
		MASS_TABLE.w,
		MASS_TABLE.h,
		g.tableRoom,
	);
};
// The same of his row, his own and his parts as rods (from `own`, in it),
// in his block too: see OWN_MORE.
const ownRowPut = (
	g: MenGl,
	k: number,
	man: ManReady,
	own: number,
	caps: boolean,
) => {
	const base = k * g.ownStep;
	for (let i = 0; i < (caps ? 2 : 1); i++) {
		const from = i === 0 ? own : own + OWN * 4;
		const n = i === 0 ? OWN : CAPSULES * 2;
		const o = g.ownAt[i === 0 ? "uMe" : "uCaps"];
		if (!o) {
			continue;
		}
		const at = (base + o.at) / 4;
		const step = o.step / 4;
		for (let e = 0; e < n; e++) {
			for (let c = 0; c < 4; c++) {
				g.ownF[at + e * step + c] = g.rows[from + e * 4 + c]!;
			}
		}
	}
	const who = g.ownAt.uWho;
	if (who) {
		const at = (base + who.at) / 4;
		g.ownF[at] = k;
		g.ownF[at + 1] = caps && LOOK.shade && !g.unshaded ? 1 : 0;
		// (How far his points stand out, and his reflection's: see LOD_SWELL.)
		g.ownF[at + 2] = g.full ? 0 : swellOf(man.lod);
		g.ownF[at + 3] = g.full ? 0 : swellOf(man.castLod);
	}
};
// His block of what is his alone of his paint (see OWN_PAINT): the `k`th. As it
// was, if he is who was in it and has not been made ready again since - on a
// phone, every other frame.
type OwnHas = {
	man?: ManReady;
	made: number;
	face: unknown;
	coarse: boolean;
};
const ownPut = (g: MenGl, k: number, man: ManReady) => {
	const { look } = man;
	const tex = look.faceTex ?? look.head?.tex;
	// (His lettering read from the coarse part of his sheet on the card, if
	// that is all that is wanted of it - see SHEET_COARSE.)
	const lod = man.params[SHEET_LOD_AT]!;
	const coarse =
		!!man.sheet && !(sheetWhole(lod) && g.sheets.look(man.sheet)?.fine);
	const has = (g.ownHas[k] ??= { made: 0, face: undefined, coarse: false });
	if (
		has.man === man &&
		has.made === man.made &&
		has.face === tex &&
		has.coarse === coarse
	) {
		return;
	}
	has.man = man;
	has.made = man.made;
	has.face = tex;
	has.coarse = coarse;
	const f = g.ownF;
	const base = k * g.ownStep;
	const put = (name: string, src: ArrayLike<number>, w = 4) => {
		const o = g.ownAt[name];
		if (!o) {
			return;
		}
		const at = (base + o.at) / 4;
		const step = o.step / 4;
		const n = Math.floor(src.length / w);
		for (let e = 0; e < n; e++) {
			for (let c = 0; c < w; c++) {
				f[at + e * step + c] = src[e * w + c]!;
			}
		}
	};
	put("uP", man.params);
	if (coarse) {
		const o = g.ownAt.uP;
		if (o) {
			const e = Math.floor(SHEET_LOD_AT / 4);
			f[(base + o.at + e * o.step) / 4 + (SHEET_LOD_AT % 4)] = Math.max(
				0,
				lod - SHEET_COARSE,
			);
		}
	}
	put("uT", man.twists, 3);
	put("uMK", man.mk);
	const face = meshFaceOf(look, tex !== undefined);
	put("uTex0", face.tex0);
	put("uTex1", face.tex1);
	put("uHair", face.hair);
	put(
		"uOpt",
		inStaffWear(man.wear)
			? staffOpt(look)
			: inStreetWear(man.wear)
				? streetOpt(look)
				: man.wear === 1
					? KIT_CLOTH_OPT
					: man.wear === OWN_WEAR
						? OWN_KIT_OPT
						: face.opt,
	);
	put("uSee", man.see, 3);
	put("uLamps", man.lit);
	const masses = g.ownAt.uN;
	if (masses) {
		g.ownI[(base + masses.at) / 4] = man.masses;
	}
};

// Before the men: the camera, the same for all of them.
export const menCamera = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	m: Float32Array,
) => {
	shineReady(gl, g);
	for (const pr of [g.plain, g.prog, ...(g.shine ? [g.shine] : [])]) {
		gl.useProgram(pr.p);
		gl.uniformMatrix4fv(pr.u("uView"), false, m);
	}
};
// His reflection's program, once the card has made it: told what never
// changes, the first time (as menOnto tells the others).
const shineReady = (gl: WebGL2RenderingContext, g: MenGl) => {
	if (g.lean.shine) {
		return;
	}
	const pr = g.shineSoon();
	if (!pr) {
		return;
	}
	if (!told(gl, g, pr, true)) {
		g.shineSoon = () => null;
		return;
	}
	gl.uniform1i(pr.u("uShade"), 0);
	g.lean.shine = pr;
	if (g.prog === g.lean.prog) {
		g.shine = pr;
	}
};
// (What never changes told a program that draws him, once: false, no
// block of his own in it - see OWN_PAINT - where there should be.)
const told = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	pr: Prog,
	owns: boolean,
): boolean => {
	if (owns) {
		const k = gl.getUniformBlockIndex(pr.p, "Own");
		if (k === gl.INVALID_INDEX) {
			return false;
		}
		gl.uniformBlockBinding(pr.p, k, 0);
	}
	gl.useProgram(pr.p);
	gl.uniform4fv(pr.u("uRest"), new Float32Array(MESH_REST));
	clothTold(gl, pr, meshData()?.cloth);
	for (const [name, unit] of Object.entries(UNITS)) {
		gl.uniform1i(pr.u(name), unit);
	}
	gl.uniform3f(pr.u("uTint"), g.tint[0], g.tint[1], g.tint[2]);
	return true;
};

// UNDER A TEST OF THE CARD (see bench.ts), the men drawn the old way - one
// program for each way he is drawn, all of each point worked out each time
// (see menVert) - or (`old` false) as they are. Its programs made as the
// test starts (`soon`), drawn with once they are ready.
export const menWork = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	old: boolean,
	soon: boolean,
) => {
	if ((old || soon) && !g.old) {
		const vert = menVert("old");
		g.old = {
			soon: [
				compileSoon(gl, vert, owned(menFrag(false, true)), LOCS),
				compileSoon(gl, vert, plainFrag(true), LOCS),
				compileSoon(gl, vert, owned(menFrag(true, true)), LOCS),
			],
		};
	}
	const was = g.old;
	if (was && was.made === undefined) {
		const [prog, plain, shine] = was.soon.map((made) => made());
		if (prog === null || plain === null || shine === null) {
			was.made = null;
		} else if (prog && plain && shine) {
			was.made =
				told(gl, g, prog, true) &&
				told(gl, g, plain, false) &&
				told(gl, g, shine, true)
					? { prog, plain, shine }
					: null;
			if (was.made) {
				gl.useProgram(shine.p);
				gl.uniform1i(shine.u("uShade"), 0);
			}
		}
	}
	const works = (old && was?.made) || g.lean;
	if (g.prog === works.prog) {
		return;
	}
	g.prog = works.prog;
	g.plain = works.plain;
	g.shine = works.shine;
	// (Told the light where they are as the others were, and their own
	// shade told again: see drawMan.)
	for (const pr of [works.prog, ...(works.shine ? [works.shine] : [])]) {
		gl.useProgram(pr.p);
		gl.uniform3f(pr.u("uTint"), g.tint[0], g.tint[1], g.tint[2]);
	}
	g.shade = -1;
};

// HIS LETTERING ON THE CARD. Laid out big - sharp on a man filling the
// phone's screen (see sculpt.ts SHEET_BIG) - and read at the size he is on
// the picture: a man 70 to 130 pixels tall, as most are, at an eighth of
// it across or less (see sculptGl.ts SHEET1). So it is kept on the card
// from a quarter of it across down (SHEET_COARSE sizes in), the very
// pixels the card made of it, and all of it only while a man is big
// enough on the picture to be read finer than that - and let go of again
// once none has been for a while (sheetKept draws). (Alex's iPhone,
// 2026-12-05: forty-odd sheets, all of each kept, 50 to 60 MB on the
// card - and the page's memory cleared through all of it, ten times every
// ten seconds, once that and the game staged was more than the phone
// would let it keep.)
export const SHEET_COARSE = 2;
const SHEET_FINE_KEPT = 3600;
// (On a phone, only as long as his head's close-up parts are - see
// heads3d.ts CLOSE_KEPT: ten seconds. A scene off the court goes round its
// shots in a minute, and kept a minute every man it is ever in close on had
// all of his there for good, 9 MB of them on the bus.)
const SHEET_FINE_KEPT_PHONE = 600;
const sheetKept = () =>
	coarseHere() ? SHEET_FINE_KEPT_PHONE : SHEET_FINE_KEPT;
// (Whether a man read `lod` times shrunk is read from all of his sheet -
// at a lower step of detail, only a man nearer still: see detail.ts.)
const sheetWhole = (lod: number) =>
	Math.floor(lod) < Math.min(SHEET_COARSE, detailNow().lettering);
type SheetOnCard = {
	coarse: WebGLTexture;
	fine?: { tex: WebGLTexture; seen: number };
};
// A sheet onto the card at its full size, made smaller and smaller (each
// the first time it is wanted so).
const sheetFull = (gl: WebGL2RenderingContext, g: MenGl, pixels: PicCanvas) => {
	const t = tex(gl, g, UNITS.uSheet, gl.LINEAR);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
	gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pixels);
	gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
	gl.generateMipmap(gl.TEXTURE_2D);
	return t;
};
// The sizes of `full` (w x h at its first) from SHEET_COARSE down, copied
// on the card as they are into a picture of their own: those very pixels.
const sheetCoarse = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	full: WebGLTexture,
	w: number,
	h: number,
) => {
	const t = tex(gl, g, UNITS.uSheet, gl.LINEAR);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
	const fb = gl.createFramebuffer();
	readFrom(gl, fb, () => {
		for (let l = SHEET_COARSE; ; l++) {
			const lw = Math.max(1, w >> l);
			const lh = Math.max(1, h >> l);
			gl.framebufferTexture2D(
				gl.READ_FRAMEBUFFER,
				gl.COLOR_ATTACHMENT0,
				gl.TEXTURE_2D,
				full,
				l,
			);
			gl.copyTexImage2D(
				gl.TEXTURE_2D,
				l - SHEET_COARSE,
				gl.RGBA,
				0,
				0,
				lw,
				lh,
				0,
			);
			if (lw === 1 && lh === 1) {
				break;
			}
		}
	});
	gl.deleteFramebuffer(fb);
	return t;
};
// His sheet on the card, read `lod` times shrunk (Infinity: however it is
// already) - all of it put there first if that is finer than it has.
const sheetOn = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	sheet: PicCanvas,
	lod = Number.POSITIVE_INFINITY,
): SheetOnCard | undefined => {
	let on = g.sheets.get(gl, sheet);
	const fine = sheetWhole(lod);
	if (on && (!fine || on.fine)) {
		if (fine) {
			on.fine!.seen = g.sheetFrame;
		}
		return on;
	}
	const pixels = sheetPixels(sheet);
	if (!pixels) {
		return on;
	}
	const full = sheetFull(gl, g, pixels);
	if (!on) {
		const made: SheetOnCard = {
			coarse: sheetCoarse(gl, g, full, pixels.width, pixels.height),
		};
		on = g.sheets.put(gl, sheet, made, () => {
			gl.deleteTexture(made.coarse);
			if (made.fine) {
				gl.deleteTexture(made.fine.tex);
				g.fineSheets.delete(made);
			}
		});
	}
	if (fine) {
		on.fine = { tex: full, seen: g.sheetFrame };
	} else {
		gl.deleteTexture(full);
		g.bound = g.bound.map((b) => (b === full ? null : b));
	}
	// (The page's pixels let go of: laid out again if all of it is wanted
	// again - see sculpt.ts sheetPixels.)
	sheetUploaded(sheet);
	return on;
};
// HIS LETTERING READY BEFORE HE IS IN THE PICTURE: his name and number laid
// out, and on the card with the next frame or so. The first time he is drawn,
// that was in the frame itself, some 20 ms of a phone's thread a man - and a
// cut to where both teams' other units are on, ten of them at once, the
// picture stopped for a quarter of a second (Alex's iPhone, 12-24). (Said back:
// whether there was anything of it to do.)
export const lettersAhead = (g: MenGl, look: Look, body: Body): boolean => {
	const sheet = sheetAhead(look, body);
	if (!sheet || g.sheets.has(sheet) || g.lettered.includes(sheet)) {
		return false;
	}
	g.lettered.push(sheet);
	return true;
};
// (The picture drawMan binds: all of it, if he is read finer than the
// coarse part has.)
const sheetTex = (on: SheetOnCard | undefined, lod: number) =>
	on && (sheetWhole(lod) && on.fine ? on.fine.tex : on.coarse);
// Sheets all of them kept for a man near, none near a while: back to the
// coarse part only. (`all`: every one, now - see menFineLetGo.)
const sheetsLetGo = (gl: WebGL2RenderingContext, g: MenGl, all = false) => {
	let n = 0;
	const kept = all ? 0 : sheetKept();
	for (const on of g.fineSheets) {
		if (on.fine && (all || g.sheetFrame - on.fine.seen > kept)) {
			gl.deleteTexture(on.fine.tex);
			const gone = on.fine.tex;
			g.bound = g.bound.map((b) => (b === gone ? null : b));
			on.fine = undefined;
			g.fineSheets.delete(on);
			n += 1;
		}
	}
	return n;
};
// EVERY SHEET KEPT WHOLE FOR A CLOSE LOOK, LET GO OF AT ONCE: those the
// lead-in's close-ups and headshots wanted (see Court3D.tsx fineAfterShow),
// not kept a minute and more into the game - twenty-odd MB on the card
// just as the rest of the game is staged, enough on Alex's iPhone
// (2026-12-06) to have it clearing through all of the page's memory ten
// times every ten seconds. Laid out again for the next man in close.
// (How many.)
export const menFineLetGo = (gl: WebGL2RenderingContext, g: MenGl) =>
	sheetsLetGo(gl, g, true);
// (All of his pictures, as drawMan binds them.)
const picturesSent = (gl: WebGL2RenderingContext, g: MenGl, man: ManReady) => {
	const ft = man.look.faceTex ?? man.look.head?.tex;
	if (ft) {
		faceTex(gl, g, ft);
	}
	if (man.sheet) {
		const on = sheetOn(gl, g, man.sheet, man.params[SHEET_LOD_AT]!);
		if (on?.fine) {
			g.fineSheets.add(on);
		}
	}
	if (man.art) {
		artTex(gl, g, man.art);
	}
	if (man.print) {
		printTex(gl, g, man.print);
	}
	if (man.shoe) {
		shoeTex(gl, g, man.shoe);
	}
	if (man.marks) {
		shoeTex(gl, g, man.marks);
	}
};
const artTex = (gl: WebGL2RenderingContext, g: MenGl, art: KitArt) => {
	let t = g.arts.get(gl, art);
	if (!t) {
		const made = tex(gl, g, UNITS.uArt, gl.LINEAR);
		t = g.arts.put(gl, art, made, () => gl.deleteTexture(made));
		artTexImage(gl, art);
	}
	return t;
};
// (For what is drawn apart from him with marks on it too - his headband: on
// their unit, whatever has been on it or made active since.)
export const marksOn = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	marks: ShoeArt,
) => {
	menUnknown(g, true);
	bind(gl, g, UNITS.uMarks, shoeTex(gl, g, marks), g.blank);
};
const shoeTex = (gl: WebGL2RenderingContext, g: MenGl, shoe: ShoeArt) => {
	let t = g.shoes.get(gl, shoe);
	if (!t) {
		const made = tex(gl, g, UNITS.uShoe, gl.LINEAR);
		t = g.shoes.put(gl, shoe, made, () => gl.deleteTexture(made));
		shoeArtImage(gl, shoe);
	}
	return t;
};
const printTex = (gl: WebGL2RenderingContext, g: MenGl, print: PrintLevel) => {
	let t = g.prints.get(gl, print);
	if (!t) {
		const made = tex(gl, g, UNITS.uPrint, gl.NEAREST);
		t = g.prints.put(gl, print, made, () => gl.deleteTexture(made));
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
	}
	return t;
};
const faceTex = (gl: WebGL2RenderingContext, g: MenGl, ft: FaceTex) => {
	let t = g.faces.get(gl, ft);
	if (!t) {
		const feat = tex(gl, g, UNITS.uFeat, gl.NEAREST);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA8,
			ft.w,
			ft.h,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			new Uint8Array(ft.feat.buffer, ft.feat.byteOffset, ft.w * ft.h * 4),
		);
		const hair = tex(gl, g, UNITS.uHairA, gl.NEAREST);
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.R8,
			ft.w,
			ft.h,
			0,
			gl.RED,
			gl.UNSIGNED_BYTE,
			new Uint8Array(ft.hair.buffer, ft.hair.byteOffset, ft.w * ft.h),
		);
		t = g.faces.put(gl, ft, { feat, hair }, () => {
			gl.deleteTexture(feat);
			gl.deleteTexture(hair);
		});
	}
	return t;
};
function bind(
	gl: WebGL2RenderingContext,
	g: Known,
	unit: number,
	t: WebGLTexture | undefined,
	blank: WebGLTexture,
) {
	const want = t ?? blank;
	if (g.bound[unit] === want) {
		return;
	}
	if (g.active !== unit) {
		gl.activeTexture(gl.TEXTURE0 + unit);
		g.active = unit;
	}
	gl.bindTexture(gl.TEXTURE_2D, want);
	g.bound[unit] = want;
}

const EDGE = OUTLINE.map((c) => c / 255);

// The dark edge round each man (see VERT uMode 1), as many at once as are
// the same (`men`: in the order of their rows - see menRows).
export const drawEdges = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	men: readonly ManReady[],
	W: number,
	H: number,
) => {
	const { u } = g.plain;
	gl.useProgram(g.plain.p);
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	bind(gl, g, UNITS.uCloth, g.cloth, g.blank);
	gl.uniform1i(u("uMode"), 1);
	gl.uniform1i(u("uCast"), -1);
	gl.uniform1i(u("uOnce"), 0);
	gl.uniform2f(u("uPx"), 2 / W, 2 / H);
	gl.uniform4f(u("uInk"), EDGE[0]!, EDGE[1]!, EDGE[2]!, 1);
	for (const [from, to] of runsOf(
		men,
		(a, b) => a.local === b.local && a.wear === b.wear && a.lod === b.lod,
	)) {
		const { local, wear, lod } = men[from]!;
		const l = lodOf(g, wear, lod);
		gl.uniform1f(u("uSwell"), swellOf(lod));
		const type = vaoFor(gl, g, local, wear, l.at);
		gl.uniform1i(u("uFirst"), from);
		gl.drawElementsInstanced(gl.TRIANGLES, l.count, type, l.at, to - from);
	}
};
// The shadows the men cast (see VERT uMode 2), both of each man's, so dark
// (see menRows), as many at once as wear the same - `once`, each over each pixel once (see
// PLAIN_FRAG), the depth cleared first and tested not equal.
//
// AND THEIR REFLECTIONS IN THE FLOOR, `shine` strong, DRAWN PLAINLY, where
// they are not drawn in full (0: none): what a phone has room for (2026-12-23
// - from 12-22 it had none, and they stood on its floor as on paper). On the
// small soft sheet over the floor, faded out up him, a man in it is no more
// than the colors of what he has on: so he is those, each point of him one,
// none of what he is painted with read or lit - and drawn as a third shadow
// of his, half what those two cost, not a message more to the card.
//
// (All of them who wear the same in the shorts of one of them: how long
// each has his is a pixel on that sheet, and was half of the messages.)
export const drawCasts = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	men: readonly ManReady[],
	shine = 0,
) => {
	const { u } = g.plain;
	gl.useProgram(g.plain.p);
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	bind(gl, g, UNITS.uCloth, g.cloth, g.blank);
	gl.uniform1i(u("uMode"), 2);
	gl.uniform1i(u("uCast"), -1);
	gl.uniform1i(u("uOnce"), 1);
	gl.uniform1f(u("uShine"), shine);
	// (Not the old way, under a test: see menWork.)
	const each = shine > 0 && u("uShine") ? 3 : 2;
	for (const [from, to] of runsOf(
		men,
		(a, b) =>
			b.castA > 0 && a.wear === b.wear && castLod(g, a) === castLod(g, b),
	)) {
		const { wear, castA } = men[from]!;
		if (castA <= 0) {
			continue;
		}
		// (The same one's from frame to frame, while any of them has it.)
		let local = g.castIn.get(wear);
		if (!local || !men.some((m) => m.wear === wear && m.local === local)) {
			({ local } = men[from]!);
			g.castIn.set(wear, local);
		}
		const l = castLod(g, men[from]!);
		gl.uniform1f(u("uSwell"), swellOf(men[from]!.castLod));
		const type = vaoFor(gl, g, local, wear, l.at);
		gl.uniform1i(u("uFirst"), from);
		gl.drawElementsInstanced(
			gl.TRIANGLES,
			l.count,
			type,
			l.at,
			(to - from) * each,
		);
	}
};
// One shadow of one man (the `cast`th), where they can't be drawn a batch
// at once (each over each pixel once some other way).
export const drawCast = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	man: ManReady,
	cast: number,
) => {
	if (man.row < 0) {
		return;
	}
	const { u } = g.plain;
	gl.useProgram(g.plain.p);
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	bind(gl, g, UNITS.uCloth, g.cloth, g.blank);
	gl.uniform1i(u("uMode"), 2);
	gl.uniform1i(u("uCast"), cast);
	gl.uniform1i(u("uOnce"), 0);
	const l = castLod(g, man);
	gl.uniform1f(u("uSwell"), swellOf(man.castLod));
	const type = vaoFor(gl, g, man.local, man.wear, l.at);
	gl.uniform1i(u("uFirst"), man.row);
	gl.drawElements(gl.TRIANGLES, l.count, type, l.at);
};

// Him painted (see FRAG): before them, each drawn as himself (0) or his
// reflection in the floor (3, so strong); then each.
// The light where the men are, over the court's (see scene.ts Venue.tint):
// each of its colors so much of it.
const tinted = new WeakMap<MenGl, string>();
export const menTint = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	tint: readonly [number, number, number],
) => {
	const key = tint.join(",");
	if (tinted.get(g) === key || (!tinted.has(g) && key === "1,1,1")) {
		return;
	}
	tinted.set(g, key);
	g.tint = tint;
	for (const p of [g.prog, g.hands, ...(g.shine ? [g.shine] : [])]) {
		gl.useProgram(p.p);
		gl.uniform3f(p.u("uTint"), tint[0], tint[1], tint[2]);
	}
};
// (False: his reflection's program not made yet - none drawn.)
export const menPaint = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	mode: 0 | 3,
	shine = 0,
	plain = false,
): boolean => {
	const pr = mode === 3 ? g.shine : g.prog;
	if (!pr) {
		return false;
	}
	const { u } = pr;
	gl.useProgram(pr.p);
	gl.uniform1i(u("uMode"), mode);
	gl.uniform1i(u("uPlain"), plain ? 1 : 0);
	gl.uniform1i(u("uReal"), LOOK.light ? 1 : 0);
	gl.uniform1i(u("uCast"), -1);
	gl.uniform1f(u("uShine"), shine);
	bind(gl, g, UNITS.uM, g.blank, g.blank);
	// (Their numbers again, the bowl or the floor, say, having had the unit
	// since menRows: without them, nowhere to be seen.)
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	bind(gl, g, UNITS.uCloth, g.cloth, g.blank);
	return true;
};
// (`faint`: his reflection - see castLod. `cull`: whether the faces away
// from the camera are left out now - see drawMen. `asMade`: under a test of
// the card, his faces in the order they were made - see faceOrder.ts.)
export const drawMan = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	man: ManReady,
	faint = false,
	cull?: { on: boolean },
	same?: MenSame,
	asMade = false,
) => {
	if (man.row < 0) {
		return;
	}
	const { look } = man;
	const pr = faint ? g.shine : g.prog;
	if (!pr) {
		return;
	}
	const l = faint ? castLod(g, man) : lodOf(g, man.wear, man.lod);
	const made = faint || asMade ? l.shineAt : undefined;
	const at = made ?? l.at;
	const clothAt = made === undefined ? l.clothAt : made + l.clothAt - l.at;
	const type = vaoFor(gl, g, man.local, man.wear, at);
	gl.uniform1i(pr.u("uFirst"), man.row);
	gl.bindBufferRange(
		gl.UNIFORM_BUFFER,
		0,
		g.own,
		man.row * g.ownStep,
		g.ownSize,
	);
	if (same !== "pictures") {
		const ft = look.faceTex ?? look.head?.tex;
		const face = ft ? faceTex(gl, g, ft) : undefined;
		bind(
			gl,
			g,
			UNITS.uSheet,
			man.sheet &&
				sheetTex(g.sheets.look(man.sheet), man.params[SHEET_LOD_AT]!),
			g.blank,
		);
		bind(gl, g, UNITS.uArt, man.art && artTex(gl, g, man.art), g.blank);
		bind(gl, g, UNITS.uPrint, man.print && printTex(gl, g, man.print), g.blank);
		bind(gl, g, UNITS.uShoe, man.shoe && shoeTex(gl, g, man.shoe), g.blank);
		bind(gl, g, UNITS.uMarks, man.marks && shoeTex(gl, g, man.marks), g.blank);
		bind(gl, g, UNITS.uFeat, face?.feat, g.blank);
		bind(gl, g, UNITS.uHairA, face?.hair, g.blank);
	}
	// (His reflection's: never - see shineReady.)
	const shade = LOOK.shade && !g.unshaded && man.shade > 0 ? 1 : 0;
	if (!faint && g.shade !== shade) {
		gl.uniform1i(g.prog.u("uShade"), shade);
		g.shade = shade;
	}
	// His uniform's own faces from both sides (not his reflection's): cloth
	// has an inside, seen up a leg of his shorts or in at an armhole - and a
	// face of it the pose has turned over is still there, not a hole in his
	// jersey. (The rest of him, as each man is drawn: the faces toward the
	// camera only.)
	const cloth = faint || man.lod >= ONE_DRAW_LOD ? 0 : l.cloth;
	if (cull && !cull.on) {
		// (None left out after the man before's cloth: his own first.)
		if (cloth > 0) {
			gl.drawElements(gl.TRIANGLES, cloth, type, clothAt);
		}
		gl.enable(gl.CULL_FACE);
		cull.on = true;
		gl.drawElements(gl.TRIANGLES, l.count - cloth, type, at);
		return;
	}
	gl.drawElements(gl.TRIANGLES, l.count - cloth, type, at);
	if (cloth > 0) {
		gl.disable(gl.CULL_FACE);
		gl.drawElements(gl.TRIANGLES, cloth, type, clothAt);
		if (cull) {
			cull.on = false;
		} else {
			gl.enable(gl.CULL_FACE);
		}
	}
};

// ALL THEIR BODIES (as drawMan, each; the faces away from the camera left
// out to begin with, and maybe not at the end): those drawn from the same
// points (see arrayFor), with their own shade or not, in the same uniform,
// one after the other - and each one's cloth drawn last or first, whichever
// leaves the card as the man before left it. (What each of them is told
// the card, and how it is set, sent it only when it is another: on a
// phone's card each costs more than the faces it draws.)
const inTurn: ManReady[] = [];
const turnOf = new Map<unknown, number>();
// (Under a test of the card - see bench.ts - every man after the first
// drawn with the first's pictures, not told the card anew for each: what
// telling it costs. With the first's block of what he is painted by too,
// till where he stands was in it: see OWN_MORE.)
export type MenSame = "pictures";
export const drawMen = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	men: readonly ManReady[],
	same?: MenSame,
	asMade = false,
) => {
	inTurn.length = 0;
	turnOf.clear();
	const turn = (k: unknown) => {
		let n = turnOf.get(k);
		if (n === undefined) {
			n = turnOf.size;
			turnOf.set(k, n);
		}
		return n;
	};
	for (const man of men) {
		turn(man.local);
		turn(man.sheet);
		inTurn.push(man);
	}
	// (A sort keeps the order of those it finds the same.)
	inTurn.sort(
		(a, b) =>
			turnOf.get(a.local)! - turnOf.get(b.local)! ||
			(a.shade > 0 ? 1 : 0) - (b.shade > 0 ? 1 : 0) ||
			turnOf.get(a.sheet)! - turnOf.get(b.sheet)!,
	);
	const cull = { on: true };
	for (const [i, man] of inTurn.entries()) {
		drawMan(gl, g, man, false, cull, i > 0 ? same : undefined, asMade);
	}
	inTurn.length = 0;
	turnOf.clear();
};

// All their hands, and what is in them, over all of them (blended in at
// their soft edges). `W` x `H`: the picture.
export const drawAllHands = (
	gl: WebGL2RenderingContext,
	g: MenGl,
	men: readonly ManReady[],
	W: number,
	H: number,
) => {
	const { u } = g.hands;
	gl.useProgram(g.hands.p);
	gl.uniform2f(u("uSize"), W, H);
	gl.uniform1i(u("uReal"), LOOK.light ? 1 : 0);
	gl.uniform1i(u("uShade"), LOOK.light && LOOK.shade && !g.unshaded ? 1 : 0);
	bind(gl, g, UNITS.uBones, g.bones, g.blank);
	bind(gl, g, UNITS.uCloth, g.cloth, g.blank);
	// (AND EVERY OTHER PICTURE ITS PROGRAM KNOWS OF, read here or not: the card
	// refuses the whole draw while a unit of any of them holds another kind of
	// picture - whole numbers, say, left there by the heads drawn before
	// (headCasts.ts) - and the ball in his hands was drawn nowhere.)
	bind(gl, g, UNITS.uSheet, undefined, g.blank);
	bind(gl, g, UNITS.uArt, undefined, g.blank);
	bind(gl, g, UNITS.uShoe, undefined, g.blank);
	bind(gl, g, UNITS.uMarks, undefined, g.blank);
	gl.activeTexture(gl.TEXTURE0 + UNITS.uBallMap);
	const ball = ballMapOn(gl);
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, ball.tex);
	const leather = ballLeather();
	gl.uniform4f(
		u("uBallLeather"),
		leather[0],
		leather[1],
		leather[2],
		ball.ready ? 1 : 0,
	);
	const channel = ballChannel();
	gl.uniform3f(u("uBallChannel"), channel[0], channel[1], channel[2]);
	gl.activeTexture(gl.TEXTURE0 + TABLES_UNIT);
	g.active = TABLES_UNIT;
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, g.tables ?? null);
	for (const man of men) {
		const { box } = man;
		if (man.row < 0 || man.masses <= 0 || box.x1 < box.x0 || box.y1 < box.y0) {
			continue;
		}
		gl.bindBufferRange(
			gl.UNIFORM_BUFFER,
			0,
			g.own,
			man.row * g.ownStep,
			g.ownSize,
		);
		bind(gl, g, UNITS.uPrint, man.print && printTex(gl, g, man.print), g.blank);
		gl.uniform4f(u("uBox"), box.x0, box.y0, box.x1 + 1, box.y1 + 1);
		gl.uniform2f(u("uShift"), man.shift[0], man.shift[1]);
		gl.uniform1i(u("uMRow"), man.row);
		gl.uniform1i(u("uMTable"), man.layer);
		gl.drawArrays(gl.TRIANGLES, 0, 6);
	}
};
