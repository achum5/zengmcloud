import type { Camera } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import type { FaceTex } from "./faces.ts";
import type { Look } from "./dress.ts";
import { underJaw } from "./figure.ts";
import {
	GARB,
	inOwnCloth,
	inStaffWear,
	inStreetWear,
	streetIn,
	MESH_KINDS,
	MESH_LIGHTS,
	MESH_SS,
	meshData,
	meshPoints,
	shoeShapeOf,
	type Mesh,
	WEAR,
	wearOf,
} from "./meshBody.ts";
import { HAND_META } from "./handMesh.meta.ts";
import { LIT_GLSL } from "./lamps.ts";
import { LIGHTS, SKIN_GLSL, SKIN_REGION_GLSL, SWEAT } from "./skin.ts";
import type { Body } from "./poses.ts";
import {
	type Built,
	hemOf,
	lensOf,
	ELBOW_NEAR,
	KNEE_NEAR,
	FORE,
	MESH_CUTS,
	MESH_HIDDEN,
	MESH_LAYERED,
	MESH_LIFT,
	MESH_PAINTED,
	MESH_SHELLS,
	meshRig,
	NECK,
	SHORTS,
	rgb,
	TAPE,
	TAPE_RGB,
	THIGH,
	SHIN,
	THUMB,
	TORSO,
	UPPER,
} from "./sculpt.ts";
import { HEM_TODAY, shortsFlareFor } from "./shortsEra.ts";
import { OWN_GARB, OWN_KIT } from "./ownKit.ts";
import { STAFF_GARB, staffOpt } from "./staffWear.ts";
import { STREET_BOTTOM_GARB, STREET_CODE, streetOpt } from "./streetWear.ts";

// HIS BODY FROM THE MESH OF A MAN, ON THE GRAPHICS CARD - what drawMesh
// (meshBody.ts) makes on the page, made there instead (see sculptGl.ts,
// whose card it is drawn on), the same way:
//
// - Where each point of him is as posed, and his normal there, are worked
//   out on the page (see meshPoints: a few thousand points, quick) and
//   handed to the card as a small picture of numbers, with the faces of
//   him turned toward the camera.
// - The card lays those faces down at SS x SS the sprite's pixels, nearest
//   the camera winning: just which face is there, and where on it.
// - Then, once for each of the sprite's own pixels, the nearest of its
//   SS x SS is painted and lit as drawMesh paints and lights it - what he
//   wears there (the same paint as his masses, see sculptGl.ts), his face
//   and hair where his neck is, the mesh's own light - with how many of
//   them he covers, how near he is there, and which part of him it is.
//
// The sculptor's own pass then lays his hands over him where they are
// nearer (see sculptGl.ts).

// ---- what each kind of his faces is ------------------------------------------

const K = MESH_KINDS.length;
const kindIx = (name: string) => MESH_KINDS.indexOf(name);
// (As sculpt.ts has them: see massAt there.)
const TORSO_K = Math.max(0, kindIx("torso"));
const UPPER_R_K = kindIx("upperR") >= 0 ? kindIx("upperR") : TORSO_K;
const UPPER_L_K = kindIx("upperL") >= 0 ? kindIx("upperL") : TORSO_K;
const SHORTS_R_K = kindIx("shortsR");
const SHORTS_L_K = kindIx("shortsL");
const THIGH_R_K = kindIx("thighR");
const THIGH_L_K = kindIx("thighL");
const SHIN_R_K = kindIx("shinR");
const SHIN_L_K = kindIx("shinL");
const HEAD_K = kindIx("head");
const NECK_K = kindIx("neck");
const HAND_R_K = kindIx("handR");
const HAND_L_K = kindIx("handL");
const FORE_R_K = kindIx("foreR");
const FORE_L_K = kindIx("foreL");
const SHELL_CODE = {
	"": 0,
	shorts: 1,
	shortsTop: 2,
	shoe: 3,
	foot: 4,
	jersey: 5,
	head: 6,
} as const;
const SHELLS = MESH_SHELLS.map(
	(s) => SHELL_CODE[s as keyof typeof SHELL_CODE] ?? 0,
);
const SIDES = MESH_KINDS.map((n) => (n.endsWith("L") ? 1 : 0));
// The masses he is painted as: one for each kind of face, then his shorts
// down each kind (for his thighs), then his shoes as they stand at rest.
const N_MASSES = K * 2 + 2;
const SHORTS_AT = K;
const SHOES_AT = K * 2;

// Whether the card can draw him: not if the mesh cuts any of him away
// where he wears something over him (see sculpt.ts keep) - his body drawn
// on the page then.
export const meshGlOk = (): boolean =>
	meshData() !== undefined && !MESH_CUTS.some(Boolean);

const f1 = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
const v3 = (c: readonly number[]) => `vec3(${c.map(f1).join(", ")})`;
// His hands' thumb and fingers at rest, in the hand's frame (see
// handMesh.meta.ts): four joints each, and which way each pad faces.
const CHAINS = Object.values(HAND_META.chains);
const HAND_JOINTS = CHAINS.flatMap((c) => c.joints.map((j) => v3(j)));
const HAND_PADS = CHAINS.map((c) => v3(c.pad));
const ints = (a: readonly number[]) =>
	`int[${Math.max(1, a.length)}](${(a.length ? a : [0]).join(", ")})`;

// ---- on the card ---------------------------------------------------------------

// The pictures of numbers: a texel (or a few) a point, or a face, ROW of
// them a row.
const ROW = 1024;
const ROW_BITS = Math.log2(ROW);
// Each point as posed: where it is on the sprite (at SS x SS its pixels,
// and how far from the camera), where it is on him, where his trunk alone
// carries it - with his normal there in their w's.
const PER_POINT = 3;
// Each point as the mesh has it: where on his face it is (see bake.py); how
// much it goes with his arm.
const PER_REST = 2;
// Which side of a face is seen (laid down as the camera has it - right, and
// down the sheet - so the side the mesh's faces wind as from outside him is
// what the card takes as their back): only his uniform's cloth is ever seen
// from behind (see meshPoints).
const FRONT = 1;
const BACK = 2;
// The inside of his uniform (up a leg of his shorts, in at an armhole): so
// much of its cloth's color, out of the light - as the game's men have it
// (see gpu/men.ts INSIDE).
const INSIDE = 0.55;

// The faces turned toward the camera, each corner a vertex of its own (so
// a face knows which of its corners each is): just which face is there,
// where on it, and which side of it (see BACK).
export const MESH_VERT = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
uniform sampler2D uV;
// The sheet's size (SS x SS the sprite's), the nearest and furthest of him.
uniform vec4 uBox;
uniform float uLift[${K}];
layout(location = 0) in uint aV;
layout(location = 1) in uint aKind;
flat out uint vTri;
out vec2 vAt;
void main() {
	int v = int(aV);
	int corner = gl_VertexID % 3;
	vTri = uint(gl_VertexID / 3);
	vAt = corner == 0 ? vec2(1.0, 0.0) : corner == 1 ? vec2(0.0, 1.0) : vec2(0.0);
	int i = v * ${PER_POINT};
	vec4 s0 = texelFetch(uV, ivec2(i & ${ROW - 1}, i >> ${ROW_BITS}), 0);
	float z = s0.z - uLift[int(aKind)];
	gl_Position = vec4(
		s0.x / uBox.x * 2.0 - 1.0,
		s0.y / uBox.y * 2.0 - 1.0,
		clamp((z - uBox.z) / uBox.w, 0.0, 1.0) * 2.0 - 1.0,
		1.0
	);
}`;
export const MESH_LAY = `#version 300 es
precision highp float;
precision highp int;
flat in uint vTri;
in vec2 vAt;
out uvec4 o;
void main() {
	o = uvec4(
		vTri,
		floatBitsToUint(vAt.x),
		floatBitsToUint(vAt.y),
		gl_FrontFacing ? ${BACK}u : ${FRONT}u
	);
}`;

// A SPORT'S OWN UNIFORM (see ownKit.ts; nothing of it in a basketball
// build's program): its garments painted its own way; what of his trunk
// shows at its neck and its sleeves, his skin.
const OWN_PAINTS = OWN_KIT
	? `if (ownOn && garb >= ${OWN_GARB.top} && ownKit(k, wornRest / uP[MISC].w)) {
	} else if (ownOn && garb < 0 && ownUnder(mKind(mi), wornRest / uP[MISC].w)) {
	} else if (ownOn && garb < 0 && (k == ${NECK_K} || mKind(mi) == ${TORSO} || mKind(mi) == ${SHORTS})) {
		ink = uP[C_SKIN].rgb;
	} else `
	: "";
// What a point of the mesh is painted, and how it is lit - here, and in the
// game drawn all in one picture (see gpu/men.ts). (After the sculptor's
// head and shared paint - see sculptGl.ts.)
export const MESH_PAINT = `
precision highp usampler2D;
// What each kind of his faces is painted as: per mass its ends, its kind
// (and side, 16 a side) and its group.
uniform vec4 uMK[${N_MASSES * 2}];
uniform sampler2D uFeat;
uniform sampler2D uHairA;
// The face's picture: its x0, y0, scale, width; its height, his hair at
// the side and in front, his cut (1 bald, 2 long, 3 big); his hair's color
// and whether there is a picture; his trousers.
uniform vec4 uTex0;
uniform vec4 uTex1;
uniform vec4 uHair;
uniform vec4 uOpt;

const int SHELL[${K}] = ${ints(SHELLS)};
const int SIDE[${K}] = ${ints(SIDES)};
const vec3 MLIGHT = ${v3(MESH_LIGHTS.LIGHT)};
const vec3 MBACK = ${v3(MESH_LIGHTS.BACK_LIGHT)};
const vec3 MSHINE = ${v3(MESH_LIGHTS.SHINE_AT)};

float along;
vec3 mA(int i) { return uMK[i * 2].xyz; }
vec3 mB(int i) { return uMK[i * 2 + 1].xyz; }
int mKind(int i) { return int(uMK[i * 2].w + 0.5) & 15; }
float mSide(int i) { return float(int(uMK[i * 2].w + 0.5) >> 4); }
float raw(int i, vec3 P) {
	vec3 l = mB(i) - mA(i);
	float l2 = dot(l, l);
	return dot(P - mA(i), l) / (l2 == 0.0 ? 1.0 : l2);
}
// (Which of two of his masses that meet at a joint P is nearer the end of:
// over or under a line square to the way half between them - and how far the
// joint is bent.)
int overJoint(vec3 P, int upper, int lower) {
	vec3 a = normalize(mB(upper) - mA(upper));
	vec3 b = normalize(mB(lower) - mA(lower));
	wornBend = 0.5 - 0.5 * dot(a, b);
	return dot(P - mA(lower), a + b) > 0.0 ? lower : upper;
}
// What a point of him is painted as (see sculpt.ts massAt), and how far
// along it (into along).
int massAt(int k, vec3 P, float arm) {
	int mi = k;
	// (His uniform's own cloth is what it was cut as: its jersey all jersey
	// down to its tucked hem, the seat of its shorts painted where his hips
	// carry it - see meshBody.ts meshTrunkOf - not round his thigh, whose
	// stripe swung across his seat as his knee came up.)
	if (SHELL[k] == 2 && garb < 0 && ${SHORTS_R_K} >= 0 && ${SHORTS_L_K} >= 0) {
		float U = (P.x - uP[PEL].x) * uP[SPINE].x + (P.z - uP[PEL].z) * uP[SPINE].z;
		if (U < uP[CUT0].x) {
			mi = P.y > 0.0 ? ${SHORTS_L_K} : ${SHORTS_R_K};
			along = raw(mi, P);
			return mi;
		}
	}
	int mk = mKind(mi);
	if (${MESH_PAINTED} && (mk == ${UPPER} || mk == ${TORSO} || mk == ${NECK}) && k != ${HEAD_K}) {
		mi = arm < 0.5 ? ${TORSO_K} : P.y > 0.0 ? ${UPPER_L_K} : ${UPPER_R_K};
	}
	// (His upper arm and forearm painted to a line round his elbow: see
	// sculpt.ts ELBOW_NEAR - and his thigh and his shin to one round his knee,
	// anything on it.)
	ivec2 joint = ivec2(-1);
	int ak = mKind(mi);
	if (
		${MESH_PAINTED} && (ak == ${UPPER} || ak == ${FORE})
		&& (ak == ${UPPER} ? raw(mi, P) > ${f1(ELBOW_NEAR[0])} : raw(mi, P) < ${f1(ELBOW_NEAR[1])})
	) {
		joint = mSide(mi) > 0.5
			? ivec2(${UPPER_L_K}, ${FORE_L_K})
			: ivec2(${UPPER_R_K}, ${FORE_R_K});
	}
	// (His uniform's shorts, and his thighs under them, what they are:
	// not as the one skin is painted, his thigh where it is. In shorts made
	// as cloth all of his thigh is his leg, as far up it as they leave bare.)
	if (
		${MESH_PAINTED} && SHELL[k] == 1 && uOpt.x < 0.5
		&& ${THIGH_R_K} >= 0 && ${THIGH_L_K} >= 0
		&& (garb == ${GARB.thigh} || garb < 0 && (kitCloth || raw(mi, P) > 1.0))
	) {
		mi = mSide(mi) > 0.5 ? ${THIGH_L_K} : ${THIGH_R_K};
	}
	int lk = mKind(mi);
	if (
		${MESH_PAINTED} && SHELL[k] == 0 && (lk == ${THIGH} || lk == ${SHIN})
		&& uP[REACH_R + int(mSide(mi) + 0.5)].z < ${f1(1 + KNEE_NEAR[1])}
		&& (lk == ${THIGH} ? raw(mi, P) > ${f1(KNEE_NEAR[0])} : raw(mi, P) < ${f1(KNEE_NEAR[1])})
	) {
		joint = mSide(mi) > 0.5
			? ivec2(${THIGH_L_K}, ${SHIN_L_K})
			: ivec2(${THIGH_R_K}, ${SHIN_R_K});
	}
	if (joint.x >= 0) {
		mi = overJoint(P, joint.x, joint.y);
	}
	if (${MESH_PAINTED} && mKind(mi) == ${THIGH} && uOpt.x < 0.5 && garb < 0 && !kitCloth) {
		int sh = ${SHORTS_AT} + k;
		float r = raw(sh, P);
		if (r <= 1.0) {
			along = r;
			return sh;
		}
	}
	along = raw(mi, P);
	return mi;
}

// His face and hair on his neck (see sculpt.ts faceOn).
vec4 texRGBA;
float sampleFeat(float fx, float fy) {
	float px = (fx - uTex0.x) * uTex0.z - 0.5;
	float py = (fy - uTex0.y) * uTex0.z - 0.5;
	float x0 = floor(px);
	float y0 = floor(py);
	float ax = px - x0;
	float ay = py - y0;
	texRGBA = vec4(0.0);
	for (int j = 0; j < 2; j++) {
		for (int i = 0; i < 2; i++) {
			float x = x0 + float(i);
			float y = y0 + float(j);
			if (x < 0.0 || y < 0.0 || x >= uTex0.w || y >= uTex1.x) {
				continue;
			}
			float wt = (i == 1 ? ax : 1.0 - ax) * (j == 1 ? ay : 1.0 - ay);
			vec4 c = texelFetch(uFeat, ivec2(int(x), int(y)), 0) * 255.0;
			float al = (c.a / 255.0) * wt;
			texRGBA += vec4(c.rgb * al, al);
		}
	}
	return texRGBA.a;
}
float sampleHair(float fx, float fy) {
	float px = (fx - uTex0.x) * uTex0.z - 0.5;
	float py = (fy - uTex0.y) * uTex0.z - 0.5;
	float x0 = floor(px);
	float y0 = floor(py);
	float ax = px - x0;
	float ay = py - y0;
	float a = 0.0;
	for (int j = 0; j < 2; j++) {
		for (int i = 0; i < 2; i++) {
			float x = x0 + float(i);
			float y = y0 + float(j);
			if (x >= 0.0 && y >= 0.0 && x < uTex0.w && y < uTex1.x) {
				a += texelFetch(uHairA, ivec2(int(x), int(y)), 0).r
					* (i == 1 ? ax : 1.0 - ax) * (j == 1 ? ay : 1.0 - ay);
			}
		}
	}
	return a;
}
float smooth3(float a, float z, float x) {
	float q = clamp((x - a) / (z - a), 0.0, 1.0);
	return q * q * (3.0 - 2.0 * q);
}
void over(vec3 c, float a) { ink += (c - ink) * a; }
void faceOn(vec4 at) {
	float fx = at.x;
	float fy = at.y;
	float front = smooth3(0.25, 0.6, at.z);
	if (front > 0.0) {
		float a = sampleFeat(fx, fy);
		if (a > 0.01) {
			over(texRGBA.rgb / a, min(1.0, a) * front);
		}
	}
	int cutOf = int(uTex1.w + 0.5);
	if (cutOf == 1) {
		return;
	}
	float hairA = 0.0;
	if (front > 0.0) {
		hairA = min(1.0, sampleHair(fx, fy)) * front;
	}
	if (front < 1.0) {
		float side = uTex1.y > 0.0 ? min(300.0, uTex1.y) : 290.0;
		float fore = uTex1.z > 0.0 ? uTex1.z : 170.0;
		float back = cutOf == 2 ? 640.0 : cutOf == 3 ? 485.0 : 455.0;
		float ct = at.w;
		float line = ct >= 0.0
			? side + (fore - side) * ct
			: side + (back - side) * min(1.0, -ct * 1.25);
		hairA += (1.0 - front) * smooth3(line + 6.0, line - 6.0, fy);
	}
	if (hairA > 0.01) {
		over(uHair.rgb, min(1.0, hairA));
		if (hairA > 0.5) {
			cloth = true;
		}
	}
}

// What a point of him is painted (into ink, cloth and tone): of face kind
// k, at P as posed - T where his trunk alone carries it, or where it is on
// his shoe stood flat - so much with his arm, and where on his face it is.
// And which group of him it is.
// HIS HAND (see meshBody.ts withHands): each point of it painted where it is
// on the hand at rest (its face: -10, then along it from his wrist x 1000,
// out of his palm and to his thumb's side x 400 - see tools/court3d-body/
// hand.py) - his palm and the inside of his fingers lighter, his nails, tape
// round his fingers.
const vec3 HJ[20] = vec3[20](${HAND_JOINTS.join(", ")});
const vec3 HPAD[5] = vec3[5](${HAND_PADS.join(", ")});
${OWN_KIT ? "// (Whether he is in his sport's own uniform.)\nbool ownOn = false;\n" + OWN_KIT.glsl({ f1, arms: [UPPER_R_K, UPPER_L_K], trunk: TORSO, neck: NECK, hips: SHORTS }) : ""}void handPaint(vec4 face, int side) {
	vec3 r = vec3(face.y * 0.001, face.z * 0.0025, face.w * 0.0025);
	// The bone of his thumb or a finger it is nearest, how far along that
	// (0 where it leaves his palm, 1 its next joint ... 3 its tip) and which
	// way off it.
	float best = 1e9;
	float u = 0.0;
	int fc = 0;
	float bl = 0.0;
	vec3 off = vec3(0.0, 1.0, 0.0);
	for (int c = 0; c < 5; c++) {
		for (int k = 0; k < 3; k++) {
			vec3 a = HJ[c * 4 + k];
			vec3 ab = HJ[c * 4 + k + 1] - a;
			float t = clamp(
				dot(r - a, ab) / dot(ab, ab),
				k == 0 ? -0.6 : 0.0,
				k == 2 ? 1.4 : 1.0
			);
			vec3 d = r - (a + ab * t);
			float l = dot(d, d);
			if (l < best) {
				best = l;
				u = float(k) + t;
				fc = c;
				off = d;
				bl = dot(ab, ab);
			}
		}
	}
	float pad = dot(normalize(off + vec3(0.0, 1e-6, 0.0)), HPAD[fc]);
	// (His palm itself: its inside, out of it - from the heel of his hand,
	// none of it round his wrist.)
	float inPalm = smoothstep(0.0, 0.006, r.y) * smoothstep(-0.004, 0.014, r.x);
	float onFinger = smoothstep(0.15, 0.45, u);
	float palm = mix(inPalm, smoothstep(0.1, 0.6, pad), fc == 0 ? smoothstep(0.6, 1.0, u) : onFinger);
	vec3 c = uP[C_SKIN].rgb;
	tone = 0.0;
	cloth = false;
	// His nail: on the back of his last bone, from a little before its middle
	// out to its end.
	float nail = smoothstep(2.38, 2.46, u) * smoothstep(-0.45, -0.6, pad);
#ifdef ONE_SKIN
	// (His skin's own there - see skin.ts SKIN_REGIONS: his palm, his
	// knuckles over each joint on the back of his hand, his nails.)
	ink = c;
	float joint = abs(u - floor(u + 0.5));
	float knuckle = smoothstep(-0.2, -0.6, pad) * (1.0 - smoothstep(0.08, 0.22, joint)) * step(u, 2.5)
		* (fc == 0 ? 0.6 : 1.0);
	skinRegion = mix(${SKIN_REGION_GLSL.plain}, ${SKIN_REGION_GLSL.palm}, palm);
	skinRegion = mix(skinRegion, ${SKIN_REGION_GLSL.knuckle}, knuckle * (1.0 - palm));
	skinRegion = mix(skinRegion, ${SKIN_REGION_GLSL.nail}, nail);
#else
	ink = c + (uP[C_PALM].rgb - c) * palm * 0.42;
	if (nail > 0.0) {
		ink = mix(ink, c + (uP[C_PALM].rgb - c) * 0.62 + vec3(6.0, 0.0, 0.0), nail);
	}
#endif
	// Tape round a finger: its two bones nearest his palm, the joints left
	// bare (his thumb's two past his palm) - see sculpt.ts tapedFinger. Wound
	// round it, each turn half over the last.
	int finger = fc == 0 ? ${THUMB} : fc - 1;
	float bone = fc == 0 ? u - 1.0 : u;
	float inBone = fract(bone);
	if (
		((int((side == 0 ? uP[MORE].y : uP[MORE].z) + 0.5) >> finger) & 1) == 1
		&& bone >= 0.0 && bone < 2.0
	) {
		float len = sqrt(bl) * uP[MISC].w;
		float d = min(inBone - ${f1(TAPE.from)}, ${f1(TAPE.to)} - inBone) * len;
		float on = inkIn(d);
		if (artPx > 0.0) {
			float shade = clamp(1.0 + min(d, 0.0) / 0.012, 0.0, 1.0);
			tone = -0.2 * shade * shade * (1.0 - on);
			float turn = inBone * len / ${f1(TAPE.turn)} + 0.3 * pad;
			tone -= 0.13 * on * wornLine((fract(turn) - 0.5) * ${f1(TAPE.turn)}, 0.003);
		}
		ink = mix(ink, uP[MORE].x > 0.0 ? rgbOf(uP[MORE].x - 1.0) : ${v3(TAPE_RGB)}, on);
		cloth = on > 0.5;
	}${OWN_KIT ? "\n\tif (ownOn) {\n\t\townHand(palm, side);\n\t}" : ""}
}
float meshPaint(int k, vec3 P, vec3 T, float arm, vec4 face) {
	along = 0.0;
	int mi;
	// (Which garment of his uniform, and how far from its open edges - see
	// meshBody.ts GARB.)
	garb = -1;
	garbEdge = 9.0;
	garbMark = 0.0;
	if (
		SHELL[k] != 3 && k != ${HEAD_K} && k != ${NECK_K}
		&& face.y < 0.5 && face.x > ${f1(GARB.jersey - 0.5)}
	) {
		garb = int(face.x + 0.5);
		// (A jersey's: the nearer of its neck and its armholes - see
		// tools/court3d-body/yoke.py.)
		garbEdge = (garb == ${GARB.jersey} ? min(face.z, face.w) : face.z) * 0.01;
		garbMark = face.w * 0.01;
		garbNeck = face.z * 0.01;
		garbAt = T;
	}
	// (An official's or a coach's clothes made as cloth: see staffWear.ts
	// staffOpt.)
	staff = int(uOpt.y + 0.5);
	staffA = uOpt.z;
	staffB = uOpt.w;
${OWN_KIT ? "\townOn = staff == 0 && staffA > 0.5;\n" : ""}	kitCloth = staff == 0 && uOpt.w > 0.5;
	kitIn = garb < 0 && (
		k == ${TORSO_K} || k == ${NECK_K} || k == ${UPPER_R_K} || k == ${UPPER_L_K}
	) ? face.z * 0.01 : 9.0;
#ifdef AS_CUT
	asCut = garb == ${GARB.jersey} || garb == ${GARB.shorts};
#endif
	staffPx = staff == 2 || staff == ${STREET_CODE} ? length(fwidth(T)) : 0.0;
	if (asCut) {
		// (Painted where it is as it was cut: see gpu/men.ts.)
		cutAt = P;
		P = T;
		mi = ${TORSO_K};
	} else if (!${MESH_LAYERED} && SHELL[k] == 3) {
		// His shoe, painted where each point is on it as it stands at rest.
		P = T;
		mi = ${SHOES_AT} + SIDE[k];
		along = raw(mi, P);
		// (Which part of it: see meshBody.ts SHOE_PARTS.)
		shoePart = int(face.x + 0.5);
		shoeTread = face.z;
		shoeUp = face.w;
	} else {
		// (The sleeve of his hand over his wrist painted as his forearm is:
		// its band, his sleeve.)
		bool sleeve = (k == ${HAND_R_K} || k == ${HAND_L_K}) && face.y < -1.0;
		mi = massAt(sleeve ? (k == ${HAND_R_K} ? ${FORE_R_K} : ${FORE_L_K}) : k, P, arm);
		// (His kit on his torso painted where it is on his torso.)
		if (mi == ${TORSO_K}) {
			mi = massAt(k, T, arm);
			P = T;
		}
	}
	cloth = false;
	tone = 0.0;
	wornLean = vec3(0.0);
#ifdef ONE_SKIN
	skinRegion = ${SKIN_REGION_GLSL.plain};
#endif
	Hit h = Hit(0.0, 0.0, 0.0, 0.0, 1.0, clamp(along, 0.0, 1.0), 1.0);
	float group = uMK[mi * 2 + 1].w;
	${OWN_PAINTS}paint(
		vec4(1.0, group, float(mKind(mi)), mSide(mi)),
		h,
		P,
		mA(mi),
		mB(mi),
		// (Seen along it: see paint's wristband.)
		1.0
	);
	if ((k == ${HAND_R_K} || k == ${HAND_L_K}) && face.y >= -1.0) {
		handPaint(face, SIDE[k]);
	}
	shoePart = -1;
	garb = -1;
	if (uHair.w > 0.5 && (k == ${HEAD_K} || k == ${NECK_K})) {
		faceOn(face);
	}
	return group;
}
// What is painted there (ink), lit as drawMesh lights him: his normal there
// in the camera's frame (right, down, toward it). 0 - 255.
vec3 meshLit(vec3 N) {
	float nl = length(N);
	vec3 s = N / (nl == 0.0 ? 1.0 : nl);
	float lam = dot(s, MLIGHT);
	float key = cloth ? max(0.0, lam) : max(0.0, (lam + 0.32) / 1.32);
	float amb = 0.34 + 0.22 * (0.5 - 0.5 * s.y);
	float kk = (amb + 0.66 * key) * (1.0 + tone);
	float shade1 = 1.0 - key;
	vec3 col = vec3(
		ink.r * kk,
		ink.g * kk * (cloth ? 1.0 : 1.0 - 0.06 * shade1),
		ink.b * kk * (cloth ? 1.0 : 1.0 - 0.1 * shade1)
	);
	float e3 = clamp((dot(s, MBACK) - 0.55) / 0.4, 0.0, 1.0);
	float lift = e3 * e3 * (3.0 - 2.0 * e3) * shade1 * (cloth ? 0.11 : 0.15);
	float h0 = dot(s, MSHINE);
	if (h0 > 0.0) {
		lift += pow(h0, cloth ? 6.0 : 18.0) * (cloth ? 0.05 : 0.2);
	}
	if (lift > 0.0) {
		col += (255.0 - col) * min(1.0, lift);
	}
	return col;
}
`;
// LIT AS THE BUILDING'S LIGHTS LIGHT HIM, as a render of him would be (the
// game on the graphics card - see gpu/look.ts): `c` what is painted there
// (0 - 255), `n` his normal there, `v` toward the camera, `up` up - all in
// any one frame - and what it is (REAL_SKIN...). Rows of lights over the
// floor, brightest toward the camera's side of it (as a broadcast lights
// it), the lights across the court catching his far edge; the roof's light
// all round him and the floor's warm light from under him; skin and
// leather shining as they do under them, cloth hardly. Worked out as light
// is (not on the painted colors as they are), its brightest kept in.
// `shade`: how much of the light the rest of him leaves it - of the light
// from all round it, and of the lights over him (see meshOcclude.ts; 1,
// all of it). 0 - 255.
// SKIN is his tone, as a photo has it (see skin.ts): his skin itself worked
// out from it, its brightest kept his color (skinCurve), wet with his sweat
// as much as he is worked up there (skinWet) - so much of each as the
// program said before (skinHeat, skinRegion, skinAt, skinPx: see skin.ts
// SKIN_STATE_GLSL).
export const REAL_SKIN = 0;
export const REAL_CLOTH = 1;
export const REAL_LEATHER = 2;
export const REAL_FOAM = 3;
// (Hair: a sheen across it, broad and soft - dark hair is dark but for it.)
export const REAL_HAIR = 4;
// (Leather not polished: a shoe's.)
export const REAL_HIDE = 5;
export const REAL_LIT = `${SKIN_GLSL}${LIT_GLSL}vec3 realLit(vec3 c, vec3 n, vec3 v, vec3 right, vec3 up, int mat, vec2 shade) {
	float nl = length(n);
	n = nl > 0.0 ? n / nl : up;
	v = normalize(v);
	vec3 hv = v - up * dot(v, up);
	float hl = length(hv);
	hv = hl > 1e-4 ? hv / hl : vec3(0.0);
	vec3 side = normalize(right - up * dot(right, up));
	// His key light, the light in front of him, lower, and the light behind
	// him - in a game the building's: rows of lights over him, a little to
	// the camera's left and toward it, and those across the court (see
	// lamps.ts: worked out for where he is).
	vec3 K = up * uLamps[0].x + hv * uLamps[0].y + side * uLamps[0].z;
	vec3 F = hv * ${f1(1 / Math.hypot(1, 0.3))} + up * ${f1(0.3 / Math.hypot(1, 0.3))};
	vec3 B = up * uLamps[2].x + hv * uLamps[2].y + side * uLamps[2].z;
	bool skin = mat == ${REAL_SKIN};
	vec3 alb = skin ? skinAlbedo(c) : pow(clamp(c / 255.0, 0.0, 1.0), vec3(2.2));
	float wet = skin ? skinWet() : 0.0;
	alb *= 1.0 - ${f1(SWEAT.dark)} * wet;
	float wrap = uLamps[0].w + (skin ? 0.0 : mat == ${REAL_CLOTH} ? ${f1(LIGHTS.clothWrap - LIGHTS.wrap)} : ${f1(0.1 - LIGHTS.wrap)});
	float nk = dot(n, K);
	float key = max(0.0, (nk + wrap) / (1.0 + wrap)) * shade.y;
	float fill = max(0.0, (dot(n, F) + 0.25) / 1.25);
	float u = dot(n, up);
	vec3 amb = mix(uLamps[6].rgb, uLamps[5].rgb, u * 0.5 + 0.5);
	float nb = dot(n, B);
	vec3 light = (amb + uLamps[4].rgb * fill) * (skin ? skinFold(alb, shade.x) * ${v3(LIGHTS.scatter)} : vec3(shade.x))
		+ uLamps[1].rgb * key
		+ uLamps[3].rgb * (uLamps[3].w * max(0.0, (nb + 0.15) / 1.15) * shade.x);
	vec3 col = alb * light;
	// (Skin in the shade of the light warms, the light through it.)
	if (skin) {
		col += alb * ${v3(LIGHTS.warm)} * uLamps[2].w * (1.0 - key) * clamp(nk + 0.6, 0.0, 1.0) * shade.x;
	}
	float ndv = max(0.0, dot(n, v));
	float fr = pow(1.0 - ndv, 4.0);
	col += (min(alb, vec3(1.0)) * 0.6 + 0.4) * uLamps[3].rgb * fr * max(0.0, nb) * (skin ? 0.3 + 0.2 * wet : 0.16) * shade.x;
	vec3 h = normalize(K + v);
	// (Wet skin's shine sharper and stronger, and the rows of lights over
	// him in it as a broad sheen.)
	float gl = mat == ${REAL_LEATHER} ? 56.0 : mat == ${REAL_HIDE} ? 24.0 : skin ? mix(26.0, ${f1(SWEAT.gloss)}, wet) : mat == ${REAL_HAIR} ? 14.0 : mat == ${REAL_FOAM} ? 10.0 : 7.0;
	float ks = mat == ${REAL_LEATHER} ? 0.2 : mat == ${REAL_HIDE} ? 0.1 : skin ? mix(0.09, ${f1(SWEAT.shine)}, wet) : mat == ${REAL_HAIR} ? 0.075 : mat == ${REAL_FOAM} ? 0.04 : ${f1(LIGHTS.clothShine)};
	float nh = max(0.0, dot(n, h));
	float sp = pow(nh, gl) * ks * (gl + 8.0) / 25.0;
	if (skin) {
		sp += pow(nh, 10.0) * ${f1(SWEAT.sheen)} * wet;
	}
	vec3 spc = vec3(sp * (0.75 + 0.25 * fr)) * step(0.0, nk) * shade.y * uLamps[2].w;
	vec3 sum = col + spc;
	vec3 over = max(sum - ${f1(LIGHTS.knee)}, 0.0);
	vec3 rolled = min(sum, ${f1(LIGHTS.knee)}) + ${f1(1 - LIGHTS.knee)} * (1.0 - exp(-over / ${f1(1 - LIGHTS.knee)}));
	// (Skin's brightest its own color still, lighter - only the glint off
	// it white.)
	if (skin) {
		float glint = clamp(2.0 * sp / (sp + dot(col, vec3(0.2126, 0.7152, 0.0722)) + 1e-4), 0.0, 1.0);
		rolled = mix(skinCurve(sum), rolled, glint);
	}
	return pow(clamp(rolled, 0.0, 1.0), vec3(1.0 / 2.2)) * 255.0;
}
`;
export const MESH_MAIN = `${MESH_PAINT}
uniform sampler2D uV;
uniform sampler2D uRest;
uniform usampler2D uTri;
uniform usampler2D uI;
uniform sampler2D uD;
// Where 0 and 1 of the depths laid down are (see uBox above).
uniform vec2 uZ;
layout(location = 0) out vec4 oMesh;
layout(location = 1) out uvec4 oZ;

vec4 pt(int v, int j) {
	int i = v * ${PER_POINT} + j;
	return texelFetch(uV, ivec2(i & ${ROW - 1}, i >> ${ROW_BITS}), 0);
}
vec4 rest(int v, int j) {
	int i = v * ${PER_REST} + j;
	return texelFetch(uRest, ivec2(i & ${ROW - 1}, i >> ${ROW_BITS}), 0);
}

void main() {
	// The nearest of the pixel's SS x SS of him, and how many he covers.
	ivec2 q = ivec2(gl_FragCoord.xy) * ${MESH_SS};
	float near = 2.0;
	ivec2 at = q;
	int cov = 0;
	for (int j = 0; j < ${MESH_SS}; j++) {
		for (int i = 0; i < ${MESH_SS}; i++) {
			ivec2 s = q + ivec2(i, j);
			float d = texelFetch(uD, s, 0).r;
			if (d < 1.0) {
				cov += 1;
				if (d < near) {
					near = d;
					at = s;
				}
			}
		}
	}
	if (cov == 0) {
		discard;
	}
	// Which face of him is there, and where on it.
	uvec4 id = texelFetch(uI, at, 0);
	int t = int(id.x);
	float w0 = uintBitsToFloat(id.y);
	float w1 = uintBitsToFloat(id.z);
	float w2 = 1.0 - w0 - w1;
	uvec4 tri = texelFetch(uTri, ivec2(t & ${ROW - 1}, t >> ${ROW_BITS}), 0);
	int a = int(tri.x);
	int b = int(tri.y);
	int c = int(tri.z);
	int k = int(tri.w);
	vec4 a0 = pt(a, 0);
	vec4 a1 = pt(a, 1);
	vec4 a2 = pt(a, 2);
	vec4 b0 = pt(b, 0);
	vec4 b1 = pt(b, 1);
	vec4 b2 = pt(b, 2);
	vec4 c0 = pt(c, 0);
	vec4 c1 = pt(c, 1);
	vec4 c2 = pt(c, 2);
	vec3 P = w0 * a1.xyz + w1 * b1.xyz + w2 * c1.xyz;
	vec3 T = w0 * a2.xyz + w1 * b2.xyz + w2 * c2.xyz;
	vec3 N = w0 * vec3(a0.w, a1.w, a2.w)
		+ w1 * vec3(b0.w, b1.w, b2.w)
		+ w2 * vec3(c0.w, c1.w, c2.w);
	float arm = w0 * rest(a, 1).x + w1 * rest(b, 1).x + w2 * rest(c, 1).x;
	float group = meshPaint(
		k,
		P,
		T,
		arm,
		w0 * rest(a, 0) + w1 * rest(b, 0) + w2 * rest(c, 0)
	);
	vec3 col = meshLit(N);
	// (His uniform from inside. A face of it the pose has turned over is no
	// inside: its points face the camera still.)
	vec4 f = rest(a, 0);
	if (id.w == ${BACK}u && N.z < 0.0 && f.y < 0.5 && f.x > ${f1(GARB.jersey - 0.5)}) {
		int g = int(f.x + 0.5);
		col = (g == ${GARB.shorts} || g == ${STAFF_GARB.trousers}
			|| (g >= ${STREET_BOTTOM_GARB[0]} && g < ${STREET_BOTTOM_GARB[1]})
			? uP[C_SHORTS].rgb
			: g == ${GARB.thigh}
				? uP[C_SKIN].rgb
				: g == ${STAFF_GARB.collar} ? uP[C_SHIRT].rgb : uP[C_JERSEY].rgb) * ${f1(INSIDE)};
	}
	oMesh = vec4(clamp(col / 255.0, 0.0, 1.0), float(cov) / ${f1(MESH_SS * MESH_SS)});
	oZ = uvec4(floatBitsToUint(uZ.x + near * uZ.y), uint(group + 0.5), 0u, 0u);
}`;

// ---- what the card keeps -------------------------------------------------------

type Uniforms<N extends string> = Record<N, WebGLUniformLocation | null>;
export type MeshGl = {
	// Laying his faces down; painting and lighting him.
	lay: WebGLProgram;
	shade: WebGLProgram;
	vao: WebGLVertexArrayObject;
	// The faces turned toward the camera, this time (their corners).
	shown: WebGLBuffer;
	points: WebGLTexture;
	rows: number;
	// The faces laid down (SS x SS the sprite's pixels): which, where on it;
	// how near.
	layFbo: WebGLFramebuffer;
	ids: WebGLTexture;
	depth: WebGLTexture;
	// Him painted and lit, a pixel of the sprite each: color, how much of the
	// pixel he covers; how far from the camera, and which part of him.
	fbo: WebGLFramebuffer;
	col: WebGLTexture;
	z: WebGLTexture;
	fw: number;
	fh: number;
	// (Bound where his face would be, when he has none.)
	blank: WebGLTexture;
	ul: Uniforms<"uBox" | "uLift">;
	u: Uniforms<
		"uP" | "uT" | "uMK" | "uTex0" | "uTex1" | "uHair" | "uOpt" | "uZ"
	>;
	faces: WeakMap<FaceTex, { feat: WebGLTexture; hair: WebGLTexture }>;
};

const tex = (gl: WebGL2RenderingContext): WebGLTexture => {
	const t = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	return t;
};

// The texture units the painting reads (after the sculptor's four - see
// sculptGl.ts).
const UNITS = ["uV", "uRest", "uTri", "uI", "uD", "uFeat", "uHairA"] as const;
const unit = (name: (typeof UNITS)[number]) => 4 + UNITS.indexOf(name);
// Where the sculptor finds him painted (see sculptGl.ts): past these.
export const MESH_COL_UNIT = 4 + UNITS.length;
// And a real shoe's picture (see shoeArt.ts): past those two - and past it
// the marks on his gear (see gearMarks.ts).
export const SHOE_UNIT = MESH_COL_UNIT + 2;

// The mesh handed to the card, once: each corner of each of his faces, and
// what is the same about him whatever he does.
export const meshGlStart = (
	gl: WebGL2RenderingContext,
	lay: WebGLProgram,
	shade: WebGLProgram,
): MeshGl | undefined => {
	const me: Mesh | undefined = meshData();
	if (!me) {
		return undefined;
	}
	// (Every face of the mesh: those of what he wears picked each time - see
	// meshPoints.)
	const { tris, kind } = me.all;
	const nt = tris.length / 3;
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const aV = new Uint16Array(nt * 3);
	const aKind = new Uint8Array(nt * 3);
	for (let t = 0; t < nt; t++) {
		for (let c = 0; c < 3; c++) {
			aV[t * 3 + c] = tris[t * 3 + c]!;
			aKind[t * 3 + c] = kind[t]!;
		}
	}
	for (const [at, data, type] of [
		[0, aV, gl.UNSIGNED_SHORT],
		[1, aKind, gl.UNSIGNED_BYTE],
	] as const) {
		const b = gl.createBuffer();
		gl.bindBuffer(gl.ARRAY_BUFFER, b);
		gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
		gl.enableVertexAttribArray(at);
		gl.vertexAttribIPointer(at, 1, type, 0, 0);
	}
	const shown = gl.createBuffer();
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, shown);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, nt * 3 * 2, gl.DYNAMIC_DRAW);
	gl.bindVertexArray(null);
	gl.bindBuffer(gl.ARRAY_BUFFER, null);

	// (Each made on its own unit, bound there for good: units past the
	// sculptor's are never any other's.)
	// His faces: their corners' points, and their kind.
	gl.activeTexture(gl.TEXTURE0 + unit("uTri"));
	tex(gl);
	const triRows = Math.ceil(nt / ROW);
	const triData = new Uint16Array(ROW * triRows * 4);
	for (let t = 0; t < nt; t++) {
		triData[t * 4] = tris[t * 3]!;
		triData[t * 4 + 1] = tris[t * 3 + 1]!;
		triData[t * 4 + 2] = tris[t * 3 + 2]!;
		triData[t * 4 + 3] = kind[t]!;
	}
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA16UI,
		ROW,
		triRows,
		0,
		gl.RGBA_INTEGER,
		gl.UNSIGNED_SHORT,
		triData,
	);
	// His points: where on his face each is, and how much it goes with his
	// arm.
	gl.activeTexture(gl.TEXTURE0 + unit("uRest"));
	tex(gl);
	const restRows = Math.ceil((me.n * PER_REST) / ROW);
	const restData = new Float32Array(ROW * restRows * 4);
	for (let v = 0; v < me.n; v++) {
		const o = v * PER_REST * 4;
		for (let j = 0; j < 4; j++) {
			restData[o + j] = me.face[v * 4 + j]! / (j < 2 ? 8 : 1000);
		}
		restData[o + 4] = me.arm[v]! / 255;
	}
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA32F,
		ROW,
		restRows,
		0,
		gl.RGBA,
		gl.FLOAT,
		restData,
	);
	gl.activeTexture(gl.TEXTURE0 + unit("uV"));
	const rows = Math.ceil((me.n * PER_POINT) / ROW);
	const points = tex(gl);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA32F,
		ROW,
		rows,
		0,
		gl.RGBA,
		gl.FLOAT,
		null,
	);
	const blank = tex(gl);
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

	gl.useProgram(lay);
	gl.uniform1i(gl.getUniformLocation(lay, "uV"), unit("uV"));
	gl.useProgram(shade);
	for (const [i, name] of ["uM", "uSheet", "uArt", "uPrint"].entries()) {
		gl.uniform1i(gl.getUniformLocation(shade, name), i);
	}
	for (const name of UNITS) {
		gl.uniform1i(gl.getUniformLocation(shade, name), unit(name));
	}
	gl.uniform1i(gl.getUniformLocation(shade, "uShoe"), SHOE_UNIT);
	gl.uniform1i(gl.getUniformLocation(shade, "uMarks"), SHOE_UNIT + 1);
	const at = (p: WebGLProgram) => (n: string) => gl.getUniformLocation(p, n);
	const ul = at(lay);
	const u = at(shade);
	return {
		lay,
		shade,
		vao,
		shown,
		points,
		rows,
		layFbo: gl.createFramebuffer(),
		ids: tex(gl),
		depth: tex(gl),
		fbo: gl.createFramebuffer(),
		col: tex(gl),
		z: tex(gl),
		fw: 0,
		fh: 0,
		blank,
		ul: { uBox: ul("uBox"), uLift: ul("uLift") },
		u: {
			uP: u("uP"),
			uT: u("uT"),
			uMK: u("uMK"),
			uTex0: u("uTex0"),
			uTex1: u("uTex1"),
			uHair: u("uHair"),
			uOpt: u("uOpt"),
			uZ: u("uZ"),
		},
		faces: new WeakMap(),
	};
};

// Room for a sprite w x h: its sheets, and the faces' at SS x SS.
const GROW = 256;
const roomFor = (
	gl: WebGL2RenderingContext,
	m: MeshGl,
	w: number,
	h: number,
) => {
	if (m.fw >= w && m.fh >= h) {
		return;
	}
	const up = (n: number) => Math.ceil(n / GROW) * GROW;
	m.fw = Math.max(m.fw, up(w));
	m.fh = Math.max(m.fh, up(h));
	const W2 = m.fw * MESH_SS;
	const H2 = m.fh * MESH_SS;
	// (On the unit his points are given on, bound again before he is drawn:
	// never one the sculptor reads from.)
	gl.activeTexture(gl.TEXTURE0 + unit("uV"));
	const make = (
		t: WebGLTexture,
		inner: number,
		format: number,
		type: number,
		w: number,
		h: number,
	) => {
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texImage2D(gl.TEXTURE_2D, 0, inner, w, h, 0, format, type, null);
	};
	make(m.ids, gl.RGBA32UI, gl.RGBA_INTEGER, gl.UNSIGNED_INT, W2, H2);
	make(m.depth, gl.DEPTH_COMPONENT32F, gl.DEPTH_COMPONENT, gl.FLOAT, W2, H2);
	make(m.col, gl.RGBA8, gl.RGBA, gl.UNSIGNED_BYTE, m.fw, m.fh);
	make(m.z, gl.RG32UI, gl.RG_INTEGER, gl.UNSIGNED_INT, m.fw, m.fh);
	gl.bindFramebuffer(gl.FRAMEBUFFER, m.layFbo);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		m.ids,
		0,
	);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.DEPTH_ATTACHMENT,
		gl.TEXTURE_2D,
		m.depth,
		0,
	);
	gl.drawBuffers([gl.COLOR_ATTACHMENT0]);
	gl.bindFramebuffer(gl.FRAMEBUFFER, m.fbo);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		m.col,
		0,
	);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT1,
		gl.TEXTURE_2D,
		m.z,
		0,
	);
	gl.drawBuffers([gl.COLOR_ATTACHMENT0, gl.COLOR_ATTACHMENT1]);
};

let up = new Float32Array(0);
let shownIx = new Uint16Array(0);
const mk = new Float32Array(N_MASSES * 8);
const lifts = new Float32Array(MESH_LIFT);

// His face's picture and his hair, as MESH_PAINT is told them (uTex0,
// uTex1, uHair - none if he has no face's picture there, `faced`); and
// whether he is in trousers (uOpt).
// (Or, in his uniform made as cloth, that he is - see sculptGl.ts
// kitCloth.)
export const KIT_CLOTH_OPT: readonly number[] = [0, 0, 0, 1];
// (And in a sport's own uniform - see ownKit.ts.)
export const OWN_KIT_OPT: readonly number[] = [0, 0, 1, 0];
const CUTS = { bald: 1, long: 2, big: 3 } as const;
export const meshFaceOf = (look: Look, faced: boolean) => {
	const ft = look.faceTex ?? look.head?.tex;
	const cut = look.cut ?? "short";
	const hair = rgb(look.hair);
	return {
		tex0: ft ? [ft.x0, ft.y0, ft.scale, ft.w] : [0, 0, 0, 0],
		tex1: ft
			? [
					ft.h,
					ft.hairSide,
					ft.hairFront,
					cut in CUTS ? CUTS[cut as keyof typeof CUTS] : 0,
				]
			: [0, 0, 0, 0],
		hair: [hair[0], hair[1], hair[2], faced && ft ? 1 : 0],
		opt: [look.outfit?.trousers === true ? 1 : 0, 0, 0, 0],
	};
};

// What each kind of his faces is painted as (see MESH_PAINT uMK): for his
// rig as posed.
export const meshPaintOf = (rig: ReturnType<typeof meshRig>) => {
	// What each kind of face is painted as.
	const put = (
		i: number,
		c: {
			A: { f: number; s: number; u: number };
			B: { f: number; s: number; u: number };
			kind: number;
			group: number;
			side: number;
		},
	) => {
		const o = i * 8;
		mk[o] = c.A.f;
		mk[o + 1] = c.A.s;
		mk[o + 2] = c.A.u;
		mk[o + 3] = c.kind + c.side * 16;
		mk[o + 4] = c.B.f;
		mk[o + 5] = c.B.s;
		mk[o + 6] = c.B.u;
		mk[o + 7] = c.group;
	};
	rig.mk.forEach((c, i) => put(i, c));
	rig.mkShorts.forEach((c, i) => put(SHORTS_AT + i, c));
	rig.restShoes.forEach((c, i) => put(SHOES_AT + i, c));
	return mk;
};

export type MeshDrawn = {
	// A box round him on the sprite (its pixels, ends included).
	box: { x0: number; y0: number; x1: number; y1: number };
};

// HIS BODY, onto the card: in `m.col` (his colors, and how much of each
// pixel he covers) and `m.z` (how far from the camera he is there, as the
// bits of a float; and the group of him there). What he is painted with -
// the numbers his masses' sculptor is told, its sheets on units 0-3 - is
// already on the card (see sculptGl.ts glSculpt): `params` and `twists`
// are those numbers.
export const meshDraw = (
	gl: WebGL2RenderingContext,
	m: MeshGl,
	b: Built,
	cam: Camera,
	st: PlayerState,
	body: Body,
	look: Look,
	px: number,
	ox: number,
	oy: number,
	w: number,
	h: number,
	params: Float32Array,
	twists: Float32Array,
	// (His uniform as cloth, if he is in it - see meshBody.ts inUniform - or
	// as painted on him, as the page draws him.)
	cloth = true,
): MeshDrawn | undefined => {
	const me = meshData();
	if (!me) {
		return undefined;
	}
	// (Or an official's or a coach's clothes made as cloth, or a player's
	// street clothes: see wearOf.)
	const outfit = cloth ? wearOf(look) : 0;
	const wear = outfit === 1 ? WEAR.uniform : WEAR.bare;
	// (His shorts as long as his season's: see hemOf - in clothes of his own
	// made as cloth, as they were made on him.)
	const hem = inOwnCloth(outfit) ? HEM_TODAY : hemOf(look);
	const rig = meshRig(b, st, body, hem, undefined, underJaw(look));
	const { rt, dn } = b.frame;
	const pts = meshPoints(rig.posed, body.H, {
		see: b.P,
		lens: lensOf(cam, st, px, ox, oy),
		rt,
		dn,
		toward: rig.toward,
		hem,
		flare: shortsFlareFor(hem),
		// (His shoes cut as his gear has them.)
		shoe: shoeShapeOf(look.gear?.cut),
		wear,
		outfit,
	});
	// His points, as numbers; how near and far he is, and his box. (As many
	// as meshPoints made.)
	const n = inStreetWear(outfit)
		? (streetIn(me, outfit)?.upTo ?? me.nBare)
		: inStaffWear(outfit)
			? me.streetFrom
			: outfit === 1
				? me.teeFrom
				: me.nBare;
	if (up.length < ROW * m.rows * 4) {
		up = new Float32Array(ROW * m.rows * 4);
	}
	// (Each painted where it is painted: see meshPoints.)
	const { scr, posP: pos, posT, nrm, away } = pts;
	let z0 = Infinity;
	let z1 = -Infinity;
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (let i = 0; i < n; i++) {
		const o = i * 12;
		const x = scr[i * 3]!;
		const y = scr[i * 3 + 1]!;
		const z = scr[i * 3 + 2]!;
		up[o] = x;
		up[o + 1] = y;
		up[o + 2] = z;
		up[o + 3] = nrm[i * 3]!;
		up[o + 4] = pos[i * 3]!;
		up[o + 5] = pos[i * 3 + 1]!;
		up[o + 6] = pos[i * 3 + 2]!;
		up[o + 7] = nrm[i * 3 + 1]!;
		up[o + 8] = posT[i * 3]!;
		up[o + 9] = posT[i * 3 + 1]!;
		up[o + 10] = posT[i * 3 + 2]!;
		up[o + 11] = nrm[i * 3 + 2]!;
		z0 = Math.min(z0, z);
		z1 = Math.max(z1, z);
		x0 = Math.min(x0, x);
		x1 = Math.max(x1, x);
		y0 = Math.min(y0, y);
		y1 = Math.max(y1, y);
	}
	const liftMost = Math.max(0, ...MESH_LIFT);
	z0 -= liftMost + 0.01;
	z1 += 0.01;
	const span = Math.max(1e-3, z1 - z0);
	const box = {
		x0: Math.max(0, Math.floor(x0 / MESH_SS) - 1),
		y0: Math.max(0, Math.floor(y0 / MESH_SS) - 1),
		x1: Math.min(w - 1, Math.ceil(x1 / MESH_SS) + 1),
		y1: Math.min(h - 1, Math.ceil(y1 / MESH_SS) + 1),
	};
	if (box.x1 < box.x0 || box.y1 < box.y0) {
		return undefined;
	}
	// The faces turned toward the camera (see meshPoints), in order.
	const kinds = me.all.kind;
	const nt = kinds.length;
	if (shownIx.length < nt * 3) {
		shownIx = new Uint16Array(nt * 3);
	}
	let shownN = 0;
	for (let t = 0; t < nt; t++) {
		if (!away[t] && !MESH_HIDDEN[kinds[t]!]) {
			shownIx[shownN++] = t * 3;
			shownIx[shownN++] = t * 3 + 1;
			shownIx[shownN++] = t * 3 + 2;
		}
	}

	meshPaintOf(rig);
	roomFor(gl, m, w, h);
	const W2 = w * MESH_SS;
	const H2 = h * MESH_SS;
	gl.activeTexture(gl.TEXTURE0 + unit("uV"));
	gl.bindTexture(gl.TEXTURE_2D, m.points);
	gl.texSubImage2D(
		gl.TEXTURE_2D,
		0,
		0,
		0,
		ROW,
		Math.ceil((n * PER_POINT) / ROW),
		gl.RGBA,
		gl.FLOAT,
		up,
	);
	// (Nothing bound that is being drawn on.)
	for (const name of ["uI", "uD", "uFeat", "uHairA"] as const) {
		gl.activeTexture(gl.TEXTURE0 + unit(name));
		gl.bindTexture(gl.TEXTURE_2D, m.blank);
	}

	// His faces, laid down.
	gl.bindFramebuffer(gl.FRAMEBUFFER, m.layFbo);
	gl.viewport(0, 0, W2, H2);
	gl.enable(gl.SCISSOR_TEST);
	gl.scissor(0, 0, W2, H2);
	gl.clearBufferuiv(gl.COLOR, 0, [0, 0, 0, 0]);
	gl.clearBufferfv(gl.DEPTH, 0, [1]);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LESS);
	gl.depthMask(true);
	gl.useProgram(m.lay);
	gl.uniform4f(m.ul.uBox, W2, H2, z0, span);
	gl.uniform1fv(m.ul.uLift, lifts);
	gl.bindVertexArray(m.vao);
	gl.bufferSubData(gl.ELEMENT_ARRAY_BUFFER, 0, shownIx, 0, shownN);
	gl.drawElements(gl.TRIANGLES, shownN, gl.UNSIGNED_SHORT, 0);
	gl.bindVertexArray(null);
	gl.disable(gl.DEPTH_TEST);

	// Painted and lit, a pixel of the sprite each.
	gl.bindFramebuffer(gl.FRAMEBUFFER, m.fbo);
	gl.viewport(0, 0, w, h);
	gl.scissor(0, 0, w, h);
	gl.clearBufferfv(gl.COLOR, 0, [0, 0, 0, 0]);
	gl.clearBufferuiv(gl.COLOR, 1, [0, 0, 0, 0]);
	gl.scissor(box.x0, box.y0, box.x1 - box.x0 + 1, box.y1 - box.y0 + 1);
	gl.useProgram(m.shade);
	gl.activeTexture(gl.TEXTURE0 + unit("uI"));
	gl.bindTexture(gl.TEXTURE_2D, m.ids);
	gl.activeTexture(gl.TEXTURE0 + unit("uD"));
	gl.bindTexture(gl.TEXTURE_2D, m.depth);
	// His face and hair, for his neck.
	const ft = look.faceTex ?? look.head?.tex;
	let faced = false;
	if (ft) {
		let t = m.faces.get(ft);
		if (!t) {
			gl.activeTexture(gl.TEXTURE0 + unit("uFeat"));
			const feat = tex(gl);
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
			gl.activeTexture(gl.TEXTURE0 + unit("uHairA"));
			const hair = tex(gl);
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
			t = { feat, hair };
			m.faces.set(ft, t);
		}
		gl.activeTexture(gl.TEXTURE0 + unit("uFeat"));
		gl.bindTexture(gl.TEXTURE_2D, t.feat);
		gl.activeTexture(gl.TEXTURE0 + unit("uHairA"));
		gl.bindTexture(gl.TEXTURE_2D, t.hair);
		faced = true;
	}
	const face = meshFaceOf(look, faced);
	gl.uniform4fv(m.u.uTex0, face.tex0);
	gl.uniform4fv(m.u.uTex1, face.tex1);
	gl.uniform4fv(m.u.uHair, face.hair);
	gl.uniform4fv(
		m.u.uOpt,
		inStaffWear(outfit)
			? staffOpt(look)
			: inStreetWear(outfit)
				? streetOpt(look)
				: outfit === 1
					? KIT_CLOTH_OPT
					: face.opt,
	);
	gl.uniform4fv(m.u.uP, params);
	gl.uniform3fv(m.u.uT, twists);
	gl.uniform4fv(m.u.uMK, mk);
	gl.uniform2f(m.u.uZ, z0, span);
	gl.drawArrays(gl.TRIANGLES, 0, 3);
	gl.disable(gl.SCISSOR_TEST);
	return { box };
};
