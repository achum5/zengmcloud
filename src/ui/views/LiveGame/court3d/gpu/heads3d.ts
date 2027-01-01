import type { PicCanvas } from "../canvases.ts";
import type { Neck } from "../neck.ts";
import type { HeadCast } from "../headCast.ts";
import {
	CAP,
	CAP_BAND_GLSL,
	capOnCast,
	capReach,
	peakOf,
	PEAK_OUT_GLSL,
	PEAK_UNDER,
} from "../capGeo.ts";
import {
	EAR_SWATCH,
	HEAD_POINT,
	type HeadDeep,
	IRIS,
	PIC_BEARD,
	PIC_LIP,
	PIC_CLOTH,
	PIC_HAIR,
	PIC_SKIN,
	PART3D,
} from "../headGeo.ts";
import type { GrownEar } from "../hairGrown.ts";
import {
	CARD_FILES,
	type CardsLod,
	cardsLod,
	cardsThin,
	scalpUnder,
	forgetCards,
	type HairCards,
	loadCards,
} from "../hairCards.ts";
import { STUBBLE_GLSL } from "../stubble.ts";
import { coarseHere } from "../here.ts";
import { LIT_GLSL } from "../lamps.ts";
import { REAL_CLOTH, REAL_HAIR, REAL_LIT, REAL_SKIN } from "../meshGl.ts";
import { SKIN_REGION_GLSL } from "../skin.ts";
import {
	beardDrop,
	type BeardsGl,
	beardsDraw,
	beardsOnto,
	noiseOnto,
} from "./beard3d.ts";
import {
	grownCut,
	grownGlsl,
	type HairDrawn,
	type HairsGl,
	hairsDraw,
	hairsOnto,
	massVaos,
} from "./hairGrown.ts";
import {
	type CardsDrawn,
	type CardsGl,
	cardsDraw,
	cardsReady,
	cardsOnto,
	cardsVao,
} from "./hairCards.ts";
import {
	castsDraw,
	castsDrop,
	type CastsGl,
	castsOnto,
	castsReady,
} from "./headCasts.ts";
import type { ShoeArt } from "../shoeArt.ts";
import { wearDrop, wearsDraw, type WearsGl, wearsOnto } from "./headWear.ts";
import { HEAD_OF } from "../meshOcclude.ts";
import type { OffHead } from "../evaluate.ts";
import type { OwnFit } from "../ownKit.ts";
import type { V3 } from "../poses.ts";
import { FACE_LIFT } from "../sculpt.ts";
import {
	attrib,
	buffer,
	compile,
	compileSoon,
	readFrom,
	type Prog,
} from "./gl.ts";
import {
	ownBind,
	ownBlock,
	ownInt,
	ownOne,
	ownPut,
	ownRows,
	ownSend,
	type OwnRows,
} from "./ownBlock.ts";
import {
	FACE_FOLDS_UNIT,
	FACE_UNITS_UNIT,
	faceBind,
	faceDrop,
	type FaceGl,
	faceOnto,
} from "./faceGl.ts";
import { MAN_BONES_UNIT, MAN_SHADE_GLSL } from "./men.ts";
import { type OnCard, putOn, takeOff, using } from "./turns.ts";
import { HAIR3D } from "../hair3d.ts";
import { LID_FACE } from "../faceReal.ts";
import { holdSize, letGoHeld } from "../held.ts";
import {
	RIG,
	RIG_FOLD_GLSL,
	RIG_GLSL,
	RIG_MOUTH_GLSL,
	rigAtRest,
	rigSeen,
} from "../faceRig.ts";
import { seenPx } from "../resolution.ts";

// THE MEN'S HEADS WITH DEPTH, ON THE GRAPHICS CARD (a trial - see look.ts
// `head3d`, headGeo.ts): each man's head a mesh of its own, made from his
// face's drawing, set on his neck and turned as his head is - there in the
// picture as the rest of him is (nearer or further than his own arm, a
// point at a time), lit by the building's lights as the rest of him is
// (see meshGl.ts realLit). In place of his head's picture stood up on a
// card (see scene.ts headsDraw), for a man whose face has one.

// (His face's drawing: crown to chin, 400 of its units, this many of his
// head's radius - see figure.ts drawHead.)
const FACE_TALL = 2.45;

// WHERE HIS HEAD IS AND HOW IT IS TURNED, in his own frame (forward, his
// side, up - feet): the middle of his face, and where a step across his
// face's drawing, down it and out of it toward whoever looks at it each
// take a point of his head (a faces.js unit each) - twelve numbers, into
// `out`. His skull as it is on his neck, and the middle of his head (see
// neck.ts); `size`: his head so much smaller than his drawing's, round the
// foot of its neck (see HeadDeep `size`).
export const headPose = (
	{ skull: { a, f, s: l }, middle: mid }: Pick<Neck, "skull" | "middle">,
	headR: number,
	out: Float32Array,
	size?: { k: number; y: number; z: number },
) => {
	const S0 = (FACE_TALL * headR) / 400;
	const k = size?.k ?? 1;
	const S = S0 * k;
	const lift = FACE_LIFT * headR;
	// (Smaller round the foot of his neck: that where it was.)
	const fy = size ? (1 - k) * S0 * size.y : 0;
	const fz = size ? (1 - k) * S0 * size.z : 0;
	out[0] = mid.f + a.f * lift - a.f * fy + f.f * fz;
	out[1] = mid.s + a.s * lift - a.s * fy + f.s * fz;
	out[2] = mid.u + a.u * lift - a.u * fy + f.u * fz;
	// (Across his face's drawing is his left; down it, down him; out of it,
	// the way he faces.)
	out.set([l.f * S, l.s * S, l.u * S], 3);
	out.set([-a.f * S, -a.s * S, -a.u * S], 6);
	out.set([f.f * S, f.s * S, f.u * S], 9);
};

// WHERE WHAT GOES ON HIS HEAD IS, OFF IT (see evaluate.ts OffHead), as that
// has it: as big as it is on his head, held as `pose`.
export const offPose = (
	{ by, at, down: d, out: o, far = 1 }: OffHead,
	pose: Float32Array,
): Float32Array => {
	const S = Math.hypot(pose[9]!, pose[10]!, pose[11]!);
	// (Across his face from the way it is down and out of it: his left, as he
	// has it on.)
	const x = {
		f: o.s * d.u - o.u * d.s,
		s: o.u * d.f - o.f * d.u,
		u: o.f * d.s - o.s * d.f,
	};
	const off = (k: keyof V3) =>
		at[k] - S * (by[0] * x[k] + by[1] * d[k] + by[2] * o[k]);
	const there = Float32Array.of(
		off("f"),
		off("s"),
		off("u"),
		x.f * S,
		x.s * S,
		x.u * S,
		d.f * S,
		d.s * S,
		d.u * S,
		o.f * S,
		o.s * S,
		o.u * S,
	);
	if (far < 1) {
		for (let i = 0; i < 12; i++) {
			there[i] = pose[i]! + (there[i]! - pose[i]!) * far;
		}
		for (let i = 3; i < 12; i += 3) {
			const k = S / (Math.hypot(there[i]!, there[i + 1]!, there[i + 2]!) || 1);
			for (let j = 0; j < 3; j++) {
				there[i + j]! *= k;
			}
		}
	}
	return there;
};

// Which of his head's meshes (see headGeo.ts HEAD_CELLS: the finest first)
// for a head so big on the picture (its radius, px): each so big, or
// bigger, the next finest. A head from the broadcast camera is mostly 4
// to 9 px round - 10 to 18 px across: his ears a pixel or two, his eyes
// less. Drawn with his head's next coarsest mesh there, each head was some
// 4,000 faces - his head, eyes, ears and nose 1,800, his hair's cards
// 1,500 to 3,200 more, his brows and beard in layers - over a hundred
// pixels or so: tens of faces a pixel, forty or more heads, four times the
// faces of all the bodies in the picture (2026-12-19, a game in the cloud:
// 150k faces a frame of heads against 35k of bodies; the card's time on a
// frame halved without the heads). A phone's card spends as long on a face
// over a pixel or two as on one over a dozen (see men.ts LOD_TALL): drawn
// at that size with his coarsest, no more of him than can be seen.
//
// (And his finest - his head and his hair 45,000 faces between them - on a
// phone only for a head more than that many across: its picture's pixels
// are three to a point of its screen, the finest there for one the size of
// a thumbnail, more faces than it had pixels. The team's bus, five of them
// close by in a picture 140 points across: 250,000 faces a frame.)
const FINEST = 40;
const FINEST_PHONE = 90;
const FINER = [coarseHere() ? FINEST_PHONE : FINEST, 14, 9] as const;
export const headLod = (r: number, meshes: number) => {
	let i = 0;
	while (i < FINER.length && seenPx(r) < FINER[i]!) {
		i += 1;
	}
	return Math.min(meshes - 1, i);
};
// A PHONE'S FACES SHARED OUT AMONG THEIR HEADS, as among their bodies (see
// men.ts shareFaces): a dozen and a half men in close - round the coach at a
// timeout - each head big enough for a mesh of thousands and his hair's
// cards on it, were over half of all the picture's faces (measured
// 2026-12-22: 150,000 of 271,000, a whole game from up high 180,000). So many
// between them, heads and hair's cards, and past it the next coarser for
// whoever has the most of them to each of his pixels, till they are within
// it - never the coarsest, which is for a few pixels. From up high they come
// nowhere near it.
export const PHONE_HEADS = 70_000;
// (One that had been a step coarser stays the one: not two turn about.)
const SHARE_HOLD = 1.2;
// Which mesh each is to be drawn with: `own`, by his size alone; `was`, the
// one he was last drawn with; `r`, his size; `last`, the coarsest he may be
// made; `faces`, what the `i`th costs with one.
export const shareHeads = (
	own: readonly number[],
	was: readonly number[],
	r: readonly number[],
	last: readonly number[],
	faces: (i: number, lod: number) => number,
	most: number,
): number[] => {
	const lods = own.slice();
	let all = 0;
	for (const [i, lod] of lods.entries()) {
		all += faces(i, lod);
	}
	while (all > most) {
		let next = -1;
		let top = 0;
		for (const [i, lod] of lods.entries()) {
			if (lod >= last[i]!) {
				continue;
			}
			const d =
				(faces(i, lod) / (r[i]! * r[i]!)) * (was[i]! > lod ? SHARE_HOLD : 1);
			if (d > top) {
				top = d;
				next = i;
			}
		}
		if (next < 0) {
			break;
		}
		all += faces(next, lods[next]! + 1) - faces(next, lods[next]!);
		lods[next]! += 1;
	}
	return lods;
};
// (His coarsest meshes - so many - on the card all the time, each with its
// cards: the finer ones only while he is close - see Tier.)
const ALWAYS_ON = 2;

// How much of the light from all round a point under his cap's peak it
// takes - all of the sky over him hidden - and of the lights over him where
// they are behind it.
const PEAK_SKY = 0.45;
const PEAK_LAMP = 0.9;
// (Made when first wanted: men.ts, whose numbers it reads, sets his head
// with this file's headPose.)
const vert = () => `#version 300 es
precision highp float;
precision highp int;
in vec3 aPos;
in vec3 aNor;
in vec4 aUv;
in float aBack;
uniform mat4 uView;
// Where he stands and which way he faces; the middle of his face in his
// frame, and his head's turn there (see headPose).
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
// His own shade on it from the rest of him as he is posed - his arm up
// over his face, his shoulder under his jaw - as the rest of him has it
// (see men.ts MAN_SHADE_GLSL): 1 - in his row of the men's numbers.
uniform int uShade;
// His cap's on (see capGeo.ts): its peak's shade over his eyes - the
// lights over him as realLit has them (see meshOcclude.ts keyWay), from the
// camera's right and the way to it in his frame (see FRAG).
uniform int uCap;
uniform mat3 uSee;
${LIT_GLSL}
// His eyeballs, and their irises (see FRAG): his lids ride on them, over
// the clear fronts of them (see faceReal.ts ballAt).
uniform vec4 uEye[2];
uniform float uIris[2];
out vec3 vN;
out vec4 vUv;
out float vBack;
out float vFace;
out vec2 vShade;
out vec3 vQ;
// (Where the point of him is now, his face as it is: see faceRig.ts - which
// of his lips' side of the line between them, how far his jaw has turned it,
// how his skin folds there; and how his skin has gone round it: see
// rigFrame.)
out vec3 vP;
out vec4 vRig;
out vec3 vAx;
out vec3 vAy;
${MAN_SHADE_GLSL}${CAP_BAND_GLSL}${PEAK_OUT_GLSL}${RIG_GLSL}
// A POINT OF HIS LID (so much his lid's, not his face's: see faceReal.ts
// LID_FACE) as his lids are now (see faceRig.ts rigLidsNow): his upper lid's
// edge down so far, his lower's up, the rest of each with it as much as it
// is his lid's - over his eyeball, standing off it as it did (and lifted a
// little clear of his cornea as it goes).
// (How far out of his eyeball's middle it is so far from it across - its
// cornea out of it, round his iris: see faceReal.ts ballAt.)
float rigBallZ(vec2 d, float r, float iris) {
	float d2 = dot(d, d);
	float q = d2 / (r * r);
	float z = q <= 1.0 ? r * sqrt(1.0 - q) : -r * (sqrt(q) - 1.0) * 1.5;
	float ir = min(iris, r * 0.9);
	float rc = max(r * 0.65, ir * 1.08);
	float cz = sqrt(r * r - ir * ir) - sqrt(rc * rc - ir * ir);
	return d2 < rc * rc ? max(z, cz + sqrt(rc * rc - d2)) : z;
}
vec3 rigLid(vec3 q, float lid) {
	int i = rigEyeOf(q.xy);
	vec2 tv = rigEyeAt(i, q.xy);
	float t = clamp(tv.x, 0.0, 1.0);
	vec2 now = rigLidsNow(i, t);
	float dv = (tv.y >= 0.0 ? now.x - rigLidEdge(i, 0, t) : now.y + rigLidEdge(i, 1, t)) * lid;
	vec2 xy = q.xy + rigEyeUp(i) * dv;
	vec4 b = uEye[i];
	float iris = i == 0 ? uIris[0] : uIris[1];
	if (b.w <= 0.0) {
		return vec3(xy, q.z);
	}
	float z0 = rigBallZ(q.xy - b.xy, b.w, iris);
	float z1 = rigBallZ(xy - b.xy, b.w, iris);
	return vec3(xy, q.z + (z1 - z0 + abs(dv) * ${RIG.lid.lift.toFixed(3)}) * lid);
}
// (What is seen of his eyeball: no more of it than his lids are open now - as
// far under their edges as it was - or his cheek pushed up over what they had
// covered of it leaves it bare under them.)
vec3 rigBall(vec3 q) {
	int i = rigEyeOf(q.xy);
	vec2 tv = rigEyeAt(i, q.xy);
	float t = clamp(tv.x, 0.0, 1.0);
	vec2 now = rigLidsNow(i, t);
	float hu = rigLidEdge(i, 0, t);
	float hl = rigLidEdge(i, 1, t);
	float v = min(max(tv.y, now.y - max(-hl - tv.y, 0.0)), max(now.x, now.y) + max(tv.y - hu, 0.0));
	vec2 xy = q.xy + rigEyeUp(i) * (v - tv.y);
	vec4 b = uEye[i];
	float iris = i == 0 ? uIris[0] : uIris[1];
	return b.w <= 0.0 ? q
		: vec3(xy, q.z + rigBallZ(xy - b.xy, b.w, iris) - rigBallZ(q.xy - b.xy, b.w, iris));
}
// (His skin under and over his lids never up over their edges as they are,
// whatever his cheeks and his brows do: pressed together there, a point so
// far off an edge at rest no less than a part of it off it now.)
const float RIG_PRESS = 0.35;
vec2 rigPress(vec2 q, vec2 p) {
	int i = rigEyeOf(q);
	vec4 e = uRig[4 + i];
	float wide = distance(e.xy, e.zw);
	if (wide < 1.0 || distance(q, (e.xy + e.zw) * 0.5) > wide * 1.2) {
		return p;
	}
	vec2 tv = rigEyeAt(i, q);
	float t = clamp(tv.x, 0.0, 1.0);
	float past = abs(tv.x - t) * wide;
	vec2 now = rigLidsNow(i, t);
	float v = rigEyeAt(i, p).y;
	float to = tv.y < 0.0
		? min(v, now.y + past - max(-tv.y - rigLidEdge(i, 1, t), 0.0) * RIG_PRESS)
		: max(v, now.x - past + max(tv.y - rigLidEdge(i, 0, t), 0.0) * RIG_PRESS);
	return p + rigEyeUp(i) * (to - v);
}
// The shade of his cap's peak on a point of his head below its band, q
// (faces.js units, see capGeo.ts): of the light from all round, as much
// as it hides of the sky in front of him; of the lights over him (key,
// the way to them, the same way), where it is between him and them.
vec2 peakShade(vec3 q, vec3 key) {
	float a = capAround(q);
	float t = a / ${CAP.peak.round.toFixed(3)};
	float under = q.y - capBand(a);
	if (abs(t) >= 1.0 || under <= 0.0) {
		return vec2(1.0);
	}
	float side = 1.0 - smoothstep(0.7, 1.0, abs(t));
	float far = ${CAP.peak.long.toFixed(1)} * peakOut(t);
	float sky = 1.0 - ${PEAK_SKY.toFixed(3)} * side * atan(far, under) * ${(2 / Math.PI).toFixed(4)};
	float lamp = 1.0;
	if (key.y < -0.05) {
		vec3 hit = q + key * (under / -key.y);
		float ah = capAround(hit);
		float th = ah / ${CAP.peak.round.toFixed(3)};
		float r = length(vec2(q.x, q.z - ${CAP.mid.toFixed(1)}));
		float past = length(vec2(hit.x, hit.z - ${CAP.mid.toFixed(1)})) - r;
		float over = smoothstep(-10.0, 2.0, past) *
			(1.0 - smoothstep(-10.0, 2.0,
				past - ${CAP.peak.long.toFixed(1)} * peakOut(th) * max(cos(ah), 0.0))) *
			(1.0 - smoothstep(0.8, 1.0, abs(th)));
		lamp = 1.0 - ${PEAK_LAMP.toFixed(3)} * over;
	}
	return vec2(sky, lamp);
}
void main() {
	vec3 q = aPos;
	// (His lids where they come into his face go with it; their edges, on his
	// eyeballs, don't.)
	float much = 1.0;
	if (abs(aBack - ${PART3D.lid.toFixed(2)}) < 0.02) {
		much = clamp((aUv.w - 1.0) / ${LID_FACE.toFixed(3)}, 0.0, 1.0);
		q = rigLid(q, 1.0 - much);
	}
	// (His eyeballs as they are: they turn in him - see FRAG.)
	if (abs(aBack - ${PART3D.ball.toFixed(2)}) < 0.05) {
		vP = rigBall(q);
		vAx = vec3(1.0, 0.0, 0.0);
		vAy = vec3(0.0, 1.0, 0.0);
		vRig = vec4(0.0);
	} else {
		// (Not looked for on the side of him turned well away: not seen.)
		much *= step(${RIG.away.toFixed(2)}, dot(uTurn * aNor, uSee[2]));
		float turn;
		rigFrame(q, much, vP, vAx, vAy, turn);
		if (aNor.z > 0.0 && dot(vP.xy - q.xy, vP.xy - q.xy) > 0.01) {
			vP.xy = rigPress(aPos.xy, vP.xy);
		}
		// (His lids never into his eyeballs, whatever his cheeks do.)
		if (abs(aBack - ${PART3D.lid.toFixed(2)}) < 0.02) {
			int i = rigEyeOf(q.xy);
			vec4 b = uEye[i];
			if (b.w > 0.0) {
				vP.z = max(vP.z, b.z + 0.35 + rigBallZ(vP.xy - b.xy, b.w, i == 0 ? uIris[0] : uIris[1]));
			}
		}
		vRig = vec4(rigLow(q), turn, rigFolds * much);
	}
	vec3 p = uMid + uTurn * vP;
	vN = uTurn * rigFaces(aNor, vAx, vAy, vRig.y);
	vShade = uShade == 1 ? manShade(p, normalize(vN), ${HEAD_OF}) : vec2(1.0);
	if (uCap == 1) {
		// (The way to the lights over him, in his head's frame.)
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 key = lampWay(uLamps[0].xyz, uSee[2], uSee[0], up);
		vShade *= peakShade(aPos, normalize(transpose(uTurn) * key));
	}
	vUv = aUv;
	vBack = aBack;
	vFace = aNor.z;
	vQ = abs(aBack - ${PART3D.ball.toFixed(2)}) < 0.05 ? vP : aPos;
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
// (A point of what is drawn on his skin within this of his skin's color is
// his skin: an eye, a line of his face, no more than cloth. Or of his
// skin's own color, darker and redder - his lips - each of its red, green
// and blue more than so much of his skin's, and less than so much, none
// more than so much apart from the others.)
const SKIN_NEAR = 0.22;
// (Its red its green's to so much: what a byte of a dark skin's tells.)
const SKIN_SHARE = [0.45, 1.12, 0.45, 0.02] as const;
// WHERE A FACE HAS EACH OF ITS OWN (faces.js's, his head's frame - see
// headGeo.ts HEAD_MID): the tip of his nose, and how far round it it is
// all nose, and to none; each cheek, and how far across it and up and
// down; his brow - where it starts above his eyes, and is all brow.
const HEAD_REGIONS = {
	nose: [0, 62, 14, 34],
	cheek: [72, 74, 46, 38],
	brow: [-15, -45],
} as const;
// His face's drawing on him where he faces as his face does, the sides of
// his head plain (see headGeo.ts plainAt) where he faces so far from it -
// between, the one into the other.
const FACE_SIDE = [0.35, 0.75] as const;
// (His face as finely as it is shaped - see FRAG - where it faces out of
// him so much, from either way of working it out, over so much: all but
// edge on, so his jaw's underside is as smooth as his cheek over it, not
// his mesh's own rows creased along it.)
const FINE_TURN = [0.0, 0.35] as const;
// The fine of his face (see headGeo.ts HeadDeep.bump) in the light on it,
// on a head so big on the picture (its radius, px) - all of it from so
// big.
const FINE_R = [10, 24] as const;
const pic = (v: number) => (v / 255).toFixed(3);
// (A part's drawn lines on it where it faces ahead so much - see FRAG.)
const PART_INK = [0.3, 0.65] as const;
// (All of them seen from so near straight ahead of him.)
const PART_AHEAD = [0.8, 0.97] as const;
// (His eyeball in the light on it so much as round as it is, the rest as
// the face round it - not grey down its side, seen side on.)
const EYE_ROUND = 0.5;
// (A sculpted head's eyeball - see headSculpt.ts - lit so much as if it
// faced ahead as his face does.)
const EYE_FLAT = 0.5;
// A REAL EYE (see faceReal.ts): the white of it - a little of his skin's
// color in it, not paper white - pink into its inner corner (his skin's
// color there so much: darker skin, darker there); his iris his own color
// (see HeadEye `c`), its fibres - so many round it - lighter and darker by
// so much, lighter round his pupil, so much darker out to its edge from
// so far out; his pupil so much of it across (a man's 3.5 mm of 11.7, in
// daylight).
const REAL_EYE = {
	white: [214, 206, 194] as const,
	skin: 0.12,
	pink: [196, 122, 112] as const,
	pinkSkin: 0.45,
	fibres: 26,
	fibre: 0.14,
	collar: 1.18,
	limbus: 0.42,
	limbusFrom: 0.78,
	pupil: 0.32,
};
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec4 vUv;
in float vBack;
in float vFace;
in vec2 vShade;
in vec3 vQ;
in vec3 vP;
in vec4 vRig;
in vec3 vAx;
in vec3 vAy;
uniform sampler2D uPic;
uniform sampler2D uBump;
// His eyeballs (see headGeo.ts HeadEye): the middle of each in his head
// and how big round (none: 0), how big round his iris on it.
uniform vec4 uEye[2];
uniform float uIris[2];
// (Real eyes' - see faceReal.ts: his irises' color.)
uniform vec3 uIrisC;
// (The picture's across, the fine's - and how much of the fine.)
uniform float uBumpU;
uniform float uFine;
uniform mat3 uTurn;
// The camera's right, down and toward it, in his frame (see men.ts).
uniform mat3 uSee;
uniform vec3 uTint;
uniform vec3 uSkin;
uniform int uReal;
// How worked up he is: his sweat, his flush (see skin.ts heatAt).
uniform float uHeat;
// His hair grown out of his head (see hairGrown.ts): its color, and 1 -
// under it his scalp, the roots of it, his skin showing through it where
// it thins out; 2, under his cards; 3, cards thinner and shorter down a
// fade; 0, his hair as painted.
uniform vec4 uGrown;
// (His scalp under it, so much of its color: see hairCards.ts scalpUnder.)
uniform float uUnder;
// (Under his cards his skin, so much - between his cornrows; a part
// shaved in along the side of his head - out so far to his side (its
// sign, which side), so high, half as wide, back to: see hairCards.ts
// CARD_FILES.)
uniform float uBare;
uniform vec4 uPart;
// The stubble on his face (see stubble.ts): what of his skin it leaves, how
// much of it it covers (none: 0); where his nose, his mouth, his chin are,
// how much of it is single hairs.
uniform vec4 uStubble;
uniform vec4 uStubbleAt;
// (On his scalp too, his head shaved or faded: how much, how soft,
// what it leaves.)
uniform vec3 uScalp;
// His head seen small (see Far): his picture without its finest level, its
// fine without its two finest - and what of the finest is read as it is
// (his ears' strip and his face's parts, beside each other) on uInset: the
// picture's size, the inset's, and where the inset's ears and parts are
// on the picture (their texels' corner, less where each is on the inset).
uniform int uFar;
uniform sampler2D uInset;
uniform vec4 uInsetAt;
uniform vec4 uInsetOff;
out vec4 oCol;
// (The finest of his picture as it is, at uv - where the inset has it,
// from so far on.)
vec4 asDrawn(vec2 uv, vec2 off) {
	return uFar == 1
		? textureLod(uInset, (uv * uInsetAt.xy - off) / uInsetAt.zw, 0.0)
		: textureLod(uPic, uv, 0.0);
}
// (His skin as on the picture: its top right - see headGeo.ts EAR_SWATCH.)
vec3 picSkin() {
	return uFar == 1
		? texelFetch(uInset, ivec2(${EAR_SWATCH - 1}, 0), 0).rgb
		: texelFetch(uPic, ivec2(textureSize(uPic, 0).x - 1, 0), 0).rgb;
}
${REAL_LIT}// (Where the glint in his eyes is from: over him, in a game; in a room of
// its own, his key light - see lamps.ts.)
vec3 glintWay() {
	return uLamps[1].w > 0.5
		? lampWay(uLamps[0].xyz, uSee[2], uSee[0], vec3(0.0, 0.0, 1.0))
		: vec3(0.0, 0.0, 1.0);
}
${grownGlsl(false, "texture", "picSkin()")}${RIG_GLSL}${RIG_MOUTH_GLSL}${RIG_FOLD_GLSL}${STUBBLE_GLSL}
const vec3 IRIS_C = vec3(${IRIS.c.map(pic).join(", ")});
const vec3 IRIS_RING = vec3(${IRIS.ring.map(pic).join(", ")});
const vec3 IRIS_PUPIL = vec3(${IRIS.pupilC.map(pic).join(", ")});
const vec3 GLINT_C = vec3(${IRIS.glint.c.map(pic).join(", ")});
const vec3 SCLERA = vec3(${REAL_EYE.white.map(pic).join(", ")});
const vec3 CARUNCLE = vec3(${REAL_EYE.pink.map(pic).join(", ")});
// WHERE ON HIS HEAD HIS SKIN IS ITS OWN (see skin.ts SKIN_REGIONS): his
// ears; his nose, his cheeks, his brow, where a face has them - see
// HEAD_REGIONS - on the front of him.
vec4 headRegion(float face, vec3 q) {
	if (abs(vBack + 1.0) < 0.1) {
		// (Its foot, in the side of his head, as that is.)
		return mix(${SKIN_REGION_GLSL.plain}, ${SKIN_REGION_GLSL.ear}, clamp(vUv.z, 0.0, 1.0));
	}
	float nose = face * (1.0 - smoothstep(${HEAD_REGIONS.nose[2].toFixed(1)}, ${HEAD_REGIONS.nose[3].toFixed(1)},
		length(q.xy - vec2(${HEAD_REGIONS.nose[0].toFixed(1)}, ${HEAD_REGIONS.nose[1].toFixed(1)}))));
	float cheek = face * (1.0 - smoothstep(0.4, 1.0, length(
		(vec2(abs(q.x), q.y) - vec2(${HEAD_REGIONS.cheek[0].toFixed(1)}, ${HEAD_REGIONS.cheek[1].toFixed(1)}))
			/ vec2(${HEAD_REGIONS.cheek[2].toFixed(1)}, ${HEAD_REGIONS.cheek[3].toFixed(1)}))));
	float brow = face * smoothstep(${HEAD_REGIONS.brow[0].toFixed(1)}, ${HEAD_REGIONS.brow[1].toFixed(1)}, q.y);
	vec4 r = mix(${SKIN_REGION_GLSL.plain}, ${SKIN_REGION_GLSL.brow}, brow);
	r = mix(r, ${SKIN_REGION_GLSL.cheek}, cheek);
	return mix(r, ${SKIN_REGION_GLSL.nose}, nose);
}
void main() {
	// (His mouth open - see faceRig.ts rigMouth: on the front of him, the
	// point of him at rest seen here and his picture there - or the inside
	// of his mouth.)
	float rpx = length(fwidth(vP));
	vec3 rq = vQ;
	vec4 ruv = vUv;
	vec3 gap = vec3(0.0);
	float inside = 0.0;
	float lip = vRig.x;
	if (abs(vBack) < 0.5) {
		inside = rigMouth(vP, rq, lip, gap, rpx);
		ruv.xy += (rq.xy - vQ.xy) * uRig[3].zw;
	}
	// (His skin - see skin.ts: his sweat's patches where they are on his
	// head, feet.)
	skinHeat = uHeat;
	skinAt = rq * length(uTurn[0]);
	skinPx = length(fwidth(skinAt));
	// (The sides of his head under the back of it on the picture - behind
	// his ears, the back of him, with no beard: see PIC_BEARD.)
	float front = smoothstep(${FACE_SIDE[0]}, ${FACE_SIDE[1]}, vFace);
	float behind = step(0.5, vBack);
	float back = max(vBack - behind, 0.0);
	vec4 side = texture(uPic, ruv.zw + vec2(0.0, 0.5));
	// (Under his jaw, forward of his ears - the back of him there too, see
	// headGeo.ts JAW - his beard kept on.)
	float shorn = behind * (1.0 - smoothstep(-10.0, 15.0, rq.z)) *
		smoothstep(${pic(PIC_BEARD - 22)}, ${pic(PIC_BEARD - 8)}, side.a) *
		smoothstep(0.0, 0.1, (1.0 - side.a) * ${(255 / (PIC_SKIN - PIC_BEARD)).toFixed(4)});
	vec3 skin = picSkin();
	side = mix(side, vec4(skin, 1.0), shorn);
	vec4 ahead = texture(uPic, ruv.xy);
	// (His skin, where stubble may be: not his hair, a band - nor his lips.)
	float bearded = mix(
		smoothstep(0.6, 0.95, side.a),
		smoothstep(${(PIC_LIP / 255).toFixed(4)}, 1.0, ahead.a),
		front
	);
	vec4 t = mix(mix(side, ahead, front), texture(uPic, ruv.zw), back);
	// (An ear: its color off its own strip of the picture, as it is - not
	// from a smaller copy of the picture, there blurred into what is beside
	// it, where its color changes fast across it: dark lines round its bowl
	// and down its root.)
	// (How much of the light the rest of an ear, a nose keeps off it here:
	// off the light on it, not out of its color - its skin still skin, deep
	// in a nostril, and no shine in there.)
	float dim = 0.0;
	if (vBack < -0.5) {
		t = asDrawn(vUv.xy, uInsetOff.xy);
		dim = clamp(1.0 - t.g / max(skin.g, 0.02), 0.0, 1.0);
		t.rgb = skin;
	}
	// (A part of his face, its own object - see headGeo.ts PART3D: his
	// skin, the lines drawn there on it where it faces ahead - all of them
	// seen from in front - not smeared down its sides; or the drawing's
	// own color there all over it. Darker as its kit has it - a nostril.)
	// (Or his eyeball, a real eye's - see faceReal.ts eyeMesh: its white,
	// a little of his skin's color in it, pink into its inner corner -
	// his skin's there, so much - shaded under his lids, into its
	// corners.)
	float eyeball = 0.0;
	if (abs(vBack - ${PART3D.back.toFixed(2)}) < 0.1 || abs(vBack - ${PART3D.ball.toFixed(2)}) < 0.1) {
		if (abs(vBack - ${PART3D.ball.toFixed(2)}) < 0.1) {
			eyeball = 1.0;
			dim = 0.0;
			vec3 white = mix(SCLERA, skin, ${REAL_EYE.skin.toFixed(3)});
			vec3 pink = mix(CARUNCLE, skin, ${REAL_EYE.pinkSkin.toFixed(3)});
			t = vec4(mix(white, pink, clamp(vUv.w - 2.0, 0.0, 1.0)) * (1.0 - clamp(vUv.z, 0.0, 1.0)), 1.0);
		} else {
			// (Off the picture as it is, not a smaller copy of it: the drawing
			// lies across its steep sides, which would take a blurred one.)
			vec4 d = asDrawn(vUv.xy, uInsetOff.zw);
			float ahead = smoothstep(${PART_AHEAD[0]}, ${PART_AHEAD[1]}, dot(transpose(uTurn) * uSee[2], vec3(0.0, 0.0, 1.0)));
			float ink = vUv.w > 0.5 ? 1.0 :
				max(smoothstep(${PART_INK[0]}, ${PART_INK[1]}, vFace), ahead);
			t = vec4(mix(skin, d.rgb, ink), 1.0);
			dim = 0.0;
			if (vUv.w < 0.9) {
				dim = clamp(vUv.z, 0.0, 1.0);
			} else {
				// (The crease over his lid a fold of skin: redder, not grey.)
				t.rgb *= pow(vec3(1.0 - clamp(vUv.z, 0.0, 1.0)), vec3(0.7, 1.08, 1.2));
			}
		}
	}
	// (What light does get in there redder, through his skin: see headGeo.ts
	// FOLD - and next to none deep in a nostril.)
	vec3 c = t.rgb * vec3(1.0 + 0.3 * dim, 1.0, 1.0 - 0.12 * dim) *
		(1.0 - 0.6 * smoothstep(0.5, 0.74, dim));
	// (Under his hair grown out of him: his scalp dark with its roots where
	// it is thick, his skin where it thins out - its hairs over it.)
	float grown = 0.0;
	if (uGrown.w > 0.5 && vBack > -0.5 && abs(vBack - ${PART3D.back.toFixed(2)}) >= 0.1) {
		grown = grownAt(uPic, ruv, vBack, vFace, rq, 0.0, uGrown.rgb);
		if (t.a > ${pic((PIC_HAIR + PIC_CLOTH) / 2)}) {
			float fair = smoothstep(0.25, 0.7, dot(uGrown.rgb, vec3(0.3, 0.59, 0.11)));
			vec3 under = uGrown.rgb * uUnder;
			// (Solid once his hair is thick, his skin through it toward his
			// hairline.)
			float cover = smoothstep(0.03, uGrown.w > 2.5 ? 0.6 : 0.95, grown);
			if (uGrown.w > 2.5) {
				// (A short cut's - see hairCards.ts THIN. Where no card lies on him - down a fade, past his hairline -
				// hairs cut to his skin: specks of them, fewer and fewer, as
				// lit as the ends of his hair; as many as there are on
				// average, where a speck is smaller than a pixel.)
				float bare = 1.0 - smoothstep(0.3, 0.6, grown);
				vec3 k = floor(rq * 1.3);
				float n = fract(sin(dot(k, vec3(12.9898, 78.233, 37.719))) * 43758.5453);
				float speck = step(1.0 - cover, n);
				float fw = clamp(length(fwidth(rq)) * 1.3 - 0.4, 0.0, 1.0);
				cover = mix(cover, mix(speck, cover, fw) * mix(0.9, 1.0, cover), bare);
				under = mix(under, uGrown.rgb * mix(0.7, 0.8, fair), bare);
			}
			under = mix(under, skin * 0.88, uBare);
			c = mix(c, under, cover);
			if (uPart.z > 0.0) {
				float k = smoothstep(abs(uPart.x) - 6.0, abs(uPart.x) + 6.0, rq.x * sign(uPart.x)) *
					(1.0 - smoothstep(uPart.z * 0.5, uPart.z, abs(rq.y - uPart.y))) *
					smoothstep(uPart.w - 6.0, uPart.w + 6.0, rq.z);
				c = mix(c, skin, k);
				grown *= 1.0 - k;
			}
		}
	}
	// (His stubble: see stubble.ts.)
	// (His scalp in the shade of hair cut to it is skin still, however dark.)
	float shaded = 1.0;
	if (vBack > -0.5) {
		float px = length(fwidth(rq));
		float bareOf = 1.0 - clamp(grown, 0.0, 1.0);
		if (uStubble.w > 0.0) {
			float s = stubbleAt(rq, (transpose(uTurn) * normalize(vN)).y / length(uTurn[1]), px) *
				bearded * bareOf;
			c *= 1.0 - s * (1.0 - uStubble.rgb);
		}
		if (uScalp.x > 0.0) {
			shaded = 1.0 - scalpShadeAt(rq, px) * step(${pic((PIC_HAIR + PIC_CLOTH) / 2)}, t.a) * bareOf * (1.0 - uScalp.z);
			c *= shaded;
		}
	}
	// HIS EYES: through the opening of each, his eyeball (see headGeo.ts
	// HeadEye) - what of it the way from the camera through here meets
	// first, his iris on the front of it, ahead of him whichever way he is
	// seen, shaded under his lid as the white of it is on the picture.
	float em = 0.0;
	vec3 en = vec3(0.0);
	float glint = 0.0;
	if (uEye[0].w + uEye[1].w > 0.0) {
		em = eyeball > 0.5 ? 1.0 : texture(uBump, vec2(ruv.x * uBumpU, ruv.y)).b * front * (1.0 - behind);
	}
	if (em > 0.004) {
		bool first = uEye[1].w <= 0.0 ||
			(uEye[0].w > 0.0 && distance(vQ.xy, uEye[0].xy) <= distance(vQ.xy, uEye[1].xy));
		vec4 ball = first ? uEye[0] : uEye[1];
		float iris = first ? uIris[0] : uIris[1];
		// (In its own frame: deeper than it is round - see IRIS.deep - but
		// a real eye's, as round as it is.)
		vec3 view = normalize(transpose(uTurn) * uSee[2]);
		vec3 squash = vec3(1.0, 1.0, eyeball > 0.5 ? 1.0 : ${(1 / IRIS.deep).toFixed(4)});
		// (Turned in him the way he looks - see faceRig.ts rigGaze: the
		// front of it, his iris, that way.)
		vec3 gz = rigGaze();
		vec3 gx = normalize(cross(vec3(0.0, 1.0, 0.0), gz));
		mat3 gm = mat3(gx, cross(gz, gx), gz);
		vec3 toward = normalize(transpose(gm) * normalize(view * squash));
		vec3 rel = transpose(gm) * ((vQ - ball.xyz) * squash);
		float r = ball.w;
		float b = dot(toward, rel);
		float disc = b * b - (dot(rel, rel) - r * r);
		float far = sqrt(max(disc, 0.0)) - b;
		en = disc >= 0.0 ? (rel + toward * far) / r : normalize(rel - toward * b);
		float d = 9.0;
		vec2 across = vec2(0.0);
		// (His cornea: the clear front of it, rounder, standing out of it
		// round his iris - his iris seen through it.)
		float ir = min(iris, r * 0.9);
		float rc = max(r * ${IRIS.cornea.toFixed(3)}, ir * 1.08);
		float limbus = sqrt(r * r - ir * ir);
		float cz = limbus - sqrt(rc * rc - ir * ir);
		vec3 relc = rel - vec3(0.0, 0.0, cz);
		float bc = dot(toward, relc);
		float dc = bc * bc - (dot(relc, relc) - rc * rc);
		if (dc >= 0.0) {
			float nearC = sqrt(dc) - bc;
			vec3 hc = relc + toward * nearC;
			if (hc.z + cz > limbus && (disc < 0.0 || nearC >= far)) {
				en = hc / rc;
				d = length(hc.xy) / ir;
				across = hc.xy;
			}
		}
		en = gm * en;
		float lid = eyeball > 0.5 ? 1.0 - clamp(vUv.z, 0.0, 1.0) : clamp(max(c.r, max(c.g, c.b)) / ${pic(IRIS.white)}, 0.0, 1.0);
		vec3 ic = d < ${IRIS.pupil.toFixed(3)} && eyeball < 0.5
			? IRIS_PUPIL
			: mix(IRIS_C, IRIS_RING, smoothstep(${IRIS.rimFrom.toFixed(3)}, 1.0, d));
		if (eyeball > 0.5) {
			// (A real eye's - see REAL_EYE: its own color, its fibres out
			// from his pupil, lighter round it, a dark ring round its edge;
			// his pupil, its edge soft.)
			float a = atan(across.y, across.x);
			float fibre = 0.5 + 0.5 * sin(a * ${REAL_EYE.fibres.toFixed(1)} + 2.0 * sin(a * 7.0));
			vec3 own = uIrisC * mix(1.0 - ${REAL_EYE.fibre.toFixed(3)}, 1.0 + ${REAL_EYE.fibre.toFixed(3)}, fibre);
			own *= mix(${REAL_EYE.collar.toFixed(3)}, 1.0, smoothstep(${REAL_EYE.pupil.toFixed(3)}, 0.75, d));
			own *= mix(1.0, ${REAL_EYE.limbus.toFixed(3)}, smoothstep(${REAL_EYE.limbusFrom.toFixed(3)}, 1.0, d));
			ic = mix(IRIS_PUPIL, own, smoothstep(${(REAL_EYE.pupil - 0.05).toFixed(3)}, ${(REAL_EYE.pupil + 0.03).toFixed(3)}, d));
		}
		c = mix(c, ic * lid, em * (1.0 - smoothstep(0.95, 1.08, d)));
		// (The light over him, off the front of it - its way out, in his
		// head. Lit round as a ball, not as deep as it is: its white
		// not grey.)
		vec3 shine = normalize(en * squash);
		vec3 key = normalize(normalize(transpose(uTurn) * glintWay()) + view * 0.8);
		glint = em * lid * (1.0 - smoothstep(1.0, 1.2, d)) *
			pow(max(dot(reflect(-view, shine), key), 0.0), ${IRIS.glint.sharp.toFixed(1)});
	}
	// (The inside of his mouth, where his lips have come apart - see
	// faceRig.ts rigInside.)
	vec3 mouthN = vec3(0.0, 0.0, 1.0);
	float wet = 0.0;
	if (inside > 0.0) {
		c = mix(c, rigInside(vP, gap, normalize(transpose(uTurn) * uSee[2]), rpx, mouthN, wet), inside);
	}
	// (His skin: near his skin's color, or his skin's darker and redder -
	// his lips, a freckle - not a line drawn on it.)
	vec3 sq = c / (shaded * max(uSkin, vec3(0.02)));
	float sLo = min(sq.r, min(sq.g, sq.b));
	float sHi = max(sq.r, max(sq.g, sq.b));
	bool skinLike = distance(c, uSkin) < ${SKIN_NEAR}
		|| (sLo > ${SKIN_SHARE[0]} && sHi < ${SKIN_SHARE[1]} && sHi - sLo < ${SKIN_SHARE[2]} && sq.r >= sq.g - ${SKIN_SHARE[3]});
	int mat = t.a > ${pic((PIC_SKIN + PIC_HAIR) / 2)}
		? (skinLike ? ${REAL_SKIN} : ${REAL_CLOTH})
		: t.a > ${pic((PIC_HAIR + PIC_CLOTH) / 2)} ? ${REAL_HAIR} : ${REAL_CLOTH};
	if (em > 0.5) {
		mat = ${REAL_CLOTH};
	}
	if (uGrown.w > 0.5 && t.a > ${pic((PIC_HAIR + PIC_CLOTH) / 2)} && (grown >= 0.5 || mat == ${REAL_HAIR})) {
		mat = grown < 0.5 ? ${REAL_SKIN} : uGrown.w > 1.5 ? ${REAL_CLOTH} : ${REAL_HAIR};
	}
	if (inside > 0.5) {
		mat = ${REAL_CLOTH};
	}
	vec3 n = normalize(vN);
	// (The front of him as finely as it is shaped, the way it faces at each
	// pixel of his drawing - his nose's bridge round, not a line down it
	// where his mesh turns from one side of it to the other; not his ears,
	// nor the back of his head, nor where the front of him turns away to
	// meet it - his mesh's own there, no seam.)
	if (uFine > 0.0 && vBack > -0.5) {
		vec2 q = texture(uBump, vec2(ruv.x * uBumpU, ruv.y)).rg * ${(255 / 127).toFixed(6)} -
			${(128 / 127).toFixed(6)};
		vec3 fn = vec3(q, sqrt(max(0.0, 1.0 - dot(q, q))));
		float fine = uFine * (1.0 - behind) *
			smoothstep(${FINE_TURN[0].toFixed(3)}, ${FINE_TURN[1].toFixed(3)}, min(fn.z, vFace));
		// (His skin folded where it is pushed together: see faceRig.ts
		// rigFold.)
		if (vRig.z + vRig.w > 0.02 && mat == ${REAL_SKIN}) {
			vec3 fold = rigFold(rq.xy, vRig.zw, rpx) * fine;
			fn = normalize(fn - vec3(fold.xy, 0.0) * fn.z);
			c *= 1.0 - fold.z;
		}
		// (Between his lips - one of his mesh's faces from the one to the
		// other - as the lip it is goes; else, and at the corners of his
		// mouth, as his skin has gone there.)
		vec3 now = rigFaces(fn, vAx, vAy, vRig.y);
		float mid = 1.0 - smoothstep(0.75, 1.0, abs(rq.x - uRig[0].x) / max(uRig[0].z, 1.0));
		if (mid > 0.0 && inside < 1.0 && vRig.x > 0.002 && vRig.x < 0.998 && uRig[16].w > 0.5) {
			vec3 lp;
			vec3 lx;
			vec3 ly;
			float turn;
			rigFrameOf(rq, lip, 1.0, lp, lx, ly, turn);
			now = mix(now, rigFaces(fn, lx, ly, turn), mid);
		}
		n = normalize(mix(n, normalize(uTurn * now), fine));
	}
	// (The inside of his mouth: lit as what is seen of it faces.)
	if (inside > 0.0) {
		n = normalize(mix(n, normalize(uTurn * mouthN), inside));
		vec3 key = normalize(glintWay() + uSee[2] * 0.8);
		glint = max(glint, inside * wet * pow(max(dot(reflect(-uSee[2], normalize(uTurn * mouthN)), key), 0.0), 40.0));
	}
	// (A real eye's lid where it comes into his face - see faceReal.ts
	// LID_FACE: so much as his face is there, no seam round it.)
	if (abs(vBack - ${PART3D.back.toFixed(2)}) < 0.1 && vUv.w > 1.0) {
		vec2 q = texture(uBump, vec2(vUv.x * uBumpU, vUv.y)).rg * ${(255 / 127).toFixed(6)} -
			${(128 / 127).toFixed(6)};
		vec3 fn = vec3(q, sqrt(max(0.0, 1.0 - dot(q, q))));
		n = normalize(mix(n, normalize(uTurn * rigFaces(fn, vAx, vAy, vRig.y)), clamp((vUv.w - 1.0) / ${LID_FACE.toFixed(3)}, 0.0, 1.0)));
	}
	// (His eyeball round, where it is seen.)
	if (em > 0.004) {
		n = normalize(mix(n, normalize(uTurn * en), em * ${EYE_ROUND.toFixed(2)}));
	}
	// (A sculpted head's eyeball - see headSculpt.ts: a ball of its own, a
	// glint of the light over him off it; lit not quite as round as it is,
	// its white not grey round its sides.)
	if (vBack < -1.5) {
		vec3 key = normalize(glintWay() + uSee[2] * 0.8);
		glint = pow(max(dot(reflect(-uSee[2], n), key), 0.0), ${IRIS.glint.sharp.toFixed(1)});
		n = normalize(mix(n, normalize(uTurn * vec3(0.0, 0.0, 1.0)), ${EYE_FLAT.toFixed(2)}));
		mat = ${REAL_CLOTH};
	}
	// (A sheet of him - a lock of hair - seen from behind; not his ears,
	// each with its own back - see headGeo.ts earMeshes - nor the back of
	// him, a sliver of its inside seen past his jaw lit as if it faced out.)
	if (vBack > -0.5 && behind < 0.5 && dot(n, uSee[2]) < -0.25) {
		n = -n;
	}
	// (Never quite edge on where he is seen: round the edge of his jaw his
	// points face a little past it, a bright line of glancing light along
	// it.)
	n = normalize(n - uSee[2] * min(dot(n, uSee[2]) - 0.22, 0.0));
	// (His skin's own there, and his work's flush in it: see skin.ts.)
	if (mat == ${REAL_SKIN}) {
		skinRegion = headRegion(front * (1.0 - behind), rq);
		c = toneThere(c * 255.0, skinRegion, skinHeat) / 255.0;
	}
	if (uReal == 1) {
		c = realLit(
			c * 255.0,
			n,
			uSee[2],
			uSee[0],
			vec3(0.0, 0.0, 1.0),
			mat,
			vShade * (1.0 - dim) * (1.0 - dim)
		) / 255.0;
	} else {
		c *= 1.0 - dim;
	}
	c = mix(c, GLINT_C, ${IRIS.glint.k.toFixed(3)} * glint);
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;

// HIS CAP (see capGeo.ts): its crown his head's own mesh stood off it from
// its band up, its peak a mesh of its own - posed, lit and in his own shade
// as his head is.
const capVert = () => `#version 300 es
precision highp float;
precision highp int;
in vec3 aPos;
in vec3 aNor;
in vec4 aUv;
in float aBack;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
uniform int uShade;
out vec3 vN;
out vec3 vQ;
out vec3 vUp;
out float vKind;
out vec2 vShade;
${MAN_SHADE_GLSL}${CAP_BAND_GLSL}
void main() {
	vec3 q = aPos;
	// (0 the crown - a point of his head; the peak's top or underside.)
	vKind = aBack < -1.5 ? -aBack : 0.0;
	if (vKind < 0.5) {
		float up = capBand(capAround(q)) - q.y;
		q += aNor * mix(${CAP.hug.toFixed(1)}, ${CAP.stand.toFixed(1)}, smoothstep(0.0, ${CAP.rise.toFixed(1)}, up));
	}
	vQ = aPos;
	vUp = aNor;
	vec3 p = uMid + uTurn * q;
	vN = uTurn * aNor;
	vShade = uShade == 1 ? manShade(p, normalize(vN), ${HEAD_OF}) : vec2(1.0);
	float c = cos(uAt.w);
	float s = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * c + p.y * s,
		uAt.y + p.x * s - p.y * c,
		uAt.z + p.z,
		1.0
	);
}`;
const CAP_FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vQ;
in vec3 vUp;
in float vKind;
in vec2 vShade;
uniform mat3 uSee;
uniform vec3 uTint;
uniform int uReal;
// Its crown's color, its panels', its button's (0 - 1).
uniform vec3 uCrown;
uniform vec3 uPanel;
uniform vec3 uTrim;
// His team's logo, and where it is on the front of the crown: its middle
// and its size (faces.js units) - none (0 0 0 0).
uniform sampler2D uCrest;
uniform vec4 uCrestAt;
out vec4 oCol;
${CAP_BAND_GLSL}${REAL_LIT}
void main() {
	vec3 c = uCrown;
	if (vKind < 0.5) {
		float a = capAround(vQ);
		float above = capBand(a) - vQ.y;
		if (above < 0.0) {
			discard;
		}
		// (The gap over its strap, at the back.)
		vec2 g = vec2(vQ.x / ${CAP.gap.wide.toFixed(1)}, above / ${CAP.gap.tall.toFixed(1)});
		if (abs(a) > 2.2 && dot(g, g) < 1.0) {
			discard;
		}
		c = mix(uCrown, uPanel, smoothstep(${(CAP.front - 0.03).toFixed(3)}, ${(CAP.front + 0.03).toFixed(3)}, abs(a)));
		if (uCrestAt.z > 0.0 && abs(a) < 1.2) {
			vec2 uv = (vQ.xy - uCrestAt.xy) / uCrestAt.zw + 0.5;
			if (uv.x > 0.0 && uv.y > 0.0 && uv.x < 1.0 && uv.y < 1.0) {
				vec4 l = texture(uCrest, uv);
				c = c * (1.0 - l.a) + l.rgb;
			}
		}
		c = mix(c, uTrim, smoothstep(${(CAP.button - 0.0012).toFixed(4)}, ${(CAP.button + 0.0006).toFixed(4)}, -normalize(vUp).y));
	} else if (vKind > ${(-PEAK_UNDER - 0.5).toFixed(1)}) {
		c *= 0.8;
	}
	vec3 n = normalize(vN);
	// (Its lining, seen in under its band.)
	if (dot(n, uSee[2]) < 0.0) {
		n = -n;
		if (vKind < 0.5) {
			c *= 0.3;
		}
	}
	if (uReal == 1) {
		c = realLit(c * 255.0, n, uSee[2], uSee[0], vec3(0.0, 0.0, 1.0), ${REAL_CLOTH}, vShade) / 255.0;
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, 1.0);
}`;

// (Where each of a head's numbers is read from, in every program that
// draws it: one vertex array serves them all.)
const LOCS = ["aPos", "aNor", "aUv", "aBack"] as const;
// WHAT IS HIS OWN OF WHAT HIS HEAD IS DRAWN BY - where he is, his face as
// it is now, his eyes, his hair - in a block of his own, all of theirs sent
// the card in one go (see ownBlock.ts): not two dozen of them told the
// card one by one for each head, forty to sixty heads in a frame (Alex
// 2026-12-19: so much smoother with the drawn heads on).
const HEAD_OWN = [
	"uAt",
	"uMid",
	"uTurn",
	"uMRow",
	"uCap",
	"uSee",
	"uLamps",
	"uEye",
	"uIris",
	"uIrisC",
	"uBumpU",
	"uFine",
	"uSkin",
	"uHeat",
	"uGrown",
	"uUnder",
	"uBare",
	"uPart",
	"uStubble",
	"uStubbleAt",
	"uScalp",
	"uFar",
	"uInsetAt",
	"uInsetOff",
	"uRig",
	"uCut",
	"uCut2",
	"uEar",
] as const;
const HEAD_BINDING = 2;
const NONE3 = [0, 0, 0] as const;
const NONE4 = [0, 0, 0, 0] as const;

type Lod = {
	// (None while it is off the card - see Tier.)
	vao?: WebGLVertexArrayObject;
	bufs?: WebGLBuffer[];
	n: number;
	head: number;
	// His hair's triangles, grown out of them (see hairGrown.ts).
	hair?: { vao: WebGLVertexArrayObject; n: number };
};
// His hair's cards (see hairCards.ts), a mesh of them on the card.
type CardsOn = { vao: WebGLVertexArrayObject; n: number; bufs: WebGLBuffer[] };
type Made = {
	// (The games on the card that show him: see turns.ts.)
	on: OnCard;
	// His whole picture and the fine of it - not while he is small (see
	// Far), if he has that.
	full?: { tex: WebGLTexture; bump: WebGLTexture };
	far?: Far;
	// His eyeballs, for uEye, uIris and uIrisC (see FRAG).
	eye: Float32Array;
	iris: Float32Array;
	irisC: Float32Array;
	// (What is on the card all the time he is.)
	bufs: WebGLBuffer[];
	// His head's meshes, the finest first; his hair's cards, each of the
	// meshes of them (see cardsOf).
	lods: Lod[];
	cards: (CardsOn | undefined)[];
	// What of them is on the card only while he is close, and where it is
	// kept meanwhile (see Tier).
	tiers: Tier[];
	parked?: Blob;
	// His ear, as his grown hair is cut round it (see hairGrown.ts).
	ear?: GrownEar;
	// His hair's finest cards, laid when first wanted (see fineCards).
	fine?: Fine;
	// His cap's peak, and his team's logo for its crown (see capGeo.ts).
	peak?: Lod;
	// (How far out his head is, for a cap's peak to go on: see capGeo.ts.)
	reach: Float32Array;
	seen: number;
	// (How big his head was drawn when last it was - the biggest first,
	// his close-up parts come in: see headsCloseIn.)
	r?: number;
	// (Which of his meshes he was last to be drawn with, and the faces of
	// each of them with its hair's cards: see shareHeads.)
	lod?: number;
	faces: number[];
};
// (Close when last drawn; his head as made, once it is in - or none to be
// had.)
type Near = {
	seen: number;
	deep?: HeadDeep;
	none?: boolean;
	// (Asked for ahead of everybody else's.)
	first?: boolean;
};
type CastCap = {
	// (His cast with his hair pressed in under it.)
	under: HeadCast;
	crown: Lod;
	peak: Lod;
	bufs: WebGLBuffer[];
	seen: number;
};
export type HeadsGl = {
	prog: Prog;
	// (Each head's own of what it is drawn by, a block each: see HEAD_OWN.)
	own: OwnRows;
	// (Its program, asked for with the rest - see headsOnto: undefined while
	// still being made, null if it can't be.)
	cap: () => Prog | null | undefined;
	crests: WeakMap<PicCanvas, WebGLTexture>;
	// (Caps on heads seen small: see capGeo.ts capOnCast.)
	castCaps: Map<HeadCast, CastCap>;
	made: Map<HeadDeep, Made>;
	frame: number;
	// Their beards, real hair (see beard3d.ts).
	beards: BeardsGl;
	// What they wear on their heads (see headWear.ts).
	wears: WearsGl;
	// The casts of heads made small (see headCasts.ts), and those of them
	// whose heads as made are here, while they are close (see nearOf).
	casts: CastsGl;
	near: Map<HeadDeep, Near>;
	// Their hair grown out of their heads (see hairGrown.ts), and the noise
	// its hairs are cut from (made when first wanted).
	hairs: HairsGl;
	noise?: WebGLTexture;
	// (What their faces move by: see faceGl.ts.)
	face?: FaceGl;
	// Their hair in cards (see hairCards.ts).
	cards: CardsGl;
	// The heads whose close-up parts are on the card as soon as each is
	// drawn at all, and kept there (see Tier): the lead-in's men it cuts in
	// close on, from anywhere - not every head in the building. (Alex's
	// friend's iPhone 15, 2026-12-10: forty-odd heads' close-up parts held
	// on the card all through the pregame show, 54 MB, the phone's browser
	// closing the page there game after game. The starters' headshots ask
	// for their own: see headsCloseReady.)
	hold?: readonly HeadDeep[];
};
// (One made small held, his head as made is too: see nearOf.)
const held = (h: HeadsGl, deep: HeadDeep) =>
	!!h.hold?.some((d) => d === deep || h.near.get(d)?.deep === deep);
// (A head not drawn for so many frames is let go - unless its page copy
// already is: see onCardIn.)
const KEPT = 600;

// HIS HAIR'S FINEST CARDS ONLY WHILE HE IS SEEN THAT CLOSE. Drawn only
// with his head some 40 px across or more (see FINER) - a close-up, a
// replay - they are two thirds of all his hair's: some 0.7 MB a man, 35 MB
// of a game's heads kept on a phone's card all game, never drawn there at
// the size its picture is, and counting against what its page may have
// (see letGoOfPage). So they are laid again, the same, from what they were
// laid from (see hairCards.ts cardsBuild) the first time he is that close
// - the next finest drawn in the meantime, while his cut's file comes in -
// and let go of once he has not been, a while.
type Fine = {
	id: string;
	src: NonNullable<HairCards["src"]>;
	got?: { vao: WebGLVertexArrayObject; n: number; bufs: WebGLBuffer[] };
	seen: number;
};
// (So many times the faces of the next finest, about.)
const FINE_CARDS = 3;
// (Let go of after so many draws without them - a minute or so.)
const FINE_KEPT = 7200;
// The finest mesh of each cut's file, while any man's are wanted: the
// rest of the file let go of (see hairCards.ts forgetCards).
const fineKits = new Map<string, { L?: CardsLod; seen: number }>();
const fineCards = (gl: WebGL2RenderingContext, h: HeadsGl, f: Fine) => {
	f.seen = h.frame;
	if (f.got) {
		return f.got;
	}
	let k = fineKits.get(f.id);
	if (!k) {
		const mine: { L?: CardsLod; seen: number } = { seen: h.frame };
		k = mine;
		fineKits.set(f.id, mine);
		void loadCards(f.id).then(
			(kit) => {
				mine.L = kit?.lods[0];
				forgetCards(f.id);
			},
			() => undefined,
		);
	}
	k.seen = h.frame;
	if (!k.L) {
		return undefined;
	}
	const v = cardsVao(gl, cardsLod(f.src.scalp, k.L, f.id, f.src.flip));
	f.got = v;
	return v;
};
const fineDrop = (gl: WebGL2RenderingContext, f: Fine | undefined) => {
	if (f?.got) {
		gl.deleteVertexArray(f.got.vao);
		for (const b of f.got.bufs) {
			gl.deleteBuffer(b);
		}
		f.got = undefined;
	}
};

// HIS HEAD'S PAGE COPY LET GO OF ONCE THE CARD HAS IT: its picture, the
// fine of it, its meshes - some 50 MB of a game's heads, kept twice over all
// game, page and card. A phone's browser counts all the page holds, and
// past a line (a quarter of what the phone lets a page have) it clears
// through all of the page's memory every other time it clears any: each a
// stop of the frames (see letGo.ts) - from the middle of a game on, with
// 3D Heads on. So once on the card his head is kept there (not let go of
// after KEPT unseen), and drawn only by the card that has it: anywhere
// else (a card lost, made again) he has his head's drawing, as before 3D
// Heads. (Not a head his hair is drawn over - see hair3d.ts, which reads
// its meshes when it is first wanted.)
const onCardIn = new WeakMap<HeadDeep, HeadsGl>();
const NO_POINTS = new Float32Array(0);
const NO_IDX = new Uint16Array(0);
const NO_BYTES = new Uint8Array(0);
const letGoOfPage = (h: HeadsGl, deep: HeadDeep) => {
	if (deep.bare || HAIR3D.on) {
		return;
	}
	onCardIn.set(deep, h);
	// (No longer counted as the page's: what is left of him off the card is
	// his parked close-up parts - see Made parked.)
	letGoHeld(deep);
	deep.pic = { w: deep.pic.w, h: deep.pic.h, data: new Uint8ClampedArray(0) };
	deep.bump = { w: deep.bump.w, h: deep.bump.h, data: new Uint8Array(0) };
	deep.meshes = deep.meshes.map((m) => ({
		cell: m.cell,
		points: NO_POINTS,
		idx: NO_IDX,
		ears: { points: NO_POINTS, idx: NO_IDX },
	}));
	// (And his hair's cards: some 1.5 MB a man, on the card already.)
	if (deep.cards) {
		deep.cards = {
			...deep.cards,
			lods: deep.cards.lods.map(() => ({ points: NO_BYTES, idx: NO_IDX })),
		};
	}
};
// HEADS MADE BEFORE THEY ARE DRAWN, so many a frame: each of the scene's
// heads with depth (see letGoOfPage) - the crew's behind the camera, the
// bench's out of the picture - had his page copy kept as long as he was
// never drawn, some 2 MB a man, 30 MB of a game's on a phone. Made as for
// a head drawn small (his close-up parts parked, as they are for any head
// not close: see Tier; on, for a man the lead-in holds them for: see
// HeadsGl hold) - and his page copy let go of.
// (How many.)
export const headsAhead = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	deeps: Iterable<HeadDeep>,
	most: number,
): number => {
	if (HAIR3D.on) {
		return 0;
	}
	let n = 0;
	for (const deep of deeps) {
		if (n >= most) {
			break;
		}
		// (Nor one made small: only his cast on the page.)
		if (deep.close || deep.bare) {
			continue;
		}
		const had = h.made.get(deep);
		if (had) {
			using(gl, had.on);
			continue;
		}
		if (onCardIn.has(deep)) {
			continue;
		}
		madeOn(gl, h, deep, 0);
		letGoOfPage(h, deep);
		n += 1;
	}
	return n;
};
// Whether his head with depth can be drawn by this card's heads (none made
// yet: undefined) - not if it is on another card only.
export const deepDrawable = (
	h: HeadsGl | null | undefined,
	deep: HeadDeep,
): boolean => {
	// (Made small: any card's, his cast kept on the page - once what draws it
	// is made.)
	if (deep.close) {
		return !!h && castsReady(h.casts);
	}
	const on = onCardIn.get(deep);
	return on === undefined || (on === h && on.made.has(deep));
};
// (The picture it is colored from, and the fine of it: their own places
// among the card's.)
const UNIT = 0;
const BUMP_UNIT = 1;
// (And the finest of a small head's picture, as it is - see Far.)
const INSET_UNIT = 2;

// HIS HEAD'S CLOSE-UP PARTS ON THE CARD ONLY WHILE HE IS CLOSE. His finer
// meshes (see FINER) and their hair's cards, and the finest of his picture
// and of its fine (see Far), are drawn only with his head so big on the
// picture - in a broadcast's play on a phone hardly ever (half the heads
// there under 8 px round, one in a hundred over 16) - but were on the card
// all game: some 1.3 MB a man, more than half of all a game's heads had
// there. A phone's browser counts the card's memory with the page's, and
// past a line (a quarter of what the phone lets a page have) it clears
// through all of it every time it clears any - each a stop of the frames.
// So each is on the card only while he is close, or nearly (see Tier
// ask), and kept meanwhile in a Blob - whose bytes a phone's browser keeps
// outside the page, not counted against it - read back and put on the
// card as it was when he comes near (the next coarsest drawn till then, a
// frame or two), and let go of once he has not been, a while.
type Piece = { off: number; len: number };
type Tier = {
	// Its mesh of his head (which of Made lods); its hair's cards (which of
	// Made cards), if they are its own; his whole picture and its fine, if
	// it brings them - where each is among his parked bytes, in that order.
	li: number;
	cards?: number;
	tex?: boolean;
	pieces: Piece[];
	// Asked for with his head so big on the picture (its radius, px); the
	// last frame it was.
	ask: number;
	near: number;
	// Off the card; being read back; read back, to be put on the card; on
	// it.
	state: "off" | "asked" | "in" | "on";
	got?: ArrayBuffer[];
	// (Counts its asks - what comes in for one let go of since is not
	// wanted - and its reads that failed: not asked again after a few.)
	ticket: number;
	failed: number;
};
// (Asked for from so much of the size each is first drawn at - see FINER:
// there by the time he is that big, as he comes nearer.)
const ASK_EARLY = 0.75;
// (Kept so many draws after he was last that close - ten seconds or so.)
const CLOSE_KEPT = 600;

// HIS HEAD DRAWN SMALL: from his picture without its finest level, and its
// fine without its two finest (copies of the rest of the card's own) -
// all a head so small reads of them. Each point of it is read off a smaller
// copy of them, the card picking it by how many of their texels a pixel
// of the picture spans: up to FAR_R, at least two of the back of his head's
// (half the front's - see headGeo.ts backAt) and four of the fine's, at
// worst - so never the finest of either. What is read as it is, the
// finest level whatever his size (his ears, his face's parts - see
// headGeo.ts EAR_SWATCH, PART3D - and his skin's color: see FRAG asDrawn,
// picSkin), that much of it on an inset of its own. Some 0.6 MB a man
// less; his whole picture back with the rest of his close-up parts (see
// Tier) from TEX_ASK.
type Far = {
	pic: WebGLTexture;
	bump: WebGLTexture;
	inset: WebGLTexture;
	// (See FRAG uInsetAt, uInsetOff.)
	at: [number, number, number, number];
	off: [number, number, number, number];
};
// (The picture's texels a faces.js unit, the front of his head's - see
// faces.ts DEEP; the back's half that.)
const PIC_SCALE = 0.6;
// Up to how big a head (radius, px) is drawn from Far exactly as from all
// of it: a pixel spans the back's texels at this size - a texel stretched
// across a pixel's diagonal, at worst, as his head turns away from its
// picture (half of it), and a card's sum of that as far short of the
// true one as is allowed (see the OpenGL ES 3.0 spec, 3.8.10: half again)
// - two of them.
const FAR_R = ((PIC_SCALE / 2) * (400 / FACE_TALL)) / (2 * 2);
// (His whole picture asked for from this big.)
const TEX_ASK = 0.8 * FAR_R;

const texParams = (gl: WebGL2RenderingContext, mips: boolean) => {
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		mips ? gl.LINEAR_MIPMAP_LINEAR : gl.LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
};
// His whole picture, and its fine - on their own units.
const fullOf = (
	gl: WebGL2RenderingContext,
	deep: HeadDeep,
	pic: ArrayBufferView,
	bump: ArrayBufferView,
): NonNullable<Made["full"]> => {
	const tex = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		deep.pic.w,
		deep.pic.h,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(pic.buffer, pic.byteOffset, pic.byteLength),
	);
	gl.generateMipmap(gl.TEXTURE_2D);
	texParams(gl, true);
	const b = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0 + BUMP_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, b);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGB8,
		deep.bump.w,
		deep.bump.h,
		0,
		gl.RGB,
		gl.UNSIGNED_BYTE,
		new Uint8Array(bump.buffer, bump.byteOffset, bump.byteLength),
	);
	gl.generateMipmap(gl.TEXTURE_2D);
	texParams(gl, true);
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	return { tex, bump: b };
};
// (A copy of the card's own `full`, w x h, from its level `from` on: each
// level as it is there.)
const farCopy = (
	gl: WebGL2RenderingContext,
	full: WebGLTexture,
	w: number,
	h: number,
	from: number,
	format: number,
) => {
	const fb = gl.createFramebuffer();
	const far = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, far);
	readFrom(gl, fb, () => {
		for (let l = from; ; l++) {
			const lw = Math.max(1, w >> l);
			const lh = Math.max(1, h >> l);
			gl.framebufferTexture2D(
				gl.READ_FRAMEBUFFER,
				gl.COLOR_ATTACHMENT0,
				gl.TEXTURE_2D,
				full,
				l,
			);
			gl.copyTexImage2D(gl.TEXTURE_2D, l - from, format, 0, 0, lw, lh, 0);
			if (lw === 1 && lh === 1) {
				break;
			}
		}
	});
	gl.deleteFramebuffer(fb);
	texParams(gl, true);
	return far;
};
// The inset (see Far): the picture's right EAR_SWATCH columns, all the way
// down - his ears' and his skin's colors - then where his face's parts
// read it (and a texel round: the card's own reading of a point, a
// fraction off), as they are.
const insetOf = (gl: WebGL2RenderingContext, deep: HeadDeep) => {
	const { w: pw, h: ph, data } = deep.pic;
	let x0 = pw;
	let y0 = ph;
	let x1 = -1;
	let y1 = -1;
	// (His face's parts are drawn with his ears - see headGeo.ts withParts.)
	for (const p of deep.meshes.flatMap((m) => [m.points, m.ears.points])) {
		for (let o = 0; o + HEAD_POINT <= p.length; o += HEAD_POINT) {
			if (Math.abs(p[o + 10]! - PART3D.back) < 0.1) {
				const x = Math.floor(p[o + 6]! * pw - 0.5);
				const y = Math.floor(p[o + 7]! * ph - 0.5);
				x0 = Math.min(x0, x);
				x1 = Math.max(x1, x + 1);
				y0 = Math.min(y0, y);
				y1 = Math.max(y1, y + 1);
			}
		}
	}
	x0 = Math.max(0, x0 - 1);
	y0 = Math.max(0, y0 - 1);
	x1 = Math.min(pw - 1, x1 + 1);
	y1 = Math.min(ph - 1, y1 + 1);
	const pa = x1 >= x0 ? x1 - x0 + 1 : 0;
	const pd = y1 >= y0 ? y1 - y0 + 1 : 0;
	const iw = EAR_SWATCH + pa;
	const px = new Uint8Array(iw * ph * 4);
	for (let y = 0; y < ph; y++) {
		px.set(
			data.subarray((y * pw + pw - EAR_SWATCH) * 4, (y * pw + pw) * 4),
			y * iw * 4,
		);
		if (y < pd) {
			px.set(
				data.subarray(((y0 + y) * pw + x0) * 4, ((y0 + y) * pw + x0 + pa) * 4),
				(y * iw + EAR_SWATCH) * 4,
			);
		}
	}
	const tex = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		iw,
		ph,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		px,
	);
	texParams(gl, false);
	return {
		inset: tex,
		at: [pw, ph, iw, ph] as Far["at"],
		off: [pw - EAR_SWATCH, 0, x0 - EAR_SWATCH, y0] as Far["off"],
	};
};

// (His head's mesh `lod` on the card: its points, his ears' after his
// head's.)
const meshOn = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	lod: Lod,
	all: Float32Array,
	order: Uint16Array,
) => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const pts = buffer(gl, all);
	const stride = HEAD_POINT * 4;
	attrib(gl, h.prog, "aPos", pts, 3, stride, 0);
	attrib(gl, h.prog, "aNor", pts, 3, stride, 12);
	attrib(gl, h.prog, "aUv", pts, 4, stride, 24);
	attrib(gl, h.prog, "aBack", pts, 1, stride, 40);
	const idx = buffer(gl, order, gl.ELEMENT_ARRAY_BUFFER);
	gl.bindVertexArray(null);
	lod.vao = vao;
	lod.bufs = [pts, idx];
};
const cardsDrop = (gl: WebGL2RenderingContext, c: CardsOn | undefined) => {
	if (c) {
		gl.deleteVertexArray(c.vao);
		for (const b of c.bufs) {
			gl.deleteBuffer(b);
		}
	}
};
const askFor = (m: Made, t: Tier) => {
	const parked = m.parked;
	if (t.state !== "off" || !parked || t.failed >= 3) {
		return;
	}
	t.state = "asked";
	t.ticket += 1;
	const ticket = t.ticket;
	void Promise.all(
		t.pieces.map((p) => parked.slice(p.off, p.off + p.len).arrayBuffer()),
	).then(
		(got) => {
			if (t.ticket === ticket) {
				t.got = got;
				t.state = "in";
			}
		},
		() => {
			if (t.ticket === ticket) {
				t.failed += 1;
				t.state = "off";
			}
		},
	);
};
const put = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	m: Made,
	deep: HeadDeep,
	t: Tier,
) => {
	const got = t.got;
	t.got = undefined;
	if (t.state !== "in" || !got) {
		return;
	}
	meshOn(
		gl,
		h,
		m.lods[t.li]!,
		new Float32Array(got[0]!),
		new Uint16Array(got[1]!),
	);
	let k = 2;
	if (t.cards !== undefined) {
		m.cards[t.cards] = cardsVao(gl, {
			points: new Uint8Array(got[k]!),
			idx: new Uint16Array(got[k + 1]!),
		});
		k += 2;
	}
	if (t.tex) {
		m.full = fullOf(
			gl,
			deep,
			new Uint8Array(got[k]!),
			new Uint8Array(got[k + 1]!),
		);
	}
	t.state = "on";
};
const letGo = (gl: WebGL2RenderingContext, m: Made, t: Tier) => {
	t.ticket += 1;
	t.got = undefined;
	if (t.state === "on") {
		const lod = m.lods[t.li]!;
		if (lod.vao) {
			gl.deleteVertexArray(lod.vao);
		}
		for (const b of lod.bufs ?? []) {
			gl.deleteBuffer(b);
		}
		lod.vao = undefined;
		lod.bufs = undefined;
		if (t.cards !== undefined) {
			cardsDrop(gl, m.cards[t.cards]);
			m.cards[t.cards] = undefined;
		}
		if (t.tex && m.full) {
			gl.deleteTexture(m.full.tex);
			gl.deleteTexture(m.full.bump);
			m.full = undefined;
		}
	}
	t.state = "off";
};
// HIS CLOSE-UP PARTS PUT ON THE CARD AS THEY COME IN (see Tier) - so many
// a frame, the biggest heads' first, of those drawn in it - once all of the
// frame is drawn (see scene.ts). Put in the middle of drawing it - three a
// frame, each his whole picture and its fine made smaller on the card - a
// phone's card stopped the picture it was drawing to take them, and the
// page's own frame went 20 to 70 ms (Alex's iPhone, 2026-12-08/09: "bodies"
// on the slow frames, six of them made smaller). Drawn the frame after, the
// next finest till then, as before. (How many.)
export const headsCloseIn = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	most: number,
): number => {
	let n = 0;
	while (n < most) {
		let best: [Made, HeadDeep, Tier] | undefined;
		let bestR = -Infinity;
		for (const [deep, m] of h.made) {
			// (Drawn in this frame - or the one before it, a frame drawn in
			// two: see focus.ts.)
			if (h.frame - m.seen > 2 || (m.r ?? 0) <= bestR) {
				continue;
			}
			for (const t of m.tiers) {
				if (t.state === "in") {
					best = [m, deep, t];
					bestR = m.r ?? 0;
					break;
				}
			}
		}
		if (!best) {
			break;
		}
		put(gl, h, best[0], best[1], best[2]);
		// (Never left as it was: see put.)
		if (best[2].state === "in") {
			best[2].state = "off";
		}
		n += 1;
	}
	return n;
};
// THE CLOSE-UP PARTS OF THOSE HEADS NOT CLOSE NOW LET GO OF (see Tier) - those
// the lead-in held (see HeadsGl hold), its close-ups' and headshots'. (How
// many heads'.)
export const headsCloseLetGo = (gl: WebGL2RenderingContext, h: HeadsGl) => {
	let n = 0;
	for (const m of h.made.values()) {
		let any = false;
		for (const t of m.tiers) {
			if (t.state !== "off" && h.frame - t.near > 1) {
				letGo(gl, m, t);
				any = true;
			}
		}
		n += any ? 1 : 0;
	}
	return n + nearLetGo(gl, h, 1);
};
// WHETHER THESE HEADS HAVE ALL THEIR CLOSE-UP PARTS ON THE CARD (see Tier) -
// asked for, and put on the card as they come in, till they have: for a
// picture of them taken once (the lead-in's headshots). (A head not made
// yet is made with all it is drawn at.)
export const headsCloseReady = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	deeps: readonly HeadDeep[],
) => {
	let ready = true;
	for (const one of deeps) {
		// (Made small: his head as made in, if it can be, and on the card -
		// it, and all its close-up parts.)
		let deep = one;
		if (one.close) {
			const near = nearOf(h, one, true);
			if (!near.deep) {
				ready &&= near.none === true;
				continue;
			}
			deep = near.deep;
			if (!h.made.has(deep)) {
				madeOn(gl, h, deep, 0);
				letGoOfPage(h, deep);
			}
			ready = hairIn(gl, h, deep) && ready;
		}
		const m = h.made.get(deep);
		for (const t of m?.tiers ?? []) {
			askFor(m!, t);
			put(gl, h, m!, deep, t);
			ready &&= t.state === "on" || t.failed >= 3;
		}
	}
	gl.bindVertexArray(null);
	return ready;
};

// ALL ITS PROGRAMS ASKED FOR AT ONCE: the heads', and those of all that
// may go on them - a cap, beards, hair grown or in cards - each made while
// the card goes on drawing (see gl.ts compileSoon), under black (see
// Court3D's warming), not the first time a head with one is in sight: on a
// phone each a frame or more of the card's own, there and then - the
// lead-in's first heads with depth in, Alex's iPhone 2026-12-09, six of them
// made in one frame a second and a half after the picture came up.
export const headsOnto = (gl: WebGL2RenderingContext): HeadsGl | undefined => {
	const { block, srcs } = ownBlock("Head", HEAD_OWN, [vert(), FRAG]);
	const prog = compile(gl, srcs[0]!, srcs[1]!, LOCS);
	const own = prog && ownRows(gl, prog.p, block, HEAD_BINDING);
	return prog && own
		? {
				prog,
				own,
				cap: compileSoon(gl, capVert(), CAP_FRAG, LOCS),
				beards: beardsOnto(gl),
				wears: wearsOnto(gl),
				crests: new WeakMap(),
				castCaps: new Map(),
				casts: castsOnto(gl),
				near: new Map(),
				hairs: hairsOnto(gl),
				cards: cardsOnto(gl),
				made: new Map(),
				frame: 0,
			}
		: undefined;
};
const drop = (gl: WebGL2RenderingContext, m: Made) => {
	fineDrop(gl, m.fine);
	for (const t of m.tiers) {
		letGo(gl, m, t);
	}
	if (m.full) {
		gl.deleteTexture(m.full.tex);
		gl.deleteTexture(m.full.bump);
	}
	if (m.far) {
		gl.deleteTexture(m.far.pic);
		gl.deleteTexture(m.far.bump);
		gl.deleteTexture(m.far.inset);
	}
	for (const b of m.bufs) {
		gl.deleteBuffer(b);
	}
	for (const l of m.lods) {
		if (l.vao) {
			gl.deleteVertexArray(l.vao);
		}
		for (const b of l.bufs ?? []) {
			gl.deleteBuffer(b);
		}
		if (l.hair) {
			gl.deleteVertexArray(l.hair.vao);
		}
	}
	for (const c of m.cards) {
		cardsDrop(gl, c);
	}
	if (m.peak) {
		gl.deleteVertexArray(m.peak.vao!);
	}
};
// EVERY HEAD'S FINEST HAIR LET GO OF AT ONCE (see fineCards): those the
// lead-in's close-ups and headshots wanted, not kept on into the game (see
// men.ts menFineLetGo). Laid again the next time he is that close.
// (How many.)
export const headsFineLetGo = (gl: WebGL2RenderingContext, h: HeadsGl) => {
	let n = 0;
	for (const m of h.made.values()) {
		if (m.fine?.got) {
			fineDrop(gl, m.fine);
			n += 1;
		}
	}
	fineKits.clear();
	return n;
};
export const headsDrop = (gl: WebGL2RenderingContext, h: HeadsGl) => {
	for (const m of h.made.values()) {
		takeOff(m.on);
	}
	h.near.clear();
	castsDrop(gl, h.casts);
	castCapDrop(gl, h, -1);
	if (h.face) {
		faceDrop(gl, h.face);
	}
	if (h.noise) {
		gl.deleteTexture(h.noise);
	}
	gl.deleteProgram(h.prog.p);
	const cap = h.cap();
	if (cap) {
		gl.deleteProgram(cap.p);
	}
};
const make = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	deep: HeadDeep,
	// (How big his head is on the picture, its radius in px.)
	r: number,
): Omit<Made, "on"> => {
	let full: Made["full"] = fullOf(gl, deep, deep.pic.data, deep.bump.data);
	const bufs: WebGLBuffer[] = [];
	const ear = deep.grown && (deep.mass?.ear ?? deep.cards?.ear);
	// (His hair's mass round his skull, each of its meshes - see
	// hairMass.ts.)
	const masses = deep.grown && deep.mass ? massVaos(gl, deep.mass) : [];
	for (const mv of masses) {
		bufs.push(...mv.bufs);
	}
	// (Or its cards - see hairCards.ts: the finest of them when first
	// wanted, if there is a next finest to draw till then - see fineCards. Not
	// a head made small's: here only while he is close, all of it.)
	const fine =
		!deep.far &&
		deep.first === undefined &&
		deep.grown &&
		deep.cards?.src &&
		deep.cards.lods.length > 2
			? { id: deep.cards.id, src: deep.cards.src, seen: h.frame }
			: undefined;
	const src = deep.grown && deep.cards ? deep.cards.lods : [];
	const nm = deep.meshes.length;
	// (His ears with his head, after it.)
	const meshes = deep.meshes.map((m) => {
		const all = new Float32Array(m.points.length + m.ears.points.length);
		all.set(m.points);
		all.set(m.ears.points, m.points.length);
		const at = m.points.length / HEAD_POINT;
		const order = new Uint16Array(m.idx.length + m.ears.idx.length);
		order.set(m.idx);
		for (let i = 0; i < m.ears.idx.length; i++) {
			order[m.idx.length + i] = m.ears.idx[i]! + at;
		}
		return { all, order, head: m.idx.length };
	});
	// HIS CLOSE-UP PARTS (see Tier): each of his meshes but the coarsest
	// (see ALWAYS_ON), with its own cards - the coarsest's on the card all
	// the time, drawn with them - and with the last of them, his whole
	// picture and its fine, if he can be drawn without them (see Far: not
	// with his hair's mass, drawn off his picture as it is; nor a sculpted
	// head). Not a head whose page copy is kept (see letGoOfPage), nor one
	// made small (as his hair, above).
	const parks = nm > 1 && !deep.bare && !HAIR3D.on && deep.first === undefined;
	// (Those of his meshes that are close-up parts: all but the coarsest
	// two - a head with no mesh for a few pixels across, all but its
	// coarsest.)
	const tiered = nm - (nm > FINER.length ? ALWAYS_ON : 1);
	const tierOf = (c: number) =>
		parks && c < tiered && c < src.length - 1 ? c : undefined;
	const farOk =
		parks &&
		!deep.mass &&
		!deep.sculpted &&
		Math.max(deep.pic.w, deep.pic.h) >= 2 &&
		Math.max(deep.bump.w, deep.bump.h) >= 4;
	const parts: Uint8Array<ArrayBuffer>[] = [];
	// (One of the people at the back - see HeadDeep `far` - has none of
	// them, nor any kept off the card.)
	const back = deep.far === true && farOk;
	let at = 0;
	const piece = (v: ArrayBufferView): Piece => {
		parts.push(
			new Uint8Array(v.buffer as ArrayBuffer, v.byteOffset, v.byteLength),
		);
		const p = { off: at, len: v.byteLength };
		at += v.byteLength;
		return p;
	};
	const tiers: Tier[] = [];
	for (let li = 0; parks && !back && li < tiered; li++) {
		const pieces = [piece(meshes[li]!.all), piece(meshes[li]!.order)];
		const c = li < src.length && !(fine && li === 0) ? tierOf(li) : undefined;
		if (c !== undefined) {
			pieces.push(piece(src[c]!.points), piece(src[c]!.idx));
		}
		const tex = farOk && li === tiered - 1;
		if (tex) {
			pieces.push(piece(deep.pic.data), piece(deep.bump.data));
		}
		tiers.push({
			li,
			...(c !== undefined && { cards: c }),
			...(tex && { tex }),
			pieces,
			ask: Math.min(
				(FINER[li] ?? Infinity) * ASK_EARLY,
				tex ? TEX_ASK : Infinity,
			),
			near: -Infinity,
			state: "off",
			ticket: 0,
			failed: 0,
		});
	}
	// (Those he is drawn with now on the card now, as before; the rest
	// asked for when wanted.)
	const now = (li: number) => {
		if (back) {
			return li >= tiered;
		}
		const t = tiers[li];
		if (!t) {
			return true;
		}
		if (r >= t.ask) {
			t.near = h.frame;
		}
		const on = held(h, deep) || r >= t.ask;
		if (on) {
			t.state = "on";
		}
		return on;
	};
	const lods = meshes.map((mm, li) => {
		const lod: Lod = { n: mm.order.length, head: mm.head };
		if (now(li)) {
			meshOn(gl, h, lod, mm.all, mm.order);
		}
		const mv = masses[Math.min(li, masses.length - 1)];
		if (mv && mv.n > 0) {
			lod.hair = { vao: mv.vao, n: mv.n };
		}
		return lod;
	});
	const cards = src.map((l, c) => {
		if (fine && c === 0) {
			return undefined;
		}
		const li = tierOf(c);
		return li === undefined || (!back && tiers[li]?.state === "on")
			? cardsVao(gl, l)
			: undefined;
	});
	let far: Far | undefined;
	if (farOk) {
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		far = {
			pic: farCopy(gl, full.tex, deep.pic.w, deep.pic.h, 1, gl.RGBA8),
			bump: farCopy(gl, full.bump, deep.bump.w, deep.bump.h, 2, gl.RGB8),
			...insetOf(gl, deep),
		};
		if (back || tiers[tiered - 1]?.state !== "on") {
			gl.deleteTexture(full.tex);
			gl.deleteTexture(full.bump);
			full = undefined;
		}
	}
	const eye = new Float32Array(8);
	const iris = new Float32Array(2);
	const irisC = new Float32Array(IRIS.c.map((v) => v / 255));
	(deep.eyes ?? []).slice(0, 2).forEach((e, k) => {
		eye.set([e.x, e.y, e.z, e.r], k * 4);
		iris[k] = e.iris;
		if (e.c) {
			irisC.set(e.c.map((v) => v / 255));
		}
	});
	const made: Omit<Made, "on"> = {
		eye,
		iris,
		irisC,
		bufs,
		lods,
		cards,
		tiers,
		faces: meshes.map((mm, li) => {
			const c = src[Math.min(li, src.length - 1)]?.idx.length ?? 0;
			return (
				(mm.order.length +
					(c > 0 || li > 0 ? c : FINE_CARDS * (src[1]?.idx.length ?? 0))) /
				3
			);
		}),
		seen: h.frame,
		reach: capReach(deep),
		...(full && { full }),
		...(far && { far }),
		...(parts.length > 0 && { parked: new Blob(parts) }),
		...(ear && { ear }),
		...(fine && { fine }),
	};
	// (His close-up parts kept off the card, counted: see held.ts.)
	if (made.parked) {
		holdSize("heads", made.parked, made.parked.size);
	}
	gl.bindVertexArray(null);
	return made;
};

// (A piece of a cap onto the card, its points as a head's.)
const capPart = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	part: { points: Float32Array; idx: Uint16Array },
	bufs: WebGLBuffer[],
): Lod => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const pts = buffer(gl, part.points);
	const stride = HEAD_POINT * 4;
	attrib(gl, h.prog, "aPos", pts, 3, stride, 0);
	attrib(gl, h.prog, "aNor", pts, 3, stride, 12);
	attrib(gl, h.prog, "aUv", pts, 4, stride, 24);
	attrib(gl, h.prog, "aBack", pts, 1, stride, 40);
	const idx = buffer(gl, part.idx, gl.ELEMENT_ARRAY_BUFFER);
	bufs.push(pts, idx);
	gl.bindVertexArray(null);
	return { vao, n: part.idx.length, head: part.idx.length };
};
// HIS CAP'S PEAK, on the card with him from when he is first in one: a draft
// pick's in his team's from the start (see HeadDeep `cap`), a champion's
// put on over his own hair (see HeadDrawn `cap`).
const peakOn = (gl: WebGL2RenderingContext, h: HeadsGl, m: Made) => {
	if (m.peak) {
		return m.peak;
	}
	m.peak = capPart(gl, h, peakOf(m.reach), m.bufs);
	return m.peak;
};
// (A cap on a head seen small.)
const castCapOf = (gl: WebGL2RenderingContext, h: HeadsGl, cast: HeadCast) => {
	let c = h.castCaps.get(cast);
	if (!c) {
		const made = capOnCast(cast);
		const bufs: WebGLBuffer[] = [];
		c = {
			under: made.under,
			crown: capPart(gl, h, made, bufs),
			peak: capPart(gl, h, made.peak, bufs),
			bufs,
			seen: h.frame,
		};
		h.castCaps.set(cast, c);
	}
	c.seen = h.frame;
	return c;
};
const castCapDrop = (gl: WebGL2RenderingContext, h: HeadsGl, after: number) => {
	for (const [cast, c] of h.castCaps) {
		if (h.frame - c.seen > after) {
			gl.deleteVertexArray(c.crown.vao!);
			gl.deleteVertexArray(c.peak.vao!);
			for (const b of c.bufs) {
				gl.deleteBuffer(b);
			}
			h.castCaps.delete(cast);
		}
	}
};
// (The logo on the front of it: the one picture for all in the same cap.)
const crestOn = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	crest: PicCanvas | undefined,
): WebGLTexture | undefined => {
	if (!crest || crest.width === 0 || crest.height === 0) {
		return undefined;
	}
	let tex = h.crests.get(crest);
	if (!tex) {
		tex = gl.createTexture();
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		gl.bindTexture(gl.TEXTURE_2D, tex);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, crest);
		gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		h.crests.set(crest, tex);
	}
	return tex;
};

// (Made, and on the card for the games that show him - see turns.ts.)
const madeOn = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	deep: HeadDeep,
	r: number,
): Made => {
	const m: Made = Object.assign(make(gl, h, deep, r), {
		on: putOn(gl, () => {
			drop(gl, m);
			beardDrop(gl, h.beards, deep);
			wearDrop(gl, h.wears, deep);
			h.made.delete(deep);
		}),
	});
	h.made.set(deep, m);
	return m;
};

// A head to draw: whose, where he stands and which way he faces, his
// head's place and turn (see headPose), the camera's axes in his frame
// (see men.ts readyMan `see`), his skin's color (0 - 1), how big his head
// is on the picture (its radius, px), and his row of the men's numbers
// this frame (see men.ts menRows).
export type HeadDrawn = {
	deep: HeadDeep;
	row: number;
	at: readonly [number, number, number, number];
	pose: Float32Array;
	see: Float32Array;
	// What he is lit by (see lamps.ts litBy).
	lit: Float32Array;
	skin: readonly number[];
	r: number;
	// How worked up he is (see skin.ts heatAt).
	heat: number;
	// His face now (see faceRig.ts rigNow) - none: at rest.
	face?: Float32Array;
	// A cap put on over his own hair, his hair drawn cut short under it (see
	// champs.ts) - not one he was made in (see HeadDeep `cap`).
	cap?: HeadDeep["cap"];
	// The marks on his headband (see gearMarks.ts).
	marks?: ShoeArt;
	// His sport's own uniform, what goes on his head with it (see ownKit.ts) -
	// and where that is, as `pose`, off his head (see offPose), in his hand
	// (`offHand`) or not.
	own?: OwnFit;
	off?: Float32Array;
	offHand?: OffHead["hand"];
};
const capOf = (head: HeadDrawn) => head.cap ?? head.deep.cap;
// (Which of his meshes so big round a head is drawn with: one made small has
// none of the finest - see headGeo.ts HEAD_SMALL.)
const headLodOf = (r: number, deep: HeadDeep) => {
	const first = deep.first ?? 0;
	return Math.max(0, headLod(r, deep.meshes.length + first) - first);
};
// Which of his meshes each of them is to be drawn with, no more than `most`
// faces between them (see shareHeads).
const wantsOf = (h: HeadsGl, heads: readonly HeadDrawn[], most: number) => {
	const own = heads.map((head) => headLodOf(head.r, head.deep));
	if (most === Infinity) {
		return own;
	}
	const made = heads.map((head) => h.made.get(head.deep));
	return shareHeads(
		own,
		made.map((m, i) => m?.lod ?? own[i]!),
		heads.map((head) => head.r),
		heads.map((head) => head.deep.meshes.length - 2),
		(i, lod) => made[i]?.faces[lod] ?? 0,
		most,
	);
};
// A HEAD MADE SMALL (see headGeo.ts HEAD_SMALL) no bigger round than so many
// px on the picture is drawn as its cast (see headCast.ts). (On a phone,
// where a close replay had a dozen and a half past 16, 26 MB of heads as made
// on the page for them and as much again on its card, and nothing to tell
// them from their casts by even at 40: only who fills the picture.)
const CLOSE_R = 16;
export const CAST_R = coarseHere() ? 48 : CLOSE_R;
// (His head as made asked for from so much of that on.)
const CAST_ASK = 0.8;
// HIS HEAD AS MADE, WHILE HE IS CLOSE, of a head with only its cast on the
// page (see HeadDeep `close`): asked for - his cast drawn till it is in -
// and let go of, page and card, once he has not been close a while.
// (`first`: who the picture is, or is about to be, in close on - before
// anybody only near the lens.)
const nearOf = (h: HeadsGl, deep: HeadDeep, first = false) => {
	const was = h.near.get(deep);
	if (was) {
		was.seen = h.frame;
		if (first && !was.first && !was.deep && !was.none) {
			was.first = true;
			void deep.close!(true).catch(() => undefined);
		}
		return was;
	}
	const near: Near = { seen: h.frame, first };
	h.near.set(deep, near);
	void deep.close!(first)
		.catch(() => undefined)
		.then((made) => {
			near.deep = made;
			near.none = !made;
		});
	return near;
};
// (Whether he can be drawn with it yet: his cast till his hair's picture is
// in too - without it he went from his cast's cornrows to none, then to his
// own.)
const hairIn = (gl: WebGL2RenderingContext, h: HeadsGl, near: HeadDeep) => {
	const hair = near.grown?.id;
	return (
		hair === undefined ||
		!Object.hasOwn(CARD_FILES, hair) ||
		cardsReady(gl, h.cards, hair, near.first !== undefined)
	);
};
// (Those not close for so many draws - or held as if they were: see HeadsGl
// hold. How many.)
const nearLetGo = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	after: number,
	hold?: HeadsGl["hold"],
) => {
	let n = 0;
	for (const [deep, near] of h.near) {
		if (h.frame - near.seen <= after || hold?.includes(deep)) {
			continue;
		}
		const m = near.deep && h.made.get(near.deep);
		if (m) {
			takeOff(m.on);
		}
		h.near.delete(deep);
		n += 1;
	}
	return n;
};
type CapDrawn = { head: HeadDrawn; crown: Lod; peak: Lod };
const capsDraw = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	caps: readonly CapDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
	bones: WebGLTexture | null,
) => {
	const prog = caps.length > 0 ? h.cap() : undefined;
	if (!prog) {
		return;
	}
	const { u } = prog;
	const shade = real && bones !== null;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uShade"), shade ? 1 : 0);
	gl.uniform1i(u("uBones"), MAN_BONES_UNIT);
	gl.uniform1i(u("uCrest"), UNIT);
	if (shade) {
		gl.activeTexture(gl.TEXTURE0 + MAN_BONES_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, bones);
	}
	const rgb = (k: readonly number[]) =>
		[k[0]! / 255, k[1]! / 255, k[2]! / 255] as const;
	for (const { head, crown, peak } of caps) {
		const c = capOf(head)!;
		const logo = crestOn(gl, h, c.crest);
		const { at, pose, see } = head;
		gl.uniform4f(u("uAt"), at[0], at[1], at[2], at[3]);
		gl.uniform3f(u("uMid"), pose[0]!, pose[1]!, pose[2]!);
		gl.uniformMatrix3fv(u("uTurn"), false, pose.subarray(3, 12));
		gl.uniformMatrix3fv(u("uSee"), false, see);
		gl.uniform4fv(u("uLamps"), head.lit);
		gl.uniform1i(u("uMRow"), head.row);
		gl.uniform3f(u("uCrown"), ...rgb(c.crown));
		gl.uniform3f(u("uPanel"), ...rgb(c.panel));
		gl.uniform3f(u("uTrim"), ...rgb(c.trim));
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		if (logo && c.crest) {
			const { width, height } = c.crest;
			const fit = Math.min(CAP.crest.w / width, CAP.crest.h / height);
			gl.bindTexture(gl.TEXTURE_2D, logo);
			gl.uniform4f(u("uCrestAt"), 0, CAP.crest.y, width * fit, height * fit);
		} else {
			gl.uniform4f(u("uCrestAt"), 0, 0, 0, 0);
		}
		for (const part of [crown, peak]) {
			gl.bindVertexArray(part.vao ?? null);
			gl.drawElements(gl.TRIANGLES, part.head, gl.UNSIGNED_SHORT, 0);
		}
	}
	gl.bindVertexArray(null);
};
export const headsDeepDraw = (
	gl: WebGL2RenderingContext,
	h: HeadsGl,
	every: readonly HeadDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
	// The men's numbers (see men.ts MenGl bones) - none: no shade of his own
	// on his head.
	bones: WebGLTexture | null,
	// (The marks on his gear put on the card: see headWear.ts wearsDraw.)
	marksOn: (marks: ShoeArt) => void,
	// (So many faces between them at most: see shareHeads.)
	most = Infinity,
	// (More of a frame's that has had its own: not another frame.)
	again = false,
) => {
	if (!again) {
		h.frame += 1;
	}
	// (Those made small, their casts, all at once - or his head as made, once
	// he is close and it is in: see CAST_R.)
	const small: { cast: HeadCast; head: HeadDrawn }[] = [];
	const caps: CapDrawn[] = [];
	const heads: HeadDrawn[] = [];
	for (const head of every) {
		const { deep } = head;
		if (!deep.close || !deep.cast) {
			heads.push(head);
			continue;
		}
		const kept = held(h, deep);
		const near =
			kept || seenPx(head.r) > CAST_R * CAST_ASK
				? nearOf(h, deep, kept).deep
				: undefined;
		const big = seenPx(head.r) > (kept ? CLOSE_R : CAST_R);
		// (Who the picture is of drawn with it on a phone from as far off as on a
		// computer: it is on the card for him whatever. And his hair's picture
		// asked for before the picture cuts to him, not once it has: his cast
		// was drawn till it came in, soft, filling the picture.)
		if (near && (big || kept) && hairIn(gl, h, near) && big) {
			heads.push({ ...head, deep: near });
		} else if (capOf(head)) {
			const c = castCapOf(gl, h, deep.cast);
			small.push({ cast: c.under, head });
			caps.push({ head, crown: c.crown, peak: c.peak });
		} else {
			small.push({ cast: deep.cast, head });
		}
	}
	castsDraw(gl, h.casts, small, view, tint, real, bones);
	capsDraw(gl, h, caps, view, tint, real, bones);
	if (h.frame % 120 === 0) {
		nearLetGo(gl, h, CLOSE_KEPT, h.hold);
		castCapDrop(gl, h, KEPT);
	}
	if (heads.length === 0) {
		return;
	}
	const { u } = h.prog;
	gl.useProgram(h.prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uPic"), UNIT);
	gl.uniform1i(u("uBump"), BUMP_UNIT);
	gl.uniform1i(u("uInset"), INSET_UNIT);
	// (What their faces move by: see faceGl.ts - their beards' too.)
	h.face ??= faceOnto(gl);
	faceBind(gl, h.face);
	gl.uniform1i(u("uUnits"), FACE_UNITS_UNIT);
	gl.uniform1i(u("uFolds"), FACE_FOLDS_UNIT);
	const shade = real && bones !== null;
	gl.uniform1i(u("uShade"), shade ? 1 : 0);
	gl.uniform1i(u("uBones"), MAN_BONES_UNIT);
	if (shade) {
		gl.activeTexture(gl.TEXTURE0 + MAN_BONES_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, bones);
	}
	for (const { face, r } of heads) {
		if (face) {
			rigSeen(face, seenPx(r));
		}
	}
	const hairs: HairDrawn[] = [];
	const cards: CardsDrawn[] = [];
	// (His close-up parts, those he is close enough for, asked for - see
	// Tier - and put on the card as they come in, once the frame is drawn:
	// see headsCloseIn.)
	const wants = wantsOf(h, heads, most);
	for (const [i, head] of heads.entries()) {
		const m = h.made.get(head.deep);
		if (!m) {
			continue;
		}
		m.r = head.r;
		m.lod = wants[i]!;
		for (const t of m.tiers) {
			// (Nor a mesh finer than the one he is to have of those shared
			// out: his picture, with the last of them, by his size alone.)
			const near =
				head.r >= t.ask &&
				(t.tex === true ||
					t.li >= wants[i]! ||
					wants[i] === headLodOf(head.r, head.deep));
			if (near) {
				t.near = h.frame;
			}
			if (held(h, head.deep) || near) {
				askFor(m, t);
			}
		}
	}
	// (The mesh each is drawn with: the finest wanted on the card, or the
	// next finest that is.)
	const drawn = wants.slice();
	// (What is each one's own, into his block - see ownBlock.ts: the `k`th
	// of those drawn.)
	const { own } = h;
	let k = 0;
	const draws: {
		k: number;
		vao: WebGLVertexArrayObject;
		n: number;
		pic: WebGLTexture;
		bump: WebGLTexture;
		inset: WebGLTexture;
	}[] = [];
	heads.forEach((head, i) => {
		let m = h.made.get(head.deep);
		if (!m) {
			if (!deepDrawable(h, head.deep)) {
				return;
			}
			m = madeOn(gl, h, head.deep, head.r);
			letGoOfPage(h, head.deep);
			gl.useProgram(h.prog.p);
		}
		m.seen = h.frame;
		using(gl, m.on);
		const want = wants[i]!;
		let li = want;
		while (li < m.lods.length - 1 && !m.lods[li]!.vao) {
			li += 1;
		}
		drawn[i] = li;
		const lod = m.lods[li]!;
		const tex = m.full ?? m.far;
		if (!lod.vao || !tex) {
			return;
		}
		const grown = head.deep.grown;
		// (His hair's cards for that mesh - his finest, or the next finest
		// till they are in.)
		const cardsAt = (c: number) =>
			m.cards[Math.min(c, m.cards.length - 1)] ??
			m.cards[Math.min(m.lods.length - 1, m.cards.length - 1)];
		const fine = want === 0 && m.fine ? fineCards(gl, h, m.fine) : undefined;
		const lodCards = li === 0 && m.fine ? (fine ?? cardsAt(1)) : cardsAt(li);
		if (grown && (lod.hair || lodCards) && m.ear) {
			// (In a cap: none of it but what is painted on his head under it.)
			if (lod.hair && m.full && !head.cap) {
				hairs.push({
					head,
					grown,
					ear: m.ear,
					tex: m.full.tex,
					vao: lod.hair.vao,
					n: lod.hair.n,
					lod: li,
				});
			}
			if (lodCards && !head.cap) {
				cards.push({
					head,
					id: grown.id,
					color: grown.color,
					coil: grown.coil,
					vao: lodCards.vao,
					n: lodCards.n,
				});
			}
			ownPut(own, k, "uGrown", [
				grown.color[0] / 255,
				grown.color[1] / 255,
				grown.color[2] / 255,
				lodCards ? (cardsThin(grown.id) ? 3 : 2) : 1,
			]);
			ownOne(
				own,
				k,
				"uUnder",
				scalpUnder(lodCards ? grown.id : undefined, [
					grown.color[0] / 255,
					grown.color[1] / 255,
					grown.color[2] / 255,
				]),
			);
			const kept = lodCards ? CARD_FILES[grown.id] : undefined;
			ownOne(own, k, "uBare", kept?.bare ?? 0);
			const pt = kept?.part;
			ownPut(own, k, "uPart", [
				pt ? pt[0] * (grown.flip ? -1 : 1) : 0,
				pt?.[1] ?? 0,
				pt?.[2] ?? 0,
				pt?.[3] ?? 0,
			]);
			const [cu, ea, c2] = grownCut(grown, m.ear);
			ownPut(own, k, "uCut", cu);
			ownPut(own, k, "uCut2", c2);
			ownPut(own, k, "uEar", ea);
		} else {
			ownPut(own, k, "uGrown", NONE4);
		}
		const stubble = head.deep.stubble;
		ownPut(
			own,
			k,
			"uStubble",
			stubble ? [...stubble.left, stubble.cover] : NONE4,
		);
		if (stubble) {
			const { foot, mouth, chin, grain, scalp } = stubble;
			ownPut(own, k, "uStubbleAt", [foot, mouth, chin, grain]);
			ownPut(
				own,
				k,
				"uScalp",
				scalp ? [scalp.cover, scalp.soft, scalp.left] : NONE3,
			);
		} else {
			ownPut(own, k, "uScalp", NONE3);
		}
		// (None on a sculpted head: as fine as its meshes.)
		const fineK = head.deep.sculpted
			? 0
			: Math.max(
					0,
					Math.min(1, (head.r - FINE_R[0]) / (FINE_R[1] - FINE_R[0])),
				);
		// (The fine of his face - and the openings of his eyes, seen at any
		// size. Drawn small, what is read of his picture as it is on its
		// inset - see Far; else his picture there too, so that nothing else
		// is.)
		const far = m.full ? undefined : m.far;
		ownInt(own, k, "uFar", far ? 1 : 0);
		if (far) {
			ownPut(own, k, "uInsetAt", far.at);
			ownPut(own, k, "uInsetOff", far.off);
		}
		ownOne(own, k, "uFine", fineK);
		ownPut(own, k, "uEye", m.eye);
		ownPut(own, k, "uIris", m.iris, 1);
		ownPut(own, k, "uIrisC", m.irisC, 3);
		ownOne(own, k, "uBumpU", head.deep.pic.w / head.deep.bump.w);
		const { at, pose, see, skin } = head;
		ownPut(own, k, "uAt", at);
		ownPut(own, k, "uMid", pose.subarray(0, 3), 3);
		ownPut(own, k, "uTurn", pose.subarray(3, 12), 3);
		ownPut(own, k, "uSee", see, 3);
		ownPut(own, k, "uLamps", head.lit);
		ownPut(own, k, "uSkin", skin, 3);
		ownOne(own, k, "uHeat", head.heat);
		ownPut(own, k, "uRig", head.face ?? rigAtRest(head.deep.rig));
		ownInt(own, k, "uMRow", head.row);
		ownInt(
			own,
			k,
			"uCap",
			capOf(head) || (head.own?.helmet && !head.off) ? 1 : 0,
		);
		draws.push({
			k,
			vao: lod.vao,
			n: lod.n,
			pic: far ? far.pic : m.full!.tex,
			bump: far ? far.bump : m.full!.bump,
			inset: far ? far.inset : m.full!.tex,
		});
		k += 1;
	});
	// (All of theirs to the card in one go, then each drawn.)
	ownSend(gl, own, k);
	for (const d of draws) {
		gl.activeTexture(gl.TEXTURE0 + INSET_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, d.inset);
		gl.activeTexture(gl.TEXTURE0 + BUMP_UNIT);
		gl.bindTexture(gl.TEXTURE_2D, d.bump);
		gl.activeTexture(gl.TEXTURE0 + UNIT);
		gl.bindTexture(gl.TEXTURE_2D, d.pic);
		ownBind(gl, own, d.k);
		gl.bindVertexArray(d.vao);
		gl.drawElements(gl.TRIANGLES, d.n, gl.UNSIGNED_SHORT, 0);
	}
	// Their hair, grown out of them (see hairGrown.ts).
	if (hairs.length > 0) {
		gl.bindVertexArray(null);
		h.noise ??= noiseOnto(gl);
		hairsDraw(gl, h.hairs, hairs, h.noise, view, tint, real);
		gl.activeTexture(gl.TEXTURE0 + UNIT);
	}
	// Their hair in cards (see hairCards.ts).
	if (cards.length > 0) {
		gl.bindVertexArray(null);
		cardsDraw(gl, h.cards, cards, view, tint, real);
		gl.activeTexture(gl.TEXTURE0 + UNIT);
	}
	// Their beards, over them (see beard3d.ts).
	if (heads.some((head) => head.deep.beard || head.deep.brows)) {
		beardsDraw(gl, h.beards, heads, drawn, view, tint, real);
	}
	// What they wear on their heads (see headWear.ts) - not under a cap.
	wearsDraw(
		gl,
		h.wears,
		heads.filter((head) => !capOf(head)),
		marksOn,
		view,
		tint,
		real,
		bones,
	);
	// Their caps, those in one (see capGeo.ts): the crown his head's own
	// mesh, without his ears.
	capsDraw(
		gl,
		h,
		heads.flatMap((head, i): CapDrawn[] => {
			const m = h.made.get(head.deep);
			const lod = m?.lods[drawn[i]!];
			return m && lod?.vao && capOf(head)
				? [{ head, crown: lod, peak: peakOn(gl, h, m) }]
				: [];
		}),
		view,
		tint,
		real,
		bones,
	);
	gl.bindVertexArray(null);
	if (h.frame % 120 === 0) {
		for (const m of h.made.values()) {
			if (m.fine?.got && h.frame - m.fine.seen > FINE_KEPT) {
				fineDrop(gl, m.fine);
			}
		}
		for (const [id, k] of fineKits) {
			if (h.frame - k.seen > FINE_KEPT) {
				fineKits.delete(id);
			}
		}
		// (Close-up parts let go of once he has not been close a while.)
		for (const [deep, m] of h.made) {
			const kept = held(h, deep);
			for (const t of m.tiers) {
				if (t.state !== "off" && !kept && h.frame - t.near > CLOSE_KEPT) {
					letGo(gl, m, t);
				}
			}
		}
		for (const [deep, m] of h.made) {
			if (h.frame - m.seen > KEPT && onCardIn.get(deep) !== h) {
				takeOff(m.on);
			}
		}
	}
};
