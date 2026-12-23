// HIS FACE MOVES (see faceLife.ts for what moves it): his head's meshes as
// they were made (see headGeo.ts) are his face at rest, and this moves a
// point of them - on the graphics card, every point of his head, his beard
// and his brows the same way (see gpu/heads3d.ts, gpu/beard3d.ts), so his
// beard goes down with his chin and his brows with his brow:
//
// - HIS SKIN, by the muscles under it (see faceUnits.ts: how far each one of
//   them moves it, read off a real head's): each point of the front of him
//   found on that man's face by his own brows, eyes and mouth (see RIG_GLSL
//   rigOn), and moved as it is moved there, as much as there is of each - his
//   left and his right on their own. The way he faces there goes with it
//   (see rigFrame), so the light on a cheek pushed up is a cheek's pushed
//   up; and his skin folds where it is pushed together (see rigFold).
// - HIS JAW turns open on its hinge, in front of his ears (a man's condyle
//   about 28 mm over the line between his lips and 80 behind his front
//   teeth): his lower lip and his chin all the way with it, the corners of
//   his mouth some of the way - so his mouth opens round, not a slot - and
//   his cheeks stretched between, less and less up his face (as the same
//   real head's goes: see RIG `corner`).
// - Where his lips have come apart, THE INSIDE OF HIS MOUTH (see
//   RIG_MOUTH_GLSL): his upper teeth where they are in his skull and his
//   lower ones in his jaw, whatever his lips do, his gums over them, his
//   tongue, the dark behind.
// - HIS LIDS: his upper lid down over his eyeball (a blink, looking down,
//   a squint) and his lower up a little, each riding on his eyeball - his
//   upper all the way down to his lower, shut.
//
// All in his head's own units (faces.js's, from the middle of his face -
// see headGeo.ts HEAD_MID: across, down, out of his face toward whoever
// looks at him).

import { HINGE, LID_SAMPLES, MM } from "./faceRest.ts";
import {
	type Face,
	FACE_UNITS,
	FOLD_MAP,
	JAW,
	LID,
	LIPS_AT,
	LOWER,
	UNIT_AT,
	UNIT_MAN,
	UNIT_MAP,
	UNIT_ROWS,
	unitsKnown,
} from "./faceUnits.ts";

// THE SHAPE OF HIS FACE FOR IT, worked out as his head is built (see
// headGeo.ts field): the line between his lips (see faceReal.ts
// closedMouthOf: its middle, half as wide, its tilt and its sag, how far out
// of him his face is there - and his own grin, drawn with his teeth or not);
// the hinge of his jaw; his picture's across and down for a unit of him (on
// the front of him, where his mouth is - see headGeo.ts mesh); each of his
// eyes' openings (see faceReal.ts RealEye: its corners, and its lids' edges
// over and under the line between them at LID_SAMPLES points between them);
// the middle of each of his brows and half as wide.
export type FaceRig = {
	mouth: {
		x: number;
		y: number;
		z: number;
		half: number;
		tilt: number;
		bow: number;
		grin: number;
		teeth: boolean;
	};
	jaw: { y: number; z: number };
	uv: readonly [number, number];
	lids: {
		inner: readonly [number, number];
		outer: readonly [number, number];
		up: readonly number[];
		low: readonly number[];
	}[];
	brows: { x: number; y: number; half: number }[];
};

// HOW IT MOVES. His jaw: so far round at the most (degrees - a shout, his
// teeth about 40 mm apart); the corners of his mouth so much of the way
// with it, his upper lip coming down to them and his lower up to them,
// bowed so (see rigJawW); from the line between his lips up his face to none
// of it over so far, and down it to all of it over so far (mm); past his
// mouth's corners that line rising toward his ear so much for each unit out;
// none of him over his jaw's hinge (from so far over it to so far under
// it), nor behind it (from so far behind it to so far in front: the back of
// his head and neck). A man's hinge so far up from the line between his lips
// and back from his face there (mm: see MM).
export const RIG = {
	jawMost: 26,
	corner: 0.38,
	bow: [2.4, 0.62],
	up: 40,
	down: 38,
	rise: 0.9,
	over: [10, 40],
	behind: [10, 45],
	hinge: HINGE,
	// His own grin (see FaceRig `grin`): all of it, smiling, so much more.
	own: 0.18,
	// His lids: his lower up so far at the most (of his eye's opening
	// there, from its edge), lifted off his eyeball so much for each unit
	// they move (clear of his cornea).
	lid: { meet: 0.28, lift: 0.06 },
	// How many of his units at once, the most of them first; none of one
	// moving him less than so far (mm).
	units: 14,
	least: 0.2,
	// HIS LIPS MEET, and go no further: his lower one, pushed up on his upper,
	// flattens under it, over so far down it (mm) - all but so much of it, that
	// they give; his jaw all the way open so far off it.
	meet: { give: 0.15, over: 10, open: 30 },
	// How far apart two points of him are, for the way he faces between them
	// (units).
	apart: 3,
	// The way he faces: by so many of his units, the most of them (each costs
	// the card two more looks at its map for every point of his face), where
	// they move him so far (mm, all of them); none of it but his jaw's turn
	// with his head so many px round on the picture, all of it from so many.
	leads: 5,
	still: 0.2,
	turns: [70, 110],
	// (None of his units where he faces away from whoever looks at him, so
	// far: the dot of the two.)
	away: -0.35,
	// (Inside his mouth, so far from both his lips, their edges looked for
	// once: units.)
	inside: 5,
	// His skin's creases: so deep at all of it (mm), so dark down in one.
	fold: { deep: 0.85, dark: 0.34 },
} as const;

// THE NUMBERS FOR THE CARD: what of them is his face's shape (set once he
// is made - see rigShape) and what is his face now (see rigNow), together
// (vec4s: see RIG_GLSL `uRig`).
const FIRST = 19;
const MEET = FIRST + RIG.units;
export const RIG_VEC4 = MEET + 2;
const clamp = (v: number, least: number, most: number) =>
	v < least ? least : v > most ? most : v;
export const rigShape = (rig: FaceRig | undefined): Float32Array => {
	const o = new Float32Array(RIG_VEC4 * 4);
	if (!rig) {
		return o;
	}
	const m = rig.mouth;
	o.set([m.x, m.y, m.half, m.bow], 0);
	o.set([m.tilt, m.z, rig.jaw.y, rig.jaw.z], 4);
	o.set([0, 0, rig.uv[0], rig.uv[1]], 12);
	rig.lids.slice(0, 2).forEach((l, i) => {
		o.set([l.inner[0], l.inner[1], l.outer[0], l.outer[1]], (4 + i) * 4);
		o.set(l.up.slice(0, LID_SAMPLES), (6 + i * 4) * 4);
		o.set(l.low.slice(0, LID_SAMPLES), (8 + i * 4) * 4);
	});
	rig.brows.slice(0, 2).forEach((b, i) => {
		o.set([b.x, b.y, b.half], (14 + i) * 4);
	});
	// (His eyes ahead of him.)
	o.set([0, 0, 1], 64);
	// Where his eyes and his brows are, for the man's (see rigOn): the middle
	// between his eyes, how far down they are, his brows, how far out of the
	// middle each eye is; how big he is beside the man (units a mm of him) -
	// all of him, and his mouth.
	const mids = rig.lids.map((l) => [
		(l.inner[0] + l.outer[0]) / 2,
		(l.inner[1] + l.outer[1]) / 2,
	]);
	const mean = (vs: readonly number[]) =>
		vs.reduce((a, v) => a + v, 0) / vs.length;
	const eyeX = mids.length > 0 ? mean(mids.map((e) => e[0]!)) : m.x;
	const eyeY =
		mids.length > 0
			? mean(mids.map((e) => e[1]!))
			: m.y - (UNIT_MAN.eye - UNIT_MAN.mouth) * MM;
	const out =
		mids.length > 1
			? Math.abs(mids[0]![0]! - mids[1]![0]!) / 2
			: UNIT_MAN.eyeX * MM;
	const size = clamp(
		(out / UNIT_MAN.eyeX + (m.y - eyeY) / (UNIT_MAN.eye - UNIT_MAN.mouth)) / 2,
		0.75 * MM,
		1.3 * MM,
	);
	const his = rig.brows.filter((b) => b.half > 0).map((b) => b.y);
	const most = (UNIT_MAN.brow - UNIT_MAN.eye) * size;
	const brow =
		his.length > 0
			? Math.min(eyeY - 0.45 * most, Math.max(eyeY - 1.8 * most, mean(his)))
			: eyeY - most;
	o.set([eyeX, eyeY, brow, Math.max(out, 1)], 17 * 4);
	o.set(
		[
			size,
			(size + clamp(m.half / UNIT_MAN.mouthX, 0.7 * size, 1.4 * size)) / 2,
			1,
			0,
		],
		18 * 4,
	);
	return o;
};
// (His face at rest, made once.)
const RESTS = new WeakMap<FaceRig, Float32Array>();
const NO_RIG = rigShape(undefined);
export const rigAtRest = (rig: FaceRig | undefined): Float32Array => {
	if (!rig) {
		return NO_RIG;
	}
	let o = RESTS.get(rig);
	if (!o) {
		o = rigShape(rig);
		RESTS.set(rig, o);
	}
	return o;
};
// (What parts his lips, or shuts them over his teeth: units that move the
// one lip not as the other.)
const LIPS = (
	[
		"upper",
		"lower",
		"funnel",
		"pucker",
		"rollUp",
		"rollLow",
		"shrugUp",
		"shrugLow",
		"press",
		"smile",
		"stretch",
	] as const
).map((u) => UNIT_AT[u]);
const SMILES = UNIT_AT.smile;
const ASIDE = UNIT_AT.aside;
const taken = new Uint8Array(FACE_UNITS.length);
const meets = new Float32Array(8);
// HIS FACE NOW (see faceUnits.ts Face) into the numbers made by rigShape,
// his own; the way his eyes look (in his head, see RIG_GLSL: none, ahead of
// him); how much his skin creases (see faceLooks.ts Style).
export const rigNow = (
	shape: Float32Array,
	rig: FaceRig | undefined,
	f: Face,
	out: Float32Array,
	gaze?: readonly [number, number, number],
	creased = 1,
) => {
	out.set(shape);
	if (!rig) {
		return out;
	}
	const jaw = clamp(f[JAW]!, 0, 1);
	out[8] = (jaw * RIG.jawMost * Math.PI) / 180;
	out[12] = clamp(f[LID]!, -0.25, 1);
	out[13] = clamp(f[LOWER]!, 0, 1);
	if (gaze) {
		out[64] = gaze[0];
		out[65] = gaze[1];
		out[66] = gaze[2];
	}
	let apart = jaw > 0.004;
	for (let i = 0; i < LIPS.length && !apart; i++) {
		apart = Math.abs(f[LIPS[i]!]!) + Math.abs(f[LIPS[i]! + 1]!) > 0.03;
	}
	out[67] = apart ? 1 : 0;
	out[74] = creased;
	const known = unitsKnown();
	if (!known) {
		return out;
	}
	// (The most of them first, of what each moves him.)
	taken.fill(0);
	meets.fill(-jaw * RIG.meet.open);
	const own = 1 + RIG.own * rig.mouth.grin;
	let n = 0;
	while (n < RIG.units) {
		let best = -1;
		let far: number = RIG.least;
		for (let u = 0; u < taken.length; u++) {
			if (taken[u]) {
				continue;
			}
			const d =
				Math.max(Math.abs(f[u * 2]!), Math.abs(f[u * 2 + 1]!)) * known.most[u]!;
			if (d > far) {
				far = d;
				best = u;
			}
		}
		if (best < 0) {
			break;
		}
		taken[best] = 1;
		const at = (FIRST + n) * 4;
		const k = known.most[best]! * (best * 2 === SMILES ? own : 1);
		const aside = best * 2 === ASIDE;
		out[at] = aside ? -best - 1 : best;
		// (His right first: under 0 across.)
		out[at + 1] = f[best * 2 + 1]! * k;
		out[at + 2] = f[best * 2]! * k;
		out[at + 3] = (known.kind[best] === 0 ? 1 : -1) / k;
		// (His lips brought together, or apart: each side of him.)
		for (let c = 0; c < LIPS_AT.length; c++) {
			const v =
				(known.shuts[best * LIPS_AT.length + c]! * k) / known.most[best]!;
			meets[c] = meets[c]! + f[best * 2 + 1]! * v;
			meets[4 + c] = meets[4 + c]! + f[best * 2]! * v;
		}
		n++;
	}
	out[75] = n;
	for (let c = 0; c < meets.length; c++) {
		out[MEET * 4 + c] = Math.max(0, meets[c]! - RIG.meet.give);
	}
	return out;
};

// (The least of it that shows, his head so many px round on the picture: what
// moves him less than this much of a px goes - each costs the card a look at
// its map for every point of his face.)
const SHOWS_PX = 0.45;
const HEAD_MM = 115;
export const rigSeen = (face: Float32Array, r: number) => {
	const least = (SHOWS_PX * HEAD_MM) / Math.max(r, 1);
	let n = face[75]!;
	while (n > 0) {
		const at = (FIRST + n - 1) * 4;
		if (Math.max(Math.abs(face[at + 1]!), Math.abs(face[at + 2]!)) >= least) {
			break;
		}
		n--;
	}
	face[75] = n;
	face[9] = clamp((r - RIG.turns[0]) / (RIG.turns[1] - RIG.turns[0]), 0, 1);
};

const g = (v: number) => (Number.isInteger(v) ? v.toFixed(1) : String(v));
const mm = (v: number) => g(Number((v * MM).toFixed(3)));
// (Down the map from the top of these, so many rows a mm: see UNIT_MAP.)
const rowsDown = (
	spans: readonly (readonly [number, number, number])[],
	y: string,
) =>
	spans
		.map(
			([a, b, n]) =>
				`${g(n)} * clamp((${g(a)} - ${y}) * ${(1 / (a - b)).toFixed(6)}, 0.0, 1.0)`,
		)
		.join(" + ");
const ROWS = UNIT_ROWS[0] + UNIT_ROWS[1];

// ON THE CARD (in each of the programs drawing his head, his beard and his
// brows): `rigged` moves a point of him at rest (side: under 0 as it is; 0
// or 1, as if it were his upper lip's, or his lower's - see rigMouth; much:
// so much of his skin's own - none of it for a lid's edge, on his eyeball),
// `rigFrame` the way it faces with it; `rigLid` (see gpu/heads3d.ts) a point
// of a lid (so much of it his lid's, not his face's) as his lids move.
// uRig: 0 his mouth's middle (across, down), half its width, its sag; 1
// its tilt, how far out of him there, his jaw's hinge (down, out); 2 his
// jaw open (radians); 3 his lids (upper down, lower up), his picture across
// and down a unit; 4-5 each eye's corners; 6-13 each eye's lids' edges
// (upper, lower: LID_SAMPLES each); 14-15 each brow's middle and half-width;
// 16 the way his eyes look, in his head, and whether his lips may be apart;
// 17 the middle between his eyes (across, down), his brows (down), how far
// out each eye; 18 units a mm of him, and of his mouth, how much his skin
// creases, how many of his units there are to move him; then those, each:
// which (under 0, less one: one way all across him), how far his right goes
// and his left (mm), and what its folds are of that (under 0: the second
// kind).
export const RIG_GLSL = `
precision highp sampler2DArray;
uniform vec4 uRig[${RIG_VEC4}];
uniform sampler2DArray uUnits;
// (How much his skin folds there, each kind of crease: see rigUnits.)
vec2 rigFolds = vec2(0.0);
// (How many of his units are looked at, the most of them first; how much they
// all move him there, mm; and how far the first ${RIG.leads} of them do, units: see
// rigFrameOf.)
int rigMost = ${RIG.units};
float rigStir = 0.0;
vec3 rigLead = vec3(0.0);
// (The line between his lips at x, at rest.)
float rigSlit(float x) {
	vec4 m = uRig[0];
	float u = clamp((x - m.x) / max(m.z, 1.0), -1.0, 1.0);
	return m.y + uRig[1].x * (x - m.x) + m.w * (1.0 - u * u);
}
// How much of his jaw's turn a point of him takes, of his upper lip's side
// of the line or his lower's.
float rigJawW(vec3 q, float low) {
	vec4 m = uRig[0];
	if (m.z <= 0.0) {
		return 0.0;
	}
	float ax = abs(q.x - m.x) / m.z;
	float d = q.y - rigSlit(q.x) + max(ax - 1.0, 0.0) * m.z * ${g(RIG.rise)};
	float in1 = min(ax, 1.0);
	float w = ax < 1.0 && low < 0.5 || ax >= 1.0 && d < 0.0
		? ${g(RIG.corner)} * pow(in1, ${g(RIG.bow[0])}) * smoothstep(-${mm(RIG.up)}, 0.0, min(d, 0.0))
		: mix(${g(RIG.corner)} + ${g(1 - RIG.corner)} * pow(max(1.0 - in1 * in1, 0.0), ${g(RIG.bow[1])}), 1.0,
			smoothstep(0.0, ${mm(RIG.down)}, max(d, 0.0)));
	return w *
		smoothstep(uRig[1].z - ${g(RIG.over[0])}, uRig[1].z + ${g(RIG.over[1])}, q.y) *
		smoothstep(uRig[1].w - ${g(RIG.behind[0])}, uRig[1].w + ${g(RIG.behind[1])}, q.z);
}
// (Turned on his jaw's hinge so far: his chin down and back.)
vec3 rigTurn(vec3 p, float a) {
	vec2 r = p.yz - uRig[1].zw;
	float c = cos(a);
	float s = sin(a);
	return vec3(p.x, uRig[1].zw + vec2(r.x * c + r.y * s, r.y * c - r.x * s));
}
// (The front of him only: not the back of his head.)
float rigFront(vec3 q) {
	return smoothstep(uRig[1].w - ${g(RIG.behind[0])}, uRig[1].w + ${g(RIG.behind[1])}, q.z);
}
// WHERE A POINT OF HIM IS ON THE MAN'S FACE (mm: across from his middle, up;
// and how far across his own he is, units, which side): his mouth on the
// man's mouth, his eyes on his eyes, his brows on his brows - and how much of
// him there is his mouth's (0) or his eyes' (1).
vec4 rigOn(vec2 q) {
	vec4 m = uRig[0];
	vec4 e = uRig[17];
	float s = uRig[18].x;
	float tall = max(m.y - e.y, 1.0);
	float t = clamp((m.y - q.y) / tall, 0.0, 1.0);
	float over = m.y + (rigSlit(q.x) - m.y) * (1.0 - t) - q.y;
	float y = over <= 0.0 ? ${g(UNIT_MAN.mouth)} + over / s :
		over < tall ? ${g(UNIT_MAN.mouth)} + over / tall * ${g(Number((UNIT_MAN.eye - UNIT_MAN.mouth).toFixed(3)))} :
		q.y > e.z ? ${g(UNIT_MAN.eye)} + (e.y - q.y) / max(e.y - e.z, 1.0) * ${g(UNIT_MAN.brow - UNIT_MAN.eye)} :
		${g(UNIT_MAN.brow)} + (e.z - q.y) / s;
	float k = smoothstep(0.2, 0.75, t);
	float dx = q.x - mix(m.x, e.x, k);
	float ax = abs(dx);
	float mo = ax < m.z ? ax * ${g(UNIT_MAN.mouthX)} / max(m.z, 1.0) : ${g(UNIT_MAN.mouthX)} + (ax - m.z) / s;
	float ey = ax < e.w ? ax * ${g(UNIT_MAN.eyeX)} / e.w : ${g(UNIT_MAN.eyeX)} + (ax - e.w) / s;
	return vec4(mix(mo, ey, k), y, dx, k);
}
// (How far his lower lip would go up over his upper one, so far across him:
// see RIG.meet.)
float rigMeet(float x, float left) {
	vec4 a = mix(uRig[${MEET}], uRig[${MEET + 1}], left);
	return x < ${g(LIPS_AT[1])} ? mix(a.x, a.y, x * ${(1 / LIPS_AT[1]).toFixed(6)})
		: x < ${g(LIPS_AT[2])} ? mix(a.y, a.z, (x - ${g(LIPS_AT[1])}) * ${(1 / (LIPS_AT[2] - LIPS_AT[1])).toFixed(6)})
		: x < ${g(LIPS_AT[3])} ? mix(a.z, a.w, (x - ${g(LIPS_AT[2])}) * ${(1 / (LIPS_AT[3] - LIPS_AT[2])).toFixed(6)})
		: a.w * (1.0 - smoothstep(${g(LIPS_AT[3])}, ${g(UNIT_MAN.mouthX + 3)}, x));
}
// How far his muscles move his skin there (units), and what it folds.
vec3 rigUnits(vec2 q, float low) {
	int n = min(int(uRig[18].w + 0.5), rigMost);
	rigFolds = vec2(0.0);
	rigStir = 0.0;
	rigLead = vec3(0.0);
	if (n == 0) {
		return vec3(0.0);
	}
	vec4 o = rigOn(q);
	// (Past his face, none of it.)
	if (o.x > ${g(UNIT_MAP.edge)} || o.y > ${g(UNIT_MAP.upper[0][0])} || o.y < ${g(UNIT_MAP.lower.at(-1)![1])}) {
		return vec3(0.0);
	}
	float row = low < 0.5
		? min(${rowsDown(UNIT_MAP.upper, "o.y")}, ${g(UNIT_ROWS[0] - 1)})
		: ${g(UNIT_ROWS[0])} + min(${rowsDown(UNIT_MAP.lower, "o.y")}, ${g(UNIT_ROWS[1] - 1)});
	vec2 uv = vec2((o.x * ${(1 / UNIT_MAP.across).toFixed(6)} + 0.5) / ${g(UNIT_MAP.cols)}, (row + 0.5) / ${g(ROWS)});
	float sg = o.z < 0.0 ? -1.0 : 1.0;
	float left = 0.5 + 0.5 * sg * smoothstep(0.0, 5.0, o.x);
	vec3 d = vec3(0.0);
	vec3 lead = vec3(0.0);
	for (int i = 0; i < n; i++) {
		vec4 u = uRig[${FIRST} + i];
		bool one = u.x < 0.0;
		vec4 a = textureLod(uUnits, vec3(uv, one ? -u.x - 1.0 : u.x), 0.0);
		float k = mix(u.y, u.z, left);
		d += a.xyz * k * vec3(one ? 1.0 : sg, 1.0, 1.0);
		rigStir += dot(abs(a.xyz), vec3(abs(k)));
		lead = i < ${RIG.leads} ? d : lead;
		float f = max(a.w * k * abs(u.w), 0.0);
		rigFolds += u.w > 0.0 ? vec2(f, 0.0) : vec2(0.0, f);
	}
	float meet = low > 0.5
		? rigMeet(o.x, left) * (1.0 - smoothstep(0.0, ${g(RIG.meet.over)}, ${g(UNIT_MAN.mouth)} - o.y))
		: 0.0;
	d.y -= meet;
	lead.y -= meet;
	vec3 s = vec3(1.0, -1.0, 1.0) * mix(uRig[18].y, uRig[18].x, o.w);
	rigLead = lead * s;
	return d * s;
}
float rigLow(vec3 q) {
	return step(rigSlit(q.x), q.y);
}
vec3 rigged(vec3 q, float side, float much) {
	float low = side < -0.5 ? rigLow(q) : side;
	vec3 p = q;
	float on = uRig[18].w > 0.5 ? rigFront(q) * much : 0.0;
	if (on > 0.0) {
		p += rigUnits(q.xy, low) * on;
	}
	return uRig[2].x > 0.0 ? rigTurn(p, uRig[2].x * rigJawW(q, low)) : p;
}
// Where a point of him is now, and how his skin has gone round it: a step
// across him and a step down, as they are now (and one out of him: see
// rigFaces) - for the way he faces there.
void rigFrameOf(vec3 q, float low, float much, out vec3 p, out vec3 ax, out vec3 ay, out float turn) {
	ax = vec3(1.0, 0.0, 0.0);
	ay = vec3(0.0, 1.0, 0.0);
	turn = uRig[2].x > 0.0 ? uRig[2].x * rigJawW(q, low) : 0.0;
	// (The back of his head, his hair: as they are.)
	if (turn <= 0.0 && (uRig[18].w < 0.5 || rigFront(q) * much <= 0.0)) {
		p = q;
		return;
	}
	p = rigged(q, low, much);
	ay = vec3(0.0, cos(turn), -sin(turn));
	// (Small on the picture - see rigSeen -, or none of him moving there: as
	// his jaw turns him, no more.)
	float fine = uRig[2].y;
	bool stirred = rigStir > ${g(RIG.still)};
	if (fine <= 0.0 || (!stirred && turn <= 0.0)) {
		return;
	}
	// (By the most of his units only: each is a look at its map. The small
	// ones don't turn his skin.)
	vec2 folds = rigFolds;
	vec3 at = stirred ? q + rigLead * rigFront(q) * much : q;
	at = turn > 0.0 ? rigTurn(at, turn) : at;
	rigMost = stirred ? ${RIG.leads} : 0;
	const float h = ${g(RIG.apart)};
	ax = mix(ax, (rigged(q + vec3(h, 0.0, 0.0), low, much) - at) / h, fine);
	ay = mix(ay, (rigged(q + vec3(0.0, h, 0.0), low, much) - at) / h, fine);
	rigMost = ${RIG.units};
	rigFolds = folds;
}
void rigFrame(vec3 q, float much, out vec3 p, out vec3 ax, out vec3 ay, out float turn) {
	rigFrameOf(q, rigLow(q), much, p, ax, ay, turn);
}
// The way he faces now, that faced n at rest.
vec3 rigFaces(vec3 n, vec3 ax, vec3 ay, float turn) {
	vec3 az = vec3(0.0, sin(turn), cos(turn));
	return n.x * cross(ay, az) + n.y * cross(az, ax) + n.z * cross(ax, ay);
}
// (The way his eyes look, in his head: see rigNow.)
vec3 rigGaze() {
	vec3 g = uRig[16].xyz;
	return dot(g, g) > 0.25 ? normalize(g) : vec3(0.0, 0.0, 1.0);
}
// HIS LIDS: across his eye i - from its inner corner, so far of the way
// along it, and so far over the line between its corners (units).
vec2 rigEyeAt(int i, vec2 xy) {
	vec4 c = uRig[4 + i];
	vec2 e = c.zw - c.xy;
	float w = max(length(e), 1e-3);
	e /= w;
	vec2 u = vec2(e.y, -e.x);
	u = u.y > 0.0 ? -u : u;
	vec2 r = xy - c.xy;
	return vec2(dot(r, e) / w, dot(r, u));
}
vec2 rigEyeUp(int i) {
	vec4 c = uRig[4 + i];
	vec2 e = normalize(c.zw - c.xy + vec2(1e-6, 0.0));
	vec2 u = vec2(e.y, -e.x);
	return u.y > 0.0 ? -u : u;
}
// (His lid's edge there, its upper or lower, over or under the line.)
float rigLidEdge(int i, int low, float t) {
	int base = 6 + i * 4 + low * 2;
	float f = clamp(t, 0.0, 1.0) * ${g(LID_SAMPLES + 1)} - 1.0;
	int k = int(floor(f));
	float a = f - float(k);
	float s0 = 0.0;
	float s1 = 0.0;
	if (k >= 0 && k < ${LID_SAMPLES}) {
		vec4 v = uRig[base + k / 4];
		int j = k - (k / 4) * 4;
		s0 = j == 0 ? v.x : j == 1 ? v.y : j == 2 ? v.z : v.w;
	}
	int k1 = k + 1;
	if (k1 >= 0 && k1 < ${LID_SAMPLES}) {
		vec4 v = uRig[base + k1 / 4];
		int j = k1 - (k1 / 4) * 4;
		s1 = j == 0 ? v.x : j == 1 ? v.y : j == 2 ? v.z : v.w;
	}
	return mix(s0, s1, a);
}
// (His lids' edges now - upper, lower - over the line between his eye's
// corners, at so far along it: his lower lid up to so far at the most,
// his upper down to his lower, all the way shut.)
vec2 rigLidsNow(int i, float t) {
	float hu = rigLidEdge(i, 0, t);
	float hl = rigLidEdge(i, 1, t);
	float meet = -hl + ${g(RIG.lid.meet)} * (hu + hl);
	float low = -hl + uRig[3].y * (meet + hl);
	return vec2(hu - uRig[3].x * (hu - low), low);
}
int rigEyeOf(vec2 xy) {
	vec4 a = uRig[4];
	vec4 b = uRig[5];
	return distance(xy, (b.xy + b.zw) * 0.5) < distance(xy, (a.xy + a.zw) * 0.5) ? 1 : 0;
}
`;

// THE INSIDE OF HIS MOUTH (mm). His teeth stand round a bow, so far behind
// the line between his lips at the front of him, half so wide and so deep:
// his upper ones' ends so far under that line, each tooth of half of him so
// wide, so long, so pointed, from the middle; his lower ones' over it, inside
// his upper ones so much further. His tongue: a round of it in his jaw, its
// middle so far under the line and behind it, half so big across, up and
// back. Their colors (lit as cloth is, at last: see gpu/heads3d.ts FRAG) -
// a tooth's by its neck and its end, his canines a little of the first. How
// far round a lip's edge it is, at the least, when a pixel is smaller
// (units).
const TEETH = {
	hang: 0.75,
	upper: {
		back: 4,
		bow: [27, 42],
		wide: [8.6, 6.6, 7.6, 7, 6.6, 10],
		end: [2.3, 1.5, 2, 1.2, 0.7, 0.2],
		long: [11, 9.4, 11, 9, 8, 7.4],
		point: [0, 0, 0.6, 0.5, 0.4, 0.2],
	},
	lower: {
		back: 6.6,
		bow: [24.5, 39],
		wide: [5.4, 6, 6.9, 7, 7.2, 11],
		end: [-0.2, -0.1, -0.2, 0.1, 0.1, 0.2],
		long: [8.8, 9, 10, 8.2, 7.6, 6.8],
		point: [0, 0, 0.5, 0.4, 0.3, 0.2],
	},
} as const;
export const MOUTH_INSIDE = {
	tongue: { at: [11.5, -38], r: [22, 13.5, 27] },
	tooth: [222, 212, 194],
	neck: [206, 188, 158],
	gum: [140, 74, 70],
	dark: [22, 8, 8],
	lip: [78, 32, 30],
	tongueC: [156, 82, 78],
	soft: 0.35,
} as const;
const u3 = (a: readonly number[]) =>
	`vec3(${a.map((v) => (v / 255).toFixed(4)).join(", ")})`;
// (Which tooth of half of him is so far round: where in it - under 0 toward
// his middle -, its end - his own, no two of his the same -, how long and
// how pointed.)
const toothGlsl = (name: string, t: (typeof TEETH)["upper" | "lower"]) => {
	let at = 0;
	const rows = t.wide.map((w, i) => {
		const from = at;
		at += w;
		return `${i < t.wide.length - 1 ? `if (s < ${at.toFixed(2)}) ` : ""}return vec4((s - ${(from + w / 2).toFixed(2)}) / ${(w / 2).toFixed(2)}, ${g(t.end[i]!)}, ${g(t.long[i]!)}, ${g(t.point[i]!)});`;
	});
	return `vec4 ${name}(float s) {
	${rows.join("\n\t")}
}`;
};
const UP = TEETH.upper;
const LOW = TEETH.lower;
// ON THE CARD, in the program drawing his head (see gpu/heads3d.ts FRAG),
// after RIG_GLSL: where a pixel of the front of him is, as it is now (p),
// the point of him at rest it shows (q, as it was without his mouth open:
// only where one of his mesh's faces goes from the one lip to the other,
// `side` between 0 and 1 - and then which it is, back in it) and how much of
// it is the inside of his mouth (0 - 1; in `gap`, how far in from his upper
// lip's edge and his lower's, units, and how far across from its middle, of
// its half-width).
export const RIG_MOUTH_GLSL = `
float rigMouth(vec3 p, inout vec3 q, inout float side, out vec3 gap, float px) {
	gap = vec3(0.0);
	vec4 m = uRig[0];
	if (uRig[16].w < 0.5 || m.z <= 0.0 || side < 0.002 || side > 0.998) {
		return 0.0;
	}
	// (Each lip's edge now, over and under this pixel.)
	float xu = q.x;
	float xl = q.x;
	vec3 eu = vec3(0.0);
	vec3 el = vec3(0.0);
	for (int k = 0; k < 2; k++) {
		eu = rigged(vec3(xu, rigSlit(xu), q.z), 0.0, 1.0);
		el = rigged(vec3(xl, rigSlit(xl), q.z), 1.0, 1.0);
		xu += p.x - eu.x;
		xl += p.x - el.x;
		// (Well inside it, near enough.)
		if (min(p.y - eu.y, el.y - p.y) > ${g(RIG.inside)}) {
			break;
		}
	}
	float du = p.y - eu.y;
	float dl = el.y - p.y;
	bool up = du <= dl;
	side = up ? 0.0 : 1.0;
	gap = vec3(du, dl, abs((up ? xu : xl) - m.x) / m.z);
	// (The point of that lip it is: from as far off its edge as it is now,
	// put right for how it has stretched.)
	vec3 r = vec3(up ? xu : xl, 0.0, q.z);
	r.y = rigSlit(r.x) + (up ? min(du, 0.0) : max(-dl, 0.0));
	if (min(du, dl) < 0.0) {
		for (int k = 0; k < 2; k++) {
			r.xy += p.xy - rigged(r, side, 1.0).xy;
		}
	}
	q.xy = r.xy;
	// (Inside it, its edges soft - none where his lips don't part.)
	float soft = max(px, ${g(MOUTH_INSIDE.soft)});
	return clamp(0.5 + 0.5 * min(du, dl) / soft, 0.0, 1.0) * smoothstep(0.0, 2.0 * soft, du + dl);
}
${toothGlsl("toothUp", UP)}
${toothGlsl("toothLow", LOW)}
// (Where the way d from p first meets a bow of teeth, so far behind his
// lips, its middle so far out each way and so deep: mm - how far round it, down, and its way
// out: how much of it is there, a pixel so big - none past its side.)
float rigBow(vec3 p, vec3 d, float back, vec2 bow, float soft, out vec3 hit, out vec3 n) {
	vec2 o = vec2(p.x, p.z + back + bow.y) / bow;
	vec2 v = d.xz / bow;
	float a = dot(v, v);
	float b = dot(o, v);
	float c = dot(o, o) - 1.0;
	float k = b * b - a * c;
	if (k <= 0.0 || a < 1e-6) {
		return 0.0;
	}
	float t = (-b - sqrt(k)) / a;
	vec2 e = o + v * t;
	float th = atan(e.x, e.y);
	hit = vec3(bow.x * th * (1.0 + 0.16 * th * th), p.y + d.y * t, e.y);
	n = normalize(vec3(e.x / bow.x, 0.0, e.y / bow.y));
	return e.y > 0.0 ? smoothstep(0.0, 3.0 * soft / bow.x, k / a) : 0.0;
}
// A TOOTH, seen \`y\` down on it (mm, down him - under 0 up), so far round (x)
// - t, which it is; \`way\` 1 his upper ones', their ends down, -1 his lower:
// its color, how much of it is there; and how it is turned from its bow's own
// way out (round it, down it).
vec4 rigTooth(float x, float y, vec4 t, float way, float soft, out vec2 tip) {
	float own = fract(sin((t.y * 7.3 + t.z) * sign(x) * 12.9898 + floor(uRig[0].z * 8.0) + way) * 437.585453) - 0.5;
	float ax = abs(t.x);
	float end = t.y - way * (0.5 * ax * ax * ax * ax + 0.25 * max(t.x, 0.0) + t.w * pow(ax, 1.4) - 0.6 * own);
	// (From its end up it, of its length.)
	float up = (end - y) * way;
	float is = smoothstep(-soft, soft, up);
	float gum = smoothstep(-0.4, 0.4, up - t.z + 2.0 * t.x * t.x);
	float h = clamp(up / t.z, 0.0, 1.0);
	float seam = smoothstep(0.84, 1.0, ax) * min(0.3 / soft, 1.0);
	vec3 c = mix(${u3(MOUTH_INSIDE.tooth)}, ${u3(MOUTH_INSIDE.neck)}, clamp(0.75 * h * h + 0.22 * min(t.w, 1.0) + 0.3 * own, 0.0, 1.0));
	// (Its very end clearer, the dark behind it through it.)
	c *= mix(vec3(1.0), vec3(0.8, 0.84, 0.88), smoothstep(0.16, 0.0, h) * 0.7);
	c *= (1.0 + 0.07 * own) * (1.0 - 0.36 * seam);
	c = mix(c, ${u3(MOUTH_INSIDE.gum)}, gum);
	tip = mix(vec2(sign(x) * (0.55 * t.x * ax * ax + 0.12 * own), way * mix(0.3, -0.16, h)), vec2(0.0, -0.2 * way), gum);
	return vec4(c, is);
}
// (What light comes to the inside of his mouth, so far round a bow of teeth
// from its front: his cheeks keep it from his back ones.)
float rigLitIn(float z) {
	return mix(1.0, 0.16, smoothstep(0.1, 0.7, 1.0 - z));
}
// (And as they go round out of sight: they are thick, and turn away into the
// dark of him, not cut off.)
float rigRound(vec3 n, vec3 d) {
	return mix(0.2, 1.0, smoothstep(0.02, 0.5, -dot(n, d)));
}
// WHAT IS SEEN OF THE INSIDE OF HIS MOUTH at p (as it is now), looked at
// from \`eye\` (the way to the camera, in his head): its color, the way it
// faces, how wet it shines.
vec3 rigInside(vec3 p, vec3 gap, vec3 eye, float px, out vec3 n, out float wet) {
	float s = max(uRig[18].x, 1.0);
	// (His teeth hang from the middle of the line between his lips, however far
	// under its corners a smile of his bows it.)
	vec3 o = vec3(uRig[0].x, uRig[0].y + ${g(TEETH.hang)} * uRig[0].w, uRig[1].y);
	float du = max(gap.x, 0.0) / s;
	float dl = max(gap.y, 0.0) / s;
	float soft = max(px / s, 0.12);
	vec3 way = -eye;
	vec3 at = (p - o) / s;
	n = vec3(0.0, 0.0, 1.0);
	wet = 0.0;
	// (In the shade of his lips: more so at the corners of his mouth.)
	float corner = smoothstep(1.02, 0.66, gap.z);
	float open = smoothstep(2.0, 15.0, du + dl);
	// (Dark, redder toward his lips; the wet inside of the lower one.)
	vec3 c = mix(${u3(MOUTH_INSIDE.lip)} * corner, ${u3(MOUTH_INSIDE.dark)}, smoothstep(0.0, 1.6, min(du, dl)));
	vec3 hit;
	vec3 hn;
	vec2 tip;
	// (In his jaw, as it has turned.)
	float a = uRig[2].x;
	vec3 pl = (rigTurn(p, -a) - o) / s;
	vec3 wl = vec3(way.x, way.y * cos(a) - way.z * sin(a), way.z * cos(a) + way.y * sin(a));
	// His tongue, round, low in it.
	vec3 tr = vec3(${MOUTH_INSIDE.tongue.r.map(g).join(", ")});
	vec3 to = (pl - vec3(0.0, ${MOUTH_INSIDE.tongue.at.map(g).join(", ")})) / tr;
	// (Down and back out of the way of a shout.)
	to.y -= 5.0 * max(a - 0.2, 0.0);
	vec3 tw = wl / tr;
	float ta = dot(tw, tw);
	float tb = dot(to, tw);
	float tk = tb * tb - ta * (dot(to, to) - 1.0);
	if (tk > 0.0) {
		vec3 e = to - tw * ((tb + sqrt(tk)) / ta);
		float in1 = smoothstep(0.0, 0.12, tk / ta) * smoothstep(-0.15, 0.25, e.z);
		c = mix(c, ${u3(MOUTH_INSIDE.tongueC)} * (0.25 + 0.75 * open * corner) * mix(0.3, 1.0, smoothstep(0.0, 0.8, e.z)) * (1.0 - 0.14 * exp(-e.x * e.x * 60.0)), in1);
		wet = 0.22 * in1 * open;
		n = mix(n, normalize(e / tr * 20.0), in1);
	}
	// His lower teeth, and the gum under them.
	float bow = rigBow(pl, wl, ${g(LOW.back)}, vec2(${LOW.bow.map(g).join(", ")}), soft, hit, hn);
	if (bow > 0.0) {
		vec4 k = rigTooth(hit.x, hit.y, toothLow(abs(hit.x)), -1.0, soft, tip);
		float is = bow * k.a;
		if (is > 0.0) {
			// (Under his upper ones, in their shade.)
			k.rgb *= mix(0.4, 0.86, smoothstep(0.0, 3.0, dl)) * mix(0.55, 1.0, smoothstep(2.0, 7.0, du)) * rigRound(hn, wl) * rigLitIn(hit.z) * mix(0.3, 1.0, corner);
			c = mix(c, k.rgb, is);
			vec3 tn = normalize(hn + vec3(tip.x, tip.y, 0.0));
			n = mix(n, vec3(tn.x, tn.y * cos(a) + tn.z * sin(a), tn.z * cos(a) - tn.y * sin(a)), is);
			wet = mix(wet, 0.35 * corner, is);
		}
	}
	// His upper teeth, and the gum over them.
	bow = rigBow(at, way, ${g(UP.back)}, vec2(${UP.bow.map(g).join(", ")}), soft, hit, hn);
	if (bow > 0.0) {
		vec4 k = rigTooth(hit.x, hit.y, toothUp(abs(hit.x)), 1.0, soft, tip);
		float is = bow * k.a;
		if (is > 0.0) {
			k.rgb *= mix(0.55, 1.0, smoothstep(0.0, 3.4, du)) * rigRound(hn, way) * rigLitIn(hit.z) * mix(0.3, 1.0, corner);
			c = mix(c, k.rgb, is);
			n = mix(n, normalize(hn + vec3(tip.x, tip.y, 0.0)), is);
			wet = mix(wet, 0.5 * corner, is);
		}
	}
	return c;
}
`;

// HIS SKIN'S CREASES (on the card, for his head's pixels: after RIG_GLSL):
// how his skin tips there (across him, down him) as it folds, and how dark
// it is down in the fold - so much of each kind (see rigUnits), a pixel so
// big (units).
export const RIG_FOLD_GLSL = `
uniform sampler2D uFolds;
vec3 rigFold(vec2 q, vec2 much, float px) {
	float s = max(uRig[18].x, 0.5);
	// (Smaller than a pixel, none of it.)
	much *= uRig[18].z * (1.0 - smoothstep(0.6, 1.7, px / s));
	if (max(much.x, much.y) < 0.02) {
		return vec3(0.0);
	}
	vec4 o = rigOn(q);
	vec2 uv = vec2(o.x, ${g(FOLD_MAP.top)} - o.y) * vec2(${(FOLD_MAP.px / FOLD_MAP.w).toFixed(6)}, ${(FOLD_MAP.px / FOLD_MAP.h).toFixed(6)});
	const vec2 e = vec2(${(0.4 / FOLD_MAP.w).toFixed(6)}, ${(0.4 / FOLD_MAP.h).toFixed(6)}) * ${g(FOLD_MAP.px)};
	vec3 h = vec3(
		dot(texture(uFolds, uv).rg - ${(128 / 255).toFixed(6)}, much),
		dot(texture(uFolds, uv + vec2(e.x, 0.0)).rg - texture(uFolds, uv - vec2(e.x, 0.0)).rg, much),
		dot(texture(uFolds, uv + vec2(0.0, e.y)).rg - texture(uFolds, uv - vec2(0.0, e.y)).rg, much)
	) * ${(255 / 127).toFixed(4)};
	return vec3(vec2(o.z < 0.0 ? -h.y : h.y, h.z) * ${(RIG.fold.deep / 0.8).toFixed(4)},
		clamp(-h.x, 0.0, 1.0) * ${g(RIG.fold.dark)});
}
`;
