import { TONE_N } from "../toneTable.ts";
import { compileSoon, type Prog } from "./gl.ts";
import { EXPOSURE, TONE_HI, TONE_LO } from "./props.ts";

// THE PEOPLE COURTSIDE AS PICTURES OF THEMSELVES, FOR A PHONE: a body in one
// of his poses, or a head, seen from one way round - taken by the card
// itself, of the same models the near ones are drawn as (see
// courtsidePeople.ts), the first time anybody is seen so, and kept. Then
// everybody of that body, sat so and seen so, is that picture in his own
// colors: two faces of him, looking like the 1,400 it was taken of - where a
// hundred and sixty-five of them in sight were 33,000 faces, a quarter of a
// phone's frame, and all made of the fewest there are: heads of sixty, their
// shoulders come to points (2026-12-23).
//
// WHAT IS IN A PICTURE: not his colors, but how much light is on him there
// and which of his four colors it is (across and up a square with one at each
// corner: see WHERE) - so one does for everybody made the same.
//
// HOW MANY: as many as fit in one picture of 1024 x 960 (4 MB, and a half as
// big one of it to look at from farther off): the one longest out of sight
// makes room for the next. A few taken a frame, before the picture on the
// screen is begun (see picturesTaken); till his is, he is drawn as he was.

type Gl = WebGL2RenderingContext;

// ---- the ways round he is seen ---------------------------------------------

// All the way round him, from straight ahead of him, and from how far up.
export const ROUND = 16;
const ROUND_STEP = (2 * Math.PI) / ROUND;
export const UPS = [-10, 10, 30, 50].map((d) => (d * Math.PI) / 180);
export const WAYS = ROUND * UPS.length;

// Which of them he is seen, from the way to the eye from him, as he is turned
// (x ahead, y his side, z up; 1 long).
export const wayOf = (x: number, y: number, z: number): number => {
	const a = (Math.round(Math.atan2(y, x) / ROUND_STEP) + ROUND) % ROUND;
	const up = Math.asin(Math.max(-1, Math.min(1, z)));
	let e = 0;
	while (e < UPS.length - 1 && up > (UPS[e]! + UPS[e + 1]!) / 2) {
		e += 1;
	}
	return a * UPS.length + e;
};

// Each way's picture: to its right, up it, and out of it (at the eye) - in
// his own terms.
export const AXES = new Float32Array(WAYS * 9);
for (let w = 0; w < WAYS; w++) {
	const a = Math.floor(w / UPS.length) * ROUND_STEP;
	const e = UPS[w % UPS.length]!;
	const c = Math.cos(e);
	AXES.set(
		[
			-Math.sin(a),
			Math.cos(a),
			0,
			-Math.sin(e) * Math.cos(a),
			-Math.sin(e) * Math.sin(a),
			c,
			c * Math.cos(a),
			c * Math.sin(a),
			Math.sin(e),
		],
		w * 9,
	);
}

// ---- how big each is -------------------------------------------------------

// How far out he comes each way he is taken from: ahead of him and all the way
// round (a picture's sides are those a quarter round from it), then up each
// way's picture, then down it.
const UP_AT = ROUND;
const DOWN_AT = ROUND + WAYS;
export const N_OUT = ROUND + 2 * WAYS;
const TURNS = Array.from({ length: ROUND / 2 }, (_, a) => [
	Math.cos(a * ROUND_STEP),
	Math.sin(a * ROUND_STEP),
]);
// (Of so many points, four numbers each, those of `index`; into `to`. In the
// file's own numbers, his side as the court has it: see `v.y` in
// courtsidePeople.ts.)
export const farthestOut = (
	at: Int16Array,
	from: number,
	index: readonly number[],
	to: Int16Array,
	into: number,
) => {
	const most = new Float64Array(N_OUT).fill(-Infinity);
	for (const j of index) {
		const i = (from + j) * 4;
		const x = at[i]!;
		const y = -at[i + 1]!;
		const z = at[i + 2]!;
		for (let a = 0; a < ROUND / 2; a++) {
			const t = TURNS[a]!;
			const ahead = x * t[0]! + y * t[1]!;
			most[a] = Math.max(most[a]!, ahead);
			most[a + ROUND / 2] = Math.max(most[a + ROUND / 2]!, -ahead);
			for (let e = 0; e < UPS.length; e++) {
				const w = a * UPS.length + e;
				const o = w + WAYS / 2;
				const back = ahead * AWAY[e]![0]!;
				const up = z * AWAY[e]![1]!;
				most[UP_AT + w] = Math.max(most[UP_AT + w]!, up - back);
				most[DOWN_AT + w] = Math.max(most[DOWN_AT + w]!, back - up);
				most[UP_AT + o] = Math.max(most[UP_AT + o]!, up + back);
				most[DOWN_AT + o] = Math.max(most[DOWN_AT + o]!, -back - up);
			}
		}
	}
	for (let k = 0; k < N_OUT; k++) {
		to[into + k] = Math.ceil(most[k]!);
	}
};
const AWAY = UPS.map((e) => [Math.sin(e), Math.cos(e)]);
// (One of those of his, seen this way: left, right, down and up of where his
// numbers are from.)
export const outOf = (
	out: Int16Array,
	from: number,
	way: number,
): [number, number, number, number] => {
	const right = (Math.floor(way / UPS.length) + ROUND / 4) % ROUND;
	return [
		-out[from + ((right + ROUND / 2) % ROUND)]!,
		out[from + right]!,
		-out[from + DOWN_AT + way]!,
		out[from + UP_AT + way]!,
	];
};

// ---- where they are kept ---------------------------------------------------

const SIZE = 1024;
const TALL = 960;
// Heads along the top, bodies under them (px each) - a body close to the
// camera in the place of four (see BIG).
type Shelf = {
	w: number;
	h: number;
	top: number;
	cols: number;
	n: number;
	// Feet round him left clear.
	clear: number;
	// The middle of him: feet over the floor.
	middle: number;
};
const HEAD: Shelf = {
	w: 32,
	h: 40,
	top: 0,
	cols: SIZE / 32,
	n: (SIZE / 32) * 4,
	clear: 0.03,
	middle: 0,
};
const BODY: Shelf = {
	w: 64,
	h: 80,
	top: 160,
	cols: SIZE / 64,
	n: (SIZE / 64) * 10,
	clear: 0.08,
	middle: 2.2,
};
export const MIDDLE = BODY.middle;
const SLOTS = HEAD.n + BODY.n;
// (Left clear round each in its place, so none is seen in the next.)
const EDGE = 2;
// A foot of a body more px of the picture than this: kept twice as big - this
// many times that, each time there was no room for one, and less again as
// there is.
const BIG = 22;
const BIGGER = 1.15;
const BIGGEST = 100;
// Taken twice as big as they are kept, so many at once: two big
// ones, or four small in the place of each.
const TWICE = 2;
const BLOCKS = 2;
const TAKEN_W = BLOCKS * 2 * BODY.w * TWICE;
const TAKEN_H = 2 * BODY.h * TWICE;
const AT_ONCE = BLOCKS * 4;
// (And so many times over a frame.)
const TIMES = 2;
// (A slot's own place; a big one's is its first's, and the one beside it,
// the one over each.)
const FOUR = [0, 1, BODY.cols, BODY.cols + 1];

// What of him is which of the four colors - 0 or 1 across, 0 or 1 up -, and
// how much of the light on it (his skin, his top, ... in the order of COLORS,
// then black and white). What runs from one into the other on him beside it,
// not across the square: halfway there is all four of them. And the colors
// those are: see v00 - v11 in the shader.
const WHERE = {
	// (`own`: a suit or a jersey, a second color drawn on it. On the rest
	// there is none, and their shoes have the place.)
	body: (own: boolean) => {
		const top = [0, 0, 1];
		const pants = own ? [1, 1, 1] : [0, 1, 1];
		const last = own ? [0, 1, 1] : [1, 1, 1];
		const skin = [1, 0, 1];
		const dark = [pants[0]!, pants[1]!, 0.3];
		return [
			skin,
			top,
			own ? last : top,
			pants,
			skin,
			own ? pants : last,
			top,
			own ? last : top,
			dark,
			last,
		];
	},
	// (His hair, his skin, his cap, and white.)
	head: [
		[1, 0, 1],
		[0, 0, 1],
		[0, 0, 1],
		[0, 0, 1],
		[0, 0, 1],
		[0, 0, 1],
		[0, 1, 1],
		[1, 1, 1],
		[0, 0, 0.5],
		[1, 1, 1],
	],
};
export const MODE_SHOES = 0;
export const MODE_OWN = 1;
export const MODE_HEAD = 2;
// (Whose partner each color is: see drawnOn.)
export const OTHER = [4, 2, 7, 3, 4, 9, 7, 7, 8, 9];

// A light on him this bright is as bright as one is kept.
const TAKE_VERT = (wide: number, bits: number) => `#version 300 es
precision highp float;
precision highp int;
precision highp isampler2D;
layout(location = 0) in vec4 aAux;
uniform isampler2D uPoints;
uniform int uFrom;
uniform mat4 uTo;
uniform vec3 uWhere[10];
out vec3 vC;
const int OTHER[10] = int[10](${OTHER.join(", ")});
void main() {
	int i = uFrom + gl_VertexID;
	vec4 p = vec4(texelFetch(uPoints, ivec2(i & ${wide - 1}, i >> ${bits}), 0));
	gl_Position = uTo * vec4(p.xyz, 1.0);
	int part = int(aAux.x + 0.5) & 15;
	vec3 own = uWhere[part];
	vec3 on = mix(own, uWhere[OTHER[part]], aAux.z / 255.0);
	// (White on him, or red: that much lighter, darker.)
	float w = aAux.w / 127.0 - ${(128 / 127).toFixed(6)};
	float light = p.w / 255.0 * sqrt(max(aAux.y / 128.0 * own.z * (w > 0.0 ? 1.0 + w : 1.0 + 0.6 * w), 0.0));
	vC = vec3(min(light, 1.0), on.xy);
}`;
const TAKE_FRAG = `#version 300 es
precision mediump float;
in vec3 vC;
out vec4 o;
void main() {
	o = vec4(vC, 1.0);
}`;
// (Into its place: four reads of what was taken for each px kept.)
const KEEP_VERT = `#version 300 es
layout(location = 0) in vec4 aFrom;
layout(location = 1) in vec4 aTo;
out vec2 vUv;
void main() {
	vec2 c = vec2(gl_VertexID & 1, gl_VertexID >> 1);
	vUv = aFrom.xy + aFrom.zw * c;
	gl_Position = vec4((aTo.xy + aTo.zw * c) * 2.0 - 1.0, 0.0, 1.0);
}`;
const KEEP_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
uniform sampler2D uTaken;
uniform vec2 uStep;
out vec4 o;
void main() {
	o = 0.25 * (texture(uTaken, vUv + uStep) + texture(uTaken, vUv - uStep) +
		texture(uTaken, vUv + vec2(uStep.x, -uStep.y)) + texture(uTaken, vUv - vec2(uStep.x, -uStep.y)));
}`;
const DRAW_VERT = (own: string, lightest: number) => `#version 300 es
precision highp float;
precision highp int;
// Where he is (and who he is, whose colors, how much of the light: see
// packed); how he is turned, and the floor under him (across); how big he is,
// how much nearer the eye than his middle, which place his picture is in (and
// whether a big one: see placeOf), the floor under him (along); his picture's
// left, foot, how wide, how high, from his middle.
layout(location = 0) in vec4 aAt;
layout(location = 1) in vec4 aTurned;
layout(location = 2) in vec4 aAs;
layout(location = 3) in vec4 aBox;
uniform vec3 uEye;
uniform mat4 uM;
uniform sampler2D uColors;
out vec2 vUv;
out float vLight;
flat out vec3 v00;
flat out vec3 v10;
flat out vec3 v01;
flat out vec3 v11;
${own}
vec3 colorOf(int part, int who) {
	return worn(texelFetch(uColors, ivec2(part, who), 0).rgb);
}
void main() {
	vec2 c = vec2(gl_VertexID & 1, gl_VertexID >> 1);
	// The way up he is, and the way to the eye from the middle of him.
	vec4 q = vec4(aTurned.xyz, sqrt(max(1.0 - dot(aTurned.xyz, aTurned.xyz), 0.0)));
	vec3 up = vec3(2.0 * (q.x * q.z + q.w * q.y), 2.0 * (q.y * q.z - q.w * q.x), 1.0 - 2.0 * (q.x * q.x + q.y * q.y));
	int place = int(aAs.z + 0.5);
	float big = float(1 + (place & 1));
	int slot = place >> 1;
	bool body = slot >= ${HEAD.n};
	float size = abs(aAs.x);
	vec3 mid = aAt.xyz + up * (body ? ${MIDDLE.toFixed(4)} * size : 0.0);
	vec3 away = normalize(uEye - mid);
	// The picture's right (up x out), its up (what of his own is across the way
	// to the eye).
	vec3 right = cross(up, away);
	right /= max(length(right), 1e-6);
	vec2 at = (aBox.xy + aBox.zw * c) * vec2(aAs.x, size);
	vec4 p = uM * vec4(mid + right * at.x + cross(away, right) * at.y, 1.0);
	// (How near: as upright as he is, not leant back to face the camera - over
	// the floor under him, not leant with him.)
	vec4 stands = uM * vec4(vec3(aTurned.w, aAs.w, mid.z) + up * at.y + away * aAs.y, 1.0);
	gl_Position = vec4(p.xy, stands.z / stands.w * p.w, p.w);
	ivec2 cell = body ? ivec2((slot - ${HEAD.n}) % ${BODY.cols}, (slot - ${HEAD.n}) / ${BODY.cols}) : ivec2(slot % ${HEAD.cols}, slot / ${HEAD.cols});
	vec2 wide = body ? vec2(${BODY.w}, ${BODY.h}) : vec2(${HEAD.w}, ${HEAD.h});
	vec2 from = vec2(cell) * wide + vec2(0, body ? ${BODY.top} : ${HEAD.top}) + ${EDGE}.0;
	vUv = (from + (wide * big - ${2 * EDGE}.0) * c) / vec2(${SIZE}, ${TALL});
	int k = int(aAt.w);
	vLight = fract(aAt.w) * ${lightest.toFixed(6)};
	int who = k & 4095;
	int mode = k >> 12;
	bool head = mode == ${MODE_HEAD};
	v00 = colorOf(head ? 4 : 1, who);
	v10 = colorOf(0, who);
	v01 = colorOf(head ? 6 : mode == ${MODE_OWN} ? 2 : 3, who);
	v11 = head ? vec3(0.72) : colorOf(mode == ${MODE_OWN} ? 3 : 5, who);
}`;
const DRAW_FRAG = `#version 300 es
precision highp float;
precision highp sampler3D;
in vec2 vUv;
in float vLight;
flat in vec3 v00;
flat in vec3 v10;
flat in vec3 v01;
flat in vec3 v11;
uniform sampler2D uKept;
uniform sampler3D uTone;
out vec4 o;
void main() {
	vec4 t = texture(uKept, vUv);
	float edge = clamp((t.a - 0.5) / max(fwidth(t.a), 0.01) + 0.5, 0.0, 1.0);
	if (edge <= 0.0) {
		discard;
	}
	vec3 p = t.rgb / t.a;
	vec3 c = mix(mix(v00, v10, p.g), mix(v01, v11, p.g), p.b) * (p.r * p.r * vLight);
	c = clamp((log2(max(c * ${EXPOSURE.toFixed(6)}, vec3(1e-9))) - (${TONE_LO.toFixed(5)})) / ${(TONE_HI - TONE_LO).toFixed(5)}, 0.0, 1.0);
	o = vec4(textureLod(uTone, c * ${((TONE_N - 1) / TONE_N).toFixed(6)} + ${(0.5 / TONE_N).toFixed(6)}, 0.0).rgb, edge);
}`;

// ---- on the card -----------------------------------------------------------

// What it takes pictures of: the points on the card, and where in them.
export type Taken = {
	points: WebGLTexture;
	vao: WebGLVertexArrayObject;
	wide: boolean;
	unit: number;
	headUnit: number;
	models: readonly {
		first: number;
		n: number;
		start: number;
		levels: readonly { first: number; n: number; legs: number }[];
		// (Each pose's, him with his legs, then without: see farthestOut.)
		out: Int16Array;
	}[];
	bodies: number;
	// (Which bodies have a color of their own drawn on them: see WHERE.)
	own: readonly boolean[];
};
type Ask = {
	key: number;
	model: number;
	pose: number;
	way: number;
	legs: boolean;
	big: boolean;
};
export type Pictures = {
	of: Taken;
	progs: {
		take: () => Prog | null | undefined;
		keep: () => Prog | null | undefined;
		draw: () => Prog | null | undefined;
	};
	kept?: WebGLTexture;
	fbs: WebGLFramebuffer[];
	// (What they are taken on, let go of when none has been for a while.)
	scratch?: {
		fb: WebGLFramebuffer;
		tex: WebGLTexture;
		depth: WebGLRenderbuffer;
	};
	quiet: number;
	keepBuf?: WebGLBuffer;
	keepVao?: WebGLVertexArrayObject;
	drawBuf?: WebGLBuffer;
	drawVao?: WebGLVertexArrayObject;
	// Which is in each place, and the frame it was last looked at in.
	at: Map<number, number>;
	keys: Int32Array;
	last: Int32Array;
	// (The first of the four a big one is in, for each of them; its own, any
	// other.)
	first: Int32Array;
	// Left, foot, how wide, how high (feet, from his middle).
	box: Float32Array;
	frame: number;
	big: number;
	asks: Ask[];
	asked: Set<number>;
};
const QUIET = 120;
const EASES = 40;

export const picturesFor = (
	gl: Gl,
	of: Taken,
	wideBits: number,
	own: string,
	lightest: number,
): Pictures => ({
	of,
	progs: {
		take: compileSoon(gl, TAKE_VERT(1 << wideBits, wideBits), TAKE_FRAG),
		keep: compileSoon(gl, KEEP_VERT, KEEP_FRAG),
		draw: compileSoon(gl, DRAW_VERT(own, lightest), DRAW_FRAG),
	},
	fbs: [],
	quiet: 0,
	at: new Map(),
	keys: new Int32Array(SLOTS).fill(-1),
	last: new Int32Array(SLOTS).fill(-1),
	first: Int32Array.from({ length: SLOTS }, (_, i) => i),
	box: new Float32Array(SLOTS * 4),
	frame: 0,
	big: BIG,
	asks: [],
	asked: new Set(),
});

const keyOf = (
	model: number,
	pose: number,
	way: number,
	legs: boolean,
	big: boolean,
) => ((model * 32 + pose) * WAYS + way) * 4 + (big ? 2 : 0) + (legs ? 1 : 0);

const isBig = (p: Pictures, slot: number) => (p.keys[slot]! & 2) !== 0;
const look = (p: Pictures, key: number): number => {
	const slot = p.at.get(key);
	if (slot === undefined) {
		return -1;
	}
	if (isBig(p, slot)) {
		for (const i of FOUR) {
			p.last[slot + i] = p.frame;
		}
	} else {
		p.last[slot] = p.frame;
	}
	return slot;
};

// (Still the one that was there, looked at again.)
export const stillKept = (p: Pictures, slot: number, key: number): boolean =>
	p.keys[slot] === key && look(p, key) === slot;

// HIS PICTURE, a foot of him so many px: where it is kept - the nearest to it
// there is, till it is taken (asked for) -, or -1.
export const pictureOf = (
	p: Pictures,
	model: number,
	pose: number,
	way: number,
	legs: boolean,
	px: number,
): number => {
	const big = model < p.of.bodies && px > p.big;
	const key = keyOf(model, pose, way, legs, big);
	const slot = look(p, key);
	if (slot >= 0) {
		return slot;
	}
	if (!p.asked.has(key)) {
		p.asked.add(key);
		p.asks.push({ key, model, pose, way, legs, big });
	}
	const other = look(p, keyOf(model, pose, way, legs, !big));
	if (other >= 0) {
		return other;
	}
	// (Sat there with nothing to do, one way is as good as another.)
	const alike = model < p.of.bodies && pose < ALIKE ? ALIKE : 1;
	for (const by of BESIDE) {
		for (let k = 0; k < alike; k++) {
			const as = alike === 1 ? pose : (pose + k) % alike;
			const from = (way + by * UPS.length + WAYS) % WAYS;
			for (const size of [big, !big]) {
				const beside = look(p, keyOf(model, as, from, legs, size));
				if (beside >= 0) {
					return beside;
				}
			}
		}
	}
	return -1;
};
// (The first of FRAMES: ways of sitting there. And from how many steps round
// him another is near enough.)
const ALIKE = 4;
const BESIDE = [0, 1, -1];

// Room for another: where those longest out of sight are - never any looked
// at just now -, let go of. -1: none.
const roomFor = (p: Pictures, body: boolean, big: boolean): number => {
	const shelf = body ? BODY : HEAD;
	const from = body ? HEAD.n : 0;
	let best = -1;
	let bestAt = p.frame - 1;
	for (let i = 0; i < shelf.n; i++) {
		if (big && (i & 1 || Math.floor(i / shelf.cols) & 1)) {
			continue;
		}
		const s = from + i;
		const at = big
			? Math.max(
					p.last[s]!,
					p.last[s + 1]!,
					p.last[s + shelf.cols]!,
					p.last[s + shelf.cols + 1]!,
				)
			: p.last[s]!;
		if (at < bestAt) {
			best = s;
			bestAt = at;
		}
	}
	if (best >= 0) {
		for (const i of big ? FOUR : [0]) {
			const first = p.first[best + i]!;
			if (p.keys[first]! >= 0) {
				p.at.delete(p.keys[first]!);
				const was = isBig(p, first) ? FOUR : [0];
				p.keys[first] = -1;
				for (const j of was) {
					p.first[first + j] = first + j;
				}
			}
		}
	}
	return best;
};

// Its place, from now on (or -1).
export const placeFor = (
	p: Pictures,
	{ key, model, big }: Pick<Ask, "key" | "model" | "big">,
): number => {
	const slot = roomFor(p, model < p.of.bodies, big);
	if (slot >= 0) {
		p.keys[slot] = key;
		p.at.set(key, slot);
		for (const i of big ? FOUR : [0]) {
			p.first[slot + i] = slot;
			p.last[slot + i] = p.frame;
		}
	}
	return slot;
};

const matrix = new Float32Array(16);
const boxOf = (
	{ of, box }: Pictures,
	{ model, pose, way, legs }: Ask,
	slot: number,
	shelf: Shelf,
) => {
	const m = of.models[model]!;
	const unit = model < of.bodies ? of.unit : of.headUnit;
	const [x0, x1, y0, y1] = outOf(
		m.out,
		(pose * 2 + (legs ? 0 : 1)) * N_OUT,
		way,
	).map((v) => v * unit) as [number, number, number, number];
	// (From his middle.)
	const mid = shelf.middle * AXES[way * 9 + 5]!;
	const c = shelf.clear;
	box[slot * 4] = x0 - c;
	box[slot * 4 + 1] = y0 - mid - c;
	box[slot * 4 + 2] = x1 - x0 + 2 * c;
	box[slot * 4 + 3] = y1 - y0 + 2 * c;
};

const toKeep = new Float32Array(AT_ONCE * 8);

const setUp = (gl: Gl, p: Pictures) => {
	if (!p.kept) {
		const t = gl.createTexture();
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texStorage2D(gl.TEXTURE_2D, 2, gl.RGBA8, SIZE, TALL);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		p.kept = t;
		for (const level of [0, 1]) {
			const fb = gl.createFramebuffer();
			gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
			gl.framebufferTexture2D(
				gl.FRAMEBUFFER,
				gl.COLOR_ATTACHMENT0,
				gl.TEXTURE_2D,
				t,
				level,
			);
			p.fbs.push(fb);
		}
		p.keepBuf = gl.createBuffer();
		p.keepVao = gl.createVertexArray();
		gl.bindVertexArray(p.keepVao);
		gl.bindBuffer(gl.ARRAY_BUFFER, p.keepBuf);
		gl.bufferData(gl.ARRAY_BUFFER, toKeep.byteLength, gl.DYNAMIC_DRAW);
		for (const i of [0, 1]) {
			gl.enableVertexAttribArray(i);
			gl.vertexAttribPointer(i, 4, gl.FLOAT, false, 32, i * 16);
			gl.vertexAttribDivisor(i, 1);
		}
		gl.bindVertexArray(null);
	}
	if (!p.scratch) {
		const tex = gl.createTexture();
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, tex);
		gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA8, TAKEN_W, TAKEN_H);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		const depth = gl.createRenderbuffer();
		gl.bindRenderbuffer(gl.RENDERBUFFER, depth);
		gl.renderbufferStorage(
			gl.RENDERBUFFER,
			gl.DEPTH_COMPONENT16,
			TAKEN_W,
			TAKEN_H,
		);
		const fb = gl.createFramebuffer();
		gl.bindFramebuffer(gl.FRAMEBUFFER, fb);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			tex,
			0,
		);
		gl.framebufferRenderbuffer(
			gl.FRAMEBUFFER,
			gl.DEPTH_ATTACHMENT,
			gl.RENDERBUFFER,
			depth,
		);
		p.scratch = { fb, tex, depth };
	}
	return p.scratch;
};
const dropScratch = (gl: Gl, p: Pictures) => {
	if (p.scratch) {
		gl.deleteFramebuffer(p.scratch.fb);
		gl.deleteTexture(p.scratch.tex);
		gl.deleteRenderbuffer(p.scratch.depth);
		p.scratch = undefined;
	}
};

// THOSE ASKED FOR LAST FRAME TAKEN - a few of them, or `all` (under black) -
// before anything of this frame's picture is drawn. Leaves the card drawing
// into nothing of its own: the caller says where to next. True if any was.
export const picturesTaken = (gl: Gl, p: Pictures, all: boolean): boolean => {
	p.frame += 1;
	const { asks } = p;
	if (asks.length === 0) {
		p.quiet += 1;
		if (p.quiet % EASES === 0) {
			p.big = Math.max(BIG, p.big / BIGGER);
		}
		if (p.quiet === QUIET) {
			dropScratch(gl, p);
		}
		return false;
	}
	p.quiet = 0;
	const take = p.progs.take();
	const keep = p.progs.keep();
	let taken = false;
	if (take && keep) {
		for (let i = 0; asks.length > 0 && (all || i < TIMES); i++) {
			asks.splice(0, takeOnce(gl, p, asks, take, keep));
			taken = true;
		}
	}
	// (Asked for again next frame, by whoever is still seen so.)
	asks.length = 0;
	p.asked.clear();
	return taken;
};
// (How many of them were seen to.)
const takeOnce = (
	gl: Gl,
	p: Pictures,
	asks: readonly Ask[],
	take: Prog,
	keep: Prog,
): number => {
	const { of } = p;
	const scratch = setUp(gl, p);
	let n = 0;
	let used = 0;
	let took = 0;
	for (const ask of asks) {
		const body = ask.model < of.bodies;
		const shelf = body ? BODY : HEAD;
		const from = body ? HEAD.n : 0;
		// (A small one in a quarter of the place of a big one.)
		const units = ask.big ? 4 : 1;
		const place = Math.ceil(used / units) * units;
		if (place + units > AT_ONCE) {
			break;
		}
		const slot = placeFor(p, ask);
		took += 1;
		if (slot < 0) {
			if (ask.big) {
				p.big = Math.min(BIGGEST, p.big * BIGGER);
			}
			continue;
		}
		used = place + units;
		if (n === 0) {
			gl.bindFramebuffer(gl.FRAMEBUFFER, scratch.fb);
			gl.viewport(0, 0, TAKEN_W, TAKEN_H);
			gl.disable(gl.SCISSOR_TEST);
			gl.disable(gl.STENCIL_TEST);
			gl.disable(gl.BLEND);
			gl.disable(gl.CULL_FACE);
			gl.enable(gl.DEPTH_TEST);
			gl.depthFunc(gl.LEQUAL);
			gl.depthMask(true);
			gl.clearColor(0, 0, 0, 0);
			gl.clearDepth(1);
			gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
			gl.useProgram(take.p);
			gl.bindVertexArray(of.vao);
			gl.activeTexture(gl.TEXTURE0);
			gl.bindTexture(gl.TEXTURE_2D, of.points);
			gl.uniform1i(take.u("uPoints"), 0);
		}
		boxOf(p, ask, slot, shelf);
		const m = of.models[ask.model]!;
		const [x0, y0, w, h] = [0, 1, 2, 3].map((i) => p.box[slot * 4 + i]!) as [
			number,
			number,
			number,
			number,
		];
		// (From his own numbers to its place on what they are taken on.)
		const unit = body ? of.unit : of.headUnit;
		const A = AXES.subarray(ask.way * 9, ask.way * 9 + 9);
		const big = ask.big ? 2 : 1;
		const px = shelf.w * TWICE * big;
		const py = shelf.h * TWICE * big;
		const block = place >> 2;
		const left = (block * 2 + (place & 1)) * BODY.w * TWICE;
		const foot = ((place >> 1) & 1) * BODY.h * TWICE;
		const pad = EDGE * TWICE;
		const sx = (2 * (px - 2 * pad)) / w / TAKEN_W;
		const sy = (2 * (py - 2 * pad)) / h / TAKEN_H;
		const mid = shelf.middle;
		for (let c = 0; c < 3; c++) {
			const u = c === 1 ? -unit : unit;
			matrix[c * 4] = A[c]! * u * sx;
			matrix[c * 4 + 1] = A[3 + c]! * u * sy;
			matrix[c * 4 + 2] = (-A[6 + c]! * u) / 10;
			matrix[c * 4 + 3] = 0;
		}
		matrix[12] = (2 * (left + pad)) / TAKEN_W - 1 - (x0 + mid * A[2]!) * sx;
		matrix[13] = (2 * (foot + pad)) / TAKEN_H - 1 - (y0 + mid * A[5]!) * sy;
		matrix[14] = (mid * A[8]!) / 10;
		matrix[15] = 1;
		gl.uniformMatrix4fv(take.u("uTo"), false, matrix);
		gl.uniform1i(take.u("uFrom"), m.start - m.first + ask.pose * m.n);
		gl.uniform3fv(
			take.u("uWhere"),
			(body ? WHERE.body(of.own[ask.model]!) : WHERE.head).flat(),
		);
		const level = m.levels[0]!;
		gl.drawElements(
			gl.TRIANGLES,
			ask.legs ? level.n : level.n - level.legs,
			of.wide ? gl.UNSIGNED_INT : gl.UNSIGNED_SHORT,
			level.first * (of.wide ? 4 : 2),
		);
		const s = slot - from;
		toKeep.set(
			[
				left / TAKEN_W,
				foot / TAKEN_H,
				px / TAKEN_W,
				py / TAKEN_H,
				((s % shelf.cols) * shelf.w) / SIZE,
				(shelf.top + Math.floor(s / shelf.cols) * shelf.h) / TALL,
				(shelf.w * big) / SIZE,
				(shelf.h * big) / TALL,
			],
			n * 8,
		);
		n += 1;
	}
	if (n === 0) {
		return took;
	}
	// Each into its place, as big as it is kept, then half.
	gl.disable(gl.DEPTH_TEST);
	gl.useProgram(keep.p);
	gl.uniform1i(keep.u("uTaken"), 0);
	gl.bindTexture(gl.TEXTURE_2D, scratch.tex);
	gl.bindVertexArray(p.keepVao!);
	gl.bindBuffer(gl.ARRAY_BUFFER, p.keepBuf!);
	gl.bufferSubData(gl.ARRAY_BUFFER, 0, toKeep, 0, n * 8);
	for (const level of [0, 1]) {
		gl.bindFramebuffer(gl.FRAMEBUFFER, p.fbs[level]!);
		gl.viewport(0, 0, SIZE >> level, TALL >> level);
		gl.uniform2f(keep.u("uStep"), (level * 1) / TAKEN_W, (level * 1) / TAKEN_H);
		gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, n);
	}
	gl.bindVertexArray(null);
	gl.bindTexture(gl.TEXTURE_2D, null);
	gl.enable(gl.DEPTH_TEST);
	return took;
};

// ---- drawn -----------------------------------------------------------------

export const MOST_PICTURES = 640;
const EACH = 16;
const put = new Float32Array(MOST_PICTURES * EACH);
let many = 0;
export const pictures = {
	begin() {
		many = 0;
	},
	get many() {
		return many;
	},
	// One of them: his picture (`slot`); where he is (or his head), how that
	// is turned, the floor under him - where in `placed` -; how big - less than
	// nothing: the other way round -, how much nearer the eye than his middle he
	// is taken to be (feet), who. (Where that puts the four corners of his
	// picture is the card's to work out, the same for each: see DRAW_VERT.)
	add(
		p: Pictures,
		slot: number,
		placed: Float64Array,
		at: number,
		turned: number,
		floor: number,
		size: number,
		nearer: number,
		mode: number,
		who: number,
		light: number,
	) {
		if (many === MOST_PICTURES) {
			return;
		}
		const i = many * EACH;
		const b = slot * 4;
		// (One way round and all but one the other are the same turn: that with
		// its last number over nothing, left out.)
		const way = placed[turned + 3]! < 0 ? -1 : 1;
		put[i] = placed[at]!;
		put[i + 1] = placed[at + 1]!;
		put[i + 2] = placed[at + 2]!;
		put[i + 3] =
			who + 4096 * mode + Math.min(255, Math.round(light * 255)) / 256;
		put[i + 4] = placed[turned]! * way;
		put[i + 5] = placed[turned + 1]! * way;
		put[i + 6] = placed[turned + 2]! * way;
		put[i + 7] = placed[floor]!;
		put[i + 8] = size;
		put[i + 9] = nearer;
		put[i + 10] = slot * 2 + (isBig(p, slot) ? 1 : 0);
		put[i + 11] = placed[floor + 1]!;
		put[i + 12] = p.box[b]!;
		put[i + 13] = p.box[b + 1]!;
		put[i + 14] = p.box[b + 2]!;
		put[i + 15] = p.box[b + 3]!;
		many += 1;
	},
	// All of them. (The colors on the card's second unit, the light as the
	// building's is seen on its third: see courtsidePeople.ts.)
	draw(
		gl: Gl,
		p: Pictures,
		prog: Prog,
		m: Float32Array,
		eye: ArrayLike<number>,
	) {
		if (many === 0) {
			return;
		}
		if (!p.drawBuf) {
			p.drawBuf = gl.createBuffer();
			p.drawVao = gl.createVertexArray();
			gl.bindVertexArray(p.drawVao);
			gl.bindBuffer(gl.ARRAY_BUFFER, p.drawBuf);
			for (let i = 0; i < 4; i++) {
				gl.enableVertexAttribArray(i);
				gl.vertexAttribPointer(i, 4, gl.FLOAT, false, EACH * 4, i * 16);
				gl.vertexAttribDivisor(i, 1);
			}
		}
		gl.useProgram(prog.p);
		gl.bindVertexArray(p.drawVao!);
		gl.bindBuffer(gl.ARRAY_BUFFER, p.drawBuf);
		gl.bufferData(gl.ARRAY_BUFFER, put, gl.DYNAMIC_DRAW, 0, many * EACH);
		gl.activeTexture(gl.TEXTURE0);
		gl.bindTexture(gl.TEXTURE_2D, p.kept!);
		gl.uniform1i(prog.u("uKept"), 0);
		gl.uniform1i(prog.u("uColors"), 1);
		gl.uniform1i(prog.u("uTone"), 2);
		gl.uniformMatrix4fv(prog.u("uM"), false, m);
		gl.uniform3f(prog.u("uEye"), eye[0]!, eye[1]!, eye[2]!);
		gl.enable(gl.SAMPLE_ALPHA_TO_COVERAGE);
		gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, many);
		gl.disable(gl.SAMPLE_ALPHA_TO_COVERAGE);
	},
};
