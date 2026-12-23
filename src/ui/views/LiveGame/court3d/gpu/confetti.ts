import { COURT_H, COURT_W } from "../geometry.ts";
import { compileSoon, type Prog } from "./gl.ts";

// CONFETTI, WON AT HOME: shot up from six cannons round the edge of the
// floor as the horn goes, each on a jet of white that hangs a second or two
// and is gone - up to the boards, over the floor and the front of the
// stands, then down through the lights for the better part of a quarter of
// a minute, turning over, and left lying all over the floor (as it is at a
// title won at home: seen in the pictures of a dozen of them, 1998 to 2025).
//
// All of it worked out by the card itself from which piece it is and how
// long since (nothing kept, nothing sent but the time): the same on every
// device, however it is shown, a moment gone back to included.

// How many pieces of it.
const PIECES = { phone: 8000, computer: 36_000 };
// The cannons (feet, on the floor's edge).
const CANNONS = [
	[-3, -3],
	[COURT_W / 2, -4],
	[COURT_W + 3, -3],
	[COURT_W + 3, COURT_H + 3],
	[COURT_W / 2, COURT_H + 5],
	[-3, COURT_H + 3],
] as const;
// The last of it out of them this long after the first (seconds), and all
// of it down by.
const FEED = 6.5;
const DOWN_BY = 28;
// The puffs of a jet, and when each jet goes (seconds).
const PUFFS = { phone: 9, computer: 22 };
const JETS = [0, 2.1, 4.3] as const;
const JET_LONG = 1.1;
const PUFF_LIVES = 1.9;

const HASH = `
float h1(uint k, uint n) {
	uint s = k * 747796405u + n * 2891336453u + 17u;
	s = ((s >> ((s >> 28u) + 4u)) ^ s) * 277803737u;
	s = (s >> 22u) ^ s;
	return float(s >> 8u) / 16777216.0;
}`;
const GUNS = `const vec2 GUN[6] = vec2[6](${CANNONS.map(
	([x, y]) => `vec2(${x.toFixed(2)}, ${y.toFixed(2)})`,
).join(", ")});`;

const VERT = `#version 300 es
precision highp float;
precision highp int;
uniform mat4 uM;
uniform float uT;
uniform float uHow;
uniform float uPx;
uniform float uLeast;
uniform int uDown;
uniform vec3 uEye;
uniform vec3 uCol[4];
uniform vec3 uTint;
uniform uint uSeed;
flat out vec3 vCol;
${GUNS}
${HASH}
void main() {
	uint k = uint(gl_InstanceID) + uSeed;
	float dt = uT - ${FEED.toFixed(1)} * pow(h1(k, 1u), 1.7);
	gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
	vCol = vec3(0.0);
	if (dt < 0.0) {
		return;
	}
	// Where it comes down: on the floor, or some of it out over the stands.
	bool off = h1(k, 2u) < 0.34;
	vec2 u = vec2(h1(k, 3u), h1(k, 4u));
	vec2 to = off
		? mix(vec2(-46.0, -40.0), vec2(${(COURT_W + 46).toFixed(1)}, ${(COURT_H + 40).toFixed(1)}), u)
		: mix(vec2(-9.0, -7.0), vec2(${(COURT_W + 9).toFixed(1)}, ${(COURT_H + 8).toFixed(1)}), u);
	// Up fast, stopped by the air, down slowly.
	float top = 14.0 + (18.0 + 20.0 * uHow) * pow(h1(k, 5u), 0.75);
	float v = 3.0 + 3.0 * h1(k, 6u);
	float land = (2.5 + top) / v + 0.9;
	bool down = dt >= land;
	float a = min(dt, land);
	float up = 1.0 - exp(-a / 0.4);
	float z = 2.5 + top * up - v * (a - 0.9 * (1.0 - exp(-a / 0.9)));
	vec2 from = GUN[int(k % 6u)];
	vec2 at = mix(from, to, 0.42 * up + 0.58 * (1.0 - exp(-a / 2.6)));
	float p1 = h1(k, 7u) * 6.2832;
	float drift = min(1.0, a * 0.7);
	at += drift * vec2(sin(a * 1.7 + p1), cos(a * 1.3 + p1 * 1.7)) * (0.5 + v * 0.14);
	// (Over the stands, down among whoever is in them, seen no more.)
	vec2 past = max(vec2(0.0), max(vec2(-14.0, -11.0) - at, at - vec2(${(COURT_W + 14).toFixed(1)}, ${(COURT_H + 11).toFixed(1)})));
	float out_ = length(past);
	if (out_ > 0.0 && (z < 3.0 + out_ * 0.5 || down)) {
		return;
	}
	if (down != (uDown == 1)) {
		return;
	}
	float yaw = p1 * 3.0 + a * (0.6 + 2.2 * h1(k, 8u));
	float roll = down ? (h1(k, 9u) - 0.5) * 0.7 : a * (3.5 + 6.5 * h1(k, 9u)) + p1;
	float pitch = down ? 0.0 : sin(a * 2.3 + p1) * 0.7;
	z = down ? 0.03 + 0.05 * h1(k, 10u) : max(z, 0.05);
	float cy = cos(yaw), sy = sin(yaw), cr = cos(roll), sr = sin(roll);
	float cp = cos(pitch), sp = sin(pitch);
	vec3 A = vec3(cy * cp, sy * cp, sp);
	vec3 B0 = vec3(-sy, cy, 0.0);
	vec3 N0 = cross(A, B0);
	vec3 B = B0 * cr + N0 * sr;
	vec3 N = cross(A, B);
	vec4 mid = uM * vec4(at, z, 1.0);
	float px = uPx / max(mid.w, 0.1);
	// (Never thinner than the picture can show.)
	float size = 0.8 + 0.5 * h1(k, 11u);
	// (Right in front of the lens there is none: a camera down on the floor
	// has it falling round what it is on, not over it.)
	size *= smoothstep(7.0, 16.0, mid.w);
	if (size <= 0.0) {
		return;
	}
	float wide = max(0.06 * size, uLeast / px);
	float len = max(0.14 * size, 1.5 * uLeast / px);
	vec2 q = vec2(gl_VertexID & 1, gl_VertexID >> 1) * 2.0 - 1.0;
	vec3 w = vec3(at, z) + A * len * q.x + B * wide * q.y;
	gl_Position = uM * vec4(w, 1.0);
	// Paper, the lights over the floor on it: brighter flat to them, a glint
	// as it turns through them.
	float c = h1(k, 12u);
	vec3 col = c < 0.42 ? uCol[0] : c < 0.76 ? uCol[1] : c < 0.95 ? uCol[2] : uCol[3];
	vec3 see = normalize(uEye - w);
	vec3 half_ = normalize(see + vec3(0.0, 0.0, 1.0));
	float n = abs(N.z);
	float gl = pow(abs(dot(N, half_)), 24.0);
	float lit = (0.5 + 0.5 * n) * mix(1.0, 0.55, smoothstep(0.0, 24.0, out_)) * mix(1.0, 0.8, smoothstep(26.0, 50.0, z));
	vCol = min(vec3(1.0), col * lit + (down ? 0.0 : 0.3) * gl) * uTint;
}`;
const FRAG = `#version 300 es
precision mediump float;
flat in vec3 vCol;
out vec4 oCol;
void main() {
	oCol = vec4(vCol, 1.0);
}`;

const PUFF_VERT = `#version 300 es
precision highp float;
precision highp int;
uniform mat4 uM;
uniform float uT;
uniform int uPuffs;
uniform vec3 uRight;
uniform vec3 uUp;
uniform vec3 uTint;
out vec2 vQ;
out float vA;
out float vS;
out vec3 vC;
${GUNS}
${HASH}
const float JET[3] = float[3](${JETS.map((x) => x.toFixed(1)).join(", ")});
void main() {
	int i = gl_InstanceID;
	int g = i % 6;
	int jet = (i / 6) % 3;
	int n = i / 18;
	uint k = uint(i);
	float age = uT - JET[jet] - 0.12 * h1(uint(g + jet * 6), 40u) - ${JET_LONG.toFixed(2)} * float(n) / float(uPuffs);
	gl_Position = vec4(2.0, 2.0, 2.0, 1.0);
	vQ = vec2(0.0);
	vA = 0.0;
	vS = 0.0;
	vC = vec3(0.0);
	if (age < 0.0 || age > ${PUFF_LIVES.toFixed(2)}) {
		return;
	}
	float up = 1.0 - exp(-age / 0.34);
	float high = (26.0 + 9.0 * h1(k, 41u)) * up;
	vec2 from = GUN[g];
	vec2 in_ = normalize(vec2(${(COURT_W / 2).toFixed(1)}, ${(COURT_H / 2).toFixed(1)}) - from);
	vec2 wob = vec2(h1(k, 42u), h1(k, 43u)) - 0.5;
	vec3 at = vec3(from + in_ * high * 0.2 + wob * high * 0.13, 2.0 + high - age * 1.2);
	float r = 0.7 + 3.4 * (1.0 - exp(-age / 0.7)) * (0.6 + 0.7 * h1(k, 44u)) ;
	vQ = vec2(gl_VertexID & 1, gl_VertexID >> 1) * 2.0 - 1.0;
	float left = 1.0 - age / ${PUFF_LIVES.toFixed(2)};
	vA = 0.42 * pow(left, 1.4) * min(1.0, age / 0.06);
	vS = h1(k, 45u) * 6.28;
	vC = vec3(0.93, 0.95, 1.0) * uTint;
	gl_Position = uM * vec4(at + (uRight * vQ.x + uUp * vQ.y * 1.35) * r, 1.0);
}`;
const PUFF_FRAG = `#version 300 es
precision mediump float;
in vec2 vQ;
in float vA;
in float vS;
in vec3 vC;
out vec4 oCol;
void main() {
	float d = length(vQ);
	float a = atan(vQ.y, vQ.x);
	float edge = 0.78 + 0.13 * sin(a * 3.0 + vS) + 0.09 * sin(a * 5.0 - vS * 2.0);
	float s = vA * (1.0 - smoothstep(0.1, edge, d));
	oCol = vec4(vC * s, s);
}`;

type Card = {
	pieces: () => Prog | null | undefined;
	puffs: () => Prog | null | undefined;
	vao: WebGLVertexArrayObject;
};
const cards = new WeakMap<WebGL2RenderingContext, Card>();
// Its programs ready on this card, or on their way (asked for ahead: see
// scene.ts, in a game that could win it).
export const confettiReady = (gl: WebGL2RenderingContext): boolean => {
	let c = cards.get(gl);
	if (!c) {
		c = {
			pieces: compileSoon(gl, VERT, FRAG),
			puffs: compileSoon(gl, PUFF_VERT, PUFF_FRAG),
			vao: gl.createVertexArray(),
		};
		cards.set(gl, c);
	}
	return !!c.pieces() && !!c.puffs();
};

export type Confetti = {
	// Seconds since it went.
	t: number;
	// How much of it (1: all of it), and how high.
	share: number;
	// (Which of the game's it is: no two alike.)
	seed: number;
	// The team's color, white, their other one, gold (0 to 1 each).
	colors: Float32Array;
};

export const confettiDraw = (
	gl: WebGL2RenderingContext,
	m: Float32Array,
	c: Confetti,
	// Those lying on the floor; or in the air, and the jets.
	where: "floor" | "air",
	view: {
		phone: boolean;
		eye: { x: number; y: number; z: number };
		right: { x: number; y: number; z: number };
		up: { x: number; y: number; z: number };
		// Pixels to a foot, a foot off; and the thinnest a piece is drawn
		// (pixels, from its middle to its edge).
		px: number;
		least: number;
		tint: readonly number[];
	},
) => {
	const card = cards.get(gl);
	const prog = card?.pieces();
	if (!card || !prog || c.t < 0 || (where === "air" && c.t > DOWN_BY)) {
		return;
	}
	const { u } = prog;
	const n = Math.round(
		PIECES[view.phone ? "phone" : "computer"] * Math.min(1, c.share),
	);
	gl.bindVertexArray(card.vao);
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uM"), false, m);
	gl.uniform1f(u("uT"), c.t);
	gl.uniform1f(u("uHow"), c.share);
	gl.uniform1f(u("uPx"), view.px);
	gl.uniform1f(u("uLeast"), view.least);
	gl.uniform1i(u("uDown"), where === "floor" ? 1 : 0);
	gl.uniform3f(u("uEye"), view.eye.x, view.eye.y, view.eye.z);
	gl.uniform3fv(u("uCol"), c.colors);
	gl.uniform3f(u("uTint"), view.tint[0]!, view.tint[1]!, view.tint[2]!);
	gl.uniform1ui(u("uSeed"), c.seed);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.disable(gl.CULL_FACE);
	gl.disable(gl.BLEND);
	gl.depthMask(where === "air");
	gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, n);
	gl.depthMask(true);
	const jetsOver = JETS.at(-1)! + JET_LONG + PUFF_LIVES + 0.2;
	const puffs = card.puffs();
	if (where === "air" && c.share >= 1 && c.t < jetsOver && puffs) {
		const w = puffs.u;
		const each = PUFFS[view.phone ? "phone" : "computer"];
		gl.useProgram(puffs.p);
		gl.uniformMatrix4fv(w("uM"), false, m);
		gl.uniform1f(w("uT"), c.t);
		gl.uniform1i(w("uPuffs"), each);
		gl.uniform3f(w("uRight"), view.right.x, view.right.y, view.right.z);
		gl.uniform3f(w("uUp"), view.up.x, view.up.y, view.up.z);
		gl.uniform3f(w("uTint"), view.tint[0]!, view.tint[1]!, view.tint[2]!);
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		gl.depthMask(false);
		gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, each * 18);
		gl.depthMask(true);
		gl.disable(gl.BLEND);
	}
	gl.bindVertexArray(null);
};
