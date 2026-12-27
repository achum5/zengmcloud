import { makeCanvas, pen2d, type PicCanvas } from "../court3d/canvases.ts";
import type { Camera } from "../court3d/camera.ts";
import { compileSoon, type ProgSoon } from "../court3d/gpu/gl.ts";
import { luminance, shade } from "./color.ts";
import {
	CROSSBAR_Z,
	BENCH_OFF,
	BORDER,
	END_ROOM,
	FIELD_L,
	FIELD_W,
	GOAL_L,
	GOAL_R,
	HASH_IN,
	MID_X,
	MID_Y,
	POST_BACK,
	POST_W,
	SIDE_ROOM,
	UPRIGHT_Z,
	type Pt3,
} from "./geometry.ts";
import type { GridironBall } from "./gridiron.ts";
import { picTexture, rgb1 } from "./gridironTurf.ts";

// THE STADIUM ROUND THE FIELD, AT NIGHT, ON THE GRAPHICS CARD: the wall and
// its boards, two decks of stands and a club between them with people in them,
// the ribbon boards along their fronts, the sky and the banks of lights over
// the rim; the goalposts; and the ball.
//
// The stands are a few flat faces each. Who sits in them is worked out for
// every pixel that shows them: the way the camera looks through that pixel is
// followed on from row to row until it meets somebody - so everybody in them
// stands up off his row, in front of the ones behind, from wherever they are
// seen, and thirty thousand people are not a thing more to draw.

// The foot of the wall, its corners round.
const X0 = -END_ROOM;
const X1 = FIELD_L + END_ROOM;
const Y0 = -SIDE_ROOM;
const Y1 = FIELD_W + SIDE_ROOM;
const ROUND = 48;
// (Half of each straight side of it, a corner's length, and all the way round.)
const HX = (X1 - X0) / 2 - ROUND;
const HY = (Y1 - Y0) / 2 - ROUND;
const QUARTER = (ROUND * Math.PI) / 2;
const AROUND = 4 * (HX + HY + QUARTER);
const WALL_Z = 8;
// Each deck: how far back from the wall and how high its first row is; how
// many rows, how deep and how high each.
type Deck = { d: number; z: number; rows: number; deep: number; rise: number };
const DECKS: readonly Deck[] = [
	{ d: 1.5, z: WALL_Z, rows: 34, deep: 2.7, rise: 1.15 },
	{ d: 80, z: 66, rows: 10, deep: 2.8, rise: 1.5 },
	{ d: 101, z: 98, rows: 36, deep: 2.6, rise: 1.78 },
];
const topOf = (k: Deck) => ({
	d: k.d + k.rows * k.deep,
	z: k.z + k.rows * k.rise,
});
// (Above their rows this much: room for whoever stands up.)
const SHELL = 6.2;
const RIM = topOf(DECKS[2]!);

// What each face is.
const WALL = 3;
const RIBBON = 4;
const DARK = 5;
const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);

const VERT = `#version 300 es
precision highp float;
in vec4 aAt;
uniform mat4 uView;
out vec3 vW;
flat out int vK;
void main() {
	vW = aAt.xyz;
	vK = int(aAt.w + 0.5);
	gl_Position = uView * vec4(aAt.xyz, 1.0);
}`;
const FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vW;
flat in int vK;
uniform vec3 uEye;
uniform float uPx;
uniform float uSoft;
uniform vec3 uTeam[3];
uniform vec3 uAway;
uniform sampler2D uBoard;
uniform sampler2D uRibbon;
uniform float uT;
uniform float uUp;
out vec4 oCol;
float hash(vec2 p) {
	vec3 q = fract(vec3(p.xyx) * 0.1031);
	q += dot(q, q.yzx + 33.33);
	return fract((q.x + q.y) * q.z);
}
vec4 hash4(vec2 p) {
	vec4 q = fract(vec4(p.xyxy) * vec4(0.1031, 0.1030, 0.0973, 0.1099));
	q += dot(q, q.wzxy + 33.33);
	return fract((q.xxyz + q.yzzw) * q.zywx);
}
// Where on the way round the stadium: how far out from the wall, how far
// round it - to the right, looking out from the field - and which way is out.
// (Start: how far round the foot of the wall the middle of that side of it
// is - from the middle of the side across from the cameras.)
void place(vec2 p, out float d, out float round, out vec2 out_, out float bend, out float start) {
	vec2 c = vec2(${f((X0 + X1) / 2)}, ${f((Y0 + Y1) / 2)});
	vec2 half_ = vec2(${f(HX)}, ${f(HY)});
	vec2 q = p - c;
	vec2 sg = vec2(q.x < 0.0 ? -1.0 : 1.0, q.y < 0.0 ? -1.0 : 1.0);
	vec2 e = abs(q) - half_;
	bend = 0.0;
	if (e.x > 0.0 && e.y > 0.0) {
		float r = length(e);
		d = r - ${f(ROUND)};
		out_ = e / r * sg;
		bend = 1.0;
		round = atan(e.y, e.x) - 0.7854;
		start = sg.x * (sg.y < 0.0 ? ${f(HX + QUARTER / 2)} : ${f(HX + QUARTER * 1.5 + 2 * HY)});
		if (sg.x * sg.y < 0.0) {
			round = -round;
		}
	} else if (e.x > e.y) {
		d = e.x - ${f(ROUND)};
		out_ = vec2(sg.x, 0.0);
		round = q.y * sg.x;
		start = sg.x * ${f(HX + QUARTER + HY)};
	} else {
		d = e.y - ${f(ROUND)};
		out_ = vec2(0.0, sg.y);
		round = -q.x * sg.y;
		start = sg.y < 0.0 ? 0.0 : ${f(2 * HX + 2 * HY + 2 * QUARTER)};
	}
}
const float D0[3] = float[3](${DECKS.map((k) => f(k.d)).join(", ")});
const float Z0[3] = float[3](${DECKS.map((k) => f(k.z)).join(", ")});
const float ROWS[3] = float[3](${DECKS.map((k) => f(k.rows)).join(", ")});
const float DEEP[3] = float[3](${DECKS.map((k) => f(k.deep)).join(", ")});
const float RISE[3] = float[3](${DECKS.map((k) => f(k.rise)).join(", ")});
float cover(float d, float w) {
	return clamp(0.5 - d / w, 0.0, 1.0);
}
float box(vec2 p, vec2 b, float r) {
	vec2 q = abs(p) - b + r;
	return length(max(q, 0.0)) + min(max(q.x, q.y), 0.0) - r;
}
vec3 shirtOf(vec4 r) {
	// (Most of them in the home team's colors, a few in the visitors'.)
	if (r.x < 0.34) return uTeam[0];
	if (r.x < 0.47) return uTeam[1];
	if (r.x < 0.57) return vec3(0.82, 0.82, 0.8);
	if (r.x < 0.62) return uAway;
	if (r.x < 0.76) return vec3(0.09, 0.095, 0.11);
	if (r.x < 0.86) return vec3(0.33, 0.34, 0.37);
	return mix(vec3(0.16, 0.2, 0.32), vec3(0.46, 0.3, 0.22), fract(r.x * 57.0));
}
vec3 skinOf(float r) {
	return mix(vec3(0.26, 0.155, 0.105), vec3(0.8, 0.59, 0.47), smoothstep(0.1, 0.75, r));
}
// Somebody at a seat: x across from its middle, h up off his step; what he
// covers of it, and his color.
vec4 fan(vec2 seat, float x, float h, float w) {
	vec4 r = hash4(seat);
	if (r.w < 0.045) {
		return vec4(0.0);
	}
	vec4 r2 = hash4(seat + 71.3);
	float up = r2.x < 0.16 + uUp ? 1.0 : 0.0;
	float beat = sin(uT * (1.6 + r2.y * 1.8) + r2.z * 40.0);
	float lift = up * 1.35 + (0.03 + 0.12 * up * r2.w) * beat;
	x += (r.y - 0.5) * 0.35;
	float y = h - lift;
	float big = 0.9 + 0.2 * r.z;
	vec3 shirt = shirtOf(r) * (0.78 + 0.44 * r2.z);
	vec3 skin = skinOf(r2.y);
	float a = 0.0;
	vec3 c = vec3(0.0);
	// His lap, or his legs.
	float legs = cover(box(vec2(x, h - 0.9 - lift * 0.5), vec2(0.6 * big, 1.0 + lift * 0.5), 0.2), w);
	c = vec3(0.075, 0.08, 0.1);
	a = legs;
	// His trunk, broad at the shoulders.
	float trunk = cover(box(vec2(x * (1.0 + 0.12 * (3.2 - y)), y - 2.35), vec2(0.7 * big, 0.98), 0.38), w);
	c = mix(c, shirt * (0.62 + 0.38 * smoothstep(1.3, 3.2, y)), trunk);
	a = max(a, trunk);
	// (His arms up, some of them on their feet.)
	if (up > 0.5 && r2.w > 0.5) {
		float ax = abs(x) - 0.72 - 0.14 * (y - 3.0);
		float arm = cover(box(vec2(ax, y - 3.9), vec2(0.13, 1.0), 0.13), w);
		c = mix(c, y > 4.0 ? skin : shirt, arm);
		a = max(a, arm);
	}
	vec2 hd = vec2(x, y - 3.82) / vec2(0.36, 0.46);
	float head = cover((length(hd) - 1.0) * 0.4, w);
	bool cap = r.w > 0.72;
	vec3 top = cap ? (r2.y > 0.5 ? uTeam[0] : uTeam[1] * 0.9) : mix(vec3(0.05, 0.035, 0.03), vec3(0.32, 0.22, 0.13), r2.z * r2.z);
	c = mix(c, mix(skin, top, cover(3.94 + 0.12 * (r.z - 0.5) - y, w)), head);
	a = max(a, head);
	return vec4(c, a);
}
vec3 stand(vec3 from, vec3 V, int k, float w) {
	float d, round, bend, start;
	vec2 out_;
	place(from.xy, d, round, out_, bend, start);
	float Vd = dot(V.xy, out_);
	if (Vd < 0.03) {
		discard;
	}
	float Vs = dot(V.xy, vec2(-out_.y, out_.x));
	float row = max(0.0, ceil((d - D0[k]) / DEEP[k] - 0.55));
	vec3 c = vec3(0.0);
	float left = 1.0;
	float dim = 1.0;
	for (int i = 0; i < 5; i++) {
		if (row >= ROWS[k]) {
			break;
		}
		float at = D0[k] + (row + 0.55) * DEEP[k];
		float t = (at - d) / Vd;
		float h = from.z + V.z * t - Z0[k] - row * RISE[k];
		if (h < -0.4) {
			break;
		}
		float s;
		if (bend > 0.5) {
			// (Round a corner: as wide as it is that far out.)
			vec2 p = from.xy + V.xy * t;
			float d2, r2, b2, s2;
			vec2 o2;
			place(p, d2, r2, o2, b2, s2);
			s = b2 > 0.5 ? r2 * (${f(ROUND)} + at) : r2;
		} else {
			s = round + Vs * t;
		}
		// An aisle up through them every so often, his step then.
		float block = s / 34.0;
		float aisle = abs(fract(block) - 0.5) * 34.0;
		if (aisle > 1.35 && h < 6.6) {
			float seat = floor(s / 1.75);
			vec4 him = fan(vec2(seat + float(k) * 531.0, row + 13.0 * floor(block)), s - (seat + 0.5) * 1.75, h, w);
			// (Behind the ones in front, and down among them, darker.)
			him.rgb *= 0.55 + 0.45 * smoothstep(0.6, 3.8, h);
			c += left * him.a * him.rgb;
			left *= 1.0 - him.a;
		}
		if (left < 0.03) {
			break;
		}
		row += 1.0;
	}
	// What is behind them: their seats and the steps.
	c += left * mix(uTeam[0] * 0.22, vec3(0.13, 0.13, 0.135), 0.65);
	return c;
}
void main() {
	vec3 V = normalize(vW - uEye);
	float away = length(vW - uEye);
	float w = max(uPx * away, 0.02) * (1.0 + uSoft);
	vec3 c;
	if (vK < 3) {
		c = stand(vW, V, vK, w);
		// (The field's lights fall on the lowest of them most.)
		c *= vK == 0 ? 0.64 : vK == 1 ? 0.55 : 0.5;
		c = mix(vec3(dot(c, vec3(0.3, 0.59, 0.11))), c, 0.78);
		c *= 1.0 - 0.25 * smoothstep(${f(DECKS[0]!.z)}, ${f(topOf(DECKS[0]!).z)}, vW.z) * float(vK == 0);
	} else {
		float d, round, bend, start;
		vec2 out_;
		place(vW.xy, d, round, out_, bend, start);
		if (dot(V.xy, out_) < 0.0) {
			discard;
		}
		if (bend > 0.5) {
			round = round * (${f(ROUND)} + (vK == ${WALL} ? 0.0 : d));
		}
		round += start;
		if (vK == ${WALL}) {
			vec2 at = vec2(round / ${f(AROUND / 7)}, 1.0 - vW.z / ${f(WALL_Z)});
			c = texture(uBoard, at).rgb * (0.6 + 0.16 * smoothstep(0.0, 6.0, vW.z));
			c = mix(c, vec3(0.62), smoothstep(${f(WALL_Z - 0.35)}, ${f(WALL_Z - 0.25)}, vW.z));
			c *= smoothstep(-0.6, 0.9, vW.z) * 0.6 + 0.4;
		} else if (vK == ${RIBBON}) {
			float z = vW.z < 80.0 ? (vW.z - 60.0) / 6.0 : (vW.z - 92.0) / 6.0;
			c = texture(uRibbon, vec2(round / ${f(AROUND / 13)} - uT * 0.01, 1.0 - z)).rgb * 1.15;
		} else {
			c = vec3(0.03, 0.032, 0.04) + vec3(0.2, 0.16, 0.1) * exp(-abs(vW.z - 55.0) * 0.4) * step(vW.z, 60.0);
		}
	}
	c = mix(c, vec3(0.2, 0.24, 0.3), 0.16 * smoothstep(200.0, 700.0, away));
	oCol = vec4(c, 1.0);
}`;

// The sky, all of the picture behind everything.
const SKY_VERT = `#version 300 es
precision highp float;
in vec4 aAt;
uniform mat4 uBack;
out vec3 vWay;
void main() {
	gl_Position = vec4(aAt.xy, 1.0, 1.0);
	vWay = vec3(aAt.xy, 1.0);
}`;
const SKY_FRAG = `#version 300 es
precision highp float;
in vec3 vWay;
uniform vec3 uFwd;
uniform vec3 uRight;
uniform vec3 uUp;
out vec4 oCol;
void main() {
	vec3 v = normalize(uFwd + uRight * vWay.x + uUp * vWay.y);
	float up = max(0.0, v.z);
	vec3 c = mix(vec3(0.075, 0.1, 0.16), vec3(0.012, 0.018, 0.038), smoothstep(0.02, 0.6, up));
	oCol = vec4(c, 1.0);
}`;

// The posts and the ball: solid, lit.
const SOLID_VERT = `#version 300 es
precision highp float;
in vec3 aAt;
in vec3 aNor;
uniform mat4 uView;
uniform mat3 uTurn;
uniform vec3 uMid;
out vec3 vN;
out vec3 vP;
out vec3 vW;
void main() {
	vP = aAt;
	vN = uTurn * aNor;
	vW = uMid + uTurn * aAt;
	gl_Position = uView * vec4(vW, 1.0);
}`;
const SOLID_FRAG = `#version 300 es
precision highp float;
precision highp int;
in vec3 vN;
in vec3 vP;
in vec3 vW;
uniform vec3 uEye;
uniform vec3 uColor;
uniform int uBall;
out vec4 oCol;
float hash(vec2 p) {
	vec3 q = fract(vec3(p.xyx) * 0.1031);
	q += dot(q, q.yzx + 33.33);
	return fract((q.x + q.y) * q.z);
}
void main() {
	vec3 n = normalize(vN);
	vec3 V = normalize(uEye - vW);
	vec3 c = uColor;
	float gloss = 0.35;
	if (uBall == 1) {
		// Leather, its four seams, its laces and the band they are on.
		float round = atan(vP.y, vP.z);
		float px = max(fwidth(vP.x), 1e-4);
		float seam = min(abs(sin(round * 2.0 - 1.5708)), 1.0) * 0.5 * length(vP.yz);
		vec3 leather = vec3(0.36, 0.165, 0.085) * (0.93 + 0.14 * hash(floor(vec2(vP.x, round * 0.28) * 90.0)));
		c = mix(leather * 0.42, leather, smoothstep(0.0, 0.012 + px, seam));
		float s = round * length(vP.yz);
		if (abs(vP.x) < 0.2 && abs(s) < 0.09) {
			float bar = smoothstep(0.016 + px, 0.008, abs(abs(fract(vP.x / 0.05 + 0.5) - 0.5) * 0.05 - 0.0)) * step(abs(s), 0.055);
			float spine = smoothstep(0.013 + px, 0.006, abs(s));
			c = mix(c, vec3(0.9, 0.89, 0.85), max(bar, spine) * step(abs(vP.x), 0.185));
		}
		gloss = 0.22;
	}
	vec3 k1 = normalize(vec3(-0.35, 0.55, 0.75));
	vec3 k2 = normalize(vec3(0.45, -0.6, 0.65));
	float lit = 0.3 + 0.12 * n.z + 0.62 * max(0.0, dot(n, k1)) + 0.4 * max(0.0, dot(n, k2));
	c *= lit * 1.12;
	c += gloss * (pow(max(0.0, dot(n, normalize(k1 + V))), 38.0) + 0.7 * pow(max(0.0, dot(n, normalize(k2 + V))), 38.0));
	oCol = vec4(c, 1.0);
}`;
// The banks of lights, each lamp a point of it, bright past white, and their
// glow in the air.
const GLOW_VERT = `#version 300 es
precision highp float;
in vec4 aAt;
in vec2 aOff;
uniform mat4 uView;
uniform vec3 uRight;
uniform vec3 uUp;
out vec2 vOff;
void main() {
	vOff = aOff;
	gl_Position = uView * vec4(aAt.xyz + (uRight * aOff.x + uUp * aOff.y) * aAt.w, 1.0);
}`;
const GLOW_FRAG = `#version 300 es
precision highp float;
in vec2 vOff;
out vec4 oCol;
void main() {
	float r = length(vOff);
	float a = 0.05 * pow(max(0.0, 1.0 - r), 2.0) + 1.1 * smoothstep(0.075, 0.045, r);
	oCol = vec4(vec3(0.93, 0.97, 1.0) * a, 0.0);
}`;

// One time round the wall: points along its foot and which way is out there.
const ring = () => {
	const out: { x: number; y: number; nx: number; ny: number }[] = [];
	const corner = (cx: number, cy: number, from: number) => {
		for (let k = 0; k <= 12; k++) {
			const a = from + (k / 12) * (Math.PI / 2);
			const nx = Math.cos(a);
			const ny = Math.sin(a);
			out.push({ x: cx + ROUND * nx, y: cy + ROUND * ny, nx, ny });
		}
	};
	corner(X1 - ROUND, Y1 - ROUND, 0);
	corner(X0 + ROUND, Y1 - ROUND, Math.PI / 2);
	corner(X0 + ROUND, Y0 + ROUND, Math.PI);
	corner(X1 - ROUND, Y0 + ROUND, (3 * Math.PI) / 2);
	return out;
};
const standFaces = (): Float32Array => {
	const at = ring();
	const v: number[] = [];
	const strip = (
		d0: number,
		z0: number,
		d1: number,
		z1: number,
		kind: number,
	) => {
		for (const [i, a] of at.entries()) {
			const b = at[(i + 1) % at.length]!;
			const p = (q: typeof a, d: number, z: number) => [
				q.x + q.nx * d,
				q.y + q.ny * d,
				z,
				kind,
			];
			v.push(
				...p(a, d0, z0),
				...p(b, d0, z0),
				...p(b, d1, z1),
				...p(a, d0, z0),
				...p(b, d1, z1),
				...p(a, d1, z1),
			);
		}
	};
	strip(0, 0, 0, WALL_Z, WALL);
	for (const [k, deck] of DECKS.entries()) {
		const top = topOf(deck);
		strip(deck.d - 0.6, deck.z, deck.d - 0.6, deck.z + SHELL, k);
		strip(deck.d - 0.6, deck.z + SHELL, top.d, top.z + SHELL, k);
		if (k > 0) {
			strip(deck.d - 0.8, deck.z - 6, deck.d - 0.8, deck.z, RIBBON);
			strip(deck.d - 0.8, deck.z - 6, deck.d + 24, deck.z - 5, DARK);
		}
		strip(top.d, top.z, top.d, top.z + (k === 2 ? 14 : 24), DARK);
	}
	return new Float32Array(v);
};

// THE BOARDS: the team's name again and again round the wall, and on the
// ribbons (nobody's trademark: only its own).
const words = (
	w: number,
	h: number,
	name: string,
	back: string,
	ink: string,
	second: string,
	many: number,
): PicCanvas => {
	const c = makeCanvas(w, h);
	const g = pen2d(c)!;
	g.fillStyle = back;
	g.fillRect(0, 0, w, h);
	for (let i = 0; i < many; i++) {
		g.fillStyle = i % 2 === 1 ? second : ink;
		g.font = `italic 900 ${h * 0.5}px "Arial Black", "Helvetica Neue", Arial, sans-serif`;
		g.textAlign = "center";
		g.textBaseline = "middle";
		const wide = g.measureText(name).width;
		const k = Math.min(1, (w / many) * (0.7 / wide));
		g.save();
		g.translate(((i + 0.5) * w) / many, h * 0.53);
		g.scale(k, 1);
		g.fillText(name, 0, 0);
		g.restore();
	}
	return c;
};

// Its points and faces, a tube from a to b.
type Solid = { v: number[]; idx: number[] };
const tube = (s: Solid, a: Pt3, b: Pt3, r: number, round = 14) => {
	const d = { x: b.x - a.x, y: b.y - a.y, z: b.z - a.z };
	const l = Math.hypot(d.x, d.y, d.z);
	const w = { x: d.x / l, y: d.y / l, z: d.z / l };
	const o = Math.abs(w.z) > 0.9 ? { x: 1, y: 0, z: 0 } : { x: 0, y: 0, z: 1 };
	const cross = (p: Pt3, q: Pt3): Pt3 => ({
		x: p.y * q.z - p.z * q.y,
		y: p.z * q.x - p.x * q.z,
		z: p.x * q.y - p.y * q.x,
	});
	const u0 = cross(w, o);
	const ul = Math.hypot(u0.x, u0.y, u0.z);
	const u = { x: u0.x / ul, y: u0.y / ul, z: u0.z / ul };
	const v = cross(w, u);
	const base = s.v.length / 6;
	for (let k = 0; k <= round; k++) {
		const t = (k / round) * 2 * Math.PI;
		const n = {
			x: u.x * Math.cos(t) + v.x * Math.sin(t),
			y: u.y * Math.cos(t) + v.y * Math.sin(t),
			z: u.z * Math.cos(t) + v.z * Math.sin(t),
		};
		for (const e of [a, b]) {
			s.v.push(e.x + n.x * r, e.y + n.y * r, e.z + n.z * r, n.x, n.y, n.z);
		}
		if (k < round) {
			const i = base + k * 2;
			s.idx.push(i, i + 1, i + 2, i + 2, i + 1, i + 3);
		}
	}
};
// A box, its six faces each with their own outward normal (the solid program
// lights by normal and draws both sides, so winding is free).
const box = (
	s: Solid,
	c: readonly [number, number, number],
	h: readonly [number, number, number],
) => {
	const v = (sx: number, sy: number, sz: number) =>
		[c[0] + sx * h[0], c[1] + sy * h[1], c[2] + sz * h[2]] as const;
	const face = (
		n: readonly [number, number, number],
		a: readonly [number, number, number],
		b: readonly [number, number, number],
		d: readonly [number, number, number],
		e: readonly [number, number, number],
	) => {
		const base = s.v.length / 6;
		for (const p of [a, b, d, e]) {
			s.v.push(p[0], p[1], p[2], n[0], n[1], n[2]);
		}
		s.idx.push(base, base + 1, base + 2, base, base + 2, base + 3);
	};
	face([0, 0, 1], v(-1, -1, 1), v(1, -1, 1), v(1, 1, 1), v(-1, 1, 1));
	face([0, 0, -1], v(-1, 1, -1), v(1, 1, -1), v(1, -1, -1), v(-1, -1, -1));
	face([1, 0, 0], v(1, -1, -1), v(1, 1, -1), v(1, 1, 1), v(1, -1, 1));
	face([-1, 0, 0], v(-1, 1, -1), v(-1, -1, -1), v(-1, -1, 1), v(-1, 1, 1));
	face([0, 1, 0], v(1, 1, -1), v(-1, 1, -1), v(-1, 1, 1), v(1, 1, 1));
	face([0, -1, 0], v(-1, -1, -1), v(1, -1, -1), v(1, -1, 1), v(-1, -1, 1));
};

// The team benches: three long ones end to end along the middle of each team
// area, BENCH_OFF back off the sideline. Centres and length mirror sideline.ts
// BENCHES (each 24 ft, from MID_X - 52 out to MID_X + 28). Backless, so one
// shape serves both sidelines. A seat slab on three supports.
export const BENCH_X = [MID_X - 40, MID_X - 12, MID_X + 16] as const;
export const BENCH_SIDES = [-BENCH_OFF, FIELD_W + BENCH_OFF] as const;
export const BENCH_LEN = 24;
export const BENCH_SEAT_Z = 1.45;
const benches = (): Solid => {
	const s: Solid = { v: [], idx: [] };
	const half = BENCH_LEN / 2;
	for (const y of BENCH_SIDES) {
		for (const cx of BENCH_X) {
			box(s, [cx, y, BENCH_SEAT_Z], [half, 0.8, 0.13]);
			for (const dx of [-half + 1, 0, half - 1]) {
				box(
					s,
					[cx + dx, y, (BENCH_SEAT_Z - 0.13) / 2],
					[0.3, 0.7, (BENCH_SEAT_Z - 0.13) / 2],
				);
			}
		}
	}
	return s;
};

const posts = (): Solid => {
	const s: Solid = { v: [], idx: [] };
	for (const [x, back] of [
		[0, -POST_BACK],
		[FIELD_L, POST_BACK],
	] as const) {
		const half = POST_W / 2;
		// (Its gooseneck, bent over from behind the end line to the bar.)
		const neck: Pt3[] = [{ x: x + back, y: MID_Y, z: 0 }];
		for (let k = 0; k <= 8; k++) {
			const a = (k / 8) * (Math.PI / 2);
			neck.push({
				x: x + back * Math.cos(a),
				y: MID_Y,
				z: CROSSBAR_Z - 4 + 4 * Math.sin(a),
			});
		}
		for (let k = 0; k + 1 < neck.length; k++) {
			tube(s, neck[k]!, neck[k + 1]!, 0.29);
		}
		const bar = (y0: number, z0: number, y1: number, z1: number, r: number) =>
			tube(s, { x, y: y0, z: z0 }, { x, y: y1, z: z1 }, r);
		bar(MID_Y - half - 0.15, CROSSBAR_Z, MID_Y + half + 0.15, CROSSBAR_Z, 0.26);
		for (const sd of [-1, 1]) {
			bar(MID_Y + sd * half, CROSSBAR_Z, MID_Y + sd * half, UPRIGHT_Z, 0.17);
		}
	}
	return s;
};
// THE PYLONS: orange, a foot and a half tall, at the corners of the end zones
// and behind them at the hash marks.
const pylons = (): Solid => {
	const s: Solid = { v: [], idx: [] };
	const half = 2 / 12;
	const box = (x: number, y: number) => {
		const faces: [Pt3, Pt3, Pt3][] = [
			[
				{ x: 1, y: 0, z: 0 },
				{ x: 0, y: 1, z: 0 },
				{ x: 0, y: 0, z: 1 },
			],
			[
				{ x: -1, y: 0, z: 0 },
				{ x: 0, y: 1, z: 0 },
				{ x: 0, y: 0, z: 1 },
			],
			[
				{ x: 0, y: 1, z: 0 },
				{ x: 1, y: 0, z: 0 },
				{ x: 0, y: 0, z: 1 },
			],
			[
				{ x: 0, y: -1, z: 0 },
				{ x: 1, y: 0, z: 0 },
				{ x: 0, y: 0, z: 1 },
			],
		];
		const put = (p: Pt3, n: Pt3) => {
			s.v.push(x + p.x * half, y + p.y * half, p.z, n.x, n.y, n.z);
		};
		for (const [n, a] of faces) {
			const at = s.v.length / 6;
			for (const [k, z] of [
				[-1, 0.02],
				[1, 0.02],
				[-1, 1.5],
				[1, 1.5],
			] as const) {
				put({ x: n.x + a.x * k, y: n.y + a.y * k, z }, n);
			}
			s.idx.push(at, at + 1, at + 2, at + 2, at + 1, at + 3);
		}
		const at = s.v.length / 6;
		for (const [a, b] of [
			[-1, -1],
			[1, -1],
			[-1, 1],
			[1, 1],
		] as const) {
			put({ x: a, y: b, z: 1.5 }, { x: 0, y: 0, z: 1 });
		}
		s.idx.push(at, at + 1, at + 2, at + 2, at + 1, at + 3);
	};
	for (const side of [-1, 1]) {
		const goal = side < 0 ? GOAL_L - 0.2 : GOAL_R + 0.2;
		const back = side < 0 ? -0.2 : FIELD_L + 0.2;
		for (const y of [-0.2, FIELD_W + 0.2]) {
			box(goal, y);
			box(back, y);
		}
		for (const y of [HASH_IN, FIELD_W - HASH_IN]) {
			box(back + side * (BORDER + 3), y);
		}
	}
	return s;
};
// (The rule book's: 11 to 11 1/4 inches long, 21 round the middle.)
const BALL_HALF = 0.463;
const BALL_ROUND = 0.279;
const football = (): Solid => {
	const s: Solid = { v: [], idx: [] };
	const long = 28;
	const round = 28;
	const r = (t: number) =>
		BALL_ROUND * Math.max(0, 1 - Math.abs(t) ** 2.02) ** 0.73;
	for (let i = 0; i <= long; i++) {
		const t = Math.sin(((i / long) * 2 - 1) * (Math.PI / 2));
		const e = 1e-3;
		const slope =
			(r(Math.min(1, t + e)) - r(Math.max(-1, t - e))) / (2 * e * BALL_HALF);
		for (let k = 0; k <= round; k++) {
			const a = (k / round) * 2 * Math.PI;
			const n = 1 / Math.hypot(1, slope);
			s.v.push(
				t * BALL_HALF,
				r(t) * Math.sin(a),
				r(t) * Math.cos(a),
				-slope * n,
				Math.sin(a) * n,
				Math.cos(a) * n,
			);
			if (i < long && k < round) {
				const p = i * (round + 1) + k;
				s.idx.push(
					p,
					p + 1,
					p + round + 1,
					p + round + 1,
					p + 1,
					p + round + 2,
				);
			}
		}
	}
	return s;
};
const banks = (): Float32Array => {
	const v: number[] = [];
	const lamp = (x: number, y: number, z: number, r: number) => {
		for (const [a, b] of [
			[-1, -1],
			[1, -1],
			[1, 1],
			[-1, -1],
			[1, 1],
			[-1, 1],
		] as const) {
			v.push(x, y, z, r, a, b);
		}
	};
	const out = RIM.d;
	for (let i = 0; i < 5; i++) {
		const x = X0 + ((i + 0.5) / 5) * (X1 - X0);
		for (const y of [Y0 - out, Y1 + out]) {
			for (let k = 0; k < 30; k++) {
				lamp(
					x + ((k % 10) - 4.5) * 4.6,
					y,
					RIM.z + 26 + Math.floor(k / 10) * 5,
					21,
				);
			}
		}
	}
	return new Float32Array(v);
};

const buffer = (gl: WebGL2RenderingContext, v: Float32Array, per: number[]) => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
	gl.bufferData(gl.ARRAY_BUFFER, v, gl.STATIC_DRAW);
	const all = per.reduce((a, b) => a + b, 0);
	let at = 0;
	for (const [i, n] of per.entries()) {
		gl.enableVertexAttribArray(i);
		gl.vertexAttribPointer(i, n, gl.FLOAT, false, all * 4, at * 4);
		at += n;
	}
	return { vao, many: v.length / all };
};
const solid = (gl: WebGL2RenderingContext, s: Solid) => {
	const b = buffer(gl, new Float32Array(s.v), [3, 3]);
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, gl.createBuffer());
	gl.bufferData(
		gl.ELEMENT_ARRAY_BUFFER,
		new Uint16Array(s.idx),
		gl.STATIC_DRAW,
	);
	gl.bindVertexArray(null);
	return { vao: b.vao, many: s.idx.length };
};

export type GridironBowl = {
	behind: (cam: Camera) => boolean;
	draw: (
		cam: Camera,
		view: Float32Array,
		H: number,
		t: number,
		ball: GridironBall | undefined,
	) => boolean;
};
export const makeBowl = (
	gl: WebGL2RenderingContext,
	home: { name: string; colors: readonly [string, string, string] },
	away: { colors: readonly [string, string, string] },
): GridironBowl => {
	const soon: Record<"stand" | "sky" | "solid" | "glow", ProgSoon> = {
		stand: compileSoon(gl, VERT, FRAG, ["aAt"]),
		sky: compileSoon(gl, SKY_VERT, SKY_FRAG, ["aAt"]),
		solid: compileSoon(gl, SOLID_VERT, SOLID_FRAG, ["aAt", "aNor"]),
		glow: compileSoon(gl, GLOW_VERT, GLOW_FRAG, ["aAt", "aOff"]),
	};
	const stands = buffer(gl, standFaces(), [4]);
	const all = buffer(
		gl,
		new Float32Array([-1, -1, 0, 0, 3, -1, 0, 0, -1, 3, 0, 0]),
		[4],
	);
	const lamps = buffer(gl, banks(), [4, 2]);
	const goals = solid(gl, posts());
	const corners = solid(gl, pylons());
	const seats = solid(gl, benches());
	const pig = solid(gl, football());
	const [first, second, third] = home.colors;
	const back = luminance(first) > 0.55 ? shade(first, -0.35) : first;
	const name = home.name.toUpperCase();
	const board = picTexture(
		gl,
		words(
			1024,
			128,
			name,
			back,
			"#ffffff",
			luminance(second) > 0.4 ? second : "#d8dade",
			4,
		),
		{ repeat: true },
	);
	const ribbon = picTexture(
		gl,
		words(
			1024,
			64,
			name,
			shade(back, -0.45),
			luminance(second) > 0.3 ? second : "#ffffff",
			shade(back, -0.2),
			5,
		),
		{ repeat: true },
	);
	const way = (v: Pt3, k = 1) => [v.x * k, v.y * k, v.z * k] as const;
	return {
		behind: (cam) => {
			const sky = soon.sky();
			if (!sky) {
				return false;
			}
			gl.disable(gl.DEPTH_TEST);
			gl.depthMask(false);
			gl.disable(gl.BLEND);
			gl.useProgram(sky.p);
			gl.uniform3f(sky.u("uFwd"), ...way(cam.fwd));
			gl.uniform3f(sky.u("uRight"), ...way(cam.right, cam.viewW / 2 / cam.f));
			gl.uniform3f(sky.u("uUp"), ...way(cam.up, cam.viewH / 2 / cam.f));
			gl.bindVertexArray(all.vao);
			gl.drawArrays(gl.TRIANGLES, 0, 3);
			gl.depthMask(true);
			gl.enable(gl.DEPTH_TEST);
			return true;
		},
		draw: (cam, view, H, t, ball) => {
			const stand = soon.stand();
			const hard = soon.solid();
			const glow = soon.glow();
			if (!stand || !hard || !glow) {
				return false;
			}
			gl.enable(gl.DEPTH_TEST);
			gl.depthMask(true);
			gl.disable(gl.BLEND);
			gl.disable(gl.CULL_FACE);
			gl.useProgram(stand.p);
			gl.uniformMatrix4fv(stand.u("uView"), false, view);
			gl.uniform3f(stand.u("uEye"), ...way(cam.pos));
			// (How many feet a pixel is, a foot off.)
			gl.uniform1f(stand.u("uPx"), 1 / cam.f);
			gl.uniform1f(stand.u("uSoft"), 1.5 * (H / 720));
			gl.uniform1f(stand.u("uT"), (t / 1000) % 3600);
			gl.uniform1f(stand.u("uUp"), 0.12);
			gl.uniform3fv(stand.u("uTeam"), [first, second, third].flatMap(rgb1));
			gl.uniform3f(stand.u("uAway"), ...rgb1(away.colors[0]));
			gl.activeTexture(gl.TEXTURE0);
			gl.bindTexture(gl.TEXTURE_2D, board);
			gl.activeTexture(gl.TEXTURE1);
			gl.bindTexture(gl.TEXTURE_2D, ribbon);
			gl.uniform1i(stand.u("uBoard"), 0);
			gl.uniform1i(stand.u("uRibbon"), 1);
			gl.bindVertexArray(stands.vao);
			gl.drawArrays(gl.TRIANGLES, 0, stands.many);
			gl.activeTexture(gl.TEXTURE0);

			gl.useProgram(hard.p);
			gl.uniformMatrix4fv(hard.u("uView"), false, view);
			gl.uniform3f(hard.u("uEye"), ...way(cam.pos));
			gl.uniformMatrix3fv(hard.u("uTurn"), false, [1, 0, 0, 0, 1, 0, 0, 0, 1]);
			gl.uniform3f(hard.u("uMid"), 0, 0, 0);
			gl.uniform1i(hard.u("uBall"), 0);
			gl.uniform3f(hard.u("uColor"), 0.93, 0.76, 0.12);
			gl.bindVertexArray(goals.vao);
			gl.drawElements(gl.TRIANGLES, goals.many, gl.UNSIGNED_SHORT, 0);
			gl.uniform3f(hard.u("uColor"), 0.95, 0.36, 0.06);
			gl.bindVertexArray(corners.vao);
			gl.drawElements(gl.TRIANGLES, corners.many, gl.UNSIGNED_SHORT, 0);
			gl.uniform3f(hard.u("uColor"), 0.12, 0.13, 0.15);
			gl.bindVertexArray(seats.vao);
			gl.drawElements(gl.TRIANGLES, seats.many, gl.UNSIGNED_SHORT, 0);
			if (ball) {
				const l = Math.hypot(ball.axis.x, ball.axis.y, ball.axis.z) || 1;
				const a = [ball.axis.x / l, ball.axis.y / l, ball.axis.z / l] as const;
				const q = ball.laces;
				const on = q.x * a[0] + q.y * a[1] + q.z * a[2];
				let u = [q.x - on * a[0], q.y - on * a[1], q.z - on * a[2]] as const;
				let ul = Math.hypot(...u);
				if (ul < 1e-3) {
					u = [-a[1], a[0], 0.01];
					ul = Math.hypot(...u);
				}
				const n = [u[0] / ul, u[1] / ul, u[2] / ul] as const;
				const s = [
					n[1] * a[2] - n[2] * a[1],
					n[2] * a[0] - n[0] * a[2],
					n[0] * a[1] - n[1] * a[0],
				] as const;
				gl.uniformMatrix3fv(hard.u("uTurn"), false, [...a, ...s, ...n]);
				gl.uniform3f(hard.u("uMid"), ball.at.x, ball.at.y, ball.at.z);
				gl.uniform1i(hard.u("uBall"), 1);
				gl.bindVertexArray(pig.vao);
				gl.drawElements(gl.TRIANGLES, pig.many, gl.UNSIGNED_SHORT, 0);
			}

			gl.useProgram(glow.p);
			gl.uniformMatrix4fv(glow.u("uView"), false, view);
			gl.uniform3f(glow.u("uRight"), ...way(cam.right));
			gl.uniform3f(glow.u("uUp"), ...way(cam.up));
			gl.enable(gl.BLEND);
			gl.blendFunc(gl.ONE, gl.ONE);
			gl.depthMask(false);
			gl.bindVertexArray(lamps.vao);
			gl.drawArrays(gl.TRIANGLES, 0, lamps.many);
			gl.depthMask(true);
			gl.disable(gl.BLEND);
			gl.bindVertexArray(null);
			return true;
		},
	};
};
