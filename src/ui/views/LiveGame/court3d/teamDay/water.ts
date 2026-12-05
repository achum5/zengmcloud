import { bowlMatrix } from "../bowlData.ts";
import type { Camera } from "../camera.ts";
import { compileSoon, rgb, type Prog } from "../gpu/gl.ts";

// THE WATER IN A COLD TUB (the training room's - see trainingScene.ts): its
// surface over the man in it, drawn after him, so what of him is under it
// is seen through it - tinted, darker the more of it there is to see
// through - and what of him is over it is not. On it, the room's ceiling and
// its lamps, as the water ripples them: out from him in rings, and a slow
// swell across it all. One flat piece of it a tub, one program: nothing for
// the card.

// A tub's water: its middle, the way along it, its width across that and
// its length along it, how high it stands; and where the man in it is, if
// one is (the rings run out from there).
export type Pool = {
	x: number;
	y: number;
	yaw: number;
	w: number;
	l: number;
	z: number;
	man?: { x: number; y: number };
};

// What shows in the water (as the room has it - see training.py): the walls
// it is between and its ceiling's height; its lamps, in a grid (the first's
// middle, how far apart, how many, how wide and long each, in x and y); the
// colors of the water itself and of the ceiling, the walls, a lamp (as they
// are seen: a lamp brighter than white, so it shows in the water as only a
// lamp does).
export type PoolRoom = {
	walls: [number, number, number, number];
	roof: number;
	lamps: {
		x: number;
		y: number;
		dx: number;
		dy: number;
		nx: number;
		ny: number;
		hx: number;
		hy: number;
	};
	deep: string;
	ceiling: string;
	wall: string;
	lamp: [string, number];
};

const VERT = `#version 300 es
uniform mat4 uM;
// Its middle (x, y), its height, its yaw; its half width, half length.
uniform vec4 uAt;
uniform vec2 uHalf;
out vec3 vW;
const vec2 C[6] = vec2[6](
	vec2(-1.0, -1.0), vec2(1.0, -1.0), vec2(1.0, 1.0),
	vec2(-1.0, -1.0), vec2(1.0, 1.0), vec2(-1.0, 1.0)
);
void main() {
	vec2 c = C[gl_VertexID];
	vec2 along = vec2(cos(uAt.w), sin(uAt.w));
	vec2 across = vec2(-along.y, along.x);
	vec2 p = uAt.xy + along * c.y * uHalf.y + across * c.x * uHalf.x;
	vW = vec3(p, uAt.z);
	gl_Position = uM * vec4(vW, 1.0);
}`;

// (How it moves: the rings out from him - their height, how close, how
// fast, how soon they die away - and the swell.)
const RING = { h: 0.018, k: 9.0, w: 2.6, fade: 0.8 };
const SWELL = 0.009;
// (And how much lighter and darker its color is as the light through it
// bends with them.)
const SHIMMER = 5;
// (As GLSL has a number: never an integer.)
const f = (x: number) => x.toFixed(5);

const FRAG = `#version 300 es
precision highp float;
in vec3 vW;
uniform vec3 uEye;
uniform float uT;
// Where he is in it (z: 1, if he is).
uniform vec3 uMan;
uniform vec4 uWalls;
uniform float uRoof;
uniform vec4 uLampAt;
uniform vec4 uLampOf;
uniform vec3 uDeep;
uniform vec3 uCeil;
uniform vec3 uWall;
uniform vec3 uLamp;
out vec4 o;
// (The slope of a wave of this height, number across a foot and speed,
// running this way.)
vec2 wave(vec2 p, vec2 dir, float k, float w, float h, float t) {
	return dir * (h * k * cos(dot(p, dir) * k - w * t));
}
void main() {
	float t = uT * 0.001;
	vec2 p = vW.xy;
	// Its slope: the swell, and the rings out from him.
	vec2 s = wave(p, vec2(0.8, 0.6), 2.3, 1.1, ${f(SWELL)}, t)
		+ wave(p, vec2(-0.45, 0.89), 3.7, 1.7, ${f(SWELL * 0.6)}, t)
		+ wave(p, vec2(0.96, -0.28), 6.1, 2.3, ${f(SWELL * 0.35)}, t);
	if (uMan.z > 0.5) {
		vec2 d = p - uMan.xy;
		float r = max(length(d), 0.05);
		float h = ${f(RING.h)} * exp(-${f(RING.fade)} * r);
		s += (d / r) * (h * ${f(RING.k)} * cos(r * ${f(RING.k)} - ${f(RING.w)} * t));
	}
	vec3 n = normalize(vec3(-s, 1.0));
	vec3 v = normalize(vW - uEye);
	vec3 r = reflect(v, n);
	float f = 0.02 + 0.98 * pow(1.0 - clamp(dot(-v, n), 0.0, 1.0), 5.0);
	// What it shows: up to the ceiling - a lamp there, or not - or a wall
	// first.
	vec3 shown = uWall;
	if (r.z > 0.01) {
		vec2 q = p + r.xy * ((uRoof - vW.z) / r.z);
		if (q.x > uWalls.x && q.x < uWalls.y && q.y > uWalls.z && q.y < uWalls.w) {
			vec2 i = clamp(
				floor((q - uLampAt.xy) / uLampAt.zw + 0.5),
				vec2(0.0),
				uLampOf.zw - 1.0
			);
			vec2 off = abs(q - uLampAt.xy - i * uLampAt.zw) - uLampOf.xy;
			vec2 px = max(fwidth(q), vec2(0.02));
			float lamp = (1.0 - smoothstep(-px.x, px.x, off.x))
				* (1.0 - smoothstep(-px.y, px.y, off.y));
			shown = mix(uCeil, uLamp, lamp);
		}
	}
	// (Seen into: so much of the water's own color, the rest what is under
	// it - the more of it, the flatter he looks at it.)
	float into = mix(0.5, 0.78, smoothstep(0.85, 0.2, -v.z));
	vec3 deep = uDeep * (1.0 + ${f(SHIMMER)} * dot(s, vec2(0.6, 0.8)));
	vec3 c = deep * into * (1.0 - f) + shown * f;
	float a = into * (1.0 - f) + f;
	o = vec4(min(c, vec3(1.0)), clamp(a, 0.0, 1.0));
}`;

const progs = new WeakMap<
	WebGL2RenderingContext,
	{ made: () => Prog | null | undefined; prog?: Prog | null }
>();

const col = (c: string, k = 1) => rgb(c, "#808080").map((v) => v * k);

// The water of each tub, over all drawn (see scene.ts Venue.through).
export const paintWaterOn = (
	gl: WebGL2RenderingContext,
	cam: Camera,
	pools: readonly Pool[],
	room: PoolRoom,
	t: number,
	W: number,
	H: number,
) => {
	if (pools.length === 0) {
		return;
	}
	let c = progs.get(gl);
	if (!c) {
		c = { made: compileSoon(gl, VERT, FRAG) };
		progs.set(gl, c);
	}
	if (c.prog === undefined) {
		const made = c.made();
		if (made === undefined) {
			return;
		}
		c.prog = made;
	}
	const prog = c.prog;
	if (!prog) {
		return;
	}
	gl.viewport(0, 0, W, H);
	gl.useProgram(prog.p);
	gl.bindVertexArray(null);
	gl.enable(gl.DEPTH_TEST);
	gl.depthFunc(gl.LEQUAL);
	gl.depthMask(false);
	gl.disable(gl.CULL_FACE);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.uniformMatrix4fv(prog.u("uM"), false, bowlMatrix(cam));
	gl.uniform3f(prog.u("uEye"), cam.pos.x, cam.pos.y, cam.pos.z);
	gl.uniform1f(prog.u("uT"), t);
	gl.uniform4f(prog.u("uWalls"), ...room.walls);
	gl.uniform1f(prog.u("uRoof"), room.roof);
	const L = room.lamps;
	gl.uniform4f(prog.u("uLampAt"), L.x, L.y, L.dx, L.dy);
	gl.uniform4f(prog.u("uLampOf"), L.hx, L.hy, L.nx, L.ny);
	gl.uniform3fv(prog.u("uDeep"), col(room.deep));
	gl.uniform3fv(prog.u("uCeil"), col(room.ceiling));
	gl.uniform3fv(prog.u("uWall"), col(room.wall));
	gl.uniform3fv(prog.u("uLamp"), col(room.lamp[0], room.lamp[1]));
	for (const pool of pools) {
		gl.uniform4f(prog.u("uAt"), pool.x, pool.y, pool.z, pool.yaw);
		gl.uniform2f(prog.u("uHalf"), pool.w / 2, pool.l / 2);
		gl.uniform3f(
			prog.u("uMan"),
			pool.man?.x ?? 0,
			pool.man?.y ?? 0,
			pool.man ? 1 : 0,
		);
		gl.drawArrays(gl.TRIANGLES, 0, 6);
	}
	gl.disable(gl.BLEND);
	gl.depthMask(true);
};
