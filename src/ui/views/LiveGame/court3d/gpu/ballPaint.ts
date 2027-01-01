import {
	BALL_SHEEN,
	CHANNEL,
	CURVE_NEAR,
	CURVE_OUT,
	LEATHER,
	PEBBLE_H,
	PEBBLE_K,
} from "../gameBall.ts";
import { KEY_LEFT, KEY_TOWARD } from "../keyLight.ts";
import { BALL_MAP_N } from "./ballMap.ts";

// THE GAME BALL AS THE CARD PAINTS IT, for whoever draws one: in a man's hands
// (see sculptGl.ts), loose (see pen.ts), big in the lead-in (see leadInBall.ts).

// (Numbers as GLSL.)
export const f1 = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
export const v3 = (c: readonly number[]) => `vec3(${c.map(f1).join(", ")})`;
// (A pebble's reach, a little over: see pebbles.)
const PEBBLE_REACH = 0.63;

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
