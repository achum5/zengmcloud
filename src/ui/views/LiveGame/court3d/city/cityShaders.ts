// THE CITY'S SHADERS. One light for everything (citySky.ts), one way a
// building is faced (`facade`), the ground and its water, the far hills, the
// sky - then the picture put together with its lights' bloom and its weather.

const HEAD = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2DShadow;
`;

// What every pass is told.
const SCENE = `
uniform mat4 uCam;
uniform vec3 uEye;
uniform vec3 uSunDir, uSun, uZenith, uHorizon, uGlow;
uniform vec2 uGlowTo; // the way to where the sun is or went down
uniform vec3 uTown; // the city's own light, back down off its sky
uniform vec4 uAir; // 1 / metres let through, fog, fog's top, exposure
uniform vec4 uNight; // lights on, time (s), lying snow, wet
uniform vec4 uCloud; // how much, drift x, drift y, leaves
uniform vec4 uSeason; // leaves turned, lawns green, offices lit, homes lit
uniform vec3 uTeam;
`;

const SKY = `
float hash(vec2 p) { vec3 q = fract(vec3(p.xyx) * 0.1031); q += dot(q, q.yzx + 33.33); return fract((q.x + q.y) * q.z); }
float hash3(vec3 p) { p = fract(p * 0.1031); p += dot(p, p.zyx + 31.32); return fract((p.x + p.y) * p.z); }
float noise(vec2 p) {
	vec2 i = floor(p), f = fract(p); f = f * f * (3.0 - 2.0 * f);
	return mix(mix(hash(i), hash(i + vec2(1, 0)), f.x), mix(hash(i + vec2(0, 1)), hash(i + 1.0), f.x), f.y);
}
float fbm(vec2 p) { float v = 0.0, a = 0.5; for (int i = 0; i < 5; i++) { v += a * noise(p); p = p * 2.03 + 17.1; a *= 0.5; } return v; }
// The air's own color a way off (no clouds, no sun's disc).
vec3 airOf(vec3 d) {
	float h = max(d.z, 0.0);
	vec3 c = mix(uHorizon, uZenith, 1.0 - exp(-h * 5.0));
	// (Toward the sun, or where it went down: red low, paler up, and half as
	// much of it an eighth of the way round.)
	float near = 0.5 + 0.5 * dot(normalize(d.xy + 1e-5), uGlowTo);
	c += uGlow * (near * near * near) * exp(-h * vec3(15.0, 11.5, 8.0));
	return c + uTown * exp(-h * 15.0);
}
vec3 skyOf(vec3 d, bool clouds) {
	vec3 c = airOf(d);
	float s = max(dot(d, uSunDir), 0.0);
	c += uSun * (pow(s, 900.0) * 6.0 + pow(s, 40.0) * 0.10) * step(0.0, d.z) * (1.0 - uCloud.x * 0.7);
	if (clouds && d.z > 0.012) {
		vec2 p = d.xy / (d.z + 0.09) * 1.5 + uCloud.yz;
		float n = fbm(p * vec2(1.0, 1.35));
		float m = smoothstep(0.74 - uCloud.x * 0.62, 1.0 - uCloud.x * 0.42, n + 0.12 * uCloud.x);
		float thick = smoothstep(0.35, 0.95, fbm(p * 1.9 + 4.0));
		vec3 lit = uHorizon * 0.75 + uZenith * 0.35 + uSun * 0.16 + uGlow * 0.5 * pow(max(dot(normalize(d.xy), uGlowTo), 0.0), 3.0);
		lit = mix(lit, lit * 0.62, thick) + uTown * 0.7;
		c = mix(c, lit, m * smoothstep(0.012, 0.09, d.z) * 0.92);
	}
	return c;
}
// Fog lying low: how much of what is at p is lost in it - by how much of the
// way there is under its top.
float fogOn(vec3 p) {
	if (uAir.y <= 0.0) return 0.0;
	float l = length(p - uEye);
	float top = uAir.z + 26.0 * (noise(p.xy * 0.0016 + uNight.y * 0.012) - 0.5) * 2.0;
	float hi = max(uEye.z, p.z), lo = min(uEye.z, p.z);
	float under = clamp((top - lo) / max(hi - lo, 1.0), 0.0, 1.0);
	return 1.0 - exp(-l * under * 0.0011 * uAir.y);
}
vec3 far(vec3 c, vec3 p) {
	vec3 d = p - uEye;
	float l = length(d);
	d /= l;
	// (Thinner higher up.)
	float zz = max(0.0, 0.5 * (p.z + uEye.z));
	float t = exp(-l * uAir.x * exp(-zz / 2600.0));
	vec3 a = airOf(vec3(d.xy, max(d.z, 0.015)));
	c = mix(a, c, t);
	if (uAir.y > 0.0) {
		c = mix(c, a * 0.75 + uZenith * 0.2 + uSun * 0.12 + uNight.x * vec3(0.05, 0.036, 0.022), fogOn(p));
	}
	return c;
}
// Out: its color as a picture has it; how much of it blooms.
vec4 done(vec3 c, float glow) {
	c *= uAir.w;
	c = c * (2.51 * c + 0.03) / (c * (2.43 * c + 0.59) + 0.14);
	return vec4(pow(clamp(c, 0.0, 1.0), vec3(1.0 / 2.2)), clamp(glow, 0.0, 1.0));
}
`;

const SHADOW = `
uniform sampler2DShadow uShade;
uniform mat4 uShadeCam;
uniform vec2 uShadeOn; // on, a texel
float shade(vec3 p, vec3 n) {
	if (uShadeOn.x < 0.5) return 1.0;
	vec4 q = uShadeCam * vec4(p + n * 1.6, 1.0);
	vec3 s = q.xyz * 0.5 + 0.5;
	if (s.x < 0.0 || s.y < 0.0 || s.x > 1.0 || s.y > 1.0 || s.z > 1.0) return 1.0;
	s.z -= 0.0012;
	float t = uShadeOn.y;
	return (texture(uShade, s + vec3(-t, -t, 0) * 0.6) + texture(uShade, s + vec3(t, -t, 0) * 0.6)
		+ texture(uShade, s + vec3(-t, t, 0) * 0.6) + texture(uShade, s + vec3(t, t, 0) * 0.6)) * 0.25;
}
vec3 lightOn(vec3 n, float sh) {
	float up = n.z * 0.5 + 0.5;
	float west = max(0.5 + 0.5 * dot(n.xy, uGlowTo), 0.0);
	return uTown * (0.4 + up) + uGlow * (west * west * 0.13) + uSun * max(dot(n, uSunDir), 0.0) * sh + mix(uHorizon * 0.34, uZenith * 0.5 + uHorizon * 0.3, up) + uSun * vec3(0.075, 0.066, 0.054) * (1.25 - n.z);
}
`;

// HOW A BUILDING IS FACED: its windows by its storeys and its bays, whatever
// it is made of; small ones, far off, run together into bigger cells (their
// lights still each their own) rather than shimmering.
const FACADE = `
vec3 lin(vec3 c) { return c * c * (0.305306 * c + 0.682171) + 0.012523 * c; }
float cell(float x, float w, float px) {
	// How much of a pixel is glass: a stripe \`w\` of each 1 wide, soft at px.
	float f = abs(fract(x) - 0.5);
	return clamp((w * 0.5 - f) / max(px, 1e-4) + 0.5, 0.0, 1.0);
}
vec4 facade(vec3 p, vec3 n, float kind, float seed, vec3 base, float up, float down, float sh) {
	bool crowned = kind > 15.5;
	float style = crowned ? kind - 16.0 : kind;
	vec2 along = normalize(vec2(-n.y, n.x) + 1e-5);
	float u = dot(p.xy, along), v = p.z;
	bool glass = style == 2.0;
	bool homes = style == 5.0;
	float storey = homes ? 3.1 : glass ? 4.0 : 3.7;
	float bay = homes ? 3.4 : glass ? 1.55 + seed * 1.4 : style == 3.0 ? 6.0 : style == 4.0 ? 2.6 : 2.9 + seed;
	vec2 g = vec2(u / bay, v / storey);
	vec2 px = max(fwidth(g), 1e-4);
	float wide = glass ? 0.94 : style == 3.0 ? 0.97 : style == 4.0 ? 0.55 : homes ? 0.34 : 0.5;
	float high = glass ? 0.80 : style == 3.0 ? 0.52 : style == 4.0 ? 0.86 : homes ? 0.45 : 0.56;
	float a = mix(cell(g.x, wide, px.x), wide, smoothstep(0.35, 0.8, px.x));
	float b = mix(cell(g.y, high, px.y), high, smoothstep(0.35, 0.8, px.y));
	float win = a * b * step(0.5, style) * step(style, 5.5);
	if (up < 4.5 && !homes) win = max(win * 0.4, 0.0);
	// The wall, a little different storey to storey; dirtier low down.
	vec3 wall = base * (0.93 + 0.14 * hash(vec2(floor(g.y), seed * 91.0)) * (1.0 - smoothstep(0.3, 1.0, px.y)));
	float ao = mix(0.55, 1.0, smoothstep(0.0, 34.0, up));
	vec3 lit = lightOn(n, sh) * ao;
	vec3 c = wall * lit;
	// The glass: the sky in it, more the more it is seen along.
	vec3 e = normalize(p - uEye);
	vec3 wob = n + (glass ? 0.02 : 0.05) * (vec3(hash(floor(g) + seed), hash(floor(g) + seed + 7.0), hash(floor(g) + 3.0)) - 0.5) * (1.0 - smoothstep(0.2, 0.7, px.x));
	vec3 r = reflect(e, normalize(wob));
	float fr = 0.1 + 0.9 * pow(1.0 - max(dot(-e, n), 0.0), 4.0);
	vec3 seen = r.z > 0.0 ? skyOf(normalize(r), false) : uHorizon * 0.3;
	seen = mix(seen, seen * 0.45, smoothstep(0.12, -0.1, r.z));
	vec3 tint = glass ? mix(vec3(0.25), base * 1.7, 0.7) : vec3(0.35);
	vec3 pane = (glass ? base * 0.28 : vec3(0.035, 0.042, 0.05)) * lit + seen * tint * (glass ? 0.45 + fr : 0.25 + fr) * ao;
	c = mix(c, pane, win);
	// NIGHT: rooms lit. A storey at a time in offices, a room here and there
	// at home; each its own warmth.
	float glow = 0.0;
	if (uNight.x > 0.02 && style > 0.5 && style < 5.5) {
		// (Far off, rooms run together - each step of it eased into the next,
		// none of it left finer than the picture is.)
		float kk = max(0.0, log2(max(px.x, px.y) * 1.15 + 1e-4) + 1.0);
		float k = floor(kk), e2 = kk - k;
		vec2 acc = vec2(0.0); vec3 tone = vec3(0.0);
		float some = homes ? 0.3 : glass ? 0.33 : style == 3.0 ? 0.36 : 0.3;
		float busy = some * (homes ? uSeason.w : uSeason.z) * (0.35 + 1.25 * hash(vec2(seed * 71.0, 2.0)));
		bool cool = !homes && hash(vec2(seed, 9.0)) > 0.62;
		for (int i = 0; i < 2; i++) {
			float big = exp2(k + float(i)), w = i == 0 ? 1.0 - e2 : e2;
			vec2 id = floor(g / big);
			// (Offices by the run of a floor; now and then a whole one.)
			float run = hash(vec2(floor(g.x / big / 11.0 + hash(vec2(id.y, seed)) * 3.0), id.y) + seed * 311.0);
			float r = hash(id + seed * 57.0);
			float share = homes ? busy : run < busy * 0.75 ? 0.86 : busy * 0.34;
			float on = smoothstep(share + 0.02, share - 0.02, r);
			float loud = on * (0.2 + 0.85 * pow(hash(id + 21.0), 2.0)) * mix(1.0, 0.5 + 0.7 * fract(g.y) + 0.35 * step(0.5, fract(g.x * 2.0 + r)), 1.0 - smoothstep(0.1, 0.35, px.y));
			loud = mix(loud, busy * 0.55 * (0.5 + hash(id + 2.0)), clamp((k + float(i) - 1.0) * 0.3, 0.0, 0.85));
			vec3 warm = mix(vec3(1.0, 0.56, 0.22), vec3(1.0, 0.82, 0.56), hash(id + seed * 13.0 + 5.0));
			if (cool) warm = mix(warm, vec3(0.86, 0.93, 1.0), 0.55);
			tone += warm * loud * w; acc.x += loud * w;
		}
		float lum = win * uNight.x * (homes ? 0.5 : 0.62);
		c += tone * lum + base * vec3(0.030, 0.027, 0.028) * uNight.x;
		glow = acc.x * lum * 0.35;
	}
	if (style == 7.0) c += base * vec3(1.0, 0.83, 0.62) * 0.3 * uNight.x * (0.7 + 0.3 * abs(n.x));
	if (crowned && uNight.x > 0.02) {
		// Its top washed with light.
		float w = exp(-down / 9.0) * uNight.x;
		vec3 t = hash(vec2(seed, 4.0)) > 0.8 ? uTeam : mix(vec3(1.0, 0.8, 0.55), vec3(0.85, 0.93, 1.0), step(0.5, hash(vec2(seed, 6.0))));
		c += mix(base, vec3(0.5), 0.5) * t * w * 0.8; glow += w * 0.18;
	}
	// The streets' light on its foot.
	c += base * uNight.x * vec3(1.0, 0.72, 0.46) * (0.05 + 0.34 * smoothstep(0.35, 0.8, noise(p.xy * 0.021))) * exp(-up / 11.0);
	return vec4(c, glow);
}
vec3 c565(uint c) { return lin(vec3(float(c >> 11), float((c >> 5) & 63u) * 0.5, float(c & 31u)) / 31.0); }
`;

const PLACE = `
uniform vec4 uScale; // xy, z, z0
`;

export const WALL_VERT = `${HEAD}${SCENE}${PLACE}
layout(location = 0) in vec4 aAB; layout(location = 1) in vec2 aZ;
layout(location = 2) in uvec2 aKind; layout(location = 3) in uint aColor;
out vec3 vP; out vec2 vUp; flat out vec3 vN; flat out vec2 vKind; flat out uint vColor;
void main() {
	vec2 a = aAB.xy * uScale.x, b = aAB.zw * uScale.x;
	bool far = (gl_VertexID & 1) == 1, top = gl_VertexID > 1;
	float z = (top ? aZ.y : aZ.x) * uScale.y + uScale.z;
	vP = vec3(far ? b : a, z);
	vUp = vec2(z - aZ.x * uScale.y, aZ.y * uScale.y - z) + vec2(-uScale.z, uScale.z);
	vec2 d = normalize(b - a); vN = vec3(d.y, -d.x, 0.0);
	vKind = vec2(aKind.x, float(aKind.y) / 255.0); vColor = aColor;
	gl_Position = uCam * vec4(vP, 1.0);
}`;
export const WALL_FRAG = `${HEAD}${SCENE}${SKY}${SHADOW}${FACADE}
in vec3 vP; in vec2 vUp; flat in vec3 vN; flat in vec2 vKind; flat in uint vColor;
out vec4 o;
void main() {
	vec4 c = facade(vP, vN, vKind.x, vKind.y, c565(vColor), vUp.x, vUp.y, shade(vP, vN));
	o = done(far(c.rgb, vP), c.a);
}`;

export const ROOF_VERT = `${HEAD}${SCENE}${PLACE}
layout(location = 0) in vec2 aXY; layout(location = 1) in uvec2 aZC;
out vec3 vP; flat out uint vColor; flat out float vSeed;
void main() {
	vP = vec3(aXY * uScale.x, float(aZC.x) * uScale.y + uScale.z); vColor = aZC.y; vSeed = fract(float(aZC.y) * 0.0137);
	gl_Position = uCam * vec4(vP, 1.0);
}`;
export const ROOF_FRAG = `${HEAD}${SCENE}${SKY}${SHADOW}${FACADE}
in vec3 vP; flat in uint vColor; flat in float vSeed;
out vec4 o;
void main() {
	vec3 n = vec3(0, 0, 1);
	vec3 base = c565(vColor) * (0.72 + 0.4 * noise(vP.xy * 0.13 + vSeed));
	base *= 0.86 + 0.28 * step(0.5, noise(vP.xy * 0.035 + vSeed * 9.0));
	base = mix(base, vec3(0.78, 0.8, 0.84), uNight.z * 0.93);
	vec3 c = base * lightOn(n, shade(vP, n));
	c += base * uNight.x * vec3(1.0, 0.7, 0.42) * 0.045;
	o = done(far(c, vP), 0.0);
}`;

export const SOLID_VERT = `${HEAD}${SCENE}${PLACE}
layout(location = 0) in vec2 aXY; layout(location = 1) in uvec2 aZC;
layout(location = 2) in vec3 aN; layout(location = 3) in uint aStyle;
out vec3 vP; out vec3 vN; flat out uint vColor; flat out float vStyle;
void main() {
	vP = vec3(aXY * uScale.x, float(aZC.x) * uScale.y + uScale.z); vColor = aZC.y;
	vN = normalize(aN); vStyle = float(aStyle);
	gl_Position = uCam * vec4(vP, 1.0);
}`;
export const SOLID_FRAG = `${HEAD}${SCENE}${SKY}${SHADOW}${FACADE}
in vec3 vP; in vec3 vN; flat in uint vColor; flat in float vStyle;
out vec4 o;
void main() {
	vec3 base = c565(vColor), n = normalize(vN);
	vec4 c;
	if (vStyle > 0.5 && vStyle < 5.5 && abs(n.z) < 0.6) {
		c = facade(vP, n, vStyle, 0.37, base, 60.0, 90.0, shade(vP, n));
	} else if (vStyle == 6.0) {
		c = vec4(base * (0.6 + 1.6 * uNight.x), uNight.x * 0.7);
	} else {
		vec3 b = n.z > 0.5 ? mix(base, vec3(0.78, 0.8, 0.84), uNight.z * 0.9) : base;
		c = vec4(b * lightOn(n, shade(vP, n)), 0.0);
		// (Floodlit from below at night: what a city lights up.)
		float flood = vStyle == 7.0 ? 0.42 : vStyle == 8.0 ? 1.0 : 0.07;
		vec3 f = vStyle == 8.0 ? mix(vec3(1.0), uTeam, 0.85) * 1.1 : vec3(1.0, 0.83, 0.62);
		c.rgb += (vStyle == 8.0 ? mix(base, vec3(0.7), 0.5) : b) * f * flood * uNight.x * (0.75 + 0.25 * abs(n.x));
		c.a = vStyle == 8.0 ? uNight.x * 0.3 : 0.0;
	}
	o = done(far(c.rgb, vP), c.a);
}`;

export const GROUND_VERT = `${HEAD}${SCENE}
uniform vec4 uGrid; // middle, half, points a side
uniform vec2 uUp; // a height's step, its 0
layout(location = 0) in float aZ;
out vec3 vP; out vec2 vUV;
void main() {
	float n = uGrid.w, i = float(gl_VertexID);
	vec2 g = vec2(mod(i, n), floor(i / n)) / (n - 1.0);
	vP = vec3(uGrid.xy + (g * 2.0 - 1.0) * uGrid.z, aZ * uUp.x + uUp.y);
	vUV = vec2(g.x, 1.0 - g.y);
	gl_Position = uCam * vec4(vP, 1.0);
}`;
export const GROUND_FRAG = `${HEAD}${SCENE}${SKY}${SHADOW}
uniform sampler2D uPic;
uniform vec4 uGrid;
uniform float uFar;
uniform vec4 uSea; // mirror on, its picture's size, the sea's level
uniform sampler2D uMirror;
uniform sampler2D uShape; uniform float uSnowFrom, uWild;
in vec3 vP; in vec2 vUV;
out vec4 o;
vec3 water(vec3 p) {
	vec3 e = p - uEye; float l = length(e); e /= l;
	vec2 q = p.xy; float t = uNight.y;
	// (Its waves by three sizes, each gone once it is finer than the picture
	// - what is left of it far off, a sheen drawn out toward the lens.)
	float px = max(length(dFdx(q)), length(dFdy(q)));
	float f1 = 1.0 - smoothstep(3.0, 9.0, px), f2 = 1.0 - smoothstep(14.0, 50.0, px), f3 = 1.0 - smoothstep(60.0, 220.0, px);
	vec2 w = f1 * vec2(noise(q * 0.13 + t * vec2(0.7, 0.35)) - noise(q * 0.13 + vec2(5.3, t * 0.6)), noise(q * 0.15 - t * vec2(0.4, 0.5)) - noise(q * 0.14 + vec2(t * 0.5, 9.1)));
	w += f2 * 0.42 * vec2(noise(q * 0.031 + t * 0.16) - 0.5, noise(q * 0.029 - t * 0.13 + 3.0) - 0.5);
	w += f3 * 0.12 * vec2(noise(q * 0.006 + t * 0.02) - 0.5, noise(q * 0.0055 + 3.0) - 0.5);
	float calm = clamp(1.0 - l / 9000.0, 0.12, 1.0);
	vec3 n = normalize(vec3(w * 0.1, 1.0));
	vec3 r = reflect(e, n); r.z = abs(r.z);
	float f = 0.03 + 0.97 * pow(1.0 - max(dot(-e, n), 0.0), 5.0);
	f = min(f, 0.62);
	vec3 deep = vec3(0.016, 0.034, 0.038) * (0.25 + dot(uHorizon, vec3(0.6)));
	vec3 sky = skyOf(normalize(r), false);
	if (uSea.x > 0.5) {
		vec2 uv = gl_FragCoord.xy / uSea.yz + vec2(w.x * 0.012, w.y * 0.05) * calm;
		// (Its waves lean every way toward the lens and off it: what is in it is
		// drawn out down the picture, a light more than a wall.)
		vec4 m = vec4(0.0);
		for (int i = 0; i < 7; i++) {
			float k = (float(i) - 2.0) / 7.0;
			vec4 s = texture(uMirror, uv + vec2(w.x * 0.004 * k, k * (0.05 + 0.10 * uNight.x) * calm));
			m += vec4(s.rgb * s.rgb, s.a);
		}
		m /= 7.0;
		vec3 c = m.rgb / max(uAir.w, 0.1) * (0.9 + 2.2 * uNight.x) * (0.75 + 0.5 * f2 * noise(q * vec2(0.05, 0.09) + t * 0.3) + 0.12);
		sky = mix(sky, c, m.a);
	}
	vec3 c = mix(deep, sky, f);
	// The sun off its waves.
	float s = max(dot(reflect(e, normalize(vec3(w * 0.42, 1.0))), uSunDir), 0.0);
	c += uSun * pow(s, 140.0) * 1.3 * step(0.05, uSun.r);
	return c;
}
void main() {
	vec3 pic = texture(uPic, vUV).rgb;
	vec3 n = normalize(cross(dFdx(vP), dFdy(vP))); n *= sign(n.z + 1e-6);
	vec3 base; float road = 0.0, wet;
	float d = length(vP - uEye);
	if (uFar < 0.5) {
		wet = clamp((pic.b - 0.502) / max(fwidth(pic.b), 0.004) + 0.5, 0.0, 1.0);
		road = pic.r; 
		float g = pic.g;
		float spots = noise(vP.xy * 0.08), broad = noise(vP.xy * 0.011);
		base = mix(vec3(0.16, 0.155, 0.145), vec3(0.24, 0.225, 0.2), broad) * (0.8 + 0.4 * spots);
		vec3 leaf = mix(vec3(0.15, 0.125, 0.075), vec3(0.055, 0.09, 0.03), uCloud.w);
		leaf = mix(leaf, mix(vec3(0.17, 0.07, 0.025), vec3(0.2, 0.135, 0.035), spots), uSeason.x * uCloud.w * 0.8);
		vec3 lawn = mix(vec3(0.2, 0.18, 0.1), vec3(0.1, 0.155, 0.045), uSeason.y);
		vec3 grass = mix(lawn, leaf, smoothstep(0.52, 0.85, g)) * (0.7 + 0.6 * spots);
		base = mix(base, grass, smoothstep(0.12, 0.4, g));
		base = mix(base, vec3(0.085, 0.087, 0.092), smoothstep(0.2, 0.6, road));
		base = mix(base, vec3(0.8, 0.82, 0.86) * (0.9 + 0.1 * spots), uNight.z * (1.0 - 0.6 * smoothstep(0.2, 0.6, road)));
	} else {
		wet = smoothstep(0.4, 0.6, pic.b);
		vec3 s3 = texture(uShape, vUV).rgb; n = vec3((s3.xy * 255.0 - 128.0) / 100.0, 0.0); n.z = sqrt(max(0.05, 1.0 - dot(n.xy, n.xy)));
		// (Its spurs and gullies, finer than the map's.)
		float steep = smoothstep(0.03, 0.3, length(n.xy)); vec2 r2 = vP.xy * 0.0011;
		vec2 ridge = vec2(fbm(r2 + 3.0), fbm(r2 + vec2(9.0, 41.0))) - 0.47;
		n.xy = n.xy * 1.9 + steep * 3.2 * ridge; n = normalize(n);
		float high0 = s3.b * 255.0 * 18.0;
		float t = noise(vP.xy * 0.0021) * 0.6 + noise(vP.xy * 0.0009) * 0.4;
		vec3 dry = mix(vec3(0.19, 0.165, 0.11), vec3(0.105, 0.12, 0.06), uSeason.y * uWild);
		dry = mix(vec3(0.175, 0.128, 0.09), dry, smoothstep(0.0, 0.5, uWild));
		vec3 wood = mix(vec3(0.036, 0.04, 0.026), vec3(0.026, 0.042, 0.02), uCloud.w);
		wood = mix(wood, mix(vec3(0.085, 0.045, 0.02), vec3(0.09, 0.066, 0.024), t), uSeason.x * uCloud.w * 0.75);
		base = mix(dry, wood, smoothstep(0.15, 0.7, pic.g + (t - 0.5) * 0.3));
		base = mix(base, vec3(0.19, 0.185, 0.175) * (0.75 + 0.5 * t), pic.r * 0.8);
		// Snow on the heights, and what's lying.
		float high = smoothstep(uSnowFrom - 150.0, uSnowFrom + 650.0, high0 + (t - 0.5) * 900.0) * smoothstep(0.35, 0.75, n.z + (t - 0.5) * 0.4);
		high *= smoothstep(-0.28, 0.02, ridge.x + ridge.y * 0.6 + 0.12);
		base = mix(base, vec3(0.82, 0.85, 0.9), clamp(max(high, uNight.z * 0.85), 0.0, 1.0));
	}
	vec3 c = base * lightOn(n, uFar < 0.5 ? shade(vP, n) : 1.0);
	float glow = 0.0;
	if (uNight.x > 0.01) {
		if (uFar < 0.5) {
			// Street light, in pools along the roads; a wash of it between.
			float pools = 0.45 + 1.1 * smoothstep(0.45, 0.8, noise(vP.xy * 0.045));
			float s = smoothstep(0.35, 0.95, road) * pools;
			c += uNight.x * (vec3(1.0, 0.6, 0.27) * s * 0.42 * mix(1.0, 0.75, uNight.w) + base * vec3(1.0, 0.7, 0.42) * 0.12);
			glow = s * 0.10 * uNight.x;
		} else {
			// The suburbs' glow (their lights, points of their own).
			float town = smoothstep(0.25, 0.75, pic.r) * (1.0 - wet);
			c += uNight.x * town * vec3(1.0, 0.68, 0.38) * (0.012 + 0.05 * smoothstep(0.4, 0.8, noise(vP.xy * 0.0007)));
		}
	}
	if (wet > 0.0) { c = mix(c, water(vP), wet); glow *= 1.0 - wet; }
	o = done(far(c, vP), glow);
}`;

export const TREE_VERT = `${HEAD}${SCENE}${PLACE}
layout(location = 0) in vec2 aXY; layout(location = 1) in uvec2 aZH;
out vec3 vP; out vec2 vQ; flat out float vS; flat out vec3 vR;
void main() {
	float h = float(aZH.y) * 0.01; vS = fract(float(gl_InstanceID) * 0.618);
	vec3 at = vec3(aXY * uScale.x, float(aZH.x) * uScale.y + uScale.z + h * 0.5);
	vec3 e = normalize(at - uEye); vec3 r = normalize(vec3(-e.y, e.x, 0.0)), u = cross(e, r); u *= sign(u.z);
	vQ = vec2(float(gl_VertexID & 1), float(gl_VertexID >> 1)) * 2.0 - 1.0; vR = r;
	vP = at + (r * vQ.x * (0.42 + 0.1 * vS) + u * vQ.y * 0.55) * h;
	gl_Position = uCam * vec4(vP, 1.0);
}`;
export const TREE_FRAG = `${HEAD}${SCENE}${SKY}${SHADOW}
in vec3 vP; in vec2 vQ; flat in float vS; flat in vec3 vR;
out vec4 o;
void main() {
	// A crown: round, its edge and its light broken up by its leaves.
	float t = noise(vQ * 3.1 + vS * 91.0), t2 = noise(vQ * 7.5 + vS * 37.0);
	float r = length(vQ * vec2(1.0, vQ.y < 0.0 ? 0.92 : 1.0)) + (t - 0.5) * 0.5 + (t2 - 0.5) * 0.3;
	float still = step(0.72, vS), leafy = max(clamp(uCloud.w * 1.7 - 0.7 * fract(vS * 5.3), 0.0, 1.0), still);
	float soft = fwidth(vQ.x) * 1.2;
	if (r > 0.86 + soft * 0.3 || (leafy < 0.5 && t2 > 0.74)) discard;
	float up = sqrt(max(0.0, 1.0 - min(1.0, dot(vQ, vQ))));
	vec3 toward = normalize(cross(vR, vec3(0, 0, 1))); toward *= -sign(dot(toward, vP - uEye));
	vec3 n = normalize(vR * vQ.x + vec3(0, 0, 1) * (vQ.y + 0.35) + toward * up * 0.9 + (t2 - 0.5) * 0.9);
	vec3 bare = vec3(0.105, 0.082, 0.058);
	vec3 leaf = mix(vec3(0.03, 0.055, 0.018), vec3(0.07, 0.095, 0.028), fract(vS * 7.0));
	// (Each turning in its own time, to its own color.)
	float own = fract(vS * 13.0);
	vec3 gone = own < 0.3 ? vec3(0.19, 0.042, 0.018) : own < 0.65 ? vec3(0.23, 0.095, 0.02) : vec3(0.25, 0.165, 0.03);
	leaf = mix(leaf, gone, (1.0 - still) * smoothstep(0.0, 0.45, uSeason.x - 0.5 * fract(vS * 3.7)));
	vec3 base = mix(bare, leaf, leafy) * (0.55 + 0.9 * t);
	base = mix(base, vec3(0.7), uNight.z * 0.45 * smoothstep(0.1, 0.7, n.z));
	vec3 c = base * lightOn(n, shade(vP, vec3(0, 0, 1)));
	c += base * uNight.x * vec3(1.0, 0.68, 0.38) * 0.2;
	o = done(far(c, vP), 0.0);
}`;

export const CAR_VERT = `${HEAD}${SCENE}${PLACE}
uniform float uPx; // pixels a metre at a metre
layout(location = 0) in vec2 aA; layout(location = 1) in vec2 aB; layout(location = 2) in uvec2 aZ; layout(location = 3) in vec2 aK;
out vec4 vC;
void main() {
	vec3 a = vec3(aA * uScale.x, float(aZ.x) * uScale.y + uScale.z), b = vec3(aB * uScale.x, float(aZ.y) * uScale.y + uScale.z);
	vec3 d = b - a; float L = length(d); d /= L;
	float id = float(gl_VertexID); bool back = (gl_VertexID & 1) == 1;
	float r = fract(aK.y * 3.7 + id * 0.381966 + float(gl_InstanceID) * 0.137);
	float gap = mix(150.0, 34.0, smoothstep(10.0, 24.0, aK.x));
	float v = (7.0 + aK.x * 0.62) * (0.85 + 0.3 * r) / L;
	float t = fract(r + uNight.y * v); if (back) { t = 1.0 - t; d = -d; }
	vec3 side = normalize(vec3(-d.y, d.x, 0.0));
	vec3 p = mix(a, b, t) - side * aK.x * (0.16 + 0.12 * fract(r * 7.0)) + vec3(0, 0, 1.4);
	if (id * gap > L * 2.0) { gl_Position = vec4(0, 0, 9, 1); gl_PointSize = 1.0; vC = vec4(0); return; }
	vec3 e = p - uEye; float l = length(e);
	float size = uPx * mix(3.4, 2.6, uNight.x) / l;
	gl_Position = uCam * vec4(p, 1.0);
	gl_PointSize = clamp(size, 1.3, 14.0);
	float cover = min(1.0, size / 1.3); cover = mix(cover * cover, cover, uNight.x);
	float toward = dot(-normalize(e.xy), d.xy);
	vec3 lamp = toward > 0.0 ? vec3(1.0, 0.93, 0.78) * (0.55 + 0.9 * toward) : vec3(1.0, 0.09, 0.04) * 0.75;
	float k = fract(r * 13.7);
	vec3 paint = k < 0.35 ? vec3(0.55) : k < 0.6 ? vec3(0.03) : k < 0.8 ? vec3(0.25) : k < 0.9 ? vec3(0.3, 0.03, 0.02) : vec3(0.03, 0.07, 0.2);
	vC = vec4(mix(paint * (uSun * 0.6 + uZenith), lamp * 1.15, uNight.x), cover);
	vC.rgb = far(vC.rgb, p);
}`.replace("void main()", `${SKY}\nvoid main()`);
export const CAR_FRAG = `${HEAD}${SCENE}${SKY}
in vec4 vC;
out vec4 o;
void main() {
	vec2 q = gl_PointCoord * 2.0 - 1.0; float m = 1.0 - smoothstep(0.55, 1.0, length(q));
	vec4 c = done(vC.rgb, 0.0);
	o = vec4(c.rgb, m * vC.a);
}`;

export const LAMP_VERT = `${HEAD}${SCENE}${PLACE}${SKY}
uniform float uPx;
layout(location = 0) in vec2 aXY; layout(location = 1) in uvec2 aZK;
out vec4 vC;
void main() {
	vec3 p = vec3(aXY * uScale.x, float(aZK.x) * uScale.y + uScale.z); float l = length(p - uEye);
	gl_Position = uCam * vec4(p, 1.0); gl_Position.z -= 0.0004 * gl_Position.w;
	bool red = aZK.y == 1u, town = aZK.y == 2u;
	float size = uPx * (red ? 5.0 : 2.2) / l;
	gl_PointSize = clamp(size, red ? 2.2 : 1.4, 12.0);
	float on = red ? 0.35 + 0.65 * smoothstep(0.2, 0.6, sin(uNight.y * 2.6 + p.x)) : 1.0;
	vC = vec4((red ? vec3(1.0, 0.06, 0.03) : vec3(1.0, 0.74, 0.42)) * 1.2, (red ? on : min(1.0, size / 1.4 + 0.25)) * uNight.x);
	if (town) {
		// (One of a far town's: a warm or a white one, some much brighter.)
		float k = hash(aXY);
		gl_PointSize = 1.5; vC = vec4(mix(vec3(1.0, 0.6, 0.28), vec3(1.0, 0.86, 0.66), fract(k * 7.3)) * 1.1, uNight.x * (0.22 + 0.7 * pow(k, 4.0)) * exp(-l * uAir.x * 0.7));
	}
	// (Lost in fog, as what it stands on is.)
	vC.a *= 1.0 - fogOn(p);
	if (uNight.x < 0.05 || aZK.y > 2u) gl_Position = vec4(0, 0, 9, 1);
}`;

export const SKY_VERT = `${HEAD}${SCENE}
uniform mat4 uBack;
out vec3 vD;
void main() {
	vec2 p = vec2((gl_VertexID << 1) & 2, gl_VertexID & 2) * 2.0 - 1.0;
	vec4 q = uBack * vec4(p, 1.0, 1.0); vD = q.xyz / q.w - uEye;
	gl_Position = vec4(p, 1.0, 1.0);
}`;
export const SKY_FRAG = `${HEAD}${SCENE}${SKY}
in vec3 vD;
out vec4 o;
void main() {
	vec3 d = normalize(vD);
	vec3 c = skyOf(vec3(d.xy, max(d.z, 0.0)), true);
	if (uAir.y > 0.0) c = mix(c, airOf(vec3(d.xy, 0.015)) * 0.9, uAir.y * 0.5 * exp(-max(d.z, 0.0) * 30.0));
	o = done(c, 0.0);
}`;

// Only how far off the sun sees it.
export const shadeOnly = `${HEAD}
void main() {}`;
// (The same points as its own pass's.)

const QUAD = `${HEAD}
out vec2 vUV;
void main() { vec2 p = vec2((gl_VertexID << 1) & 2, gl_VertexID & 2); vUV = p; gl_Position = vec4(p * 2.0 - 1.0, 0.0, 1.0); }`;
export const POST_VERT = QUAD;
export const BLUR_FRAG = `${HEAD}
uniform sampler2D uPic; uniform vec3 uStep; // way, first pass
in vec2 vUV; out vec4 o;
void main() {
	vec3 c = vec3(0); float w = 0.0;
	for (int i = -5; i <= 5; i++) {
		float g = exp(-float(i * i) / 11.0);
		vec4 s = texture(uPic, vUV + uStep.xy * float(i));
		c += g * s.rgb * (uStep.z > 0.5 ? s.a : 1.0); w += g;
	}
	o = vec4(c / w * (uStep.z > 0.5 ? 1.9 : 1.0), 1.0);
}`;
export const POST_FRAG = `${HEAD}
uniform sampler2D uPic, uBloom; uniform vec4 uFall; // rain, snow, time, aspect
uniform vec2 uFade; // out of black, seed
in vec2 vUV; out vec4 o;
float h(vec2 p) { vec3 q = fract(vec3(p.xyx) * 0.1031); q += dot(q, q.yzx + 33.33); return fract((q.x + q.y) * q.z); }
void main() {
	vec3 c = texture(uPic, vUV).rgb;
	vec3 b = texture(uBloom, vUV).rgb;
	c = 1.0 - (1.0 - c) * (1.0 - min(b, 1.0));
	vec2 a = vUV * vec2(uFall.w, 1.0);
	for (int i = 0; i < 3; i++) {
		float k = float(i) + 1.0;
		if (uFall.x > 0.0) {
			vec2 q = a * vec2(70.0, 5.0) * (0.7 + 0.45 * k); q.x += a.y * 6.0 * k; q.y += uFall.z * (9.0 + 3.0 * k);
			float on = step(1.0 - 0.12 * uFall.x, h(floor(q) + k * 31.0)); vec2 f = fract(q);
			c += on * smoothstep(0.5, 0.0, abs(f.x - 0.5) * 3.0) * smoothstep(0.0, 0.5, f.y) * smoothstep(1.0, 0.6, f.y) * 0.10;
		}
		if (uFall.y > 0.0) {
			vec2 q = a * (14.0 + 17.0 * k); q.y += uFall.z * (2.6 + k); q.x += sin(uFall.z * 0.8 + k + floor(q.y) * 0.7) * 0.5 + uFall.z * 1.2;
			vec2 id = floor(q); float on = step(1.0 - 0.34 * uFall.y, h(id + k * 17.0));
			float r = length(fract(q) - 0.3 - 0.4 * vec2(h(id + 2.0), h(id + 5.0)));
			c += on * smoothstep(0.075, 0.01, r) * (0.25 + 0.4 * h(id + 9.0)) / sqrt(k) * vec3(0.9, 0.95, 1.0);
		}
	}
	vec2 v = vUV - 0.5;
	c *= 1.0 - dot(v, v) * 0.42;
	c += (h(gl_FragCoord.xy + uFade.y) - 0.5) / 160.0;
	o = vec4(c * uFade.x, 1.0);
}`;
