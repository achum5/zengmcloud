import {
	sourceSize,
	gl2Of,
	type PicCanvas,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import { ballMapOn } from "./gpu/ballMap.ts";
import { compile, type Prog } from "./gpu/gl.ts";
import { freeCard, keepTrackOf } from "./gpu/cardFree.ts";
import { BALL_GLSL } from "./gpu/ballPaint.ts";
import { logoOnColor } from "../../../util/logoOnColor.ts";
import { withReadableImage } from "./readableImage.ts";

// THE LEAD-IN'S TITLE AND ITS DOORS, ON A GRAPHICS CARD OF THEIR OWN (see
// LeadInDoors.tsx): the game ball as built in Blender (its channels and
// pebbles - see gpu/ballMap.ts, sculptGl.ts BALL_GLSL), big in the picture,
// lit as a studio lights it, a school's or a team's logo printed on its face
// and its leather in that team's color; the doors, each half of a set in its
// team's color, beams of light down through it, a glossy floor the balls
// show in, in from either side to shut on a slanted seam; and the grain of a
// camera's picture over them. Clear where there is nothing of it: over the
// city (see city/cityPlay.ts), or over a dark set of its own.

export type V3 = [number, number, number];
// Which way the ball's own frame points in the picture (right, up, toward
// the camera): its printed side's way, its up, and the third.
export type Turn = [V3, V3, V3];

export type OpenBall = {
	// CSS px, the picture's: its middle, its radius.
	x: number;
	y: number;
	r: number;
	turn: Turn;
	// Its leather and its channels (0 - 255).
	leather: V3;
	channel: V3;
	logo?: WebGLTexture;
	alpha: number;
	// Seen in the floor, that far down the picture (CSS px), if there is one.
	floor?: number;
};

export type OpenSet = {
	// Each door's color (0 - 255), road and home; how far each still is from
	// shut (CSS px: 0, the seam closed between them); how hard they have just
	// met (0 to 1: the light off the seam).
	sides: [V3, V3];
	gap: number;
	hit: number;
	// What is behind them: the dark set (1) or nothing of its own (0), and
	// how much of that is shaded down, from the left, for the title over it.
	dark: number;
	shade: number;
	// Where the floor is (a share of the way down); and the clock (ms) for
	// the beams and the grain.
	floor: number;
	t: number;
};

const QUAD_VERT = `#version 300 es
out vec2 vUv;
void main() {
	vec2 k = vec2(float(gl_VertexID & 1), float(gl_VertexID >> 1));
	vUv = k;
	gl_Position = vec4(k * 2.0 - 1.0, 0.0, 1.0);
}`;

const SET_FRAG = `#version 300 es
precision highp float;
in vec2 vUv;
uniform vec2 uSize;
uniform vec3 uL;
uniform vec3 uR;
uniform float uGap;
uniform float uHit;
uniform vec2 uBehind;
uniform float uFloor;
uniform float uT;
// A ball over all of this pixel (its middle, its radius less a pixel, the
// canvas's px; r 0: none): nothing of the set shows there.
uniform vec3 uOver;
out vec4 o;
float hash(vec2 p) {
	p = fract(p * vec2(443.897, 441.423));
	p += dot(p, p.yx + 19.19);
	return fract((p.x + p.y) * p.x);
}
vec3 lin(vec3 c) { return pow(c / 255.0, vec3(2.2)); }
void main() {
	vec2 px = vec2(vUv.x, 1.0 - vUv.y) * uSize;
	if (uOver.z > 0.0 && distance(px, uOver.xy) < uOver.z) {
		discard;
	}
	float y = px.y / uSize.y;
	// The seam, leaning: the road's door left of it, the home's right - each
	// all it is of moved with it.
	float seamX = 0.5 * uSize.x + (px.y - uSize.y * 0.5) * 0.22;
	float d = px.x - seamX;
	float side = smoothstep(-1.0, 1.0, d);
	float door = min(1.0, 1.0 - smoothstep(-1.0, 1.0, d + uGap) + smoothstep(-1.0, 1.0, d - uGap));
	if (door <= 0.0 && uBehind.x <= 0.0) {
		o = vec4(0.0, 0.0, 0.0, uBehind.y * (1.0 - smoothstep(0.25, 1.05, vUv.x)));
		return;
	}
	float off = d < 0.0 ? uGap : -uGap;
	d += off * door;
	float x = (px.x + off * door) / uSize.x;
	vec3 team = mix(lin(uL), lin(uR), side);
	// The set: near black, the team's color deep in it; brighter up top,
	// where the light comes down.
	vec3 dark = vec3(0.010, 0.012, 0.018);
	vec3 deep = team * 0.16 + dark;
	vec3 c = mix(dark, deep, door);
	// Beams of light down through haze, slowly turning.
	float beams = 0.0;
	for (int i = 0; i < 4; i++) {
		float fi = float(i);
		float bx = 0.12 + fi * 0.26 + 0.05 * sin(uT * 0.00031 + fi * 1.7);
		float w = 0.05 + 0.02 * fi;
		float lean = (x - bx) + (y - 0.0) * (0.18 - fi * 0.1);
		beams += exp(-lean * lean / (w * w)) * (1.0 - y) * (0.6 + 0.4 * sin(uT * 0.0007 + fi * 2.3));
	}
	vec3 beamC = mix(vec3(0.55, 0.6, 0.7), team * 1.4 + 0.08, door * 0.7);
	c += beamC * beams * 0.075;
	// The floor: glossy black, a line of light where it meets the back.
	float fy = uFloor;
	if (y > fy) {
		float down = (y - fy) / max(0.001, 1.0 - fy);
		c *= mix(0.55, 0.25, down);
	}
	float edge = exp(-abs(y - fy) * uSize.y / 2.5) * 0.35 + exp(-abs(y - fy) * uSize.y / 28.0) * 0.07;
	c += mix(vec3(0.7), team * 1.6 + 0.1, door) * edge * (1.0 - abs(x - 0.5) * 1.2);
	// The seam itself: a cut of light.
	float line = exp(-abs(d) / 1.2) * door;
	c += vec3(0.9, 0.92, 0.95) * line * (0.6 + uHit) + (team * 0.25 + vec3(0.5, 0.52, 0.56) * uHit) * exp(-abs(d) / (14.0 + 40.0 * uHit)) * door;
	// Darker to the corners.
	vec2 q = vUv - 0.5;
	c *= 1.0 - dot(q, q) * 1.1;
	vec3 srgb = pow(clamp(c, 0.0, 1.0), vec3(1.0 / 2.2));
	// A camera's grain.
	srgb += (hash(px + fract(uT * 0.001) * 97.0) - 0.5) * 0.035;
	float all = max(door, uBehind.x);
	o = vec4(clamp(srgb, 0.0, 1.0) * all, all);
}`;

const BALL_VERT = `#version 300 es
uniform vec2 uSize;
uniform vec3 uBall;
out vec2 vPx;
void main() {
	vec2 k = vec2(float(gl_VertexID & 1), float(gl_VertexID >> 1)) * 2.0 - 1.0;
	vec2 p = uBall.xy + k * (uBall.z + 2.0);
	vPx = p;
	gl_Position = vec4(p.x / uSize.x * 2.0 - 1.0, 1.0 - p.y / uSize.y * 2.0, 0.0, 1.0);
}`;

const f1 = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);
const BALL_FRAG = `#version 300 es
precision highp float;
precision highp int;
precision highp sampler2D;
#define HELD0 0
#define HELD1 1
#define BALL_MAP 1
uniform vec4 uP[2];
uniform sampler2D uPrint;
uniform sampler2D uLogo;
uniform float uHasLogo;
uniform vec3 uBall;
uniform vec3 uX;
uniform vec3 uY;
uniform vec3 uZr;
uniform float uAlpha;
// Seen in the floor: 1, its middle this far up from it (px).
uniform float uMirror;
uniform float uLift;
in vec2 vPx;
out vec4 o;
float atan2s(float y, float x) {
	return (x == 0.0 && y == 0.0) ? 0.0 : atan(y, x);
}
${BALL_GLSL}
// The logo printed on its face (the ball's +x): as wide as so much of the
// ball.
const float LOGO = ${f1(0.62)};
void main() {
	float r = uBall.z;
	float sx = (vPx.x - uBall.x) / r;
	float sy = (uBall.y - vPx.y) / r;
	float fade = 1.0;
	if (uMirror > 0.5) {
		// (Upside down, under the floor: what of it shows there, less the
		// further down.)
		sy = -sy;
		float below = (vPx.y - (uBall.y - uLift)) / r;
		fade = 0.3 * clamp(1.0 - below / 1.6, 0.0, 1.0);
		// (None of it that far down; none where the ball itself is over it
		// whole - it is drawn over this after.)
		if (fade <= 0.0 || (uAlpha >= 1.0 && distance(vPx, vec2(uBall.x, uBall.y - 2.0 * uLift)) < r - 1.0)) {
			discard;
		}
	}
	float qq = sx * sx + sy * sy;
	float dist = sqrt(qq);
	float cover = clamp((1.0 - dist) * r + 0.5, 0.0, 1.0);
	if (cover <= 0.0) {
		discard;
	}
	vec3 n = qq < 1.0 ? vec3(sx, sy, sqrt(1.0 - qq)) : vec3(sx / dist, sy / dist, 0.0);
	vec3 b = vec3(dot(uX, n), dot(uY, n), dot(uZr, n));
	float pixel = 1.0 / (r * max(0.3, sqrt(n.z)));
	vec3 nb;
	float leather;
	float pebbled;
	vec3 c = ballLook(b, pixel, 1.0 / r, nb, leather, pebbled);
	if (uHasLogo > 0.5 && b.x > 0.0) {
		vec2 uv = vec2(-b.z, b.y) / LOGO * 0.5 + 0.5;
		if (uv.x > 0.0 && uv.x < 1.0 && uv.y > 0.0 && uv.y < 1.0) {
			// How far across the logo's picture a pixel of the screen goes
			// each way, from the ball's own shape: its face moved a pixel
			// along the screen (n's rate, the way it is foreshortened there),
			// turned into the ball's frame. (Not the card's own guess from
			// the pixels beside it: in here, only some of them in the logo's
			// square, it has none worth having along the square's edge - it
			// read the picture there as blurred to a few texels, the whole
			// logo's color smeared out to it, a faint box round every logo.)
			float nz = max(n.z, 0.2);
			vec3 ax = vec3(1.0, 0.0, -sx / nz) / r;
			vec3 ay = vec3(0.0, 1.0, -sy / nz) / r;
			vec2 gx = vec2(-dot(uZr, ax), -dot(uY, ax)) / (2.0 * LOGO);
			vec2 gy = vec2(-dot(uZr, ay), -dot(uY, ay)) / (2.0 * LOGO);
			vec4 lg = textureGrad(uLogo, vec2(uv.x, 1.0 - uv.y), gx, gy);
			// (Premultiplied: printed over the leather and its channels.)
			c = c * (1.0 - lg.a) + lg.rgb * 255.0;
			leather = mix(leather, 0.85, lg.a);
		}
	}
	vec3 nm = nb.x * uX + nb.y * uY + nb.z * uZr;
	vec3 rgb = ballLit(c, nm, vec3(0.0, 0.0, 1.0), vec3(1.0, 0.0, 0.0), vec3(0.0, 1.0, 0.0), leather, pebbled) / 255.0;
	// A rim of light off its edge, from behind.
	float rim = pow(1.0 - n.z, 3.0) * max(0.0, 0.4 + 0.6 * n.y);
	rgb += vec3(0.75, 0.8, 0.9) * rim * 0.35;
	float a = cover * uAlpha * fade;
	o = vec4(clamp(rgb, 0.0, 1.0) * a, a);
}`;

export type OpenGl = {
	gl: WebGL2RenderingContext;
	set: Prog;
	ball: Prog;
	print: WebGLTexture;
	logos: Map<string, WebGLTexture | "coming" | "refused">;
	lost: boolean;
};

export const openGlOnto = (canvas: PicCanvas): OpenGl | undefined => {
	const gl = gl2Of(canvas, {
		alpha: true,
		antialias: false,
		depth: false,
		premultipliedAlpha: true,
		powerPreference: "low-power",
	});
	if (!gl) {
		return undefined;
	}
	keepTrackOf(gl);
	const set = compile(gl, QUAD_VERT, SET_FRAG);
	const ball = compile(gl, BALL_VERT, BALL_FRAG);
	const print = gl.createTexture();
	if (!set || !ball || !print) {
		return undefined;
	}
	gl.bindTexture(gl.TEXTURE_2D, print);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA,
		1,
		1,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(4),
	);
	const out: OpenGl = { gl, set, ball, print, logos: new Map(), lost: false };
	canvas.addEventListener("webglcontextlost", () => {
		out.lost = true;
	});
	return out;
};

const logoKey = (url: string, on: readonly number[] | undefined) =>
	on ? `${url}\n${on.map(Math.round).join(",")}` : url;

// A logo for a ball's face: its picture, once in (undefined till then; null
// if it can't be had - a site that won't let it be read back).
export const logoTexture = (
	o: OpenGl,
	url: string | undefined,
	// The ball's color under it: a logo lost on it gets a keyline round it
	// (see logoOnColor.ts).
	on?: readonly number[],
): WebGLTexture | undefined => {
	if (!url) {
		return undefined;
	}
	const key = logoKey(url, on);
	const had = o.logos.get(key);
	if (had !== undefined) {
		return typeof had === "string" ? undefined : had;
	}
	o.logos.set(key, "coming");
	// (Square, the logo kept to its own shape in the middle of it - a
	// picture of any size, an SVG's too. Had as readableImage.ts has it: a
	// copy of one from a site that won't let it be read back, Safari's own
	// copy from the page passed by.)
	const N = 512;
	void (
		on ? logoOnColor(url, [on[0]!, on[1]!, on[2]!, 1]) : Promise.resolve(url)
	)
		.then((src) =>
			withReadableImage(src, (img) => {
				const cv = makeCanvas();
				cv.width = N;
				cv.height = N;
				const g = pen2d(cv, { willReadFrequently: true });
				if (!g) {
					return undefined;
				}
				const size = sourceSize(img);
				const w = size.w || N;
				const h = size.h || N;
				const k = Math.min(N / w, N / h) * 0.94;
				g.drawImage(img, (N - w * k) / 2, (N - h * k) / 2, w * k, h * k);
				// (Throws for one that can't be read back.)
				g.getImageData(0, 0, 1, 1);
				return cv;
			}),
		)
		.then((cv) => {
			const { gl } = o;
			if (o.lost) {
				return;
			}
			if (!cv) {
				// (Read back refused: the logo over it on the page instead.)
				o.logos.set(key, "refused");
				return;
			}
			try {
				const tex = gl.createTexture();
				gl.bindTexture(gl.TEXTURE_2D, tex);
				gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
				gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, cv);
				gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
				gl.generateMipmap(gl.TEXTURE_2D);
				gl.texParameteri(
					gl.TEXTURE_2D,
					gl.TEXTURE_MIN_FILTER,
					gl.LINEAR_MIPMAP_LINEAR,
				);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
				gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
				o.logos.set(key, tex);
			} catch {
				o.logos.set(key, "refused");
			}
		});
	return undefined;
};
// Whether a logo will never be on the card (for the page to put it up).
export const logoRefused = (
	o: OpenGl | undefined,
	url: string | undefined,
	on?: readonly number[],
) => !o || (!!url && o.logos.get(logoKey(url, on)) === "refused");

// WHAT IS DRAWN, ONLY WHERE IT CAN SHOW (a phone's card has the whole
// picture to fill several times over in the open's first moments, the game
// ball over all of it): the set and a ball's reflection left out, a box at a
// time, where a ball is all there over them.
type Rect = [number, number, number, number];
// The biggest box in a ball (canvas px: its middle, its radius) that is all
// of it ball: every pixel's middle in it a pixel inside its edge.
const within = (x: number, y: number, r: number): Rect | undefined => {
	const h = (r - 1.5) * Math.SQRT1_2;
	return h > 0 ? [x - h, y - h, x + h, y + h] : undefined;
};
// The box a, less the box b in it: what of a's pixels are left, in up to
// four boxes (whole pixels, a's to the pixel out, b's to the pixel in).
const around = (a: Rect, b: Rect | undefined): Rect[] => {
	const [x0, y0, x1, y1] = [
		Math.floor(a[0]),
		Math.floor(a[1]),
		Math.ceil(a[2]),
		Math.ceil(a[3]),
	];
	if (x1 <= x0 || y1 <= y0) {
		return [];
	}
	if (!b) {
		return [[x0, y0, x1, y1]];
	}
	const hx0 = Math.max(x0, Math.ceil(b[0]));
	const hy0 = Math.max(y0, Math.ceil(b[1]));
	const hx1 = Math.min(x1, Math.floor(b[2]));
	const hy1 = Math.min(y1, Math.floor(b[3]));
	if (hx1 <= hx0 || hy1 <= hy0) {
		return [[x0, y0, x1, y1]];
	}
	const out: Rect[] = [
		[x0, y0, x1, hy0],
		[x0, hy1, x1, y1],
		[x0, hy0, hx0, hy1],
		[hx1, hy0, x1, hy1],
	];
	return out.filter(([l, t, r, btm]) => r > l && btm > t);
};
// (The card counts its rows up from the bottom.)
const scissor = (gl: WebGL2RenderingContext, H: number, r: Rect) => {
	gl.scissor(r[0], H - r[3], r[2] - r[0], r[3] - r[1]);
};

export const openDraw = (
	o: OpenGl,
	// The canvas's pixels, and how many to a CSS px.
	W: number,
	H: number,
	dpr: number,
	set: OpenSet,
	balls: readonly OpenBall[],
) => {
	const { gl } = o;
	if (o.lost || gl.isContextLost()) {
		return;
	}
	gl.viewport(0, 0, W, H);
	gl.disable(gl.DEPTH_TEST);
	gl.disable(gl.BLEND);
	gl.bindVertexArray(null);
	gl.clearColor(0, 0, 0, 0);
	gl.clear(gl.COLOR_BUFFER_BIT);
	const sp = o.set;
	gl.useProgram(sp.p);
	gl.uniform2f(sp.u("uSize"), W, H);
	gl.uniform3f(sp.u("uL"), ...set.sides[0]);
	gl.uniform3f(sp.u("uR"), ...set.sides[1]);
	gl.uniform1f(sp.u("uGap"), set.gap * dpr);
	gl.uniform1f(sp.u("uHit"), set.hit);
	gl.uniform2f(sp.u("uBehind"), set.dark, set.shade);
	gl.uniform1f(sp.u("uFloor"), set.floor);
	gl.uniform1f(sp.u("uT"), set.t);
	// (Under the biggest ball that is all there, none of the set drawn.)
	let over: OpenBall | undefined;
	for (const b of balls) {
		if (b.alpha >= 1 && b.r > (over?.r ?? 0)) {
			over = b;
		}
	}
	gl.uniform3f(
		sp.u("uOver"),
		over ? over.x * dpr : 0,
		over ? over.y * dpr : 0,
		over ? Math.max(0, over.r * dpr - 1) : 0,
	);
	gl.enable(gl.SCISSOR_TEST);
	for (const band of around(
		[0, 0, W, H],
		over ? within(over.x * dpr, over.y * dpr, over.r * dpr) : undefined,
	)) {
		scissor(gl, H, band);
		gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
	}

	const bp = o.ball;
	gl.useProgram(bp.p);
	gl.enable(gl.BLEND);
	gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
	gl.uniform2f(bp.u("uSize"), W, H);
	gl.uniform1i(bp.u("uPrint"), 1);
	gl.uniform1i(bp.u("uBallMap"), 2);
	gl.uniform1i(bp.u("uLogo"), 3);
	gl.activeTexture(gl.TEXTURE1);
	gl.bindTexture(gl.TEXTURE_2D, o.print);
	gl.activeTexture(gl.TEXTURE2);
	const map = ballMapOn(gl);
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, map.tex);
	for (const pass of [1, 0]) {
		for (const b of balls) {
			if (b.alpha <= 0 || (pass === 1 && b.floor === undefined)) {
				continue;
			}
			const r = b.r * dpr;
			// (In the floor: as far under it as the ball is over it.)
			const lift = b.floor === undefined ? 0 : (b.floor - b.y) * dpr;
			const y = pass === 1 ? b.y * dpr + lift * 2 : b.y * dpr;
			// (Only where it can show: in the floor, not as far down as it
			// fades out to, nor under the ball itself.)
			const x = b.x * dpr;
			const bands =
				pass === 1
					? around(
							[
								x - r - 2,
								y - r - 2,
								x + r + 2,
								Math.min(y + r + 2, y - lift + r * 1.6 + 1),
							],
							b.alpha >= 1 ? within(x, b.y * dpr, r) : undefined,
						)
					: [[x - r - 2, y - r - 2, x + r + 2, y + r + 2] as Rect];
			gl.uniform3f(bp.u("uBall"), b.x * dpr, y, r);
			gl.uniform1f(bp.u("uMirror"), pass);
			gl.uniform1f(bp.u("uLift"), lift);
			gl.uniform1f(bp.u("uAlpha"), b.alpha);
			gl.uniform4f(
				bp.u("uBallLeather"),
				b.leather[0],
				b.leather[1],
				b.leather[2],
				map.ready ? 1 : 0,
			);
			gl.uniform3f(bp.u("uBallChannel"), ...b.channel);
			// (As the game's ball is seen from close: its grain and its
			// channels' width - see gameBall.ts surfaceFor.)
			gl.uniform4fv(bp.u("uP"), [
				0,
				0,
				0,
				Math.min(70, r / 1.5),
				0.06,
				Math.max(0.016, 0.55 / r),
				1,
				0,
			]);
			gl.uniform3f(bp.u("uX"), ...b.turn[0]);
			gl.uniform3f(bp.u("uY"), ...b.turn[1]);
			gl.uniform3f(bp.u("uZr"), ...b.turn[2]);
			gl.activeTexture(gl.TEXTURE3);
			gl.bindTexture(gl.TEXTURE_2D, b.logo ?? o.print);
			gl.uniform1f(bp.u("uHasLogo"), b.logo ? 1 : 0);
			for (const band of bands) {
				scissor(gl, H, band);
				gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
			}
		}
	}
	gl.disable(gl.SCISSOR_TEST);
	gl.disable(gl.BLEND);
};

// ITS PICTURES ON THE CARD AHEAD OF TIME (its programs too): a frame of it
// drawn out of sight, the logos and the ball's own picture asked for with it.
// Whether they are all in - or never will be.
export const openReady = (
	o: OpenGl,
	logos: readonly (readonly [string | undefined, V3 | undefined])[],
): boolean => {
	const map = ballMapOn(o.gl);
	const all = logos.map(
		([url, on]) => !url || !!logoTexture(o, url, on) || logoRefused(o, url, on),
	);
	return map.ready && all.every(Boolean);
};

// (Everything on its card let go of now - losing the context alone frees
// none of it in Safari: see gpu/cardFree.ts.)
export const openDrop = (o: OpenGl) => {
	freeCard(o.gl);
};

// TURNS: the ball's frame in the picture, turned `yaw` round the picture's
// up (positive: its face to the right) after being tipped `tip` toward the
// camera (radians), and rolled `roll` round its own face's way first.
const rot = (v: V3, axis: V3, a: number): V3 => {
	const c = Math.cos(a);
	const s = Math.sin(a);
	const [x, y, z] = axis;
	const d = (x * v[0] + y * v[1] + z * v[2]) * (1 - c);
	return [
		v[0] * c + (y * v[2] - z * v[1]) * s + x * d,
		v[1] * c + (z * v[0] - x * v[2]) * s + y * d,
		v[2] * c + (x * v[1] - y * v[0]) * s + z * d,
	];
};
export const turnOf = (yaw: number, tip: number, roll = 0): Turn => {
	// Face to the camera, up up.
	let X: V3 = [0, 0, 1];
	let Y: V3 = [0, 1, 0];
	Y = rot(Y, X, roll);
	const toward: V3 = [1, 0, 0];
	X = rot(X, toward, -tip);
	Y = rot(Y, toward, -tip);
	const up: V3 = [0, 1, 0];
	X = rot(X, up, yaw);
	Y = rot(Y, up, yaw);
	const Z: V3 = [
		X[1] * Y[2] - X[2] * Y[1],
		X[2] * Y[0] - X[0] * Y[2],
		X[0] * Y[1] - X[1] * Y[0],
	];
	return [X, Y, Z];
};
