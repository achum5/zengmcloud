// WHAT THE SHINY THINGS IN THE ARENA SHINE WITH: the building all round as
// it is seen from the middle of the floor - the court lights' banks, the
// boards, the stands, the floor -, rendered in Blender and blurred as
// rougher and rougher surfaces show it, each blur a smaller copy (see
// tools/court3d-arena/shine.py, which has the file). One small picture
// (44 KB on the card) for everything that shines: what draws reads the
// copy as rough as it is (SHINE_GLSL), its light the same as the light
// baked on the things themselves.

export type Shine = {
	across: number;
	brightest: number;
	// Each copy's pixels, the sharpest first (RGBA).
	copies: Uint8Array[];
};

// How rough each copy is (as shine.py's ROUGH).
export const SHINE_ROUGH = [0.08, 0.2, 0.36, 0.55, 0.8];

export const parseShine = (buf: ArrayBuffer): Shine => {
	const dv = new DataView(buf);
	if (dv.getUint32(0, false) !== 0x5348494e || dv.getUint32(4, true) !== 1) {
		throw new Error("not the arena's shine");
	}
	const across = dv.getUint32(8, true);
	const n = dv.getUint32(12, true);
	const copies: Uint8Array[] = [];
	let at = 20;
	for (let k = 0; k < n; k++) {
		const w = across >> k;
		const bytes = w * (w >> 1) * 4;
		copies.push(new Uint8Array(buf, at, bytes));
		at += bytes;
	}
	return { across, brightest: dv.getFloat32(16, true), copies };
};

// Which copy (between two, as a share) is as rough as this.
export const shineCopy = (rough: number): number => {
	const last = SHINE_ROUGH.length - 1;
	for (let k = 0; k < last; k++) {
		const a = SHINE_ROUGH[k]!;
		const b = SHINE_ROUGH[k + 1]!;
		if (rough < b) {
			return Math.max(0, k + (rough - a) / (b - a));
		}
	}
	return last;
};

const V = 1;
const RETRY_MS = 30_000;
let loading: Promise<void> | undefined;
let failed: number | undefined;
let shine: Shine | undefined;
const loadShine = () => {
	if (failed !== undefined && performance.now() - failed < RETRY_MS) {
		return;
	}
	loading ??= (async () => {
		try {
			const r = await fetch(`/img/arena/shine.bin?v=${V}`);
			if (!r.ok) {
				throw new Error("none");
			}
			shine = parseShine(await r.arrayBuffer());
		} catch {
			loading = undefined;
			failed = performance.now();
		}
	})();
};

export type ShineGl = { tex: WebGLTexture; brightest: number };
const onCards = new WeakMap<WebGL2RenderingContext, ShineGl>();

// It on this card, or not yet (fetched the first time it is asked for).
// (Bound to TEXTURE0 as it is made.)
export const shineReady = (gl: WebGL2RenderingContext): ShineGl | undefined => {
	const have = onCards.get(gl);
	if (have) {
		return have;
	}
	if (!shine) {
		loadShine();
		return undefined;
	}
	const tex = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_2D, tex);
	for (const [k, px] of shine.copies.entries()) {
		const w = shine.across >> k;
		gl.texImage2D(
			gl.TEXTURE_2D,
			k,
			gl.RGBA8,
			w,
			w >> 1,
			0,
			gl.RGBA,
			gl.UNSIGNED_BYTE,
			px,
		);
	}
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MAX_LEVEL,
		shine.copies.length - 1,
	);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.REPEAT);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
	const on = { tex, brightest: shine.brightest };
	onCards.set(gl, on);
	return on;
};

// Where a picture is seen from: the one point its camera has nowhere on it
// (across, down and how far off all 0) - so what is worked out from it is
// right however the camera is made (the game's own main one keeps what
// stands up upright: see camera.ts).
export const eyeOf = (m: ArrayLike<number>, out: Float32Array) => {
	const row = (r: number, c: number) => m[c * 4 + r]!;
	const [a, b, c, p] = [row(0, 0), row(0, 1), row(0, 2), -row(0, 3)];
	const [d, e, f, q] = [row(1, 0), row(1, 1), row(1, 2), -row(1, 3)];
	const [g, h, i, r] = [row(3, 0), row(3, 1), row(3, 2), -row(3, 3)];
	const det = a * (e * i - f * h) - b * (d * i - f * g) + c * (d * h - e * g);
	if (Math.abs(det) < 1e-12) {
		return out;
	}
	out[0] =
		(p * (e * i - f * h) - b * (q * i - f * r) + c * (q * h - e * r)) / det;
	out[1] =
		(a * (q * i - f * r) - p * (d * i - f * g) + c * (d * r - q * g)) / det;
	out[2] =
		(a * (e * r - q * h) - b * (d * r - q * g) + p * (d * h - e * g)) / det;
	return out;
};

// For a shader to read it: the light that comes back off a surface facing
// `n`, seen along `v` (from it to the eye), from the copy `copy`; and how
// much of it a surface as rough as `rough` gives back, f0 of it seen
// square on (Karis' fit).
export const SHINE_GLSL = `
uniform sampler2D uShine;
uniform float uShineMost;
vec3 shineFrom(vec3 n, vec3 v, float copy) {
	vec3 r = reflect(-v, n);
	vec2 at = vec2(atan(r.y, r.x) * 0.15915494 + 0.5, acos(clamp(r.z, -1.0, 1.0)) * 0.31830989);
	vec3 c = textureLod(uShine, at, copy).rgb;
	return c * c * c * uShineMost;
}
vec3 shineBack(vec3 f0, float rough, float nv) {
	vec4 r = rough * vec4(-1.0, -0.0275, -0.572, 0.022) + vec4(1.0, 0.0425, 1.04, -0.04);
	float a = min(r.x * r.x, exp2(-9.28 * nv)) * r.x + r.y;
	vec2 ab = vec2(-1.04, 1.04) * a + r.zw;
	return f0 * ab.x + ab.y;
}`;
