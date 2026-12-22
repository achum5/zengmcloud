import { type Prog } from "../gpu/gl.ts";

// WHAT THE THINGS IN A ROOM ARE MADE OF (see room.ts, which draws them): not
// their colors alone but how they take the light - how rough, metal or not,
// how much of the room shows in them - and the grain of them: wood's down
// the length of each board, leather's creases, a cloth's weave, what a
// wall's paint leaves. A room's style gives each of its materials one of
// these by name (RoomStyle.surface); one with none is as plain as paint.
//
// What shows in them is the room itself, drawn small on the card once, all
// round from its middle (see room.ts seenRound), read as blurred as the
// surface is rough and from where on the walls the way off it comes to. All
// their grain is one small picture (128 across, made here: GRAIN), its four
// channels four kinds of it, read by where each point is in the room and
// moved along for each piece - no two boards alike.

export type Surface = {
	// 0, a mirror; 1, chalk.
	rough: number;
	metal?: number;
	// Its grain: which kind; how many times over the picture is laid in a
	// foot (across a board; along it, a tenth of that); how much of its
	// color, how deep (feet: what the light catches on).
	grain?: "worn" | "wood" | "leather" | "weave" | "speck";
	fine?: number;
	color?: number;
	deep?: number;
	// How much lighter or darker one piece of it is than the next.
	vary?: number;
};

export const SURFACES = {
	paint: { rough: 0.62, grain: "worn", fine: 0.12, color: 0.05 },
	plaster: { rough: 0.85, grain: "worn", fine: 0.09, color: 0.06 },
	ceilingTile: { rough: 0.95, grain: "speck", fine: 0.7, color: 0.14 },
	wood: { rough: 0.42, grain: "wood", fine: 0.42, color: 0.5, vary: 0.16 },
	// (Sheets of it on a wall, polished: hardly any figure.)
	veneer: { rough: 0.3, grain: "wood", fine: 0.3, color: 0.12, vary: 0.05 },
	woodFloor: { rough: 0.34, grain: "wood", fine: 0.5, color: 0.45, vary: 0.2 },
	leather: {
		rough: 0.4,
		grain: "leather",
		fine: 2.4,
		color: 0.07,
		deep: 0.0004,
		vary: 0.05,
	},
	vinyl: { rough: 0.38, grain: "worn", fine: 0.7, color: 0.06 },
	cloth: { rough: 0.95, grain: "weave", fine: 2.5, color: 0.2, deep: 0.0008 },
	towel: {
		rough: 1,
		grain: "speck",
		fine: 1.6,
		color: 0.16,
		deep: 0.008,
		vary: 0.05,
	},
	rubber: { rough: 0.6, grain: "speck", fine: 0.9, color: 0.25, deep: 0.002 },
	plastic: { rough: 0.38, grain: "worn", fine: 0.6, color: 0.03 },
	gloss: { rough: 0.16 },
	glass: { rough: 0.05 },
	steel: { rough: 0.36, metal: 0.7, grain: "wood", fine: 1.6, color: 0.12 },
	chrome: { rough: 0.14, metal: 0.9 },
	metalPaint: { rough: 0.36, grain: "worn", fine: 0.5, color: 0.04 },
	stone: { rough: 0.2, grain: "worn", fine: 0.5, color: 0.3 },
	polished: { rough: 0.24, grain: "worn", fine: 0.16, color: 0.09 },
	paper: { rough: 0.9, vary: 0.06 },
} as const satisfies Record<string, Surface>;
export type SurfaceName = keyof typeof SURFACES;

const PLAIN: Surface = { rough: 0.8 };

// What the things of these names are made of, in every room they are in (a
// room's own style says so where it is not that: see RoomStyle.surface).
const listed = (s: SurfaceName, names: string): [string, SurfaceName][] =>
	names.split(" ").map((n) => [n, s]);
export const MADE_OF: Readonly<Record<string, SurfaceName>> =
	Object.fromEntries([
		...listed(
			"plaster",
			"mural wall accent soffit column plaster gymWall coffer",
		),
		...listed("ceilingTile", "ceilTile"),
		...listed(
			"paint",
			"base grid trim ceiling molding panel band lower doorFrame plinth bulkhead overhead lowerWall fascia mullion sill",
		),
		...listed(
			"wood",
			"woodIn wallLogo wood woodDark woodPale door credenza deskWood tableWood liftWood trunk board slat",
		),
		...listed("polished", "floorStrip court floor counter deskTop credenzaTop"),
		...listed("stone", "marbleDark marbleLight stone"),
		...listed(
			"leather",
			"chairLogo gray pad padGray cushion chair club clubDark row leather chairPad sofa",
		),
		...listed("vinyl", "padLogo gymPad mat bezel sleeve headrest"),
		...listed(
			"cloth",
			"clothA clothB clothC fabricBack pennantLogo hatBand logo fabric curtain cloth skirt jersey pillow blanket drape backdrop stackSeat bag banner pennant canvas shade rug rugBorder coatA coatB coatC coatD hat cap strap",
		),
		...listed("towel", "towel"),
		...listed("rubber", "roller rubber step caster sole bin tub speaker"),
		...listed(
			"plastic",
			"bottleB bottleC bottleD fridgeIn coolerLid shoeB shoeAccent soleWhite soleDark handle piping dash pillar grille ball ballB zip sportsCap tabletCase rackLip shell shellDark rowPanel rowBack seatFrame unit unitDark unitAccent device aed clock black frame box case cooler psu console laptop laptopDark phone recorder camBody buckle lockerBox sports sportsLime cupLid tvFrame screenFrame scoreboard speakerEnd bottleCap shoe shoeDark hanger",
		),
		...listed(
			"gloss",
			"tileWall tileCap tv plate screen glassBoard board lens camLens phoneGlass takeout tablet deli bowl globe",
		),
		...listed("glass", "frosted glass water bottle ice mirror window"),
		...listed("steel", "steel rack galley duct steelDark seam"),
		...listed(
			"chrome",
			"chrome chairFrame metal brass brassDark latch mic caps stackFrame rail",
		),
		...listed(
			"metalPaint",
			"laminate rack stanchion tripod track can truss fixture boardFrame galleyDark rim machine radiator pipe podium lectern wallMetal",
		),
		...listed(
			"paper",
			"tapeB tapeC cardBack deck cashBand paper sheet legal binder binderB folder envelope tape cards cash cup",
		),
	]);
const GRAINS = ["worn", "wood", "leather", "weave", "speck"] as const;

// For the card: two fours each - how rough, how much metal, how much one
// piece differs from the next, which grain (0, none); how fine, how much of
// its color, how deep.
export const SURFACE_FLOATS = 4;
export const surfaceOn = (
	name: SurfaceName | undefined,
	a: Float32Array,
	b: Float32Array,
	i: number,
) => {
	const s: Surface = name ? SURFACES[name] : PLAIN;
	a.set(
		[
			s.rough,
			s.metal ?? 0,
			s.vary ?? 0,
			s.grain ? GRAINS.indexOf(s.grain) + 1 : 0,
		],
		i * SURFACE_FLOATS,
	);
	b.set([s.fine ?? 1, s.color ?? 0, s.deep ?? 0, 0], i * SURFACE_FLOATS);
};

// THE GRAIN, its four channels (each the same again at its edges, so it is
// laid side by side with no seam): slow clouds; creases (how near the edge
// between two cells of leather); a weave, over and under; a fine speck.
export const GRAIN_ACROSS = 128;
export const paintGrain = (): Uint8Array<ArrayBuffer> => {
	const N = GRAIN_ACROSS;
	const out = new Uint8Array(N * N * 4);
	let seed = 7;
	const rand = () => {
		seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
		return seed / 4294967296;
	};
	const clouds = new Float32Array(N * N);
	let total = 0;
	for (const [cells, much] of [
		[4, 1],
		[8, 0.6],
		[16, 0.4],
		[32, 0.25],
	] as const) {
		const g = Float32Array.from({ length: cells * cells }, rand);
		total += much;
		for (let y = 0; y < N; y++) {
			const v = (y / N) * cells;
			const y0 = Math.floor(v);
			const ty = v - y0;
			const sy = ty * ty * (3 - 2 * ty);
			const r0 = y0 * cells;
			const r1 = ((y0 + 1) % cells) * cells;
			for (let x = 0; x < N; x++) {
				const u = (x / N) * cells;
				const x0 = Math.floor(u);
				const tx = u - x0;
				const sx = tx * tx * (3 - 2 * tx);
				const x1 = (x0 + 1) % cells;
				const top = g[r0 + x0]! + (g[r0 + x1]! - g[r0 + x0]!) * sx;
				const low = g[r1 + x0]! + (g[r1 + x1]! - g[r1 + x0]!) * sx;
				clouds[y * N + x]! += (top + (low - top) * sy) * much;
			}
		}
	}
	// Leather's cells: a point in each of a grid's, moved about in it.
	const CELLS = 16;
	const step = N / CELLS;
	const px = Float32Array.from({ length: CELLS * CELLS }, rand);
	const py = Float32Array.from({ length: CELLS * CELLS }, rand);
	for (let y = 0; y < N; y++) {
		for (let x = 0; x < N; x++) {
			let d0 = 1e9;
			let d1 = 1e9;
			const cx = Math.floor(x / step);
			const cy = Math.floor(y / step);
			for (let j = -1; j <= 1; j++) {
				for (let i = -1; i <= 1; i++) {
					const k =
						((cy + j + CELLS) % CELLS) * CELLS + ((cx + i + CELLS) % CELLS);
					const dx = (cx + i + px[k]!) * step - x;
					const dy = (cy + j + py[k]!) * step - y;
					const d = Math.hypot(dx, dy);
					if (d < d0) {
						d1 = d0;
						d0 = d;
					} else if (d < d1) {
						d1 = d;
					}
				}
			}
			const o = (y * N + x) * 4;
			out[o] = Math.min(
				255,
				((clouds[y * N + x]! / total - 0.5) * 1.5 + 0.5) * 255,
			);
			out[o + 1] = 255 * Math.min(1, (d1 - d0) / (step * 0.45));
			const over = ((x >> 2) + (y >> 2)) % 2 === 0;
			const across = Math.sin((((over ? y : x) % 4) + 0.5) * (Math.PI / 4));
			out[o + 2] = 255 * (over ? 0.45 + 0.55 * across : 0.15 + 0.55 * across);
			out[o + 3] = 255 * rand();
		}
	}
	return out;
};

const grains = new WeakMap<WebGL2RenderingContext, WebGLTexture>();
export const grainOn = (gl: WebGL2RenderingContext): WebGLTexture => {
	const had = grains.get(gl);
	if (had) {
		return had;
	}
	const t = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, t);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RGBA8,
		GRAIN_ACROSS,
		GRAIN_ACROSS,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		paintGrain(),
	);
	gl.generateMipmap(gl.TEXTURE_2D);
	gl.texParameteri(
		gl.TEXTURE_2D,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	grains.set(gl, t);
	return t;
};

// THE ROOM ALL ROUND, small, for what shines in it to show: a cube of it,
// ROUND_ACROSS a side, each blur of it half as big.
export const ROUND_ACROSS = 64;
export type Round = { tex: WebGLTexture; fb: WebGLFramebuffer };
export const roundOn = (gl: WebGL2RenderingContext): Round | undefined => {
	// (Light brighter than white kept: needs a card that can draw that.)
	if (
		!gl.getExtension("EXT_color_buffer_float") &&
		!gl.getExtension("EXT_color_buffer_half_float")
	) {
		return undefined;
	}
	const tex = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, tex);
	gl.texStorage2D(
		gl.TEXTURE_CUBE_MAP,
		Math.log2(ROUND_ACROSS) + 1,
		gl.RGBA16F,
		ROUND_ACROSS,
		ROUND_ACROSS,
	);
	gl.texParameteri(
		gl.TEXTURE_CUBE_MAP,
		gl.TEXTURE_MIN_FILTER,
		gl.LINEAR_MIPMAP_LINEAR,
	);
	gl.texParameteri(gl.TEXTURE_CUBE_MAP, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	return { tex, fb: gl.createFramebuffer() };
};

// Each face of it: the way it looks, across it and down it (as the card
// lays a cube's faces out).
const FACES: readonly (readonly [number[], number[], number[]])[] = [
	[
		[1, 0, 0],
		[0, 0, -1],
		[0, -1, 0],
	],
	[
		[-1, 0, 0],
		[0, 0, 1],
		[0, -1, 0],
	],
	[
		[0, 1, 0],
		[1, 0, 0],
		[0, 0, 1],
	],
	[
		[0, -1, 0],
		[1, 0, 0],
		[0, 0, -1],
	],
	[
		[0, 0, 1],
		[1, 0, 0],
		[0, -1, 0],
	],
	[
		[0, 0, -1],
		[-1, 0, 0],
		[0, -1, 0],
	],
];
// (The camera at `at` looking out of face k: a matrix as bowlMatrix's.)
const NEAR = 0.2;
const FAR = 400;
export const faceMatrix = (
	k: number,
	at: readonly [number, number, number],
): Float32Array => {
	const [way, across, down] = FACES[k]!;
	const dot = (v: number[]) => v[0]! * at[0] + v[1]! * at[1] + v[2]! * at[2];
	const a = (FAR + NEAR) / (FAR - NEAR);
	const b = (-2 * FAR * NEAR) / (FAR - NEAR);
	const m = new Float32Array(16);
	for (let i = 0; i < 3; i++) {
		m[i * 4] = across![i]!;
		m[i * 4 + 1] = down![i]!;
		m[i * 4 + 2] = way![i]! * a;
		m[i * 4 + 3] = way![i]!;
	}
	m[12] = -dot(across!);
	m[13] = -dot(down!);
	m[14] = -dot(way!) * a + b;
	m[15] = -dot(way!);
	return m;
};

// The points' part: what roomfile.py put in place of a picture's place.
export const SURFACE_VERT = (plain: boolean) => `
uniform highp uint uPictures[2];
flat out vec3 vPiece;
${plain ? "" : "centroid out vec3 vN;"}
void surface(int mat, vec2 uv) {
	if (((uPictures[mat >> 5] >> uint(mat & 31)) & 1u) == 1u) {
		${plain ? "" : "vN = vec3(0.0);"}
		vPiece = vec3(0.0);
		return;
	}
	uvec2 k = uvec2(uv * 65535.0 + 0.5);
	${
		plain
			? ""
			: `vec2 o = vec2(k >> 6u) / 1023.0 * 2.0 - 1.0;
	vec3 n = vec3(o, 1.0 - abs(o.x) - abs(o.y));
	float t = max(-n.z, 0.0);
	n.xy -= t * vec2(n.x >= 0.0 ? 1.0 : -1.0, n.y >= 0.0 ? 1.0 : -1.0);
	vN = n;`
	}
	vPiece = vec3(vec2(k & uvec2(63u, 15u)) / vec2(63.0, 15.0), float((k.y >> 4u) & 3u));
}
`;

// How light its grain is here (a half is neither): `kind`, which it is (see
// GRAINS), `fine`, how fine.
const GRAIN_AT = `
float grainAt(int kind, float fine, vec3 n) {
	if (kind == 2) {
		// (Down the length of the piece: its rings drawn out along it, a
		// finer line of them over that.)
		int l = int(vPiece.z + 0.5);
		float along = l == 0 ? vW.x : l == 1 ? vW.y : vW.z;
		vec2 r = l == 0 ? vW.yz : l == 1 ? vW.xz : vW.xy;
		vec2 w = vec2(along * 0.09, r.x + r.y) * fine + vPiece.xy * 7.3;
		float big = texture(uGrain, w).r;
		float line = texture(uGrain, w * vec2(1.6, 5.0)).r;
		return 0.5 + (big - 0.5) * 0.9 + (line - 0.5) * 0.55;
	}
	vec3 a = abs(n);
	vec2 q = a.z > a.x && a.z > a.y ? vW.xy : a.x > a.y ? vW.yz : vW.xz;
	vec4 t = texture(uGrain, q * fine + vPiece.xy * 5.1);
	return kind == 1 ? t.r : kind == 3 ? mix(t.g, t.r, 0.25) : kind == 4 ? t.b : t.a;
}
`;
// (`plain`: its color alone, each piece of it a little lighter or darker than
// the next - nothing read or worked out for that at each pixel.)
export const SURFACE_FRAG = (n: number, plain: boolean) =>
	plain
		? `
flat in vec3 vPiece;
uniform vec4 uSurf[${n}];
uniform sampler2D uGrain;
uniform vec3 uEye;
vec3 surfaceColor(int m, vec3 alb) {
	return alb * (1.0 + (vPiece.x - 0.5) * 2.0 * uSurf[m].z);
}
`
		: `
centroid in vec3 vN;
flat in vec3 vPiece;
uniform vec4 uSurf[${n}];
uniform vec4 uGrainOf[${n}];
uniform sampler2D uGrain;
uniform vec3 uEye;
${GRAIN_AT}${SHOWN_FRAG}`;
const SHOWN_FRAG = `
uniform highp samplerCube uRound;
// The walls round it all, and where it was drawn from.
uniform vec3 uIn0;
uniform vec3 uIn1;
uniform vec3 uMid;
// (0 while the room all round is itself being drawn: nothing shines.)
uniform float uShines;
// How much light is a well-lit place's: one with less is in a corner,
// where less of the room shows too.
uniform float uOpen;
struct Seen { vec3 n; vec3 v; float rough; float metal; };
Seen surfaceAt(int m, inout vec3 alb, inout vec3 light) {
	vec4 s = uSurf[m];
	vec4 g = uGrainOf[m];
	vec3 v = normalize(uEye - vW);
	vec3 px = dFdx(vW);
	vec3 py = dFdy(vW);
	vec3 n = dot(vN, vN) > 0.1 ? normalize(vN) : normalize(cross(px, py));
	n = dot(n, v) < 0.0 ? -n : n;
	float rough = s.x;
	int kind = int(s.w + 0.5);
	if (kind > 0) {
		float h = grainAt(kind, g.x, n);
		alb *= 1.0 + (h - 0.5) * 2.0 * g.y;
		rough = clamp(rough + (0.5 - h) * g.y * 0.35, 0.03, 1.0);
		if (g.z > 0.0) {
			// (Its grain stood up off it: Mikkelsen's way, from how it goes up
			// from one pixel to the next.)
			vec3 r1 = cross(py, n);
			vec3 r2 = cross(n, px);
			float det = dot(px, r1);
			float up = h * g.z;
			vec3 b = sign(det) * (dFdx(up) * r1 + dFdy(up) * r2);
			vec3 nb = normalize(abs(det) * n - clamp(b, -abs(det), abs(det)) * 0.45);
			// (Where it turns within a pixel, what shows in it is spread wide.)
			rough = min(rough + length(nb - n) * 0.9, 1.0);
			light *= clamp(1.0 + (nb.z - n.z) * 0.8, 0.5, 1.5);
			n = nb;
		}
	}
	alb *= 1.0 + (vPiece.x - 0.5) * 2.0 * s.z;
	return Seen(n, v, rough, s.y);
}
// What of the room shows in it, and the light it gives back of its own.
vec3 surfaceLit(Seen s, vec3 alb, vec3 light) {
	float nv = max(dot(s.n, s.v), 0.0);
	vec3 r = reflect(-s.v, s.n);
	r += vec3(lessThan(abs(r), vec3(1e-4))) * 2e-4;
	// (To where on the walls that way comes, from here.)
	vec3 t = max((uIn0 - vW) / r, (uIn1 - vW) / r);
	vec3 to = vW + r * max(min(min(t.x, t.y), t.z), 0.0) - uMid;
	vec3 round = textureLod(uRound, to, s.rough * (1.7 - 0.7 * s.rough) * ${(Math.log2(ROUND_ACROSS) - 1).toFixed(1)}).rgb;
	vec4 k = s.rough * vec4(-1.0, -0.0275, -0.572, 0.022) + vec4(1.0, 0.0425, 1.04, -0.04);
	float a = min(k.x * k.x, exp2(-9.28 * nv)) * k.x + k.y;
	vec2 ab = vec2(-1.04, 1.04) * a + k.zw;
	// (A metal's color is what it is seen as in a picture of it, a dull
	// day's: it gives back more than that.)
	vec3 f = mix(vec3(0.04), 0.3 + 0.7 * alb, s.metal) * ab.x + ab.y;
	float open = min(1.0, dot(light, vec3(0.333)) / uOpen);
	return alb * light * (1.0 - 0.85 * s.metal * uShines) + round * f * open * uShines;
}
`;

// (Bound where nothing else of a room's is.)
export const GRAIN_UNIT = 6;
export const ROUND_UNIT = 7;
export const tellSurfaces = (
	gl: WebGL2RenderingContext,
	prog: Prog,
	{
		names,
		surface,
		eye,
		inside,
		mid,
		open,
		round,
	}: {
		names: readonly string[];
		surface: Readonly<Record<string, SurfaceName>> | undefined;
		eye: readonly [number, number, number];
		inside: readonly number[];
		mid: readonly [number, number, number];
		open: number;
		round: WebGLTexture | undefined;
	},
) => {
	const n = Math.max(1, names.length);
	const a = new Float32Array(n * SURFACE_FLOATS);
	const b = new Float32Array(n * SURFACE_FLOATS);
	for (const [i, name] of names.entries()) {
		surfaceOn(surface?.[name] ?? MADE_OF[name], a, b, i);
	}
	gl.uniform4fv(prog.u("uSurf"), a);
	gl.uniform4fv(prog.u("uGrainOf"), b);
	gl.uniform3f(prog.u("uEye"), ...eye);
	gl.uniform3f(prog.u("uIn0"), inside[0]!, inside[2]!, inside[4]!);
	gl.uniform3f(prog.u("uIn1"), inside[1]!, inside[3]!, inside[5]!);
	gl.uniform3f(prog.u("uMid"), ...mid);
	gl.uniform1f(prog.u("uOpen"), open);
	gl.uniform1f(prog.u("uShines"), round ? 1 : 0);
	gl.activeTexture(gl.TEXTURE0 + GRAIN_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, grainOn(gl));
	gl.uniform1i(prog.u("uGrain"), GRAIN_UNIT);
	gl.activeTexture(gl.TEXTURE0 + ROUND_UNIT);
	gl.bindTexture(gl.TEXTURE_CUBE_MAP, round ?? null);
	gl.uniform1i(prog.u("uRound"), ROUND_UNIT);
};
