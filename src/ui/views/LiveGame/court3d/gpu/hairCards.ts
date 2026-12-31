import {
	atlasUrl,
	CARD_FILES,
	CARD_POINT,
	cardsAtlas,
	cardsCombed,
	cardsThin,
	CROWN,
	type HairCards,
} from "../hairCards.ts";
import { REAL_CLOTH, REAL_LIT } from "../meshGl.ts";
import { compileSoon, type Prog } from "./gl.ts";
import {
	ownBind,
	ownBlock,
	ownOne,
	ownPut,
	ownRows,
	ownSend,
	type OwnRows,
} from "./ownBlock.ts";
import type { HeadDrawn } from "./heads3d.ts";

// HIS HAIR'S CARDS ON THE GRAPHICS CARD (see hairCards.ts): turned, moved
// and lit as his head is (see heads3d.ts), each card's picture of locks
// cut out where there is no hair - its edge as sharp as a pixel, however
// far off (each pixel's own share of it, where the card keeps more than
// one look at a pixel: alpha to coverage) - so they need no sorting, and
// lit as hair is: along each hair (Kajiya-Kay, two lobes - Marschner
// 2003), the way its strands run in the picture, dark down among it.

export const CARD_LOCS = ["aPos", "aAlong", "aAcross", "aOut", "aUvD"] as const;
const VERT = `#version 300 es
precision highp float;
in vec3 aPos;
in vec3 aAlong;
in vec3 aAcross;
in vec3 aOut;
// (Where on its picture, how far root to tip and how much grows at its
// root - those two halved: see hairCards.ts CARD_POINT.)
in vec4 aUvD;
uniform mat4 uView;
uniform vec4 uAt;
uniform vec3 uMid;
uniform mat3 uTurn;
// (Across its picture so far further: the coiled half of a picture of both.)
uniform float uShift;
// (Short hair: the way to his crown, which it grows out from - see
// hairCards.ts CROWN; and how much of the way its strands run is that, not
// each card's own. None if 0.)
uniform vec4 uCrown;
out vec3 vFlow;
out vec3 vUv;
out float vDens;
out vec3 vAlong;
out vec3 vAcross;
out vec3 vOut;
out vec3 vOwn;
void main() {
	vec3 p = uMid + uTurn * aPos;
	vOwn = aOut;
	vFlow = uTurn * (aOut * dot(aOut, uCrown.xyz) - uCrown.xyz);
	vAlong = uTurn * aAlong;
	vAcross = uTurn * aAcross;
	vOut = uTurn * aOut;
	vUv = vec3(aUvD.x + uShift, aUvD.y, aUvD.z * 2.0);
	vDens = aUvD.w * 2.0;
	float cs = cos(uAt.w);
	float sn = sin(uAt.w);
	gl_Position = uView * vec4(
		uAt.x + p.x * cs + p.y * sn,
		uAt.y + p.x * sn - p.y * cs,
		uAt.z + p.z,
		1.0
	);
}`;
// (So many strands across a picture of hair: see its use.)
const STRANDS = 420;
const ROOTS = 0.3;
const FRAG = `#version 300 es
precision highp float;
in vec3 vUv;
in float vDens;
in vec3 vAlong;
in vec3 vAcross;
in vec3 vOut;
in vec3 vOwn;
in vec3 vFlow;
uniform vec4 uCrown;
uniform sampler2D uCards;
uniform mat3 uSee;
uniform vec3 uHair;
uniform vec3 uTint;
uniform float uCoil;
uniform int uReal;
// (1: each pixel looked at more than once - its share of it, not all or
// none.)
uniform int uShare;
// (1: thinner where less of it grows, down a fade - see hairCards.ts THIN.)
uniform float uThin;
// (1: short hair, lying close to him; combed hair, lying smooth over him - lit
// as he is more than as its cards.)
uniform float uFlat;
// (1: combed - its ends fade out past where his hair grows.)
uniform float uCombed;
// (Waves - see hairCards.ts CARD_FILES: the way to his crown, so many
// ridges to the turn; none if 0.)
uniform vec4 uWave;
// (1: a big cut's mass of hair, in layers of cards - see hairCards.ts
// CARD_FILES: lit as the mass of it, not each card; its sheen soft.)
uniform float uMass;
out vec4 oCol;
${REAL_LIT}
void main() {
	vec4 t = texture(uCards, vUv.xy);
	// (Its edge as sharp as a pixel, whatever the picture's size on it.)
	// (Solid all over but for that edge: a card a little see-through all over
	// is one pixel in four of what is under it - the card spreads a pixel's
	// share out among its neighbors on many a graphics card - and a grid of
	// dots over his hair, 2026-12-22.)
	float a = clamp((t.a - (uShare == 1 ? 0.4 : 0.5)) / max(fwidth(t.a), 1e-4) + 0.5, 0.0, 1.0);
	// FEWER OF ITS HAIRS WHERE LESS OF IT GROWS - down a fade, toward his
	// hairline: hair by hair, each of its strands (so many across its picture)
	// there or not all of the way it runs, so his hairline is the ends of
	// hairs, some further out than others, his skin between them - not an edge
	// cut through them all, nor dots of them. Where a strand is smaller than a
	// pixel, only so much of each pixel; or so many of the pixels, if each is
	// looked at once.
	float most = mix(1.0, smoothstep(0.06, 0.95, vDens), uThin) * mix(1.0, smoothstep(0.2, 0.6, vDens), uCombed);
	// (And a combed lock's hairs start one here, one there along its root, over
	// so much of it, as they do out of a head: laid over the locks before it,
	// its root a straight edge, his hair was planks. Not where it grows right
	// out of his skin, along his hairline.)
	float root = uCombed > 0.5
		? smoothstep(${(1 - ROOTS).toFixed(3)}, 1.0, vUv.y) * smoothstep(0.1, 0.4, vUv.z)
		: 0.0;
	if (most < 0.999 || root > 0.0) {
		float s = vUv.x * ${STRANDS.toFixed(1)};
		float fine = clamp(fwidth(s) * 1.6 - 0.6, 0.0, 1.0);
		float hair = fract(sin(floor(s) * 78.233) * 43758.5453);
		// (Next to none of them: none - not a dust of them on his brow.)
		float some = most * (1.0 - root);
		some *= step(0.15, some);
		float there = clamp((some - hair) * 8.0 + 0.5, 0.0, 1.0);
		a *= uShare == 1
			? mix(there, some, fine)
			: some > mix(hair, fract(sin(dot(floor(gl_FragCoord.xy), vec2(12.9898, 78.233))) * 43758.5453), fine)
				? 1.0
				: 0.0;
	}
	if (uShare == 0 ? a < 0.5 : a < 0.02) {
		discard;
	}
	vec3 n = normalize(cross(vAlong, vAcross));
	vec3 o = normalize(vOut);
	if (dot(n, o) < 0.0) {
		n = -n;
	}
	// (Lit as the mass of it: between the card's face and out of him -
	// short hair, lying close to him, as he is.)
	n = normalize(mix(n, o, max(mix(0.35, 0.75, uFlat), 0.85 * uMass)));
	vec3 v = uSee[2];
	// (Turned no further from who looks at it than edge on to them: a card
	// seen from behind - the far side of long hair, the far side of a crown of
	// spikes - was lit as an edge all over, by the light behind him, and its
	// hair was gray whatever its color, 2026-12-22.)
	n = normalize(n + v * max(0.0, 0.2 - dot(n, v)));
	// The way its strands run there: across the card and along it.
	vec2 tt = t.gb * 2.0 - 1.0;
	vec3 T = vAcross * tt.x + vAlong * tt.y;
	float lies = 1.0;
	if (uCrown.w > 0.0) {
		// (Short hair lies as his scalp grows it, out from his crown, one hair
		// as the next: its cards laid a little every way, each its own way in
		// the light, were patches of it with straight edges. Its strands in
		// the picture run off that way as they do off the card's.)
		vec3 F = normalize(vFlow + o * 1e-4);
		T = mix(T, cross(o, F) * tt.x + F * tt.y, uCrown.w);
		// (Round his crown it lies every way at once: no sheen one way.)
		lies = smoothstep(0.1, 0.75, length(vFlow));
	}
	// Down among it, in the shade of the rest: its roots dark, its ends in
	// the light; among its own strands as the picture has it.
	float fair = smoothstep(0.25, 0.7, dot(uHair, vec3(0.3, 0.59, 0.11)));
	float deep = vUv.z > 1.15
		? mix(mix(0.55, 0.75, fair), 1.0, smoothstep(1.2, 1.9, vUv.z))
		: mix(mix(0.7, 0.85, fair), 1.0, smoothstep(0.1, 1.0, vUv.z));
	// (Its own light and shade among its strands, as rendered: 0.5 as lit
	// as it is.)
	float own = clamp(t.r * 2.5, 0.0, 1.6);
	// (Its ridges: lit along their tops, in shade between - as round his
	// crown as he is.)
	float ridge = 0.0;
	if (uWave.w > 0.0) {
		float th = acos(clamp(dot(normalize(vOwn), uWave.xyz), -1.0, 1.0));
		float rw = sin(th * uWave.w);
		float fw = clamp(fwidth(th * uWave.w) * 0.6, 0.0, 1.0);
		ridge = mix(smoothstep(-0.5, 0.7, rw) * 2.0 - 1.0, 0.0, fw) * smoothstep(0.08, 0.3, th);
		own *= 1.0 + 0.2 * ridge;
	}
	float ao = deep * mix(0.45, 1.0, min(own, 1.0));
	if (vUv.z > 1.15) {
		// (Long hair hanging: its inside, seen past his neck, in its shade.)
		ao *= mix(0.65, 1.0, smoothstep(-0.35, 0.25, dot(o, v)));
	}
	vec3 alb = uHair * mix(0.4, 0.8, min(own, 1.0)) * (1.0 + max(own - 1.0, 0.0) * 0.6);
	vec3 c = alb;
	if (uReal == 1) {
		c = realLit(alb * 255.0, n, v, uSee[0], vec3(0.0, 0.0, 1.0), ${REAL_CLOTH}, vec2(ao, mix(1.0, ao, 0.7))) / 255.0;
		vec3 up = vec3(0.0, 0.0, 1.0);
		vec3 K = lampWay(uLamps[0].xyz, v, uSee[0], up);
		vec3 hh = normalize(K + v);
		T = T - n * dot(T, n);
		float tl = length(T);
		if (tl > 1e-4) {
			T /= tl;
			float t1 = dot(normalize(T + n * 0.1), hh);
			float t2 = dot(normalize(T - n * 0.2), hh);
			float s1 = pow(sqrt(max(0.0, 1.0 - t1 * t1)), 90.0);
			float s2 = pow(sqrt(max(0.0, 1.0 - t2 * t2)), 30.0);
			float lit = clamp(dot(n, K) * 0.7 + 0.3, 0.0, 1.0) * ao * uLamps[2].w;
			// (Coiled hair: its sheen in little glints, not one band.)
			float glint = mix(1.0, 0.55, uCoil) * (1.0 - 0.5 * uMass);
			// (On the near side of each curl, as lit in its picture.)
			float on = smoothstep(0.32, 0.62, t.r) * (1.0 + 0.6 * ridge);
			c += (vec3(s1) * 0.14 + sqrt(uHair) * s2 * 0.32) * lit * glint * on * lies;
		}
	} else {
		c *= mix(0.6, 1.0, ao);
	}
	oCol = vec4(clamp(c, 0.0, 1.0) * uTint, a);
}`;

const UNIT = 0;
export type CardsGl = {
	prog: () => Prog | null | undefined;
	// (Each head's own of what his cards are drawn by, a block each - see
	// CARD_OWN: once its program is made.)
	own?: OwnRows;
	// Each cut's picture of locks (undefined while it loads; null if not
	// had).
	tex: Map<string, WebGLTexture | null | undefined>;
	share: boolean;
};
// (What is each head's own of what his cards are drawn by: see heads3d.ts
// HEAD_OWN.)
const CARD_OWN = [
	"uAt",
	"uMid",
	"uTurn",
	"uShift",
	"uCrown",
	"uSee",
	"uLamps",
	"uHair",
	"uCoil",
	"uThin",
	"uFlat",
	"uCombed",
	"uWave",
	"uMass",
] as const;
const CARD_BINDING = 3;
const NONE = [0, 0, 0, 0] as const;
const CARD_BLOCK = ownBlock("Cards", CARD_OWN, [VERT, FRAG]);
export const cardsOnto = (gl: WebGL2RenderingContext): CardsGl => ({
	prog: compileSoon(gl, CARD_BLOCK.srcs[0]!, CARD_BLOCK.srcs[1]!, CARD_LOCS),
	tex: new Map(),
	share: (gl.getParameter(gl.SAMPLES) as number) > 1,
});
// (Its picture of locks: each of its sizes its own file, made so as much of
// each is hair as of the biggest - see tools/hair/pack.py.)
const LEVELS = 6;
const texOf = (
	gl: WebGL2RenderingContext,
	c: CardsGl,
	// (Its picture, as named - see hairCards.ts cardsAtlas.)
	id: string,
	// (Its finest size left out: for a head made small - see headGeo.ts
	// HEAD_SMALL.)
	small: boolean,
) => {
	const key = small ? `${id} small` : id;
	if (c.tex.has(key)) {
		return c.tex.get(key);
	}
	c.tex.set(key, undefined);
	const from = small ? 1 : 0;
	void (async () => {
		try {
			const maps = await Promise.all(
				Array.from({ length: LEVELS - from }, async (_, k) => {
					const r = await fetch(atlasUrl(id, k + from));
					if (!r.ok) {
						throw new Error(r.statusText);
					}
					return createImageBitmap(await r.blob(), {
						premultiplyAlpha: "none",
						colorSpaceConversion: "none",
					});
				}),
			);
			const tex = gl.createTexture();
			gl.activeTexture(gl.TEXTURE0 + UNIT);
			gl.bindTexture(gl.TEXTURE_2D, tex);
			gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
			gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
			maps.forEach((m, k) => {
				gl.texImage2D(gl.TEXTURE_2D, k, gl.RGBA8, gl.RGBA, gl.UNSIGNED_BYTE, m);
				m.close();
			});
			gl.pixelStorei(
				gl.UNPACK_COLORSPACE_CONVERSION_WEBGL,
				gl.BROWSER_DEFAULT_WEBGL,
			);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAX_LEVEL, LEVELS - 1 - from);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_MIN_FILTER,
				gl.LINEAR_MIPMAP_LINEAR,
			);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
			gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
			c.tex.set(key, tex);
		} catch {
			c.tex.set(key, null);
		}
	})();
	return undefined;
};

// HIS HAIR'S CARDS, each of its meshes (see hairCards.ts): their points'
// numbers where the shader takes them (CARD_LOCS, in order).
export const cardsVaos = (gl: WebGL2RenderingContext, cards: HairCards) =>
	cards.lods.map((l) => cardsVao(gl, l));
export const cardsVao = (
	gl: WebGL2RenderingContext,
	l: HairCards["lods"][number],
) => {
	const vao = gl.createVertexArray();
	gl.bindVertexArray(vao);
	const pts = gl.createBuffer();
	gl.bindBuffer(gl.ARRAY_BUFFER, pts);
	gl.bufferData(gl.ARRAY_BUFFER, l.points, gl.STATIC_DRAW);
	// (As hairCards.ts CARD_POINT packs them, in CARD_LOCS's order.)
	(
		[
			[3, gl.FLOAT, false, 0],
			[4, gl.INT_2_10_10_10_REV, true, 12],
			[4, gl.INT_2_10_10_10_REV, true, 16],
			[4, gl.INT_2_10_10_10_REV, true, 20],
			[4, gl.SHORT, true, 24],
		] as const
	).forEach(([size, type, norm, at], loc) => {
		gl.enableVertexAttribArray(loc);
		gl.vertexAttribPointer(loc, size, type, norm, CARD_POINT, at);
	});
	const idx = gl.createBuffer();
	gl.bindBuffer(gl.ELEMENT_ARRAY_BUFFER, idx);
	gl.bufferData(gl.ELEMENT_ARRAY_BUFFER, l.idx, gl.STATIC_DRAW);
	gl.bindVertexArray(null);
	return { vao, n: l.idx.length, bufs: [pts, idx] };
};

// WHETHER A CUT'S CARDS CAN BE DRAWN - its picture asked for, if not yet; or
// never will be (not had): nothing to wait for. (Till then his head has no
// hair on it: see heads3d.ts headsDeepDraw.)
export const cardsReady = (
	gl: WebGL2RenderingContext,
	c: CardsGl,
	id: string,
	small: boolean,
): boolean => {
	const tex = texOf(gl, c, cardsAtlas(id).name, small);
	return tex !== undefined && c.prog() !== undefined;
};

// A head's cards to draw: the head, its hair, the mesh of them for the size
// he is.
export type CardsDrawn = {
	head: HeadDrawn;
	id: string;
	color: readonly [number, number, number];
	coil: number;
	vao: WebGLVertexArrayObject;
	n: number;
};
export const cardsDraw = (
	gl: WebGL2RenderingContext,
	c: CardsGl,
	all: readonly CardsDrawn[],
	view: Float32Array,
	tint: readonly number[],
	real: boolean,
) => {
	const prog = c.prog();
	if (!prog || all.length === 0) {
		return;
	}
	const { u } = prog;
	gl.useProgram(prog.p);
	gl.uniformMatrix4fv(u("uView"), false, view);
	gl.uniform3f(u("uTint"), tint[0]!, tint[1]!, tint[2]!);
	gl.uniform1i(u("uReal"), real ? 1 : 0);
	gl.uniform1i(u("uCards"), UNIT);
	gl.uniform1i(u("uShare"), c.share ? 1 : 0);
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	const culled = gl.isEnabled(gl.CULL_FACE);
	gl.disable(gl.CULL_FACE);
	if (c.share) {
		gl.enable(gl.SAMPLE_ALPHA_TO_COVERAGE);
	}
	c.own ??= ownRows(gl, prog.p, CARD_BLOCK.block, CARD_BINDING);
	const { own } = c;
	if (!own) {
		return;
	}
	// (Each one's own into his block, all to the card in one go; then each
	// drawn, with his cut's picture.)
	const draws: { tex: WebGLTexture; vao: WebGLVertexArrayObject; n: number }[] =
		[];
	for (const d of all) {
		const atlas = cardsAtlas(d.id);
		const combed = cardsCombed(d.id);
		const tex = texOf(gl, c, atlas.name, d.head.deep.first !== undefined);
		if (!tex || d.n === 0) {
			continue;
		}
		const k = draws.length;
		const { at, pose, see } = d.head;
		ownPut(own, k, "uAt", at);
		ownPut(own, k, "uMid", pose.subarray(0, 3), 3);
		ownPut(own, k, "uTurn", pose.subarray(3, 12), 3);
		ownPut(own, k, "uSee", see, 3);
		ownPut(own, k, "uLamps", d.head.lit);
		ownPut(
			own,
			k,
			"uHair",
			[d.color[0] / 255, d.color[1] / 255, d.color[2] / 255],
			3,
		);
		ownOne(own, k, "uCoil", d.coil);
		ownOne(own, k, "uShift", atlas.both && d.coil > 0.5 ? 0.5 : 0);
		ownPut(own, k, "uCrown", atlas.both ? CROWN : NONE);
		ownOne(own, k, "uThin", cardsThin(d.id) ? 1 : 0);
		ownOne(own, k, "uFlat", atlas.both || combed ? 1 : 0);
		ownOne(own, k, "uMass", CARD_FILES[d.id]?.mass ?? 0);
		ownOne(own, k, "uCombed", combed ? 1 : 0);
		ownPut(own, k, "uWave", CARD_FILES[d.id]?.waves ?? NONE);
		draws.push({ tex, vao: d.vao, n: d.n });
	}
	ownSend(gl, own, draws.length);
	gl.useProgram(prog.p);
	gl.activeTexture(gl.TEXTURE0 + UNIT);
	let bound: WebGLTexture | undefined;
	for (const [k, d] of draws.entries()) {
		if (d.tex !== bound) {
			gl.bindTexture(gl.TEXTURE_2D, d.tex);
			bound = d.tex;
		}
		ownBind(gl, own, k);
		gl.bindVertexArray(d.vao);
		gl.drawElements(gl.TRIANGLES, d.n, gl.UNSIGNED_SHORT, 0);
	}
	gl.bindVertexArray(null);
	if (c.share) {
		gl.disable(gl.SAMPLE_ALPHA_TO_COVERAGE);
	}
	if (culled) {
		gl.enable(gl.CULL_FACE);
	}
};
