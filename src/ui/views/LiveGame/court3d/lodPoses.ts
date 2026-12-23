import { LOD_POSES } from "./lodPoses.data.ts";
import {
	GARB,
	garbOf,
	inOwnCloth,
	type Mesh,
	MESH_BONES,
	type Posed,
	skinned,
	unpack,
} from "./meshBody.ts";

// WHAT A MAN'S COARSER BODIES ARE MADE BY (see gpu/lod.ts SeenAs, gpu/men.ts
// coarserWith): how he is in a game - a dozen poses - and how much of each
// face of him anybody sees in them, from all round at a broadcast's height.
// Made by how he stands at rest alone, his limbs came out a tenth too thin
// once he ran, and a tenth of his faces were his thighs up inside his shorts.
// (Where they are made to be kept only - see gpu/keptLods.ts: none of this is
// the game's.)
const PER = 9;
const poses = (() => {
	const all = unpack(LOD_POSES, (x) => new Int16Array(x));
	const B = MESH_BONES.length;
	const at = (o: number) => ({
		f: all[o]! / 16384,
		s: all[o + 1]! / 16384,
		u: all[o + 2]! / 16384,
	});
	return Array.from({ length: all.length / PER / B }, (_, p) =>
		Array.from({ length: B }, (_, b): Posed => {
			const o = (p * B + b) * PER;
			const a = at(o + 3);
			const f = at(o + 6);
			const s = {
				f: a.s * f.u - a.u * f.s,
				s: a.u * f.f - a.f * f.u,
				u: a.f * f.s - a.s * f.f,
			};
			return { fr: { h: at(o), a, f, s }, ax: 1, rad: 1 };
		}),
	);
})();

// (Seen from so many ways round, at each of these heights, in every so many
// of the poses, him so many pixels tall.)
const ROUND = 8;
const HEIGHTS = [0.22, 0.5];
const EVERY = 2;
const TALL = 220;
// (No face counts for less than this, seen or not: him another way than any
// of these.)
const LEAST = 0.05;
// (His skin and the thighs of his shorts' insides, so far behind what is over
// them - heights: the card has them so too. See gpu/men.ts CLOTH_UNDER.)
const UNDER = { skin: 0.012, thigh: 0.02 };

// How many pixels of each face are seen in one pose.
const seenIn = (
	m: Mesh,
	at: Float32Array,
	tris: Uint32Array,
	wear: number,
	count: Float64Array,
) => {
	const W = Math.ceil(TALL * 1.3);
	const H = Math.ceil(TALL * 1.25);
	const near = new Float32Array(W * H);
	const who = new Int32Array(W * H);
	const T = tris.length / 3;
	const px = new Float32Array(m.n * 3);
	const under = Float32Array.from({ length: T }, (_, t) => {
		const i = tris[t * 3]!;
		return wear === 0
			? 0
			: i < m.nBare
				? UNDER.skin
				: garbOf(m, i) === GARB.thigh
					? UNDER.thigh
					: 0;
	});
	for (const up of HEIGHTS) {
		for (let r = 0; r < ROUND; r++) {
			const a = (r / ROUND) * Math.PI * 2 + up;
			const [ca, sa, cu, su] = [
				Math.cos(a),
				Math.sin(a),
				Math.cos(up),
				Math.sin(up),
			];
			for (let i = 0; i < m.n; i++) {
				const f = at[i * 3]!;
				const s = at[i * 3 + 1]!;
				const u = at[i * 3 + 2]! - 0.5;
				const out = f * ca + s * sa;
				px[i * 3] = W / 2 + (s * ca - f * sa) * TALL;
				px[i * 3 + 1] = H / 2 + (out * su - u * cu) * TALL;
				px[i * 3 + 2] = out * cu + u * su;
			}
			near.fill(-Infinity);
			who.fill(-1);
			for (let t = 0; t < T; t++) {
				const [i, j, k] = [
					tris[t * 3]! * 3,
					tris[t * 3 + 1]! * 3,
					tris[t * 3 + 2]! * 3,
				];
				const [x0, y0, x1, y1, x2, y2] = [
					px[i]!,
					px[i + 1]!,
					px[j]!,
					px[j + 1]!,
					px[k]!,
					px[k + 1]!,
				];
				const all = (x1 - x0) * (y2 - y0) - (x2 - x0) * (y1 - y0);
				if (Math.abs(all) < 1e-9) {
					continue;
				}
				const left = Math.max(0, Math.ceil(Math.min(x0, x1, x2) - 0.5));
				const right = Math.min(W - 1, Math.max(x0, x1, x2) - 0.5);
				const top = Math.max(0, Math.ceil(Math.min(y0, y1, y2) - 0.5));
				const low = Math.min(H - 1, Math.max(y0, y1, y2) - 0.5);
				for (let y = top; y <= low; y++) {
					for (let x = left; x <= right; x++) {
						const dx = x + 0.5 - x0;
						const dy = y + 0.5 - y0;
						const w1 = (dx * (y2 - y0) - (x2 - x0) * dy) / all;
						const w2 = ((x1 - x0) * dy - dx * (y1 - y0)) / all;
						const w0 = 1 - w1 - w2;
						if (w0 < 0 || w1 < 0 || w2 < 0) {
							continue;
						}
						const d =
							w0 * px[i + 2]! + w1 * px[j + 2]! + w2 * px[k + 2]! - under[t]!;
						const o = y * W + x;
						if (d > near[o]!) {
							near[o] = d;
							who[o] = t;
						}
					}
				}
			}
			for (const t of who) {
				if (t >= 0) {
					count[t]! += 1;
				}
			}
		}
	}
};

// How he is held in each pose, and how much is seen of each of his faces (0 -
// 1: half of what a face with nothing in front of it shows, or more).
export const posedAs = (m: Mesh, wear: number, tris: Uint32Array) => {
	const held = poses.map((bones) => {
		const at = new Float32Array(m.n * 3);
		skinned(
			bones,
			1,
			at,
			undefined,
			undefined,
			1,
			true,
			"mid",
			undefined,
			inOwnCloth(wear),
		);
		const starts = new Float32Array(MESH_BONES.length * 12);
		for (const [b, { fr }] of bones.entries()) {
			starts.set([fr.h.f, fr.h.s, fr.h.u], b * 12);
		}
		return { at, bones: starts };
	});
	const T = tris.length / 3;
	const count = new Float64Array(T);
	// (How big each face is, over the same poses: heights squared.)
	const size = new Float64Array(T);
	for (const [k, { at }] of held.entries()) {
		if (k % EVERY > 0) {
			continue;
		}
		seenIn(m, at, tris, wear, count);
		for (let t = 0; t < T; t++) {
			const [a, b, c] = [0, 1, 2].map((e) => tris[t * 3 + e]! * 3) as [
				number,
				number,
				number,
			];
			const u = [0, 1, 2].map((e) => at[b + e]! - at[a + e]!);
			const v = [0, 1, 2].map((e) => at[c + e]! - at[a + e]!);
			size[t]! +=
				Math.hypot(
					u[1]! * v[2]! - u[2]! * v[1]!,
					u[2]! * v[0]! - u[0]! * v[2]!,
					u[0]! * v[1]! - u[1]! * v[0]!,
				) / 2;
		}
	}
	// (Taken together round each point: a face alone is a pixel or two. And a
	// face open all round shows a quarter of its size, one way with another.)
	const round = new Float64Array(m.n * 2);
	for (let t = 0; t < T; t++) {
		for (let c = 0; c < 3; c++) {
			const i = tris[t * 3 + c]! * 2;
			round[i]! += count[t]!;
			round[i + 1]! += size[t]!;
		}
	}
	const open = (ROUND * HEIGHTS.length * TALL * TALL) / 4;
	const seen = Float32Array.from({ length: T }, (_, t) => {
		let c = 0;
		let s = 0;
		for (let e = 0; e < 3; e++) {
			c += round[tris[t * 3 + e]! * 2]!;
			s += round[tris[t * 3 + e]! * 2 + 1]!;
		}
		return Math.max(LEAST, Math.min(1, c / (s * open * 0.5 + 1e-9)));
	});
	return { poses: held, seen };
};
