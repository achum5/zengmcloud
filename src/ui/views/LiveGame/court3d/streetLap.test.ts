import { beforeAll, describe, expect, test } from "vitest";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { kitsFor, type Look } from "./figure.ts";
import { loadMesh, meshData, skinned, type Mesh } from "./meshBody.ts";
import { bodyOf } from "./poses.ts";
import { build, meshRig, MESH_KEEPS } from "./sculpt.ts";
import {
	LAP_UNDER,
	STREET_BOTTOMS,
	STREET_KIT_TOPS,
	STREET_TOPS,
} from "./streetWear.ts";

// A PLAYER'S STREET CLOTHES SAT DOWN (see streetWear.ts, and
// tools/court3d-body/streetwear.py cloth_hold): in every way a man sits on the
// bench, his bottom not come through his top. Each point of a bottom under
// its top as he stands, looked at as he sits: still under it (out along
// its way out, the top met), or out from under it (its hem gone up off it -
// as it may), or through it (the top's nearest point of its body, not its
// sleeves, just outside it - a ragged hem, the bottom showing through in
// bits). As made, before the top was put out over them, some 800 through
// of the first 9 outfits, as deep as 0.013 of his height; of all 27, 8 and
// 0.0044 now, the tops far closer to him than they were put then. (His back
// rounding over his lap as a man's does, some 250 a little through where his
// hips fold: so his bottom is drawn as if under his top by so much - see
// LAP_UNDER. Through is what still shows, looked at from up to 60 degrees off
// the way the cloth faces there.)
const SEEN = LAP_UNDER.most * Math.cos(Math.PI / 3);

const SITTING = [
	"sit",
	"benchSlump",
	"benchLean",
	"benchKnees",
	"benchFold",
	"benchBack",
	"benchTalk",
	"benchClap",
	"benchDrink",
	"benchHead",
] as const;

let m: Mesh;
beforeAll(async () => {
	await loadMesh();
	m = meshData()!;
});

describe("street clothes sat down", () => {
	test("no bottom through its top", () => {
		const s = m.street!;
		const body = bodyOf();
		const H = body.H;
		const hip = body.hipH / H;
		const cam = makeCamera({ x: 47, width: 30, y: 24 }, 640, 360, MAIN_RIG);
		const look: Look = {
			kit: kitsFor(undefined, undefined)[0]!,
			skin: "#8d5524",
			hair: "#1f1612",
			jerseyNumber: "",
			name: "",
			lastName: "",
			wordmark: "",
		};
		const posed = (anim: string, phase: number) => {
			const st = {
				pid: 1,
				team: 0,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw: 0,
				anim,
				phase,
				mirror: false,
				moving: false,
				holding: false,
			} as unknown as PlayerState;
			const b = build(cam, st, body, look, 1, 0, 0, true, MESH_KEEPS);
			const out = new Float32Array(m.n * 3);
			skinned(
				meshRig(b, st, body).posed,
				H,
				out,
				undefined,
				undefined,
				undefined,
				true,
				undefined,
				undefined,
				true,
				m.n,
			);
			return out;
		};
		const from = m.streetFrom;
		// (Where each point's weights start in the street file's.)
		const start = new Uint32Array(s.n + 1);
		for (let i = 0; i < s.n; i++) {
			start[i + 1] = start[i]! + s.counts[i]!;
		}
		const pointsOf = (g: (typeof s.garments)[number]) => {
			const [a, n] = s.ranges[g].points;
			return Array.from({ length: n }, (_, i) => from + a + i);
		};
		const facesOf = (g: (typeof s.garments)[number]) => {
			const [a, c] = s.ranges[g].faces;
			return Array.from(s.tris.subarray(a * 3, (a + c) * 3), (v) => v + from);
		};
		const ways = (P: Float32Array, T: number[]) => {
			const N = new Float32Array(P.length);
			for (let k = 0; k < T.length; k += 3) {
				const [a, b, c] = [T[k]! * 3, T[k + 1]! * 3, T[k + 2]! * 3];
				const u = [P[b]! - P[a]!, P[b + 1]! - P[a + 1]!, P[b + 2]! - P[a + 2]!];
				const v = [P[c]! - P[a]!, P[c + 1]! - P[a + 1]!, P[c + 2]! - P[a + 2]!];
				const n = [
					u[1]! * v[2]! - u[2]! * v[1]!,
					u[2]! * v[0]! - u[0]! * v[2]!,
					u[0]! * v[1]! - u[1]! * v[0]!,
				];
				for (const p of [a, b, c]) {
					for (let j = 0; j < 3; j++) {
						N[p + j]! += n[j]!;
					}
				}
			}
			for (let i = 0; i < N.length; i += 3) {
				const l = Math.hypot(N[i]!, N[i + 1]!, N[i + 2]!) || 1;
				for (let j = 0; j < 3; j++) {
					N[i + j]! /= l;
				}
			}
			return N;
		};
		// How far out along `d` from point q of P one of T is met (Infinity:
		// none).
		const met = (P: Float32Array, T: number[], q: number, d: Float32Array) => {
			const o = [P[q * 3]!, P[q * 3 + 1]!, P[q * 3 + 2]!];
			const w = [d[q * 3]!, d[q * 3 + 1]!, d[q * 3 + 2]!];
			let best = Infinity;
			for (let k = 0; k < T.length; k += 3) {
				const [a, b, c] = [T[k]! * 3, T[k + 1]! * 3, T[k + 2]! * 3];
				const e1 = [
					P[b]! - P[a]!,
					P[b + 1]! - P[a + 1]!,
					P[b + 2]! - P[a + 2]!,
				];
				const e2 = [
					P[c]! - P[a]!,
					P[c + 1]! - P[a + 1]!,
					P[c + 2]! - P[a + 2]!,
				];
				const p = [
					w[1]! * e2[2]! - w[2]! * e2[1]!,
					w[2]! * e2[0]! - w[0]! * e2[2]!,
					w[0]! * e2[1]! - w[1]! * e2[0]!,
				];
				const det = e1[0]! * p[0]! + e1[1]! * p[1]! + e1[2]! * p[2]!;
				if (Math.abs(det) < 1e-12) {
					continue;
				}
				const t0 = [o[0]! - P[a]!, o[1]! - P[a + 1]!, o[2]! - P[a + 2]!];
				const u = (t0[0]! * p[0]! + t0[1]! * p[1]! + t0[2]! * p[2]!) / det;
				if (u < 0 || u > 1) {
					continue;
				}
				const qq = [
					t0[1]! * e1[2]! - t0[2]! * e1[1]!,
					t0[2]! * e1[0]! - t0[0]! * e1[2]!,
					t0[0]! * e1[1]! - t0[1]! * e1[0]!,
				];
				const v = (w[0]! * qq[0]! + w[1]! * qq[1]! + w[2]! * qq[2]!) / det;
				if (v < 0 || u + v > 1) {
					continue;
				}
				const t = (e2[0]! * qq[0]! + e2[1]! * qq[1]! + e2[2]! * qq[2]!) / det;
				if (t > 0 && t < best) {
					best = t;
				}
			}
			return best;
		};
		// How far in from its open edges T is at its nearest place to point q
		// of P (heights), looked for over each face near it.
		const hemBy = (P: Float32Array, T: number[], q: number) => {
			const near = (p: number) =>
				Math.hypot(
					P[p * 3]! - P[q * 3]!,
					P[p * 3 + 1]! - P[q * 3 + 1]!,
					P[p * 3 + 2]! - P[q * 3 + 2]!,
				) <
				0.08 * H;
			const hem = (p: number) => s.face[(p - from) * 4 + 2]! / 1e5;
			const N = 24;
			let best = Infinity;
			let at = 0;
			for (let k = 0; k < T.length; k += 3) {
				const [a, b, c] = [T[k]!, T[k + 1]!, T[k + 2]!];
				if (!near(a)) {
					continue;
				}
				for (let i = 0; i <= N; i++) {
					for (let j = 0; i + j <= N; j++) {
						const [u, v] = [i / N, j / N];
						const w = 1 - u - v;
						let d = 0;
						for (let n = 0; n < 3; n++) {
							d +=
								(P[a * 3 + n]! * u +
									P[b * 3 + n]! * v +
									P[c * 3 + n]! * w -
									P[q * 3 + n]!) **
								2;
						}
						if (d < best) {
							best = d;
							at = hem(a) * u + hem(b) * v + hem(c) * w;
						}
					}
				}
			}
			return at;
		};
		// Whether point q of P is out of the tube of T round him: a level
		// ray from it out each of 8 ways crosses it an even number of times
		// (none, or in and out of a fold) most ways. (The top's nearest
		// point can be on a fold of it facing in - over the human body, its
		// hung cloth in folds round his waist: 65 of 66 points so "through"
		// were under it, 2026-12-16.)
		const outOf = (P: Float32Array, T: number[], q: number) => {
			let even = 0;
			for (let k = 0; k < 8; k++) {
				const w = [Math.cos((k * Math.PI) / 4), Math.sin((k * Math.PI) / 4), 0];
				const o = [P[q * 3]!, P[q * 3 + 1]!, P[q * 3 + 2]!];
				let n = 0;
				for (let j = 0; j < T.length; j += 3) {
					const [a, b, c] = [T[j]! * 3, T[j + 1]! * 3, T[j + 2]! * 3];
					const e1 = [
						P[b]! - P[a]!,
						P[b + 1]! - P[a + 1]!,
						P[b + 2]! - P[a + 2]!,
					];
					const e2 = [
						P[c]! - P[a]!,
						P[c + 1]! - P[a + 1]!,
						P[c + 2]! - P[a + 2]!,
					];
					const p = [
						w[1]! * e2[2]! - w[2]! * e2[1]!,
						w[2]! * e2[0]! - w[0]! * e2[2]!,
						w[0]! * e2[1]! - w[1]! * e2[0]!,
					];
					const det = e1[0]! * p[0]! + e1[1]! * p[1]! + e1[2]! * p[2]!;
					if (Math.abs(det) < 1e-12) {
						continue;
					}
					const t0 = [o[0]! - P[a]!, o[1]! - P[a + 1]!, o[2]! - P[a + 2]!];
					const u = (t0[0]! * p[0]! + t0[1]! * p[1]! + t0[2]! * p[2]!) / det;
					if (u < 0 || u > 1) {
						continue;
					}
					const qq = [
						t0[1]! * e1[2]! - t0[2]! * e1[1]!,
						t0[2]! * e1[0]! - t0[0]! * e1[2]!,
						t0[0]! * e1[1]! - t0[1]! * e1[0]!,
					];
					const v = (w[0]! * qq[0]! + w[1]! * qq[1]! + w[2]! * qq[2]!) / det;
					if (v < 0 || u + v > 1) {
						continue;
					}
					if ((e2[0]! * qq[0]! + e2[1]! * qq[1]! + e2[2]! * qq[2]!) / det > 0) {
						n += 1;
					}
				}
				even += n % 2 === 0 ? 1 : 0;
			}
			return even > 4;
		};
		const standing = posed("easy", 0);
		// (Nor any top stood off him: at his hips, no more across and front to
		// back together than the roomiest bottom and a layer or two of cloth
		// all round - not a fifth to a third more, every man in his street clothes
		// far wider than he is: 0.439 of his height for a T-shirt, 0.470 a
		// jean jacket, over trousers of 0.362, now 0.405:
		// 2026-12-22.)
		const roundHips = (g: (typeof s.garments)[number]) => {
			const at = pointsOf(g).filter((p) => {
				const b = s.bone[start[p - from]!]!;
				const u = standing[p * 3 + 2]! / H - hip;
				return (b < 9 || b > 16) && u > 0.02 && u < 0.06;
			});
			const across = [0, 1].map((j) => {
				const x = at.map((p) => standing[p * 3 + j]!);
				return Math.max(...x) - Math.min(...x);
			});
			return (across[0]! + across[1]!) / H;
		};
		const roomiest = Math.max(...STREET_BOTTOMS.map(roundHips));
		for (const top of STREET_TOPS) {
			if (!STREET_KIT_TOPS.includes(top)) {
				expect(roundHips(top) - roomiest, top).toBeLessThan(0.065);
			}
		}
		const sat = SITTING.flatMap((a) => [posed(a, 0), posed(a, 0.5)]);
		let through = 0;
		let deepest = 0;
		let looked = 0;
		for (const top of STREET_TOPS) {
			if (STREET_KIT_TOPS.includes(top)) {
				// (Worn over his uniform's shorts, never these.)
				continue;
			}
			for (const bottom of STREET_BOTTOMS) {
				// (Its body, not its sleeves: the points held most by his
				// trunk.)
				const TP = pointsOf(top).filter((p) => {
					const b = s.bone[start[p - from]!]!;
					return b < 9 || b > 16;
				});
				const TT = facesOf(top);
				const BT = facesOf(bottom);
				const up = ways(standing, BT);
				const under = pointsOf(bottom).filter((q) => {
					const u = standing[q * 3 + 2]! / H;
					// (From under his seat to his waist, as high as his legs have it.)
					return (
						u > 0.93 * hip &&
						u < 0.07 + hip &&
						met(standing, TT, q, up) < 0.08 * H
					);
				});
				for (const P of sat) {
					const out = ways(P, BT);
					const topOut = ways(P, TT);
					for (const q of under) {
						looked += 1;
						if (met(P, TT, q, out) < 0.08 * H) {
							continue;
						}
						let best = Infinity;
						let at = -1;
						for (const p of TP) {
							const d =
								(P[p * 3]! - P[q * 3]!) ** 2 +
								(P[p * 3 + 1]! - P[q * 3 + 1]!) ** 2 +
								(P[p * 3 + 2]! - P[q * 3 + 2]!) ** 2;
							if (d < best) {
								best = d;
								at = p;
							}
						}
						let past = 0;
						for (let j = 0; j < 3; j++) {
							past += (P[q * 3 + j]! - P[at * 3 + j]!) * topOut[at * 3 + j]!;
						}
						// (Its nearest of the top not at its hem: the hem gone up
						// off it is not through it.)
						// (Nearest on its cloth, not just of its points: far
						// apart along a hem, the nearest one can be up in off it.)
						const fromHem = hemBy(P, TT, q);
						if (
							Math.sqrt(best) < 0.03 * H &&
							past > SEEN * H &&
							fromHem > 0.012 &&
							outOf(P, TT, q)
						) {
							through += 1;
							deepest = Math.max(deepest, past / H);
						}
					}
				}
			}
		}
		expect(looked).toBeGreaterThan(100000);
		expect(through).toBeLessThan(30);
		expect(deepest).toBeLessThan(LAP_UNDER.most * 0.85);
	}, 120_000);
});
