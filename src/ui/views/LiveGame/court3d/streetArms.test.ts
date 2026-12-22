import { expect, test } from "vitest";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { kitsFor, type Look } from "./figure.ts";
import { loadMesh, MESH_BONES, meshData, skinned } from "./meshBody.ts";
import { type AnimName, bodyOf } from "./poses.ts";
import { build, meshRig, MESH_KEEPS } from "./sculpt.ts";

// HIS FOREARMS CLEAR OF A LOOSE T-SHIRT, whatever is held up in both his
// hands (see inHands.ts) and however big he is: how much of them has the
// shirt's body in front of it, looked at from in front. (On his phone, sat:
// 69 percent, and of a big man's 99, till 2026-12-22 - his elbows in at his
// sides, his hands in at his belly.)
const HOLDING: AnimName[] = ["planePhone", "planeCards", "standPhone"];
const BUILDS = [
	[75, 180],
	[78, 215],
	[83, 285],
] as const;
const MOST = 0.03;

test("forearms clear of a loose shirt", async () => {
	await loadMesh();
	const m = meshData()!;
	const street = m.street!;
	const from = m.streetFrom;
	const heldBy = (i: number, bones: RegExp) => {
		let w = 0;
		for (let k = m.start[i]!; k < m.start[i]! + m.counts[i]!; k++) {
			if (bones.test(MESH_BONES[m.bone[k]!]!)) {
				w += m.weight[k]!;
			}
		}
		return w;
	};
	const fore: number[] = [];
	for (let i = 0; i < m.nBare; i += 2) {
		if (heldBy(i, /^fore/) > 0.9) {
			fore.push(i);
		}
	}
	// (The shirt's body, not its sleeves.)
	const [first, count] = street.ranges.tee.faces;
	const shirt: number[] = [];
	for (let k = first * 3; k < (first + count) * 3; k += 3) {
		const f = [0, 1, 2].map((j) => street.tris[k + j]! + from);
		if (f.every((i) => heldBy(i, /^(upper|fore)/) < 0.5)) {
			shirt.push(...f);
		}
	}
	expect(fore.length).toBeGreaterThan(50);
	expect(shirt.length).toBeGreaterThan(1000);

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
	const P = new Float32Array(m.n * 3);
	// Whether a face of the shirt is in front of point i (he looks along x).
	const covered = (i: number) => {
		const [x, y, z] = [P[i * 3]!, P[i * 3 + 1]!, P[i * 3 + 2]!];
		for (let k = 0; k < shirt.length; k += 3) {
			const [a, b, c] = [shirt[k]! * 3, shirt[k + 1]! * 3, shirt[k + 2]! * 3];
			const by = P[b + 1]! - P[a + 1]!;
			const bz = P[b + 2]! - P[a + 2]!;
			const cy = P[c + 1]! - P[a + 1]!;
			const cz = P[c + 2]! - P[a + 2]!;
			const d = by * cz - cy * bz;
			if (Math.abs(d) < 1e-12) {
				continue;
			}
			const py = y - P[a + 1]!;
			const pz = z - P[a + 2]!;
			const u = (py * cz - cy * pz) / d;
			const v = (by * pz - py * bz) / d;
			if (
				u >= 0 &&
				v >= 0 &&
				u + v <= 1 &&
				P[a]! + u * (P[b]! - P[a]!) + v * (P[c]! - P[a]!) > x
			) {
				return true;
			}
		}
		return false;
	};
	for (const [hgt, weight] of BUILDS) {
		const body = bodyOf(hgt, weight);
		for (const anim of HOLDING) {
			const st = {
				pid: 1,
				team: 0,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw: 0,
				anim,
				phase: 0,
				mirror: false,
				moving: false,
				holding: false,
			} as unknown as PlayerState;
			const b = build(cam, st, body, look, 1, 0, 0, true, MESH_KEEPS);
			skinned(
				meshRig(b, st, body).posed,
				body.H,
				P,
				undefined,
				undefined,
				undefined,
				true,
				undefined,
				undefined,
				true,
				m.n,
			);
			const share = fore.filter(covered).length / fore.length;
			expect(share, `${anim}, ${hgt} in, ${weight} lb`).toBeLessThan(MOST);
		}
	}
});
