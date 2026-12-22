import { describe, expect, test } from "vitest";
import {
	type AnimName,
	ANIMS,
	type Body,
	bodyOf,
	type Limb,
	MESH_BUILD,
	pose,
	poseAt,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";
import {
	armOnBlade,
	bendsBy,
	newArm,
	type Piece,
	SPINE,
	trunkOf,
} from "./trunk.ts";

// HIS BACK AND HIS SHOULDERS, AS A MAN'S (see trunk.ts): in every picture of
// him, nothing the game has of him moved, and no part of him bent, turned or
// drawn out past what people's are.

const RAD = Math.PI / 180;
const body = bodyOf(undefined, undefined, MESH_BUILD);
const { H } = body;
const TORSO = body.torso;
const apart = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
const between = (a: V3, b: V3) =>
	Math.acos(Math.max(-1, Math.min(1, a.f * b.f + a.s * b.s + a.u * b.u))) / RAD;
const bentAt = ({ root, mid, end }: Limb) => {
	const a = apart(mid, root);
	const b = apart(end, mid);
	return between(
		{
			f: (mid.f - root.f) / a,
			s: (mid.s - root.s) / a,
			u: (mid.u - root.u) / a,
		},
		{ f: (end.f - mid.f) / b, s: (end.s - mid.s) / b, u: (end.u - mid.u) / b },
	);
};
const every = (see: (sk: Skeleton, at: string, b: Body) => void) => {
	for (const anim of Object.keys(ANIMS) as AnimName[]) {
		for (const phase of [0, 0.25, 0.5, 0.75, 1]) {
			see(skeleton(body, poseAt(anim, phase)), `${anim} ${phase}`, body);
		}
	}
};
const armOf = (sk: Skeleton, side: "L" | "R") => {
	const l = side === "L" ? sk.armL : sk.armR;
	const arm = armOnBlade(
		l,
		trunkOf(sk, TORSO),
		sk.chest,
		side === "L" ? 1 : -1,
		H,
		body.upper,
		body.fore,
		newArm(),
	);
	return { l, arm };
};

describe("his back", () => {
	test("bends before his hips do, less and less of it the further down he goes", () => {
		const by = [0, 30, 60, 90, 120].map(bendsBy);
		const each = by.slice(1).map((b, i) => b - by[i]!);
		for (let i = 1; i < each.length; i++) {
			expect(each[i]!).toBeLessThan(each[i - 1]!);
			expect(each[i]!).toBeGreaterThan(0);
		}
		expect(bendsBy(0)).toBeCloseTo(0);
		// (Leant back: no further than a back goes.)
		expect(bendsBy(-10)).toBeLessThan(0);
		expect(bendsBy(-90)).toBeGreaterThan(-25);
	});

	test("stood straight, it is as his body was made", () => {
		const t = trunkOf(skeleton(body, pose({})), TORSO);
		expect(Math.abs(t.bend) / RAD).toBeLessThan(5);
		expect(Math.abs(t.over) / RAD).toBeLessThan(1);
		expect(Math.abs(t.turn) / RAD).toBeLessThan(1);
		expect(t.long).toBeGreaterThan(0.98);
		expect(t.long).toBeLessThan(1.02);
	});

	test("sat down it is rounded, his pelvis rolled back under him", () => {
		const t = trunkOf(skeleton(body, poseAt("sit", 0)), TORSO);
		expect(t.bend / RAD).toBeGreaterThan(20);
		// (Behind the line of his back, at its foot; in front of it, at its top.)
		const ahead = (x: Piece) =>
			x.a.f * t.pelvis.f.f + x.a.s * t.pelvis.f.s + x.a.u * t.pelvis.f.u;
		const line =
			t.line.f * t.pelvis.f.f +
			t.line.s * t.pelvis.f.s +
			t.line.u * t.pelvis.f.u;
		expect(line).toBeGreaterThan(0.1);
		expect(ahead(t.chest)).toBeGreaterThan(line);
	});

	test("in every picture of him, from his hips to his neck where they are, no more than a back does", () => {
		every((sk, at) => {
			const t = trunkOf(sk, TORSO);
			expect(apart(t.pelvis.h, sk.pelvis), at).toBeLessThan(1e-9);
			expect(apart(t.chest.h, sk.chest), at).toBeLessThan(1e-9);
			// (Lumbar 60 and thoracic 35 bent forward, at the most.)
			expect(t.bend / RAD, at).toBeLessThan(60);
			expect(t.bend / RAD, at).toBeGreaterThan(-25);
			expect(Math.abs(t.over) / RAD, at).toBeLessThan(35);
			// (His ribs on his pelvis: 40 of his ribs' own, 15 his lower back's.)
			expect(Math.abs(t.turn) / RAD, at).toBeLessThan(55);
			// (No kink in it: each piece of it on from the last.)
			const up = [t.pelvis, ...t.spine, t.chest];
			for (let i = 1; i < up.length; i++) {
				expect(between(up[i]!.a, up[i - 1]!.a), at).toBeLessThan(28);
				expect(apart(up[i]!.h, up[i - 1]!.h), at).toBeLessThan(TORSO * 0.36);
			}
			expect(up.length).toBe(SPINE.length + 2);
		});
	});
});

describe("his shoulders", () => {
	test("come up as his arm does, and nothing else of him", () => {
		const risen = (anim: AnimName, phase: number, side: "L" | "R") => {
			const { l, arm } = armOf(skeleton(body, poseAt(anim, phase)), side);
			return (arm.root.u - l.root.u) / H;
		};
		// (Overhead, some 6 to 9 cm of a tall man's; hanging, not at all.)
		expect(risen("cheer", 0.4, "R")).toBeGreaterThan(0.015);
		expect(risen("cheer", 0.4, "R")).toBeLessThan(0.05);
		expect(Math.abs(risen("easy", 0, "R"))).toBeLessThan(0.008);
	});

	test("in every picture of him his hand stays where it was, his arm as long as it is, his elbow bent as it was", () => {
		every((sk, at) => {
			for (const side of ["L", "R"] as const) {
				const { l, arm } = armOf(sk, side);
				expect(apart(arm.end, l.end), at).toBeLessThan(1e-9);
				expect(apart(arm.root, l.root) / H, at).toBeLessThan(0.075);
				const upper = apart(arm.root, arm.mid) / body.upper;
				const fore = apart(arm.mid, arm.end) / body.fore;
				expect(upper, at).toBeGreaterThan(0.94);
				expect(fore, at).toBeGreaterThan(0.94);
				expect(upper, at).toBeLessThan(1.2);
				expect(fore, at).toBeLessThan(1.2);
				expect(bentAt(arm) - bentAt(l), at).toBeLessThan(20);
			}
		});
	});
});
