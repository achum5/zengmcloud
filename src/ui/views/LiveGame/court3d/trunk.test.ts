import { describe, expect, test } from "vitest";
import {
	type AnimName,
	ANIMS,
	type Body,
	bodyOf,
	holdBall,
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
	test("turns his shoulders on his hips no further than one does", () => {
		for (const twist of [20, 45, 80, 120]) {
			const t = trunkOf(skeleton(body, pose({ twist })), TORSO);
			expect(t.turn / RAD).toBeGreaterThan(Math.min(twist, 40) - 5);
			expect(t.turn / RAD).toBeLessThan(Math.min(twist + 2, 50));
		}
	});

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

	test("told how his hips' line and his shoulders' lie, they lie so, his back an S between", () => {
		for (const hipTilt of [-13, 0, 9]) {
			for (const tilt of [-8, 0, 5]) {
				for (const sideBend of [-5, 0, 4]) {
					for (const twist of [-30, 0, 18]) {
						const at = `${hipTilt} ${tilt} ${sideBend} ${twist}`;
						const sk = skeleton(
							body,
							pose({ hipTilt, tilt, sideBend, twist, lean: 16, lines: 1 }),
						);
						const t = trunkOf(sk, TORSO);
						const lies = (s: V3, l: Limb, r: Limb) => {
							const n = apart(l.root, r.root);
							return between(s, {
								f: (l.root.f - r.root.f) / n,
								s: (l.root.s - r.root.s) / n,
								u: (l.root.u - r.root.u) / n,
							});
						};
						expect(lies(t.pelvis.s, sk.legL, sk.legR), at).toBeLessThan(0.1);
						expect(lies(t.chest.s, sk.armL, sk.armR), at).toBeLessThan(0.5);
						expect(apart(t.pelvis.h, sk.pelvis), at).toBeLessThan(1e-9);
						expect(apart(t.chest.h, sk.chest), at).toBeLessThan(1e-9);
						const up = [t.pelvis, ...t.spine, t.chest];
						for (let i = 1; i < up.length; i++) {
							expect(between(up[i]!.a, up[i - 1]!.a), at).toBeLessThan(28);
						}
						// (His neck's foot where his back's lean to the side has it,
						// however his ribs bend on it.)
						const plain = skeleton(
							body,
							pose({ hipTilt, tilt, twist, lean: 16 }),
						);
						expect(apart(sk.chest, plain.chest), at).toBeLessThan(1e-9);
					}
				}
			}
		}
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
		expect(risen("cheer", 0.4, "R")).toBeLessThan(0.07);
		expect(Math.abs(risen("easy", 0, "R"))).toBeLessThan(0.008);
	});

	test("are the ones he has with the ball in his hands", () => {
		for (const [twist, tilt] of [
			[0, 0],
			[30, 0],
			[-25, -12],
		] as const) {
			for (const anim of ["hold", "triple", "dribble"] as const) {
				const q = { ...poseAt(anim, 0), twist, tilt };
				const own = skeleton(body, q);
				const { sk, ball } = holdBall(body, q, "hold");
				expect(apart(sk.armR.root, own.armR.root), anim).toBeLessThan(1e-6);
				expect(apart(sk.armL.root, own.armL.root), anim).toBeLessThan(1e-6);
				for (const { root, mid, end } of [sk.armR, sk.armL]) {
					expect(apart(root, mid), anim).toBeCloseTo(body.upper, 3);
					expect(apart(mid, end), anim).toBeCloseTo(body.fore, 3);
					expect(apart(end, ball), anim).toBeLessThan(0.75);
				}
			}
		}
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

	test("hold his arms outside him", () => {
		// How far out of the oval of his trunk there a point of him is (1 at
		// its edge): only below his armpits.
		const outOf = (sk: Skeleton, p: V3) => {
			const t = trunkOf(sk, TORSO);
			const up = [t.pelvis, ...t.spine, t.chest];
			let out = 9;
			for (let i = 0; i < up.length - 2; i++) {
				for (let k = 0; k <= 1; k += 0.25) {
					const a = up[i]!;
					const b = up[i + 1]!;
					const df = p.f - a.h.f - (b.h.f - a.h.f) * k;
					const ds = p.s - a.h.s - (b.h.s - a.h.s) * k;
					const du = p.u - a.h.u - (b.h.u - a.h.u) * k;
					const along = (df * a.a.f + ds * a.a.s + du * a.a.u) / H;
					if (Math.abs(along) < 0.02) {
						const f = (df * a.f.f + ds * a.f.s + du * a.f.u) / H;
						const s = (df * a.s.f + ds * a.s.s + du * a.s.u) / H;
						out = Math.min(out, Math.hypot(f / 0.049, s / 0.079));
					}
				}
			}
			return out;
		};
		const bad: string[] = [];
		const see = (sk: Skeleton, at: string) => {
			for (const side of ["L", "R"] as const) {
				const { arm } = armOf(sk, side);
				const half = {
					f: (arm.mid.f + arm.end.f) / 2,
					s: (arm.mid.s + arm.end.s) / 2,
					u: (arm.mid.u + arm.end.u) / 2,
				};
				const out = Math.min(outOf(sk, arm.mid), outOf(sk, half));
				if (out < 0.95) {
					bad.push(`${at} ${side} ${out.toFixed(2)}`);
				}
			}
		};
		every(see);
		for (const anim of ["hold", "triple", "jab", "jabRip"] as const) {
			for (const phase of [0, 0.3, 0.6, 0.9]) {
				see(
					holdBall(body, poseAt(anim, phase), anim).sk,
					`held ${anim} ${phase}`,
				);
			}
		}
		expect(bad).toEqual([]);
	});
});
