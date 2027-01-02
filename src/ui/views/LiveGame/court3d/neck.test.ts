import { describe, expect, test } from "vitest";
import {
	NECK_FOOT,
	NECK_MOST,
	neckOf,
	neckPieces,
	SKULL_ON,
	type Axes,
} from "./neck.ts";
import type { V3 } from "./poses.ts";

const RAD = Math.PI / 180;
const v = (f: number, s: number, u: number): V3 => ({ f, s, u });
const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
const H = 6.5;
// (The head his body was made under: see neck.ts HEAD_MADE.)
const HEAD_R = 0.072 * H;
const LONG = 0.12829 * H;
// (His trunk leant so far forward, his neck so far - as they come: a neck
// some 4 degrees forward of straight up when he is.)
const RESTS = 3.86;
const man = (trunk = 0, neck = trunk + RESTS, side = 0) => {
	const along = (deg: number): V3 =>
		v(
			Math.sin(deg * RAD) * Math.cos(side * RAD),
			Math.sin(side * RAD),
			Math.cos(deg * RAD) * Math.cos(side * RAD),
		);
	const t = along(trunk);
	const n = along(neck);
	const chest = v(t.f * 1.6, t.s * 1.6, 3 + t.u * 1.6);
	const arm = (s: number) =>
		({ root: v(chest.f, chest.s + s, chest.u) }) as never;
	// (His thighs in line with his back: it is his neck looked at here, off
	// a back that isn't bent - see trunk.ts.)
	const leg = (s: number) =>
		({ root: v(0, s, 3), mid: v(-t.f, s - t.s, 3 - t.u) }) as never;
	return {
		pelvis: v(0, 0, 3),
		chest,
		head: v(chest.f + n.f * LONG, chest.s + n.s * LONG, chest.u + n.u * LONG),
		armL: arm(0.6),
		armR: arm(-0.6),
		legL: leg(0.35),
		legR: leg(-0.35),
	};
};
// How far his face is turned round him (his right +), and tipped down.
const turned = (x: Axes) => Math.atan2(-x.f.s, x.f.f) / RAD;
const down = (x: Axes) => -Math.asin(x.f.u) / RAD;
const piece = () => ({
	fr: { h: v(0, 0, 0), a: v(0, 0, 0), f: v(0, 0, 0), s: v(0, 0, 0) },
	ax: 0,
	rad: 0,
});
const pieces = (sk: ReturnType<typeof man>, look = 0, bow = 0, tilt = 0) => {
	const neck = neckOf(sk, H, HEAD_R, look, bow);
	const [low, high, head] = [piece(), piece(), piece()];
	neckPieces(neck, H, HEAD_R, 1, look, tilt, low, high, head);
	return { neck, low, high, head };
};

describe("his neck, as a man's is", () => {
	test("stood straight, it is as his body was made: no longer, not turned - and no thicker than a pro's neck is", () => {
		const { low, high, head } = pieces(man());
		for (const p of [low, high, head]) {
			expect(p.ax).toBeCloseTo(1, 2);
			expect(turned(p.fr)).toBeCloseTo(0, 5);
			expect(Math.acos(p.fr.a.u) / RAD).toBeLessThan(7);
		}
		// (His body was made with a neck close to 20 inches round: see neck.ts
		// NECK_ROUND. Half way down into his shoulders, half way to theirs.)
		expect(head.rad).toBeCloseTo(1, 5);
		expect(high.rad).toBeGreaterThan(0.65);
		expect(high.rad).toBeLessThan(0.75);
		expect(low.rad).toBeCloseTo((1 + high.rad) / 2, 5);
	});
	test("the top of it does most of a head's turn, the foot of it hardly any", () => {
		const { neck, low, high } = pieces(man(), 60);
		expect(turned(neck.skull)).toBeGreaterThan(55);
		expect(turned(neck.skull)).toBeLessThan(62);
		const share = [turned(low.fr) / 60, turned(high.fr) / 60];
		expect(share[0]).toBeGreaterThan(0.05);
		expect(share[0]).toBeLessThan(0.2);
		// (The two bones under his skull have over half of it.)
		expect(share[1]).toBeGreaterThan(0.35);
		expect(share[1]).toBeLessThan(0.5);
	});
	test("he nods on the top of his neck: the middle of his head forward and down round it, never his skull off it", () => {
		const up = pieces(man());
		const nods = pieces(man(), 0, 1);
		expect(nods.neck.top).toEqual(up.neck.top);
		expect(nods.neck.middle.f).toBeGreaterThan(up.neck.middle.f + 0.02);
		expect(nods.neck.middle.u).toBeLessThan(up.neck.middle.u);
		// (The skin that goes with his skull, on the same place of it.)
		const seat = ({ head }: typeof up) => {
			const { h, a, f } = head.fr;
			const [x, y] = [SKULL_ON.up * H * head.ax, SKULL_ON.fwd * H * head.rad];
			return v(
				h.f + a.f * x + f.f * y,
				h.s + a.s * x + f.s * y,
				h.u + a.u * x + f.u * y,
			);
		};
		for (const p of [up, nods, pieces(man(20), -50, 0.4, 0.2)]) {
			const at = seat(p);
			for (const k of ["f", "s", "u"] as const) {
				expect(at[k]).toBeCloseTo(p.neck.top[k], 6);
			}
		}
	});
	test("as NBA men hold theirs: his face 3 to 5 degrees further down for every 10 his trunk goes over", () => {
		// (His neck .7 of his trunk's lean: see poses.ts NECK_BACK.)
		const face = (lean: number) =>
			down(neckOf(man(lean, RESTS + lean * 0.7), H, HEAD_R, 0, 0).skull);
		const per10 = (face(35) - face(5)) / 3;
		expect(per10).toBeGreaterThan(1.8);
		expect(per10).toBeLessThan(5);
	});
	test("no further than a neck goes, however he is bent, bowed and turned", () => {
		for (const trunk of [-40, 0, 30, 70, 110]) {
			for (const neck of [-60, 0, 50]) {
				for (const side of [-40, 0, 40]) {
					for (const look of [-120, 0, 90]) {
						for (const bow of [-1, 0, 1]) {
							const { chest, skull } = neckOf(
								man(trunk, trunk + neck, side),
								H,
								HEAD_R,
								look,
								bow,
							);
							const p =
								Math.atan2(dot(skull.a, chest.f), dot(skull.a, chest.a)) / RAD;
							const q = Math.asin(dot(skull.a, chest.s)) / RAD;
							expect(p).toBeLessThan(NECK_MOST.down);
							expect(p).toBeGreaterThan(-NECK_MOST.back);
							expect(Math.abs(q)).toBeLessThan(NECK_MOST.over);
							// (Square, and one long.)
							for (const [a, b, is] of [
								[skull.a, skull.a, 1],
								[skull.f, skull.f, 1],
								[skull.s, skull.s, 1],
								[skull.a, skull.f, 0],
								[skull.a, skull.s, 0],
								[skull.f, skull.s, 0],
							] as const) {
								expect(dot(a, b)).toBeCloseTo(is, 5);
							}
						}
					}
				}
			}
		}
	});
	test("lying down, his head lies as he does", () => {
		const { skull, line } = neckOf(man(90, 90), H, HEAD_R, 0, 0);
		expect(dot(skull.a, line.a)).toBeGreaterThan(0.999);
	});
	test("it bends in one curve: each piece of it between the one under it and the one over it", () => {
		for (const [trunk, bow] of [
			[0, 1],
			[40, 0],
			[10, -1],
		] as const) {
			const { neck, low, high, head } = pieces(man(trunk), 0, bow);
			const lean = (a: V3) => Math.atan2(a.f, a.u) / RAD;
			const all = [neck.chest.a, low.fr.a, high.fr.a, head.fr.a].map(lean);
			const way = Math.sign(all[3]! - all[0]!);
			for (let i = 1; i < 4; i++) {
				expect((all[i]! - all[i - 1]!) * way).toBeGreaterThan(-6);
			}
			// (And its foot stays in his shoulders.)
			const at = neck.foot;
			const from = man(trunk).chest;
			expect(
				Math.hypot(at.f - from.f, at.s - from.s, at.u - from.u),
			).toBeLessThan(NECK_FOOT.up * H * 1.3);
		}
	});
});
