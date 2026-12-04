import { svgsIndex } from "facesjs";
import { describe, expect, test } from "vitest";
import {
	CUTS,
	cutOf,
	fuzzOf,
	type GrownEar,
	grownFront,
	grownOf,
	grownPic,
	grownSide,
	type HeadGrown,
	PIC_GROWN,
	picGrown,
} from "./hairGrown.ts";

// His ear as a drawn head's is (see hairMass.ts earOf): its top a
// little over the middle of his face, round his head from 89 to 109 degrees.
const EAR: GrownEar = { top: -22, front: 89, back: 109, over: 0 };
const cut = (more: Partial<HeadGrown> = {}): HeadGrown => ({
	id: "short",
	color: [30, 20, 15],
	coil: 0,
	fade: false,
	crown: false,
	flip: false,
	strip: false,
	long: false,
	thin: false,
	...more,
});
// A point of his head so far round it from straight ahead (degrees), so far
// out from its middle, so far down.
const round = (deg: number, y: number, r = 150) => {
	const a = (deg * Math.PI) / 180;
	return [r * Math.sin(a), y, r * Math.cos(a)] as const;
};
const at = (deg: number, y: number, g = cut()) =>
	grownSide(...round(deg, y), g, EAR);

describe("every faces.js haircut", () => {
	test("is a real cut, grown", () => {
		for (const id of svgsIndex.hair) {
			if (id === "bald") {
				expect(cutOf(id)).toBeUndefined();
				continue;
			}
			const c = CUTS[id];
			expect(c, id).toBeDefined();
			expect(c!.len, id).toBeGreaterThan(0);
			expect(c!.len, id).toBeLessThan(30);
		}
	});
	test("a dark-skinned man's short hair coils, a long cut does not", () => {
		const dark = [60, 40, 30] as const;
		const fair = [230, 200, 180] as const;
		expect(grownOf("short", [20, 20, 20], dark, {})!.coil).toBe(1);
		expect(grownOf("short", [20, 20, 20], fair, {})!.coil).toBe(0);
		expect(grownOf("longHair", [20, 20, 20], dark, {})!.coil).toBe(0);
		expect(grownOf("afro", [20, 20, 20], fair, {})!.coil).toBe(1);
		expect(grownOf("bald", [20, 20, 20], fair, {})).toBeUndefined();
	});
	test("big cuts stand out in their drawn shape, fuzz short over them", () => {
		expect(CUTS.afro!.shape).toBe("round");
		expect(CUTS.high!.shape).toBe("box");
		expect(CUTS["faux-hawk"]!.shape).toBe("ridge");
		for (const id of svgsIndex.hair) {
			const c = cutOf(id);
			if (c) {
				expect(fuzzOf(c), id).toBeGreaterThanOrEqual(2);
				expect(fuzzOf(c), id).toBeLessThanOrEqual(6);
			}
		}
	});
});

describe("cut round his ears", () => {
	test("all over the top and back of his skull", () => {
		for (const deg of [0, 45, 90, 135, 180]) {
			expect(at(deg, -150)).toBeGreaterThan(0.99);
		}
	});
	test("none on his face, down his cheek, nor under his ear", () => {
		expect(at(20, 0)).toBe(0);
		expect(at(60, 40)).toBe(0);
		expect(at(98, 40)).toBe(0);
	});
	test("a sideburn down in front of his ear, over the top of it", () => {
		expect(at(84, 0)).toBeGreaterThan(0.9);
		expect(at(98, -35)).toBeGreaterThan(0.75);
		expect(at(98, -50)).toBeGreaterThan(0.99);
		expect(at(98, -10)).toBe(0);
	});
	test("its edge a zone, thinning out over so much, not a line", () => {
		const edge = [-50, -45, -40, -35, -30, -25, -20, -15].map((y) => at(98, y));
		expect(edge.filter((d) => d > 0.05 && d < 0.95).length).toBeGreaterThan(1);
		for (let i = 1; i < edge.length; i++) {
			expect(edge[i]!).toBeLessThanOrEqual(edge[i - 1]!);
		}
	});
	test("down behind his ear to his nape, lowest in the middle", () => {
		expect(at(180, 140)).toBeGreaterThan(0.8);
		expect(at(180, 120)).toBeGreaterThan(0.99);
		expect(at(180, 170)).toBe(0);
		expect(at(125, 100)).toBeLessThan(at(180, 100));
	});
	test("faded, thinner and thinner down to his skin", () => {
		const g = cut({ fade: true });
		expect(at(180, -120, g)).toBeGreaterThan(0.99);
		expect(at(180, 40, g)).toBeLessThan(0.7);
		expect(at(180, 130, g)).toBeLessThan(0.2);
		expect(at(180, 40, g)).toBeGreaterThan(at(180, 130, g));
	});
	test("bald on top: none over his crown, round the sides as ever", () => {
		const g = cut({ crown: true });
		expect(at(0, -190, g)).toBe(0);
		expect(at(180, -120, g)).toBe(0);
		expect(at(180, 40, g)).toBeGreaterThan(0.99);
		expect(at(98, -40, g)).toBeGreaterThan(0.99);
	});
	test("a strip down the middle, its sides thinner", () => {
		const g = cut({ strip: true });
		expect(grownSide(0, -150, -80, g, EAR)).toBeGreaterThan(0.99);
		expect(grownSide(120, -60, -60, g, EAR)).toBeLessThan(0.6);
	});
	test("long: down over his ears and behind them", () => {
		const g = cut({ long: true });
		expect(at(100, 60, g)).toBeGreaterThan(0.9);
		expect(at(180, 190, g)).toBeGreaterThan(0.9);
		expect(at(40, 60, g)).toBe(0);
	});
});

describe("his hairline as drawn", () => {
	test("its picture says how much grows, and back", () => {
		expect(picGrown(255)).toBe(0);
		expect(picGrown(PIC_GROWN.fade[1])).toBe(1);
		expect(picGrown(PIC_GROWN.cloth - 1)).toBe(0);
		for (const d of [0, 0.2, 0.44, 0.5, 0.8, 1]) {
			expect(picGrown(grownPic(d, false))).toBeCloseTo(d, 1);
			expect(picGrown(grownPic(d, true))).toBeCloseTo(d, 1);
		}
	});
	test("from his hair to his skin, never more of it on the way (no line where they meet)", () => {
		// (As the graphics card blends the two pixels either side of his
		// hairline: his hair thinning out, single hairs past it.)
		const a = grownPic(0.5, false);
		const b = grownPic(0.4, false);
		for (let t = 0; t <= 1; t += 0.1) {
			expect(picGrown(a + (b - a) * t)).toBeLessThanOrEqual(0.5 + 1e-6);
		}
		// (Where it is thin and his skin on the side away from it, too.)
		for (let t = 0; t <= 1; t += 0.1) {
			expect(
				picGrown(grownPic(0.5, false) + (255 - grownPic(0.5, false)) * t),
			).toBeLessThanOrEqual(0.5 + 1e-6);
		}
	});
	test("bald on top: his drawing's hair up his temple no higher than his cut", () => {
		// (Facing half ahead, round toward his temple: the drawing says hair,
		// the cut none.)
		expect(grownFront(1, 0, 0.5, true)).toBeLessThan(0.05);
		expect(grownFront(1, 0, 0.5, false)).toBeGreaterThan(0.8);
		// (Facing ahead: his drawing, his hairline his own.)
		expect(grownFront(1, 0, 0.95, true)).toBe(1);
		expect(grownFront(0.3, 1, 0.95, true)).toBeCloseTo(0.3);
	});
});
