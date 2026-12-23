import { generate } from "facesjs";
import { describe, expect, test } from "vitest";
import { headPlan } from "./faceLayers.ts";
import { scalpShadeAt, stubbleAt, stubbleOf } from "./stubble.ts";

const DARK = [39, 36, 33] as const;
const PALE = [242, 214, 203] as const;
const at = { foot: 96, mouth: 131, chin: 203 };
const his = (more: object = {}) =>
	stubbleOf({ stubble: 0.3, hair: DARK, skin: PALE, ...more }, at)!;

describe("his stubble", () => {
	test("none, clean shaven", () => {
		expect(stubbleOf({ stubble: 0, hair: DARK, skin: PALE }, at)).toBe(
			undefined,
		);
	});
	test("grows where a beard does, all round his jaw", () => {
		const S = his();
		const share = (x: number, y: number, z: number, down = 0) =>
			stubbleAt(S, x, y, z, down) / S.cover;
		// (Over his lip, on his chin, along his jaw, in front of his ear.)
		expect(share(0, 118, 105)).toBeGreaterThan(0.7);
		expect(share(0, 180, 100)).toBeGreaterThan(0.9);
		expect(share(80, 150, 40)).toBeGreaterThan(0.7);
		expect(share(108, 85, 35)).toBeGreaterThan(0.5);
		// (Not under his eyes, on his brow, behind his ears.)
		expect(share(50, 50, 90)).toBe(0);
		expect(share(0, -60, 100)).toBe(0);
		expect(share(105, 90, -40)).toBe(0);
		// (Both sides of him alike.)
		expect(share(-80, 150, 40)).toBe(share(80, 150, 40));
	});
	test("never grays his skin: as much of its red left as of any of it", () => {
		for (const hair of [DARK, [233, 198, 123], [204, 85, 51]] as const) {
			const { left } = his({ hair });
			expect(left[0]).toBeGreaterThanOrEqual(left[1]);
			expect(left[0]).toBeGreaterThanOrEqual(left[2]);
		}
	});
	test("on his scalp only with his head shaved", () => {
		expect(scalpShadeAt(his(), 0, -170, 0)).toBe(0);
		const S = his({ shaved: true });
		expect(scalpShadeAt(S, 0, -170, 0)).toBeCloseTo(S.cover);
		expect(scalpShadeAt(S, 0, -40, 100)).toBe(0);
	});
	test("faded: a shade on the sides of his head, less and less of it down to his ear, clean shaven or not", () => {
		const S = his({ stubble: 0, faded: "fade" });
		expect(S.cover).toBe(0);
		const side = [-90, -50, -20, 10].map((y) => scalpShadeAt(S, 110, y, 20));
		for (const [i, much] of side.entries()) {
			expect(much).toBeLessThan(side[i - 1] ?? 1);
		}
		expect(side[0]).toBeGreaterThan(0.6);
		// (None on his brow, nor under his ear.)
		expect(scalpShadeAt(S, 0, -60, 100)).toBe(0);
		expect(scalpShadeAt(S, 110, 60, 20)).toBe(0);
	});
	test("not drawn on a drawn head: only told to it", async () => {
		const face = generate({ hair: { id: "bald" } }, { gender: "male" });
		face.head.shave = "rgba(0,0,0,0.3)";
		const ask = {
			face,
			colors: undefined,
			capOn: false,
			bare: false,
			grow: false,
			beards: true,
			drawn: true,
			sculpt: false,
			small: false,
		};
		const { tiles, tone } = await headPlan(ask as any);
		expect(tiles.join("")).not.toContain("rgba(0,0,0,0.3)");
		expect(tone.stubble).toBe(0.3);
		expect(tone.shaved).toBe(true);
	});
});
