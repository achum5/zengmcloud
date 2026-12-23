import { assert, describe, test } from "vitest";
import { SHOE_CUTS } from "../../../../common/playerGear.ts";
import { shoeShapeOf } from "./meshBody.ts";
import { shoeTopOf } from "./shoeArt.ts";
import { lacesOn, shoeWing } from "./shoeLook.ts";

describe("how a shoe is made", () => {
	test("the wing up its side, on every cut: from its sole to its laces, wider at its sole", () => {
		for (const cut of SHOE_CUTS) {
			const tall = shoeTopOf(shoeShapeOf(cut));
			const across = (h: number) => {
				let n = 0;
				for (let t = 0; t <= 1; t += 0.002) {
					n += shoeWing(t, h, tall) >= 0 ? 0.002 : 0;
				}
				return n;
			};
			assert.isAbove(across(0.02), 0.25);
			assert.isAbove(across(tall * 0.75), 0.05);
			assert.isBelow(across(tall * 0.75), across(0.02) * 0.6);
			// (Never round his heel or over his toes.)
			for (const t of [0, 0.2, 0.7, 1]) {
				assert.isBelow(shoeWing(t, 0.03, tall), 0);
			}
		}
	});

	test("laces near white on a white shoe, lighter than a black one", () => {
		assert.isAbove(lacesOn([244, 244, 244])[0], 210);
		assert.isAbove(lacesOn([20, 20, 22])[0], 60);
	});
});
