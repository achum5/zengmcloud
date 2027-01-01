import { assert, test } from "vitest";
import { asSkinHex } from "./skin.ts";

const lum = (hex: string) => {
	const n = Number.parseInt(hex.slice(1), 16);
	const c = [(n >> 16) & 255, (n >> 8) & 255, n & 255].map(
		(v) => (v / 255) ** 2.2,
	);
	return 0.2126 * c[0]! + 0.7152 * c[1]! + 0.0722 * c[2]!;
};

test("no skin is white, and a darker one is as it was picked", () => {
	for (const tone of ["#ffffff", "#ffefe0", "#f2d6cb"]) {
		assert.isBelow(lum(asSkinHex(tone)), 0.7, tone);
		assert.isBelow(lum(asSkinHex(tone)), lum(tone), tone);
	}
	for (const tone of ["#aa816f", "#74453d", "#3d2a24"]) {
		assert.strictEqual(asSkinHex(tone), tone);
	}
});

test("a lighter tone is still the lighter of two", () => {
	const all = ["#ad6453", "#dbae8f", "#f2d6cb", "#ffefe0"].map((t) =>
		lum(asSkinHex(t)),
	);
	for (let i = 1; i < all.length; i++) {
		assert.isAbove(all[i]!, all[i - 1]!);
	}
});
