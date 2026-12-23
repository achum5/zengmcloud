import { assert, describe, expect, test } from "vitest";
import { generate } from "facesjs";
import {
	faceSvg,
	noLineOf,
	overridesOf,
	sheetTiles,
	SMALL_TILE,
	tileSheet,
	teamColored,
} from "./faceLayers.ts";

describe("his face drawn flat", () => {
	// Side on and from behind there is no line round him either (see
	// figure.ts drawHead).
	test("no line round his head, his ears or his hair, the rest as drawn", () => {
		const face = generate({
			head: { id: "head1", shave: "rgba(0,0,0,0.1)" },
			ear: { id: "ear1" },
			hair: { id: "short" },
			hairBg: { id: "none" },
		} as any);
		const base = overridesOf(face, ["#112233", "#445566", "#778899"], false);
		const drawn = faceSvg(face, base);
		const plain = faceSvg(face, noLineOf(face, base, false));
		const off = '<g stroke-opacity="0">';
		assert.notInclude(drawn, off);
		// (His head, his hair and each ear.)
		assert.strictEqual(plain.split(off).length - 1, 4);
		// Nothing else about him changed.
		assert.strictEqual(
			plain.replaceAll(/<g stroke-opacity="0">(.*?)<\/g>/gs, "$1"),
			drawn,
		);
	});
});

describe("a small head's drawings on one sheet", () => {
	const svg = (inner: string) =>
		`<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600" viewBox="0 0 400 600">${inner}</svg>`;

	test("side by side, what each names its own", () => {
		const one = svg('<clipPath id="in"/><g clip-path="url(#in)"/>');
		const sheet = tileSheet([one, one], SMALL_TILE);
		expect([sheet.w, sheet.h]).toEqual([2 * SMALL_TILE.w, SMALL_TILE.h]);
		expect(sheet.svg).toContain('<svg x="0" ');
		expect(sheet.svg).toContain(`<svg x="${SMALL_TILE.w}" `);
		expect(sheet.svg).toContain('id="t1-in"/><g clip-path="url(#t1-in)"');
		expect(sheet.svg).not.toContain("url(#in)");
	});

	test("its pixels each drawing's own again", () => {
		const tile = { scale: 1, w: 2, h: 2 };
		const all = new Uint8ClampedArray(3 * 2 * 2 * 4);
		for (let i = 0; i < all.length / 4; i++) {
			all.fill(Math.floor((i % 6) / 2) + 1, i * 4, i * 4 + 4);
		}
		expect(sheetTiles(all, 3, tile).map((px) => [...new Set(px)])).toEqual([
			[1],
			[2],
			[3],
		]);
	});
});

test("his team's colors on his head: a headband has them, a bare head has none", () => {
	const face = generate();
	face.accessories = { id: "headband" };
	assert.isTrue(teamColored(face));
	face.accessories = { id: "none" };
	face.glasses = { id: "none" };
	face.facialHair = { id: "none" };
	assert.isFalse(teamColored(face));
});
