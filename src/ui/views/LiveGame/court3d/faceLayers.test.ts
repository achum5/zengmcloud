import { assert, describe, test } from "vitest";
import { generate } from "facesjs";
import { faceSvg, noLineOf, overridesOf, teamColored } from "./faceLayers.ts";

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

test("his team's colors on his head: a headband has them, a bare head has none", () => {
	const face = generate();
	face.accessories = { id: "headband" };
	assert.isTrue(teamColored(face));
	face.accessories = { id: "none" };
	face.glasses = { id: "none" };
	face.facialHair = { id: "none" };
	assert.isFalse(teamColored(face));
});
