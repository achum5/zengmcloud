import { assert, describe, test } from "vitest";
import { ledColor } from "./screenLight.ts";

const rgb = (c: string) =>
	[1, 3, 5].map((i) => Number.parseInt(c.slice(i, i + 2), 16));

describe("3D boards' lamps", () => {
	test("a dark color is run up, its hue kept", () => {
		for (const c of ["#0c2340", "#8c1d40", "#a00000", "#00471b"]) {
			const was = rgb(c);
			const now = rgb(ledColor(c));
			const k = Math.max(...now) / Math.max(...was);
			assert.isAbove(k, 1.1, c);
			assert.isAbove(Math.max(...now), 130, c);
			for (const i of [0, 1, 2]) {
				assert.closeTo(now[i]!, was[i]! * k, 1.5, c);
			}
		}
	});

	test("white stays white, black stays off, a name is left as it is", () => {
		assert.strictEqual(ledColor("#ffffff"), "#ffffff");
		assert.strictEqual(ledColor("#0b0c10"), "#0b0c10");
		assert.strictEqual(ledColor("red"), "red");
	});
});
