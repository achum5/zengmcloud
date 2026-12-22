import { assert, describe, test } from "vitest";
import { FAN_MODELS } from "./bowlFanModels.ts";
import { fanModelOf } from "./fanPictures.ts";

describe("the people rendered in Blender", () => {
	test("a suit a suit, a woman a woman, as near as there is", () => {
		for (const r of [0, 0.4, 0.999]) {
			const m =
				FAN_MODELS[
					fanModelOf(
						{ kid: false, female: false, outfit: "suit", cap: false },
						r,
					)
				]!;
			assert.strictEqual(m.outfit, "suit");
			assert.notStrictEqual(m.build, "kid");
			const w =
				FAN_MODELS[
					fanModelOf({ kid: false, female: true, outfit: "tee", cap: false }, r)
				]!;
			assert.include(["long", "bun"], w.hair);
		}
	});
});
