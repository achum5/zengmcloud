import { assert, describe, test } from "vitest";
import { resetG } from "../../test/helpers.ts";
import { g } from "./index.ts";
import { applyRealBalls } from "./realBall.ts";

describe("applyRealBalls", () => {
	test("the league's balls, once, and only when listed", async () => {
		resetG();
		const save = async (x: Record<string, unknown>) => {
			for (const [key, value] of Object.entries(x)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		};
		const balls = { "2022": { print: "https://example.com/ball.png" } };
		assert.isFalse(await applyRealBalls(undefined, save));
		assert.deepStrictEqual(g.get("realBalls"), {});
		assert.isTrue(await applyRealBalls(balls, save));
		assert.deepStrictEqual(g.get("realBalls"), balls);
		assert.isFalse(await applyRealBalls({ ...balls }, save));
	});
});
