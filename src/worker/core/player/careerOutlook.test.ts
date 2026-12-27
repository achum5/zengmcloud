import { assert, beforeAll, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { last } from "../../../common/utils.ts";
import { careerOutlook } from "./careerOutlook.ts";
import { monteCarloPot } from "./develop.ts";
import player from "./index.ts";

beforeAll(resetG);

const prospect = async () => {
	const p: any = player.generate(-2, 19, 2026, false, 0);
	await player.develop(p, 0);
	return last(p.ratings) as any;
};

const mean = (x: number[]) => x.reduce((sum, v) => sum + v, 0) / x.length;

test("a prospect's career: as pot has it, his best never under his rookie year", async () => {
	const ratings = await prospect();
	const args = { ratings, age: 19, rookieAge: 20, seed: 5 };
	const { rookie, best } = await careerOutlook(args);
	assert.strictEqual(rookie.length, best.length);
	assert.isTrue(best.every((ovr, i) => ovr >= rookie[i]!));

	// Pot is the 75th percentile of the same thing (20 runs of it, averaged
	// here), but for the season before he's a pro.
	const pots: number[] = [];
	for (let i = 0; i < 60; i++) {
		pots.push(await monteCarloPot({ ratings, age: 19 }));
	}
	const top = best.toSorted((a, b) => a - b)[Math.floor(0.75 * best.length)]!;
	assert.approximately(top, mean(pots), 3);

	// The same every time; a later start is further on.
	assert.deepStrictEqual(await careerOutlook(args), { rookie, best });
	const later = await careerOutlook({ ...args, rookieAge: 22 });
	assert.isAbove(mean(later.rookie), mean(rookie));
});
