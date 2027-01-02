import { assert, test } from "vitest";
import { BestFirst } from "./BestFirst.ts";
import { makeSeededRandom } from "./random.ts";

test("the best of what is in it, whatever has come and gone", () => {
	const rand = makeSeededRandom(1);
	const list = new BestFirst<number>();
	const inIt: number[] = [];
	for (let i = 0; i < 500; i++) {
		if (rand() < 0.6) {
			const score = Math.floor(50 * rand());
			list.add(score, score);
			inIt.push(score);
		} else {
			inIt.sort((a, b) => a - b);
			assert.strictEqual(list.take(), inIt.pop());
		}
		assert.strictEqual(list.size, inIt.length);
	}
});
