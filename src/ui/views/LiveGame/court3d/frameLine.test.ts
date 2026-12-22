import { assert, test } from "vitest";
import { frameTold, makeFrameLine } from "./frameLine.ts";

test("how the frames came is said a few times early on, then once a minute", () => {
	const said: string[] = [];
	const f = makeFrameLine();
	let now = 1000;
	for (let k = 0; now < 201_000; k++) {
		now += k % 10 === 0 ? 40 : 1000 / 60;
		frameTold(f, now, { spent: 8, held: 2 }, 1000 / 60, (x) => said.push(x));
	}
	// (5, 15 and 30 s, 90, 150.)
	assert.strictEqual(said.length, 5);
	assert.match(said[0]!, /^frames: 5\d a second over 5 s · 10% late/);
	assert.match(said[0]!, /longest 40 ms · worked out in 8.0 ms, begun after 2/);
});
