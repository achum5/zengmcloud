import { assert, test } from "vitest";
import { makeLine } from "./inOrder.ts";

const sleep = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

test("the first goes first, however long it waited, and one that never went is passed", async () => {
	const join = makeLine();
	const went: string[] = [];
	const move = async (name: string, waitMs: number, turnedAway = false) => {
		const place = join();
		try {
			await sleep(waitMs);
			if (turnedAway) {
				return;
			}
			await place.turn();
			went.push(name);
		} finally {
			place.leave();
		}
	};
	await Promise.all([
		move("first lineup", 30),
		move("turned away", 15, true),
		move("second lineup", 0),
	]);
	assert.deepEqual(went, ["first lineup", "second lineup"]);

	await move("later", 0);
	assert.strictEqual(went.at(-1), "later");
});
