import { assert, test } from "vitest";
import { gameStepped, makeGameSteps } from "./gameSteps.ts";

const FRAME = 1000 / 60;

test("a game stood still on pictures all on time is said so, and when", () => {
	const said: string[] = [];
	const g = makeGameSteps();
	let at = 0;
	for (let k = 0; k < 1300; k++) {
		const now = 1000 + k * FRAME;
		// (Held twice: half a second, and three frames - and once in black.)
		const held =
			(k >= 100 && k < 130) || (k >= 400 && k < 403) || (k >= 500 && k < 520);
		at += held ? 0 : FRAME * 1.5;
		gameStepped(g, now, at, 1.5, !(k >= 495 && k < 530), (x) => said.push(x));
	}
	assert.strictEqual(said.length, 2);
	assert.match(
		said[0]!,
		/^the game's own time: 56\d pictures, it stood still on 33, the longest 500 ms, 0 more uneven; stood, s before this \(ms\): 8\.3 \(500\), 3\.3 \(50\)$/,
	);
	assert.match(said[1]!, /it stood still on 0, 0 more uneven$/);
});

test("a cut is no step of the game, nor one paused", () => {
	const said: string[] = [];
	const g = makeGameSteps();
	let at = 0;
	for (let k = 0; k < 620; k++) {
		at += k === 200 ? 60_000 : k === 300 ? -20_000 : k === 400 ? 50 : FRAME;
		gameStepped(g, k * FRAME, at, 1, true, (x) => said.push(x));
	}
	assert.match(said[0]!, /stood still on 0, 1 more uneven$/);
});
