import { assert, describe, test } from "vitest";
import { fakeGame } from "./testGame.ts";
import { compileCourt } from "./director.ts";
import { clipStopAt } from "./playback.ts";
import { planPicks } from "./recapPlays.ts";
import { snapForCursor } from "./timeline.ts";

describe("3D: a recap's plays of a game", () => {
	const { events, players } = fakeGame("recap-picks", 30);
	const tl = compileCourt({ events, players, gid: 3, step: false });
	const lines = tl.beats.map((b) => b.i);

	test("each the stretch a clip of it shows, the page caught up to its first line", () => {
		const a = { from: lines[4]!, to: lines[6]! + 1 };
		const b = { from: lines[40]!, to: lines[41]! + 1 };
		const plan = planPicks(tl, events, [b, a]);
		assert.deepEqual(plan, [
			{
				t0: snapForCursor(tl, a.from),
				t1: clipStopAt(tl, a.to),
				cursor: a.from,
				close: true,
			},
			{
				t0: snapForCursor(tl, b.from),
				t1: clipStopAt(tl, b.to),
				cursor: b.from,
				close: true,
			},
		]);
	});

	test("one run straight on into the next shown as one", () => {
		const a = { from: lines[10]!, to: lines[10]! + 1 };
		const b = { from: lines[11]!, to: lines[11]! + 1 };
		const plan = planPicks(tl, events, [a, b]);
		assert.strictEqual(plan.length, 1);
		assert.strictEqual(plan[0]!.cursor, a.from);
		assert.strictEqual(plan[0]!.t1, clipStopAt(tl, b.to));
	});

	test("only the plays staged so far", () => {
		const a = { from: lines[4]!, to: lines[5]! + 1 };
		const b = { from: lines[40]!, to: lines[41]! + 1 };
		const plan = planPicks({ ...tl, upTo: lines[20]! }, events, [a, b]);
		assert.strictEqual(plan.length, 1);
		assert.strictEqual(plan[0]!.cursor, a.from);
	});
});
