import { assert, describe, test } from "vitest";
import { compileCourt, stagedTakingBack } from "./director.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// The director can take back what he staged for a line and stage it again
// (see takeBack.ts): everything of his is back as it stood, to the last
// run of the last man, and the draws with it - so the game comes out the
// same staged once or twice.
describe("taking it back", () => {
	test("a line staged, taken back and staged again leaves the game as it was", () => {
		for (const seed of ["apart", "e"]) {
			const { events, players } = fakeGame(seed, 150);
			const input = { events, players, gid: gidOf(seed) };
			const once = compileCourt(input);
			const { tl, bad } = stagedTakingBack(input, 7);
			assert.deepEqual(bad, [], `${seed} lines not back as they stood`);
			assert.strictEqual(tl.end, once.end, seed);
			assert.deepEqual(tl.beats, once.beats, seed);
			assert.deepEqual(tl.ball, once.ball, seed);
			for (const [pid, tr] of once.tracks) {
				assert.deepEqual(tl.tracks.get(pid)?.moves, tr.moves, `${seed} ${pid}`);
				assert.deepEqual(tl.tracks.get(pid)?.acts, tr.acts, `${seed} ${pid}`);
			}
		}
	}, 600_000);
});
