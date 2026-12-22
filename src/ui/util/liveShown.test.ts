import { assert, beforeEach, describe, test, vi } from "vitest";
import type { MpLiveGame } from "../../common/types.ts";

// The game being watched in 3D by the league's clock: its score and clock in
// the live scores are its picture's, whatever the worker says meanwhile.

const game = (gid: number, clock: string): MpLiveGame => ({
	gid,
	label: "",
	startedAt: gid,
	score: { pts: [66, 80], q: "Q3", clock },
	paused: false,
	gameOver: false,
	watching: gid === 1,
});
const shown = {
	gid: 1,
	score: { pts: [68, 81] as [number, number], q: "Q3", clock: "4.0" },
};

describe("the live scores while a game is watched in 3D", () => {
	beforeEach(() => {
		vi.stubGlobal("window", {
			innerWidth: 390,
			location: { search: "" },
			navigator: {},
		});
	});
	const load = async () => {
		vi.resetModules();
		const { local, localActions } = await import("./local.ts");
		const { showLive } = await import("./showLive.ts");
		const scores = () =>
			local.getState().mpLiveGames.map((g) => g.score?.clock);
		return { local, localActions, scores, showLive };
	};

	test("the one watched by its picture, the others by the league's clock", async () => {
		const { local, localActions, scores, showLive } = await load();
		localActions.update({ mpLiveGames: [game(1, "57.0"), game(2, "57.0")] });
		assert.deepEqual(scores(), ["57.0", "57.0"]);
		showLive(shown.gid, shown.score);
		assert.deepEqual(scores(), ["4.0", "57.0"]);
		assert.deepEqual(local.getState().mpLiveGames[0]!.score!.pts, [68, 81]);
		// (The worker's next word of them: still its picture's.)
		localActions.update({ mpLiveGames: [game(1, "50.0"), game(2, "50.0")] });
		assert.deepEqual(scores(), ["4.0", "50.0"]);
	});

	test("its picture gone: by the league's clock again, at once", async () => {
		const { localActions, scores, showLive } = await load();
		localActions.update({ mpLiveGames: [game(1, "57.0"), game(2, "57.0")] });
		showLive(shown.gid, shown.score);
		showLive(shown.gid, undefined);
		assert.deepEqual(scores(), ["57.0", "57.0"]);
	});

	test("two on the page at once: each by its own picture", async () => {
		const { localActions, scores, showLive } = await load();
		localActions.update({ mpLiveGames: [game(1, "57.0"), game(2, "57.0")] });
		showLive(1, shown.score);
		showLive(2, { ...shown.score, clock: "30.0" });
		assert.deepEqual(scores(), ["4.0", "30.0"]);
		showLive(1, undefined);
		assert.deepEqual(scores(), ["57.0", "30.0"]);
	});

	test("over on the league's clock, or another league opened: not there", async () => {
		const { localActions, scores, showLive } = await load();
		localActions.update({ mpLiveGames: [game(1, "57.0"), game(2, "57.0")] });
		showLive(shown.gid, shown.score);
		localActions.update({ mpLiveGames: [game(2, "0.0")] });
		assert.deepEqual(scores(), ["0.0"]);
		localActions.resetLeague();
		showLive(shown.gid, undefined);
		assert.deepEqual(scores(), []);
	});
});
