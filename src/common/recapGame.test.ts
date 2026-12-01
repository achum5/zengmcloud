import { assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "../worker/core/GameSim.basketball/realGameForTests.ts";
import { compileStaged } from "../ui/views/LiveGame/court3d/director.ts";
import { partsOf } from "../ui/views/LiveGame/court3d/parts.ts";
import { slimGame } from "./recapGame.ts";
import { makeRecapReel } from "./recapReel.ts";

describe("a recap's game kept whole, slim", () => {
	let game: { events: any[]; players: any[] };
	beforeAll(async () => {
		game = await simRealGame(11);
	}, 60_000);

	test("every line where it was in the game, only the stats it needs", () => {
		const slim = slimGame(game.events);
		assert.strictEqual(slim.length, game.events.length);
		game.events.forEach((e, i) => {
			if (e.type === "init") {
				assert.deepEqual(slim[i], { type: "init" });
			} else if (e.type === "stat" && !["pts", "gs", "pf"].includes(e.s)) {
				assert.strictEqual(slim[i], 0);
			} else {
				assert.strictEqual(slim[i], e);
			}
		});
		assert.isBelow(
			JSON.stringify(slim).length,
			JSON.stringify(game.events).length / 3,
		);
	});

	// A recap's play is shown as it happened in the game: the period it is
	// in staged from the slim game is that period staged from the whole one.
	test("a period staged from it is the period staged from the whole game", () => {
		const input = {
			events: game.events,
			players: game.players,
			gid: 11,
			step: false,
			possession: true,
			learned: false,
		};
		const slim = { ...input, events: slimGame(game.events) };
		const parts = partsOf(input.events);
		assert.deepEqual(partsOf(slim.events), parts);
		const part = parts[2]!;
		const whole = compileStaged({ ...input, part, last: false });
		const from = compileStaged({ ...slim, part, last: false });
		assert.deepEqual(from.beats, whole.beats);
		assert.deepEqual(from.ball, whole.ball);
		assert.deepEqual([...from.tracks.keys()], [...whole.tracks.keys()]);
		for (const [pid, tr] of whole.tracks) {
			assert.deepEqual(from.tracks.get(pid)!.moves, tr.moves, `${pid}`);
		}
	}, 120_000);

	test("each recap play says where it is in the whole game", () => {
		const reel = makeRecapReel(game.events, { gid: 11 });
		assert.isAbove(reel.plays.length, 0);
		for (const p of reel.plays) {
			const [i, from, to] = p.inGame!;
			assert.deepEqual(reel.events[p.i], game.events[i]);
			assert.isAtMost(from, i);
			assert.isAbove(to, i);
			assert.deepEqual(reel.events[p.to - 1], game.events[to - 1]);
		}
	});
});
