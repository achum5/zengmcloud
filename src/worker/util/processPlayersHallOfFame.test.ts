import { assert, test } from "vitest";
import { processPlayersHallOfFame } from "./processPlayersHallOfFame.ts";

// Alex 12-08: a pro who hadn't played a game yet (a new random players
// league) showed on Best Players From with best season "0", team "???".
test("no season rows: no best season", () => {
	const [p] = processPlayersHallOfFame([
		{
			ratings: [{ season: 2026, ovr: 57, pos: "PG" }],
			stats: [],
			careerStats: { season: 0, abbrev: "???", tid: -1, gp: 0 },
		},
	]);
	assert.isUndefined(p!.bestStats.season);
	assert.strictEqual(p!.bestPos, "PG");
	assert.strictEqual(p!.peakOvr, 57);
});

test("a season row is his best season", () => {
	const row = { season: 2025, abbrev: "BOS", tid: 1, gp: 3, ewa: 1 };
	const [p] = processPlayersHallOfFame([
		{
			ratings: [{ season: 2025, ovr: 50, pos: "C" }],
			stats: [row],
			careerStats: { season: 0, gp: 3 },
		},
	]);
	assert.strictEqual(p!.bestStats, row);
});
