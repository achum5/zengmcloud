import { assert, test } from "vitest";
import type { GamecastInfo } from "../../../worker/views/liveGameInfo.ts";
import { matchupBar, matchupFacts, seasonSeriesText } from "./matchupFacts.ts";

const NOP = { tid: 1, abbrev: "NOP" };
const CLE = { tid: 2, abbrev: "CLE" };

// NOP at home in the first and third meetings.
const info = (
	now: number,
	extra: Partial<GamecastInfo> = {},
): GamecastInfo => ({
	series: [
		{ gid: 10, tids: [1, 2], pts: [101, 95] },
		{ gid: 11, tids: [2, 1], pts: [99, 104] },
		{ gid: 12, tids: [1, 2], pts: [90, 97] },
		{ gid: 13, tids: [2, 1], pts: [110, 100] },
	].map((s, i) =>
		i === now
			? { gid: s.gid, tids: s.tids, now: true }
			: i > now
				? { gid: s.gid, tids: s.tids }
				: s,
	) as GamecastInfo["series"],
	standings: [],
	recent: [],
	...extra,
});

test("the season series going into the game, away first", () => {
	// Nothing before they've met.
	assert.isUndefined(seasonSeriesText(info(0), [CLE, NOP]));
	assert.strictEqual(
		seasonSeriesText(info(1), [NOP, CLE]),
		"NOP leads season series 1-0",
	);
	assert.strictEqual(
		seasonSeriesText(info(2), [CLE, NOP]),
		"NOP leads season series 2-0",
	);
	// (Game 3 went to CLE.)
	assert.strictEqual(
		seasonSeriesText(info(3), [NOP, CLE]),
		"NOP leads season series 2-1",
	);
	// The only meeting says nothing.
	assert.isUndefined(
		seasonSeriesText(
			{
				series: [{ gid: 1, tids: [1, 2], now: true }],
				standings: [],
				recent: [],
			},
			[CLE, NOP],
		),
	);
});

test("a tied season series", () => {
	const tied: GamecastInfo = {
		series: [
			{ gid: 1, tids: [1, 2], pts: [100, 90] },
			{ gid: 2, tids: [2, 1], pts: [100, 90] },
			{ gid: 3, tids: [1, 2], now: true },
		],
		standings: [],
		recent: [],
	};
	assert.strictEqual(
		seasonSeriesText(tied, [CLE, NOP]),
		"Season series tied 1-1",
	);
});

test("the facts: the spread, the total, the series", () => {
	assert.deepEqual(
		matchupFacts({
			gid: 12,
			teams: [NOP, CLE],
			spread: -3.5,
			gamecast: info(2, { total: 228.5 }),
		}),
		["CLE -3.5", "O/U 228.5", "NOP leads season series 2-0"],
	);
	// A pick'em, no total (an old game), the first meeting.
	assert.deepEqual(
		matchupFacts({ gid: 10, teams: [NOP, CLE], spread: 0, gamecast: info(0) }),
		["PK"],
	);
	// Nothing known.
	assert.deepEqual(matchupFacts({ gid: 10, teams: [NOP, CLE] }), []);
});

test("a play-in game is just the Play-In: the seeds are by the teams", () => {
	assert.deepEqual(
		matchupFacts({
			gid: 50,
			playoffs: true,
			teams: [NOP, CLE],
			spread: 2.5,
			gamecast: {
				series: [{ gid: 50, tids: [1, 2], now: true }],
				standings: [],
				recent: [],
				playIn: { seeds: { 1: 7, 2: 8 }, stage: 0 },
				total: 210.5,
			},
		}),
		["NOP -2.5", "O/U 210.5", "Play-In"],
	);
});

test("a playoff game: its round, which game, the series going into it", () => {
	assert.deepEqual(
		matchupFacts({
			gid: 12,
			playoffs: true,
			teams: [NOP, CLE],
			gamecast: info(2, {
				bracket: [
					{
						name: "1st round",
						toWin: 4,
						series: [{ teams: [undefined, undefined], now: true }],
					},
				],
			}),
		}),
		["1st round · Game 3 · NOP leads 2-0"],
	);
});

test("the header's middle: what game it is over the series, the line and the total", () => {
	// The regular season, the season's meetings going in.
	assert.deepEqual(
		matchupBar({
			gid: 12,
			season: 2026,
			teams: [NOP, CLE],
			spread: -3.5,
			gamecast: info(2, { total: 228.5 }),
		}),
		{
			kind: "2026 Regular season",
			series: "NOP leads season series 2-0",
			lines: ["CLE -3.5", "O/U 228.5"],
		},
	);
	// A playoff game: its round and which game, BBGM's "leads series".
	assert.deepEqual(
		matchupBar({
			gid: 12,
			season: 2026,
			playoffs: true,
			teams: [NOP, CLE],
			gamecast: info(2, {
				bracket: [
					{
						name: "1st round",
						toWin: 4,
						series: [{ teams: [undefined, undefined], now: true }],
					},
				],
			}),
		}),
		{
			kind: "2026 1st round · Game 3",
			series: "NOP leads series 2-0",
			lines: [],
		},
	);
	// Game 1: nothing to say about the series yet.
	assert.deepEqual(
		matchupBar({
			gid: 10,
			playoffs: true,
			teams: [NOP, CLE],
			gamecast: info(0),
		}),
		{ kind: "Game 1", series: undefined, lines: [] },
	);
});

test("the header's middle: a play-in game's stakes", () => {
	const playIn = (stage: number, spot?: number) =>
		matchupBar({
			gid: 50,
			season: 2026,
			playoffs: true,
			teams: [NOP, CLE],
			gamecast: {
				series: [{ gid: 50, tids: [1, 2], now: true }],
				standings: [],
				recent: [],
				playIn: { seeds: { 1: 7, 2: 8 }, stage, spot },
				total: 210.5,
			},
		});
	assert.deepEqual(playIn(0, 7), {
		kind: "2026 Play-In",
		series: "Winner is the 7 seed",
		lines: ["O/U 210.5"],
	});
	assert.strictEqual(playIn(1).series, "Loser is out");
	assert.strictEqual(playIn(2, 8).series, "Winner is the 8 seed");
});

test("the header's middle: the All-Star Game, an exhibition, a scrimmage", () => {
	assert.deepEqual(
		matchupBar({
			gid: 1,
			season: 2026,
			teams: [
				{ tid: -1, abbrev: "LEB" },
				{ tid: -2, abbrev: "STE" },
			],
		}),
		{ kind: "2026 All-Star Game", lines: [] },
	);
	assert.strictEqual(
		matchupBar({
			gid: 1,
			season: 2026,
			exhibition: true,
			teams: [
				{ ...NOP, season: 2016 },
				{ ...CLE, season: 1996 },
			],
		}).kind,
		"Exhibition",
	);
	assert.strictEqual(
		matchupBar({ gid: 1, exhibition: true, teams: [NOP, CLE] }).kind,
		"Intrasquad scrimmage",
	);
});

test("the header's middle: a college tournament game is its tournament, region and round", () => {
	// (Not "Game 1": one game, its tournament's.)
	assert.deepEqual(
		matchupBar({
			gid: 10,
			season: 2027,
			playoffs: true,
			teams: [NOP, CLE],
			gamecast: info(0),
			tourney: "NCAA Tournament · East · First Round",
		}),
		{ kind: "2027 NCAA Tournament · East · First Round", lines: [] },
	);
});
