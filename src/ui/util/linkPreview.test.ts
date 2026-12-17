import { describe, expect, test } from "vitest";
import { linkPreviewOfPath } from "./linkPreview.ts";

describe("linkPreviewOfPath", () => {
	test("a game's box score is the game", () => {
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/1234")).toEqual({
			kind: "game",
			gid: 1234,
		});
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/1234/")).toEqual({
			kind: "game",
			gid: 1234,
		});
		expect(
			linkPreviewOfPath("/l/3/game_log/special/2026/77/box_score"),
		).toEqual({ kind: "game", gid: 77 });
	});

	test("a team's page is the team, a school's too", () => {
		expect(linkPreviewOfPath("/l/3/roster/BOS_1")).toEqual({
			kind: "team",
			team: "BOS_1",
		});
		expect(linkPreviewOfPath("/l/3/roster/DUR_100003/2026")).toEqual({
			kind: "team",
			team: "DUR_100003",
			season: "2026",
		});
		// (The draft's and free agents' lists aren't teams.)
		expect(linkPreviewOfPath("/l/3/roster/FA_-1")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/roster/DP_-2/2026")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/roster")).toBeUndefined();
	});

	test("a player's page is the player, on its side", () => {
		expect(linkPreviewOfPath("/l/3/player/77")).toEqual({
			kind: "player",
			pid: 77,
		});
		expect(linkPreviewOfPath("/l/3/player/77/college")).toEqual({
			kind: "player",
			pid: 77,
			level: "college",
		});
	});

	test("a season, a draft class and a trade", () => {
		expect(linkPreviewOfPath("/l/3/history/2025")).toEqual({
			kind: "season",
			season: "2025",
		});
		expect(linkPreviewOfPath("/l/3/playoffs/2025")).toEqual({
			kind: "season",
			season: "2025",
			exact: true,
		});
		// (A conference tournament's bracket isn't the season.)
		expect(linkPreviewOfPath("/l/3/playoffs/2025/college/acc")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/history")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/draft_history/2024")).toEqual({
			kind: "draft",
			season: "2024",
		});
		expect(linkPreviewOfPath("/l/3/trade_summary/8")).toEqual({
			kind: "trade",
			eid: 8,
		});
	});

	test("a night, a series, two teams, the standings", () => {
		expect(linkPreviewOfPath("/l/3/daily_schedule/2026/174")).toEqual({
			kind: "day",
			season: "2026",
			day: "174",
		});
		expect(linkPreviewOfPath("/l/3/daily_schedule/yesterday")).toEqual({
			kind: "day",
			season: "yesterday",
		});
		expect(
			linkPreviewOfPath("/l/3/daily_schedule/2026/40/all/college"),
		).toEqual({
			kind: "day",
			season: "2026",
			day: "40",
			cid: "all",
			type: "college",
		});
		expect(linkPreviewOfPath("/l/3/playoff_series/2026/SAC_21/WAS_29")).toEqual(
			{
				kind: "series",
				season: "2026",
				team: "SAC_21",
				opp: "WAS_29",
			},
		);
		expect(linkPreviewOfPath("/l/3/rivalry/SAC_21/WAS_29")).toEqual({
			kind: "rivalry",
			team: "SAC_21",
			opp: "WAS_29",
		});
		expect(linkPreviewOfPath("/l/3/standings/2026")).toEqual({
			kind: "standings",
			season: "2026",
		});
		// (The college side's: one conference's only.)
		expect(linkPreviewOfPath("/l/3/standings/2026/college")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/sportsbook/game/12")).toEqual({
			kind: "game",
			gid: 12,
		});
	});

	test("pages with no card have none", () => {
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/team_stats")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/-1")).toBeUndefined();
		expect(linkPreviewOfPath("/settings")).toBeUndefined();
	});
});
