import { describe, expect, test } from "vitest";
import {
	lastNight,
	plannedNights,
	type PlannedPlayoffGame,
} from "./plannedPlayoffGames.ts";

const game = (
	date: string,
	homeTid: number,
	awayTid: number,
	ifNecessary = false,
): PlannedPlayoffGame => ({
	date,
	homeTid,
	awayTid,
	...(ifNecessary ? { ifNecessary: true as const } : {}),
	home: { tid: homeTid, seed: 1, won: 0 },
	away: { tid: awayTid, seed: 8, won: 0 },
});

describe("plannedNights", () => {
	test("nights after the last one, a day apiece in date order", () => {
		const nights = plannedNights(
			[
				game("2026-04-23", 1, 8),
				game("2026-04-20", 2, 7),
				game("2026-04-21", 1, 8),
				game("2026-04-23", 2, 7, true),
				// Tonight's, already on the schedule.
				game("2026-04-19", 3, 6),
			],
			{ day: 90, date: "2026-04-19" },
		);
		expect(
			nights.map((night) => [night.date, night.day, night.games.length]),
		).toEqual([
			["2026-04-20", 91, 1],
			["2026-04-21", 92, 1],
			["2026-04-23", 93, 2],
		]);
	});

	test("none without a night to count from", () => {
		expect(plannedNights([game("2026-04-20", 1, 8)], undefined)).toEqual([]);
	});
});

describe("lastNight", () => {
	test("the latest day with a date", () => {
		expect(
			lastNight([
				{ day: 88, date: "2026-04-17" },
				{ day: 90, date: "2026-04-19" },
				{ day: 89, date: "2026-04-18" },
				{ day: 91 },
			]),
		).toEqual({ day: 90, date: "2026-04-19" });
		expect(lastNight([{ day: 3 }])).toBeUndefined();
	});
});
