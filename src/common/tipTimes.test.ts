import { describe, expect, test } from "vitest";
import {
	formatTip,
	houseTip,
	nightTips,
	offsetFromEt,
	type TipNight,
	type TipTeam,
} from "./tipTimes.ts";
import { teamTimeZone } from "./teamLocation.ts";
import { CITY_LOCATIONS } from "./cityLocations.ts";
import geographicCoordinates from "./geographicCoordinates.ts";
import { CITY_TIME_ZONES } from "./cityTimeZones.ts";

const at = (h: number, m = 0) => h * 60 + m;

// tid -> team, by city.
const league = (cities: [string, number][], date?: string) => {
	const teams = cities.map(([region, pop]) => ({
		region,
		pop,
		offset: offsetFromEt(teamTimeZone({ region }), date),
	}));
	return (tid: number): TipTeam | undefined => teams[tid];
};

const night = (date: string, extra: Partial<TipNight> = {}): TipNight => ({
	season: 2026,
	date,
	day: 1,
	weekday: new Date(`${date}T12:00:00Z`).getUTCDay(),
	openingDate: "2025-10-21",
	playoffs: false,
	...extra,
});

describe("tip times", () => {
	test("every city a team can play in has a time zone", () => {
		for (const city of [
			...Object.keys(CITY_LOCATIONS),
			...Object.keys(geographicCoordinates),
		]) {
			expect(CITY_TIME_ZONES[city], city).toBeTypeOf("number");
		}
		expect(teamTimeZone({ region: "Golden State" })).toBe(
			"America/Los_Angeles",
		);
		expect(teamTimeZone({ region: "Gotham" })).toBeUndefined();
	});

	test("clocks against ET, by the date", () => {
		expect(offsetFromEt("America/Chicago", "2026-01-10")).toBe(-60);
		expect(offsetFromEt("America/Los_Angeles", "2026-01-10")).toBe(-180);
		// Phoenix keeps standard time: Mountain in winter, Pacific in spring.
		expect(offsetFromEt("America/Phoenix", "2026-01-10")).toBe(-120);
		expect(offsetFromEt("America/Phoenix", "2026-04-01")).toBe(-180);
		expect(offsetFromEt(undefined)).toBe(0);
	});

	test("big markets tip at 7:30, small at 7:00", () => {
		expect(houseTip({ region: "New York", pop: 21.5 })).toBe(at(19, 30));
		expect(houseTip({ region: "Memphis", pop: 1.3 })).toBe(at(19));
	});

	test("the last day: the East at 6:00, the West at 8:30", () => {
		const date = "2026-04-12";
		const teamOf = (tid: number): TipTeam => ({
			region: "Memphis",
			pop: 1,
			offset: tid % 2 === 0 ? 0 : -60 * (tid % 4),
			cid: tid % 2,
		});
		const games = Array.from({ length: 14 }, (_, i) => ({
			gid: i,
			homeTid: i,
			awayTid: i + 14,
			national: i < 2,
		}));
		const tips = nightTips(games, night(date, { closingDate: date }), teamOf);
		for (const { gid } of games) {
			expect(tips.get(gid)).toBe(gid % 2 === 0 ? at(18) : at(20, 30));
		}
	});

	test("a weeknight: each at its home's own evening", () => {
		const teamOf = league(
			[
				["Memphis", 1.3],
				["Portland", 2.0],
				["Orlando", 2.2],
				["Denver", 2.7],
			],
			"2026-01-14",
		);
		// Wednesday, no national games.
		const tips = nightTips(
			[
				{ gid: 1, homeTid: 0, awayTid: 2, national: false },
				{ gid: 2, homeTid: 1, awayTid: 3, national: false },
			],
			night("2026-01-14"),
			teamOf,
		);
		// 7 PM Central, 7 PM Pacific.
		expect([at(19, 30), at(20), at(20, 30)]).toContain(tips.get(1));
		expect([at(21, 30), at(22), at(22, 30)]).toContain(tips.get(2));
	});

	test("a doubleheader: the eastern game early, the western one late", () => {
		const teamOf = league(
			[
				["Boston", 7.3],
				["Sacramento", 1.8],
				["Atlanta", 5.3],
				["Miami", 6.1],
			],
			"2026-01-14",
		);
		const tips = nightTips(
			[
				{ gid: 1, homeTid: 1, awayTid: 2, national: true },
				{ gid: 2, homeTid: 0, awayTid: 3, national: true },
			],
			night("2026-01-14"),
			teamOf,
		);
		const [east, west] = [tips.get(2)!, tips.get(1)!];
		expect([at(19), at(19, 30)]).toContain(east);
		expect(west - east).toBe(150);
	});

	test("Christmas all day, noon to 10:30 PM ET", () => {
		const teamOf = league(
			[
				["New York", 21.5],
				["Oklahoma City", 1.4],
				["San Francisco", 6.5],
				["Los Angeles", 15.6],
				["Denver", 2.7],
				["Cleveland", 1.7],
			],
			"2025-12-25",
		);
		const tips = nightTips(
			[0, 1, 2, 3, 4].map((tid) => ({
				gid: tid,
				homeTid: tid,
				awayTid: 5,
				national: true,
			})),
			night("2025-12-25"),
			teamOf,
		);
		expect([...tips.values()].sort((a, b) => a - b)).toEqual([
			at(12),
			at(14, 30),
			at(17),
			at(20),
			at(22, 30),
		]);
		expect(tips.get(0)).toBe(at(12));
	});

	test("a playoff Saturday from 1 PM", () => {
		const teamOf = league(
			[
				["Indianapolis", 1.6],
				["Denver", 2.7],
				["New York", 21.5],
				["Los Angeles", 15.6],
				["Boston", 7.3],
			],
			"2026-04-18",
		);
		const tips = nightTips(
			[0, 1, 2, 3].map((tid) => ({
				gid: tid,
				homeTid: tid,
				awayTid: 4,
				national: false,
			})),
			night("2026-04-18", { playoffs: true }),
			teamOf,
		);
		expect([...tips.values()].sort((a, b) => a - b)).toEqual([
			at(13),
			at(15, 30),
			at(18),
			at(20, 30),
		]);
		expect(tips.get(3)).toBe(at(20, 30));
	});

	test("far from the league's clock, still inside its day", () => {
		const teamOf = league(
			[
				["Honolulu", 1],
				["London", 9],
				["Boston", 7.3],
			],
			"2026-01-14",
		);
		const tips = nightTips(
			[
				{ gid: 1, homeTid: 0, awayTid: 2, national: false },
				{ gid: 2, homeTid: 1, awayTid: 2, national: false },
			],
			night("2026-01-14"),
			teamOf,
		);
		for (const tip of tips.values()) {
			expect(tip).toBeGreaterThanOrEqual(at(12));
			expect(tip).toBeLessThanOrEqual(at(23));
		}
	});

	test("the same night, the same tips", () => {
		const teamOf = league([
			["Chicago", 9.1],
			["Dallas", 6.6],
		]);
		const games = [{ gid: 1, homeTid: 0, awayTid: 1, national: false }];
		const a = nightTips(games, night("2026-02-08"), teamOf);
		const b = nightTips(games, night("2026-02-08"), teamOf);
		expect(a).toEqual(b);
	});

	test("written on the league's clock", () => {
		expect(formatTip(at(19, 30))).toBe("7:30 PM");
		expect(formatTip(at(12))).toBe("12:00 PM");
		expect(formatTip(at(22, 5))).toBe("10:05 PM");
	});
});
