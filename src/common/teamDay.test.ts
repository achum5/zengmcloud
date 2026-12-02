import { describe, expect, test } from "vitest";
import { PHASE } from "./constants.ts";
import { dayNumber } from "./calendarDates.ts";
import {
	teamDayCaption,
	moodOf,
	teamDayOf,
	type TeamDayGame,
	type TeamDayInput,
} from "./teamDay.ts";

// Team 0 (Boston) and its opponents: 1 Denver, 2 Los Angeles (Lakers), 3 Los
// Angeles (Clippers), 4 Utah.
const CITIES = ["Boston", "Denver", "Los Angeles", "Los Angeles", "Utah"];
const TEAMS = [
	{ region: "Boston", name: "Celtics" },
	{ region: "Denver", name: "Nuggets" },
	{ region: "Los Angeles", name: "Lakers" },
	{ region: "Los Angeles", name: "Clippers" },
	{ region: "Utah", name: "Jazz" },
];
const teamOf = (tid: number) => TEAMS[tid];

const N = (date: string) => dayNumber(date);
let gid = 0;
const game = (
	date: string,
	homeTid: number,
	awayTid: number,
	played = false,
	// (An even game's day is shootaround, an odd one's the locker room.)
	id = gid++,
): TeamDayGame => ({ gid: id, at: N(date), homeTid, awayTid, played });

const base = (over: Partial<TeamDayInput>): TeamDayInput => ({
	tid: 0,
	phase: PHASE.REGULAR_SEASON,
	dated: true,
	today: N("2026-01-10"),
	games: [],
	cityOf: (tid) => CITIES[tid]!,
	...over,
});

const caption = (over: Partial<TeamDayInput>) =>
	teamDayCaption(teamDayOf(base(over)), teamOf);

describe("teamDayOf", () => {
	test("a home game tonight is shootaround, or the locker room", () => {
		const games = [
			game("2026-01-07", 0, 4, true),
			game("2026-01-10", 0, 1, false, 100),
		];
		expect(teamDayOf(base({ games })).kind).toBe("shootaround");
		expect(caption({ games })).toBe("Shootaround · vs Nuggets tonight");
		const odd = [games[0]!, game("2026-01-10", 0, 1, false, 101)];
		expect(teamDayOf(base({ games: odd })).kind).toBe("lockerRoom");
		expect(caption({ games: odd })).toBe("Locker room · vs Nuggets tonight");
	});

	test("a road game tonight is the visitors' locker room, or shootaround there", () => {
		const games = [
			game("2026-01-07", 1, 0, true),
			game("2026-01-10", 1, 0, false, 101),
		];
		expect(teamDayOf(base({ games })).kind).toBe("lockerRoom");
		expect(caption({ games })).toBe(
			"Visitors' locker room · at Nuggets tonight",
		);
		const even = [games[0]!, game("2026-01-10", 1, 0, false, 100)];
		expect(teamDayOf(base({ games: even })).kind).toBe("shootaround");
		expect(caption({ games: even })).toBe("Shootaround · at Nuggets tonight");
	});

	test("the second night of a back-to-back skips shootaround", () => {
		const games = [
			game("2026-01-09", 4, 0, true),
			game("2026-01-10", 0, 1, false, 100),
		];
		const day = teamDayOf(base({ games }));
		expect(day.kind).toBe("lockerRoom");
		expect(day.b2b).toBe(true);
		expect(caption({ games })).toBe("Locker room · vs Nuggets tonight");
	});

	test("the day before a game in another city is the plane", () => {
		const games = [game("2026-01-08", 0, 4, true), game("2026-01-11", 1, 0)];
		expect(teamDayOf(base({ games })).kind).toBe("plane");
		expect(caption({ games })).toBe("Flying to Denver · at Nuggets tomorrow");
	});

	test("flying home after a road trip", () => {
		const games = [game("2026-01-08", 1, 0, true), game("2026-01-11", 0, 4)];
		expect(caption({ games })).toBe("Flying home · vs Jazz tomorrow");
	});

	test("the day before a game in the same city is practice", () => {
		const games = [game("2026-01-08", 2, 0, true), game("2026-01-11", 3, 0)];
		expect(teamDayOf(base({ games })).kind).toBe("practice");
	});

	test("two days before a game elsewhere is practice, with its weekday", () => {
		const games = [game("2026-01-08", 0, 4, true), game("2026-01-12", 1, 0)];
		expect(teamDayOf(base({ games })).kind).toBe("practice");
		// Jan 12, 2026 is a Monday.
		expect(caption({ games })).toBe("Practice · next: at Nuggets Monday");
	});

	test("away from its own city: a road game, or practice on the road", () => {
		const road = (games: TeamDayGame[]) => teamDayOf(base({ games })).road;
		expect(road([game("2026-01-10", 1, 0, false, 901)])).toBe(true);
		expect(
			teamDayOf(base({ games: [game("2026-01-10", 1, 0, false, 902)] })).city,
		).toBe("Denver");
		expect(road([game("2026-01-10", 0, 1, false, 903)])).toBeUndefined();
		// (In Denver after a game there, and in Los Angeles between two there.)
		expect(
			road([
				game("2026-01-08", 1, 0, true, 904),
				game("2026-01-12", 3, 0, false, 905),
			]),
		).toBe(true);
		const between = [
			game("2026-01-08", 2, 0, true, 906),
			game("2026-01-11", 3, 0, false, 907),
		];
		expect(road(between)).toBe(true);
		expect(teamDayOf(base({ games: between })).city).toBe("Los Angeles");
		// (At home, before a trip.)
		expect(
			road([
				game("2026-01-08", 0, 4, true, 908),
				game("2026-01-12", 1, 0, false, 909),
			]),
		).toBeUndefined();
	});

	test("a road opener is flown to the day before", () => {
		const games = [game("2026-01-11", 1, 0)];
		expect(teamDayOf(base({ games })).kind).toBe("plane");
	});

	test("a game being played live", () => {
		const games = [game("2026-01-10", 1, 0, false)];
		const day = teamDayOf(base({ games, liveGid: games[0]!.gid }));
		expect(day.kind).toBe("live");
		expect(caption({ games, liveGid: games[0]!.gid })).toBe(
			"Live · at Nuggets",
		);
	});

	test("the All-Star break, between its last game before and first after", () => {
		const games = [game("2026-02-12", 0, 4, true), game("2026-02-19", 1, 0)];
		const over = {
			games,
			today: N("2026-02-15"),
			allStar: N("2026-02-15"),
		};
		expect(teamDayOf(base(over)).kind).toBe("allStarBreak");
		// ...but not before its last game ahead of it.
		const before = [
			game("2026-02-08", 0, 4, true),
			game("2026-02-12", 0, 4),
			game("2026-02-19", 1, 0),
		];
		expect(
			teamDayOf(
				base({
					games: before,
					today: N("2026-02-10"),
					allStar: N("2026-02-15"),
				}),
			).kind,
		).toBe("practice");
	});

	test("its game last night, over: in the locker room after it", () => {
		const won: TeamDayGame = {
			...game("2026-01-09", 0, 1, true),
			pts: [112, 104],
		};
		const games = [won, game("2026-01-11", 4, 0)];
		const over = { games, lastNight: N("2026-01-09") };
		const day = teamDayOf(base(over));
		expect(day.kind).toBe("postgame");
		expect(day.game).toBe(won);
		expect(day.inNights).toBeUndefined();
		expect(day.road).toBeUndefined();
		expect(caption(over)).toBe("Postgame · W 112-104 vs Nuggets");
		// (Away: the visitors' room in their building.)
		const lost: TeamDayGame = {
			...game("2026-01-09", 1, 0, true),
			pts: [110, 99],
		};
		const away = { games: [lost], lastNight: N("2026-01-09") };
		expect(teamDayOf(base(away)).road).toBe(true);
		expect(teamDayOf(base(away)).city).toBe("Denver");
		expect(caption(away)).toBe("Postgame · L 99-110 at Nuggets");
		// (Tonight's game too, the second of a back-to-back: still last
		// night's, till tonight's is played.)
		const b2b = [won, game("2026-01-10", 0, 4, false, 100)];
		expect(
			teamDayOf(base({ games: b2b, lastNight: N("2026-01-09") })).kind,
		).toBe("postgame");
		// (Its game not the last night played: its day as before.)
		expect(
			teamDayOf(
				base({
					games: [won, game("2026-01-11", 1, 0)],
					lastNight: N("2026-01-10"),
				}),
			).kind,
		).toBe("plane");
		// (Being played live: live.)
		const live = game("2026-01-10", 0, 4, false, 100);
		expect(
			teamDayOf(
				base({ games: [won, live], lastNight: N("2026-01-09"), liveGid: 100 }),
			).kind,
		).toBe("live");
	});

	test("trade deadline day", () => {
		const games = [game("2026-02-05", 0, 1)];
		expect(
			teamDayOf(
				base({ games, today: N("2026-02-05"), tradeDeadline: N("2026-02-05") }),
			).kind,
		).toBe("tradeDeadline");
	});

	test("knocked out of the playoffs: exit interviews, then the season over", () => {
		const games = [game("2026-04-25", 1, 0, true)];
		const over = {
			games,
			phase: PHASE.PLAYOFFS,
			alive: false,
			today: N("2026-04-27"),
		};
		expect(teamDayOf(base({ ...over, lastNight: N("2026-04-25") })).kind).toBe(
			"exitInterviews",
		);
		expect(teamDayOf(base({ ...over, lastNight: N("2026-04-26") })).kind).toBe(
			"seasonOver",
		);
	});

	test("nothing from before its time", () => {
		const games = [
			game("2026-01-07", 0, 4, true),
			game("2026-01-10", 0, 1, false, 100),
		];
		// (No shootaround till 1971: the locker room that night.)
		expect(teamDayOf(base({ games, season: 1970 })).kind).toBe("lockerRoom");
		expect(teamDayOf(base({ games, season: 1971 })).kind).toBe("shootaround");
		expect(teamDayOf(base({ games, season: 1958 })).season).toBe(1958);
		// (No exit interviews till 1990: the season over.)
		const over = {
			games: [game("2026-04-25", 1, 0, true)],
			phase: PHASE.PLAYOFFS,
			alive: false,
			today: N("2026-04-27"),
			lastNight: N("2026-04-25"),
		};
		expect(teamDayOf(base({ ...over, season: 1989 })).kind).toBe("seasonOver");
		expect(teamDayOf(base({ ...over, season: 1990 })).kind).toBe(
			"exitInterviews",
		);
	});

	test("still in the playoffs: game days as in the season", () => {
		const games = [game("2026-04-25", 1, 0, true), game("2026-04-27", 1, 0)];
		expect(
			teamDayOf(
				base({
					games,
					phase: PHASE.PLAYOFFS,
					alive: true,
					today: N("2026-04-27"),
				}),
			).kind,
		).toBe("lockerRoom");
	});

	test("its last game: won or lost, by how many, the streak", () => {
		const scored = (
			date: string,
			homeTid: number,
			awayTid: number,
			pts: [number, number],
			playoffs = false,
		): TeamDayGame => ({
			...game(date, homeTid, awayTid, true),
			pts,
			...(playoffs ? { playoffs: true } : {}),
		});
		const next = game("2026-01-12", 0, 1, false, 100);
		expect(teamDayOf(base({ games: [next] })).last).toBeUndefined();
		const won = [
			scored("2026-01-03", 0, 4, [99, 101]),
			scored("2026-01-05", 0, 2, [110, 104]),
			scored("2026-01-07", 3, 0, [96, 108]),
			next,
		];
		expect(teamDayOf(base({ games: won })).last).toEqual({
			won: true,
			by: 12,
			streak: 2,
		});
		const lost = [...won.slice(0, 3), scored("2026-01-09", 0, 1, [88, 120])];
		expect(teamDayOf(base({ games: [...lost, next] })).last).toEqual({
			won: false,
			by: 32,
			streak: 1,
		});
		// (A game still being played live: no score, nothing of it.)
		const live = game("2026-01-10", 1, 0, false, 102);
		expect(
			teamDayOf(base({ games: [...lost, live], liveGid: 102 })).last,
		).toBeUndefined();
		expect(
			teamDayOf(
				base({
					games: [...lost, { ...live, played: false }],
					today: N("2026-01-11"),
				}),
			).last?.by,
		).toBe(32);
		// Knocked out: its exit interviews know the last one lost.
		const out = scored("2026-04-25", 1, 0, [112, 97], true);
		expect(
			teamDayOf(
				base({
					games: [out],
					phase: PHASE.PLAYOFFS,
					alive: false,
					today: N("2026-04-27"),
					lastNight: N("2026-04-25"),
				}),
			).last,
		).toEqual({ won: false, by: 15, streak: 1, playoffs: true });
		// Not in the offseason.
		expect(
			teamDayOf(base({ games: lost, phase: PHASE.DRAFT })).last,
		).toBeUndefined();
		// The win that took a series.
		const took = {
			...scored("2026-04-29", 0, 1, [104, 99], true),
			clinched: true,
		};
		expect(
			teamDayOf(
				base({
					games: [took],
					phase: PHASE.PLAYOFFS,
					alive: true,
					today: N("2026-05-03"),
					lastNight: N("2026-04-29"),
				}),
			).last,
		).toEqual({ won: true, by: 5, streak: 1, playoffs: true, clinched: true });
	});

	test("how they are after it", () => {
		expect(moodOf(undefined)).toBe("calm");
		expect(moodOf({ won: false, by: 3, streak: 2 })).toBe("calm");
		expect(moodOf({ won: false, by: 0, streak: 1 })).toBe("calm");
		expect(moodOf({ won: true, by: 3, streak: 2 })).toBe("happy");
		expect(moodOf({ won: true, by: 3, streak: 2, playoffs: true })).toBe(
			"happier",
		);
		expect(
			moodOf({ won: true, by: 3, streak: 2, playoffs: true, clinched: true }),
		).toBe("elated");
	});

	test("the offseason by phase", () => {
		const kind = (phase: TeamDayInput["phase"], champion = false) =>
			teamDayOf(base({ phase, champion })).kind;
		expect(kind(PHASE.DRAFT_LOTTERY)).toBe("draftLottery");
		expect(kind(PHASE.DRAFT_LOTTERY, true)).toBe("champions");
		expect(kind(PHASE.DRAFT)).toBe("draft");
		expect(kind(PHASE.AFTER_DRAFT)).toBe("workouts");
		expect(kind(PHASE.RESIGN_PLAYERS)).toBe("workouts");
		expect(kind(PHASE.FREE_AGENCY)).toBe("freeAgency");
		expect(kind(PHASE.PRESEASON)).toBe("trainingCamp");
		expect(kind(PHASE.FANTASY_DRAFT)).toBe("draft");
	});

	describe("off the NBA calendar (numbered days)", () => {
		const day = (
			at: number,
			homeTid: number,
			awayTid: number,
			played = false,
			id = gid++,
		): TeamDayGame => ({ gid: id, at, homeTid, awayTid, played });

		test("a road game after a game elsewhere is the plane, that day", () => {
			const games = [day(4, 0, 4, true), day(5, 1, 0)];
			const over = { games, dated: false, today: 5 };
			expect(teamDayOf(base(over)).kind).toBe("plane");
			expect(caption(over)).toBe("Flying to Denver · at Nuggets tonight");
		});

		test("home after a road game is shootaround: it flew back that night", () => {
			const games = [day(4, 1, 0, true), day(5, 0, 4, false, 100)];
			expect(teamDayOf(base({ games, dated: false, today: 5 })).kind).toBe(
				"shootaround",
			);
		});

		test("days running aren't back-to-backs", () => {
			const games = [day(4, 0, 4, true), day(5, 0, 1, false, 100)];
			expect(teamDayOf(base({ games, dated: false, today: 5 })).kind).toBe(
				"shootaround",
			);
		});

		test("the day after its game, the locker room after it", () => {
			const games = [day(4, 1, 0, true), day(5, 0, 4)];
			expect(
				teamDayOf(base({ games, dated: false, today: 5, lastNight: 4 })).kind,
			).toBe("postgame");
		});

		test("a second road game in the same city is the locker room", () => {
			const games = [day(4, 2, 0, true), day(5, 3, 0, false, 101)];
			expect(teamDayOf(base({ games, dated: false, today: 5 })).kind).toBe(
				"lockerRoom",
			);
		});
	});
});
