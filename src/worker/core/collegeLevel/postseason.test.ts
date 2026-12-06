import { sidOfTid } from "../../../common/college.ts";
import { assert, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { makeSchools } from "./setup.ts";
import { bracketOrder, ladderSlots, makeEvents } from "./postseason.ts";
import { makeCollegeSchedule, NUM_GAMES } from "./schedule.ts";
import { collegeCalendar } from "./calendar.ts";

test("bracket order: 1 v last, and the top two seeds meet only in the final", () => {
	assert.deepEqual(bracketOrder(4), [1, 4, 2, 3]);
	assert.deepEqual(bracketOrder(8), [1, 8, 4, 5, 2, 7, 3, 6]);
	const order16 = bracketOrder(16);
	assert.isBelow(order16.indexOf(1), 8);
	assert.isAtLeast(order16.indexOf(2), 8);
});

test("early-season events: 4 or 8 teams, nobody in two, no conference mates", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const { brackets, eventDays } = makeEvents(schools, 2026);
	const { thanksgiving, noGames } = collegeCalendar(2026);
	assert.isAbove(brackets.length, 20);
	// Every event has its own name.
	assert.strictEqual(
		new Set(brackets.map((bracket) => bracket.name)).size,
		brackets.length,
	);
	const seen = new Set<number>();
	const cidOf = new Map(schools.map((s) => [s.sid, s.cid]));
	for (const bracket of brackets) {
		const sids = bracket.rounds[0]!.flatMap((game) =>
			game.slots.map((slot) => slot.sid!),
		);
		assert.include([4, 8], sids.length);
		// Everyone plays every day: 2 or 3 games.
		assert.strictEqual(bracket.rounds.length, Math.log2(sids.length));
		for (const round of bracket.rounds) {
			assert.strictEqual(round.length, sids.length / 2);
			for (const game of round) {
				// Two weeks before Thanksgiving through Christmas week.
				assert.isAtLeast(game.day, thanksgiving - 14);
				assert.isAtMost(game.day, Math.min(...noGames) - 1);
			}
		}
		for (const sid of sids) {
			assert.isFalse(seen.has(sid));
			seen.add(sid);
			assert.strictEqual(eventDays.get(sid)!.length, bracket.rounds.length);
		}
		assert.strictEqual(
			new Set(sids.map((sid) => cidOf.get(sid))).size,
			sids.length,
		);
	}

	// The rest of the schedule makes up a full season around the event
	// nights.
	const schedule = makeCollegeSchedule(schools, 2026 * 100000, eventDays);
	const games = new Map<number, number>();
	for (const game of schedule) {
		for (const sid of [game.homeTid, game.awayTid].map(sidOfTid)) {
			games.set(sid, (games.get(sid) ?? 0) + 1);
			const days = eventDays.get(sid) ?? [];
			assert.isFalse(days.some((day) => Math.abs(day - game.day) <= 1));
		}
	}
	let full = 0;
	for (const s of schools) {
		if (
			(games.get(s.sid) ?? 0) + (eventDays.get(s.sid)?.length ?? 0) ===
			NUM_GAMES
		) {
			full += 1;
		}
	}
	assert.isAtLeast(full, schools.length - 1);
});

test("ladder brackets: top 4 straight to the quarterfinals", () => {
	// 16 teams (Big 12 style): 9-16 play first, 5-8 next, 1-4 in the
	// quarterfinals.
	const slots = ladderSlots(16, 5);
	assert.strictEqual(slots.length, 32);
	assert.deepEqual(slots.slice(0, 8), [1, 0, 0, 0, 8, 0, 9, 16]);
	// 15 teams (Big Ten): seed 9 waits a round, 10-15 play first.
	const fifteen = ladderSlots(15, 5);
	assert.deepEqual(fifteen.slice(4, 8), [8, 0, 9, 0]);
	assert.sameMembers(
		fifteen.filter((seed) => seed > 0),
		Array.from({ length: 15 }, (_, i) => i + 1),
	);
});

test("a School Info file's events: its names, sizes and weeks, best schools to the first", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	g.setWithoutSavingToDB("collegeTourneyNames", {
		events: [
			{ name: "Big Island Invitational", size: 8, when: "feast" },
			{ name: "Harbor Duo", size: 4, when: "early" },
			{ name: "Holiday Eight", size: 8, when: "xmas" },
			{ name: "Holiday Four", size: 4, when: "xmas" },
		],
	});
	const { brackets } = makeEvents(schools, 2026);
	const { thanksgiving, noGames } = collegeCalendar(2026);
	const xmasWeek = Math.min(...noGames) - 6;
	assert.deepEqual(
		brackets.map((b) => [b.name, b.rounds[0]!.length * 2]),
		[
			["Big Island Invitational", 8],
			["Harbor Duo", 4],
			["Holiday Eight", 8],
			["Holiday Four", 4],
		],
	);
	const days = (i: number) => brackets[i]!.rounds.map((r) => r[0]!.day);
	assert.isTrue(days(0).every((d) => Math.abs(d - thanksgiving) <= 3));
	assert.isTrue(days(1).every((d) => d < thanksgiving - 3));
	assert.isTrue(days(2).every((d) => d >= xmasWeek && d < xmasWeek + 6));
	assert.isTrue(days(3).every((d) => d >= xmasWeek && d < xmasWeek + 6));
	const prestige = new Map(schools.map((s) => [s.sid, s.prestige]));
	const mean = (i: number) => {
		const sids = brackets[i]!.rounds[0]!.flatMap((game) =>
			game.slots.map((slot) => slot.sid!),
		);
		return sids.reduce((sum, sid) => sum + prestige.get(sid)!, 0) / sids.length;
	};
	assert.isAbove(mean(0), mean(2));
	g.setWithoutSavingToDB("collegeTourneyNames", undefined);
});
