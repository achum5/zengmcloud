import { sidOfTid } from "../../../common/college.ts";
import { assert, test } from "vitest";
import { saveCollegeSchedule } from "../../../test/college/schedule.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { makeSchools } from "./setup.ts";
import {
	bracketOfPlaced,
	bracketOrder,
	ladderSlots,
	makeEvents,
	nextMatchups,
	pickSecond24,
	placeNational,
	secondField,
} from "./postseason.ts";
import { builtInConfKey } from "./calendar.ts";
import { collegePlayoffRow } from "../../../common/collegePlayoffSeries.ts";
import type { BracketGame } from "../../../common/collegeTypes.ts";
import { NUM_GAMES } from "./schedule.ts";
import { collegeCalendar } from "./calendar.ts";

test("bracket order: 1 v last, and the top two seeds meet only in the final", () => {
	assert.deepEqual(bracketOrder(4), [1, 4, 2, 3]);
	assert.deepEqual(bracketOrder(8), [1, 8, 4, 5, 2, 7, 3, 6]);
	const order16 = bracketOrder(16);
	assert.isBelow(order16.indexOf(1), 8);
	assert.isAtLeast(order16.indexOf(2), 8);
});

test("early-season events: 4 or 8 teams, nobody in two, no conference mates", async () => {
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
	g.setWithoutSavingToDB("season", 2026);
	await resetCache();
	const schedule = await saveCollegeSchedule(schools, { eventDays });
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

test("next round as the pros' (BBGM's getNextRoundMatchups): bracket order, better seed first, byes past nobody, regions as conferences", async () => {
	const t = (tid: number, seed: number) => ({ tid, cid: 0, seed, won: 0 });
	const nobody = { tid: -1, cid: -1, seed: 0, won: 0 };
	const pairs = (
		list: Awaited<ReturnType<typeof nextMatchups>>,
	): (number | undefined)[][] => list.map((m) => [m.home.tid, m.away?.tid]);
	// A ladder: the 1 seed past a nobody place (a bye), 5 v 4 (4 first).
	assert.deepEqual(
		pairs(
			await nextMatchups(
				[t(1, 1), nobody, t(5, 5), t(4, 4), nobody, nobody],
				false,
			),
		),
		[
			[1, undefined],
			[4, 5],
			[-1, undefined],
		],
	);
	// The national semifinals: regions meet, the better seed first, two 1
	// seeds the upper half's first.
	assert.deepEqual(
		pairs(await nextMatchups([t(10, 1), t(20, 1), t(30, 3), t(40, 2)], true)),
		[
			[10, 20],
			[40, 30],
		],
	);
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

test("national tournament nights: pods split over Thursday and Friday in every region, as the real one", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));
	const scores = new Map(schools.map((s) => [s.sid, s.prestige]));
	const confChampions = confs.map(
		(conf) =>
			schools
				.filter((s) => s.cid === conf.cid)
				.sort((a, b) => b.prestige - a.prestige)[0]!.sid,
	);
	for (const field of [76, 68]) {
		g.setWithoutSavingToDB("collegeTourneyTeams", field);
		for (let season = 2027; season < 2047; season++) {
			const { placed } = placeNational(confChampions, scores, cidBySid);
			const bracket = bracketOfPlaced(season, placed, -1);
			const nights = collegeCalendar(season).national;
			const [opening, first, second, sweet, elite, semis, final] =
				bracket.rounds as BracketGame[][];
			const regionOf = (round: BracketGame[], i: number) =>
				Math.floor(i / (round.length / 4));

			// The round of 64: 16 games each night, every region both nights,
			// one region with 3 of its 4 pods Thursday, one with 1, two with 2.
			assert.strictEqual(
				first!.filter((game) => game.day === nights[1]![0]).length,
				16,
			);
			assert.strictEqual(
				first!.filter((game) => game.day === nights[1]![1]).length,
				16,
			);
			const thursdayPods = [0, 1, 2, 3].map(
				(r) =>
					first!.filter(
						(game, i) =>
							regionOf(first!, i) === r && game.day === nights[1]![0],
					).length / 2,
			);
			assert.deepEqual(
				[...thursdayPods].sort(),
				[1, 2, 2, 3],
				`${season} ${thursdayPods}`,
			);
			for (let i = 0; i < 32; i += 2) {
				// A pod's two games the same night, its round of 32 game two
				// nights later.
				assert.strictEqual(first![i]!.day, first![i + 1]!.day);
				assert.strictEqual(second![i / 2]!.day, first![i]!.day + 2);
			}
			// A 1 seed each night.
			const oneSeedNights = new Set([0, 8, 16, 24].map((i) => first![i]!.day));
			assert.strictEqual(oneSeedNights.size, 2);

			// Regionals: two regions Thursday-Saturday, two Friday-Sunday.
			const regionalNight = [0, 1, 2, 3].map((r) => sweet![2 * r]!.day);
			assert.deepEqual(
				[...regionalNight].sort(),
				[nights[3]![0], nights[3]![0], nights[3]![1], nights[3]![1]].sort(),
			);
			for (const [i, game] of sweet!.entries()) {
				assert.strictEqual(game.day, regionalNight[regionOf(sweet!, i)]);
			}
			for (const [i, game] of elite!.entries()) {
				assert.strictEqual(game.day, regionalNight[i]! + 2);
			}
			assert.isTrue(semis!.every((game) => game.day === nights[5]![0]));
			assert.strictEqual(final![0]!.day, nights[6]![0]);

			// Opening games: half each night, a Wednesday winner never plays
			// Thursday.
			assert.strictEqual(opening!.length, field - 64);
			assert.strictEqual(
				opening!.filter((game) => game.day === nights[0]![0]).length,
				Math.ceil(opening!.length / 2),
			);
			for (const [k, game] of first!.entries()) {
				for (const slot of game.slots) {
					if (slot.from) {
						assert.isAtMost(opening![slot.from.game]!.day, game.day - 2);
						assert.strictEqual(opening![slot.from.game]!.region, game.region);
						assert.isAtLeast(k, 0);
					}
				}
			}

			// The row keeps each matchup's night.
			const row = collegePlayoffRow(bracket, season, (sid) =>
				cidBySid.get(sid)!,
			);
			const { gameNights } = row.college;
			assert.isDefined(gameNights);
			for (let r = 1; r < bracket.rounds.length; r++) {
				for (const [i, game] of bracket.rounds[r]!.entries()) {
					assert.strictEqual(
						row.college.nights![r]![gameNights![r]![i]!],
						game.day,
					);
				}
			}
			for (const [k, game] of first!.entries()) {
				for (const [j, slot] of game.slots.entries()) {
					if (slot.from) {
						assert.strictEqual(
							row.college.nights![0]![gameNights![0]![2 * k + j]!],
							opening![slot.from.game]!.day,
						);
					}
				}
			}
		}
	}
	g.setWithoutSavingToDB("collegeTourneyTeams", 76);
});

test("the season simulations' field (fieldOnly) is the one a full placing picks, ties and all", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));
	const confChampions = confs.map(
		(conf) => schools.filter((s) => s.cid === conf.cid).at(-1)!.sid,
	);
	for (const field of [76, 68]) {
		g.setWithoutSavingToDB("collegeTourneyTeams", field);
		// Scores in whole points (many ties, the bubble among them) and
		// spread out.
		for (const scoreOf of [
			(prestige: number) => Math.round(prestige / 4),
			(prestige: number, sid: number) => prestige + (sid % 7) * 0.01,
		]) {
			const scores = new Map(
				schools.map((s) => [s.sid, scoreOf(s.prestige, s.sid)]),
			);
			const full = placeNational(confChampions, scores, cidBySid);
			const fieldOnly = placeNational(confChampions, scores, cidBySid, {
				fieldOnly: true,
			});
			assert.deepEqual(fieldOnly.placed, full.placed);
			assert.deepEqual(fieldOnly.atLarge, full.atLarge);
			assert.isAbove(full.out.length, 0);
			assert.deepEqual(fieldOnly.out, []);
		}
	}
	g.setWithoutSavingToDB("collegeTourneyTeams", 76);
});

test("the 2027 Invitational: 24 teams, first four out on top, exempt bids, champions ranked 125th or better", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const cidBySid = new Map(schools.map((s) => [s.sid, s.cid]));
	const scores = new Map(
		schools.map((s) => [s.sid, s.prestige + (s.sid % 7) * 0.01]),
	);
	const confChampions = confs.map(
		(conf) =>
			schools
				.filter((s) => s.cid === conf.cid)
				.sort((a, b) => scores.get(b.sid)! - scores.get(a.sid)!)[0]!.sid,
	);
	g.setWithoutSavingToDB("collegeTourneyTeams", 76);
	const { placed, out } = placeNational(confChampions, scores, cidBySid);
	const inNational = new Set(
		[...placed.values()].flatMap((entry) => entry.sids),
	);
	// Regular season champions: each conference's second best (its
	// tournament won by the best).
	const regularChampions = confs.map(
		(conf) =>
			schools
				.filter((s) => s.cid === conf.cid)
				.sort((a, b) => scores.get(b.sid)! - scores.get(a.sid)!)[1]!.sid,
	);
	const { teams, hosts } = pickSecond24({
		firstOut: out,
		inNational,
		scores,
		em: new Map(),
		cidBySid,
		confKeyOf: builtInConfKey,
		regularChampions,
	});
	assert.strictEqual(teams.length, 24);
	assert.strictEqual(new Set(teams).size, 24);
	assert.isFalse(teams.some((sid) => inNational.has(sid)));
	// The first four out are the top four seeds.
	assert.deepEqual(teams.slice(0, 4), out.slice(0, 4));
	// Exempt bids: one for each of 10 conferences, two for the ACC and SEC
	// (where they have teams left).
	const exemptBy = new Map<string, number>();
	for (const sid of hosts) {
		const key = builtInConfKey(cidBySid.get(sid)!)!;
		exemptBy.set(key, (exemptBy.get(key) ?? 0) + 1);
		assert.include(teams, sid);
	}
	assert.strictEqual(exemptBy.size, 10);
	assert.strictEqual(exemptBy.get("ACC"), 2);
	assert.strictEqual(exemptBy.get("SEC"), 2);
	// A regular season champion ranked 125th or better is in, one ranked
	// lower isn't (unless at large).
	const rank = new Map(
		[...scores.keys()]
			.sort((a, b) => scores.get(b)! - scores.get(a)!)
			.map((sid, i) => [sid, i + 1]),
	);
	for (const sid of regularChampions) {
		if (!inNational.has(sid) && rank.get(sid)! <= 125) {
			assert.include(teams, sid);
		}
	}
	assert.isTrue(
		regularChampions.some(
			(sid) =>
				!inNational.has(sid) && rank.get(sid)! > 125 && !teams.includes(sid),
		),
	);

	// The field by season: 32 before 2027 (its own day's), 24 from.
	g.setWithoutSavingToDB("collegeSecondTourneyField", 24);
	assert.strictEqual(secondField(2026), 32);
	assert.strictEqual(secondField(2027), 24);
	g.setWithoutSavingToDB("collegeSecondTourneyField", 32);
	assert.strictEqual(secondField(2030), 32);
	// Semifinals on the Tuesday of Final Four week from 2027 (Mar 30), the
	// final Sunday Apr 4.
	const c = collegeCalendar(2027);
	assert.strictEqual(c.second[3]![0], c.titleGame - 6);
	assert.strictEqual(c.second[4]![0], c.titleGame - 1);
});
