import { assert, test } from "vitest";
import { sidOfTid } from "../../../common/college.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { saveCollegeSchedule } from "../../../test/college/schedule.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { collegeCalendar, collegeWeekday } from "./calendar.ts";
import { makeEvents } from "./postseason.ts";
import { collegeRivalries, rivalriesFromFile } from "./rivalries.ts";
import {
	collegeShowcases,
	confLastRegularDay,
	NUM_GAMES,
	showcaseGames,
	showcaseOf,
} from "./schedule.ts";
import { confProfile } from "./calendar.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { makeSchools } from "./setup.ts";

// A whole season's schedule against the real D1 calendar (the audit in
// /mnt/project-files/college/calendar/ runs the same checks on simmed
// seasons).
test("a season like real Division I's", async () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	for (const season of [2027, 2031]) {
		g.setWithoutSavingToDB("season", season);
		await resetCache();
		const cal = collegeCalendar(season);
		const { eventDays } = makeEvents(schools, season);
		const schedule = await saveCollegeSchedule(schools, { eventDays });
		const cidOf = new Map(schools.map((s) => [s.sid, s.cid]));
		const ivy = COLLEGE_CONFERENCES.findIndex((c) => c.key === "IVY");
		const days = new Map<number, number[]>();
		const confGames = new Map<number, number>();
		const lastConf = new Map<number, { day: number; opp: number }>();
		for (const game of schedule) {
			const [h, a] = [sidOfTid(game.homeTid), sidOfTid(game.awayTid)];
			assert.isFalse(cal.noGames.has(game.day), "Dec 24-26");
			assert.isAtLeast(game.day, cal.opener);
			assert.isAtMost(game.day, cal.lastRegularDay);
			for (const [sid, opp] of [
				[h, a],
				[a, h],
			] as const) {
				days.set(sid, [...(days.get(sid) ?? []), game.day]);
				if (game.kind === "conf") {
					confGames.set(sid, (confGames.get(sid) ?? 0) + 1);
					if (game.day >= (lastConf.get(sid)?.day ?? 0)) {
						lastConf.set(sid, { day: game.day, opp });
					}
				}
			}
		}
		let short = 0;
		for (const s of schools) {
			const mine = [
				...(days.get(s.sid) ?? []),
				...(eventDays.get(s.sid) ?? []),
			];
			if (mine.length !== NUM_GAMES) {
				short += 1;
				assert.include([NUM_GAMES - 1, NUM_GAMES + 1], mine.length);
			}
			// A night off between games (events and the Ivy's Fridays and
			// Saturdays aside).
			const regular = [...(days.get(s.sid) ?? [])].sort((x, y) => x - y);
			if (s.cid !== ivy) {
				let b2b = 0;
				for (let i = 1; i < regular.length; i++) {
					if (regular[i]! - regular[i - 1]! <= 1) {
						b2b += 1;
					}
				}
				assert.isAtMost(b2b, 1, `${s.abbrev} back-to-backs`);
			}
			// Conference games as its conference's profile says.
			const n = schools.filter((t) => t.cid === s.cid).length;
			const conf = confs.find((c) => c.cid === s.cid)!;
			const profile = confProfile(conf, n);
			assert.strictEqual(confGames.get(s.sid), profile.games, s.abbrev);
			assert.isAtMost(
				lastConf.get(s.sid)!.day,
				confLastRegularDay(cal, profile),
			);
		}
		assert.isAtMost(short, 2);
		// Conference rivals: the last league game.
		for (const { sids } of collegeRivalries()) {
			const [a, b] = sids;
			if (cidOf.get(a) === cidOf.get(b) && lastConf.get(a)?.opp === b) {
				// On the conference's last weekend (its last night or the one before).
				const last = Math.max(
					...schools
						.filter((s) => s.cid === cidOf.get(a))
						.map((s) => lastConf.get(s.sid)!.day),
				);
				assert.isAtLeast(lastConf.get(a)!.day, last - 1, "finale");
			}
		}
		const finales = collegeRivalries().filter(
			({ sids: [a, b] }) =>
				cidOf.get(a) === cidOf.get(b) && lastConf.get(a)?.opp === b,
		).length;
		assert.isAtLeast(finales, 70);
	}
});

test("rivalries from a School Info file, by built-in abbreviation", () => {
	const list = rivalriesFromFile([
		{ schools: ["DUR", "CHH"], name: "Tobacco Road" },
		{ schools: ["LEX", "LOU"], when: "holiday", neutral: true },
		{ schools: ["XXX", "CHH"] },
	]);
	assert.strictEqual(list.length, 2);
	assert.strictEqual(list[0]!.name, "Tobacco Road");
	assert.isTrue(list[1]!.neutral);
});

// No school sits for weeks in the non-conference season (Alex 12-06: a first
// game on opening night, then nothing for about three weeks). Real 2025-26
// D1: no team went more than 15 days without a game before the exam lull
// (98% at 10 or less), and teams played 6-9 games in November (7.7 in the
// first four weeks). Every
// school's games, its early-season event nights counted, from opening night
// to its first league game, over a few seasons (the weekdays move about).
test("no long stretches without a game before league play", async () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	for (const season of [2026, 2028, 2029]) {
		g.setWithoutSavingToDB("season", season);
		await resetCache();
		const cal = collegeCalendar(season);
		const { eventDays } = makeEvents(schools, season);
		const schedule = await saveCollegeSchedule(schools, { eventDays });
		const days = new Map<number, number[]>();
		const firstConf = new Map<number, number>();
		for (const game of schedule) {
			for (const tid of [game.homeTid, game.awayTid]) {
				const sid = sidOfTid(tid);
				days.set(sid, [...(days.get(sid) ?? []), game.day]);
				if (game.kind === "conf") {
					firstConf.set(sid, Math.min(firstConf.get(sid) ?? 999, game.day));
				}
			}
		}
		for (const s of schools) {
			const mine = [
				...(days.get(s.sid) ?? []),
				...(eventDays.get(s.sid) ?? []),
			].sort((a, b) => a - b);
			assert.isAtMost(mine[0]! - cal.opener, 6, `${s.abbrev} first game`);
			const fourWeeks = mine.filter((day) => day < cal.opener + 28).length;
			assert.isAtLeast(fourWeeks, 4, `${s.abbrev} first four weeks' games`);
			const end = firstConf.get(s.sid) ?? cal.newYear;
			for (let i = 1; i < mine.length && mine[i - 1]! < end; i++) {
				const gap = mine[i]! - mine[i - 1]!;
				const where = `${s.abbrev} ${season}: nights ${mine[i - 1]}-${mine[i]}`;
				if (mine[i]! <= cal.examsFrom) {
					assert.isAtMost(gap, 10, where);
				} else {
					// Across the exams and Christmas.
					assert.isAtMost(gap, 16, where);
				}
			}
		}
	}
});

// Alex 12-06 (a Kentucky fan): "just not close to real life scheduling for
// Kentucky". Real power schools play through the exams (2025-26: 4 or 5
// games Dec 1-21, then about one in Christmas week), and the same big
// programs meet every year in showcases on a neutral floor.
test("December like real power schools', and the showcases", async () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	const tierOf = new Map(confs.map((c) => [c.cid, c.tier]));
	const power = schools.filter((s) => tierOf.get(s.cid) === 1);
	for (const season of [2026, 2027, 2028]) {
		g.setWithoutSavingToDB("season", season);
		await resetCache();
		const cal = collegeCalendar(season);
		const christmas = Math.min(...cal.noGames) + 1;
		const { eventDays } = makeEvents(schools, season);
		const schedule = await saveCollegeSchedule(schools, { eventDays });
		let early = 0;
		let late = 0;
		for (const s of power) {
			const tid = s.sid;
			const mine = schedule.filter(
				(game) =>
					sidOfTid(game.homeTid) === tid || sidOfTid(game.awayTid) === tid,
			);
			early += mine.filter(
				(game) => game.day > cal.feastWeek[1] && game.day <= christmas - 4,
			).length;
			late += mine.filter(
				(game) => game.day > christmas - 4 && game.day < cal.newYear,
			).length;
		}
		assert.isAtLeast(early / power.length, 3.9, `${season} Dec 1-21`);
		assert.isAtMost(late / power.length, 1.85, `${season} Christmas week`);
		// The night before the Christmas break is a quiet one.
		const eve = schedule.filter((game) => game.day === christmas - 2).length;
		const sat = schedule.filter(
			(game) =>
				game.day > cal.feastWeek[1] + 4 &&
				game.day < christmas - 2 &&
				collegeWeekday(season, game.day) === 6,
		).length;
		assert.isBelow(eve, sat / 3, `${season} night before the break`);

		for (const showcase of collegeShowcases()) {
			const { day, games } = showcaseGames(showcase, season);
			assert.strictEqual(games.length, 2);
			for (const [a, b] of games) {
				const game = schedule.find(
					(game) =>
						game.day === day &&
						[a, b].includes(sidOfTid(game.homeTid)) &&
						[a, b].includes(sidOfTid(game.awayTid)),
				);
				assert.isDefined(game, `${showcase.name} ${season}`);
				assert.isTrue(game!.neutralSite);
				assert.strictEqual(showcaseOf([a, b], day, season), showcase);
			}
		}
	}
});

// A file's showcase whose field changed (the CBS Sports Classic: Kansas in
// for St. John's from 2026-27) pairs that season itself, the turn after.
test("a showcase's own pairings for a season", () => {
	resetG();
	g.setWithoutSavingToDB("collegeTourneyNames", {
		showcases: [
			{
				name: "Showcase",
				schools: ["LAW", "LEX", "CHH", "COL"],
				when: "dec",
				seasons: {
					"2026": [
						["LEX", "QNS"],
						["CHH", "COL"],
					],
				},
			},
		],
	});
	const [showcase] = collegeShowcases();
	const sid = (abbrev: string) => BUILT_IN_ABBREVS.indexOf(abbrev);
	const pairs = (season: number) =>
		showcaseGames(showcase!, season)
			.games.map((pair) => [...pair].sort((x, y) => x - y).join("-"))
			.sort();
	const key = (a: string, b: string) =>
		[sid(a), sid(b)].sort((x, y) => x - y).join("-");
	assert.deepStrictEqual(
		pairs(2026),
		[key("LEX", "QNS"), key("CHH", "COL")].sort(),
	);
	assert.deepStrictEqual(
		pairs(2027),
		[key("LAW", "COL"), key("LEX", "CHH")].sort(),
	);
	assert.deepStrictEqual(
		pairs(2028),
		[key("LAW", "CHH"), key("LEX", "COL")].sort(),
	);
	const { day, games } = showcaseGames(showcase!, 2026);
	assert.strictEqual(showcaseOf(games[0]!, day, 2026), showcase);
});
