import { assert, test } from "vitest";
import { sidOfTid } from "../../../common/college.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { collegeCalendar } from "./calendar.ts";
import { makeEvents } from "./postseason.ts";
import { collegeRivalries, rivalriesFromFile } from "./rivalries.ts";
import {
	confLastRegularDay,
	makeCollegeSchedule,
	NUM_GAMES,
} from "./schedule.ts";
import { confProfile } from "./calendar.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { makeSchools } from "./setup.ts";

// A whole season's schedule against the real D1 calendar (the audit in
// /mnt/project-files/college/calendar/ runs the same checks on simmed
// seasons).
test("a season like real Division I's", () => {
	resetG();
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	for (const season of [2027, 2031]) {
		const cal = collegeCalendar(season);
		const { eventDays } = makeEvents(schools, season);
		const schedule = makeCollegeSchedule(schools, season * 100000, eventDays);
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
