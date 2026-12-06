import {
	freshSchoolSeason,
	putSchoolSeason,
} from "../../../test/college/schoolSeasons.ts";
import { assert, beforeEach, test } from "vitest";
import { putCollegeLine } from "../../../test/college/collegeLines.ts";
import { schoolTid } from "../../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type School,
} from "../../../common/collegeTypes.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player } from "../../../common/types.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import {
	AD_MAX_MOVE,
	adMove,
	gradeSeasons,
	nilBudgetOf,
} from "./athleticDirector.ts";
import {
	keepsSchoolSorted,
	leaveSchoolLineup,
	playingTimeOf,
	schoolLineupAction,
	sortSchoolRoster,
} from "./lineup.ts";
import { checkPromises, promiseTrust } from "./promises.ts";
import { genRosters, makeSchools } from "./setup.ts";
import { collegeLevelPlayers } from "./players.ts";

// Stage 11: a coach's own lineup, promises checked against it, and the
// athletic director's NIL budget moving with winning.

const SEASON = 2026;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(5);
	return () => {
		Math.random = realRandom;
	};
});

const setUp = async (numSchools: number) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	const { schools: all } = makeSchools();
	const schools = all
		.sort((a, b) => b.prestige - a.prestige)
		.filter((_, i) => i % Math.floor(all.length / numSchools) === 0)
		.slice(0, numSchools);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	for (const p of await genRosters(schools)) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	return schools;
};

const rosterOf = async (sid: number) =>
	(await collegeLevelPlayers()).filter((p) => p.school?.sid === sid);

test("lineup: on the players like BBGM, sorted unless the school's coach set it", async () => {
	const [s] = await setUp(4);
	const sid = s!.sid;
	const order = async () =>
		(await rosterOf(sid))
			.sort((a, b) => a.rosterOrder - b.rosterOrder)
			.map((p) => p.pid);

	// Computer school: BBGM's sort (team.rosterAutoSort), saved on the
	// players.
	await sortSchoolRoster(s);
	const sorted = await order();
	assert.deepEqual(
		(await rosterOf(sid)).map((p) => p.rosterOrder).sort((a, b) => a - b),
		sorted.map((_, i) => i),
	);

	// Not coached: a lineup set some other way is sorted again.
	const reversed = [...sorted].reverse();
	for (const [i, pid] of reversed.entries()) {
		(await idb.cache.players.get(pid))!.rosterOrder = i;
	}
	s!.keepRosterSorted = false;
	assert.isTrue(keepsSchoolSorted(s));
	await sortSchoolRoster(s);
	assert.deepEqual(await order(), sorted);

	g.setWithoutSavingToDB("collegeUserSids", [sid]);
	g.setWithoutSavingToDB("userSid", sid);
	s!.keepRosterSorted = true;
	await idb.cache.schools.put(s!);

	// Through the roster page's actions: the order on the players, kept.
	await schoolLineupAction({ type: "order", pids: reversed });
	assert.deepEqual(await order(), reversed);
	const saved = (await idb.cache.schools.get(sid))!;
	assert.isFalse(saved.keepRosterSorted);
	assert.isFalse(keepsSchoolSorted(saved));
	await sortSchoolRoster(saved);
	assert.deepEqual(await order(), reversed);

	await schoolLineupAction({
		type: "playingTime",
		pid: reversed[0]!,
		ptModifier: 0,
	});
	const benched = (await idb.cache.players.get(reversed[0]!))!;
	assert.strictEqual(benched.ptModifier, 0);
	assert.strictEqual(playingTimeOf(saved, benched), 0);
	// (A computer school's minutes are 1, as processTeam makes a CPU team's.)
	assert.strictEqual(playingTimeOf(undefined, benched), 1);

	await schoolLineupAction({ type: "keepSorted", sid, keepSorted: true });
	assert.isTrue((await idb.cache.schools.get(sid))!.keepRosterSorted);
	assert.deepEqual(await order(), sorted);
	await schoolLineupAction({ type: "resetPlayingTime", sid });
	assert.strictEqual((await idb.cache.players.get(reversed[0]!))!.ptModifier, 1);

	// He leaves (the draft, the portal): end of the next bench, normal
	// minutes.
	benched.ptModifier = 0.75;
	leaveSchoolLineup(benched);
	assert.strictEqual(benched.rosterOrder, 666);
	assert.strictEqual(benched.ptModifier, 1);

	// Someone else's school.
	const [, other] = await idb.cache.schools.getAll();
	let threw = false;
	try {
		await schoolLineupAction({ type: "autoSort", sid: other!.sid });
	} catch {
		threw = true;
	}
	assert.isTrue(threw);
});

test("promises: checked against starts and minutes; broken ones cost trust", async () => {
	const [s] = await setUp(4);
	const sid = s!.sid;
	const roster = (await rosterOf(sid)).sort((a, b) => b.value - a.value);
	const starter = roster[0]!;
	const benched = roster.at(-1)!;
	for (const [i, p] of [starter, benched].entries()) {
		p.collegePromises = [
			{ type: "starter", tid: schoolTid(sid), season: SEASON },
		];
		await idb.cache.players.put(p);
		const gp = 30;
		await putCollegeLine({
			pid: p.pid,
			sid,
			season: SEASON,
			values: {
				gp,
				...Object.fromEntries(
					COLLEGE_BOX_STATS.map((key, j) => [
						key,
						COLLEGE_BOX_STATS.map((key) =>
							key === "gs" ? (i === 0 ? gp : 3) : key === "min" ? gp * 10 : 0,
						)[j] ?? 0,
					]),
				),
			},
		});
	}
	await checkPromises(SEASON);
	const status = async (pid: number) =>
		(await idb.cache.players.get(pid))!.collegePromises![0]!.status;
	assert.strictEqual(await status(starter.pid), "kept");
	assert.strictEqual(await status(benched.pid), "broken");
	// -0.15 + 0.05 from full trust.
	assert.closeTo(promiseTrust(await idb.cache.schools.get(sid)), 0.85, 1e-9);

	// Checked once.
	await checkPromises(SEASON);
	assert.closeTo(promiseTrust(await idb.cache.schools.get(sid)), 0.85, 1e-9);
});

test("athletic director: winning more than expected raises the budget, up to 40%", async () => {
	const schools = await setUp(40);
	const byPrestige = [...schools].sort((a, b) => b.prestige - a.prestige);
	const top = byPrestige[0]!;
	const bottom = byPrestige.at(-1)!;
	const budgetsBefore = new Map(schools.map((s) => [s.sid, nilBudgetOf(s)]));

	for (const s of schools) {
		const ss = freshSchoolSeason(SEASON, s.sid, s.cid, s.prestige);
		// Bigger programs win more, as they should...
		const pct = 0.3 + (0.4 * s.prestige) / 100;
		ss.won = Math.round(30 * pct);
		ss.lost = 30 - ss.won;
		// ...except the biggest loses and the smallest wins it all.
		if (s.sid === top.sid) {
			ss.won = 8;
			ss.lost = 22;
		}
		if (s.sid === bottom.sid) {
			ss.won = 28;
			ss.lost = 4;
			ss.playoffRoundsWon = 6;
			ss.confTourneyWon = true;
		}
		await putSchoolSeason(ss);
	}
	await gradeSeasons(SEASON);
	await gradeSeasons(SEASON);

	const after = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s]),
	);
	const topNow = after.get(top.sid)!;
	const bottomNow = after.get(bottom.sid)!;
	assert.strictEqual(bottomNow.adGrades!.length, 1);
	assert.isBelow(nilBudgetOf(topNow), budgetsBefore.get(top.sid)!);
	assert.isAbove(nilBudgetOf(bottomNow), budgetsBefore.get(bottom.sid)!);
	for (const s of after.values()) {
		assert.isAtMost(Math.abs(adMove(s)), AD_MAX_MOVE);
	}
	// Prestige still decides who's rich.
	assert.isAbove(nilBudgetOf(topNow), nilBudgetOf(bottomNow));

	// The most it can move.
	const huge: Pick<School, "adGrades"> = {
		adGrades: [1, 2, 3].map((i) => ({
			season: SEASON - i,
			wins: 1,
			postseason: 10,
			grade: 20,
		})),
	};
	assert.closeTo(adMove(huge), AD_MAX_MOVE, 1e-6);
});
