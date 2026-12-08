import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { homeState } from "../../../common/college.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import {
	collegeWork,
	DAYS_PER_WEEK,
	effortInterest,
	getRecruits,
	interestIn,
	interestParts,
	landingOdds,
	LAST_WEEK,
	loadSchoolCtxs,
	recruitingTick,
	ROSTER_MAX,
	schoolRecruitAction,
	scoutProgress,
	signingDay,
	signLeftovers,
	startRecruitingClass,
	type SchoolCtx,
} from "./recruiting.ts";
import { classSizeFor, genRosters, makeSchools, ROSTER_SIZE } from "./setup.ts";
import type { Player } from "../../../common/types.ts";
import type { Recruit } from "../../../common/collegeTypes.ts";
import { collegeLevelPlayers } from "./players.ts";

// A high school class recruited over a season and signed: computer schools
// keep the best players at the biggest programs, nobody over the roster
// limit, and a coach's work moves a kid.

const SEASON = 2026;
const NUM_SCHOOLS = 80;

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	// (No relatives: no database to find them in - relatives.ts.)
	g.setWithoutSavingToDB("sonRate", 0);
	g.setWithoutSavingToDB("brotherRate", 0);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	const { schools: all } = makeSchools();
	// A spread of programs, big to small.
	const schools = all
		.sort((a, b) => b.prestige - a.prestige)
		.filter((_, i) => i % Math.floor(all.length / NUM_SCHOOLS) === 0)
		.slice(0, NUM_SCHOOLS);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	const players = await genRosters(schools);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	return schools;
};

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(7);
	return () => {
		Math.random = realRandom;
	};
});

test(
	"a class is recruited and signed, the best players at the biggest programs",
	{
		timeout: 120_000,
	},
	async () => {
		const schools = await setUp();
		await startRecruitingClass();
		const recruits = await getRecruits();
		assert.strictEqual(recruits.length, classSizeFor(schools.length));
		// Stars mean something: 4-stars are clearly better than 2-stars, not
		// all cut to the same ovr as non-pros used to be.
		const ovrByStars: Record<number, number[]> = {};
		for (const p of recruits) {
			(ovrByStars[p.recruit!.stars] ??= []).push(p.ratings.at(-1)!.ovr);
		}
		const meanOvr = (xs: number[] = []) =>
			xs.reduce((a, b) => a + b, 0) / Math.max(1, xs.length);
		assert.isAbove(meanOvr(ovrByStars[4]), meanOvr(ovrByStars[2]) + 3);
		assert.isAbove(meanOvr(ovrByStars[3]), meanOvr(ovrByStars[2]) + 1);
		for (const p of recruits) {
			assert.strictEqual(SEASON - p.born.year, 18);
			// His ratings are his freshman season's, dated it.
			assert.strictEqual(p.ratings.at(-1)!.season, SEASON + 1);
			assert.isUndefined(p.school);
		}
		assert.isAbove(
			recruits.filter((p) => p.recruit!.suitors.length > 0).length,
			recruits.length * 0.95,
		);

		// Nobody commits past a school's open scholarships.
		await recruitingTick(LAST_WEEK * DAYS_PER_WEEK);
		assert.strictEqual(g.get("collegeRecruitWeek"), LAST_WEEK);
		const { ctxs } = await loadSchoolCtxs();
		const commits = new Map<number, number>();
		for (const p of await getRecruits()) {
			const sid = p.recruit!.committed;
			if (sid !== undefined) {
				commits.set(sid, (commits.get(sid) ?? 0) + 1);
			}
		}
		for (const [sid, n] of commits) {
			assert.isAtMost(n, ctxs.get(sid)!.open, `school ${sid}`);
		}
		const totalOpen = [...ctxs.values()].reduce((a, s) => a + s.open, 0);
		const committed = [...commits.values()].reduce((a, b) => a + b, 0);
		assert.isAbove(committed, totalOpen * 0.8);

		// Seniors out of eligibility leave, then signing day.
		for (const p of await collegeLevelPlayers()) {
			if (p.school && SEASON - p.school.year0 + 1 >= 5) {
				p.school.exit = "graduated";
				p.tid = PLAYER.RETIRED;
				await idb.cache.players.put(p);
			}
		}
		await signingDay();
		assert.isUndefined(g.get("collegeRecruitWeek"));
		// The rest once the transfer portal has closed (the preseason).
		await signLeftovers(SEASON);
		assert.lengthOf(await getRecruits(), 0);

		const roster = new Map<number, number>();
		const prestigeOf = new Map(schools.map((s) => [s.sid, s.prestige]));
		const signedPrestige: Record<number, number[]> = {};
		for (const p of await collegeLevelPlayers()) {
			if (!p.school || p.school.exit) {
				continue;
			}
			roster.set(p.school.sid, (roster.get(p.school.sid) ?? 0) + 1);
			if (p.school.recruited) {
				assert.strictEqual(p.school.year0, SEASON + 1);
				// His recruitment, kept on him (p.recruitments): where he
				// signed and the schools after him, that one first.
				const kept = p.recruitments!.at(-1)!;
				assert.strictEqual(kept.season, SEASON);
				assert.isUndefined(kept.transfer);
				assert.strictEqual(kept.sid, p.school.sid);
				assert.strictEqual(kept.stars, p.school.stars);
				assert.isDefined(kept.rank);
				if (!kept.late) {
					assert.strictEqual(kept.schools[0]?.sid, p.school.sid);
					assert.include(
						kept.moves.filter((m) => m.type === "commit").map((m) => m.sid),
						p.school.sid,
					);
				}
				(signedPrestige[p.school.stars!] ??= []).push(
					prestigeOf.get(p.school.sid)!,
				);
			}
		}
		for (const [sid, n] of roster) {
			assert.isAtMost(n, ROSTER_MAX, `school ${sid}`);
		}
		const mean = (xs: number[] = []) =>
			xs.reduce((a, b) => a + b, 0) / Math.max(1, xs.length);
		const top = mean([
			...(signedPrestige[5] ?? []),
			...(signedPrestige[4] ?? []),
		]);
		const low = mean([
			...(signedPrestige[2] ?? []),
			...(signedPrestige[1] ?? []),
		]);
		assert.isAbove(top, low + 10);
		// Rosters full again for next season.
		const full = [...roster.values()].filter((n) => n >= ROSTER_SIZE).length;
		assert.isAbove(full, schools.length * 0.9);
	},
);

test("a coach's list, offers and visits", { timeout: 120_000 }, async () => {
	const schools = await setUp();
	const small = schools.at(-1)!;
	assert.deepInclude(
		await schoolRecruitAction({ type: "coach", sid: small.sid }),
		{},
	);
	assert.strictEqual(g.get("userSid"), small.sid);
	assert.deepEqual(g.get("collegeUserSids"), [small.sid]);

	await startRecruitingClass();
	const school = await idb.cache.schools.get(small.sid);
	// Starts with the kids it's already in on.
	assert.isAbove(school!.recruiting!.targets.length, 0);

	const star = (await getRecruits()).sort(
		(a, b) => a.recruit!.rank - b.recruit!.rank,
	)[0]!;
	assert.isUndefined(
		(await schoolRecruitAction({ type: "add", pid: star.pid, priority: 3 }))
			.error,
	);
	assert.isDefined(
		(await schoolRecruitAction({ type: "visit", pid: star.pid })).error,
		"no visit before an offer",
	);
	assert.isDefined(
		(await schoolRecruitAction({ type: "offer", pid: star.pid, nil: 1e9 }))
			.error,
		"more NIL than the class has",
	);
	assert.isUndefined(
		(
			await schoolRecruitAction({
				type: "offer",
				pid: star.pid,
				nil: 0,
			})
		).error,
	);
	assert.isUndefined(
		(await schoolRecruitAction({ type: "visit", pid: star.pid })).error,
	);
	// The offer is a move in his recruitment (kept on him once it's over).
	assert.deepInclude(
		(await idb.cache.players.get(star.pid))!.recruit!.moves ?? [],
		{ week: 1, type: "offer", sid: small.sid, nil: 0 },
	);

	const before = (await idb.cache.players.get(star.pid))!.recruit!;
	const mine = before.suitors.find((x) => x.sid === small.sid)!;
	const { ctxs } = await loadSchoolCtxs();
	const start = interestIn(before, mine, 0, ctxs.get(small.sid));
	assert.strictEqual(scoutProgress(before, small.sid), 0);

	await recruitingTick(4 * DAYS_PER_WEEK);
	const after = (await idb.cache.players.get(star.pid))!.recruit!;
	assert.isAbove(after.coached![small.sid]!.effort, 0);
	assert.strictEqual(scoutProgress(after, small.sid), 1);
	assert.isAbove(
		interestIn(after, mine, 4, ctxs.get(small.sid)),
		start + effortInterest(after.coached![small.sid]!.effort) - 0.01,
	);

	// The page's mood is the same interest, part by part.
	const { ctxs: ctxsNow } = await loadSchoolCtxs();
	for (const p of (await getRecruits()).slice(0, 40)) {
		for (const suitor of p.recruit!.suitors) {
			const ctx = ctxsNow.get(suitor.sid)!;
			const parts = interestParts(
				p.recruit!,
				suitor,
				4,
				ctx,
				p.ratings.at(-1)!.ovr,
				homeState(p.born.loc),
			);
			assert.closeTo(
				40 + parts.reduce((sum, x) => sum + x.amount, 0),
				interestIn(p.recruit!, suitor, 4, ctx),
				1e-6,
			);
		}
	}

	assert.isUndefined(
		(await schoolRecruitAction({ type: "remove", pid: star.pid })).error,
	);
	const listed = (await idb.cache.schools.get(small.sid))!.recruiting!.targets;
	assert.notInclude(
		listed.map((t) => t.pid),
		star.pid,
	);
});

test("College Difficulty scales a coach's work like BBGM's difficulty", () => {
	for (const [d, work] of [
		[0, 1],
		[-0.25, 1.25],
		[0.25, 0.8],
		[1, 0.5],
	] as const) {
		g.setWithoutSavingToDB("collegeDifficulty", d);
		assert.closeTo(collegeWork(), work, 1e-9);
	}
	g.setWithoutSavingToDB("collegeDifficulty", 0);
});

// Alex 2026-12-08: a 5-star committed to Villanova showed 1%, UCLA 53% and
// Arizona 45%, both with every scholarship taken. The odds follow the rules
// he goes by: a school out of scholarships can't land him, and a commit
// stays unless a school that can take him gets far enough ahead to flip him.
test("a commit's odds: his school's, unless a school that can take him gets far ahead", () => {
	resetG();
	g.setWithoutSavingToDB("collegeDifficulty", 0);
	const ctx = (sid: number, open: number): SchoolCtx => ({
		sid,
		prestige: 50,
		state: "KY",
		facilities: 50,
		winPct: 0.5,
		returningOvrs: [],
		open,
		coached: false,
		abbrev: `S${sid}`,
		name: `S${sid}`,
		region: `S${sid}`,
	});
	const rec: Recruit = {
		season: SEASON,
		rank: 3,
		stars: 5,
		wants: { prestige: 1, winning: 1, home: 1, playingTime: 1, nil: 1 },
		ask: 100,
		fuzz: 0,
		ready: 2,
		// Two schools far ahead of the one he's committed to.
		suitors: [
			{ sid: 1, fit: 60, rate: 1, visit: true },
			{ sid: 2, fit: 58, rate: 1, visit: true },
			{ sid: 3, fit: 35, rate: 1 },
		],
		committed: 3,
	};
	const odds = (open: Record<number, number>, commits: [number, number][]) =>
		landingOdds({
			rec,
			week: 10,
			lastWeek: LAST_WEEK,
			ctxs: new Map(
				Object.entries(open).map(([sid, n]) => [
					Number(sid),
					ctx(Number(sid), n),
				]),
			),
			commits: new Map(commits),
		});

	// Both full: he's theirs only if he weren't committed.
	const full = odds({ 1: 2, 2: 2, 3: 3 }, [
		[1, 2],
		[2, 2],
		[3, 1],
	]);
	assert.strictEqual(full.get(3), 1);
	assert.strictEqual(full.get(1), 0);
	assert.strictEqual(full.get(2), 0);
	// Uncommitted, the schools without a scholarship are out of it too.
	const open = landingOdds({
		rec: { ...rec, committed: undefined },
		week: 10,
		lastWeek: LAST_WEEK,
		ctxs: new Map([1, 2, 3].map((sid) => [sid, ctx(sid, sid === 3 ? 3 : 2)])),
		commits: new Map([
			[1, 2],
			[2, 2],
		]),
	});
	assert.strictEqual(open.get(3), 1);

	// A scholarship left at the leader, far enough ahead: he flips there
	// FLIP_CHANCE (35%) a week he stays behind, so his school's odds are his
	// chance of lasting the weeks left.
	const flippable = odds({ 1: 3, 2: 2, 3: 3 }, [
		[1, 2],
		[2, 2],
		[3, 1],
	]);
	const weeksLeft = LAST_WEEK - 10;
	assert.closeTo(flippable.get(3)!, 0.65 ** weeksLeft, 1e-9);
	assert.closeTo(flippable.get(1)!, 1 - 0.65 ** weeksLeft, 1e-9);
	assert.strictEqual(flippable.get(2), 0);
	// The last week played: nobody can flip him any more.
	const done = landingOdds({
		rec,
		week: LAST_WEEK,
		lastWeek: LAST_WEEK,
		ctxs: new Map([1, 2, 3].map((sid) => [sid, ctx(sid, 3)])),
		commits: new Map([[3, 1]]),
	});
	assert.strictEqual(done.get(3), 1);
});
