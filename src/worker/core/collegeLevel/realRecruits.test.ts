import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { draft } from "../index.ts";
import { BBGM_COLLEGE_KEYS } from "./bbgmColleges.ts";
import { classSizeFor, enableCollegeLevel } from "./setup.ts";
import {
	DAYS_PER_WEEK,
	getRecruits,
	LAST_WEEK,
	recruitingTick,
	signingDay,
	signLeftovers,
	startRecruitingClass,
} from "./recruiting.ts";
import {
	backToProspects,
	firstCollegeSeason,
	hideRealProspects,
} from "./realRecruits.ts";
import { projectCollegeProspects } from "./draftClass.ts";
import { collegeLevelPlayers } from "./players.ts";

// A real players league (Alex, 2026-12-07): a real prospect still in high
// school when the schools arrive shows no college, is recruited with his
// class in place of a made-up recruit, signs where he commits, and still
// goes to the draft in his real year.

const SEASON = 2026;

beforeEach(async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	idb.league = mockIDBLeague();
});

const makeReal = async () => {
	const names = Object.keys(BBGM_COLLEGE_KEYS);
	const prospects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	for (const [i, p] of prospects.entries()) {
		p.real = true;
		p.born.loc = "Ohio, USA";
		// Mostly D1 colleges, some abroad.
		p.college = i % 5 === 4 ? "France" : names[i % names.length]!;
		await idb.cache.players.put(p);
	}
	return new Map(prospects.map((p) => [p.pid, structuredClone(p)]));
};

test(
	"real high schoolers are hidden, recruited with their class, and keep their draft years",
	{ timeout: 600_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 4; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		const before = await makeReal();
		g.setWithoutSavingToDB("collegeLevel", true);
		await enableCollegeLevel();

		// Hidden: no college shown, no school, waiting for their class.
		const nextClass: number[] = [];
		for (const [pid, old] of before) {
			const p = (await idb.cache.players.get(pid))!;
			if (old.college === "France") {
				assert.strictEqual(p.college, "France");
				assert.isUndefined(p.collegeRecruitYear0);
				continue;
			}
			const year0 = firstCollegeSeason(old);
			if (year0 > SEASON) {
				assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
				assert.isUndefined(p.school);
				assert.strictEqual(p.college, "");
				assert.strictEqual(p.collegeRecruitYear0, year0);
				if (year0 === SEASON + 1) {
					nextClass.push(pid);
				}
			} else {
				assert.isDefined(p.school, old.college);
			}
		}
		assert.isAbove(nextClass.length, 10);

		// The class: the same size, real ones in place of made-up ones.
		await startRecruitingClass();
		const recruits = await getRecruits();
		assert.strictEqual(recruits.length, classSizeFor(365));
		const recruitPids = new Set(recruits.map((p) => p.pid));
		const { classes } = await projectCollegeProspects();
		for (const pid of nextClass) {
			assert.isTrue(recruitPids.has(pid));
			const p = (await idb.cache.players.get(pid))!;
			const old = before.get(pid)!;
			assert.strictEqual(p.tid, PLAYER.COLLEGE);
			assert.isUndefined(p.collegeRecruitYear0);
			assert.strictEqual(p.draft.year, old.draft.year);
			// A freshman's ratings, dated his freshman season.
			assert.strictEqual(p.ratings.at(-1)!.season, SEASON + 1);
			// A freshman's ratings, not his draft day's.
			if (old.draft.year > SEASON + 1) {
				assert.isBelow(p.ratings.at(-1)!.ovr, old.ratings.at(-1)!.ovr);
			}
			// Still listed in his real draft class (Draft Scouting).
			assert.isTrue(
				(classes.get(old.draft.year) ?? []).some((p2) => p2.pid === pid),
			);
		}
		// Real recruits are good ones, near the top of the class.
		const ranks = nextClass.map(
			(pid) => recruits.find((p) => p.pid === pid)!.recruit!.rank,
		);
		ranks.sort((a, b) => a - b);
		assert.isBelow(ranks[Math.floor(ranks.length / 2)]!, recruits.length / 4);

		// Recruited and signed: a school, his real draft year still.
		await recruitingTick(LAST_WEEK * DAYS_PER_WEEK);
		// (Seniors out of eligibility gone first.)
		for (const p of await collegeLevelPlayers()) {
			if (p.school && SEASON - p.school.year0 + 1 >= 4) {
				p.school.exit = "graduated";
				p.tid = PLAYER.RETIRED;
				await idb.cache.players.put(p);
			}
		}
		await signingDay();
		await signLeftovers(SEASON);
		let signed = 0;
		for (const pid of nextClass) {
			const p = (await idb.cache.players.get(pid))!;
			assert.strictEqual(p.draft.year, before.get(pid)!.draft.year);
			assert.isUndefined(p.recruit);
			if (p.school) {
				assert.strictEqual(p.school.year0, SEASON + 1);
				assert.isTrue(p.school.recruited);
				signed += 1;
			} else {
				assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
			}
		}
		assert.isAbove(signed, nextClass.length * 0.9);
		// Later classes still waiting.
		for (const [pid, old] of before) {
			if (old.college !== "France" && firstCollegeSeason(old) > SEASON + 1) {
				const p = (await idb.cache.players.get(pid))!;
				assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
				assert.strictEqual(p.college, "");
			}
		}
	},
);

test("a real high schooler committed when the schools arrived (before this) is uncommitted", async () => {
	await draft.genPlayers(SEASON + 2, DEFAULT_LEVEL);
	const p = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	)[0]!;
	p.real = true;
	p.college = "Duke";
	p.school = { sid: 3, year0: SEASON + 1, stars: 5 };
	await idb.cache.players.put(p);
	g.setWithoutSavingToDB("collegeLevel", true);
	assert.strictEqual(await hideRealProspects(), 1);
	const after = (await idb.cache.players.get(p.pid))!;
	assert.isUndefined(after.school);
	assert.strictEqual(after.college, "");
	assert.strictEqual(after.collegeRecruitYear0, SEASON + 1);
	// Once is enough.
	assert.strictEqual(await hideRealProspects(), 0);
});

test("a real recruit nobody signs is a draft prospect again", async () => {
	await draft.genPlayers(SEASON + 2, DEFAULT_LEVEL);
	const p = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	)[0]!;
	const ovr = p.ratings.at(-1)!.ovr;
	p.real = true;
	p.tid = PLAYER.COLLEGE;
	// Recruited this season: his freshman ratings, next season's.
	p.ratings.at(-1)!.season = SEASON + 1;
	p.recruit = { season: SEASON } as any;
	await backToProspects(p);
	assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
	assert.isUndefined(p.recruit);
	assert.strictEqual(p.draft.year, SEASON + 2);
	assert.strictEqual(p.ratings.at(-1)!.season, SEASON + 2);
	assert.isAbove(p.ratings.at(-1)!.ovr, ovr - 10);
});

test("today's real high schoolers (a high school as their College line) are recruited too", async () => {
	await draft.genPlayers(SEASON + 2, DEFAULT_LEVEL);
	const [a, b, c, d] = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	for (const [p, college] of [
		[a!, "Oak Hill Academy (VA)"],
		[b!, "McEachern HS"],
		[c!, "United States Naval Academy"],
		[d!, "Montverde Academy"],
	] as const) {
		p.real = true;
		p.born.year = SEASON - 17;
		p.born.loc = "Georgia, USA";
		p.college = college;
		await idb.cache.players.put(p);
	}
	g.setWithoutSavingToDB("collegeLevel", true);
	// (Past the age, still at his high school: the next class.)
	d!.born.year = SEASON - 20;
	await idb.cache.players.put(d!);
	assert.strictEqual(await hideRealProspects(), 3);
	assert.strictEqual(d!.collegeRecruitYear0, SEASON + 1);
	assert.deepEqual(a!.highSchool, { name: "Oak Hill Academy", state: "VA" });
	assert.deepEqual(b!.highSchool, { name: "McEachern HS", state: "GA" });
	assert.strictEqual(a!.college, "");
	assert.strictEqual(a!.collegeRecruitYear0, SEASON + 2);
	assert.strictEqual(c!.college, "United States Naval Academy");
});
