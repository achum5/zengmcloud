import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { draft } from "../index.ts";
import { BBGM_COLLEGE_KEYS, collegeKeyOf } from "./bbgmColleges.ts";
import {
	enableCollegeLevel,
	gainsBetween,
	pastCollegeAge,
	placeRealProspects,
	ROSTER_SIZE,
} from "./setup.ts";
import { isReturning } from "./stay.ts";
import { boardRows } from "./declare.ts";
import { realDraftYear } from "./realDraft.ts";
import { realRecruitsFor } from "./realRecruits.ts";
import defaultColleges from "../../data/defaultColleges.ts";

// College turned on in a league with draft classes already made (Alex,
// 2026-12-07): a prospect whose College line says "Kentucky" goes to
// Kentucky, placed before the rosters are made, so every roster is still
// its usual size.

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

test("every BBGM college but the three that left Division I has its school", () => {
	const names = Object.keys(defaultColleges);
	const missing = names.filter((name) => !BBGM_COLLEGE_KEYS[name]);
	assert.deepEqual(missing.sort(), [
		"Hartford",
		"St. Francis (BKN)",
		"St. Francis (PA)",
	]);
	const keys = Object.values(BBGM_COLLEGE_KEYS);
	assert.strictEqual(new Set(keys).size, keys.length);
	for (const key of keys) {
		assert.include(BUILT_IN_ABBREVS, key);
	}
});

test(
	"draft prospects go to their own colleges, rosters made around them",
	{ timeout: 300_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		// American prospects with BBGM's colleges, every college once and
		// Kentucky a dozen times (more than one class of a roster holds).
		const names = Object.keys(BBGM_COLLEGE_KEYS);
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		assert.isAbove(prospects.length, 150);
		for (const [i, p] of prospects.entries()) {
			p.born.loc = "Ohio, USA";
			p.college = i < 12 ? "Kentucky" : names[i % names.length]!;
			await idb.cache.players.put(p);
		}
		const before = new Map(prospects.map((p) => [p.pid, p.college]));

		g.setWithoutSavingToDB("collegeLevel", true);
		await enableCollegeLevel();

		let toCollege = 0;
		let atSchool = 0;
		let own = 0;
		for (const [pid, college] of before) {
			const p = await idb.cache.players.get(pid);
			const key = BBGM_COLLEGE_KEYS[college];
			if (key === undefined) {
				continue;
			}
			// One still in high school is recruited with his class
			// (2026-12-08), his College line cleared.
			if (p?.collegeRecruitYear0 !== undefined) {
				assert.strictEqual(p.college, "");
				assert.isUndefined(p.school);
				toCollege += 1;
				continue;
			}
			if (!p?.school) {
				continue;
			}
			toCollege += 1;
			atSchool += 1;
			if (BUILT_IN_ABBREVS[p.school.sid] === key) {
				own += 1;
			}
		}
		// Every one of them: none is kept back as a pro prospect.
		assert.strictEqual(toCollege, before.size);
		assert.isAbove(atSchool, 50);
		// All but the Kentucky ones past its places in a class.
		assert.isAbove(own / atSchool, 0.9);
		const kentucky = (await idb.cache.players.getAll()).filter(
			(p) => p.school && BUILT_IN_ABBREVS[p.school.sid] === "LEX",
		);
		for (const n of Map.groupBy(kentucky, (p) => p.school!.year0).values()) {
			assert.isAtMost(n.length, 3);
		}

		// Rosters the usual size: the prospects took places, not extra ones.
		const schools = await idb.cache.schools.getAll();
		assert.strictEqual(schools.length, 365);
		for (const s of schools) {
			const roster = await idb.cache.players.indexGetAll(
				"playersByTid",
				100000 + s.sid,
			);
			assert.isAtMost(roster.length, ROSTER_SIZE, s.abbrev);
		}
	},
);

// A real players league keeping its real classes (Alex, 2026-12-07: "real
// drafts stay real"): real prospects play at their real colleges, in their
// real draft years.
const realProspects = async () => {
	// Real players' data's names first, then BBGM's.
	const names = [
		"UNC",
		"UConn",
		"NC State",
		"Pitt",
		"Brigham Young",
		"Utah State University",
		"University of Akron",
		"Iona College",
		...Object.keys(BBGM_COLLEGE_KEYS),
	];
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
	return new Map(
		prospects.map((p) => [p.pid, { college: p.college, year: p.draft.year }]),
	);
};

const checkReal = async (
	before: Map<number, { college: string; year: number }>,
	{ hidden = true } = {},
) => {
	let atCollege = 0;
	let later = 0;
	for (const [pid, { college, year }] of before) {
		const p = (await idb.cache.players.get(pid))!;
		// Every one keeps his real draft year.
		assert.strictEqual(p.draft.year, year);
		const key = collegeKeyOf(college);
		// (Not one who'd start college after his draft.)
		const year0 = Math.max(SEASON - 4, p.born.year + 19);
		if (key === undefined || year0 > year) {
			assert.isUndefined(p.school);
			assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
			continue;
		}
		// Still in high school: no college till he's recruited
		// (realRecruits.ts).
		if (year0 > SEASON) {
			assert.isUndefined(p.school);
			assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
			if (hidden) {
				assert.strictEqual(p.college, "");
				assert.strictEqual(p.collegeRecruitYear0, year0);
			}
			later += 1;
			continue;
		}
		assert.strictEqual(BUILT_IN_ABBREVS[p.school!.sid], key, college);
		atCollege += 1;
	}
	// (Some still in high school.)
	assert.isAbove(later, 10);
	return atCollege;
};

test(
	"a real players league: real prospects play at their real colleges, real draft years kept",
	{ timeout: 300_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		const before = await realProspects();
		g.setWithoutSavingToDB("collegeLevel", true);
		await enableCollegeLevel();
		assert.isAbove(await checkReal(before), 80);

		// Due now: not returning; the rest never declare early.
		for (const pid of before.keys()) {
			const p = (await idb.cache.players.get(pid))!;
			if (p.school && p.tid !== PLAYER.UNDRAFTED) {
				assert.strictEqual(isReturning(p, SEASON), realDraftYear(p) > SEASON);
			}
		}
		const board = await boardRows(SEASON);
		for (const row of board) {
			if (row.p.real) {
				assert.isUndefined(row.year);
				assert.isAtMost(realDraftYear(row.p), SEASON);
			}
		}

		const schools = await idb.cache.schools.getAll();
		for (const s of schools) {
			const roster = await idb.cache.players.indexGetAll(
				"playersByTid",
				100000 + s.sid,
			);
			assert.isAtMost(roster.length, ROSTER_SIZE, s.abbrev);
		}
	},
);

test(
	"a league whose schools came before: real prospects placed at the first season's start, rosters kept their size",
	{ timeout: 300_000 },
	async () => {
		g.setWithoutSavingToDB("collegeLevel", true);
		await enableCollegeLevel();
		// Whole classes, as before college fed the draft.
		g.setWithoutSavingToDB("collegeLevel", false);
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		g.setWithoutSavingToDB("collegeLevel", true);
		const before = await realProspects();
		const sizes = async () => {
			const out = new Map<number, number>();
			for (const s of await idb.cache.schools.getAll()) {
				out.set(
					s.sid,
					(await idb.cache.players.indexGetAll("playersByTid", 100000 + s.sid))
						.length,
				);
			}
			return out;
		};
		const sizesBefore = await sizes();
		await placeRealProspects();
		assert.isAbove(await checkReal(before, { hidden: false }), 80);
		assert.deepEqual(await sizes(), sizesBefore);
		// Again: nothing more to do.
		await placeRealProspects();
		assert.deepEqual(await sizes(), sizesBefore);
	},
);

test(
	"prospects moved to school: ratings taken back from their own season, whatever their new draft year",
	{ timeout: 300_000 },
	async () => {
		// (Alex, 2026-12-08: college turned on mid-season in a real players
		// league took AJ Dybantsa from 53 ovr to 38, four seasons back from
		// the draft year school gave him, not none from his own.)
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		const names = Object.keys(BBGM_COLLEGE_KEYS);
		const before = new Map<
			number,
			{ ovr: number; season: number; born: number }
		>();
		for (const [i, p] of (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
		).entries()) {
			// Real and made-up, every one with a Division I college.
			p.real = i % 2 === 0 ? true : undefined;
			p.born.loc = "Ohio, USA";
			p.college = names[i % names.length]!;
			await idb.cache.players.put(p);
			const row = p.ratings.at(-1)!;
			// (A prospect's ratings are dated his draft.)
			assert.strictEqual(row.season, p.draft.year);
			before.set(p.pid, {
				ovr: row.ovr,
				season: row.season,
				born: p.born.year,
			});
		}
		g.setWithoutSavingToDB("collegeLevel", true);
		g.setWithoutSavingToDB("collegeReplaceRealClasses", true);
		await enableCollegeLevel();

		// Everyone in the class that started at school in year0, ratings as of
		// this season.
		const check = async (year0: number) => {
			const season = g.get("season");
			let n = 0;
			for (const [pid, was] of before) {
				const p = (await idb.cache.players.get(pid))!;
				if (!p.school || p.school.year0 !== year0 || p.recruit) {
					continue;
				}
				const row = p.ratings.at(-1)!;
				assert.strictEqual(row.season, season);
				// Free classes: his draft is his last season of eligibility now.
				assert.strictEqual(p.draft.year, year0 + 4);
				const expected = was.ovr - gainsBetween(was.born, season, was.season);
				if (was.season === season) {
					assert.strictEqual(row.ovr, was.ovr, `${pid}`);
				} else {
					assert.isAtMost(row.ovr, Math.round(expected) + 1, `${pid}`);
					assert.isAtLeast(row.ovr, expected - 3, `${pid}`);
				}
				n += 1;
			}
			return n;
		};
		// Enrolled now, in every class.
		let enrolled = 0;
		for (let year0 = SEASON - 4; year0 <= SEASON; year0++) {
			enrolled += await check(year0);
		}
		assert.isAbove(enrolled, 30);
		// Still in high school: no school yet (Alex, 2026-12-08), draft
		// prospects in their classes till they're recruited with their high
		// school class, their ratings the freshman's then.
		const waiting = (await idb.cache.players.getAll()).filter(
			(p) =>
				p.collegeRecruitYear0 !== undefined &&
				p.collegeRecruitYear0 > SEASON &&
				before.has(p.pid),
		);
		assert.isAbove(waiting.length, 10);
		for (const p of waiting) {
			assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
			assert.strictEqual(p.college, "");
			assert.isUndefined(p.school);
			assert.isAtLeast(p.draft.year, p.collegeRecruitYear0!);
		}
		const joining = await realRecruitsFor(SEASON + 1);
		assert.isAbove(joining.length, 10);
		for (const p of joining) {
			const was = before.get(p.pid)!;
			const row = p.ratings.at(-1)!;
			assert.strictEqual(row.season, SEASON + 1);
			const expected = was.ovr - gainsBetween(was.born, SEASON + 1, was.season);
			assert.isAtMost(row.ovr, Math.round(expected) + 1, `${p.pid}`);
			assert.isAtLeast(row.ovr, expected - 3, `${p.pid}`);
		}
	},
);

test(
	"real prospects past college age stay draft prospects, whatever their College line",
	{ timeout: 300_000 },
	async () => {
		// (2026-12-08: Turn On College put Alpha Diallo, 29, on Providence's
		// roster as a fifth-year, and a 2000 league's future classes put
		// 27-year-old pros like Pat Burke back at school.)
		for (let year = SEASON; year < SEASON + 2; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		const thisClass = prospects.filter((p) => p.draft.year === SEASON);
		const nextClass = prospects.filter((p) => p.draft.year === SEASON + 1);
		// Age now -> whether he can be at school now.
		const cases = [
			[thisClass[0]!, 25, true],
			[thisClass[1]!, 26, false],
			[thisClass[2]!, 29, false],
			[nextClass[0]!, 23, true],
			[nextClass[1]!, 24, false],
			[nextClass[2]!, 27, false],
		] as const;
		for (const [p, age] of cases) {
			p.real = true;
			p.born.loc = "Ohio, USA";
			p.born.year = SEASON - age;
			p.college = "Providence";
			await idb.cache.players.put(p);
		}
		g.setWithoutSavingToDB("collegeLevel", true);
		g.setWithoutSavingToDB("collegeReplaceRealClasses", true);
		await enableCollegeLevel();
		for (const [was, age, atSchool] of cases) {
			const p = (await idb.cache.players.get(was.pid))!;
			assert.strictEqual(pastCollegeAge(was, SEASON), !atSchool, `${age}`);
			if (atSchool) {
				assert.strictEqual(BUILT_IN_ABBREVS[p.school!.sid], "PRV", `${age}`);
				assert.notStrictEqual(p.tid, PLAYER.UNDRAFTED);
			} else {
				assert.isUndefined(p.school, `${age}`);
				assert.strictEqual(p.tid, PLAYER.UNDRAFTED, `${age}`);
				assert.strictEqual(p.college, "Providence");
			}
		}
	},
);
