import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { tierOf } from "../../util/realisticFaces.ts";
import { catchUpFace, settleFace } from "../../util/face.ts";
import genPlayersWithoutSaving from "../draft/genPlayersWithoutSaving.ts";
import {
	convertMadeUpClasses,
	enableCollegeLevel,
	FRESHMAN_AGE,
	genFreshman,
	genRosters,
	makeSchools,
	placeClass,
} from "./setup.ts";
import { collegePreseason } from "./season.ts";
import { collegeLevelPlayers } from "./players.ts";

// Realistic Faces on the college level: the same faces BBGM draws for every
// player, at each player's own age, and aged every preseason as a pro's are
// - a high school senior at 18, a freshman at 19, a senior at 22.

const SEASON = 2026;
const NUM_SCHOOLS = 20;

const realRandom = Math.random;
beforeEach(async () => {
	Math.random = makeSeededRandom(41);
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	g.setWithoutSavingToDB("realisticFaces", true);
	g.setWithoutSavingToDB("faceAging", true);
	g.setWithoutSavingToDB("faceAgingPlayers", "all");
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	return () => {
		Math.random = realRandom;
	};
});

const someSchools = () => {
	const { schools: all } = makeSchools();
	return all
		.filter((_, i) => i % Math.floor(all.length / NUM_SCHOOLS) === 0)
		.slice(0, NUM_SCHOOLS);
};

const bearded = (players: { face: { facialHair: { id: string } } }[]) =>
	players.filter((p) => p.face.facialHair.id !== "none").length /
	players.length;

test("a high school senior is drawn at his age, 18", async () => {
	let full = 0;
	for (let i = 0; i < 100; i++) {
		const p = await genFreshman(SEASON + 1, 0);
		assert.strictEqual(SEASON - p.born.year, FRESHMAN_AGE - 1);
		if (tierOf(p.face.facialHair.id) === "heavy") {
			full += 1;
		}
	}
	// A full beard at 18 is the real faces' one in fifty, not the rule.
	assert.isBelow(full, 8);
	// A freshman made for this season is 19.
	const freshman = await genFreshman(SEASON, 0);
	assert.strictEqual(SEASON - freshman.born.year, FRESHMAN_AGE);
});

test(
	"rosters made at the start: each class's face has lived its seasons",
	{ timeout: 300_000 },
	async () => {
		await enableCollegeLevel();
		const players = (await collegeLevelPlayers()).filter(
			(p) => p.school && !p.real,
		);
		const byYear = Map.groupBy(players, (p) => SEASON - p.school!.year0 + 1);
		for (const [year, list] of byYear) {
			for (const p of list) {
				assert.strictEqual(SEASON - p.born.year, FRESHMAN_AGE + year - 1);
			}
		}
		// Seniors (22) have facial hair far more often than freshmen (19),
		// as the real faces of those ages do (about 23% -> 41%; the gap moves
		// with the seed and the class's ancestry mix).
		const freshmen = bearded(byYear.get(1)!);
		const seniors = bearded(byYear.get(4)!);
		assert.isAbove(seniors, freshmen + 0.05, `${freshmen} -> ${seniors}`);
	},
);

test(
	"every preseason a college player's face is a year older, as a pro's is",
	{ timeout: 120_000 },
	async () => {
		for (const p of await genRosters(someSchools())) {
			await player.updateValues(p as Player);
			await idb.cache.players.add(p);
			catchUpFace(p, FRESHMAN_AGE);
		}
		const schools = someSchools();
		for (const s of schools) {
			await idb.cache.schools.put(s);
		}
		// And next season's freshmen, high school seniors now (18), signed.
		const signees: PlayerWithoutKey[] = [];
		for (let i = 0; i < 40; i++) {
			signees.push(await genFreshman(SEASON + 1, 0));
		}
		const signed = placeClass(
			signees,
			schools,
			new Map(schools.map((s) => [s.sid, 2])),
			SEASON + 1,
		);
		for (const p of signed) {
			p.school!.recruited = true;
			await player.updateValues(p as Player);
			await idb.cache.players.add(p);
			settleFace(p);
		}
		const before = new Map(
			(await collegeLevelPlayers())
				.filter((p) => p.school)
				.map((p) => [p.pid, structuredClone(p.face)]),
		);
		g.setWithoutSavingToDB("season", SEASON + 1);
		await collegePreseason();
		let grew = 0;
		let kept = 0;
		let freshmen = 0;
		for (const p of await collegeLevelPlayers()) {
			const face = before.get(p.pid);
			if (!face) {
				continue;
			}
			if (p.school!.year0 === SEASON + 1) {
				// A signee: 19 now, his high school senior's face in his history.
				assert.strictEqual(SEASON + 1 - p.born.year, FRESHMAN_AGE);
				freshmen += 1;
			}
			// Last season's look kept in his history (the player page's
			// face by season), as a pro's is.
			assert.isTrue(
				p.appearances?.some((entry) => entry.season === SEASON),
				`pid ${p.pid}`,
			);
			if (face.facialHair.id === "none" && p.face.facialHair.id !== "none") {
				grew += 1;
			} else if (face.facialHair.id === p.face.facialHair.id) {
				kept += 1;
			}
		}
		assert.strictEqual(freshmen, signed.length);
		assert.isAbove(freshmen, 30);
		// (About one in twenty a season, so some fifteen of them.)
		assert.isAbove(grew, 5);
		assert.isAbove(kept, grew);
	},
);

test(
	"face aging off: college faces stay as they are",
	{ timeout: 120_000 },
	async () => {
		g.setWithoutSavingToDB("faceAging", false);
		for (const p of await genRosters(someSchools())) {
			await player.updateValues(p as Player);
			await idb.cache.players.add(p);
		}
		for (const s of someSchools()) {
			await idb.cache.schools.put(s);
		}
		const before = new Map(
			(await collegeLevelPlayers()).map((p) => [p.pid, JSON.stringify(p.face)]),
		);
		g.setWithoutSavingToDB("season", SEASON + 1);
		await collegePreseason();
		for (const p of await collegeLevelPlayers()) {
			if (before.has(p.pid)) {
				assert.strictEqual(JSON.stringify(p.face), before.get(p.pid));
			}
		}
	},
);

test(
	"made-up draft prospects sent to college are drawn back to their age",
	{ timeout: 120_000 },
	async () => {
		// A class two drafts off, drawn for draft day (19 to 22 then), as a
		// league has when its schools arrive.
		g.setWithoutSavingToDB("collegeLevel", false);
		const draftYear = SEASON + 2;
		const made = await genPlayersWithoutSaving(draftYear, 0, []);
		for (const p of made) {
			await idb.cache.players.add(p);
		}
		const drawnFor = new Map(
			(made as Player[]).map((p) => [p.pid, draftYear - p.born.year]),
		);
		const atDraft = bearded(made);
		g.setWithoutSavingToDB("collegeLevel", true);
		const schools = someSchools();
		await convertMadeUpClasses(schools);
		const sent = (made as Player[]).filter(
			(p) => p.school || p.collegeRecruitYear0 !== undefined,
		);
		assert.isAbove(sent.length, 20);
		for (const p of sent) {
			// Still in high school (recruited with his class, the age he
			// enrolls at) or enrolled at his age now.
			const age =
				p.collegeRecruitYear0 !== undefined
					? p.collegeRecruitYear0 - p.born.year
					: SEASON - p.born.year;
			assert.isAtMost(age, drawnFor.get(p.pid)!);
		}
		// Fewer beards than their draft-day faces had: about a 19-year-old's.
		assert.isBelow(bearded(sent), atDraft - 0.04, `${atDraft}`);
	},
);
