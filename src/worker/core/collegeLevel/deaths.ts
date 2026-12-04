import { PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";

// Old age for college players who retired without reaching the pros. A
// pro league's draft walks every retired player each season and rolls for
// death (newPhaseDraft); a college level adds about a thousand retirees a
// season, so theirs is rolled once, the day they leave, from the same odds,
// and looked up by season after that.

// The chance of dying at this age in a season (newPhaseDraft's formula,
// fitted to the SSA life table).
export const probDeath = (age: number) =>
	0.0001165111 * Math.exp(0.0761889274 * age);

// The season he dies in, rolled a season at a time from this one (the draft
// of which hasn't happened yet).
export const drawDeathYear = (bornYear: number, season: number) => {
	for (let year = season; year < season + 150; year++) {
		if (Math.random() < probDeath(year - bornYear)) {
			return year;
		}
	}
	return season + 150;
};

// This season's: marked dead, like the pros the draft's walk finds.
export const collegeDeaths = async (season: number) => {
	const died = new Map<number, Player>();
	for (const p of await idb.cache.players.getAll()) {
		if (p.tid === PLAYER.RETIRED && p.school?.deathYear === season) {
			died.set(p.pid, p);
		}
	}
	for (const p of await idb.league.getAllFromIndex(
		"players",
		"school.deathYear",
		season,
	)) {
		// The cache's copy is the current one.
		if (!died.has(p.pid) && !(await idb.cache.players.get(p.pid))) {
			died.set(p.pid, p);
		}
	}
	const players = [...died.values()].filter(
		(p) => typeof p.diedYear !== "number",
	);
	for (const p of players) {
		p.diedYear = season;
	}
	await idb.cache.players.putAll(players);
	return players;
};
