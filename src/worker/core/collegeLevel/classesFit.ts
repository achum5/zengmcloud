import { COLLEGE_SEASONS } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league, player } from "../index.ts";
import { boardSeason } from "./declare.ts";
import {
	draftYearsByRank,
	firstCollegeSeasonOf,
	leaversByYear,
} from "./draftClass.ts";
import { clearDraftProjections } from "./draftProjection.ts";
import { forgetAhead } from "./helper.ts";
import { collegeLevelPlayers } from "./players.ts";
import { clearProspectRanks } from "./prospects.ts";
import {
	gainsBetween,
	makeNonPro,
	PROS_PER_CLASS,
	realFilledDraftYears,
} from "./setup.ts";

// THE COLLEGE CLASSES OF A REAL PLAYERS LEAGUE MADE BEFORE 2026-12-15, fixed
// once (League Settings' Fix College Classes, shown while a league needs
// it). Those classes' real players only took their number off the made-up
// pros, who were chosen at random (setup.ts calibrateClass), so each class
// held its real prospects and a made-up class's stars on top: Alex's Dba new
// had 48 of its 2027 class's top 60 at pot 60+ (BBGM's real 2027 class: 14).
// A class made now has made-up pros only where real classes don't fill the
// draft, and this does the same to the classes made before: in each, its
// made-up pros are its best made-up players, as many as its pro places still
// to go less its real players (as they were counted). They're a random share
// of a pro class, so each goes in the draft year his place among them gives
// at that share of the places (draftClass.ts draftYearsByRank), and those
// who'd go in a year a real class fills are made non-pros, from where they'd
// have been as freshmen (setup.ts makeNonPro). Seasons already played keep
// their ratings. collegeClassesFitFrom: the first class made the new way.
const planClassesFit = async () => {
	const plan: { p: Player; freshmanOvr: number }[] = [];
	if (
		!g.get("collegeLevel") ||
		(await idb.cache.schools.getAll()).length === 0
	) {
		return plan;
	}
	const realYears = await realFilledDraftYears();
	if (realYears.size === 0) {
		return plan;
	}
	const fitFrom = g.get("collegeClassesFitFrom") ?? Infinity;
	const firstDraft = boardSeason();
	const pros = PROS_PER_CLASS();
	const perYear = leaversByYear(pros);
	const seniors = pros - perYear.reduce((a, b) => a + b, 0);
	const before = (await collegeLevelPlayers()).filter((p) => {
		const year0 = firstCollegeSeasonOf(p);
		return year0 !== undefined && year0 < fitFrom;
	});
	for (const [year0, members] of Map.groupBy(before, (p) =>
		firstCollegeSeasonOf(p)!,
	)) {
		const lastDraft = year0 + COLLEGE_SEASONS - 1;
		if (firstDraft > lastDraft) {
			continue;
		}
		let places = seniors;
		for (let s = Math.max(firstDraft, year0); s < lastDraft; s++) {
			places += perYear[s - year0] ?? 0;
		}
		const real = members.filter((p) => p.real).length;
		const madeUp = members
			.filter((p) => !p.real)
			.sort((a, b) => b.value - a.value);
		const n = Math.min(madeUp.length, Math.max(0, Math.round(places - real)));
		if (n === 0) {
			continue;
		}
		const years = draftYearsByRank(
			year0,
			firstDraft,
			n,
			perYear.map((x) => (x * n) / places),
		);
		for (const [i, p] of madeUp.slice(0, n).entries()) {
			if (realYears.has(years[i]!)) {
				const row = last(p.ratings);
				plan.push({
					p,
					freshmanOvr: row.ovr - gainsBetween(p.born.year, year0, row.season),
				});
			}
		}
	}
	return plan;
};

export const collegeClassesNeedFit = async () =>
	(await planClassesFit()).length > 0;

// Sim-authority locked (sync/actionLabels.ts): the device in charge of
// simming fixes them, and every other device gets the players it rewrote.
// Returns how many players were made non-pros.
export const fitCollegeClasses = async () => {
	const plan = await planClassesFit();
	for (const { p, freshmanOvr } of plan) {
		await makeNonPro(p, freshmanOvr);
		await player.updateValues(p);
		await idb.cache.players.put(p);
	}
	await league.setGameAttributes({
		collegeClassesFitFrom: g.get("season") - COLLEGE_SEASONS + 1,
	});
	// (Their games played ahead, mock drafts and board places were worked out
	// from the ratings they had.)
	forgetAhead();
	clearDraftProjections();
	clearProspectRanks();
	// (A reload before the cache's own flush would lose it.)
	await idb.cache.flush();
	return plan.length;
};
