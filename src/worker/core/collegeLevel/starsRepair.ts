import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { giveArrivalStars } from "./setup.ts";

// THE STARS OF A LEAGUE WHOSE SCHOOLS ARRIVED BEFORE 2026-12-09, fixed once
// (League Settings' Fix Recruit Stars, which only shows while a league needs
// it). Those leagues ranked the prospects moved from the draft classes and
// the made-up players on the starting rosters in two groups, each with its
// own 30 five-stars, and nobody who'd gone pro counted: Alex's serious
// league had ~58 five-stars in every class, every real prospect at school
// one of them. Everyone the schools started with (at school, gone pro,
// retired) gets the stars the arrival rule gives now (setup.ts
// starsForArrivalClasses), with the classmates who'd gone pro before in his
// class. Signees recruited since keep the stars they were recruited with,
// which were right, and nothing else changes (NIL deals were priced by
// value, not stars). collegeArrivalStars marks a league whose stars follow
// the rule (giveArrivalStars sets it, as the schools arrive too).
export const collegeStarsNeedFix = async () =>
	!!g.get("collegeLevel") &&
	g.get("collegeDraftFrom") !== undefined &&
	!g.get("collegeArrivalStars") &&
	(await idb.cache.schools.getAll()).length > 0;

// Sim-authority locked (sync/actionLabels.ts): the device in charge of
// simming fixes it, and every other device gets the players it rewrote.
// Returns how many players' stars changed.
export const fixCollegeStars = async () => {
	if (!(await collegeStarsNeedFix())) {
		return 0;
	}
	const from = g.get("collegeDraftFrom")!;
	const inCache = await idb.cache.players.getAllWithSchools();
	const pids = new Set(inCache.map((p) => p.pid));
	// Retirees only the database has: the starting classes' and their
	// classmates' who'd gone pro (drafted no earlier than the oldest class's
	// freshman season).
	const retired = (
		await idb.merged.players.getAll({
			retired: true,
			minDraftYear: from - COLLEGE_SEASONS,
		})
	).filter((p) => !pids.has(p.pid));
	const fixed = await giveArrivalStars([...inCache, ...retired]);
	// (A reload before the cache's own flush would lose it.)
	await idb.cache.flush();
	return fixed;
};
