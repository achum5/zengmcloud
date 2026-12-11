import { g, helpers } from "../../util/index.ts";
import {
	firstCollegeSeasonOf,
	statsRowsAt,
	type StatsLevel,
} from "../../../common/college.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";

// The college level's scale for the bar (collegeLevel/hallOfFame.ts), in
// place of the pros' game and season length factor: a college career is
// four or five seasons of 30-some 40 minute games (each postseason run a
// season of its own, as a pro's playoff runs are), so the same measure over
// one is set against a bar this much of the pros' (both of its numbers, the
// dominance part's 50 too). Set from six simmed seasons of a random league
// (src/test/college/hofProbe.test.ts): about three a year go in, as many as
// the real one's players a year, from the first season on.
export const COLLEGE_HOF_SCALE = 0.27;

/**
 * Is a player worthy of the Hall of Fame?
 *
 * This calculation is based on http://espn.go.com/nba/story/_/id/8736873/nba-experts-rebuild-springfield-hall-fame-espn-magazine except it includes each playoff run as a separate season.
 *
 * @memberOf core.player
 * @param {Object} p Player object.
 * @return {boolean} Hall of Fame worthy?
 */
const madeHof = (
	p: PlayerWithoutKey,
	// "college": his college career, for the College Hall of Fame.
	level: StatsLevel = "pro",
): boolean => {
	let earliestSeason = Infinity;

	// Average together WS and EWA
	const winShares = statsRowsAt(p.stats, level).map((ps) => {
		let sum = 0;

		if (typeof ps.dws === "number") {
			sum += ps.dws;
		}

		if (typeof ps.ows === "number") {
			sum += ps.ows;
		}

		if (typeof ps.ewa === "number") {
			sum += ps.ewa;
		}

		if (ps.season < earliestSeason) {
			earliestSeason = ps.season;
		}

		return sum / 2;
	});

	// Calculate career WS and "dominance factor" DF (top 5 years WS - 50)
	winShares.sort((a, b) => b - a); // Descending order

	let total = 0;
	let df = -50 * (level === "college" ? COLLEGE_HOF_SCALE : 1);

	for (const [i, winShare] of winShares.entries()) {
		total += winShare;

		if (i < 5) {
			df += winShare;
		}
	}

	// Fudge factor for players generated when the league started (at the
	// college level: already in school when the schools arrived, his seasons
	// there before)
	const fudgeSeasons =
		level === "college"
			? p.school && earliestSeason === collegeStartingSeason()
				? earliestSeason - p.school.year0
				: 0
			: Math.min(earliestSeason, g.get("startingSeason")) - p.draft.year - 5;

	if (fudgeSeasons > 0 && winShares[0] !== undefined) {
		total += winShares[0] * fudgeSeasons;
	}

	// Final formula
	return (
		total + df >
		120 *
			(level === "college"
				? COLLEGE_HOF_SCALE
				: helpers.gameAndSeasonLengthScaleFactor()) *
			g.get("hofFactor")
	);
};

// The first college season played in this league (collegeLevel/read.ts
// firstCollegeSeason).
const collegeStartingSeason = () =>
	firstCollegeSeasonOf({
		startingSeason: g.get("startingSeason"),
		collegeDraftFrom: g.get("collegeDraftFrom"),
		collegeFirstSeason: g.get("collegeFirstSeason"),
	});

export default madeHof;
