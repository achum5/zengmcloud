import { schoolTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { COLLEGE_BOX_STATS } from "../../common/collegeTypes.ts";
import { maxBy } from "../../common/utils.ts";
import { player } from "../core/index.ts";
import {
	getPlayerCollegeStats,
	getSchoolSeason,
	getSchools,
} from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { collegePerOf } from "./collegeShared.ts";

// The College Hall of Fame (collegeLevel/hallOfFame.ts) on the pro Hall of
// Fame page: each inductee's college career where a pro's career is - his
// best college season (most PER-weighted minutes, as BBGM takes the most
// EWA), his college career line, national Player of the Year awards where
// a pro has MVPs, national titles, his schools where a pro has teams.

export const COLLEGE_HOF_STATS = ["gp", "min", "pts", "trb", "ast", "per"];

// (PER is worked out here.)
const BOX_STATS = COLLEGE_HOF_STATS.filter((stat) => stat !== "per");

const POY = "College Player of the Year";

export const collegeHallOfFame = async () => {
	const pids = g.get("collegeHof") ?? [];
	const players = await idb.merged.players.getAll({ pids });
	const schools = await getSchools();

	// Each season's PER, worked out once (it needs the season's every line).
	const perBySeason = new Map<
		number,
		Awaited<ReturnType<typeof collegePerOf>>
	>();
	const perOf = async (season: number) => {
		let per = perBySeason.get(season);
		if (!per) {
			per = await collegePerOf(season);
			perBySeason.set(season, per);
		}
		return per;
	};

	const out = [];
	for (const p of players) {
		const rows = (await getPlayerCollegeStats(p.pid)).filter(
			(row) => row.gp > 0,
		);
		if (rows.length === 0) {
			continue;
		}

		const career: Record<string, number> = { gp: 0, ba: 0 };
		let perMin = 0;
		let countTitles = 0;
		const valueBySid = new Map<number, number>();
		const seasons = [];
		for (const row of rows) {
			const line = decodeStatsRow(row);
			const totals: Record<string, number> = { gp: line.gp, ba: 0 };
			for (const key of COLLEGE_BOX_STATS) {
				totals[key] = line[key];
				career[key] = (career[key] ?? 0) + line[key];
			}
			career.gp! += line.gp;
			const per = (await perOf(row.season))(line);
			perMin += per * line.min;
			const value = per * line.min;
			valueBySid.set(row.sid, (valueBySid.get(row.sid) ?? 0) + value);
			if (
				(await getSchoolSeason(row.sid, row.season))?.tourneyRoundsWon === 6
			) {
				countTitles += 1;
			}
			const s = schools.get(row.sid);
			seasons.push({
				value,
				stats: {
					...processPlayerStats(totals as any, BOX_STATS, "perGame"),
					per,
					season: row.season,
					tid: schoolTid(row.sid),
					abbrev: s?.abbrev ?? "",
				},
			});
		}

		const best = maxBy(seasons, (season) => season.value)!;
		const collegeSeasons = new Set(rows.map((row) => row.season));
		const collegeRatings = p.ratings.filter((row) =>
			collegeSeasons.has(row.season),
		);
		const peakOvr = Math.max(
			0,
			...collegeRatings.map((row) => player.fuzzRating(row.ovr, row.fuzz)),
		);
		const bestRatings =
			collegeRatings.find((row) => row.season === best.stats.season) ??
			collegeRatings.at(-1);
		const sids = [...new Set(rows.map((row) => row.sid))];

		out.push({
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			// (Drafted only if he was picked.)
			draft: p.draft,
			// His last college season, where a pro has his retirement.
			retiredYear: rows.at(-1)!.season,
			bestPos: bestRatings?.pos ?? "?",
			peakOvr,
			countMvp: p.awards.filter((award) => award.type === POY).length,
			countTitles,
			bestStats: best.stats,
			careerStats: {
				...processPlayerStats(career as any, BOX_STATS, "perGame"),
				per: career.min! > 0 ? perMin / career.min! : 0,
			},
			statsTids: sids.map(schoolTid),
			legacyTid: schoolTid(
				maxBy([...valueBySid], ([, value]) => value)?.[0] ?? sids[0]!,
			),
		});
	}

	return {
		college: true,
		players: addFirstNameShort(out),
		stats: COLLEGE_HOF_STATS,
	};
};
