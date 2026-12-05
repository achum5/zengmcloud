import { idb } from "../db/index.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import {
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";

// The college level's Top 25 (collegeLevel/polls.ts): the same page, the
// schools as its teams.
const movOf = (stats: Record<string, number>) =>
	stats.gp! > 0
		? (stats.pts! - stats.oppPts!) / stats.gp!
		: (undefined as number | undefined);

const schoolTop25 = async () => {
	const season = g.get("season");
	const polls = g.get("schoolPolls");
	const weeks = polls?.season === season ? polls.weeks : [];
	const current = weeks.at(-1);
	const previous = weeks.length > 1 ? weeks.at(-2)! : undefined;
	const schoolInfoCache = g.get("schoolInfoCache");
	const confs = g.get("collegeConfs") ?? [];
	const seasons = new Map(
		(await getSchoolSeasons(season)).map((ss) => [sidOfTid(ss.tid), ss]),
	);
	const schools = await getSchools();
	const teamStats = await getSchoolTeamStats(season);

	const rows = (current?.sids ?? []).map((sid, i) => {
		const s = schoolInfoCache[sid];
		const ss = seasons.get(sid);
		const prevIndex = previous ? previous.sids.indexOf(sid) : -1;
		return {
			rank: i + 1,
			tid: schoolTid(sid),
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			name: s?.name ?? "",
			imgURL: schoolLogo(schools.get(sid) ?? { abbrev: s?.abbrev ?? "" }),
			conf: confs.find((c) => c.cid === s?.cid)?.abbrev ?? "",
			won: ss?.won ?? 0,
			lost: ss?.lost ?? 0,
			mov: movOf(sumSchoolStats(teamStats.get(sid))),
			prevRank: previous ? (prevIndex >= 0 ? prevIndex + 1 : null) : undefined,
		};
	});

	return {
		college: true as const,
		final: current?.final,
		season,
		week: weeks.length - 1,
		rows,
		userTid: g.get("userSid") === undefined ? -1 : schoolTid(g.get("userSid")!),
	};
};

// The weekly Top 25, with each team's movement since last week.
const updateTop25 = async ({ updateEvents }: ViewArgs) => {
	if (
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	if (!g.get("college")) {
		if (g.get("collegeLevel")) {
			return (await schoolTop25()) as never;
		}
		return { college: false as const };
	}

	const season = g.get("season");
	const polls = g.get("collegePolls");
	const weeks = polls?.season === season ? polls.weeks : [];
	const current = weeks.at(-1) ?? [];
	const previous = weeks.length > 1 ? weeks.at(-2)! : undefined;
	const teamInfoCache = g.get("teamInfoCache");
	const confs = g.get("confs", "current");

	const rows = [];
	for (const [i, tid] of current.entries()) {
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			tid,
			season,
		]);
		const prevIndex = previous ? previous.indexOf(tid) : -1;
		const t = await idb.cache.teams.get(tid);
		rows.push({
			rank: i + 1,
			tid,
			abbrev: teamInfoCache[tid]?.abbrev ?? "",
			region: teamInfoCache[tid]?.region ?? "",
			name: teamInfoCache[tid]?.name ?? "",
			imgURL: teamInfoCache[tid]?.imgURL,
			conf: confs.find((c) => c.cid === t?.cid)?.abbrev ?? "",
			won: ts?.won ?? 0,
			lost: ts?.lost ?? 0,
			mov: undefined as number | undefined,
			prevRank: previous ? (prevIndex >= 0 ? prevIndex + 1 : null) : undefined,
		});
	}

	return {
		college: true as const,
		final: undefined as boolean | undefined,
		season,
		week: weeks.length - 1,
		rows,
		userTid: g.get("userTid"),
	};
};

export default defineView({
	id: "top25",
	load: updateTop25,
});
