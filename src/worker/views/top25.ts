import { schoolPollsShown } from "../core/collegeLevel/ranks.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { collegeWatchScope } from "../core/collegeLevel/watchScope.ts";
import { getSchoolTeams, schoolTeamBrief } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { pollWeekRanks, type SchoolPolls } from "../../common/collegeTypes.ts";
import { schoolTid } from "../../common/college.ts";

// The college level's Top 25 (collegeLevel/polls.ts): the schools read as
// BBGM's pages read teams, with the media poll's points, first-place votes
// and everyone else receiving votes.

// Each poll of the season for the week dropdown, oldest first.
export const pollWeekOptions = (weeks: SchoolPolls["weeks"]) =>
	weeks.map((week, i) => ({
		key: i,
		label: week.final ? "Final" : i === 0 ? "Preseason" : `Week ${i}`,
	}));

// The week asked for ("latest" or past the end: the last one).
export const pollWeekIndex = (
	weeks: SchoolPolls["weeks"],
	week: number | "latest",
) =>
	week === "latest" || week >= weeks.length || week < 0
		? weeks.length - 1
		: week;

const schoolTop25 = async (weekIn: number | "latest") => {
	const season = g.get("season");
	const liveShown = await getLiveShown();
	const polls = schoolPollsShown(liveShown);
	const weeks = polls?.season === season ? polls.weeks : [];
	const index = pollWeekIndex(weeks, weekIn);
	const current = weeks[index];
	const previous = index > 0 ? weeks[index - 1] : undefined;
	const prevRanks = previous ? pollWeekRanks(previous) : undefined;
	const confs = g.get("collegeConfs") ?? [];
	const teams = await getSchoolTeams(season, liveShown);
	const latest = index === weeks.length - 1;
	// Watch List only (collegeLevel/watchScope.ts): the flagged players at
	// each school, by its row.
	const scope = await collegeWatchScope(season);
	const watchedAt = (sid: number) =>
		scope
			? (scope.byTid.get(schoolTid(sid)) ?? []).map((p) => ({
					pid: p.pid,
					name: `${p.firstName} ${p.lastName}`,
				}))
			: undefined;

	const rows = (current?.sids ?? []).map((sid, i) => {
		const t = teams.get(schoolTid(sid));
		const rank = current!.ranks?.[i] ?? i + 1;
		const prevRank = prevRanks?.get(sid);
		return {
			...schoolTeamBrief(sid, t),
			rank,
			tied: (current!.ranks ?? []).filter((r) => r === rank).length > 1,
			conf: confs.find((c) => c.cid === t?.seasonAttrs.cid)?.abbrev ?? "",
			won: current!.won?.[i] ?? t?.seasonAttrs.won ?? 0,
			lost: current!.lost?.[i] ?? t?.seasonAttrs.lost ?? 0,
			// (Points for and against now: only this week's poll.)
			stats: latest && t && t.stats.gp > 0 ? t.stats : undefined,
			points: current!.points?.[i],
			firstPlace: current!.firstPlace?.[i],
			watched: watchedAt(sid),
			prevRank: previous
				? prevRank !== undefined && prevRank <= 25
					? prevRank
					: null
				: undefined,
		};
	});

	const ranked = new Set(current?.sids ?? []);
	const others = (current?.others ?? []).map(([sid, points]) => ({
		...schoolTeamBrief(sid, teams.get(schoolTid(sid))),
		points,
	}));
	const dropped = previous
		? previous.sids
				.filter((sid) => !ranked.has(sid))
				.map((sid) => ({
					...schoolTeamBrief(sid, teams.get(schoolTid(sid))),
					prevRank: prevRanks!.get(sid)!,
				}))
		: [];

	return {
		college: true as const,
		watchOnly: scope !== undefined,
		final: current?.final,
		season,
		week: index,
		weeks: pollWeekOptions(weeks),
		rows,
		others,
		dropped,
		voters: current?.voters,
		hasBallots:
			(g.get("schoolPollBallots")?.season === season &&
				(g.get("schoolPollBallots")?.weeks[index]?.ballots.length ?? 0) > 0) ||
			false,
		userTid: shownSchoolSid() === undefined ? -1 : schoolTid(shownSchoolSid()!),
	};
};

// The weekly Top 25, with each team's movement since last week.
const processInputs = (params: RouteParams<"top25">) => {
	const week = Number.parseInt(params.week ?? "");
	return { week: Number.isNaN(week) ? ("latest" as const) : week };
};

const updateTop25 = async ({
	inputs,
	prevInputs,
	updateEvents,
}: ViewArgs<typeof processInputs>) => {
	if (
		inputs.week === prevInputs?.week &&
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase") &&
		!updateEvents.has("watchList")
	) {
		return;
	}
	if (!g.get("college")) {
		if (g.get("collegeLevel")) {
			return await schoolTop25(inputs.week);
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
			stats: undefined as
				{ gp: number; pts: number; oppPts: number } | undefined,
			prevRank: previous ? (prevIndex >= 0 ? prevIndex + 1 : null) : undefined,
			tied: false,
			points: undefined as number | undefined,
			firstPlace: undefined as number | undefined,
			watched: undefined as { pid: number; name: string }[] | undefined,
		});
	}

	return {
		college: true as const,
		watchOnly: false,
		final: undefined as boolean | undefined,
		season,
		week: weeks.length - 1,
		weeks: [] as ReturnType<typeof pollWeekOptions>,
		rows,
		others: [] as Awaited<ReturnType<typeof schoolTop25>>["others"],
		dropped: [] as Awaited<ReturnType<typeof schoolTop25>>["dropped"],
		voters: undefined as number | undefined,
		hasBallots: false,
		userTid: g.get("userTid"),
	};
};

export default defineView({
	id: "top25",
	processInputs,
	load: updateTop25,
});
