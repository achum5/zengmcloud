import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { idb } from "../db/index.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	pollWeekRanks,
	type SchoolPolls,
} from "../../common/collegeTypes.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import {
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";

// The college level's Top 25 (collegeLevel/polls.ts): the same page, the
// schools as its teams, with the media poll's points, first-place votes and
// everyone else receiving votes.
const movOf = (stats: Record<string, number>) =>
	stats.gp! > 0
		? (stats.pts! - stats.oppPts!) / stats.gp!
		: (undefined as number | undefined);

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

export const schoolBrief = (
	sid: number,
	schools: Map<number, Parameters<typeof schoolLogo>[0]>,
) => {
	const s = g.get("schoolInfoCache")[sid];
	return {
		tid: schoolTid(sid),
		abbrev: s?.abbrev ?? "",
		region: s?.region ?? "",
		name: s?.name ?? "",
		imgURL: schoolLogo(schools.get(sid) ?? { abbrev: s?.abbrev ?? "" }),
	};
};

const schoolTop25 = async (weekIn: number | "latest") => {
	const season = g.get("season");
	const polls = g.get("schoolPolls");
	const weeks = polls?.season === season ? polls.weeks : [];
	const index = pollWeekIndex(weeks, weekIn);
	const current = weeks[index];
	const previous = index > 0 ? weeks[index - 1] : undefined;
	const prevRanks = previous ? pollWeekRanks(previous) : undefined;
	const confs = g.get("collegeConfs") ?? [];
	const seasons = new Map(
		(await getSchoolSeasons(season)).map((ss) => [sidOfTid(ss.tid), ss]),
	);
	const schools = await getSchools();
	const teamStats = await getSchoolTeamStats(season);
	const latest = index === weeks.length - 1;

	const rows = (current?.sids ?? []).map((sid, i) => {
		const ss = seasons.get(sid);
		const rank = current!.ranks?.[i] ?? i + 1;
		const prevRank = prevRanks?.get(sid);
		return {
			...schoolBrief(sid, schools),
			rank,
			tied: (current!.ranks ?? []).filter((r) => r === rank).length > 1,
			conf:
				confs.find((c) => c.cid === g.get("schoolInfoCache")[sid]?.cid)
					?.abbrev ?? "",
			won: current!.won?.[i] ?? ss?.won ?? 0,
			lost: current!.lost?.[i] ?? ss?.lost ?? 0,
			// (Points for and against now: only this week's poll.)
			mov: latest ? movOf(sumSchoolStats(teamStats.get(sid))) : undefined,
			points: current!.points?.[i],
			firstPlace: current!.firstPlace?.[i],
			prevRank: previous
				? prevRank !== undefined && prevRank <= 25
					? prevRank
					: null
				: undefined,
		};
	});

	const ranked = new Set(current?.sids ?? []);
	const others = (current?.others ?? []).map(([sid, points]) => ({
		...schoolBrief(sid, schools),
		points,
	}));
	const dropped = previous
		? previous.sids
				.filter((sid) => !ranked.has(sid))
				.map((sid) => ({
					...schoolBrief(sid, schools),
					prevRank: prevRanks!.get(sid)!,
				}))
		: [];

	return {
		college: true as const,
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
				(g.get("schoolPollBallots")?.weeks[index]?.ballots.length ?? 0) >
					0) ||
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
		!updateEvents.has("newPhase")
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
			mov: undefined as number | undefined,
			prevRank: previous ? (prevIndex >= 0 ? prevIndex + 1 : null) : undefined,
			tied: false,
			points: undefined as number | undefined,
			firstPlace: undefined as number | undefined,
		});
	}

	return {
		college: true as const,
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
