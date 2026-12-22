import { schoolPollsShown } from "../core/collegeLevel/ranks.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { schoolTid } from "../../common/college.ts";
import { pollWeekRanks } from "../../common/collegeTypes.ts";
import { pollWeekIndex, pollWeekOptions } from "./top25.ts";
import { getSchoolTeams, schoolTeamBrief } from "../core/collegeLevel/read.ts";

// Every ballot of a week's Top 25 (collegeLevel/polls.ts), as the real poll
// publishes its voters' ballots: all of them, or where each voter put one
// school.
const processInputs = (params: RouteParams<"top25Ballots">) => {
	const week = Number.parseInt(params.week ?? "");
	const team = validateTeam(params.team, ["all"], true);
	return {
		week: Number.isNaN(week) ? ("latest" as const) : week,
		team,
	};
};

const updateTop25Ballots = async ({
	inputs,
	prevInputs,
	updateEvents,
}: ViewArgs<typeof processInputs>) => {
	if (
		inputs.week === prevInputs?.week &&
		inputs.team === prevInputs?.team &&
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	const season = g.get("season");
	const liveShown = await getLiveShown();
	const polls = schoolPollsShown(liveShown);
	const weeks = polls?.season === season ? polls.weeks : [];
	const index = pollWeekIndex(weeks, inputs.week);
	const week = weeks[index];
	const allBallots = g.get("schoolPollBallots");
	const ballotsWeek =
		allBallots?.season === season ? allBallots.weeks[index] : undefined;
	const panel = g.get("schoolPollVoters");
	const voterByVid = new Map(
		(panel?.season === season ? panel.voters : []).map((v) => [v.vid, v]),
	);

	const voters = (ballotsWeek?.vids ?? []).map((vid, i) => {
		const v = voterByVid.get(vid);
		return {
			vid,
			name: v?.name ?? "",
			medium: v?.medium ?? "",
			town: v?.town ?? "",
			state: v?.state ?? "",
			ballot: ballotsWeek!.ballots[i]!.map(schoolTid),
		};
	});

	// Every school on a ballot, best in the poll first: the dropdown's, and
	// the grid's names and logos.
	const schools = await getSchoolTeams(season, liveShown);
	const ranks = week ? pollWeekRanks(week) : new Map<number, number>();
	const pointsBySid = new Map<number, number>([
		...(week?.sids ?? []).map(
			(sid, i) => [sid, week!.points?.[i] ?? 0] as [number, number],
		),
		...(week?.others ?? []),
	]);
	const teams = [...pointsBySid]
		.sort((a, b) => b[1] - a[1])
		.map(([sid, points]) => ({
			...schoolTeamBrief(sid, schools.get(schoolTid(sid))),
			rank: ranks.get(sid),
			points,
		}));

	return {
		college: true as const,
		season,
		week: index,
		weeks: pollWeekOptions(weeks),
		final: week?.final,
		team: inputs.team,
		teams,
		voters,
		userTid: shownSchoolSid() === undefined ? -1 : schoolTid(shownSchoolSid()!),
	};
};

export default defineView({
	id: "top25Ballots",
	processInputs,
	load: updateTop25Ballots,
});
