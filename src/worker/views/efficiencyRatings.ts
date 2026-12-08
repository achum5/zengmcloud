import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { rankedEfficiency } from "../core/collegeLevel/efficiency.ts";
import { schoolBrief } from "./top25.ts";
import { loadPowerRankings } from "./powerRankings.ts";

// THE COLLEGE LEVEL'S EFFICIENCY RATINGS (collegeLevel/efficiency.ts):
// every school by adjusted efficiency margin, with its adjusted offense,
// defense, tempo, luck and strength of schedule, each ranked. This season
// live from its games; a past one as saved when it ended (or from its box
// scores, if it ended before the ratings were kept).
//
// It is the college side's power rankings too (Alex 12-07): each school's
// team rating, last ten, margin, age and rating ranks ride along behind the
// efficiency numbers, read the way the pro Power Rankings reads them.

const processInputs = (params: RouteParams<"efficiencyRatings">) => ({
	season: validateSeason(params.season),
});

type PowerRankingsTeam = Awaited<
	ReturnType<typeof loadPowerRankings>
>["teams"][number];

const powerRankingsPart = (t: PowerRankingsTeam | undefined) =>
	t === undefined
		? undefined
		: {
				lastTen: t.seasonAttrs.lastTen,
				stats: t.stats,
				ovr: t.powerRankings.ovr,
				ovrCurrent: t.powerRankings.ovrCurrent,
				other: t.powerRankings.other,
				otherCurrent: t.powerRankings.otherCurrent,
				avgAge: t.powerRankings.avgAge,
			};

const updateEfficiencyRatings = async ({
	inputs,
	prevInputs,
	updateEvents,
}: ViewArgs<typeof processInputs>) => {
	if (
		inputs.season === prevInputs?.season &&
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	if (!g.get("collegeLevel")) {
		return { collegeLevel: false as const };
	}

	const season = inputs.season;
	const current = season === g.get("season");
	const { preseason, teams: ranked } = await rankedEfficiency(season);

	const schools = await getSchools();
	const confs = g.get("collegeConfs") ?? [];
	const powerRankings = await loadPowerRankings({
		college: true,
		playoffs: "regularSeason",
		season,
	});
	const prByTid = new Map(powerRankings.teams.map((t) => [t.tid, t]));
	const teams = ranked.map(({ ss, stats, ranks }) => ({
		...schoolBrief(sidOfTid(ss.tid), schools),
		// (The row's own names for a past season.)
		...(current
			? {}
			: {
					abbrev: ss.abbrev ?? "",
					region: ss.region ?? "",
					name: ss.name ?? "",
				}),
		conf: confs.find((c) => c.cid === ss.cid)?.abbrev ?? "",
		won: ss.won,
		lost: ss.lost,
		stats,
		ranks,
		powerRankings: powerRankingsPart(prByTid.get(ss.tid)),
	}));

	return {
		collegeLevel: true as const,
		season,
		preseason,
		teams,
		teamOvr: powerRankings.teamOvr,
		userTid: shownSchoolSid() === undefined ? -1 : schoolTid(shownSchoolSid()!),
	};
};

export default defineView({
	id: "efficiencyRatings",
	processInputs,
	load: updateEfficiencyRatings,
});
