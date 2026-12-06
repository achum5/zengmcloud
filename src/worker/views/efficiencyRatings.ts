import { g } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import type { SchoolEfficiency } from "../../common/collegeTypes.ts";
import {
	getSchools,
	getSchoolSeasons,
	schoolSeasonsNow,
} from "../core/collegeLevel/read.ts";
import { collegeEfficiency } from "../core/collegeLevel/efficiency.ts";
import { schoolBrief } from "./top25.ts";

// THE COLLEGE LEVEL'S EFFICIENCY RATINGS (collegeLevel/efficiency.ts):
// every school by adjusted efficiency margin, with its adjusted offense,
// defense, tempo, luck and strength of schedule, each ranked. This season
// live from its games; a past one as saved when it ended (or from its box
// scores, if it ended before the ratings were kept).

const STATS = [
	"em",
	"o",
	"d",
	"t",
	"luck",
	"sos",
	"oppO",
	"oppD",
	"ncsos",
] as const;
type Stat = (typeof STATS)[number];
// Lower is better for these (points allowed).
const LOW_BEST = new Set<Stat>(["d", "oppD"]);

const processInputs = (params: RouteParams<"efficiencyRatings">) => ({
	season: validateSeason(params.season),
});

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
	const rows = current
		? await schoolSeasonsNow(season)
		: await getSchoolSeasons(season);

	// Each school's numbers: saved at the season's end, or worked out now.
	const effs = new Map<number, SchoolEfficiency>();
	let preseason = false;
	if (!current && rows.some((ss) => ss.eff)) {
		for (const ss of rows) {
			if (ss.eff) {
				effs.set(ss.tid, ss.eff);
			}
		}
	} else {
		const eff = await collegeEfficiency(season);
		preseason = eff.numGames === 0;
		for (const [tid, r] of eff.ratings) {
			effs.set(tid, r);
		}
	}

	const schools = await getSchools();
	const confs = g.get("collegeConfs") ?? [];
	const teams = rows.flatMap((ss) => {
		const e = effs.get(ss.tid);
		if (!e) {
			return [];
		}
		const sid = sidOfTid(ss.tid);
		return [
			{
				...schoolBrief(sid, schools),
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
				stats: {
					em: e.o - e.d,
					o: e.o,
					d: e.d,
					t: e.t,
					luck: e.luck,
					sos: e.sos,
					oppO: e.oppO,
					oppD: e.oppD,
					ncsos: e.ncsos,
				} as Record<Stat, number>,
				ranks: {} as Record<Stat, number>,
			},
		];
	});
	for (const stat of STATS) {
		const sorted = [...teams].sort((a, b) =>
			LOW_BEST.has(stat)
				? a.stats[stat] - b.stats[stat]
				: b.stats[stat] - a.stats[stat],
		);
		for (const [i, t] of sorted.entries()) {
			t.ranks[stat] = i + 1;
		}
	}
	teams.sort((a, b) => a.ranks.em - b.ranks.em);

	return {
		collegeLevel: true as const,
		season,
		preseason,
		teams,
		userTid: g.get("userSid") === undefined ? -1 : schoolTid(g.get("userSid")!),
	};
};

export default defineView({
	id: "efficiencyRatings",
	processInputs,
	load: updateEfficiencyRatings,
});
