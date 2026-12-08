import { confsByName } from "../../common/confs.ts";
import { collegeSeedLine } from "../../common/college.ts";
import { collegeTourneyUrlParts } from "../../common/collegePlayoffSeries.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { PHASE } from "../../common/constants.ts";
import { projectCollegeField } from "../core/college/tournaments.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";

// The projected NCAA field during the season (as if it were picked today),
// and the real fields - NCAA and NIT - once the postseason starts (the old
// college mode's).

// The college level's projected bracket is the national tournament page's
// now, till the field is picked: old links go there.
const processInputs = (params: RouteParams<"bracketology">) => {
	if (g.get("collegeLevel") && !g.get("college")) {
		const edition = Number.parseInt(params.edition ?? "");
		return {
			redirectUrl: helpers.leagueUrl(
				collegeTourneyUrlParts(
					g.get("collegeBracketology")?.season ?? g.get("season"),
					Number.isNaN(edition) ? undefined : `projection_${edition}`,
				),
			),
		};
	}
	return {};
};

const updateBracketology = async ({
	updateEvents,
}: ViewArgs<typeof processInputs>) => {
	if (
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	if (!g.get("college")) {
		return { college: false as const };
	}

	const season = g.get("season");
	const phase = g.get("phase");
	const teamInfoCache = g.get("teamInfoCache");
	const confs = confsByName(g.get("confs", "current"));
	const numPlayoffTeams = 64;

	const info = async (tid: number) => {
		const t = await idb.cache.teams.get(tid);
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			tid,
			season,
		]);
		return {
			tid,
			abbrev: teamInfoCache[tid]?.abbrev ?? "",
			region: teamInfoCache[tid]?.region ?? "",
			name: teamInfoCache[tid]?.name ?? "",
			conf: confs.find((c) => c.cid === t?.cid)?.abbrev ?? "",
			won: ts?.won ?? 0,
			lost: ts?.lost ?? 0,
		};
	};

	let projected = true;
	let field: number[] = [];
	let autobids = new Set<number>();
	let lastFourIn: number[] = [];
	let firstFourOut: number[] = [];

	const playoffSeries =
		phase >= PHASE.PLAYOFFS
			? await idb.cache.playoffSeries.get(season)
			: undefined;
	if (playoffSeries) {
		projected = false;
		const seeds: [number, number][] = [];
		for (const { home, away } of playoffSeries.series[0] ?? []) {
			seeds.push([home.seed, home.tid]);
			if (away) {
				seeds.push([away.seed, away.tid]);
			}
		}
		field = seeds.sort((a, b) => a[0] - b[0]).map(([, tid]) => tid);
	} else if (phase >= PHASE.REGULAR_SEASON && phase < PHASE.PLAYOFFS) {
		const teams = (await idb.cache.teams.getAll())
			.filter((t) => !t.disabled)
			.map((t) => ({ tid: t.tid, seasonAttrs: { cid: t.cid } }));
		const projection = await projectCollegeField(teams, numPlayoffTeams);
		field = projection.field.map((t) => t.tid);
		autobids = projection.autobids;
		lastFourIn = projection.lastFourIn.map((t) => t.tid);
		firstFourOut = projection.firstFourOut.map((t) => t.tid);
	}

	const seedLines: {
		seed: number;
		teams: Awaited<ReturnType<typeof info>>[];
	}[] = [];
	for (const [i, tid] of field.entries()) {
		const seed = collegeSeedLine(i + 1);
		if (!seedLines[seed - 1]) {
			seedLines[seed - 1] = { seed, teams: [] };
		}
		seedLines[seed - 1]!.teams.push(await info(tid));
	}

	// Conference tournaments: champions, or who's still alive.
	const tourney = g.get("collegeConfTourney");
	const confTourneys =
		tourney?.season === season
			? await Promise.all(
					confs.map(async (conf) => {
						const champ = tourney.champs[conf.cid];
						return {
							cid: conf.cid,
							name: conf.name,
							champ: champ !== undefined ? await info(champ) : undefined,
							alive: await Promise.all(
								(tourney.alive[conf.cid] ?? []).map(info),
							),
						};
					}),
				)
			: [];

	const nitState = g.get("collegeNit");
	const nit =
		nitState?.season === season
			? {
					field: await Promise.all(nitState.field.map(info)),
					alive: nitState.alive,
					champ: nitState.champ,
				}
			: undefined;

	return {
		college: true as const,
		collegeLevel: false as const,
		season,
		projected,
		seedLines,
		autobids: [...autobids],
		lastFourIn: await Promise.all(lastFourIn.map(info)),
		firstFourOut: await Promise.all(firstFourOut.map(info)),
		nit,
		confTourneys,
		userTid: g.get("userTid"),
	};
};

export default defineView({
	id: "bracketology",
	processInputs,
	load: updateBracketology,
});
