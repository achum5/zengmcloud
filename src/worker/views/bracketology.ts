import { collegeEfficiency } from "../core/collegeLevel/efficiency.ts";
import {
	collegeRegionNames,
	nationalTabNames,
} from "../../common/collegeTourneyNames.ts";
import {
	collegeDayDate,
	collegeSeedLine,
	schoolTid,
} from "../../common/college.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { collegePlayoffRow } from "../../common/collegePlayoffSeries.ts";
import { editionDays, teamSheets } from "../core/collegeLevel/bracketology.ts";
import { bracketOfPlaced } from "../core/collegeLevel/postseason.ts";
import {
	getCollegeSeasonTournaments,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import { sidOfTid } from "../../common/college.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeTournamentOf } from "./playoffs.ts";
import { schoolBrief } from "./top25.ts";
import { PHASE } from "../../common/constants.ts";
import { projectCollegeField } from "../core/college/tournaments.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";

// The projected NCAA field during the season (as if it were picked today),
// and the real fields - NCAA and NIT - once the postseason starts.
// THE COLLEGE LEVEL'S PROJECTED BRACKET (collegeLevel/bracketology.ts): an
// edition of the season's, the bracket as the Tournament page draws one, the
// seed list down the S-curve with each team's sheet, the bubble, bids by
// conference, and moves since the edition before.
const editionLabel = (season: number, day: number, final: boolean) =>
	day === 0
		? "Preseason"
		: `${formatGameDate(collegeDayDate(season, day))}${final ? " (Final)" : ""}`;

const schoolBracketology = async (editionIn: number | "latest") => {
	const bracketology = g.get("collegeBracketology");
	const season = bracketology?.season ?? g.get("season");
	const editions = bracketology?.editions ?? [];
	const userSid = g.get("userSid");
	const userTid = userSid === undefined ? -1 : schoolTid(userSid);
	const fieldPicked = (await getCollegeSeasonTournaments(season)).some(
		(row) => row.college.kind === "ncaa",
	);
	const isFinal = (i: number) =>
		!!editions[i]?.final || (fieldPicked && i === editions.length - 1);
	const options = editions.map((e, i) => ({
		key: i,
		label: editionLabel(season, e.day, isFinal(i)),
	}));
	const index =
		editionIn === "latest" || editionIn >= editions.length || editionIn < 0
			? editions.length - 1
			: editionIn;
	const edition = editions[index];
	if (!edition) {
		return {
			college: true as const,
			collegeLevel: true as const,
			season,
			edition: 0,
			editions: options,
			empty: true as const,
		};
	}
	const previous = index > 0 ? editions[index - 1] : undefined;

	// When it's out, and the next one (only for the latest).
	const days = editionDays(season);
	const nextDay =
		index === editions.length - 1 && !isFinal(index)
			? days.find((day) => day > edition.day)
			: undefined;

	const schools = await getSchools();
	const confs = g.get("collegeConfs") ?? [];
	const confOf = (sid: number) =>
		confs.find((c) => c.cid === schools.get(sid)?.cid);
	const { sheetOf } = await teamSheets(season, edition.through);
	// Efficiency ratings rank through the same night (collegeLevel/
	// efficiency.ts), with the power rating on the team sheet as the real
	// ones list the predictive ratings beside the committee's.
	const effRanks = new Map(
		[...(await collegeEfficiency(season, edition.through)).ratings]
			.sort(([, a], [, b]) => b.o - b.d - (a.o - a.d))
			.map(([tid], i) => [sidOfTid(tid), i + 1]),
	);
	const autos = new Set(edition.autos);
	const openingAtLarge = new Set(edition.openingAtLarge);
	const prevSeeds = previous
		? new Map(previous.field.map(([sid, , seed]) => [sid, seed]))
		: undefined;

	// The real field, once it's picked: how close this edition came.
	const actualSeeds = new Map<number, number>();
	if (fieldPicked) {
		for (const ss of await getSchoolSeasons(season)) {
			if (ss.seed !== undefined && ss.playoffRoundsWon >= 0) {
				actualSeeds.set(sidOfTid(ss.tid), ss.seed);
			}
		}
	}

	const teamRow = (sid: number) => {
		const sheet = sheetOf(sid);
		return {
			...schoolBrief(sid, schools),
			conf: confOf(sid)?.abbrev ?? "",
			won: sheet.won,
			lost: sheet.lost,
			rank: sheet.rank,
			effRank: effRanks.get(sid),
			quadrants: sheet.quadrants,
		};
	};
	const seedList = edition.field.map(([sid, region, seed], i) => ({
		...teamRow(sid),
		overall: i + 1,
		seed,
		regionName: collegeRegionNames(g.get("collegeTourneyNames"))[region] ?? "",
		auto: autos.has(sid),
		opening:
			edition.field.filter(([, r, s]) => r === region && s === seed).length > 1,
		prevSeed: prevSeeds ? (prevSeeds.get(sid) ?? null) : undefined,
		actualSeed: fieldPicked ? (actualSeeds.get(sid) ?? null) : undefined,
	}));

	// The bubble: the last at-large teams in (the last four with a bye past
	// the opening round, and the last four in), the first ones out.
	const atLarge = edition.field
		.map(([sid]) => sid)
		.filter((sid) => !autos.has(sid));
	const byes = atLarge.filter((sid) => !openingAtLarge.has(sid));
	const bubbleRow = (sid: number) => ({
		...teamRow(sid),
		seed: edition.field.find(([s]) => s === sid)?.[2],
		prevSeed: prevSeeds ? (prevSeeds.get(sid) ?? null) : undefined,
	});
	const bubble = [
		...(openingAtLarge.size > 0
			? [{ title: "Last four byes", teams: byes.slice(-4).map(bubbleRow) }]
			: []),
		{ title: "Last four in", teams: atLarge.slice(-4).map(bubbleRow) },
		{ title: "First four out", teams: edition.out.slice(0, 4).map(bubbleRow) },
		{ title: "Next four out", teams: edition.out.slice(4, 8).map(bubbleRow) },
	];
	const inField = new Set(edition.field.map(([sid]) => sid));
	const movingIn = previous
		? edition.field
				.map(([sid]) => sid)
				.filter((sid) => !prevSeeds!.has(sid))
				.map((sid) => schoolBrief(sid, schools))
		: [];
	const movingOut = previous
		? previous.field
				.map(([sid]) => sid)
				.filter((sid) => !inField.has(sid))
				.map((sid) => schoolBrief(sid, schools))
		: [];

	// Bids by conference: most first.
	const byConf = new Map<number, typeof seedList>();
	for (const row of seedList) {
		const cid = confOf(sidOfTid(row.tid))?.cid ?? -1;
		byConf.set(cid, [...(byConf.get(cid) ?? []), row]);
	}
	const conferences = [...byConf.entries()]
		.map(([cid, rows]) => {
			const conf = confs.find((c) => c.cid === cid);
			return {
				cid,
				name: conf?.name ?? "",
				abbrev: conf?.abbrev ?? "",
				teams: rows.map((row) => ({
					tid: row.tid,
					abbrev: row.abbrev,
					region: row.region,
					seed: row.seed,
					auto: row.auto,
				})),
			};
		})
		.sort(
			(a, b) => b.teams.length - a.teams.length || a.name.localeCompare(b.name),
		);

	// The bracket, drawn as the Tournament page draws the real one, each
	// team's record as of this edition.
	const placed = new Map<string, { sids: number[] }>();
	for (const [sid, region, seed] of edition.field) {
		const key = `${region}-${seed}`;
		placed.set(key, { sids: [...(placed.get(key)?.sids ?? []), sid] });
	}
	const { tournament } = await collegeTournamentOf(season);
	const drawn = tournament(
		collegePlayoffRow(
			bracketOfPlaced(season, placed, -1),
			season,
			(sid) => schools.get(sid)?.cid ?? 0,
		),
	);
	const bracket = {
		...drawn,
		series: drawn.series.map((round) =>
			round.map((matchup) => {
				const record = (team: (typeof matchup)["home"]) => {
					if (team.tid < 0) {
						return team;
					}
					const sheet = sheetOf(sidOfTid(team.tid));
					return {
						...team,
						regularSeason: { won: sheet.won, lost: sheet.lost },
					};
				};
				return {
					...matchup,
					home: record(matchup.home),
					away: matchup.away ? record(matchup.away) : undefined,
				};
			}),
		),
	};

	let grade;
	if (fieldPicked && isFinal(index)) {
		let teams = 0;
		let exact = 0;
		let withinOne = 0;
		for (const row of seedList) {
			const actual = actualSeeds.get(sidOfTid(row.tid));
			if (actual !== undefined) {
				teams += 1;
				exact += actual === row.seed ? 1 : 0;
				withinOne += Math.abs(actual - row.seed) <= 1 ? 1 : 0;
			}
		}
		grade = { teams, exact, withinOne, field: seedList.length };
	}

	return {
		college: true as const,
		collegeLevel: true as const,
		season,
		edition: index,
		editions: options,
		empty: false as const,
		final: isFinal(index),
		next:
			nextDay === undefined
				? undefined
				: formatGameDate(collegeDayDate(season, nextDay), "long"),
		bracket,
		seedList,
		bubble,
		movingIn,
		movingOut,
		conferences,
		grade,
		userTid,
		tabNames: nationalTabNames(g.get("collegeTourneyNames")),
	};
};

const processInputs = (params: RouteParams<"bracketology">) => {
	const edition = Number.parseInt(params.edition ?? "");
	return { edition: Number.isNaN(edition) ? ("latest" as const) : edition };
};

const updateBracketology = async ({
	inputs,
	prevInputs,
	updateEvents,
}: ViewArgs<typeof processInputs>) => {
	if (
		inputs.edition === prevInputs?.edition &&
		!updateEvents.has("firstRun") &&
		!updateEvents.has("gameSim") &&
		!updateEvents.has("newPhase")
	) {
		return;
	}
	if (!g.get("college")) {
		if (g.get("collegeLevel")) {
			return await schoolBracketology(inputs.edition);
		}
		return { college: false as const };
	}

	const season = g.get("season");
	const phase = g.get("phase");
	const teamInfoCache = g.get("teamInfoCache");
	const confs = g.get("confs", "current");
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
