import {
	augmentPlayIns,
	augmentSeries,
	getAugmentTeam,
} from "../util/augmentSeries.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { nationalTabNames } from "../../common/collegeTourneyNames.ts";
import { PHASE } from "../../common/constants.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { confByCid, type ConfIdentity } from "../../common/confs.ts";
import { season, team } from "../core/index.ts";
import { InvalidPlayoffSettingsError } from "../core/season/genPlayoffSeries.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { PlayoffSeries } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../util/orderTeams.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { playoffBracketCells } from "../../common/playoffBracketCells.ts";
import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import {
	collegeTourneyIdOfRow,
	collegeTourneyPageOfRow,
	parseCollegeTourneyPage,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import {
	projectedConfTourneys,
	projectedNational,
} from "../core/collegeLevel/postseason.ts";
import { bracketologyPage } from "../core/collegeLevel/bracketology.ts";
import { getSchoolSeasons } from "../core/collegeLevel/read.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	getLiveGate,
	unplayPlayIns,
	unplaySeries,
} from "../util/liveGameGate.ts";

// THE COLLEGE LEVEL (/playoffs/<season>/college): its tournaments are rows
// of this store too (common/collegePlayoffSeries.ts), each a bracket as the
// pros' playoffs are, its teams augmented as theirs are
// (getAugmentTeam over the schools' rows). On top: a conference
// tournament's teams show their conference record, and a projected
// bracket's their record as of that edition.
const collegeTourneyData = async (season: number) => {
	const augmentTeam = await getAugmentTeam(season, true);
	const confRecords = new Map(
		(await getSchoolSeasons(season)).map((ss) => [
			ss.tid,
			{ won: ss.wonConf, lost: ss.lostConf },
		]),
	);
	const schoolInfo = g.get("schoolInfoCache");

	return async (
		row: CollegePlayoffSeries,
		{
			projected,
			recordOf,
		}: {
			// As it would be if its regular season ended now
			// (projectedConfTourneys).
			projected?: boolean;
			recordOf?: (tid: number) => { won: number; lost: number };
		} = {},
	) => {
		const conf = row.college.kind === "confTourney";
		const series = await augmentSeries(row.series, season, (team) => {
			const t = augmentTeam(team);
			if (team.tid < 0) {
				return t;
			}
			return {
				...t,
				regularSeason: recordOf?.(team.tid) ?? t.regularSeason,
				confRecord: conf ? confRecords.get(team.tid) : undefined,
			};
		});
		const champion =
			row.college.champion === undefined
				? undefined
				: schoolInfo[sidOfTid(row.college.champion)];
		// (Before its first game: the night it starts.)
		const firstNight = row.college.nights?.[0]?.[0];
		const started = row.series.some((round) =>
			round.some((m) => m.home.pts !== undefined || m.away?.pts !== undefined),
		);
		return {
			key: row.season,
			page: collegeTourneyPageOfRow(row),
			id: collegeTourneyIdOfRow(row),
			kind: row.college.kind,
			name: row.college.name,
			cid: row.college.cid,
			regions: row.college.regions,
			series,
			champion: champion
				? {
						tid: row.college.champion!,
						abbrev: champion.abbrev,
						name: `${champion.region} ${champion.name}`,
					}
				: undefined,
			mvp: row.college.mvp,
			projected: !!projected,
			starts:
				conf && !started && firstNight !== undefined
					? formatGameDate(collegeDayDate(row.college.season, firstNight))
					: undefined,
		};
	};
};

export const collegePlayoffs = async (season: number, pageIn: string) => {
	const rows = await idb.merged.playoffSeries.getCollege(season);
	const tournament = await collegeTourneyData(season);
	const page = parseCollegeTourneyPage(pageIn);
	const current = season === g.get("season");
	// Before the field is picked: the projected bracket's latest edition (or
	// the one asked for), else as it would be if the season ended now.
	const bracketology =
		current && page.kind === "national"
			? await bracketologyPage(
					season,
					page.edition ?? "latest",
					await getLiveShown(),
				)
			: undefined;
	let projection;
	if (bracketology) {
		const { row, recordOf, ...rest } = bracketology;
		projection = { ...rest, bracket: await tournament(row, { recordOf }) };
	}
	const projected =
		current && !bracketology ? await projectedNational(season) : undefined;
	// Every conference's tournament at all times: one not made yet as it
	// would be if its regular season ended now.
	const projectedConfs = current ? await projectedConfTourneys(season) : [];
	const userSid = shownSchoolSid();
	return {
		college: true as const,
		projection,
		projected: projected ? await tournament(projected) : undefined,
		season,
		nationalName: g.get("collegeTourneyName") || "National Tournament",
		secondName: g.get("collegeSecondTourneyName") || "Invitational",
		// Which tournament's page this is (collegeTourneyPageOfRow).
		page,
		tabNames: nationalTabNames(g.get("collegeTourneyNames")),
		tournaments: await Promise.all([
			...rows.sort((a, b) => a.season - b.season).map((row) => tournament(row)),
			...projectedConfs.map((row) => tournament(row, { projected: true })),
		]),
		userCid:
			userSid !== undefined
				? g.get("schoolInfoCache")[userSid]?.cid
				: undefined,
		userTid: userSid !== undefined ? schoolTid(userSid) : g.get("userTid"),
	};
};

type TeamToEdit = {
	tid: number;
	cid: number;
	region: string;
	name: string;
	seed: number | undefined;
	imgURL: string | undefined;
	imgURLSmall: string | undefined;
	record: string;
};

export default defineView({
	id: "playoffs",
	processInputs: (params: RouteParams<"playoffs">) => ({
		...validateSeasonOnly(params),
		// The college level's tournaments (collegePlayoffs).
		college: params.type === "college" && g.get("collegeLevel"),
		// Its tournament (/playoffs/<season>/college/<tourney>).
		tourney: params.tourney ?? "",
	}),
	load: async ({
		inputs,
		updateEvents,
		prevInputs,
	}): Promise<
		| Awaited<ReturnType<typeof collegePlayoffs>>
		| {
				canEdit: boolean;
				confNames: string[];
				// The same conferences with their logos, for the bracket headings.
				confIdentities: ConfIdentity[];
				finalMatchups: boolean;
				matchups: {
					matchup: [number, number];
					rowspan: number;
				}[][];
				numGamesPlayoffSeries: number[];
				numGamesToWinSeries: number[];
				playIns: Awaited<ReturnType<typeof augmentPlayIns>> | undefined;
				playoffsByConf: number | false;
				season: number;
				series: Awaited<ReturnType<typeof augmentSeries>>;
				teamsToEdit: TeamToEdit[];
		  }
		| { errorMessage: string }
		| undefined
	> => {
		if (inputs.college) {
			if (
				updateEvents.has("firstRun") ||
				inputs.season !== prevInputs?.season ||
				!prevInputs?.college ||
				inputs.tourney !== prevInputs.tourney ||
				updateEvents.has("gameSim") ||
				updateEvents.has("playoffs") ||
				updateEvents.has("gameAttributes")
			) {
				return collegePlayoffs(inputs.season, inputs.tourney);
			}
			return;
		}
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playoffs") ||
			inputs.season !== prevInputs?.season ||
			(inputs.season === g.get("season") && updateEvents.has("gameSim")) ||
			(inputs.season === g.get("season") && updateEvents.has("liveGames"))
		) {
			let finalMatchups = false;
			let series: PlayoffSeries["series"];
			let playIns: PlayoffSeries["playIns"];

			const gate =
				inputs.season === g.get("season") ? await getLiveGate() : undefined;
			// (Not drawn up yet while the regular season's last game, whose
			// tip-off drew it up, is still being played live.)
			const playoffSeries =
				gate?.phase !== undefined && gate.phase < PHASE.PLAYOFFS
					? undefined
					: await idb.merged.playoffSeries.get(inputs.season);

			if (playoffSeries) {
				series = playoffSeries.series;
				playIns = playoffSeries.playIns;
				// (A game still being played live hasn't happened yet here -
				// see liveGameGate.ts.)
				if (gate && gate.games.size > 0) {
					series = unplaySeries(series, gate.games.values());
					const before = unplayPlayIns(series[0], playIns, gate.games.values());
					if (before.firstRound && before.firstRound !== series[0]) {
						series = [before.firstRound, ...series.slice(1)];
					}
					playIns = before.playIns as typeof playIns;
				}
				finalMatchups = true;
			} else {
				let result;
				try {
					// (Projected from the records as shown: a game still being
					// played live isn't in them yet.)
					result = await season.genPlayoffSeries(await getLiveShown());
				} catch (error) {
					if (error instanceof InvalidPlayoffSettingsError) {
						return {
							errorMessage: `Invalid playoff settings: ${error.message}`,
						};
					}
					throw error;
				}
				series = result.series;
				playIns = result.playIns;
			}

			const series2 = await augmentSeries(series, inputs.season);
			const playIns2 = playIns
				? await augmentPlayIns(playIns, inputs.season)
				: undefined;

			// Formatting for the table in playoffs.html
			const matchups = playoffBracketCells(series.length);

			const confNames = g.get("confs", inputs.season).map((conf) => conf.name); // Display the current or archived playoffs
			// The same conferences with their logos, for the bracket headings.
			const confIdentities = g
				.get("confs", inputs.season)
				.map((conf) => confByCid([conf], conf.cid)!);

			const numGamesPlayoffSeries = g.get(
				"numGamesPlayoffSeries",
				inputs.season,
			);

			const playoffsByConf = await season.getPlayoffsByConf(inputs.season);

			let canEdit =
				finalMatchups && g.get("godMode") && inputs.season === g.get("season");
			if (playIns) {
				for (const playIn of playIns) {
					if (playIn.length > 2) {
						// Play-in tournament started
						canEdit = false;
					}
				}
			}
			if (series.length === 0) {
				canEdit = false;
			} else {
				for (const matchup of series[0]!) {
					if (matchup.home.won > 0 || (matchup.away && matchup.away.won > 0)) {
						canEdit = false;
					}
				}
			}

			let teamsToEdit: TeamToEdit[] = [];
			if (canEdit) {
				const teamsUnsorted = await team.getFormattedAll({
					attrs: ["tid", "region", "name", "imgURL", "imgURLSmall"],
					seasonAttrs: ORDER_TEAMS_SEASON_ATTRS,
					stats: ORDER_TEAMS_STATS,
					season: g.get("season"),
					active: true,
					showNoStats: true,
				});

				// Sort teams by normal playoff order
				let teams: typeof teamsUnsorted;
				if (playoffsByConf !== false) {
					teams = [];
					const teamsByConf = Map.groupBy(
						teamsUnsorted,
						(t) => t.seasonAttrs.cid,
					);
					for (const teamsConf of teamsByConf.values()) {
						teams.push(...(await orderTeams(teamsConf, teamsUnsorted)));
					}
				} else {
					teams = await orderTeams(teamsUnsorted, teamsUnsorted);
				}

				// All first round matchups
				const matchupsToCheck = [
					...series[0]!,
					...(playIns ? playIns.flatMap((playIn) => playIn.slice(0, 2)) : []),
				];

				const seedsByTid = new Map();
				for (const matchup of matchupsToCheck) {
					seedsByTid.set(matchup.home.tid, matchup.home.seed);
					if (matchup.away && !matchup.away.pendingPlayIn) {
						seedsByTid.set(matchup.away.tid, matchup.away.seed);
					}
				}

				teamsToEdit = teams.map((t) => ({
					tid: t.tid,
					cid: t.seasonAttrs.cid,
					region: t.region,
					name: t.name,
					seed: seedsByTid.get(t.tid),
					imgURL: t.imgURL,
					imgURLSmall: t.imgURLSmall,
					record: helpers.formatRecord(t.seasonAttrs),
				}));
			}

			return {
				canEdit,
				confNames,
				confIdentities,
				finalMatchups,
				matchups,
				numGamesPlayoffSeries,
				numGamesToWinSeries: numGamesPlayoffSeries.map((numGames, round) =>
					helpers.numGamesToWinRound(round, inputs.season),
				),
				playIns: playIns2,
				playoffsByConf,
				season: inputs.season,
				series: series2,
				teamsToEdit,
			};
		}
	},
});
