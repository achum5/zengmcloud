import { nationalTabNames } from "../../common/collegeTourneyNames.ts";
import { PHASE } from "../../common/constants.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { confByCid, type ConfIdentity } from "../../common/confs.ts";
import { season, team } from "../core/index.ts";
import { InvalidPlayoffSettingsError } from "../core/season/genPlayoffSeries.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { PlayoffSeries, PlayoffSeriesTeam } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../util/orderTeams.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { playoffBracketCells } from "../../common/playoffBracketCells.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	collegeTourneyIdOfRow,
	collegeTourneyPageOfRow,
	parseCollegeTourneyPage,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { schoolPostseasonRecords } from "../core/collegeLevel/headToHead.ts";
import { projectedNational } from "../core/collegeLevel/postseason.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	getLiveGate,
	unplayPlayIns,
	unplaySeries,
} from "../util/liveGameGate.ts";

// THE COLLEGE LEVEL (/playoffs/<season>/college): its tournaments are rows
// of this store too (common/collegePlayoffSeries.ts), each drawn as the pros'
// bracket is. Only the teams come from somewhere else: schools, their record
// going in being the season's less its postseason games. (Also the
// projected brackets' rows, bracketology.ts.)
export const collegeTournamentOf = async (season: number) => {
	const schools = await getSchools();
	const seasonRows = new Map(
		(await getSchoolSeasons(season)).map((ss) => [ss.tid, ss]),
	);
	const postseason = await schoolPostseasonRecords(season);
	const augmentTeam = (team: PlayoffSeriesTeam) => {
		const s = team.tid >= 0 ? schools.get(sidOfTid(team.tid)) : undefined;
		const ss = seasonRows.get(team.tid);
		const post = postseason.get(team.tid);
		return {
			...team,
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			colors:
				s?.colors ??
				(["#000000", "#cccccc", "#ffffff"] as [string, string, string]),
			imgURL: s ? schoolLogo(s) : undefined,
			regularSeason: {
				won: (ss?.won ?? 0) - (post?.won ?? 0),
				lost: (ss?.lost ?? 0) - (post?.lost ?? 0),
			},
		};
	};
	const schoolName = (tid: number | undefined) => {
		const s = tid === undefined ? undefined : schools.get(sidOfTid(tid));
		return s
			? {
					tid: schoolTid(s.sid),
					abbrev: s.abbrev,
					name: `${s.region} ${s.name}`,
				}
			: undefined;
	};
	const tournament = (row: CollegePlayoffSeries) => ({
		key: row.season,
		page: collegeTourneyPageOfRow(row),
		id: collegeTourneyIdOfRow(row),
		kind: row.college.kind,
		name: row.college.name,
		cid: row.college.cid,
		regions: row.college.regions,
		series: row.series.map((round) =>
			round.map(({ home, away, ...matchup }) => ({
				...matchup,
				home: augmentTeam(home),
				away: away ? augmentTeam(away) : undefined,
			})),
		),
		champion: schoolName(row.college.champion),
		mvp: row.college.mvp,
	});
	return { tournament, schools };
};

export const collegePlayoffs = async (season: number, page: string) => {
	const rows = await idb.merged.playoffSeries.getCollege(season);
	const { tournament, schools } = await collegeTournamentOf(season);
	// Before the field is picked: as it would be if the season ended now.
	const projected =
		season === g.get("season") ? await projectedNational(season) : undefined;
	const userSid = g.get("userSid");
	return {
		college: true as const,
		projected: projected ? tournament(projected) : undefined,
		season,
		nationalName: g.get("collegeTourneyName") || "National Tournament",
		secondName: g.get("collegeSecondTourneyName") || "Invitational",
		// Which tournament's page this is (collegeTourneyPageOfRow).
		page: parseCollegeTourneyPage(page),
		tabNames: nationalTabNames(g.get("collegeTourneyNames")),
		tournaments: rows
			.sort((a, b) => a.season - b.season)
			.map((row) => tournament(row)),
		userCid: userSid !== undefined ? schools.get(userSid)?.cid : undefined,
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
				playIns: Awaited<ReturnType<typeof helpers.augmentPlayIns>> | undefined;
				playoffsByConf: number | false;
				season: number;
				series: Awaited<ReturnType<typeof helpers.augmentSeries>>;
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

			const series2 = await helpers.augmentSeries(series, inputs.season);
			const playIns2 = playIns
				? await helpers.augmentPlayIns(playIns, inputs.season)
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
