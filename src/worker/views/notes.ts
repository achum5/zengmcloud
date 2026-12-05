import { season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { type ByConf, type PlayerStatType } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { getPlayoffsByConf } from "../core/season/getPlayoffsByConf.ts";
import { processDraftPicks } from "./draftPicks.ts";
import getWinner from "../../common/getWinner.ts";
import formatScoreWithShootout from "../../common/formatScoreWithShootout.ts";
import { formatPlayersWatchList } from "./watchList.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import type { NoteInfo } from "../../ui/views/Player/Note.tsx";
import type { RouteParams } from "../../ui/router/types.ts";
import { schoolTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	getCollegeGamesWithNotes,
	getSchoolSeasonsWithNotes,
} from "../core/collegeLevel/notes.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../../common/collegeTypes.ts";
import { schoolRoundsWonText } from "./collegeHistory.ts";

const processInputs = (params: RouteParams<"notes">) => {
	const type: NoteInfo["type"] =
		params.type === "draftPick" ||
		params.type === "game" ||
		params.type === "player" ||
		params.type === "teamSeason"
			? params.type
			: "player";
	return {
		type,
	};
};

export default defineView({
	id: "notes",
	processInputs,
	load: async ({ inputs: { type }, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("notes") ||
			type !== prevInputs?.type
		) {
			if (type === "draftPick") {
				const draftPicksRaw = await idb.merged.draftPicks.getAll({
					note: true,
				});

				const { draftPicks, noGamesYet, teamOvr } =
					await processDraftPicks(draftPicksRaw);

				return {
					type,
					draftPicks,
					noGamesYet,
					teamOvr,
				};
			} else if (type === "game") {
				const gamesRaw = await idb.merged.games.getAll({ note: true });

				const teamInfoCache: Record<string, { abbrev: string } | undefined> =
					{};
				const getTeamInfo = async (tid: number, season: number) => {
					const key = `${season}_${tid}`;
					if (Object.hasOwn(teamInfoCache, key)) {
						return teamInfoCache[key];
					}

					const info = await getTeamInfoBySeason(tid, season);
					teamInfoCache[key] = info;
					return info;
				};

				const games = [];
				for (const game of gamesRaw) {
					const home = await getTeamInfo(game.teams[0].tid, game.season);
					const away = await getTeamInfo(game.teams[1].tid, game.season);

					const winner = getWinner(game.teams);

					games.push({
						gid: game.gid,
						note: game.note,
						playoffs: game.playoffs,
						season: game.season,
						score: formatScoreWithShootout(game.teams[0], game.teams[1]),
						winner,
						home: {
							tid: game.teams[0].tid,
							abbrev: home?.abbrev ?? "???",
						},
						away: {
							tid: game.teams[1].tid,
							abbrev: away?.abbrev ?? "???",
						},
					});
				}

				// College games' notes (their box scores), after the pro ones.
				if (g.get("collegeLevel")) {
					const schools = await getSchools();
					const side = (sid: number) => ({
						tid: schoolTid(sid),
						abbrev: schools.get(sid)?.abbrev ?? "???",
					});
					for (const game of await getCollegeGamesWithNotes()) {
						const [home, away] = game.teams;
						games.push({
							gid: game.gid,
							note: game.note,
							playoffs: COLLEGE_POSTSEASON_KINDS.has(game.kind),
							season: game.season,
							score: formatScoreWithShootout(
								{ pts: home.pts } as any,
								{ pts: away.pts } as any,
							),
							winner: getWinner([{ pts: home.pts }, { pts: away.pts }] as any),
							home: side(home.sid),
							away: side(away.sid),
						});
					}
				}

				return {
					type,
					games,
				};
			} else if (type === "player") {
				const playersRaw = await idb.merged.players.getAll({ note: true });

				const playoffs = "regularSeason" as const;
				const statType = bySport<PlayerStatType>({
					baseball: "totals",
					basketball: "perGame",
					football: "totals",
					hockey: "totals",
				});

				const { players, stats } = await formatPlayersWatchList(playersRaw, {
					playoffs,
					statType,
				});

				return {
					type,
					players,
					playoffs,
					statType,
					stats,
				};
			} else if (type === "teamSeason") {
				const teamSeasons = await idb.merged.teamSeasons.getAll({ note: true });

				const pointsFormula = g.get("pointsFormula");
				const usePts = pointsFormula !== "";

				const playoffsByConfBySeason = new Map<number, ByConf>();

				const teams = [];
				for (const ts of teamSeasons) {
					let playoffsByConf = playoffsByConfBySeason.get(ts.season);
					if (playoffsByConf === undefined) {
						playoffsByConf = await getPlayoffsByConf(ts.season);
						playoffsByConfBySeason.set(ts.season, playoffsByConf);
					}

					const numPlayoffRounds = g.get(
						"numGamesPlayoffSeries",
						ts.season,
					).length;

					teams.push({
						tid: ts.tid,
						abbrev: ts.abbrev,
						region: ts.region,
						name: ts.name,
						season: ts.season,
						imgURL: ts.imgURL,
						imgURLSmall: ts.imgURLSmall,
						won: ts.won,
						lost: ts.lost,
						tied: ts.tied,
						otl: ts.otl,
						pts: team.evaluatePointsFormula(ts, {
							season: ts.season,
						}),
						ptsPct: team.ptsPct(ts),
						winp: helpers.calcWinp(ts),
						note: ts.note,
						playoffRoundsWon: ts.playoffRoundsWon,
						roundsWonText: helpers.upperCaseFirstLetter(
							helpers.roundsWonText({
								playoffRoundsWon: ts.playoffRoundsWon,
								numPlayoffRounds,
								playoffsByConf,
								showMissedPlayoffs: true,
							}),
						),
					});
				}

				// Schools' seasons (their roster pages), after the pro teams'.
				if (g.get("collegeLevel")) {
					const schools = await getSchools();
					for (const ss of await getSchoolSeasonsWithNotes()) {
						const school = schools.get(ss.sid);
						teams.push({
							tid: schoolTid(ss.sid),
							abbrev: school?.abbrev ?? "???",
							region: school?.region ?? "",
							name: school?.name ?? "",
							season: ss.season,
							imgURL: school ? schoolLogo(school) : undefined,
							imgURLSmall: undefined,
							won: ss.won,
							lost: ss.lost,
							tied: 0,
							otl: 0,
							pts: 0,
							ptsPct: 0,
							winp: helpers.calcWinp({ won: ss.won, lost: ss.lost }),
							note: ss.note,
							playoffRoundsWon: ss.tourneyRoundsWon,
							roundsWonText: helpers.upperCaseFirstLetter(
								schoolRoundsWonText(ss),
							),
						});
					}
				}

				return {
					teams,
					ties: season.hasTies(Infinity),
					type,
					otl: g.get("otl"),
					usePts,
				};
			}
		}
	},
});
