import { season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import {
	type ByConf,
	type PlayerStatType,
	type TeamSeason,
} from "../../common/types.ts";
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
import { isSchoolTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { School } from "../../common/collegeTypes.ts";
import {
	schoolRoundsWonPage,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";

// A team season's line on the page.
const teamSeasonRow = (ts: TeamSeason) => ({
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
});

const processInputs = (params: RouteParams<"notes">) => {
	// The college side's notes: its players, school seasons and games (no
	// draft picks there).
	const college = params.level === "college" && !!g.get("collegeLevel");
	const type: NoteInfo["type"] =
		params.type === "game" ||
		params.type === "player" ||
		params.type === "teamSeason" ||
		(params.type === "draftPick" && !college)
			? params.type
			: "player";
	return {
		college,
		type,
	};
};

export default defineView({
	id: "notes",
	processInputs,
	load: async ({ inputs: { college, type }, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("notes") ||
			type !== prevInputs?.type ||
			college !== prevInputs.college
		) {
			if (type === "draftPick") {
				const draftPicksRaw = await idb.merged.draftPicks.getAll({
					note: true,
				});

				const { draftPicks, noGamesYet, teamOvr } =
					await processDraftPicks(draftPicksRaw);

				return {
					college,
					type,
					draftPicks,
					noGamesYet,
					teamOvr,
				};
			} else if (type === "game") {
				// (A college game is a pro game, of school tids.)
				const gamesRaw = (
					await idb.merged.games.getAll(
						college ? { collegeNote: true } : { note: true },
					)
				).sort((a, b) => a.gid - b.gid);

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

				return {
					college,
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

				const { players, stats } = await formatPlayersWatchList(
					playersRaw,
					{
						playoffs,
						statType,
					},
					college ? "college" : "pro",
				);

				return {
					college,
					type,
					// (A note that was only old draft prospect reports reads as empty.)
					players: players.filter((p) => p.note),
					playoffs,
					statType,
					stats,
				};
			} else if (type === "teamSeason") {
				// (A school's season is a team season, of its school tid.)
				const teamSeasons = (
					await idb.merged.teamSeasons.getAll({ note: true, college })
				).sort((a, b) => a.season - b.season || a.tid - b.tid);

				const pointsFormula = g.get("pointsFormula");
				const usePts = pointsFormula !== "";

				const playoffsByConfBySeason = new Map<number, ByConf>();

				const teams = [];
				for (const ts of teamSeasons) {
					if (isSchoolTid(ts.tid)) {
						// A school's postseason, in its tournaments' words, and its
						// logo from its row when the season has none.
						const school = (await idb.cache.teams.get(ts.tid)) as
							| School
							| undefined;
						teams.push({
							...teamSeasonRow(ts),
							imgURL: ts.imgURL ?? (school ? schoolLogo(school) : undefined),
							roundsWonText: helpers.upperCaseFirstLetter(
								schoolRoundsWonText(ts as any),
							),
							// (Its conference's standings, or the tournament it played.)
							cid: ts.cid,
							roundsWonPage: schoolRoundsWonPage(ts as any),
						});
						continue;
					}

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
						...teamSeasonRow(ts),
						cid: ts.cid,
						roundsWonPage: undefined,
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

				return {
					college,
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
