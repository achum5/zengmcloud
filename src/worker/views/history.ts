import { confsByName } from "../../common/confs.ts";
import { idb } from "../db/index.ts";
import { g, local, updatePlayMenu } from "../util/index.ts";
import type {
	Award,
	AwardInfoIndividual,
	AwardInfoTeam,
	AwardPlayer,
} from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { processPlayersHallOfFame } from "../util/processPlayersHallOfFame.ts";
import { groupByUnique, last } from "../../common/utils.ts";
import { showStatsByType } from "../../common/awards.ts";
import { getPosByGpF } from "../core/player/getPosByGpF.ts";
import { formatAwardNamePrefix } from "../core/awards/prefixes.ts";
import { PlayersCache } from "../db/PlayersCache.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getSeasonState, validateSeason } from "../util/processInputs.ts";
import { isCurrentSeasonComplete } from "../../common/seasons.ts";
import { player, team } from "../core/index.ts";
import { getPhaseShown } from "../util/liveGameGate.ts";
import { PHASE } from "../../common/constants.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { lastCompleteCollegeSeason } from "../core/collegeLevel/read.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../util/schoolRoundsWon.ts";
import { collegeCareers } from "../core/collegeLevel/career.ts";

const processInputs = (params: RouteParams<"history">) => {
	// The college level's season (history/<season>/college): over once its
	// national title game has been played, decided in load.
	const college = params.type === "college" && !!g.get("collegeLevel");
	let season = validateSeason(params.season);

	// If playoffs aren't over, season awards haven't been set, so view last season by default
	if (
		!college &&
		season === g.get("season") &&
		!isCurrentSeasonComplete(getSeasonState())
	) {
		season -= 1;
	}

	return {
		college,
		season,
	};
};

// The college conferences, indexed by cid as the page reads g.confs.
const collegeConfsByCid = () => {
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}
	return confs;
};

const viewedSeasonSummary = async () => {
	local.unviewedSeasonSummary = false;
	await updatePlayMenu();
};

export default defineView({
	id: "history",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs, conditions }) => {
		// The college level: the schools' season, its awards the college rows
		// of the awards store.
		const college = inputs.college;

		// (Not this season while the game whose tip-off ended it is still being
		// played live: its awards wait for that game's final - see
		// util/liveGameGate.ts.)
		const held =
			!college &&
			inputs.season === g.get("season") &&
			(await getPhaseShown()) <= PHASE.PLAYOFFS;
		const season = college
			? Math.min(
					inputs.season,
					await lastCompleteCollegeSeason(await getLiveShown()),
				)
			: held
				? inputs.season - 1
				: inputs.season;

		if (local.unviewedSeasonSummary && !held && !college && !conditions.peek) {
			viewedSeasonSummary();
		}

		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("liveGames") ||
			(college &&
				(updateEvents.has("newPhase") || updateEvents.has("gameSim"))) ||
			prevInputs?.season !== inputs.season ||
			prevInputs.college !== college
		) {
			const awards = college
				? await idb.merged.awards.getCollege(season)
				: await idb.merged.awards.get(season);

			if (!awards) {
				if (!college && !conditions.peek) {
					viewedSeasonSummary(); // Should never happen, but just in case
				}

				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					college,
					invalidSeason: true as const,
					season,
				};
				return returnValue;
			}

			const teams = await team.getFormattedAll({
				attrs: ["tid"],
				seasonAttrs: [
					"playoffRoundsWon",
					"abbrev",
					"region",
					"name",
					"won",
					"lost",
					"tied",
					"otl",
				],
				season,
				college,
			});
			const teamsByTid = groupByUnique(teams, "tid");

			const augmentTeams = (bestRecords: Record<number, number>) => {
				const map = new Map<number, (typeof teamsByTid)[number]>();
				for (const [cidDidString, tid] of Object.entries(bestRecords)) {
					const t = teamsByTid[tid];
					if (t) {
						const cidDid = Number.parseInt(cidDidString);
						map.set(cidDid, t);
					}
				}

				return map;
			};

			const playersCache = new PlayersCache();

			const augmentPlayer = async ({
				pid,
				pos,
				season,
				showStats,
				statOverrides,
				statRange,
				tid,
			}: {
				pid: number;
				pos?: string;
				season: number;
				showStats: AwardInfoIndividual["showStats"];
				statOverrides?: AwardPlayer["statOverrides"];
				statRange: Award["statRange"];
				tid: number;
			}) => {
				const stats = showStatsByType[showStats];
				if (!stats) {
					throw new Error("Invalid showStats");
				}

				const allStats = [...stats];
				if (__SPORT === "baseball") {
					allStats.push("gpF");
				}

				const p = await playersCache.get(pid);
				if (!p) {
					return;
				}
				const p2 = await player.format(p, {
					attrs: ["name"],
					stats: allStats,
					season,
					seasonType:
						statRange === undefined
							? "regularSeason"
							: statRange === "combined"
								? "combined"
								: "playoffs",
					mergeStats: "totOnly",
					showNoStats: true,
					level: college ? "college" : "pro",
				});
				if (!p2) {
					return;
				}

				// Manually add pos, since ratings could have been deleted or something
				const ratingsPos =
					p.ratings.findLast((row) => row.season === season)?.pos ??
					last(p.ratings).pos;

				// Could have asked for "abbrev" in player.formatAll, but we already have the teams in memory...
				const t = teamsByTid[tid];

				return {
					pid,
					name: p2.name,
					pos: pos ?? getPosByGpF(p2.stats.gpF, ratingsPos),
					statOverrides,
					stats: {
						...p2.stats,
						tid,
						abbrev: t?.seasonAttrs.abbrev ?? "???",
					},
				};
			};

			const individualAwards: (Omit<AwardInfoIndividual, "winner"> & {
				winner: Awaited<ReturnType<typeof augmentPlayer>>;
			})[] = [];
			const individualAwardsPlayoffs: typeof individualAwards = [];
			const teamAwards: (Omit<AwardInfoTeam, "winner"> & {
				winner: (
					Awaited<ReturnType<typeof augmentPlayer>> | { pos?: string }
				)[][];
			})[] = [];

			// Each conference's awards with the conferences A to Z (the row keeps
			// them in the conferences' stored order), each award where it was.
			const confsShown = college ? collegeConfsByCid() : g.get("confs", season);
			const confOrder = new Map(
				confsByName(confsShown.filter(Boolean)).map((conf, i) => [conf.cid, i]),
			);
			const firstIndex = new Map<string, number>();
			awards.awards.forEach((award, i) => {
				if (!firstIndex.has(award.shortName)) {
					firstIndex.set(award.shortName, i);
				}
			});
			const confRank = (award: { group?: Award["group"] }) =>
				award.group?.type === "conf"
					? (confOrder.get(award.group.cid) ?? award.group.cid)
					: 0;
			const awardsShown = awards.awards.toSorted(
				(a, b) =>
					firstIndex.get(a.shortName)! - firstIndex.get(b.shortName)! ||
					confRank(a) - confRank(b),
			);

			for (const award of awardsShown) {
				const numTeams = award.numTeams;
				if (numTeams === undefined) {
					const winner =
						award.winner[0]?.pid === undefined
							? undefined
							: await augmentPlayer({
									...award.winner[0],
									season: awards.season,
									showStats: award.showStats,
									statRange: award.statRange,
								});

					const augmented = {
						...award,
						numTeams,
						// (College: each conference tournament's MVP is listed
						// with the others under one name.)
						name:
							college && typeof award.statRange === "number"
								? award.name
								: formatAwardNamePrefix(award, awards.season, false, college),
						winner,
					};

					if (
						award.statRange === "playoffs" ||
						typeof award.statRange === "number"
					) {
						individualAwardsPlayoffs.push(augmented);
					} else {
						individualAwards.push(augmented);
					}
				} else {
					const winner: (typeof teamAwards)[number]["winner"] = [];
					for (const team of award.winner) {
						const augmentedTeam: (typeof winner)[number] = [];
						for (const pTemp of team) {
							const p =
								pTemp.pid === undefined
									? pTemp
									: await augmentPlayer({
											...pTemp,
											season: awards.season,
											showStats: award.showStats,
											statRange: award.statRange,
										});
							augmentedTeam.push(p);
						}
						winner.push(augmentedTeam);
					}

					const augmented = {
						...award,
						numTeams,
						name: formatAwardNamePrefix(award, awards.season, false, college),
						winner,
					};

					teamAwards.push(augmented);
				}
			}

			// League-wide postseason awards ahead of each conference's, the
			// conferences A to Z.
			const groupOrder = (award: { group?: Award["group"] }) =>
				award.group?.type === "conf" ? confRank(award) + 1 : 0;
			individualAwardsPlayoffs.sort((a, b) => groupOrder(a) - groupOrder(b));

			const awardsAugmented = {
				season: awards.season,
				bestRecordConfs: augmentTeams(awards.bestRecordConfs),
				individualAwards,
				individualAwardsPlayoffs,
				teamAwards,
			};

			// (College: the players whose college careers ended this season,
			// collegeLevel/career.ts.)
			const careers = college ? await collegeCareers() : undefined;
			const retiredPlayersAll = careers
				? (await idb.merged.players.getAll({ collegeSeason: season }))
						.map((p) => careers.careerOf(p))
						.filter((p) => p.retiredYear === season)
				: await idb.merged.players.getAll({
						retiredYear: season,
					});
			const retiredStat = bySport({
				baseball: "war",
				basketball: "ws",
				football: "av",
				hockey: "ps",
			} as const);
			const retiredPlayers = processPlayersHallOfFame(
				await player.formatAll(retiredPlayersAll, {
					attrs: ["pid", "name", "born", "hof"],
					ratings: ["pos", "season"],
					stats: ["season", "tid", "abbrev", retiredStat],
					showNoStats: true,
					level: college ? "college" : "pro",
				}),
			).map((p) => {
				const lastStats = p.stats.at(-1);

				return {
					pid: p.pid,
					name: p.name,
					age: season - p.born.year,
					hof: p.hof,
					pos: p.bestPos,
					t:
						lastStats?.season === season
							? {
									tid: lastStats.tid,
									abbrev: lastStats.abbrev,
								}
							: undefined,
					stat: p.careerStats[retiredStat],
				};
			});
			retiredPlayers.sort((a, b) => (b.stat ?? 0) - (a.stat ?? 0));

			// Get champs
			const numPlayoffRounds = college
				? SCHOOL_TOURNEY_ROUNDS
				: g.get("numGamesPlayoffSeries", season).length;
			const champ = teams.find(
				(t) => t.seasonAttrs.playoffRoundsWon === numPlayoffRounds,
			);

			return {
				awards: awardsAugmented,
				college,
				champ,
				confs: college ? collegeConfsByCid() : g.get("confs", season),
				invalidSeason: false as const,
				retiredPlayers,
				retiredStat,
				season,
			};
		}
	},
});
