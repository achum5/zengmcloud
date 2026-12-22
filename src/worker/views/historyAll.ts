import { PHASE } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { groupByUnique, last, orderBy, range } from "../../common/utils.ts";
import { formatAwardNamePrefix } from "../core/awards/prefixes.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { PlayersCache } from "../db/PlayersCache.ts";
import { defineView } from "../util/defineView.ts";
import { team } from "../core/index.ts";
import { getPhaseShown } from "../util/liveGameGate.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { lastCompleteCollegeSeason } from "../core/collegeLevel/read.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../util/schoolRoundsWon.ts";

const getAbbrev = (
	tid: number,
	teams: Record<
		number,
		{
			tid: number;
			abbrev: string;
			seasonAttrs: {
				abbrev: string;
				season: number;
			}[];
		}
	>,
	season: number,
) => {
	const t = teams[tid];
	if (!t) {
		return "???";
	}

	const seasonAttrs = t.seasonAttrs.find((ts) => ts.season === season);
	if (!seasonAttrs) {
		return t.abbrev;
	}

	return seasonAttrs.abbrev;
};

const processInputs = (params: RouteParams<"historyAll">) => ({
	// The college level: the schools, their national titles and awards.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "historyAll",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		const college = inputs.college;
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("liveGames") ||
			prevInputs?.college !== college ||
			(updateEvents.has("newPhase") &&
				g.get("phase") === PHASE.DRAFT_LOTTERY) ||
			(college && (updateEvents.has("newPhase") || updateEvents.has("gameSim")))
		) {
			const teams = await team.getFormattedAll({
				attrs: ["tid", "abbrev", "imgURL", "imgURLSmall"],
				seasonAttrs: [
					"season",
					"playoffRoundsWon",
					"won",
					"lost",
					"tied",
					"otl",
					"abbrev",
					"region",
					"name",
					"imgURL",
					"imgURLSmall",
				],
				college,
			});
			const teamsByTid = groupByUnique(teams, "tid");

			type MyTeam = (typeof teams)[number];
			const formatTeam = (
				t: MyTeam,
				season: number,
				seed: number | undefined,
			) => {
				const tid = t.tid;

				const teamSeason = t.seasonAttrs.find((ts) => ts.season === season);

				return {
					missing: false as const,
					tid,
					seed,
					abbrev: teamSeason
						? teamSeason.abbrev
						: g.get("teamInfoCache")[tid]?.abbrev,
					region: teamSeason
						? teamSeason.region
						: g.get("teamInfoCache")[tid]?.region,
					name: teamSeason
						? teamSeason.name
						: g.get("teamInfoCache")[tid]?.name,
					won: teamSeason ? teamSeason.won : 0,
					lost: teamSeason ? teamSeason.lost : 0,
					tied: teamSeason ? teamSeason.tied : 0,
					otl: teamSeason ? teamSeason.otl : 0,
					imgURL: teamSeason?.imgURL ?? t.imgURL,
					imgURLSmall:
						teamSeason?.imgURLSmall ?? teamSeason?.imgURL ?? t.imgURLSmall,
					count: 0,
				};
			};
			const formatTeamWrapper = (
				{
					seed,
					tid,
				}: {
					seed: number | undefined;
					tid: number;
				},
				season: number,
			) => {
				const t = teamsByTid[tid];
				if (!t) {
					// Team no longer exists, which shouldn't happen but has been seen in the error logs.
					return {
						missing: true as const,
						tid,
						seed,
						region: g.get("teamInfoCache")[tid]?.region ?? "???",
						count: 0,
					};
				}

				return formatTeam(t, season, seed);
			};
			type FormattedTeam = ReturnType<typeof formatTeamWrapper>;

			const awards = college
				? await idb.merged.awards.getAllCollege()
				: await idb.merged.awards.getAll();
			const awardsBySeason = groupByUnique(awards, "season");

			// Start with the oldest season we have team or awards history for
			// (Not this season while the game whose tip-off ended it is still
			// being played live - see util/liveGameGate.ts.)
			// (College: once its national title game has been played.)
			const maxSeason = college
				? await lastCompleteCollegeSeason(await getLiveShown())
				: (await getPhaseShown()) > PHASE.PLAYOFFS
					? g.get("season")
					: g.get("season") - 1;
			let minSeason = Infinity;
			for (const t of teams) {
				if (t.seasonAttrs.length > 0 && t.seasonAttrs[0]!.season < minSeason) {
					minSeason = t.seasonAttrs[0]!.season;
				}
			}
			if (awards[0] && awards[0].season < minSeason) {
				minSeason = awards[0].season;
			}
			// No seasons yet (schools just arrived): none to list.
			if (minSeason === Infinity) {
				minSeason = maxSeason + 1;
			}

			const awardTypes: {
				name: string;
				shortName: string;
			}[] = [];
			const seenAwardTypes = new Set();

			// Many players win multiple awards, so cache them rather than always reading from disk
			const playersCache = new PlayersCache();

			const seasons = [];
			for (const season of range(maxSeason, minSeason - 1)) {
				const a = awardsBySeason[season];

				const awards: {
					abbrev: string;
					awardName: string;
					awardShortName: string;
					count: number;
					name: string;
					pid: number;
					pos: string | undefined;
					tid: number;
				}[] = [];
				if (a) {
					// Move Finals MVP or Playoffs MVP to the front, so it's next to the championship winer
					const awardsSorted = orderBy(a.awards, (award) =>
						award.statRange === -1 ? 0 : award.statRange === "playoffs" ? 1 : 2,
					);
					for (const award of awardsSorted) {
						// Only want individual awards
						if (award.numTeams !== undefined) {
							continue;
						}

						// Also skip any non-finals series MVP since there will be multiple of them
						if (typeof award.statRange === "number" && award.statRange !== -1) {
							continue;
						}

						// College: national awards only (each of 30-some conferences'
						// would be a column of its own)
						if (college && award.group) {
							continue;
						}

						const winner = award.winner[0];
						if (winner?.pid === undefined) {
							continue;
						}
						const { pid, tid } = winner;

						const p = await playersCache.get(pid);
						if (!p) {
							continue;
						}

						// Manually add pos, since ratings could have been deleted or something
						const pos =
							p.ratings.findLast((row) => row.season === season)?.pos ??
							last(p.ratings).pos;

						const abbrev = getAbbrev(tid, teamsByTid, season);

						const awardName = formatAwardNamePrefix(
							award,
							season,
							false,
							college,
						);
						const awardShortName = formatAwardNamePrefix(
							award,
							season,
							true,
							college,
						);

						if (!seenAwardTypes.has(awardShortName)) {
							seenAwardTypes.add(awardShortName);
							awardTypes.push({
								name: awardName,
								shortName: awardShortName,
							});
						}

						awards.push({
							abbrev,
							awardName,
							awardShortName,
							count: 0,
							name: `${p.firstName} ${p.lastName}`,
							pid,
							pos: bySport({
								baseball: pos,
								basketball: undefined,
								football: pos,
								hockey: pos,
							}),
							tid,
						});
					}
				}

				seasons.push({
					season,
					runnerUp: undefined as FormattedTeam | undefined,
					champ: undefined as FormattedTeam | undefined,
					awards,
				});
			}

			// (College: the national tournament's rows, by their season.)
			const playoffSeries = college
				? (await idb.merged.playoffSeries.getAllCollege())
						.filter((row) => row.college.kind === "ncaa")
						.map((row) => ({ ...row, season: row.college.season }))
				: await idb.merged.playoffSeries.getAll();
			const playoffSeriesBySeason = groupByUnique(playoffSeries, "season");

			for (const row of seasons) {
				const season = row.season;

				// Only check for finals result for seasons that are over
				const series = playoffSeriesBySeason[season];

				if (series) {
					const finalRound = series.series.at(-1);
					if (!finalRound) {
						// 0 length numGamesPlayoffSeries, no playoffs
						const t = teams.find((t) =>
							t.seasonAttrs.find(
								(ts) => ts.season === season && ts.playoffRoundsWon === 0,
							),
						);

						if (t) {
							row.champ = formatTeam(t, season, 1);
						}
					} else {
						const finals = finalRound[0];

						// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
						if (!finals || !finals.away) {
							continue;
						}

						let champ;
						let runnerUp;
						if (finals.home.won > finals.away.won) {
							champ = finals.home;
							runnerUp = finals.away;
						} else {
							champ = finals.away;
							runnerUp = finals.home;
						}

						row.champ = formatTeamWrapper(champ, season);
						row.runnerUp = formatTeamWrapper(runnerUp, season);
					}
				} else {
					// This is for people with some missing playoffSeries data, either because it was deleted or because it never existed (like adding teamSeasons manually for past years)
					const teamSeasons = college
						? await idb.merged.teamSeasons.getAll({ collegeSeason: season })
						: await idb.merged.teamSeasons.getAll({ season });

					const numPlayoffRounds = college
						? SCHOOL_TOURNEY_ROUNDS
						: g.get("numGamesPlayoffSeries", season).length;

					let champ;
					let runnerUp;
					for (const row of teamSeasons) {
						if (row.playoffRoundsWon === numPlayoffRounds) {
							champ = {
								seed: undefined,
								tid: row.tid,
							};
						} else if (row.playoffRoundsWon === numPlayoffRounds - 1) {
							runnerUp = {
								seed: undefined,
								tid: row.tid,
							};
						}

						if (champ && runnerUp) {
							break;
						}
					}

					if (champ) {
						row.champ = formatTeamWrapper(champ, season);
					}
					if (runnerUp) {
						row.runnerUp = formatTeamWrapper(runnerUp, season);
					}
				}
			}

			// Count up number of championships/awards per tid/pid
			const counts: {
				awards: Record<string, Record<number, number>>;
				champ: Record<number, number>;
				runnerUp: Record<number, number>;
			} = {
				awards: {},
				champ: {},
				runnerUp: {},
			};

			const teamCategories = ["champ", "runnerUp"] as const;
			for (const row of seasons.toReversed()) {
				for (const category of teamCategories) {
					if (!row[category]) {
						continue;
					}

					const tid = row[category].tid;
					const categoryCounts = counts[category];
					categoryCounts[tid] ??= 0;
					categoryCounts[tid] += 1;
					row[category].count = categoryCounts[tid];
				}

				for (const award of row.awards) {
					const shortName = award.awardShortName;
					const pid = award.pid;
					counts.awards[shortName] ??= {};
					counts.awards[shortName][pid] ??= 0;
					counts.awards[shortName][pid] += 1;
					award.count = counts.awards[shortName][pid];
				}
			}

			return {
				awards: awardTypes,
				college,
				seasons,
			};
		}
	},
});
