import { pollWeekRanks } from "../../common/collegeTypes.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { ByConf } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	getTiebreakers,
	orderTeams,
} from "../util/orderTeams.ts";
import { season, team } from "../core/index.ts";
import {
	formatAtsRecord,
	getTeamAtsRecords,
} from "../util/getTeamAtsRecords.ts";
import {
	formatOver500Record,
	getTeamOver500Records,
} from "../util/getTeamOver500Records.ts";
import { getStrengthOfSchedule } from "../util/getStrengthOfSchedule.ts";
import { getClinchedPlayoffsBeforeLive } from "../core/team/updateClinchedPlayoffs.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	schoolTid,
	orderConference,
	type ConfTiebreak,
} from "../../common/college.ts";
import { confTiebreak } from "../core/collegeLevel/confOrder.ts";
import {
	getLiveGate,
	recordDeltas,
	streakAndLastTen,
	teamResultsNewestFirst,
} from "../util/liveGameGate.ts";

const processInputs = (params: RouteParams<"standings">) => {
	// The college level's conferences: schools as teams, each conference
	// its own division.
	if (params.type === "college" && g.get("collegeLevel")) {
		// One conference a page (/standings/<season>/college/conf_<cid>);
		// without one, the page picks the school's being looked at.
		const match = /^conf_(\d+)$/.exec(params.conf ?? "");
		return {
			season: validateSeason(params.season),
			type: "college" as const,
			conf: match ? Number(match[1]) : undefined,
		};
	}

	let type: "conf" | "div" | "league" =
		g.get("numGamesPlayoffSeries").length === 0
			? "league"
			: bySport({
					baseball: "div",
					basketball: "conf",
					football: "div",
					hockey: "div",
				});
	if (
		params.type === "conf" ||
		params.type === "div" ||
		params.type === "league"
	) {
		type = params.type;
	}

	return {
		season: validateSeason(params.season),
		type,
		conf: undefined,
	};
};

export const getMaxPlayoffSeed = async (
	playoffSeason: number,
	playoffsByConf: ByConf,
) => {
	const { numPlayoffTeams, numPlayInTeams } =
		await season.getNumPlayoffTeams(playoffSeason);
	const numTotalPlayoffs = numPlayoffTeams + numPlayInTeams;

	const maxPlayoffSeed =
		playoffsByConf !== false
			? numTotalPlayoffs / playoffsByConf
			: numTotalPlayoffs;
	const maxPlayoffSeedNoPlayIn =
		maxPlayoffSeed -
		2 *
			(playoffsByConf !== false
				? numPlayInTeams / playoffsByConf
				: numPlayInTeams);

	return {
		maxPlayoffSeed,
		maxPlayoffSeedNoPlayIn,
	};
};

// The Top 25 rank of each school (by tid): the latest poll this season, or
// the final one kept on its season row.
const schoolRanks = (
	season: number,
	schoolRows: { tid: number; rank?: number }[],
) => {
	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [sid, rank] of pollWeekRanks(polls.weeks.at(-1)!)) {
			ranks.set(schoolTid(sid), rank);
		}
	} else {
		for (const ts of schoolRows) {
			if (ts.rank !== undefined) {
				ranks.set(ts.tid, ts.rank);
			}
		}
	}
	return ranks;
};

// College standings: each conference in standings order, the order its
// tournament is seeded in (common/college.ts orderConference, with its
// games back in conference play), the whole of college by win%.
const collegeRankingGroups = <
	T extends {
		tid: number;
		seasonAttrs: {
			cid: number;
			won: number;
			lost: number;
			wonConf: number;
			lostConf: number;
			region: string;
			winp: number;
		};
		gb: { league: number; conf: number; div: number };
		rank: { league: number; conf: number; div: number };
	},
>(
	teams: T[],
	confs: { cid: number }[],
	confSeeds: Map<number, number | undefined>,
	tiebreak: ConfTiebreak,
) => {
	const regionOf = new Map(teams.map((t) => [t.tid, t.seasonAttrs.region]));
	const groups = confs.map((conf) =>
		orderConference(
			teams
				.filter((t) => t.seasonAttrs.cid === conf.cid)
				.map((t) => ({
					...t.seasonAttrs,
					tid: t.tid,
					confSeed: confSeeds.get(t.tid),
					t,
				})),
			(sid) => regionOf.get(schoolTid(sid)) ?? "",
			tiebreak,
		).map(({ row, gb }, i) => {
			row.t.gb.conf = gb;
			row.t.gb.div = gb;
			row.t.rank.conf = i + 1;
			row.t.rank.div = i + 1;
			return row.t;
		}),
	);
	const league = [...teams].sort(
		(a, b) => b.seasonAttrs.winp - a.seasonAttrs.winp,
	);
	for (const [i, t] of league.entries()) {
		t.rank.league = i + 1;
	}
	return { league: [league], conf: groups, div: groups };
};

export default defineView({
	id: "standings",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") && updateEvents.has("gameSim")) ||
			(inputs.season === g.get("season") && updateEvents.has("liveGames")) ||
			inputs.season !== prevInputs?.season ||
			inputs.type !== prevInputs?.type ||
			inputs.conf !== prevInputs?.conf
		) {
			// The college level: schools in their conferences (conference
			// record first, as college standings go), no playoff seeds, the
			// Top 25 rank where the seed goes.
			const college = inputs.type === "college";
			const schoolRows = college
				? await idb.merged.teamSeasons.getAll({
						collegeSeason: inputs.season,
					})
				: [];

			// Games still being played live aren't in the standings yet (see
			// liveGameGate.ts): taken back out of the records shown here.
			const { hidden, games: liveRows } =
				inputs.season === g.get("season") && !college
					? await getLiveGate()
					: { hidden: new Set<number>(), games: new Map() };

			// The conferences played that season (before its rows are made,
			// every one not deleted).
			const collegeConfs = college
				? (g.get("collegeConfs") ?? []).filter((conf) =>
						schoolRows.length > 0
							? schoolRows.some((ts) => ts.cid === conf.cid)
							: !conf.retired,
					)
				: [];
			const confs = college
				? collegeConfs.map((conf) => ({
						cid: conf.cid,
						name: conf.name,
						abbrev: conf.abbrev,
						imgURL: conf.imgURL,
					}))
				: g.get("confs", inputs.season);
			const divs = college
				? collegeConfs.map((conf) => ({
						did: conf.cid,
						cid: conf.cid,
						name: conf.name,
					}))
				: g.get("divs", inputs.season);

			const playoffsByConf = college
				? (false as const)
				: await season.getPlayoffsByConf(inputs.season);
			const numPlayoffByes = college
				? 0
				: season.getNumPlayoffByes({
						numPlayoffByes: g.get("numPlayoffByes", inputs.season),
						byConf: playoffsByConf,
					});

			const { maxPlayoffSeed, maxPlayoffSeedNoPlayIn } = college
				? { maxPlayoffSeed: 0, maxPlayoffSeedNoPlayIn: 0 }
				: await getMaxPlayoffSeed(inputs.season, playoffsByConf);

			const pointsFormula = college
				? ""
				: g.get("pointsFormula", inputs.season);
			const usePts = pointsFormula !== "";

			// One load of the season's games, shared by both columns built from them -
			// a season of box scores is not something to read twice per render.
			// (No point spreads or strength of schedule in college.)
			const games = college
				? []
				: (await idb.merged.games.getAll({ season: inputs.season })).filter(
						(game) => !hidden.has(game.gid),
					);
			const atsRecords = college
				? new Map()
				: await getTeamAtsRecords(inputs.season, games);
			const over500Records = college
				? new Map()
				: await getTeamOver500Records(inputs.season, games);
			const sosByTid: Awaited<ReturnType<typeof getStrengthOfSchedule>> =
				college ? new Map() : await getStrengthOfSchedule(inputs.season);

			const otlSetting = !!g.get("otl", inputs.season);
			const deltas =
				liveRows.size === 0
					? new Map()
					: recordDeltas(liveRows.values(), {
							otlSetting,
							divByTid: new Map(
								(await idb.cache.teams.getAll()).map((t) => [t.tid, t.did]),
							),
							confByTid: new Map(
								(await idb.cache.teams.getAll()).map((t) => [t.tid, t.cid]),
							),
						});
			const liveAdjust = <
				T extends Record<string, any> & {
					won: number;
					lost: number;
					tied: number;
					otl: number;
				},
			>(
				tid: number,
				seasonAttrs: T,
			): T => {
				const d = deltas.get(tid);
				if (!d) {
					return seasonAttrs;
				}
				const out: Record<string, any> = { ...seasonAttrs };
				for (const [key, value] of Object.entries(d)) {
					if (typeof out[key] === "number" && key !== "pts") {
						out[key] = Math.max(0, out[key] - (value as number));
					}
				}
				out.winp = helpers.calcWinp(out as any);
				out.pts = team.evaluatePointsFormula(out as any, {
					season: inputs.season,
				});
				if ("ptsPct" in out) {
					out.ptsPct = team.ptsPct({ ...(out as any), season: inputs.season });
				}
				const results = teamResultsNewestFirst(games, tid, hidden, otlSetting);
				const { streak, lastTen } = streakAndLastTen(results);
				out.streak = streak;
				out.lastTen = lastTen;
				return out as T;
			};
			const liveAdjustStats = <T extends Record<string, any>>(
				tid: number,
				stats: T,
			): T => {
				const d = deltas.get(tid);
				if (!d || typeof stats.gp !== "number") {
					return stats;
				}
				// Per game averages: back to the totals, the game out, averaged
				// again.
				const gp = Math.max(0, stats.gp - d.gp);
				return {
					...stats,
					gp,
					pts: gp > 0 ? (stats.pts * stats.gp - d.pts) / gp : 0,
					oppPts: gp > 0 ? (stats.oppPts * stats.gp - d.oppPts) / gp : 0,
				};
			};

			const teams = (
				await team.getFormattedAll({
					attrs: ["tid"],
					seasonAttrs: [
						...ORDER_TEAMS_SEASON_ATTRS,
						"ptsPct",
						"wonHome",
						"lostHome",
						"tiedHome",
						"otlHome",
						"wonAway",
						"lostAway",
						"tiedAway",
						"otlAway",
						"lastTen",
						"streak",
						"abbrev",
						"region",
						"name",
						"clinchedPlayoffs",
						"imgURL",
						"imgURLSmall",
					],
					stats: ORDER_TEAMS_STATS,
					season: inputs.season,
					showNoStats: true,
					// Before the college season starts (its rows come with the
					// pro regular season), every school at 0-0, as pro teams
					// show in the preseason.
					addDummySeason: college && inputs.season === g.get("season"),
					college,
				})
			).map((t) => ({
				...t,
				seasonAttrs: liveAdjust(t.tid, t.seasonAttrs),
				stats: liveAdjustStats(t.tid, t.stats),
				ats: formatAtsRecord(atsRecords.get(t.tid)),
				over500: formatOver500Record(over500Records.get(t.tid)),
				sos: sosByTid.get(t.tid),
				gb: {
					league: 0,
					conf: 0,
					div: 0,
				},
				rank: {
					playoffs: 0,
					league: 0,
					conf: 0,
					div: 0,
				},
				// A school's Top 25 rank.
				top25: undefined as number | undefined,
			}));

			// The clinch marks as they stood going in too.
			const marks = await getClinchedPlayoffsBeforeLive(
				teams,
				liveRows.values(),
			);
			if (marks) {
				for (const [i, t] of teams.entries()) {
					t.seasonAttrs.clinchedPlayoffs = marks[i];
				}
			}

			const orderTeamsOptions = {
				addTiebreakersField: true,
				season: inputs.season,
				// (Head-to-head tiebreakers too.)
				liveShown:
					inputs.season === g.get("season") ? await getLiveShown() : undefined,
			};

			const proGroups = async () => ({
				league: [await orderTeams(teams, teams, orderTeamsOptions)],
				conf: await Promise.all(
					confs.map((conf) =>
						orderTeams(
							teams.filter((t) => t.seasonAttrs.cid === conf.cid),
							teams,
							orderTeamsOptions,
						),
					),
				),
				div: await Promise.all(
					divs.map((div) =>
						orderTeams(
							teams.filter((t) => t.seasonAttrs.did === div.did),
							teams,
							orderTeamsOptions,
						),
					),
				),
			});
			const rankingGroups: Awaited<ReturnType<typeof proGroups>> = college
				? collegeRankingGroups(
						teams,
						confs,
						new Map(
							schoolRows.map((ts) => [
								ts.tid,
								// (A school's row: collegeLevel/seasonRows.ts.)
								(ts as { confSeed?: number }).confSeed,
							]),
						),
						await confTiebreak(inputs.season),
					)
				: await proGroups();

			if (!college) {
				for (const [type, groups] of helpers.entries(rankingGroups)) {
					for (const group of groups) {
						const gb = helpers.gbFromBest(group.map((t) => t.seasonAttrs));
						for (const [i, t] of group.entries()) {
							if (!usePts) {
								t.gb[type] = gb(t.seasonAttrs);
							}
							t.rank[type] = i + 1;
						}
					}
				}
			}

			if (college) {
				// The rank column shows the place in the conference (its
				// tournament seed), the Top 25 rank goes beside the name.
				const ranks = schoolRanks(inputs.season, schoolRows);
				for (const t of teams) {
					t.rank.playoffs = t.rank.conf;
					t.top25 = ranks.get(t.tid);
				}
			} else {
				for (const t of teams) {
					t.rank.playoffs = playoffsByConf ? t.rank.conf : t.rank.league;
					if (t.rank.playoffs > maxPlayoffSeed) {
						t.rank.playoffs = -1;
					}
				}
			}

			// Don't show tiebreakers when everyone is tied 0-0
			let showTiebreakers = false;
			for (const t of college ? [] : teams) {
				if (
					t.seasonAttrs.won > 0 ||
					t.seasonAttrs.lost > 0 ||
					t.seasonAttrs.tied > 0 ||
					t.seasonAttrs.otl > 0
				) {
					showTiebreakers = true;
					break;
				}
			}

			let ties = false;
			let otl = false;
			for (const t of teams) {
				if (t.seasonAttrs.tied > 0) {
					ties = true;
				}
				if (t.seasonAttrs.otl > 0) {
					otl = true;
				}
				if (ties && otl) {
					break;
				}
			}

			const playIn = college
				? false
				: inputs.season === g.get("season")
					? g.get("playIn")
					: rankingGroups.league[0]!.some(
							(t) => t.seasonAttrs.clinchedPlayoffs === "w",
						);

			return {
				confs,
				divs,
				maxPlayoffSeed,
				maxPlayoffSeedNoPlayIn,
				numPlayoffByes,
				playIn,
				playoffsByConf,
				pointsFormula,
				rankingGroups,
				season: inputs.season,
				showTiebreakers,
				ties: season.hasTies(inputs.season) || ties,
				otl: g.get("otl", inputs.season) || otl,
				tiebreakers: college ? [] : getTiebreakers(inputs.season),
				// (The page shows "college" as conferences without divisions.)
				type: inputs.type as "conf" | "div" | "league",
				// The college conference asked for (its page), if any.
				conf: inputs.conf,
				usePts,
			};
		}
	},
});
