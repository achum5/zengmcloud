import { coarseRules } from "../util/proCollege.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { isSchoolTid } from "../../common/college.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { giverOf, isMultiTeam } from "../../common/tradeSides.ts";
import type {
	DiscriminateUnion,
	DraftPickSeason,
	EventBBGM,
	MinimalPlayerRatings,
	Phase,
	Player,
	FlatContractInfo,
	PlayerStats,
} from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { player, team } from "../core/index.ts";
import { getPlayoffsByConf } from "../core/season/getPlayoffsByConf.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import {
	coarsenRating,
	coarseRowFacts,
	seasonShownCoarse,
} from "../../common/coarsenRating.ts";
import { assetIsPlayer, getPlayerFromPick } from "../util/formatEventText.ts";
import { getRoundsWonText } from "./frivolitiesTeamSeasons.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { findRatingsRow } from "../util/findRatingsRow.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import { mayRevertTrades, planTradeRevert } from "../core/trade/revertTrade.ts";
import { pressTidsOf } from "../util/pressConference.ts";
import { statementsOf } from "../util/tradeStatements/book.ts";
import type { RouteParams } from "../../ui/router/types.ts";

const processInputs = (params: RouteParams<"tradeSummary">) => {
	return {
		eid: params.eid ? Number.parseInt(params.eid) : Number.NaN,
	};
};

type StatSumsBySeason = Record<
	number,
	{
		stat: number;
		statTeam: number;
	}
>;
// One for each team in the trade
type StatSumsBySeasons = StatSumsBySeason[];

// One of his ratings rows as this league displays it. The trade history is a
// rare player-facing page that assembles ratings itself instead of going through
// player.formatAll, so it asks format's question of the row itself: the same
// season shows the same way here as on his page (exact if it was shown exact on
// this device's own team, or is a prospect season under that exemption).
const showRatings = (p: Player, row: MinimalPlayerRatings) => {
	const ovr = player.fuzzRating(row.ovr, row.fuzz);
	const pot = player.fuzzRating(row.pot, row.fuzz);
	const rules = coarseRules();
	const coarse = seasonShownCoarse(
		!!g.get("hideRatingsOnesDigit"),
		coarseRowFacts(p, rules),
		row.season,
		rules,
	);
	return coarse
		? { ovr: coarsenRating(ovr), pot: coarsenRating(pot), coarse }
		: { ovr, pot, coarse };
};

// What he did in the pro league after the trade. (His college seasons are rows
// in the same array, and statsIndex counts them, so they are passed over here
// rather than taken out first.)
const findStatSum = (
	allStats: PlayerStats[],
	statsIndex: number | undefined, // undefined means it was a traded draft pick, so include all stats
	season: number,
	phase: Phase,
	tid: number,
	statSumsBySeason?: StatSumsBySeason,
) => {
	// >= 0 check is for rookies traded after the draft, where they have no stats entry so it is -1
	let index = statsIndex !== undefined && statsIndex >= 0 ? statsIndex : 0;

	// If no data was deleted/edited, should work with just statsIndex
	const firstTry = allStats[index];
	if (firstTry === undefined || firstTry.season !== season) {
		// Something's wrong! Look for first stats entry that is after the trade. If we can't find it, that means probably the stats row for after the trade hasn't been created yet, in which case we keep index as is and it will never meet the condition below for "after the trade".
		// This may result in a false positive immediately after the trade (no stats row added yet) for a player traded back to the same team, but I guess that is worth working better with incomplete data?
		const altIndex = allStats.findIndex((row) => {
			return (
				row.season > season ||
				(row.season === season &&
					!row.playoffs &&
					phase < PHASE.PLAYOFFS &&
					row.tid === tid) ||
				(row.season === season &&
					row.playoffs &&
					phase <= PHASE.PLAYOFFS &&
					row.tid === tid)
			);
		});
		if (altIndex >= 0) {
			index = altIndex;
		}
	}

	let statSum = 0;
	let statSumTeam = 0;
	let seenOtherTeam = false;
	for (const [i, row] of allStats.entries()) {
		if (isSchoolTid(row.tid)) {
			continue;
		}

		const stat = bySport({
			baseball: row.war ?? 0,
			basketball: (row.ows ?? 0) + (row.dws ?? 0),
			football: row.av ?? 0,
			hockey: (row.ops ?? 0) + (row.dps ?? 0) + (row.gps ?? 0),
		});

		// Only after trade - undefined means traded draft pick, -1 means traded while stats array was empty (so all is after trade)
		if (
			i > index ||
			(i === index && phase <= PHASE.PLAYOFFS) ||
			statsIndex === undefined ||
			statsIndex === -1
		) {
			statSum += stat;

			if (row.tid === tid && !seenOtherTeam) {
				statSumTeam += stat;
			} else {
				seenOtherTeam = true;
			}
		}

		// Including before trade
		if (statSumsBySeason) {
			if (
				row.season < g.get("season") ||
				(row.season === g.get("season") &&
					g.get("phase") >= PHASE.REGULAR_SEASON)
			) {
				if (statSumsBySeason[row.season] === undefined) {
					statSumsBySeason[row.season] = {
						stat: 0,
						statTeam: 0,
					};
				}
				statSumsBySeason[row.season]!.stat += stat;
				if (row.tid === tid && !seenOtherTeam) {
					statSumsBySeason[row.season]!.statTeam += stat;
				}
			}
		}
	}
	return {
		stat: statSum,
		statTeam: statSumTeam,
	};
};

const getNextTeamInfo = async (tid: number, season: number) => {
	const teamInfo = await getTeamInfoBySeason(tid, season);
	return {
		tid,
		abbrev: teamInfo?.abbrev ?? "???",
	};
};

export type PlayerOutcome =
	| {
			type: "stillOnTeam";
	  }
	| {
			type: "retired";
			season: number;
	  }
	| {
			type: "trade";
			eid: number | undefined;
			season: number;
			tid: number;
			abbrev: string;
	  }
	| {
			type: "tradeBeforeDraft";
	  }
	| {
			type: "sisyphus";
			season: number;
			phase: Phase;
			tid: number;
			abbrev: string;
	  }
	| {
			type: "godMode";
			season: number;
			phase: Phase;
			tid: number;
			abbrev: string;
	  }
	| {
			type: "freeAgent";
			season: number;
			phase: Phase;
			tid: number;
			abbrev: string;
	  }
	| undefined;

const getActualPlayerInfo = async (
	p: Player,
	ratingsIndex: number,
	statsIndex: number | undefined,
	eid: number,
	season: number,
	phase: Phase,
	tid: number,
	statSumsBySeason: StatSumsBySeason | undefined,
	draftPick: boolean,
) => {
	const ratings = findRatingsRow(p.ratings, ratingsIndex, season, phase);

	const { stat, statTeam } = findStatSum(
		p.stats,
		statsIndex,
		season,
		phase,
		tid,
		statSumsBySeason,
	);

	let foundCurrentTransaction = false;
	let tradeBeforeDraft = false;
	const nextTransaction = p.transactions?.find((row) => {
		if (row.type === "trade" && row.eid === eid) {
			// We found this trade in the log, so next transaction is leaving this team
			foundCurrentTransaction = true;
		} else if (draftPick && row.type === "draft") {
			// We found the draft pick being made, so next transaction is leaving this team
			foundCurrentTransaction = true;

			if (row.tid !== tid) {
				// Must have been traded before the draft... sadly we don't have an easy record of that, would have to search events database
				tradeBeforeDraft = true;
			}
		} else if (foundCurrentTransaction && row.tid !== tid) {
			// (Signing with this team again is not leaving it.)
			return row;
		}
	});

	let outcome: PlayerOutcome;
	if (tradeBeforeDraft) {
		outcome = {
			type: "tradeBeforeDraft",
		};
	} else if (!nextTransaction) {
		if (p.tid === PLAYER.RETIRED) {
			outcome = {
				type: "retired",
				season: p.retiredYear,
			};
		} else if (p.tid === tid) {
			outcome = {
				type: "stillOnTeam",
			};
		}
	} else if (nextTransaction.type === "trade") {
		outcome = {
			type: "trade",
			eid: nextTransaction.eid,
			season: nextTransaction.season,
			...(await getNextTeamInfo(nextTransaction.tid, nextTransaction.season)),
		};
	} else if (
		nextTransaction.type === "sisyphus" ||
		nextTransaction.type === "godMode"
	) {
		outcome = {
			type: nextTransaction.type,
			season: nextTransaction.season,
			phase: nextTransaction.phase,
			...(await getNextTeamInfo(nextTransaction.tid, nextTransaction.season)),
		};
	} else if (nextTransaction.type === "freeAgent") {
		outcome = {
			type: "freeAgent",
			season: nextTransaction.season,
			phase: nextTransaction.phase,
			...(await getNextTeamInfo(nextTransaction.tid, nextTransaction.season)),
		};
	}

	return {
		name: `${p.firstName} ${p.lastName}`,
		age: (draftPick ? p.draft.year : season) - p.born.year,
		pos: ratings.pos,
		// Hand-rolled rather than fetched through player.formatAll, so the coarse-ratings
		// rounding has to be applied here too.
		...showRatings(p, ratings),
		retiredYear: p.retiredYear,
		skills: ratings.skills,
		stat,
		statTeam,
		watch: p.watch ?? 0,
		outcome,
	};
};

const getSeasonsToPlot = async (
	season: number,
	phase: Phase,
	tids: readonly number[],
	statSumsBySeason: StatSumsBySeasons,
) => {
	const liveShown = await getLiveShown();

	// Default range of the plot, relative to the season of the trade
	const start = season - (phase <= PHASE.PLAYOFFS ? 2 : 1);
	let end = season + 5;

	// Extend end date if we have stats
	const statSeasons = statSumsBySeason
		.flatMap((row) => Object.keys(row))
		.map((x) => Number.parseInt(x));
	const maxStatSeason = Math.max(...statSeasons);
	if (maxStatSeason > end) {
		end = maxStatSeason;
	}

	const seasons = [];

	for (let i = start; i <= end; i++) {
		type Team = {
			winp?: number;
			ptsPct?: number;
			won?: number;
			lost?: number;
			tied?: number;
			otl?: number;
			champ?: boolean;
			region?: string;
			name?: string;
			abbrev?: string;
			roundsWonText?: string;
			season: number;
			stat?: number;
			statTeam?: number;
		};
		const teams: Team[] = tids.map(() => ({ season: i }));
		for (const [j, tid] of tids.entries()) {
			const teamSeasonStored = await idb.merged.teamSeasons.getByTidSeason(
				tid,
				i,
			);
			// (A game still being played live on somebody's screen isn't in the
			// record yet.)
			const teamSeason =
				teamSeasonStored && liveShown
					? liveShown.teamSeason(teamSeasonStored)
					: teamSeasonStored;

			if (
				teamSeason &&
				(teamSeason.won > 0 ||
					teamSeason.lost > 0 ||
					teamSeason.tied > 0 ||
					teamSeason.otl > 0)
			) {
				teams[j] = {
					...teams[j]!,
					won: teamSeason.won,
					lost: teamSeason.lost,
					tied: teamSeason.tied,
					otl: teamSeason.otl,
					winp: helpers.calcWinp(teamSeason),
					ptsPct: team.ptsPct(teamSeason),
					champ:
						teamSeason.playoffRoundsWon ===
						g.get("numGamesPlayoffSeries", teamSeason.season).length,
					region: teamSeason.region ?? g.get("teamInfoCache")[tid]!.region,
					name: teamSeason.name ?? g.get("teamInfoCache")[tid]!.name,
					abbrev: teamSeason.abbrev ?? g.get("teamInfoCache")[tid]!.abbrev,
					roundsWonText: getRoundsWonText(
						teamSeason,
						await getPlayoffsByConf(teamSeason.season),
					),
				};
			}

			const record = statSumsBySeason[j]![i];

			if (record !== undefined && record?.stat > 0) {
				teams[j]!.stat = record.stat;
			}
			if (record !== undefined && record?.statTeam > 0) {
				teams[j]!.statTeam = record.statTeam;
			}
		}

		seasons.push({
			season: i,
			teams,
		});
	}

	return seasons;
};

type CommonPlayer = {
	pid: number;
	name: string;
	contract: FlatContractInfo;
};

type CommonActualPlayer = {
	pid: number;
	name: string;
	age: number;
	pos: string;
	ovr: number;
	pot: number;
	// ovr/pot are floored to the tens digit (Coarse Ratings).
	coarse: boolean;
	retiredYear: number;
	skills: string[];
	watch: number;
	stat: number;
	statTeam: number;
	outcome: PlayerOutcome;
};

type CommonPick = {
	abbrev?: string; // from originalTid
	tid: number; // from originalTid
	round: number;
	season: DraftPickSeason;
};

type TradeEvent = DiscriminateUnion<EventBBGM, "type", "trade">;

// Why each team made the deal, in its own words - only one that judged it
// (event.reasons). What a team says depends on what was said before it, so the
// year's trades are gone through up to this one (tradeStatements/book.ts).
const statementsFor = async (event: TradeEvent) => {
	if (!event.reasons) {
		return undefined;
	}
	const events = [
		...(await idb.merged.events.getAll({ season: event.season - 1 })),
		...(await idb.merged.events.getAll({ season: event.season })),
	].filter((e) => e.eid <= event.eid);
	return statementsOf(events, {
		gender: g.get("gender"),
		teamName: (tid) => g.get("teamInfoCache")[tid]?.name,
	}).get(event.eid);
};

export const processAssets = async (
	event: TradeEvent,
	i: number,
	statSumsBySeason?: StatSumsBySeasons,
) => {
	if (!event.teams || event.phase === undefined) {
		throw new Error("Invalid event");
	}

	const tid = event.tids[i]!;

	const assets: ((
		| ({
				type: "player";
		  } & CommonPlayer &
				CommonActualPlayer)
		| ({
				type: "deletedPlayer";
		  } & CommonPlayer)
		| ({
				type: "realizedPick";
				pick: number;
		  } & CommonPick &
				CommonActualPlayer)
		| ({
				type: "unrealizedPick";
		  } & CommonPick)
	) & {
		// Who gave it up, in a trade of three teams or more
		from?: { tid: number; abbrev: string };
	})[] = [];

	for (const asset of event.teams[i]!.assets) {
		const giverTid = giverOf(event.tids, i, asset);
		const from = isMultiTeam(event.tids)
			? { from: await getNextTeamInfo(giverTid, event.season) }
			: undefined;

		if (assetIsPlayer(asset)) {
			const p = await idb.merged.players.get(asset.pid);
			const common = {
				...from,
				pid: asset.pid,
				contract: asset.contract,
			};
			if (p) {
				const playerInfo = await getActualPlayerInfo(
					p,
					asset.ratingsIndex,
					asset.statsIndex,
					event.eid,
					event.season,
					event.phase,
					tid,
					statSumsBySeason?.[i],
					false,
				);

				assets.push({
					type: "player",
					...playerInfo,
					...common,
				});
			} else {
				assets.push({
					type: "deletedPlayer",
					name: asset.name,
					...common,
				});
			}
		} else {
			// Show abbrev only if it's another team's pick
			let abbrev;
			if (giverTid !== asset.originalTid) {
				const season =
					typeof asset.season === "number" ? asset.season : event.season;
				const teamInfo = await getTeamInfoBySeason(asset.originalTid, season);
				if (teamInfo) {
					abbrev = teamInfo.abbrev;
				} else {
					abbrev = "???";
				}
			}

			const common = {
				...from,
				abbrev,
				tid: asset.originalTid,
				round: asset.round,
				season: asset.season,
			};

			// Has the draft already happened? If so, fill in the player
			const p = await getPlayerFromPick(asset);
			if (p) {
				const playerInfo = await getActualPlayerInfo(
					p,
					0,
					undefined,
					event.eid,
					event.season,
					event.phase,
					tid,
					statSumsBySeason?.[i],
					true,
				);

				assets.push({
					type: "realizedPick",
					pid: p.pid,
					pick: p.draft.pick,
					...playerInfo,
					...common,
				});
			} else {
				assets.push({
					type: "unrealizedPick",
					...common,
				});
			}
		}
	}

	return assets;
};

export default defineView({
	id: "tradeSummary",
	processInputs,
	load: async ({ inputs: { eid }, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameAttributes") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("playerMovement") ||
			eid !== prevInputs?.eid
		) {
			const event = await idb.merged.events.get(eid);
			if (
				!event ||
				event.type !== "trade" ||
				!event.teams ||
				event.phase === undefined
			) {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage: "Trade not found.",
				};
				return returnValue;
			}

			const teams = [];
			const statements = await statementsFor(event);

			const statSumsBySeason: StatSumsBySeasons = event.tids.map(() => ({}));

			for (const [i, tid] of event.tids.entries()) {
				const teamInfo = await getTeamInfoBySeason(tid, event.season);
				if (!teamInfo) {
					throw new Error("teamInfo not found");
				}

				const assets = await processAssets(event, i, statSumsBySeason);

				let statSum = 0;
				let statSumTeam = 0;
				for (const asset of assets) {
					// https://github.com/microsoft/TypeScript/issues/21732
					if (asset.type === "player" || asset.type === "realizedPick") {
						statSum += asset.stat;
						statSumTeam += asset.statTeam;
					}
				}

				teams.push({
					abbrev: teamInfo.abbrev,
					region: teamInfo.region,
					name: teamInfo.name,
					tid,
					// (Whether it held a press conference for who it got - see
					// pressConference.ts.)
					press: (await pressTidsOf(event, { tid })) !== undefined,
					statement: statements?.[i],
					assets,
					statSum,
					statSumTeam,
				});
			}

			const seasonsToPlot = await getSeasonsToPlot(
				event.season,
				event.phase,
				event.tids,
				statSumsBySeason,
			);

			const pointsFormula = g.get("pointsFormula");
			const usePts = pointsFormula !== "";

			// The trade can be taken back only while every asset is still where it
			// landed - the same test the revert itself runs, so the button and the
			// action can never disagree.
			const godMode = g.get("godMode");
			const revertable =
				mayRevertTrades() && !("error" in (await planTradeRevert(event)));

			return {
				eid,
				godMode,
				revertable,
				teams,
				season: event.season,
				phase: event.phase,
				// The day it was made, on the NBA calendar.
				date: event.date,
				stat: bySport({
					baseball: "WAR",
					basketball: "WS",
					football: "AV",
					hockey: "PS",
				}),
				seasonsToPlot,
				usePts,
			};
		}
	},
});
