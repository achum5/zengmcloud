import { getLiveShown } from "../util/liveGameShown.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { player, team, trade } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type {
	TradeSummary,
	TradeTeam,
	TradeTeams,
} from "../../common/types.ts";
import { tradeSides } from "../../common/tradeSides.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { groupByUnique, orderBy } from "../../common/utils.ts";
import isUntradable from "../core/trade/isUntradable.ts";
import { ValueChangeCalculator } from "../core/team/ValueChangeCalculator.ts";
import { defineView } from "../util/defineView.ts";
import { getTradeMood } from "../core/trade/tradeMood.ts";
import type { TradeMoodNumbers } from "../../common/tradeMood.ts";

const getSummaryTeam = async (
	{ name, ...summaryTeam }: TradeSummary["teams"][number],
	{ pids, tid }: TradeTeams[number],
) => {
	// The trades part of his players' mood, for a person's team: what it is and
	// where this trade takes it.
	let tradeMood: TradeMoodNumbers | undefined;
	if (g.get("userTids").includes(tid)) {
		const { before, after, hitBefore, hitAfter } = await getTradeMood({
			pidsAway: pids,
			tid,
		});
		tradeMood = { before, after, hitBefore, hitAfter };
	}

	return { ...summaryTeam, name, tid, tradeMood };
};

// Stats shown for players in trades
export const TRADE_STATS = bySport({
	baseball: ["gp", "keyStats", "war"],
	basketball: ["gp", "min", "pts", "trb", "ast", "per"],
	football: ["gp", "keyStats", "av"],
	hockey: ["gp", "keyStats", "ops", "dps", "ps"],
} as const);

// This relies on vars being populated, so it can't be called in parallel with updateTrade
export const getSummary = async (teams: TradeTeams) => {
	const summary = await trade.summary(teams);
	const summaryTeams = [];
	for (const [i, t] of teams.entries()) {
		summaryTeams.push(await getSummaryTeam(summary.teams[i]!, t));
	}
	const [first, second, ...others] = summaryTeams;
	return {
		enablePropose:
			!summary.warning &&
			teams.some(({ pids, dpids }) => pids.length > 0 || dpids.length > 0),
		// It breaks the salary cap's rules (which have an amount to them).
		overCap: summary.warningAmount !== undefined,
		warning: summary.warning,
		warningAmount: summary.warningAmount,
		teams: [first!, second!, ...others] as const,
	};
};

const emptyTeam = (tid: number): TradeTeam => ({
	tid,
	pids: [],
	pidsExcluded: [],
	dpids: [],
	dpidsExcluded: [],
});

// Validate that the stored player IDs correspond with the active team ID
const validateTeams = async () => {
	const stored = helpers.deepCopy((await trade.get()).teams);
	const userTid = g.get("userTid");

	const user = stored[0].tid === userTid ? stored[0] : emptyTeam(userTid);

	// Each of the others: a team there still is, once
	const allTeams = (await idb.cache.teams.getAll()).filter(
		(t) => !t.disabled && t.tid !== userTid,
	);
	const others = stored
		.slice(1)
		.filter(
			({ tid }, i, all) =>
				allTeams.some((t) => t.tid === tid) &&
				all.findIndex((t) => t.tid === tid) === i,
		);

	// Invalid trading partner
	const other = others.shift() ?? (allTeams[0] && emptyTeam(allTeams[0].tid));

	const validatedTeams = await trade.updatePlayers([
		user,
		other ?? stored[1],
		...others,
	]);

	// This is just for debugging
	for (const { tid, gives, gets } of tradeSides(validatedTeams).slice(1)) {
		void new ValueChangeCalculator()
			.evaluate({
				tid,
				pidsAdd: gets.pids,
				pidsRemove: gives.pids,
				dpidsAdd: gets.dpids,
				dpidsRemove: gives.dpids,
				tradingPartnerTid: g.get("userTid"),
			})
			.then((dv) => {
				console.log(dv);
			});
	}

	return validatedTeams;
};

export const augmentOffers = async (offers: TradeTeams[]) => {
	if (offers.length === 0) {
		return [];
	}

	const teams = await team.getFormattedAll({
		liveShown: await getLiveShown(),
		attrs: ["strategy", "tid"],
		seasonAttrs: ["won", "lost", "tied", "otl"],
		season: g.get("season"),
		addDummySeason: true,
	});
	const teamsByTid = groupByUnique(teams, "tid");

	// Take the pids and dpids in each offer and get the info needed to display the offer
	return Promise.all(
		offers.map(async (offerRaw) => {
			const formatPicks = async (tid: number, dpids: number[]) => {
				let picks = await idb.merged.draftPicks.getAll({ tid });
				picks = picks.filter((dp) => dpids.includes(dp.dpid));

				return await Promise.all(
					picks.map(async (dp) => {
						return {
							...dp,
							desc: await helpers.pickDesc(dp, "short"),
						};
					}),
				);
			};

			const formatPlayers = async (tid: number, pids: number[]) => {
				let playersAll = await idb.cache.players.indexGetAll(
					"playersByTid",
					tid,
				);
				playersAll = playersAll.filter(
					(p) => pids.includes(p.pid) && !isUntradable(p).untradable,
				);
				return addFirstNameShort(
					await player.formatAll(playersAll, {
						liveShown: await getLiveShown(),
						attrs: [
							"pid",
							"firstName",
							"lastName",
							"age",
							"contract",
							"injury",
							"jerseyNumber",
							"draft",
						],
						ratings: ["ovr", "pot", "skills", "pos"],
						stats: TRADE_STATS,
						season: g.get("season"),
						tid,
						showNoStats: true,
						showRookies: true,
						fuzz: true,
					}),
				);
			};

			// Each team in it, and what it gives up
			const [user, other, ...others] = await Promise.all(
				offerRaw.map(async ({ tid, pids, dpids }) => {
					const t = teamsByTid[tid];
					if (!t) {
						throw new Error("No team found");
					}
					return {
						tid,
						strategy: t.strategy,
						won: t.seasonAttrs.won,
						lost: t.seasonAttrs.lost,
						tied: t.seasonAttrs.tied,
						otl: t.seasonAttrs.otl,
						pids,
						dpids,
						payroll: await team.getPayroll(tid),
						picks: await formatPicks(tid, dpids),
						players: await formatPlayers(tid, pids),
					};
				}),
			);

			return {
				// (The team it is with, where there is only one.)
				...other!,
				pidsUser: user!.pids,
				dpidsUser: user!.dpids,
				picksUser: user!.picks,
				playersUser: user!.players,
				teams: offerRaw,
				sides: [user!, other!, ...others] as const,
				summary: await getSummary(offerRaw),
			};
		}),
	);
};

export default defineView({
	id: "trade",
	load: async ({ updateEvents }) => {
		const teams = await validateTeams();
		const userTid = g.get("userTid");

		const attrs = [
			"pid",
			"firstName",
			"lastName",
			"age",
			"contract",
			"draft",
			"injury",
			"watch",
			"untradable",
			"jerseyNumber",
		] as const;
		const ratings = ["ovr", "pot", "skills", "pos"] as const;
		const stats = TRADE_STATS;

		// Everything each team has to trade, and what of it is in this one
		const getTeam = async (tradeTeam: TradeTeam) => {
			const { tid } = tradeTeam;
			const t = await team.getFormatted({
				liveShown: await getLiveShown(),
				tid,
				season: g.get("season"),
				seasonAttrs: ["won", "lost", "tied", "otl"],
				addDummySeason: true,
			});
			if (t === undefined) {
				return undefined;
			}

			const rosterAll = await idb.cache.players.indexGetAll(
				"playersByTid",
				tid,
			);
			const roster = addFirstNameShort(
				await player.formatAll(rosterAll, {
					liveShown: await getLiveShown(),
					attrs,
					ratings,
					stats,
					season: g.get("season"),
					tid,
					showNoStats: true,
					showRookies: true,
					fuzz: true,
				}),
			).map((p) => ({
				...p,
				included: tradeTeam.pids.includes(p.pid),
				excluded: tradeTeam.pidsExcluded.includes(p.pid),
			}));

			const picks = await Promise.all(
				(await idb.merged.draftPicks.getAll({ tid })).map(async (dp) => ({
					...dp,
					desc: await helpers.pickDesc(dp, "short"),
					included: tradeTeam.dpids.includes(dp.dpid),
					excluded: tradeTeam.dpidsExcluded.includes(dp.dpid),
				})),
			);

			return {
				...tradeTeam,
				...t.seasonAttrs,
				name: `${g.get("teamInfoCache")[tid]?.region} ${
					g.get("teamInfoCache")[tid]?.name
				}`,
				abbrev: g.get("teamInfoCache")[tid]?.abbrev ?? "",
				roster,
				picks,
			};
		};

		// The teams in the trade, the user's first
		const inTrade = [];
		for (const tradeTeam of teams) {
			const t = await getTeam(tradeTeam);
			if (!t) {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage: `Invalid team ID "${tradeTeam.tid}".`,
				};
				return returnValue;
			}
			inTrade.push(t);
		}

		// The user's "untouchable" players (protected on the roster), so the trade
		// screen can bulk-exclude them from an offer in one click.
		const userUntouchablePids = (
			await idb.cache.players.indexGetAll("playersByTid", userTid)
		)
			.filter((p) => p.untouchableTid === userTid)
			.map((p) => p.pid);

		const summary = await getSummary(teams); // Always run this, for multi team mode

		// Everybody there is to trade with
		const otherTeams = orderBy(
			(await idb.cache.teams.getAll())
				.filter((t) => !t.disabled && t.tid !== userTid)
				.map((t) => ({
					name: t.name,
					region: t.region,
					tid: t.tid,
				})),
			["region", "name", "tid"],
		);

		return {
			inTrade,
			otherTeams,
			stats,
			summary,
			userUntouchablePids,
			forceTrade: false,
			numDraftRounds: g.get("numDraftRounds"),
			multiTeamMode: g.get("userTids").length > 1,
			resetMessage: updateEvents.has("undoTrade"),
		};
	},
});
