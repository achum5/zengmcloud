import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { augmentOffers, TRADE_STATS } from "./trade.ts";
import { addMissingAssets } from "./savedTrades.ts";
import { ValueChangeCalculator } from "../core/team/ValueChangeCalculator.ts";
import { askOf } from "../core/trade/makeItWork.ts";
import { tradeTeamsOf } from "../../common/hashSavedTrade.ts";
import type { TradeTeams } from "../../common/types.ts";
import { player } from "../core/index.ts";

export default defineView({
	id: "tradingBlock",
	load: async ({ updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase")
		) {
			const userRosterAll = await idb.cache.players.indexGetAll(
				"playersByTid",
				g.get("userTid"),
			);
			const userRoster = addFirstNameShort(
				await player.formatAll(userRosterAll, {
					liveShown: await getLiveShown(),
					attrs: [
						"pid",
						"firstName",
						"lastName",
						"age",
						"contract",
						"injury",
						"watch",
						"untradable",
						"untouchableTid",
						"jerseyNumber",
						"draft",
					],
					ratings: ["ovr", "pot", "skills", "pos"],
					stats: TRADE_STATS,
					season: g.get("season"),
					tid: g.get("userTid"),
					showNoStats: true,
					showRookies: true,
					fuzz: true,
				}),
			);

			const userPicks = await idb.merged.draftPicks.getAll({
				tid: g.get("userTid"),
			});

			const userPicks2 = await Promise.all(
				userPicks.map(async (dp) => {
					return {
						...dp,
						desc: await helpers.pickDesc(dp),
					};
				}),
			);

			let savedTradingBlock;
			const saved = await idb.cache.savedTradingBlock.get(0);
			if (saved?.tid === g.get("userTid")) {
				// Only what's still the user's to trade
				const validPids = new Set(
					userRoster.filter((p) => !p.untradable).map((p) => p.pid),
				);
				const validDpids = new Set(userPicks2.map((dp) => dp.dpid));

				const valueChangeCalculator = new ValueChangeCalculator();
				const savedOffers = [
					...saved.offers.map((offer): TradeTeams => {
						return [
							{
								dpids: offer.dpidsUser ?? saved.dpids,
								dpidsExcluded: [],
								pids: offer.pidsUser ?? saved.pids,
								pidsExcluded: [],
								tid: g.get("userTid"),
							},
							{
								dpids: offer.dpids,
								dpidsExcluded: [],
								pids: offer.pids,
								pidsExcluded: [],
								tid: offer.tid,
							},
						];
					}),
					...(saved.multiTeamOffers ?? []).map((hash) => tradeTeamsOf(hash)),
				].filter(
					([user]) =>
						user.pids.every((pid) => validPids.has(pid)) &&
						user.dpids.every((dpid) => validDpids.has(dpid)),
				);
				const offers = await Promise.all(
					(await addMissingAssets(await augmentOffers(savedOffers))).map(
						async (offer) => {
							// Each team in it but the user's
							const dvs = await Promise.all(
								offer.teams
									.slice(1)
									.map((_, i) =>
										valueChangeCalculator.evaluate(askOf(offer.teams, i + 1)),
									),
							);

							return {
								...offer,
								willing: dvs.every((dv) => dv > 0),
							};
						},
					),
				);

				savedTradingBlock = {
					dpids: saved.dpids.filter((dpid) => validDpids.has(dpid)),
					pids: saved.pids.filter((pid) => validPids.has(pid)),
					offers,
					lookingFor: saved.lookingFor,
				};
			}

			return {
				savedTradingBlock,
				stats: TRADE_STATS,
				userPicks: userPicks2,
				userRoster,
			};
		}
	},
});
