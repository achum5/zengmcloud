import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { tradeTeamsOf } from "../../common/hashSavedTrade.ts";
import { destinationOf } from "../../common/tradeSides.ts";
import isUntradable from "../core/trade/isUntradable.ts";
import { augmentOffers } from "./trade.ts";
import { addInlinePlayerInfo } from "./tradeProposals.ts";
import { PLAYER } from "../../common/constants.ts";
import { last, orderBy } from "../../common/utils.ts";
import { defineView } from "../util/defineView.ts";

const getOffers = async () => {
	const userTid = g.get("userTid");

	const savedTrades = (await idb.cache.savedTrades.getAll()).filter(
		(savedTrade) => savedTrade.tid === userTid,
	);

	const offers = savedTrades.map((savedTrade) => tradeTeamsOf(savedTrade.hash));

	return orderBy(
		(await augmentOffers(offers)).map((offer, i) => {
			return {
				...offer,
				hash: savedTrades[i]!.hash,
			};
		}),
		(info) => info.summary.teams[1].name,
	);
};

export type MissingAsset = (
	| {
			type: "retired";
			pid: number;
			name: string;
			pos: string;
	  }
	| {
			type: "noLongerOnTeam";
			pid: number;
			name: string;
			pos: string;
	  }
	| {
			type: "untradable";
			pid: number;
			name: string;
			pos: string;
			message: string;
	  }
	| {
			type: "deletedPlayer";
			pid: number;
	  }
	| {
			type: "tradedPick";
			desc: string;
	  }
	| {
			type: "pastDraft";
	  }
) & {
	// Who was to give it up, and who was to get it
	fromTid: number;
	toTid: number;
};

// Add some info about players/picks no longer available
type AugmentedOffer = Awaited<ReturnType<typeof augmentOffers>>[number];
export const addMissingAssets = async <T extends AugmentedOffer>(
	offers: T[],
) => {
	// Add some info about players/picks no longer available
	const offers2 = [];

	for (const offerRaw of offers) {
		const offer = addInlinePlayerInfo(offerRaw);
		const missing: MissingAsset[] = [];
		offers2.push({ ...offer, missing });

		for (const [
			i,
			{ tid, pids, players, dpids, picks },
		] of offer.sides.entries()) {
			const goes = (piece: "pids" | "dpids", id: number) => ({
				fromTid: tid,
				toTid: destinationOf(offer.teams, offer.teams[i]!, piece, id),
			});
			if (pids.length !== players.length) {
				const missingPids = pids.filter(
					(pid) => !players.some((p) => p.pid === pid),
				);

				for (const pid of missingPids) {
					const pRaw = await idb.merged.players.get(pid);
					if (pRaw) {
						const p = {
							...goes("pids", pid),
							pid: pRaw.pid,
							name: `${pRaw.firstName} ${pRaw.lastName}`,
							pos: last(pRaw.ratings).pos,
						};

						const untradableInfo = isUntradable(pRaw);
						if (pRaw.tid === PLAYER.RETIRED) {
							missing.push({
								type: "retired",
								...p,
							});
						} else if (untradableInfo.untradable) {
							missing.push({
								type: "untradable",
								message: untradableInfo.untradableMsg,
								...p,
							});
						} else {
							missing.push({
								type: "noLongerOnTeam",
								...p,
							});
						}
					} else {
						missing.push({
							type: "deletedPlayer",
							pid,
							...goes("pids", pid),
						});
					}
				}
			}

			if (dpids.length !== picks.length) {
				const missingDpids = dpids.filter(
					(dpid) => !picks.some((dp) => dp.dpid === dpid),
				);

				for (const dpid of missingDpids) {
					const dp = await idb.cache.draftPicks.get(dpid);
					if (dp) {
						missing.push({
							type: "tradedPick",
							desc: await helpers.pickDesc(dp, "short"),
							...goes("dpids", dpid),
						});
					} else {
						missing.push({
							type: "pastDraft",
							...goes("dpids", dpid),
						});
					}
				}
			}
		}
	}

	return offers2;
};

export default defineView({
	id: "savedTrades",
	load: async ({ updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("savedTrades") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase")
		) {
			const offers = await getOffers();

			const offers2 = await addMissingAssets(offers);

			return {
				offers: offers2,
			};
		}
	},
});
