// A trade another GM has offered this one (core/trade/offers.ts), or this one's
// that another has accepted, said here once: as it arrives, or the next time
// the league is opened.

import { tradeTeamsOf } from "../../../common/hashSavedTrade.ts";
import type { TradeOffer } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import { getOffers } from "../trade/offers.ts";
import { simmedByServer } from "./leagueServer.ts";
import { onlyWatches, partHere } from "./partHere.ts";

let looking: Promise<unknown> = Promise.resolve();

const look = async () => {
	const lid = g.get("lid");
	const tid = g.get("userTid");
	const newest = g.get("tradeOffers").at(-1);
	if (
		!simmedByServer() ||
		lid === undefined ||
		!newest ||
		(onlyWatches() && !partHere()?.team)
	) {
		return;
	}
	const row = await idb.meta.get("leagues", lid);
	const seen = row?.syncOffersSeen ?? 0;
	if (!row || newest.at <= seen) {
		return;
	}
	const isNew = ({ at }: TradeOffer) => at > seen;
	const offered = (await getOffers()).filter(isNew);
	const accepted = g
		.get("tradeOffers")
		.filter((offer) => offer.accepted && isNew(offer));
	row.syncOffersSeen = newest.at;
	await idb.meta.put("leagues", row);
	const say = (
		tids: number[],
		did: string,
		page: "trade_proposals" | "transactions",
	) => {
		for (const other of new Set(tids)) {
			const { region, name } = g.get("teamInfoCache")[other]!;
			logEvent({
				type: "info",
				text: `The ${region} ${name} <a href="${helpers.leagueUrl([page])}">${did}</a>.`,
				extraClass: "",
				persistent: true,
				saveToDb: false,
			});
		}
	};
	const between = (offers: TradeOffer[], mine: 0 | 1) =>
		offers
			.map(({ hash }) => tradeTeamsOf(hash))
			.filter((teams) => teams[mine].tid === tid)
			.map((teams) => teams[mine === 0 ? 1 : 0].tid);
	say(between(offered, 1), "offered you a trade", "trade_proposals");
	say(between(accepted, 0), "accepted your trade", "transactions");
};

export const lookForOffers = () => {
	looking = looking.then(look).catch(console.error);
	return looking;
};
