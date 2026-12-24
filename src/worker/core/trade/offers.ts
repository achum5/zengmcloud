import {
	hashSavedTrade,
	tradeTeamsOf,
} from "../../../common/hashSavedTrade.ts";
import type { TradeOffer, TradeTeams } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { tellRoom } from "../sync/tellRoom.ts";
import isUntradable from "./isUntradable.ts";

// OFFERS BETWEEN GMS, in an online league with a server of its own: a trade
// between two of them goes through once both have proposed the very same one.
// The first to is the one who offers it, and the other sees it on their Trade
// Proposals page. (With no server, a device takes its GM's word for what the
// other one said.)

// Of one GM's.
const MOST_OFFERS = 20;

const sameSeenBy = ({ hash }: TradeOffer) => {
	const [a, b] = tradeTeamsOf(hash);
	return hashSavedTrade([b, a]);
};

const stands = async ({ hash }: TradeOffer) => {
	for (const { tid, pids, dpids } of tradeTeamsOf(hash)) {
		if (!g.get("userTids").includes(tid)) {
			return false;
		}
		for (const pid of pids) {
			const p = await idb.cache.players.get(pid);
			if (p?.tid !== tid || isUntradable(p).untradable) {
				return false;
			}
		}
		for (const dpid of dpids) {
			if ((await idb.cache.draftPicks.get(dpid))?.tid !== tid) {
				return false;
			}
		}
	}
	return true;
};

// The ones that can still be made. (One is let go of once a player in it is
// somebody else's.)
export const getOffers = async () => {
	const offers = [];
	for (const offer of g.get("tradeOffers")) {
		if (!offer.accepted && (await stands(offer))) {
			offers.push(offer);
		}
	}
	return offers;
};

const put = (tradeOffers: TradeOffer[]) => setGameAttributes({ tradeOffers });

// One team's GM proposes it to another's. True: the other one had offered this
// very trade.
export const offerOrAccept = async (teams: TradeTeams) => {
	const hash = hashSavedTrade(teams);
	const offers = await getOffers();
	const theirs = offers.find((offer) => sameSeenBy(offer) === hash);
	if (theirs) {
		await put([
			...offers.filter((offer) => offer !== theirs),
			{ hash: theirs.hash, at: Date.now(), accepted: true },
		]);
		return true;
	}
	const mine = (offer: TradeOffer) =>
		tradeTeamsOf(offer.hash)[0].tid === teams[0].tid;
	await put([
		...offers.filter((offer) => !mine(offer)),
		...offers
			.filter((offer) => mine(offer) && offer.hash !== hash)
			.slice(1 - MOST_OFFERS),
		{ hash, at: Date.now() },
	]);
	const [us, them] = teams;
	const { region } = g.get("teamInfoCache")[us.tid]!;
	const names = async ({ pids, dpids }: TradeTeams[number]) => {
		const players = await Promise.all(
			pids.map(async (pid) => {
				const p = await idb.cache.players.get(pid);
				return p ? [`${p.firstName} ${p.lastName}`] : [];
			}),
		);
		return [
			...players.flat(),
			...(dpids.length > 0
				? [`${dpids.length} ${dpids.length === 1 ? "pick" : "picks"}`]
				: []),
		].join(", ");
	};
	tellRoom({
		title: `${region} offered you a trade`,
		body: `You get ${(await names(us)) || "nothing"} for ${(await names(them)) || "nothing"}.`,
		targetTids: [them.tid],
		path: "trade_proposals",
		post: false,
	});
	return false;
};

// Turned down, or taken back.
export const dropOffer = async (hash: string) => {
	const offers = await getOffers();
	await put(
		offers.filter(
			(offer) =>
				offer.hash !== hash ||
				!tradeTeamsOf(hash).some(({ tid }) => tid === g.get("userTid")),
		),
	);
};
