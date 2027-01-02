import { formatList } from "../../../common/formatList.ts";
import {
	hashSavedTrade,
	sameTradeKey,
	tradeTeamsOf,
} from "../../../common/hashSavedTrade.ts";
import { tradeSides, type TradeAssets } from "../../../common/tradeSides.ts";
import { tradesBlocked } from "../../../common/tradesBlocked.ts";
import type { TradeOffer, TradeTeams } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import { tellRoom } from "../sync/tellRoom.ts";
import isUntradable from "./isUntradable.ts";

// OFFERS BETWEEN GMS, in an online league with a server of its own: a trade
// goes through once every GM with a team in it has proposed the very same one.
// The first to is the one who offers it, and the others see it on their Trade
// Proposals page. (With no server, a device takes its GM's word for what the
// others said.)

// Of one GM's.
const MOST_OFFERS = 20;

// How long one stands, unless trades are over before that.
const LASTS_DAYS = 3;
export const offerEndsAt = ({ at }: TradeOffer) =>
	at + LASTS_DAYS * 24 * 60 * 60_000;

const tradesOver = () =>
	tradesBlocked(g.get("phase"), g.get("tradesAfterDeadline"));

// The teams in it that a person runs, each of which has to want it, and the
// ones that have said so: whoever offered it first.
export const gmsIn = ({ hash }: Pick<TradeOffer, "hash">) =>
	tradeTeamsOf(hash)
		.map(({ tid }) => tid)
		.filter((tid) => g.get("userTids").includes(tid));
export const agreedTo = ({ hash, agreed }: TradeOffer) => [
	tradeTeamsOf(hash)[0].tid,
	...(agreed ?? []),
];

const stands = async (offer: TradeOffer) => {
	if (offerEndsAt(offer) <= Date.now() || tradesOver()) {
		return false;
	}
	// Between people still: whoever said yes to it, and somebody else who hasn't.
	const gms = gmsIn(offer);
	const agreed = agreedTo(offer);
	if (
		!agreed.every((tid) => gms.includes(tid)) ||
		gms.every((tid) => agreed.includes(tid))
	) {
		return false;
	}
	for (const { tid, pids, dpids } of tradeTeamsOf(offer.hash)) {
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

// Trades are over for the season: what was offered till then is off, also once
// there are trades again.
export const endOffers = async () => {
	const offers = g.get("tradeOffers");
	const accepted = offers.filter((offer) => offer.accepted);
	if (accepted.length < offers.length) {
		await put(accepted);
	}
};

// One team's GM proposes it to the others'. Back come the teams whose GMs have
// yet to: none once the last of them has offered this very trade.
export const offerOrAccept = async (teams: TradeTeams): Promise<number[]> => {
	const hash = hashSavedTrade(teams);
	const us = teams[0].tid;
	const offers = await getOffers();
	const key = sameTradeKey(hash);
	const same = offers.find((offer) => sameTradeKey(offer.hash) === key);
	const others = offers.filter((offer) => offer !== same);
	const by = ({ hash }: TradeOffer) => tradeTeamsOf(hash)[0].tid;
	const agreed = same ? agreedTo(same) : [];
	const waitingFor = gmsIn({ hash }).filter(
		(tid) => tid !== us && !agreed.includes(tid),
	);

	if (waitingFor.length === 0) {
		await put([
			...others,
			{ hash: same?.hash ?? hash, at: Date.now(), accepted: true },
		]);
		return [];
	}
	if (same && by(same) !== us) {
		// Another GM's, which needs still more of them.
		if (!agreed.includes(us)) {
			await put(
				offers.map((offer) =>
					offer === same
						? { ...offer, agreed: [...(offer.agreed ?? []), us] }
						: offer,
				),
			);
		}
		return waitingFor;
	}

	await put([
		...others.filter((offer) => by(offer) !== us),
		...others.filter((offer) => by(offer) === us).slice(1 - MOST_OFFERS),
		{
			hash,
			at: Date.now(),
			...(same?.agreed ? { agreed: same.agreed } : undefined),
		},
	]);

	const names = async ({ pids, dpids }: TradeAssets) => {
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
	const regionOf = (tid: number) => g.get("teamInfoCache")[tid]!.region;
	for (const { tid, gives, gets } of tradeSides(teams)) {
		if (!waitingFor.includes(tid)) {
			continue;
		}
		const alsoIn = teams
			.filter((t) => t.tid !== us && t.tid !== tid)
			.map((t) => regionOf(t.tid));
		tellRoom({
			title: `${regionOf(us)} offered you a trade`,
			body: `You get ${(await names(gets)) || "nothing"} for ${(await names(gives)) || "nothing"}${
				alsoIn.length > 0 ? `, with ${formatList(alsoIn)} in it too` : ""
			}. You have ${LASTS_DAYS} days to answer.`,
			targetTids: [tid],
			path: "trade_proposals",
			post: false,
		});
	}
	return waitingFor;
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
