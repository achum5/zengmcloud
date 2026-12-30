// WHAT A PLAYER WOULD REALLY FETCH (smartSettings.realPrices). At a market
// moment each CPU team can make one deal, and pays for a player no more than
// he gains it past the salary it sends back - less what it would gain buying
// somebody else instead. So the whole league's wants are settled together, as
// at one auction (each team bidding on the player it gains most from, at the
// prices so far): a favorite that would like a hundred players raises the
// price of the one or two it would buy, not of all of them, and a player
// nobody would buy is worth to his team what he does for it.

export type Want = {
	tid: number;
	// What it gains from him, the salary it must send back counted.
	net: number;
	// What it has to pay his team with (purse.ts): the most his team could get
	// for this much of its gain, and what paying his team this much costs it.
	// Without, one for one.
	pays?: (budget: number) => number;
	costs?: (price: number) => number;
};
const paysOf = (w: Want, budget: number) => (w.pays ? w.pays(budget) : budget);
const costOf = (w: Want, price: number) => (w.costs ? w.costs(price) : price);

export type Listing = {
	pid: number;
	// His use to his team: what it must get for him.
	own: number;
	// The teams that could take him.
	nets: readonly Want[];
};

// What a bid raises a price by (titles).
const STEP = 0.001;

// The lowest prices at which every team is content with the one player it
// would buy, or with none: each team in turn bids on the player it gains most
// from at the prices so far - what his team needs for him, or a step past
// the bid in hand - and whoever is outbid bids again (Demange, Gale and
// Sotomayor's auction). A player nobody bid on stays at his use to his own
// team.
export const settle = (listings: readonly Listing[]) => {
	const prices = new Map(listings.map((x) => [x.pid, x.own]));
	const wants = new Map<number, { pid: number; want: Want }[]>();
	for (const { pid, own, nets } of listings) {
		for (const want of nets) {
			if (want.net > costOf(want, own)) {
				const list = wants.get(want.tid) ?? [];
				list.push({ pid, want });
				wants.set(want.tid, list);
			}
		}
	}
	const holder = new Map<number, number>();
	const waiting = [...wants.keys()].sort((a, b) => a - b);
	while (waiting.length > 0) {
		const tid = waiting.shift()!;
		let best: { pid: number; gain: number } | undefined;
		for (const { pid, want } of wants.get(tid)!) {
			const gain =
				want.net -
				costOf(want, prices.get(pid)! + (holder.has(pid) ? STEP : 0));
			if (gain > (best?.gain ?? 0)) {
				best = { pid, gain };
			}
		}
		if (!best) {
			continue;
		}
		const out = holder.get(best.pid);
		if (out !== undefined) {
			prices.set(best.pid, prices.get(best.pid)! + STEP);
			waiting.push(out);
		}
		holder.set(best.pid, tid);
	}
	return prices;
};

export class RealPrices {
	private bids = new Map<
		number,
		{ own: number; bids: { tid: number; bid: number }[] }
	>();
	private share: number;

	// `share`: of what a sale makes for both, how much the seller keeps with
	// only one team bidding (marketSettings.sellerShare).
	constructor(listings: readonly Listing[], share: number) {
		this.share = share;
		const prices = settle(listings);
		// Each team's two best buys at those prices: what buying another player
		// instead of this one would gain it.
		const best = new Map<number, { pid: number; gain: number }[]>();
		for (const { pid, nets } of listings) {
			for (const want of nets) {
				const { tid } = want;
				const gain = want.net - costOf(want, prices.get(pid)!);
				if (gain > 0) {
					const top = best.get(tid) ?? [];
					top.push({ pid, gain });
					top.sort((a, b) => b.gain - a.gain);
					best.set(tid, top.slice(0, 2));
				}
			}
		}
		for (const { pid, own, nets } of listings) {
			const bids = [];
			for (const want of nets) {
				const { tid } = want;
				const other = best.get(tid)?.find((x) => x.pid !== pid)?.gain ?? 0;
				const bid = paysOf(want, want.net - other);
				if (bid > own) {
					bids.push({ tid, bid });
				}
			}
			bids.sort((a, b) => b.bid - a.bid || a.tid - b.tid);
			this.bids.set(pid, { own, bids });
		}
	}

	// What a team asked for him would really pay (his worth to his team of its
	// whole offer; nothing for no offer): its bid is no more than that from then
	// on. A bid it couldn't back with an offer is no price.
	offered(pid: number, tid: number, worth: number) {
		const listed = this.bids.get(pid);
		const bid = listed?.bids.find((x) => x.tid === tid);
		if (!listed || !bid || !(worth < bid.bid)) {
			return false;
		}
		if (worth > listed.own) {
			bid.bid = worth;
			listed.bids.sort((a, b) => b.bid - a.bid || a.tid - b.tid);
		} else {
			listed.bids = listed.bids.filter((x) => x !== bid);
		}
		return true;
	}

	// What he would fetch from the teams other than `not`: what the second
	// keenest would pay, or the seller's share of what the keenest would, if
	// more. No price with nobody bidding (his team counts him at his use);
	// undefined for a player not listed.
	priceOf(pid: number, not: readonly number[]) {
		const listed = this.bids.get(pid);
		if (!listed) {
			return undefined;
		}
		const { own } = listed;
		const [first, second] = listed.bids.filter((b) => !not.includes(b.tid));
		return first === undefined
			? Number.NEGATIVE_INFINITY
			: Math.max(second?.bid ?? own, own + this.share * (first.bid - own));
	}
}
