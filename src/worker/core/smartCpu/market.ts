import { smartDecidesHere } from "./decidesHere.ts";
import { holdRoomForAdvance } from "../sync/advanceLease.ts";
import { PHASE } from "../../../common/constants.ts";
import type { DraftPick, Player, TradeTeams } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import classicDaysLeft from "../game/classicDaysLeft.ts";
import { nbaCalendarLeague } from "../game/calendarTicks.ts";
import { lastNightPlayed } from "../sync/tradeDeadlineGate.ts";
import { addDays } from "../../../common/calendarDates.ts";
import { isTradeDeadline } from "../../../common/specialGames.ts";
import processTrade from "../trade/processTrade.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import summary from "../trade/summary.ts";
import { contractOf } from "../realisticFrontOffice/contractOf.ts";
import { currentOutlook, gamesPlayed } from "../realisticFrontOffice/market.ts";
import { ensureRetention } from "../realisticFrontOffice/outlook.ts";
import { timed, timedSync } from "./clock.ts";
import {
	coolOff,
	inCoolOff,
	salaryRulesAllow,
	smartTradable,
} from "./tradeRules.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { viewFor } from "./signing.ts";
import { readTheClock } from "./draft.ts";
import { noteVanillaPool } from "./vanilla.ts";
import {
	nearestPicks,
	smartSettings,
	type Holdings,
	type OfferClears,
	type SmartView,
} from "./worth.ts";
import { marginShare, mustMove, plansOf, type Plan } from "./plans.ts";
import { RealPrices, type Listing, type Want } from "./realPrices.ts";
import { Purse, type Piece } from "./purse.ts";
import { tradeReasons } from "./tradeReasons.ts";
import { beginTalks, endTalks, noteTalk, tellRumors } from "./rumors.ts";

// THE GM'S MARKET (docs/smart-cpu.md, layer 2). At each market moment every
// team reads where it stands (plans.ts), and every CPU team reads every
// tradable player on every other (the scan). A player is a candidate sale
// when some team would trade for him - its use for him past his own team's -
// each team shopping its few, those it must move before the deadline first.
// Each is auctioned: put to the teams that want him most once they have sent
// back his salary, asked in turn for a real offer (layer 1's offerFrom: its
// best for the seller that still clears its own margin, legal under the
// trade rules) until two the seller would take are in, and the seller takes
// the best if it gains - the market rule kept by construction. The deals are
// made best for each buyer first, each team dealing at most once a moment,
// each checked again as it stands before it is made.

export const marketSettings = {
	// In season, a player whose deal ends this season shopped every moment,
	// never rested: every moment nearer the deadline he is worth less to
	// sell, and after it nothing to a team he won't re-sign with. Rested
	// every other moment, Brooklyn's Michael Porter Jr. (63, $40.8M, under
	// 1% to re-sign) sat out the deadline's last day in the owner's League
	// 27 (2026-11-21).
	restExpiring: false,
	// Candidates ranked by a rough read (rosters not cut to the limit).
	roughRanking: true,
	// The scan's first look: a player below a team's tenth man by the game's
	// own value (ovr, and potential for the young), by more than this, read
	// as worth nothing to it without working it out - the work of the scan
	// is every team's read of every player, most of them bench players no
	// contender would play.
	firstLook: true,
	firstLookBelow: 3,
	// THE SCAN (owner, 2026-11-21: "they're scouting the entire league
	// constantly"): every CPU team reads every tradable player on every other
	// team at each moment, and every player some team would trade for is on
	// the block. Then every team goes after what it would gain most from, once
	// it has sent back his salary and paid what his team needs for him with
	// what it has (Purses): all the teams' first choices, then their second,
	// and so on - those who must move put to their keenest few before that.
	// The work a moment may take, in offers asked for - the time a phone has
	// for it, not a rule of the market: what is left waits for the next
	// moment, a few days on. Player by player, each put to every team that
	// wanted him, 250 offers went on 21 to 58 of a summer day's 340 players,
	// most to teams with nothing his own team had a use for (the owner's
	// league, 2026-12-29).
	offerBudget: 160,
	// A team asks after a player it would be this much of a title better off
	// with, having paid for him.
	askAbove: 0.01,
	// Once a team asks after a player, his keenest few are asked too: his team
	// sells to the best of them, and knows what he would really fetch.
	keenest: 3,
	// Before he goes, his team asks at most this many more who could beat the
	// deal it has for him (shopAround).
	askAround: 8,
	// A team with this many deals open to it has its pick, and asks no more.
	openDeals: 4,
	// THE SUMMER'S FEW MARKETS (three or four, against two a week in season)
	// each go on until nobody has a deal left to make, at most this many times
	// round: a team that has made one is after its next best, on the roster
	// that leaves it and with every rival as good as it now is
	// (SmartView.raceNow). One time round, half the deals open on a summer day
	// were lost as one side had made another already, with ten days or the
	// whole preseason to the next.
	offseasonRounds: 5,
	// In season, a moment about every this many games a team, and every day
	// in the last few before the deadline - where three in four of the NBA's
	// in-season trades are made (arena benchmarks).
	gamesBetween: 17,
	// On vanilla's rules (smartVanillaOn), every this many: CPU teams go after
	// players all season, not mostly at the deadline - so a human team can't
	// take the preseason to buy up every upgrade before the other contenders
	// move (owner, 2026-11-17). About twice a week, as on the NBA calendar
	// (calendarMomentKey): a team's 82 games over 25 weeks (owner,
	// 2026-11-24; it was 5).
	vanillaGamesBetween: 1.65,
	deadlineDays: 5,
	// On vanilla's rules on the NBA calendar, by its dates instead (owner,
	// 2026-11-24): going into each of these days of the week (Sunday 0,
	// Thursday 4), and every night of these last days before the deadline.
	calendarWeekdays: [0, 4],
	calendarDeadlineDays: 10,
	// In free agency, a moment on these days left - or, in stages, at each
	// stage (daysLeft counts the stages down).
	freeAgencyDays: [30, 20, 10],
	// What a deal between CPU teams must gain each side (titles), past
	// nothing - what it can be sure of (smartSettings.premiumRealized), past
	// its margin of error too: a real GM leaves a swap that hardly moves his
	// franchise alone. In the owner's league a quarter of the deals gained
	// one side under 0.001 - near-equal role players swapped, a 53 for a 53
	// and two picks; at 0.001, none did, with trades a season 31 against 33.
	// Teams out of the race still swapped bench players for each other: to a
	// team with no title in sight every player moves its title chances
	// little, and its margin of error as little - in League 12 runs New
	// Orleans gave Nate Wolters (48) to Oklahoma City for four players of 41
	// to 48 and a second (OKC +0.0031 against a margin of 0.0005), Phoenix
	// Robin Lopez for Isaiah Whitehead (+0.0048), Houston Devonte' Graham for
	// Brandon Davies and a second (+0.0040). Half a percent of a title each
	// way left those (2026-11-19) - and the deal a real deadline makes most,
	// a rotation player for a bench man and a second: in the owner's 2025
	// season, opening night to the deadline, the CPU teams traded 5 and 6
	// times (two runs), the NBA about 27. At a fifth of a percent, 12 and
	// 12, across 15-16 teams, not 5-7 - Indiana Omer Yurtseven (55) for Tre
	// Jones (42) and a second, Toronto Jarrett Allen for Josh Okogie - the
	// summer the same (5 and 6), and no bench-for-bench swaps (2026-11-27,
	// src/test/smart/gateProbe.test.ts). Half a percent again since the market
	// finds the good deals (dealsNow, 2026-12-29): of 21 trades to the middle of
	// December two gained a side less, a 53 for a 46 and three seconds, and a
	// season later two of 13, a 52 for a 51 and a 50 for a 54 between teams out
	// of the race - swaps neither front office could give a reason for.
	minGain: 0.005,
	// THE SELLER'S SHARE. A seller doesn't hand a team a real upgrade -
	// more than shareAbove titles - while keeping less than this share of
	// what the deal makes for both: it holds out, or the buyer pays more
	// (the winning offer is never trimmed below it). With one team wanting
	// a player far more than any other, the next best offer is nothing,
	// and trimmed to that the seller kept a sliver: in League 7 the
	// league's best teams bought Durant for Beasley, Harden for Horford
	// and a late first, Thornton for a 58 and filler, and four of them
	// started 94 of the 140 deals and won five of six titles. In the
	// deals the market found there, the seller kept a median fifth.
	sellerShare: 1 / 3,
	shareAbove: 0.01,
	// WHAT THE SELLER ASKS. Half of what a deal makes for both, by what each
	// is sure of, past what the buyer would keep of its best other deal with
	// that seller asking the same: the winning offer is trimmed no further. It
	// takes less only where the buyer has no more to give (its offer untrimmed
	// is all it would pay). Trimmed to its margin of error and a third by the
	// market's prices, a star could go for a fifth of what he made his buyer
	// (owner, 2026-12-28: "they shouldn't sell for short").
	sellerAsks: 0.5,
	// THE BUYER'S CHOICE. A team makes one deal a moment, and with several
	// open to it - each its seller's best offer for the player - it makes the
	// one best for itself, as it would pay once trimmed. Made in order of
	// what each seller gained, a buyer took whichever its seller wanted most:
	// League 34's Lakers were the winning bid in 16 of a moment's 26 deals
	// and made the one worth 0.025 of a title to them with others worth 0.05
	// open, and Minnesota gave two firsts for a 52 while a 56 and 57 its
	// package would buy were on offer to it (2026-11-19).
	buyersChoose: true,
	// THE BUYER'S NEXT BEST. The seller's share is of what the deal makes
	// past what the buyer would make anyway - its best other deal open that
	// moment, that seller taking no more than it must (buyerAlternatives) -
	// not of all the buyer gains. A seller holds out for its share of an
	// upgrade only it can sell; when the buyer has others as good on offer,
	// it sells for what beats keeping him. At one League 36 moment the
	// Lakers had 23 deals open, a role player in each, and nobody bidding
	// against them for any (the next best offer worth 0.001 to the seller);
	// with a third of the Lakers' gain the seller's, each cost two firsts
	// and a player, and they paid that for Kevin Huerter (55) and then
	// Duncan Robinson (58) (2026-11-19).
	buyerAlternatives: true,
	// THE MARGIN OF ERROR (owner's call, 2026-11-19): each side must gain by
	// more than its own read of the deal could be off (SmartView.marginNow) -
	// a GM doesn't give firsts for a gain he can't be sure of - counting no
	// more of the market's prices than it can be sure of getting
	// (smartSettings.premiumRealized). With only
	// minGain, a third to a half of the deals paying firsts gained the buyer
	// under 0.01 of a title (Oklahoma City three firsts for Cedric Coward,
	// 0.002), where its read of a one-player swap is off by about 0.04.
	margins: true,
	// How much of that margin a deal must clear. Half (owner, 2026-12-28: a
	// deal good for both should happen): in full, on one day of his league it
	// left every one of the deals good for both unmade; at a quarter, a
	// rebuilding team gave the league's sixth best player (27, 77, signed for
	// two more seasons) for a 60 and a late first, on a gain a third of what
	// its read of him could be off.
	marginShare: 0.5,
	// THE COOL-OFF (owner, 2026-11-24: "be smart enough to take into
	// account what's about to be available"). A player signed can't be
	// traded for 14 games, so through the preseason and the season's first
	// weeks most of the summer's signings are off the market - in the
	// owner's league 24 of the 100 best players, Tyus Jones (84) among them.
	// A team doesn't make a deal now when a clearly better one opens up for
	// it once they can be traded (laterGains): it waits unless what it gains
	// now is at least this share of the most it could gain then.
	waitForCoolOff: true,
	waitShare: 0.75,
};

// Whether a deal leaves the seller its share (marketSettings.sellerShare) of
// what it makes past what the buyer would gain anyway (buyerAlt, its next
// best: marketSettings.buyerAlternatives).
export const fairToSeller = (
	sellerGain: number,
	buyerGain: number,
	buyerAlt = 0,
) => {
	const over = buyerGain - Math.max(0, buyerAlt);
	return (
		!(over > marketSettings.shareAbove) ||
		sellerGain >= marketSettings.sellerShare * (sellerGain + over)
	);
};

// Whether a seller has what it asks (marketSettings.sellerAsks), by what each
// side is sure to gain and what the buyer would keep elsewhere.
export const sellerHasItsAsk = (
	sellerSure: number,
	buyerSure: number,
	buyerElsewhere = 0,
) => {
	const over = buyerSure - Math.max(0, buyerElsewhere);
	return (
		!(over > marketSettings.shareAbove) ||
		sellerSure >= marketSettings.sellerAsks * (sellerSure + over)
	);
};

// Where candidate sales fall away (for tests and the arena).
export const marketStats = {
	candidates: 0,
	noOffer: 0,
	sellerSaysNo: 0,
	// Deals no longer good for both by the time their turn came.
	changed: 0,
	illegal: 0,
	// Deals the seller turned down for its share (sellerShare).
	unfair: 0,
	// Deals a side's gain didn't clear its margin of error (margins).
	withinMargin: 0,
	// Deals a side passed up for a better one once the cool-off is over
	// (waitForCoolOff).
	waits: 0,
};

export type SmartDeal = {
	seller: number;
	buyer: number;
	out: Holdings;
	offer: Holdings;
	sellerGain: number;
	buyerGain: number;
	// The next best real offer's worth to the seller: what the winner's
	// offer is trimmed to beat, once it is to be made.
	bar: number;
	// What the buyer would gain from its best other deal open this moment
	// (withAlternatives), its seller taking no more than it must.
	buyerAlt?: number;
	// The same with that seller getting what it asks (marketSettings.
	// sellerAsks).
	buyerElsewhere?: number;
	// What each side can be sure of gaining from it as it would be made
	// (SmartView.sureWorthNow): which of its deals a team would rather have
	// (nextDeal).
	sellerSure?: number;
	buyerSure?: number;
};

const none: Holdings = { players: [], picks: [] };
const one = (x: Player | DraftPick): Holdings =>
	"pid" in x ? { players: [x], picks: [] } : { players: [], picks: [x] };
export const teamsOf = (
	a: number,
	b: number,
	giveA: Holdings,
	giveB: Holdings,
) =>
	[
		{
			tid: a,
			pids: giveA.players.map((p) => p.pid),
			dpids: giveA.picks.map((dp) => dp.dpid),
			pidsExcluded: [],
			dpidsExcluded: [],
		},
		{
			tid: b,
			pids: giveB.players.map((p) => p.pid),
			dpids: giveB.picks.map((dp) => dp.dpid),
			pidsExcluded: [],
			dpidsExcluded: [],
		},
	] as TradeTeams;

// The candidate sales at this moment: every CPU team's read of every
// tradable player on another (the scan), and each player some team would
// trade for - its use for him past his own team's - those their teams must
// move before the deadline first (plans.ts), those shopped last moment
// without a taker after the rest, then the most a deal could make.
export type Candidate = {
	seller: number;
	p: Player;
	// The keenest team's use for him past his own team's.
	surplus: number;
	// His team must move him before the deadline (plans.ts).
	mustMove: boolean;
	// The keenest team by its use alone.
	buyer: number;
	// Every other team's rough want for him, keenest first.
	bids: { k: number; bid: number }[];
	// Shopped last moment without a taker: behind the rest.
	rested: boolean;
};

// Each player's use to each other team, by the scan.
type Reads = Map<number, Map<number, number>>;

export const candidates = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	dealt: ReadonlySet<number>,
	// Players each team shopped last moment without a taker: behind the rest.
	rested: ReadonlyMap<number, ReadonlySet<number>> = new Map(),
	plans: ReadonlyMap<number, Plan> = new Map(),
	// Only these players shopped (laterGains: the ones in a cool-off).
	only?: (p: Player) => boolean,
	// Every team's rough read of every player, kept as it is made.
	reads: Reads = new Map(),
): Promise<Candidate[]> => {
	const buyers = [...cpu].filter((k) => !dealt.has(k));
	// The first look (marketSettings.firstLook): a player below a team's
	// tenth man by the game's own value, by more than `firstLookBelow`, is
	// read as worth nothing to it - he would not play.
	const rotation = new Map<number, number>();
	for (const k of buyers) {
		const values = view
			.heldNow(k)
			.players.map((x) => x.value)
			.sort((a, b) => b - a);
		rotation.set(
			k,
			marketSettings.firstLook && values.length >= 10
				? values[9]! - marketSettings.firstLookBelow
				: Number.NEGATIVE_INFINITY,
		);
	}
	const season = g.get("season");
	const restsNow = (p: Player) =>
		marketSettings.restExpiring ||
		g.get("phase") !== PHASE.REGULAR_SEASON ||
		contractOf(p).exp > season;
	const found: Candidate[] = [];
	for (const seller of cpu) {
		if (dealt.has(seller)) {
			continue;
		}
		await holdRoomForAdvance();
		const held = view.heldNow(seller);
		await ensureRetention(view.outlook, held.players, seller);
		for (const p of held.players) {
			if (!smartTradable(p) || (only && !only(p))) {
				continue;
			}
			// Read roughly - rosters not cut to the limit, a third of the work
			// (2026-11-14) - the salary rules left to the read net of salary
			// and the real offers.
			const read = (tid: number) =>
				marketSettings.roughRanking
					? view.roughUseOfNow(tid, one(p))
					: view.useOfNow(tid, one(p));
			const own = read(seller);
			const bids: { k: number; bid: number }[] = [];
			for (const k of buyers) {
				if (k !== seller) {
					if (p.value < rotation.get(k)!) {
						bids.push({ k, bid: 0 });
						continue;
					}
					await ensureRetention(view.outlook, [p], k);
					bids.push({ k, bid: read(k) });
				}
			}
			reads.set(p.pid, new Map(bids.map(({ k, bid }) => [k, bid])));
			bids.sort((a, b) => b.bid - a.bid || a.k - b.k);
			const top = bids[0];
			if (top && top.bid - own > marketSettings.minGain) {
				found.push({
					seller,
					p,
					surplus: top.bid - own,
					mustMove: mustMove(view, plans, p, seller),
					buyer: top.k,
					bids,
					rested: !!rested.get(seller)?.has(p.pid) && restsNow(p),
				});
			}
		}
	}
	return found.sort(
		(a, b) => inTurn(a, b) || b.surplus - a.surplus || a.p.pid - b.p.pid,
	);
};

// Those their teams must move first, those that rest last.
const inTurn = (a: Candidate, b: Candidate) =>
	Number(b.mustMove) - Number(a.mustMove) ||
	Number(a.rested) - Number(b.rested);

// What each team has to pay each other team with (purse.ts), as the league
// stands: its players it can trade and its nearest picks, each at what giving
// it up costs it and what it is worth to the other, by the scan's rough reads.
class Purses {
	private purses = new Map<string, Purse>();
	private view: SmartView;
	private reads: Reads;
	constructor(view: SmartView, reads: Reads) {
		this.view = view;
		this.reads = reads;
	}
	// What a player is worth to a team that would get him, as the scan read it.
	private worthTo(tid: number, p: Player) {
		return this.reads.get(p.pid)?.get(tid) ?? 0;
	}
	of(buyer: number, seller: number) {
		const key = `${buyer}:${seller}`;
		let purse = this.purses.get(key);
		if (!purse) {
			const h = this.view.heldNow(buyer);
			const pieces: Piece[] = [];
			for (const p of h.players) {
				if (smartTradable(p)) {
					pieces.push({
						cost: this.view.costNear(buyer, seller, p),
						worth: this.worthTo(seller, p),
					});
				}
			}
			for (const dp of nearestPicks(h.picks)) {
				pieces.push({
					cost: this.view.costNear(buyer, seller, dp),
					worth: this.view.worthNear(seller, buyer, dp),
				});
			}
			purse = new Purse(pieces);
			this.purses.set(key, purse);
		}
		return purse;
	}
	// A team's want for another's player: what it gains past the salary it
	// sends, and what it has to pay with.
	want(buyer: number, seller: number, p: Player, use: number) {
		const near = this.view.netNear(buyer, p, use);
		if (!near) {
			return undefined;
		}
		const purse = this.of(buyer, seller);
		// The players it sends for the salary count for something too - or
		// against, on a contract the seller would rather not have.
		let sent = 0;
		for (const x of near.sent) {
			sent += this.worthTo(seller, x);
		}
		return {
			tid: buyer,
			net: near.net,
			pays: (budget: number) => Math.min(budget, purse.pays(budget) + sent),
			costs: (price: number) => Math.max(price, purse.costs(price - sent)),
		};
	}
}

// What each player would really fetch from the other CPU teams as they stand
// (realPrices.ts): what each that wants him more than his own team does could
// pay his team for him.
const realPricesNow = (
	view: SmartView,
	cpu: ReadonlySet<number>,
	wanted: readonly Candidate[],
	purses: Purses,
) => {
	const bidsFor = new Map(wanted.map((c) => [c.p.pid, c.bids]));
	const listings: Listing[] = [];
	for (const seller of cpu) {
		const h = view.heldNow(seller);
		for (const p of h.players) {
			// (One who can't be traded now has no bids: in the look past the
			// cool-off he is priced by the league's, as before.)
			if (!smartTradable(p)) {
				continue;
			}
			const own = Math.max(0, view.costNear(seller, -1, p));
			const nets: Want[] = [];
			for (const { k, bid } of bidsFor.get(p.pid) ?? []) {
				if (bid <= own) {
					break;
				}
				const want = purses.want(k, seller, p, bid);
				if (want) {
					nets.push(want);
				}
			}
			listings.push({ pid: p.pid, own, nets });
		}
	}
	return new RealPrices(listings, marketSettings.sellerShare);
};

// The teams that could buy a candidate: each that would gain from him once it
// has sent back his salary (a contender's want for a big contract is what is
// left past the rotation players it sends: the Lakers', for Michael Porter
// Jr., 0.385 of a title to 0.11), with what it would have left having paid
// what his team needs for him (his use to it, and his price past that as far
// as it can still get it) - the one with the most left first.
const biddersFor = async (view: SmartView, c: Candidate, purses: Purses) => {
	await view.price(one(c.p), [c.seller]);
	const needs = -view.dealWorthNow(c.seller, -1, one(c.p), none);
	const bidders: Bidder[] = [];
	for (const { k, bid } of c.bids) {
		if (bid <= 0) {
			break;
		}
		const want = purses.want(k, c.seller, c.p, bid);
		if (want) {
			bidders.push({
				tid: k,
				want: want.net - needs,
				gain: want.net - want.costs(needs + marketSettings.minGain),
				most: want.pays(want.net),
			});
		}
	}
	bidders.sort((a, b) => b.gain - a.gain || a.tid - b.tid);
	return { bidders, needs };
};

// A team that could buy a player: what it would have left having paid what his
// team needs for him, what it gains past that, and about the most it could pay.
type Bidder = { tid: number; gain: number; want: number; most: number };

// A player on the block at a moment, and who has been asked about him.
type Shopped = {
	c: Candidate;
	bidders: Bidder[];
	needs: number;
	asked: Set<number>;
	open?: boolean;
	offers: {
		buyer: number;
		// What he goes for, and what his team adds to him (SmartView.sweetened).
		offer: Holdings;
		out: Holdings;
		worth: number;
		taken: boolean;
	}[];
};
// Of the teams not asked about him yet, the one that could pay the most for a
// player, if that beats a deal this good for his team (shopAround).
export const couldBeat = (
	of: { bidders: readonly Bidder[]; asked: ReadonlySet<number>; needs: number },
	gain: number,
	dealt: ReadonlySet<number>,
) => {
	let best: Bidder | undefined;
	for (const b of of.bidders) {
		if (
			!of.asked.has(b.tid) &&
			!dealt.has(b.tid) &&
			b.most - of.needs > gain &&
			(!best || b.most > best.most)
		) {
			best = b;
		}
	}
	return best?.tid;
};
// What came of an ask: the offer, if any, what it was worth to his team and what
// that says the team would pay for him (RealPrices.offered), and what his team
// needed for him then.
type Asked = {
	offer?: Holdings;
	out: Holdings;
	worth: number;
	pays: number;
	needs: number;
	// The race it was made in (SmartView.race).
	race: number;
};
// A team that wouldn't pay enough for a player is asked again in the same
// moment only once his team needs this much less for him.
const ASK_AGAIN = 0.01;

// One team to be asked for its offer for him: what it could gain, and where he
// comes among all it could go after.
type Ask = { of: Shopped; buyer: number; gain: number; turn: number };

// The scan's reads at this moment (dealsNow), for the look past the cool-off.
let readsNow: Reads = new Map();

// The plans read at this moment (dealsNow): a deal's margins by them.
let plansNow: ReadonlyMap<number, Plan> = new Map();

// A team's margin of error for a deal, by its plan (plans.ts marginShare).
const marginFor = (
	view: SmartView,
	tid: number,
	give: Holdings,
	get: Holdings,
) =>
	marketSettings.marginShare *
	view.marginNow(tid, give, get) *
	marginShare(view, plansNow, tid, give, get);

// The most looking at its roster again has made a deal better (settleDeal).
const SETTLE_WITHIN = 0.05;

// Whether a team's sure gain from a deal is past its margin of error - where it
// falls short, with the roster it would leave looked at again (settleDeal).
const sureOfDeal = (
	view: SmartView,
	tid: number,
	partner: number,
	give: Holdings,
	get: Holdings,
) => {
	const past = () =>
		view.sureWorthNow(tid, partner, give, get) -
		Math.max(marketSettings.minGain, marginFor(view, tid, give, get));
	const short = -past();
	if (short < 0) {
		return true;
	}
	if (short > SETTLE_WITHIN) {
		return false;
	}
	view.settleDeal(tid, give, get);
	return past() > 0;
};

// The market's test of a deal for a team, as each deal is made: its gain, and
// its sure gain past its margin of error by its plan (smartSettings.offerClears
// builds offers to it).
const testOfDeal =
	(view: SmartView): OfferClears =>
	(tid, worth, sure, margin, give, get) =>
		Math.min(
			worth - marketSettings.minGain,
			marketSettings.margins
				? sure -
						Math.max(
							marketSettings.minGain,
							marketSettings.marginShare *
								margin *
								marginShare(view, plansNow, tid, give, get),
						)
				: Number.POSITIVE_INFINITY,
		);

// The winning offer, trimmed to what it must be: the buyer takes back what it
// would miss most, one piece at a time, while the seller still gains by more
// than `bar` (the next best real offer, or nothing) and keeps its share of
// what the deal makes for both (marketSettings.sellerShare). A real offer is
// its buyer's best for the seller while it still gains - all it would pay;
// as at an auction the winner pays about what beats the next bidder
// (untrimmed, a contender gave two prospects and two firsts for a
// 31-year-old 60 and kept 0.0009 of a title for itself). Salaries must
// still work.
const trimmed = (
	view: SmartView,
	seller: number,
	buyer: number,
	out: Holdings,
	offer: Holdings,
	bar: number,
	// Their payrolls as the trade rules count them.
	payrolls: { seller: number; buyer: number },
	buyerAlt = 0,
	buyerElsewhere = 0,
) => {
	const salary = (h: Holdings) =>
		h.players.reduce((sum, p) => sum + contractOf(p).amount, 0);
	// Its own cost of each piece, dearest first - the same however much of
	// the offer is left, so worked out once.
	const costs = [...offer.players, ...offer.picks]
		.map((x) => ({
			x,
			cost: -view.dealWorthNow(buyer, seller, one(x), none),
		}))
		.sort((a, b) => b.cost - a.cost);
	let now = offer;
	for (;;) {
		if (now.players.length + now.picks.length <= 1) {
			return now;
		}
		let next: Holdings | undefined;
		for (const { x } of costs) {
			if (
				!now.players.includes(x as Player) &&
				!now.picks.includes(x as DraftPick)
			) {
				continue;
			}
			const without = {
				players: now.players.filter((p) => p !== x),
				picks: now.picks.filter((dp) => dp !== x),
			};
			// The salary rules first, then each side's worth: the cheapest
			// checks before the dearest, the deal the same either way.
			if (
				!salaryRulesAllow(
					buyer,
					payrolls.buyer,
					salary(out),
					salary(without),
				) ||
				!salaryRulesAllow(seller, payrolls.seller, salary(without), salary(out))
			) {
				continue;
			}
			const sellerGain = view.dealWorthNow(seller, buyer, out, without);
			const sellerSure = view.sureWorthNow(seller, buyer, out, without);
			if (
				!(sellerGain > bar) ||
				(marketSettings.margins &&
					!(
						sellerSure >
						Math.max(
							marketSettings.minGain,
							marginFor(view, seller, out, without),
						)
					))
			) {
				continue;
			}
			const buyerGain = view.dealWorthNow(buyer, seller, without, out);
			if (
				fairToSeller(sellerGain, buyerGain, buyerAlt) &&
				sellerHasItsAsk(
					sellerSure,
					view.sureWorthNow(buyer, seller, without, out),
					buyerElsewhere,
				)
			) {
				next = without;
				break;
			}
		}
		if (!next) {
			return now;
		}
		now = next;
	}
};

// Every deal the market has at this moment, best for the seller first (by
// its best real offer, before it is trimmed to beat the next): each
// candidate put to the best real offer from the keen CPU teams (layer 1:
// each its best for the seller while it still gains, legal under the trade
// rules - the market rule kept by construction), kept if the seller gains.
// What makes a deal can't be told from the candidates cheaply (2026-11-13:
// 28 deals among 374 candidates, spread from the 41st to the 313th), so all
// are asked, once a moment.
export const dealsNow = async (
	...args: Parameters<typeof openDeals>
): Promise<SmartDeal[]> => (await openDeals(...args)).deals;

const openDeals = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	rested: ReadonlyMap<number, ReadonlySet<number>> = new Map(),
	// Told which players were shopped.
	onShopped?: (shopped: readonly { seller: number; p: Player }[]) => void,
	only?: (p: Player) => boolean,
	// What came of each ask earlier in the moment (Asked).
	before: Map<string, Asked> = new Map(),
) => {
	await view.prime();
	const deals: SmartDeal[] = [];
	plansNow = plansOf(view, view.outlook.teams.keys());
	const reads: Reads = only ? new Map(readsNow) : new Map();
	const all = await timed("market: candidates", () =>
		candidates(view, cpu, new Set(), rested, plansNow, only, reads),
	);
	readsNow = reads;
	const purses = new Purses(view, reads);
	// (The look past the cool-off is at the same teams, so the same prices.)
	if (smartSettings.realPrices && !only) {
		view.realPrices = timedSync("market: prices", () =>
			realPricesNow(view, cpu, all, purses),
		);
	}
	// WHO ASKS WHOM: every buyer goes after what it would gain most from, all
	// buyers' first choices before any's second.
	const asks: Ask[] = [];
	const wanted: Shopped[] = [];
	for (const c of all) {
		const { bidders, needs } = await timed("market: bidders", () =>
			biddersFor(view, c, purses),
		);
		const shopped: Shopped = {
			c,
			bidders,
			needs,
			asked: new Set(),
			offers: [],
		};
		wanted.push(shopped);
		for (const { tid, gain } of bidders) {
			if (gain > marketSettings.askAbove) {
				asks.push({ of: shopped, buyer: tid, gain, turn: 0 });
			}
		}
	}
	const byBuyer = new Map<number, Ask[]>();
	for (const x of asks) {
		const own = byBuyer.get(x.buyer) ?? [];
		own.push(x);
		byBuyer.set(x.buyer, own);
	}
	for (const own of byBuyer.values()) {
		own.sort(
			(a, b) =>
				Number(a.of.c.rested) - Number(b.of.c.rested) ||
				b.gain - a.gain ||
				a.of.c.p.pid - b.of.c.p.pid,
		);
		for (const [turn, x] of own.entries()) {
			x.turn = turn;
		}
	}
	// One who must move is put to his keenest few whatever else they want.
	for (const x of asks) {
		if (
			x.of.c.mustMove &&
			x.of.bidders
				.slice(0, marketSettings.keenest)
				.some((b) => b.tid === x.buyer)
		) {
			x.turn = -1;
		}
	}
	asks.sort(
		(a, b) =>
			a.turn - b.turn ||
			b.gain - a.gain ||
			a.of.c.p.pid - b.of.c.p.pid ||
			a.buyer - b.buyer,
	);
	let asked = 0;
	const open = new Map<number, number>();
	const askedKey = (of: Shopped, buyer: number) =>
		`${of.c.p.pid}:${buyer}.${view.changesOf(buyer)}:${view.changesOf(of.c.seller)}`;
	const test = testOfDeal(view);
	const passes = (
		tid: number,
		partner: number,
		give: Holdings,
		get: Holdings,
	) =>
		test(
			tid,
			view.dealWorthNow(tid, partner, give, get),
			view.sureWorthNow(tid, partner, give, get),
			view.marginNow(tid, give, get),
			give,
			get,
		);
	const ask = async (of: Shopped, buyer: number) => {
		const { c } = of;
		// A moment can run for minutes on a phone: the room's busy mark
		// renewed as it goes, not only as it starts (a no-op while the mark
		// has more than half its time left).
		await holdRoomForAdvance();
		const out = one(c.p);
		if (of.asked.size === 0) {
			marketStats.candidates += 1;
			trace(
				{
					stage: "shopped",
					seller: c.seller,
					p: c.p,
					buyers: of.bidders.map((b) => b.tid),
					mustMove: c.mustMove,
				},
				view,
			);
		}
		of.asked.add(buyer);
		// Neither team has dealt since it was asked, and it would still make the
		// offer it made - or, without one, his team needs no less for him: the
		// answer stands.
		const key = askedKey(of, buyer);
		const had = before.get(key);
		let made: Asked;
		if (
			had &&
			(had.offer
				? had.race === view.race ||
					passes(buyer, c.seller, had.offer, had.out) > 0
				: of.needs > had.needs - ASK_AGAIN)
		) {
			made = had;
			view.realPrices?.offered(c.p.pid, buyer, had.pays);
		} else {
			asked += 1;
			made = {
				needs: of.needs,
				race: view.race,
				...(await timed("market: offers", () =>
					view.realOfferFrom(buyer, c.seller, out, test, test),
				)),
			};
			before.set(key, made);
		}
		if (made.offer) {
			of.offers.push({
				buyer,
				worth: made.worth,
				taken: false,
				offer: made.offer,
				out: made.out,
			});
		}
	};
	// His team's offers, its favorite first, each read again as the others'
	// come in (what he would fetch elsewhere goes by them): the ones it could
	// be sure enough of to take, then the most worth to it.
	const ranked = (of: Shopped) => {
		const { seller } = of.c;
		for (const x of of.offers) {
			x.worth = view.dealWorthNow(seller, x.buyer, x.out, x.offer);
			x.taken = passes(seller, x.buyer, x.out, x.offer) > 0;
		}
		return of.offers.sort(
			(a, b) =>
				Number(b.taken) - Number(a.taken) ||
				b.worth - a.worth ||
				a.buyer - b.buyer,
		);
	};
	for (const x of asks) {
		if (asked >= marketSettings.offerBudget) {
			break;
		}
		// A buyer with a few deals open to it has its pick.
		if (
			x.of.asked.has(x.buyer) ||
			(x.turn >= 0 && (open.get(x.buyer) ?? 0) >= marketSettings.openDeals)
		) {
			continue;
		}
		await ask(x.of, x.buyer);
		// Then the others who want him most, for as long as it takes to know what
		// he would really fetch: until he has two offers his team would take, or
		// the keenest few have had their say.
		for (const { tid, gain } of x.of.bidders) {
			if (
				x.of.asked.size >= marketSettings.keenest ||
				!(gain > marketSettings.askAbove)
			) {
				break;
			}
			if (!x.of.asked.has(tid)) {
				await ask(x.of, tid);
			}
		}
		const best = ranked(x.of)[0];
		if (best?.taken && !x.of.open) {
			x.of.open = true;
			open.set(best.buyer, (open.get(best.buyer) ?? 0) + 1);
		}
	}
	// A player's best offer as a deal, the next best the bar it has to beat.
	const dealOf = (of: Shopped): SmartDeal => {
		const [best, next] = of.offers;
		return {
			seller: of.c.seller,
			buyer: best!.buyer,
			out: best!.out,
			offer: best!.offer,
			sellerGain: best!.worth,
			buyerGain: Number.NaN,
			bar: Math.max(
				marketSettings.minGain,
				next?.worth ?? Number.NEGATIVE_INFINITY,
			),
		};
	};
	const shopped: Candidate[] = [];
	for (const of of wanted) {
		const { c, asked, bidders } = of;
		if (asked.size === 0) {
			continue;
		}
		shopped.push(c);
		const buyers = bidders.map((b) => b.tid);
		const [best] = ranked(of);
		if (!best) {
			marketStats.noOffer += 1;
			trace({ stage: "no offer", seller: c.seller, p: c.p, buyers }, view);
			continue;
		}
		if (!(best.worth > marketSettings.minGain)) {
			marketStats.sellerSaysNo += 1;
			trace(
				{
					stage: "seller says no",
					seller: c.seller,
					buyer: best.buyer,
					p: c.p,
					sellerGain: best.worth,
					offer: best.offer,
				},
				view,
			);
			continue;
		}
		deals.push(dealOf(of));
	}
	onShopped?.(shopped);
	return {
		deals: deals.sort((a, b) => b.sellerGain - a.sellerGain),
		// BEFORE A PLAYER GOES, his team asks everybody who could beat the deal it
		// is about to make, the one that could pay the most first, until nobody
		// left could: the best deal for him now, if it knows of more. Who asked
		// after him went by what each buyer would gain most from, so the team that
		// would pay the most for him may have spent its asks on stars it couldn't
		// afford: Brooklyn sold a 67 of 26 to Houston for a first and four
		// seconds, and Detroit, two firsts and a prospect ahead, was never asked
		// (the owner's league, 2026-12-29).
		shopAround: async (deal: SmartDeal, dealt: ReadonlySet<number>) => {
			const of = wanted.find((x) => x.c.p.pid === deal.out.players[0]?.pid);
			if (!of) {
				return undefined;
			}
			let beat = deal.sellerGain + marketSettings.minGain;
			for (let n = 0; n < marketSettings.askAround; n++) {
				const tid = couldBeat(of, beat, dealt);
				if (tid === undefined) {
					break;
				}
				await ask(of, tid);
				for (const x of ranked(of)) {
					if (x.taken) {
						beat = Math.max(beat, x.worth);
					}
				}
			}
			of.offers = of.offers.filter((x) => !dealt.has(x.buyer));
			return ranked(of)[0]?.taken ? dealOf(of) : undefined;
		},
	};
};

// A deal about to be made, its offer trimmed to what beats the next best
// (trimmed): only the few a moment makes are trimmed, not every deal found
// (82 one moment, 4 of them made).
export const trimDeal = async (view: SmartView, deal: SmartDeal) => {
	// Each side's chance of keeping what it gets, for its margin.
	await ensureRetention(view.outlook, deal.out.players, deal.buyer);
	await ensureRetention(view.outlook, deal.offer.players, deal.seller);
	const payrolls = {
		seller: await view.tradePayroll(deal.seller),
		buyer: await view.tradePayroll(deal.buyer),
	};
	return timedSync("market: trim", () =>
		trimmed(
			view,
			deal.seller,
			deal.buyer,
			deal.out,
			deal.offer,
			deal.bar,
			payrolls,
			deal.buyerAlt ?? 0,
			deal.buyerElsewhere ?? 0,
		),
	);
};

// Each deal's buyerAlt (marketSettings.buyerAlternatives): what its buyer
// would gain from its best deal of these with another seller, that seller
// taking what it must - as much as beats its next best offer, or keeping
// the player - and the buyer the rest of what that deal makes for both
// (sellerGain + buyerGain, about the same whatever the offer, as each side
// counts a piece at its price or more). Untouched without the setting.
export const withAlternatives = async (
	view: SmartView,
	deals: readonly SmartDeal[],
): Promise<SmartDeal[]> => {
	if (!marketSettings.buyerAlternatives) {
		return [...deals];
	}
	// One at a time: what a franchise is worth is worked out in order.
	const free: number[] = [];
	const kept: number[] = [];
	for (const d of deals) {
		free.push(
			d.sellerGain +
				(await view.dealWorth(d.buyer, d.seller, d.offer, d.out)) -
				Math.max(d.bar, marketSettings.minGain),
		);
		kept.push(
			(1 - marketSettings.sellerAsks) *
				((await view.sureWorth(d.seller, d.buyer, d.out, d.offer)) +
					(await view.sureWorth(d.buyer, d.seller, d.offer, d.out))),
		);
	}
	return deals.map((d, i) => {
		let alt = 0;
		let elsewhere = 0;
		for (const [j, other] of deals.entries()) {
			// Another seller's: a seller doesn't bid against itself.
			if (j !== i && other.buyer === d.buyer && other.seller !== d.seller) {
				alt = Math.max(alt, free[j]!);
				elsewhere = Math.max(elsewhere, kept[j]!);
			}
		}
		return { ...d, buyerAlt: alt, buyerElsewhere: elsewhere };
	});
};

// Watchers of the deals the market makes (tests, the arena).
// Called just before each is made, with the view it was judged on (so a
// watcher can read what each side reckoned every piece worth).
export const smartDealWatchers: ((deal: SmartDeal, view: SmartView) => void)[] =
	[];

// Where each player shopped got to in a moment and what stopped him (tests:
// a no-op with none watching).
export type MarketTrace = {
	stage:
		| "shopped"
		| "no offer"
		| "seller says no"
		| "open"
		| "dealt already"
		| "changed"
		| "within margin"
		| "unfair"
		| "illegal"
		| "waits"
		| "better offer"
		| "made";
	seller: number;
	buyer?: number;
	p: Player;
	buyers?: readonly number[];
	// Shopped: his team must move him before the deadline (plans.ts).
	mustMove?: boolean;
	why?: string;
	sellerGain?: number;
	buyerGain?: number;
	offer?: Holdings;
};
export const smartTraceWatchers: ((t: MarketTrace, view: SmartView) => void)[] =
	[];
// (Quiet while the market looks ahead: laterGains.)
let tracing = true;
const trace = (t: MarketTrace, view: SmartView) => {
	if (!tracing) {
		return;
	}
	// The moment's talks, for the rumor mill.
	noteTalk(t);
	for (const watch of smartTraceWatchers) {
		watch(t, view);
	}
};

// Watchers of every deal a moment finds, before any is made (tests).
export const smartMomentWatchers: ((
	deals: readonly SmartDeal[],
	view: SmartView,
) => Promise<void>)[] = [];

export const standing = (view: SmartView, tid: number) => {
	const o = view.outlook.teams.get(tid);
	return o
		? `${o.strength[0]! >= 0 ? "+" : ""}${o.strength[0]!.toFixed(1)} now, ${(100 * o.title[0]!).toFixed(1)}% title`
		: "";
};

// The players each team shopped at the last moment: without a taker, they
// rest the next. Kept with the league (gameAttributes.smartMarketRested),
// so a reload or the sim moving to a league mate's device rests the same.
const shoppedBefore = () =>
	new Map(
		(g.get("smartMarketRested") ?? []).map(
			([tid, pids]) => [tid, new Set(pids)] as const,
		),
	);

// Watchers of each look past the cool-off: the deals it found and the most
// each team could gain then (tests and probes).
export const smartLaterWatchers: ((
	ahead: readonly SmartDeal[],
	later: ReadonlyMap<number, number>,
	view: SmartView,
) => void)[] = [];

// THE COOL-OFF, LOOKED PAST (marketSettings.waitForCoolOff): the most each
// team could gain from a deal once the players in a cool-off now can be
// traded - each of them shopped as if he could be, the offers free to take
// them in too, the deals found but none made. Weighed only against deals
// open now. A team's deals for players it could trade now are open to it
// then as well, so these are the deals only waiting brings.
const laterGains = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	open: readonly SmartDeal[],
) => {
	const later = new Map<number, number>();
	if (!marketSettings.waitForCoolOff || open.length === 0) {
		return later;
	}
	const cooling = new Set<number>();
	for (const tid of cpu) {
		for (const p of view.heldNow(tid).players) {
			if (inCoolOff(p)) {
				cooling.add(p.pid);
			}
		}
	}
	if (cooling.size === 0) {
		return later;
	}
	const stats = { ...marketStats };
	const plans = plansNow;
	coolOff.lifted = true;
	tracing = false;
	try {
		const ahead = await timed("market: after the cool-off", () =>
			dealsNow(view, cpu, new Map(), undefined, (p) => cooling.has(p.pid)),
		);
		const add = (tid: number, gain: number) => {
			if (gain > (later.get(tid) ?? 0)) {
				later.set(tid, gain);
			}
		};
		for (const d of ahead) {
			add(d.seller, d.sellerGain);
			d.buyerGain = await view.dealWorth(d.buyer, d.seller, d.offer, d.out);
			add(d.buyer, d.buyerGain);
		}
		for (const watch of smartLaterWatchers) {
			watch(ahead, later, view);
		}
	} finally {
		coolOff.lifted = false;
		tracing = true;
		Object.assign(marketStats, stats);
		plansNow = plans;
	}
	return later;
};

// A market moment: its deals, best for the seller first, each team dealing
// at most once - each checked again as it stands just before it is made
// (the deals before it moved prices a little).
export const marketMoment = () => timed("market", marketMomentNow);

const marketMomentNow = async () => {
	beginTalks();
	try {
		const made = await marketMomentDeals();
		await tellRumors(made);
		return made;
	} finally {
		endTalks();
	}
};

// DRAFT NIGHT (owner, 2026-11-30: "only for deals involving picks in that
// draft. like each trade has to involve at least one pick in the draft"): a
// moment in the draft (Draft Trades on: as it opens, before each pick)
// makes only deals that move a piece of the draft - one of its picks still to
// be made, or a player taken with one tonight (his rights, as NBA teams trade
// them) - by shopping only those (draftNightDeals). Anything else waits for
// the summer's windows.
const ofTheDraft = (season: number) => (x: Player | DraftPick) =>
	"pid" in x
		? x.tid >= 0 && x.draft.year === season
		: x.season === season && x.pick > 0;
const draftNight = () =>
	g.get("phase") === PHASE.DRAFT ? g.get("season") : undefined;

const marketMomentDeals = async () => {
	// A moment can hold the worker for minutes: the room's busy mark renewed
	// first (sync/advanceLease.ts).
	await holdRoomForAdvance();
	const draft = draftNight();
	// In free agency, what each team's room still buys, as of today.
	await noteVanillaPool();
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	await timed("market: race", () => view.raceNow());
	const cpu = new Set(
		(await idb.cache.teams.getAll())
			.filter((t) => !t.disabled && !view.humans.has(t.tid))
			.map((t) => t.tid),
	);
	if (draft !== undefined) {
		return draftNightDeals(view, cpu, draft);
	}
	try {
		return await openMarketDeals(view, cpu);
	} finally {
		view.realPrices = undefined;
	}
};

const openMarketDeals = async (view: SmartView, cpu: ReadonlySet<number>) => {
	const made: SmartDeal[] = [];
	const rested = shoppedBefore();
	const shopped = new Map<number, Set<number>>();
	const before = new Map<string, Asked>();
	// (marketSettings.offseasonRounds; in season the next market is days away.)
	const rounds =
		g.get("phase") === PHASE.REGULAR_SEASON
			? 1
			: marketSettings.offseasonRounds;
	let later: Map<number, number> | undefined;
	for (let round = 0; round < rounds; round++) {
		const deals = await marketRound(view, cpu, {
			rested,
			shopped,
			before,
			later: async (open) =>
				(later ??=
					open.length > 0 ? await laterGains(view, cpu, open) : new Map()),
		});
		if (deals.length === 0) {
			break;
		}
		made.push(...deals);
	}
	// A player traded is gone from his team; the rest shopped rest a moment.
	await setGameAttributes({
		smartMarketRested: [...shopped].map(([tid, pids]) => [tid, [...pids]]),
	});
	return made;
};

// EACH TEAM TAKES THE BEST DEAL IT HAS OPEN, by what it can be sure of gaining:
// the next one made is the best open to both its teams, the one its buyer gains
// most from first (`queue` is in that order), and where every deal has a team
// that would rather make another, that one too. By the buyers' gain alone
// Milwaukee came first and got a young starter from Dallas for its next five
// firsts, while Dallas could have bought a star that did more for it (the
// owner's league, 2026-12-29).
export const nextDeal = (queue: readonly SmartDeal[]) => {
	const best = new Map<number, number>();
	const sides = (d: SmartDeal) =>
		[
			[d.seller, d.sellerSure ?? 0],
			[d.buyer, d.buyerSure ?? 0],
		] as const;
	for (const d of queue) {
		for (const [tid, sure] of sides(d)) {
			best.set(tid, Math.max(best.get(tid) ?? -Infinity, sure));
		}
	}
	return (
		queue.find((d) =>
			sides(d).every(([tid, sure]) => sure >= best.get(tid)!),
		) ?? queue[0]
	);
};

const marketRound = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	moment: {
		rested: ReadonlyMap<number, ReadonlySet<number>>;
		shopped: Map<number, Set<number>>;
		before: Map<string, Asked>;
		later: (open: readonly SmartDeal[]) => Promise<Map<number, number>>;
	},
) => {
	const dealt = new Set<number>();
	const made: SmartDeal[] = [];
	const { deals, shopAround } = await openDeals(
		view,
		cpu,
		moment.rested,
		(shopped) => {
			for (const c of shopped) {
				const set = moment.shopped.get(c.seller) ?? new Set();
				set.add(c.p.pid);
				moment.shopped.set(c.seller, set);
			}
		},
		undefined,
		moment.before,
	);
	const later = await moment.later(deals);
	const open = marketSettings.buyersChoose
		? await timed("market: alternatives", () => withAlternatives(view, deals))
		: deals;
	for (const watch of smartMomentWatchers) {
		await watch(open, view);
	}
	// Each deal as it would be made: trimmed, with what each side gains - by
	// what the buyer gains first (buyersChoose).
	const pricedAt = async (found: SmartDeal): Promise<SmartDeal> => {
		await holdRoomForAdvance();
		const { seller, buyer, out } = found;
		const offer = await trimDeal(view, found);
		return {
			...found,
			offer,
			sellerGain: await view.dealWorth(seller, buyer, out, offer),
			buyerGain: await view.dealWorth(buyer, seller, offer, out),
			...suresOf({ seller, buyer, out, offer }),
		};
	};
	const suresOf = ({
		seller,
		buyer,
		out,
		offer,
	}: Pick<SmartDeal, "seller" | "buyer" | "out" | "offer">) => ({
		sellerSure: view.sureWorthNow(seller, buyer, out, offer),
		buyerSure: view.sureWorthNow(buyer, seller, offer, out),
	});
	// Whether both sides would make it: no team holds out for one that its other
	// side, or it itself, would turn down.
	const stands = (d: SmartDeal) =>
		d.sellerGain > marketSettings.minGain &&
		d.buyerGain > marketSettings.minGain &&
		(!marketSettings.margins ||
			(sureOfDeal(view, d.seller, d.buyer, d.out, d.offer) &&
				sureOfDeal(view, d.buyer, d.seller, d.offer, d.out)));
	const inOrder = (a: SmartDeal, b: SmartDeal) =>
		b.buyerGain - a.buyerGain ||
		b.sellerGain - a.sellerGain ||
		a.seller - b.seller;
	let queue: SmartDeal[] = marketSettings.buyersChoose ? [] : [...deals];
	if (marketSettings.buyersChoose) {
		for (const found of open) {
			queue.push(await pricedAt(found));
		}
		queue.sort(inOrder);
	}
	const shoppedAround = new Set<SmartDeal>();
	const turn = () => {
		// Those of teams that have dealt, and any that don't stand, first: they
		// are only noted.
		let next = queue[0];
		if (marketSettings.buyersChoose) {
			next = queue.find(
				(d) => dealt.has(d.seller) || dealt.has(d.buyer) || !stands(d),
			);
			if (!next) {
				// By today's race, and the rosters as looked at again (sureOfDeal).
				for (const d of queue) {
					Object.assign(d, suresOf(d));
				}
				next = nextDeal(queue);
			}
		}
		queue = queue.filter((d) => d !== next);
		return next;
	};
	for (let found = turn(); found; found = turn()) {
		const at = {
			seller: found.seller,
			buyer: found.buyer,
			p: found.out.players[0]!,
			offer: found.offer,
		};
		if (dealt.has(found.seller) || dealt.has(found.buyer)) {
			trace({ stage: "dealt already", ...at }, view);
			continue;
		}
		if (!marketSettings.buyersChoose) {
			found.offer = await trimDeal(view, found);
		}
		const sellerGain = marketSettings.buyersChoose
			? found.sellerGain
			: await view.dealWorth(found.seller, found.buyer, found.out, found.offer);
		const buyerGain = marketSettings.buyersChoose
			? found.buyerGain
			: await view.dealWorth(found.buyer, found.seller, found.offer, found.out);
		if (
			!(sellerGain > marketSettings.minGain) ||
			!(buyerGain > marketSettings.minGain)
		) {
			marketStats.changed += 1;
			trace({ stage: "changed", ...at, sellerGain, buyerGain }, view);
			continue;
		}
		// Each side's gain past its margin of error counting no more of the
		// market's prices than it can be sure of getting (smartSettings.
		// premiumRealized).
		if (
			marketSettings.margins &&
			!(
				sureOfDeal(view, found.seller, found.buyer, found.out, found.offer) &&
				sureOfDeal(view, found.buyer, found.seller, found.offer, found.out)
			)
		) {
			marketStats.withinMargin += 1;
			trace(
				{
					stage: "within margin",
					...at,
					sellerGain,
					buyerGain,
					why: `seller sure ${view.sureWorthNow(found.seller, found.buyer, found.out, found.offer).toFixed(3)} margin ${marginFor(view, found.seller, found.out, found.offer).toFixed(3)}; buyer sure ${view.sureWorthNow(found.buyer, found.seller, found.offer, found.out).toFixed(3)} margin ${marginFor(view, found.buyer, found.offer, found.out).toFixed(3)}`,
				},
				view,
			);
			continue;
		}
		if (!fairToSeller(sellerGain, buyerGain, found.buyerAlt)) {
			marketStats.unfair += 1;
			trace(
				{
					stage: "unfair",
					...at,
					sellerGain,
					buyerGain,
					why: `buyer's next best ${(found.buyerAlt ?? 0).toFixed(3)}`,
				},
				view,
			);
			continue;
		}
		// A side with a clearly better deal open to it once the cool-off is
		// over waits for it.
		const waits = (tid: number, gain: number) =>
			gain < marketSettings.waitShare * (later.get(tid) ?? 0);
		if (waits(found.seller, sellerGain) || waits(found.buyer, buyerGain)) {
			marketStats.waits += 1;
			trace(
				{
					stage: "waits",
					...at,
					sellerGain,
					buyerGain,
					why: `after the cool-off: seller ${(later.get(found.seller) ?? 0).toFixed(3)}, buyer ${(later.get(found.buyer) ?? 0).toFixed(3)}`,
				},
				view,
			);
			continue;
		}
		const teams = teamsOf(found.seller, found.buyer, found.out, found.offer);
		if ((await summary(teams)).warning) {
			marketStats.illegal += 1;
			trace({ stage: "illegal", ...at, sellerGain, buyerGain }, view);
			continue;
		}
		if (marketSettings.buyersChoose && !shoppedAround.has(found)) {
			shoppedAround.add(found);
			const top = await timed("market: shopping around", () =>
				shopAround(found!, dealt),
			);
			const better =
				top &&
				(await pricedAt((await withAlternatives(view, [top, ...queue]))[0]!));
			if (
				better &&
				better.sellerSure! > found.sellerSure! + marketSettings.minGain
			) {
				trace(
					{
						stage: "better offer",
						...at,
						sellerGain,
						buyerGain,
						why: `buyer ${better.buyer}, seller sure ${better.sellerSure!.toFixed(3)}, not ${found.sellerSure!.toFixed(3)}`,
					},
					view,
				);
				// In its turn, and this one should it not be made.
				shoppedAround.add(better);
				queue.push(better, found);
				queue.sort(inOrder);
				continue;
			}
		}
		trace({ stage: "made", ...at, sellerGain, buyerGain }, view);
		const deal = { ...found, sellerGain, buyerGain };
		for (const watch of smartDealWatchers) {
			watch(deal, view);
		}
		await processTrade(
			teamsOf(deal.seller, deal.buyer, deal.out, deal.offer),
			undefined,
			{
				initiatorTid: deal.buyer,
				tiers: [standing(view, deal.seller), standing(view, deal.buyer)],
				dv:
					Math.round(Math.min(deal.sellerGain, deal.buyerGain) * 10_000) /
					10_000,
				motivation: "smart market",
			},
			await tradeReasons(view, deal.seller, deal.buyer, deal.out, deal.offer),
		);
		dealt.add(deal.seller);
		dealt.add(deal.buyer);
		made.push(deal);
		// The rest know who just got better.
		await timed("market: race", () => view.raceNow());
	}
	return made;
};

// The deadline's day a moment is for: the days left - or, on a calendar
// night that is two classic days (its league rules run twice), the day after
// the last moment's, so each of the deadline's last days meets once.
export const deadlineMomentDay = (
	daysLeft: number,
	lastMoment: string | undefined,
	prefix: string,
) => {
	const tag = `${prefix}deadline:`;
	const last = lastMoment?.startsWith(tag)
		? Number(lastMoment.slice(tag.length))
		: Number.NaN;
	return Number.isFinite(last) ? Math.max(daysLeft, last - 1) : daysLeft;
};

// The day of the week a date falls on, Sunday 0.
const weekday = (date: string) => new Date(`${date}T00:00:00Z`).getUTCDay();

// The meeting days' stretch a date is in: the last meeting day on or before
// it.
const meetingStretch = (date: string) => {
	let day = date;
	for (let i = 0; i < 7; i++) {
		if (marketSettings.calendarWeekdays.includes(weekday(day))) {
			return day;
		}
		day = addDays(day, -1);
	}
	return date;
};

// On the NBA calendar with the smart CPU on vanilla's rules, by its dates: as
// the sim goes into a meeting day (the next night with games is in a new
// stretch, so not as the season opens), and every night of the deadline's
// last days. Undefined: no meeting tonight.
export const calendarMomentKey = ({
	tonight,
	next,
	deadline,
}: {
	// The night just played.
	tonight: string | undefined;
	// The next night with games.
	next: string | undefined;
	// The trade deadline's date.
	deadline: string | undefined;
}) => {
	if (tonight === undefined || next === undefined) {
		return undefined;
	}
	if (
		deadline !== undefined &&
		next >= addDays(deadline, -marketSettings.calendarDeadlineDays)
	) {
		return `deadline:${next}`;
	}
	const stretch = meetingStretch(next);
	return stretch !== meetingStretch(tonight) ? `week:${stretch}` : undefined;
};

const calendarMomentNow = async () => {
	const rows = await idb.cache.schedule.getAll();
	const dates = (keep: (row: (typeof rows)[number]) => boolean) =>
		rows
			.filter((row) => row.date !== undefined && keep(row))
			.map((row) => row.date!)
			.sort();
	return calendarMomentKey({
		tonight: await lastNightPlayed(),
		next: dates((row) => row.homeTid >= 0 && row.awayTid >= 0)[0],
		deadline: dates((row) => isTradeDeadline(row.homeTid, row.awayTid))[0],
	});
};

// When the market meets: in season every few weeks (not as it opens) and
// each of the last days before the deadline, in free agency at each stage
// (or on a few of its days), and as each offseason window opens
// (smartTradeWindow). Each moment once, by the league's own record of the
// last (gameAttributes.smartMarketMoment).
export const smartTradeDay = async () => {
	if (!smartDecidesHere()) {
		return [];
	}
	const phase = g.get("phase");
	let key: string | undefined;
	if (
		phase === PHASE.REGULAR_SEASON &&
		smartVanillaOn() &&
		nbaCalendarLeague()
	) {
		key = await calendarMomentNow();
	} else if (phase === PHASE.REGULAR_SEASON) {
		// In classic days, on a calendar too (game/classicDaysLeft.ts).
		let daysLeft = Infinity;
		try {
			daysLeft = await classicDaysLeft("tradeDeadline");
		} catch {
			// No deadline left this season.
		}
		const games = await gamesPlayed();
		const every = Math.max(
			1,
			g.get("numActiveTeams") *
				(smartVanillaOn()
					? marketSettings.vanillaGamesBetween
					: marketSettings.gamesBetween),
		);
		const period = Math.floor(games / every);
		// Not as the season opens: the preseason's window has just met.
		key =
			daysLeft < marketSettings.deadlineDays
				? `deadline:${deadlineMomentDay(
						daysLeft,
						g.get("smartMarketMoment"),
						`${g.get("season")}:${phase}:`,
					)}`
				: period > 0
					? `games:${period}`
					: undefined;
	} else if (
		phase === PHASE.FREE_AGENCY &&
		marketSettings.freeAgencyDays.includes(g.get("daysLeft"))
	) {
		key = `fa:${g.get("daysLeft")}`;
	}
	if (key === undefined) {
		return [];
	}
	key = `${g.get("season")}:${phase}:${key}`;
	if (key === g.get("smartMarketMoment")) {
		return [];
	}
	await setGameAttributes({ smartMarketMoment: key });
	return marketMoment();
};

// The offseason phases the market meets as they open. Not the draft or
// right after it: in League 12 played on six seasons twice (2026-11-20) each
// made one or two deals in all, while each moment held the phase change for a
// minute - more on a phone - with the deals open then made a phase later.
// With Draft Trades on (smartCpuDraftTrades), the draft too, as it opens and
// before each pick (draftMoment).
const WINDOW_PHASES: readonly number[] = [
	PHASE.RESIGN_PLAYERS,
	PHASE.PRESEASON,
];

export const smartWindowPhase = () =>
	WINDOW_PHASES.includes(g.get("phase")) ||
	(g.get("phase") === PHASE.DRAFT && !!g.get("smartCpuDraftTrades"));

export const smartTradeWindow = async () => {
	if (!smartWindowPhase() || !smartDecidesHere()) {
		return [];
	}
	return marketMoment();
};

// A moment on demand (the Danger Zone's "Run it now"): as an offseason
// window opens, or in season up to the deadline - a last round of CPU deals
// on deadline day, after the humans' own (owner, 2026-11-27).
export const smartOnDemandPhase = () =>
	smartWindowPhase() || g.get("phase") === PHASE.REGULAR_SEASON;

export const smartTradeOnDemand = async () => {
	if (!smartOnDemandPhase() || !smartDecidesHere()) {
		return [];
	}
	return marketMoment();
};

// THE DRAFT, BETWEEN PICKS (owner, 2026-11-30: "realistic trades during
// draft"; "i want any of the 30 teams to do any kind of trades at every pick
// simmed. on flip from lotto to draft phase as well it should run"; "only for
// deals involving picks in that draft"). With Draft Trades on (a league
// setting under Smart CPU, smartCpuDraftTrades, off until he is confident in
// it), a market moment before each pick the sim makes, as well as as the
// draft opens (smartWindowPhase), that shops the draft's own pieces
// (draftNightDeals).
export const draftMoment = async () => {
	if (
		!g.get("smartCpuDraftTrades") ||
		g.get("phase") !== PHASE.DRAFT ||
		!smartDecidesHere()
	) {
		return [];
	}
	return marketMoment();
};

// Where the pick on the clock got to at a moment (tests and probes).
export type DraftLookTrace = {
	dp: DraftPick;
	stage: string;
	// The prospect each team reads the pick as (readTheClock).
	choices?: ReadonlyMap<number, Player>;
	own?: number;
	top?: { k: number; bid: number };
	buyers?: readonly number[];
	buyer?: number;
	sellerGain?: number;
	buyerGain?: number;
	offer?: Holdings;
	why?: string;
};
export const smartDraftLookWatchers: ((t: DraftLookTrace) => void)[] = [];
const lookTrace = (t: DraftLookTrace) => {
	for (const watch of smartDraftLookWatchers) {
		watch(t);
	}
};

// A piece of the draft (a pick, or a player taken with one tonight) shopped
// to the CPU teams: what its team needs for it, each team keener than that,
// and the best real offer of theirs. Each team's want as a deal counts it
// (dealWorthNow): its use, the price past that a pick carries to whoever
// holds it, and a first's buff - got as well as given. A player's bidders are
// read by their use alone at a moment (biddersFor: a player is bought at his
// use, smartSettings.boughtAtUse), but read so a pick's seller, who needs its
// price and the buff, never found a bidder: in the owner's 2025 draft
// Detroit's use for #2 was 0.80 of a title, Utah needed 0.85 (a price of 0.68
// and the buff), and Detroit's want counted whole was 0.93.
const shopPiece = async (
	view: SmartView,
	seller: number,
	out: Holdings,
	cpu: Iterable<number>,
) => {
	await ensureRetention(view.outlook, out.players, seller);
	await view.price(out, [seller]);
	const needs = -view.dealWorthNow(seller, -1, out, none);
	const bidders: { tid: number; want: number }[] = [];
	for (const k of cpu) {
		if (k !== seller) {
			await ensureRetention(view.outlook, out.players, k);
			const want = view.dealWorthNow(k, seller, none, out);
			if (want - needs > marketSettings.minGain) {
				bidders.push({ tid: k, want });
			}
		}
	}
	bidders.sort((a, b) => b.want - a.want || a.tid - b.tid);
	const real =
		bidders.length > 0
			? await view.bestRealOffer(
					seller,
					out,
					-1,
					new Set(),
					bidders,
					testOfDeal(view),
				)
			: undefined;
	return { needs, bidders, real };
};

const foundFrom = (
	seller: number,
	out: Holdings,
	real: { buyer: number; worth: number; offer: Holdings; second: number },
): SmartDeal => ({
	seller,
	buyer: real.buyer,
	out,
	offer: real.offer,
	sellerGain: real.worth,
	buyerGain: Number.NaN,
	bar: Math.max(marketSettings.minGain, real.second),
});

// A draft night deal found, made if it still stands once trimmed, under the
// market's tests: both sides past minGain and their margins of error, the
// seller its share, legal under the trade rules.
const closeDraftDeal = async (
	view: SmartView,
	found: SmartDeal,
	motivation: string,
	trace?: (t: {
		stage: string;
		buyer: number;
		sellerGain: number;
		buyerGain: number;
		offer: Holdings;
		why?: string;
	}) => void,
) => {
	const { seller, buyer, out } = found;
	const offer = await trimDeal(view, found);
	const sellerGain = await view.dealWorth(seller, buyer, out, offer);
	const buyerGain = await view.dealWorth(buyer, seller, offer, out);
	const at = { buyer, sellerGain, buyerGain, offer };
	if (
		!(sellerGain > marketSettings.minGain) ||
		!(buyerGain > marketSettings.minGain)
	) {
		trace?.({ ...at, stage: "changed" });
		return undefined;
	}
	if (
		marketSettings.margins &&
		!(
			sureOfDeal(view, seller, buyer, out, offer) &&
			sureOfDeal(view, buyer, seller, offer, out)
		)
	) {
		trace?.({
			...at,
			stage: "within margin",
			why: `seller sure ${view.sureWorthNow(seller, buyer, out, offer).toFixed(4)} margin ${marginFor(view, seller, out, offer).toFixed(4)}; buyer sure ${view.sureWorthNow(buyer, seller, offer, out).toFixed(4)} margin ${marginFor(view, buyer, offer, out).toFixed(4)}`,
		});
		return undefined;
	}
	if (!fairToSeller(sellerGain, buyerGain)) {
		trace?.({ ...at, stage: "unfair" });
		return undefined;
	}
	const teams = teamsOf(seller, buyer, out, offer);
	if ((await summary(teams)).warning) {
		trace?.({ ...at, stage: "illegal" });
		return undefined;
	}
	trace?.({ ...at, stage: "made" });
	const deal = { ...found, offer, sellerGain, buyerGain };
	for (const watch of smartDealWatchers) {
		watch(deal, view);
	}
	await processTrade(
		teams,
		undefined,
		{
			initiatorTid: buyer,
			tiers: [standing(view, seller), standing(view, buyer)],
			dv: Math.round(Math.min(sellerGain, buyerGain) * 10_000) / 10_000,
			motivation,
		},
		await tradeReasons(view, seller, buyer, out, offer),
	);
	return deal;
};

// A MOMENT ON DRAFT NIGHT: every piece of the draft a CPU team holds - its
// picks still to be made, the one on the clock among them, and the players it
// took tonight - shopped to the other CPU teams for any kind of offer (a later
// pick and more to trade up, a veteran for a team out of the race's pick,
// picks in later drafts to trade out), best for the seller first, each team
// dealing at most once. The pick on the clock is read by every team as the
// prospect it would take there (smartCpu/draft.ts readTheClock: every team
// reads the prospects exactly, and they differ by what each needs), the picks
// after it by the class board - so no team pays to move down to a pick it
// could have used its own on. Nothing scripted: a piece moves only when
// another team gains more from it than its owner does. Every deal moves a
// piece of the draft by how it is found, and only the draft's pieces are
// priced: a moment of the whole league's players, paid for with a piece of
// the draft, was nine seconds before each pick, and the owner's draft took 11
// minutes, not 2.3.
const draftNightDeals = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	season: number,
) => {
	await view.prime();
	const isPiece = ofTheDraft(season);
	const clock = (
		await idb.cache.draftPicks.indexGetAll("draftPicksBySeason", season)
	)
		.filter((dp) => dp.pick > 0)
		.sort((a, b) => a.round - b.round || a.pick - b.pick)[0];
	try {
		const choices =
			clock && cpu.has(clock.tid)
				? timedSync("market: clock read", () =>
						readTheClock(view, clock, [...cpu]),
					)
				: undefined;
		await view.prime();
		plansNow = plansOf(view, view.outlook.teams.keys());
		const found: {
			deal: SmartDeal;
			trace?: (t: Omit<DraftLookTrace, "dp">) => void;
		}[] = [];
		for (const seller of [...cpu].sort((a, b) => a - b)) {
			const h = view.heldNow(seller);
			const pieces: Holdings[] = [
				...h.picks
					.filter(isPiece)
					.map((dp): Holdings => ({ players: [], picks: [dp] })),
				...h.players.filter(isPiece).map((p) => one(p)),
			];
			for (const out of pieces) {
				await holdRoomForAdvance();
				const { needs, bidders, real } = await timed(
					"market: draft pieces",
					() => shopPiece(view, seller, out, cpu),
				);
				const onClock = clock && out.picks[0]?.dpid === clock.dpid;
				const top = bidders[0] && { k: bidders[0].tid, bid: bidders[0].want };
				const trace = onClock
					? (t: Omit<DraftLookTrace, "dp">) =>
							lookTrace({
								dp: clock,
								choices,
								own: needs,
								top,
								buyers: bidders.map((b) => b.tid),
								...t,
							})
					: undefined;
				if (real && real.worth > marketSettings.minGain) {
					found.push({ deal: foundFrom(seller, out, real), trace });
				} else {
					trace?.({
						stage: !top
							? "no keener team"
							: real
								? "seller says no"
								: "no offer",
						buyer: real?.buyer,
						sellerGain: real?.worth,
						offer: real?.offer,
					});
				}
			}
		}
		found.sort(
			(a, b) =>
				b.deal.sellerGain - a.deal.sellerGain || a.deal.seller - b.deal.seller,
		);
		const dealt = new Set<number>();
		const made: SmartDeal[] = [];
		for (const { deal: f, trace } of found) {
			if (dealt.has(f.seller) || dealt.has(f.buyer)) {
				trace?.({ stage: "dealt first", buyer: f.buyer, offer: f.offer });
				continue;
			}
			await holdRoomForAdvance();
			const deal = await closeDraftDeal(
				view,
				f,
				trace ? "on the clock" : "draft night",
				trace,
			);
			if (deal) {
				dealt.add(deal.seller);
				dealt.add(deal.buyer);
				made.push(deal);
			}
		}
		return made;
	} finally {
		const board = view.outlook.classBoard;
		if (board) {
			board.clock = undefined;
		}
	}
};
