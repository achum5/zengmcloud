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
import { withPiece } from "../../../common/tradeSides.ts";
import processTrade from "../trade/processTrade.ts";
import setGameAttributes from "../league/setGameAttributes.ts";
import summary from "../trade/summary.ts";
import { contractOf } from "../realisticFrontOffice/contractOf.ts";
import { currentOutlook, gamesPlayed } from "../realisticFrontOffice/market.ts";
import {
	classReadOf,
	ensureRetention,
} from "../realisticFrontOffice/outlook.ts";
import { timed, timedSync } from "./clock.ts";
import {
	coolOff,
	inCoolOff,
	salaryRulesAllow,
	smartTradable,
} from "./tradeRules.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { viewFor } from "./signing.ts";
import { noteVanillaPool } from "./vanilla.ts";
import {
	nearestPicks,
	smartSettings,
	type Holdings,
	type OfferClears,
	type Partner,
	type SmartView,
} from "./worth.ts";
import { marginShare, mustMove, plansOf, type Plan } from "./plans.ts";
import { pieceId, RealPrices, type Listing, type Want } from "./realPrices.ts";
import { Purse, type Piece } from "./purse.ts";
import { tradeReasons } from "./tradeReasons.ts";
import {
	sidesOf,
	thirdTeamDeals,
	thirdTeamSettings,
	type ThirdTeam,
	type Try,
} from "./thirdTeam.ts";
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
	// What was shopped, and all that goes with it (SmartView.sweetened).
	x: Player | DraftPick;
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
	// A third team in it (thirdTeam.ts).
	third?: ThirdTeam;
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

// A deal as a trade.
export const tradeOf = (deal: SmartDeal): TradeTeams => {
	const { seller, buyer, out, offer, third } = deal;
	if (!third) {
		return teamsOf(seller, buyer, out, offer);
	}
	const gives: [from: number, to: number, h: Holdings][] = [
		[seller, buyer, out],
		[buyer, seller, offer],
		[buyer, third.tid, third.gets],
		[third.tid, seller, third.gives],
	];
	let teams = [seller, buyer, third.tid].map((tid) => ({
		tid,
		pids: [],
		dpids: [],
		pidsExcluded: [],
		dpidsExcluded: [],
	})) as unknown as TradeTeams;
	for (const [from, to, { players, picks }] of gives) {
		for (const { pid } of players) {
			teams = withPiece(teams, from, to, "pids", pid);
		}
		for (const { dpid } of picks) {
			teams = withPiece(teams, from, to, "dpids", dpid);
		}
	}
	return teams;
};
const tidsOf = ({ seller, buyer, third }: SmartDeal) =>
	third ? [seller, buyer, third.tid] : [seller, buyer];

// The candidate sales at this moment: every CPU team's read of every
// tradable player on another (the scan), and each player some team would
// trade for - its use for him past his own team's - those their teams must
// move before the deadline first (plans.ts), those shopped last moment
// without a taker after the rest, then the most a deal could make. On draft
// night the same of the draft's own pieces, its picks among them (tonight).
export type Candidate = {
	seller: number;
	x: Player | DraftPick;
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

// Each player's use to each other team, by the scan (pieceId).
type Reads = Map<number, Map<number, number>>;

// THE FIRST LOOK (marketSettings.firstLook): a player below a team's tenth man
// by the game's own value, by more than `firstLookBelow`, is read as worth
// nothing to it - he would not play. The least it reads any further.
const firstLookOf = (view: SmartView, tid: number) => {
	const values = view
		.heldNow(tid)
		.players.map((x) => x.value)
		.sort((a, b) => b - a);
	return marketSettings.firstLook && values.length >= 10
		? values[9]! - marketSettings.firstLookBelow
		: Number.NEGATIVE_INFINITY;
};

export const candidates = async (
	view: SmartView,
	cpu: ReadonlySet<number>,
	dealt: ReadonlySet<number>,
	// Players each team shopped last moment without a taker: behind the rest.
	rested: ReadonlyMap<number, ReadonlySet<number>> = new Map(),
	plans: ReadonlyMap<number, Plan> = new Map(),
	// Only these shopped (laterGains: the players in a cool-off).
	only?: (x: Player | DraftPick) => boolean,
	// Every team's rough read of every player, kept as it is made.
	reads: Reads = new Map(),
): Promise<Candidate[]> => {
	const buyers = [...cpu].filter((k) => !dealt.has(k));
	const tonight = draftNight();
	// (One taken tonight is read in full, as the pick he was taken with is.)
	const rotation = new Map(
		buyers.map((k) => [
			k,
			tonight ? Number.NEGATIVE_INFINITY : firstLookOf(view, k),
		]),
	);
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
		const players = held.players.filter(smartTradable);
		const block = tonight
			? [...held.picks, ...players].filter(tonight)
			: players;
		for (const x of block) {
			if (only && !only(x)) {
				continue;
			}
			// Read roughly - rosters not cut to the limit, a third of the work
			// (2026-11-14) - the salary rules left to the read net of salary
			// and the real offers.
			const read = (tid: number) =>
				marketSettings.roughRanking
					? view.roughUseOfNow(tid, one(x))
					: view.useOfNow(tid, one(x));
			const own = read(seller);
			const bids: { k: number; bid: number }[] = [];
			for (const k of buyers) {
				if (k !== seller) {
					if ("pid" in x) {
						if (x.value < rotation.get(k)!) {
							bids.push({ k, bid: 0 });
							continue;
						}
						await ensureRetention(view.outlook, [x], k);
					}
					bids.push({ k, bid: read(k) });
				}
			}
			reads.set(pieceId(x), new Map(bids.map(({ k, bid }) => [k, bid])));
			bids.sort((a, b) => b.bid - a.bid || a.k - b.k);
			const top = bids[0];
			if (top && top.bid - own > marketSettings.minGain) {
				found.push({
					seller,
					x,
					surplus: top.bid - own,
					mustMove: "pid" in x && mustMove(view, plans, x, seller),
					buyer: top.k,
					bids,
					rested: "pid" in x && !!rested.get(seller)?.has(x.pid) && restsNow(x),
				});
			}
		}
	}
	return found.sort(
		(a, b) =>
			inTurn(a, b) || b.surplus - a.surplus || pieceId(a.x) - pieceId(b.x),
	);
};

// Those their teams must move first, those that rest last.
const inTurn = (a: Candidate, b: Candidate) =>
	Number(b.mustMove) - Number(a.mustMove) ||
	Number(a.rested) - Number(b.rested);

// What each team has to pay each other team with (purse.ts), as the league
// stands: its players it can trade and its nearest picks, each at what giving
// it up costs it and what it is worth to the other, by the scan's rough reads.
// Each kept while neither team has changed, nor the race.
export class Purses {
	private purses = new Map<string, { purse: Purse; at: string }>();
	private view: SmartView;
	// The scan's.
	reads: Reads = new Map();
	constructor(view: SmartView) {
		this.view = view;
	}
	private standsAt(tid: number) {
		return `${this.view.race}:${this.view.changesOf(tid)}`;
	}
	// What a player is worth to a team that would get him, as the scan read it;
	// one it left out (draft night's scans the draft's own pieces only), read
	// now.
	private worthTo(tid: number, p: Player) {
		const read = this.reads.get(p.pid)?.get(tid);
		if (read !== undefined) {
			return read;
		}
		if (!smartTradable(p)) {
			return 0;
		}
		const at = this.standsAt(tid);
		let own = this.owns.get(tid);
		if (own?.at !== at) {
			own = { at, least: firstLookOf(this.view, tid), worths: new Map() };
			this.owns.set(tid, own);
		}
		return own!.worths.getOrInsertComputed(p.pid, () =>
			p.value < own!.least ? 0 : this.view.roughUseOfNow(tid, one(p)),
		);
	}
	// What a piece does for the team that has it and for one that gets it, about
	// (SmartView.partsNear).
	partsNear(from: number, to: number, x: Player | DraftPick) {
		return this.view.partsNear(
			from,
			to,
			x,
			"pid" in x && this.worthTo(to, x) > 0,
		);
	}
	private owns = new Map<
		number,
		{ at: string; least: number; worths: Map<number, number> }
	>();
	// What a team has to pay another for a player with, or for a pick: what is
	// still to come of the picks it pays for a pick with counts no more to it
	// than to the other, as the deal leaves neither with fewer (comingCounts).
	of(buyer: number, seller: number, forPick: boolean) {
		const key = `${buyer}:${seller}${forPick ? ":pick" : ""}`;
		const at = `${this.standsAt(buyer)}:${this.standsAt(seller)}`;
		const had = this.purses.get(key);
		let purse = had?.at === at ? had.purse : undefined;
		if (!purse) {
			const h = this.view.heldNow(buyer);
			const pieces: Piece[] = [];
			for (const p of h.players) {
				// (A pick has no salary to send for his.)
				if (
					smartTradable(p) &&
					(!forPick || this.view.salariesWork(seller, none, one(p)))
				) {
					pieces.push({
						cost: this.view.costNear(buyer, seller, p),
						worth: this.worthTo(seller, p),
					});
				}
			}
			for (const dp of nearestPicks(h.picks)) {
				pieces.push({
					cost: this.view.costNear(
						buyer,
						seller,
						dp,
						forPick ? smartSettings.upsideGot : smartSettings.upsideKept,
					),
					worth: this.view.worthNear(seller, buyer, dp),
				});
			}
			purse = new Purse(pieces);
			this.purses.set(key, { purse, at });
		}
		return purse;
	}
	// A team's want for another's player or pick: what it gains past the salary
	// it sends, and what it has to pay with. What is still to come of a pick is
	// worth as much to both, on top of what each would do with it (`use`), and
	// no part of its price.
	want(buyer: number, seller: number, x: Player | DraftPick, use: number) {
		const near = this.view.netNear(buyer, x, use);
		if (!near) {
			return undefined;
		}
		const isPick = !("pid" in x);
		const purse = this.of(buyer, seller, isPick);
		const comes = isPick
			? smartSettings.upsideGot * this.view.upsideOf(x, buyer, seller)
			: 0;
		// The players it sends for the salary count for something too - or
		// against, on a contract the seller would rather not have.
		let sent = 0;
		for (const x of near.sent) {
			sent += this.worthTo(seller, x);
		}
		return {
			tid: buyer,
			net: near.net + comes,
			pays: (budget: number) =>
				Math.min(budget, purse.pays(budget) + sent) - comes,
			costs: (price: number) =>
				Math.max(price + comes, purse.costs(price + comes - sent)),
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
	const bidsFor = new Map(wanted.map((c) => [pieceId(c.x), c.bids]));
	const listings: Listing[] = [];
	const tonight = draftNight();
	for (const seller of cpu) {
		const h = view.heldNow(seller);
		// (One who can't be traded now has no bids: in the look past the
		// cool-off he is priced by the league's, as before. So are players on
		// draft night, when only the draft's pieces are for sale.)
		const listed = tonight
			? [...h.picks, ...h.players].filter(tonight)
			: h.players;
		for (const x of listed) {
			if ("pid" in x && !smartTradable(x)) {
				continue;
			}
			const own = Math.max(
				0,
				"pid" in x
					? view.costNear(seller, -1, x)
					: view.roughUseOfNow(seller, one(x)),
			);
			const nets: Want[] = [];
			for (const { k, bid } of bidsFor.get(pieceId(x)) ?? []) {
				if (bid <= own) {
					break;
				}
				const want = purses.want(k, seller, x, bid);
				if (want) {
					nets.push(want);
				}
			}
			listings.push({ id: pieceId(x), own, nets });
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
	await view.price(one(c.x), [c.seller]);
	const needs = view.needsNow(c.seller, -1, one(c.x));
	const bidders: Bidder[] = [];
	for (const { k, bid } of c.bids) {
		if (bid <= 0) {
			break;
		}
		const want = purses.want(k, c.seller, c.x, bid);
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
	// What each team asked would pay with, whether or not it could make an offer
	// of it (thirdTeam.ts).
	tries: Omit<Try, "seller" | "x">[];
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
	// What the team would have paid with, offer or not, and the third teams there
	// was no deal with for it (Try.looked).
	tried?: Holdings;
	looked: Map<number, number>;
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
	partner: Partner,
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

// Each player of the teams that want a piece of the draft, by his chance of
// staying with the team that has it: he may be what they pay it with (Purses).
const stayingWith = async (view: SmartView, wanted: readonly Candidate[]) => {
	const seen = new Set<string>();
	for (const { seller, bids } of wanted) {
		for (const { k, bid } of bids) {
			if (bid <= 0) {
				break;
			}
			const pair = `${k}:${seller}`;
			if (!seen.has(pair)) {
				seen.add(pair);
				await ensureRetention(view.outlook, view.heldNow(k).players, seller);
			}
		}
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
	onShopped?: (
		shopped: readonly { seller: number; x: Player | DraftPick }[],
	) => void,
	only?: (x: Player | DraftPick) => boolean,
	// What came of each ask earlier in the moment (Asked).
	before: Map<string, Asked> = new Map(),
	// What the teams have to pay each other with, from earlier in the night.
	purses = new Purses(view),
) => {
	await view.prime();
	const deals: SmartDeal[] = [];
	plansNow = plansOf(view, view.outlook.teams.keys());
	const reads: Reads = only ? new Map(readsNow) : new Map();
	const all = await timed("market: candidates", () =>
		candidates(view, cpu, new Set(), rested, plansNow, only, reads),
	);
	readsNow = reads;
	purses.reads = reads;
	if (draftNight()) {
		await stayingWith(view, all);
	}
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
			tries: [],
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
				pieceId(a.of.c.x) - pieceId(b.of.c.x),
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
			pieceId(a.of.c.x) - pieceId(b.of.c.x) ||
			a.buyer - b.buyer,
	);
	let asked = 0;
	const open = new Map<number, number>();
	// (A pick of the draft is whoever the buyer would take with it.)
	const askedKey = ({ c: { x, seller } }: Shopped, buyer: number) =>
		`${pieceId(x)}:${buyer}.${view.changesOf(buyer)}:${view.changesOf(seller)}:${"pid" in x ? "" : (classReadOf(view.outlook, x, buyer)?.pid ?? "")}`;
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
		const out = one(c.x);
		if (of.asked.size === 0) {
			marketStats.candidates += 1;
			trace(
				{
					stage: "shopped",
					seller: c.seller,
					x: c.x,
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
			view.realPrices?.offered(pieceId(c.x), buyer, had.pays);
		} else {
			asked += 1;
			made = {
				needs: of.needs,
				race: view.race,
				looked: new Map(),
				...(await timed("market: offers", () =>
					view.realOfferFrom(buyer, c.seller, out, test, test),
				)),
			};
			before.set(key, made);
		}
		if (made.tried) {
			of.tries.push({
				buyer,
				offer: made.tried,
				out: made.out,
				looked: made.looked,
			});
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
			x: of.c.x,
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
			trace({ stage: "no offer", seller: c.seller, x: c.x, buyers }, view);
			continue;
		}
		if (!(best.worth > marketSettings.minGain)) {
			marketStats.sellerSaysNo += 1;
			trace(
				{
					stage: "seller says no",
					seller: c.seller,
					buyer: best.buyer,
					x: c.x,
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
		// What the teams asked would pay (thirdTeam.ts).
		tries: wanted.flatMap(({ c: { seller, x }, tries }) =>
			tries.map((of) => ({ ...of, seller, x })),
		),
		// BEFORE A PLAYER GOES, his team asks everybody who could beat the deal it
		// is about to make, the one that could pay the most first, until nobody
		// left could: the best deal for him now, if it knows of more. Who asked
		// after him went by what each buyer would gain most from, so the team that
		// would pay the most for him may have spent its asks on stars it couldn't
		// afford: Brooklyn sold a 67 of 26 to Houston for a first and four
		// seconds, and Detroit, two firsts and a prospect ahead, was never asked
		// (the owner's league, 2026-12-29).
		shopAround: async (deal: SmartDeal, dealt: ReadonlySet<number>) => {
			const of = wanted.find((x) => pieceId(x.c.x) === pieceId(deal.x));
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

// The same of a deal with a third team in it: what the buyer pays either of the
// others past what each has to get, the third team no more than gets it to come
// in, as with others to ask in its place.
const trimThird = async (
	view: SmartView,
	deal: SmartDeal,
): Promise<SmartDeal> => {
	const test = testOfDeal(view);
	const payrolls = new Map<number, number>();
	for (const { tid, get } of sidesOf(deal)) {
		await ensureRetention(view.outlook, get.players, tid);
		payrolls.set(tid, await view.tradePayroll(tid));
	}
	const salary = (h: Holdings) =>
		h.players.reduce((sum, p) => sum + contractOf(p).amount, 0);
	const allGood = (d: SmartDeal) => {
		const sides = sidesOf(d);
		if (!d.third!.gets.players.length && !d.third!.gets.picks.length) {
			return false;
		}
		if (
			!sides.every(({ tid, give, get }) =>
				salaryRulesAllow(tid, payrolls.get(tid)!, salary(get), salary(give)),
			)
		) {
			return false;
		}
		const read = [];
		for (const { tid, partner, give, get } of sides) {
			const gain = view.dealWorthNow(tid, partner, give, get);
			const sure = view.sureWorthNow(tid, partner, give, get);
			if (
				!(test(tid, gain, sure, view.marginNow(tid, give, get), give, get) > 0)
			) {
				return false;
			}
			read.push({ gain, sure });
		}
		const [seller, buyer] = read;
		return (
			fairToSeller(seller!.gain, buyer!.gain, d.buyerAlt) &&
			sellerHasItsAsk(seller!.sure, buyer!.sure, d.buyerElsewhere)
		);
	};
	const without = (h: Holdings, x: Player | DraftPick): Holdings => ({
		players: h.players.filter((p) => p !== x),
		picks: h.picks.filter((dp) => dp !== x),
	});
	const costs = [deal.offer, deal.third!.gets]
		.flatMap((h) => [...h.players, ...h.picks])
		.map((x) => ({
			x,
			cost: -view.dealWorthNow(deal.buyer, deal.seller, one(x), none),
		}))
		.sort((a, b) => b.cost - a.cost);
	let now = deal;
	for (const { x } of costs) {
		const next = {
			...now,
			offer: without(now.offer, x),
			third: { ...now.third!, gets: without(now.third!.gets, x) },
		};
		if (allGood(next)) {
			now = next;
		}
	}
	return now;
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
		const [s, b] = sidesOf(d);
		free.push(
			d.sellerGain +
				(await view.dealWorth(b.tid, b.partner, b.give, b.get)) -
				Math.max(d.bar, marketSettings.minGain),
		);
		kept.push(
			(1 - marketSettings.sellerAsks) *
				((await view.sureWorth(s.tid, s.partner, s.give, s.get)) +
					(await view.sureWorth(b.tid, b.partner, b.give, b.get))),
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
	x: Player | DraftPick;
	buyers?: readonly number[];
	// Shopped: his team must move him before the deadline (plans.ts).
	mustMove?: boolean;
	why?: string;
	sellerGain?: number;
	buyerGain?: number;
	offer?: Holdings;
	third?: ThirdTeam;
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
			dealsNow(
				view,
				cpu,
				new Map(),
				undefined,
				(x) => "pid" in x && cooling.has(x.pid),
			),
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
	// (Nobody is told of the talks between picks: the draft is the story.)
	if (!draftNight()) {
		beginTalks();
	}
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
// them) - by shopping only those. Anything else waits for the summer's windows.
// Those are shopped, priced and paid for as players are on any other day: a pick
// is whoever each team would take with it (classReadsOf), so a team trades up
// for a prospect it wants more than the next one does, or trades out for a
// veteran or picks further off, by what they do for it. Undefined with no draft
// under way.
const draftNight = () => {
	if (g.get("phase") !== PHASE.DRAFT) {
		return undefined;
	}
	const season = g.get("season");
	return (x: Player | DraftPick) =>
		"pid" in x
			? x.tid >= 0 && x.draft.year === season
			: x.season === season && x.pick > 0;
};

const marketMomentDeals = async () => {
	// A moment can hold the worker for minutes: the room's busy mark renewed
	// first (sync/advanceLease.ts).
	await holdRoomForAdvance();
	// In free agency, what each team's room still buys, as of today.
	await noteVanillaPool();
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	const tonight = draftNight();
	if (!tonight) {
		tonightSoFar = undefined;
	}
	await timed("market: race", () => view.raceNow());
	const cpu = new Set(
		(await idb.cache.teams.getAll())
			.filter((t) => !t.disabled && !view.humans.has(t.tid))
			.map((t) => t.tid),
	);
	try {
		return await (tonight
			? draftNightDeals(view, cpu)
			: openMarketDeals(view, cpu));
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

// What came of each ask so far tonight (Asked), and what the teams have to pay
// each other with: between two picks most teams stand as they did, and so do
// their answers.
let tonightSoFar:
	| { view: SmartView; before: Map<string, Asked>; purses: Purses }
	| undefined;

// A moment on draft night, once round: the next is before the next pick. No
// waiting for a cool-off to end, as the piece will be gone by then.
const draftNightDeals = (view: SmartView, cpu: ReadonlySet<number>) => {
	if (tonightSoFar?.view !== view) {
		tonightSoFar = { view, before: new Map(), purses: new Purses(view) };
	}
	return marketRound(view, cpu, {
		rested: new Map(),
		shopped: new Map(),
		...tonightSoFar,
		later: async () => new Map(),
	});
};

// EACH TEAM TAKES THE BEST DEAL IT HAS OPEN, by what it can be sure of gaining:
// the next one made is the best open to all its teams, the one its buyer gains
// most from first (`queue` is in that order), and where every deal has a team
// that would rather make another, that one too. By the buyers' gain alone
// Milwaukee came first and got a young starter from Dallas for its next five
// firsts, while Dallas could have bought a star that did more for it (the
// owner's league, 2026-12-29).
export const nextDeal = (queue: readonly SmartDeal[]) => {
	const best = new Map<number, number>();
	const sides = (d: SmartDeal) => [
		[d.seller, d.sellerSure ?? 0] as const,
		[d.buyer, d.buyerSure ?? 0] as const,
		...(d.third ? [[d.third.tid, d.third.sure ?? 0] as const] : []),
	];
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
		purses?: Purses;
		later: (open: readonly SmartDeal[]) => Promise<Map<number, number>>;
	},
) => {
	const dealt = new Set<number>();
	const made: SmartDeal[] = [];
	const purses = moment.purses ?? new Purses(view);
	const { deals, tries, shopAround } = await openDeals(
		view,
		cpu,
		moment.rested,
		(shopped) => {
			for (const { seller, x } of shopped) {
				if ("pid" in x) {
					const set = moment.shopped.get(seller) ?? new Set();
					set.add(x.pid);
					moment.shopped.set(seller, set);
				}
			}
		},
		undefined,
		moment.before,
		purses,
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
		const deal = found.third
			? await trimThird(view, found)
			: { ...found, offer: await trimDeal(view, found) };
		const gains: number[] = [];
		for (const { tid, partner, give, get } of sidesOf(deal)) {
			gains.push(await view.dealWorth(tid, partner, give, get));
		}
		return withSures({
			...deal,
			sellerGain: gains[0]!,
			buyerGain: gains[1]!,
			...(deal.third
				? { third: { ...deal.third, gain: gains[2]! } }
				: undefined),
		});
	};
	// What each side can be sure of gaining, by today's race.
	const withSures = (deal: SmartDeal): SmartDeal => {
		const [sellerSure, buyerSure, sure] = sidesOf(deal).map(
			({ tid, partner, give, get }) =>
				view.sureWorthNow(tid, partner, give, get),
		);
		return Object.assign(deal, {
			sellerSure,
			buyerSure,
			...(deal.third ? { third: { ...deal.third, sure } } : undefined),
		});
	};
	// Whether both sides would make it: no team holds out for one that its other
	// side, or it itself, would turn down.
	const gainsEnough = (d: SmartDeal) =>
		d.sellerGain > marketSettings.minGain &&
		d.buyerGain > marketSettings.minGain &&
		(!d.third || d.third.gain! > marketSettings.minGain);
	// Each side's gain past its margin of error counting no more of the
	// market's prices than it can be sure of getting (smartSettings.
	// premiumRealized).
	const sureOfAll = (d: SmartDeal) =>
		!marketSettings.margins ||
		sidesOf(d).every(({ tid, partner, give, get }) =>
			sureOfDeal(view, tid, partner, give, get),
		);
	const stands = (d: SmartDeal) => gainsEnough(d) && sureOfAll(d);
	const hasDealt = (d: SmartDeal) => tidsOf(d).some((tid) => dealt.has(tid));
	const inOrder = (a: SmartDeal, b: SmartDeal) =>
		b.buyerGain - a.buyerGain ||
		b.sellerGain - a.sellerGain ||
		a.seller - b.seller;
	let queue: SmartDeal[] = marketSettings.buyersChoose ? [] : [...deals];
	if (marketSettings.buyersChoose) {
		for (const found of open) {
			queue.push(await pricedAt(found));
		}
		// What no two can make, with a third team. (Not between two picks of the
		// draft: over a whole one it found nothing, in two thirds more time.)
		if (thirdTeamSettings.on && !draftNight()) {
			const sold = new Set(queue.filter(stands).map((d) => pieceId(d.x)));
			const found = await timed("market: third team", () =>
				thirdTeamDeals({
					view,
					cpu,
					tries: tries.filter((of) => !sold.has(pieceId(of.x))),
					purses,
					test: testOfDeal(view),
					least: marketSettings.minGain,
				}),
			);
			for (const d of found) {
				const deal: SmartDeal = {
					...d,
					sellerGain: Number.NaN,
					buyerGain: Number.NaN,
					bar: marketSettings.minGain,
				};
				queue.push(
					await pricedAt((await withAlternatives(view, [deal, ...deals]))[0]!),
				);
			}
		}
		queue.sort(inOrder);
	}
	const shoppedAround = new Set<SmartDeal>();
	const turn = () => {
		// Those of teams that have dealt, and any that don't stand, first: they
		// are only noted.
		let next = queue[0];
		if (marketSettings.buyersChoose) {
			next = queue.find((d) => hasDealt(d) || !stands(d));
			if (!next) {
				// By today's race, and the rosters as looked at again (sureOfDeal).
				for (const d of queue) {
					withSures(d);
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
			x: found.x,
			offer: found.offer,
			third: found.third,
		};
		if (hasDealt(found)) {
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
		if (!gainsEnough({ ...found, sellerGain, buyerGain })) {
			marketStats.changed += 1;
			trace({ stage: "changed", ...at, sellerGain, buyerGain }, view);
			continue;
		}
		if (!sureOfAll(found)) {
			marketStats.withinMargin += 1;
			trace(
				{
					stage: "within margin",
					...at,
					sellerGain,
					buyerGain,
					why: sidesOf(found)
						.map(
							({ tid, partner, give, get }, i) =>
								`${["seller", "buyer", "third"][i]} sure ${view.sureWorthNow(tid, partner, give, get).toFixed(3)} margin ${marginFor(view, tid, give, get).toFixed(3)}`,
						)
						.join("; "),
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
		if (
			waits(found.seller, sellerGain) ||
			waits(found.buyer, buyerGain) ||
			(found.third && waits(found.third.tid, found.third.gain!))
		) {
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
		const teams = tradeOf(found);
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
			teams,
			undefined,
			{
				initiatorTid: deal.buyer,
				tiers: tidsOf(deal).map((tid) => standing(view, tid)),
				dv:
					Math.round(
						Math.min(
							deal.sellerGain,
							deal.buyerGain,
							deal.third?.gain ?? Infinity,
						) * 10_000,
					) / 10_000,
				motivation: "smart market",
			},
			await tradeReasons(view, sidesOf(deal)),
		);
		for (const tid of tidsOf(deal)) {
			dealt.add(tid);
		}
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
// (draftNight).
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
