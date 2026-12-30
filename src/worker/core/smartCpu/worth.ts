import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { DraftPick, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { contractOf, draftedAs } from "../realisticFrontOffice/contractOf.ts";
import summary from "../trade/summary.ts";
import { lap, mark, valueCount } from "./clock.ts";
import type { SearchStep } from "../../util/searchProgress.ts";
import type { RealPrices } from "./realPrices.ts";
import { smartTradable, salaryRulesAllow } from "./tradeRules.ts";
import { marginOf, tradedAwayOf } from "../realisticFrontOffice/market.ts";
import { SMART_ON_COURT_ERROR } from "../realisticFrontOffice/margin.ts";
import {
	moodShiftFromTrading,
	type TradedAway,
} from "../realisticFrontOffice/tradePenalty.ts";
import getPayroll from "../team/getPayroll.ts";
import getRookieContractLength from "../draft/getRookieContractLength.ts";
import { pickSalaries } from "../realisticFrontOffice/payroll.ts";
import {
	classReadsOf,
	isClassPick,
	curveAt,
	curvesFor,
	ensureRetention,
	expectedPlace,
	finishWeights,
	franchiseValue,
	PATIENCE,
	retentionKey,
	seasonWorths,
	teamStrengths,
	type ClassBoard,
	type LeagueOutlook,
	type PickLike,
	type LetGoDecisions,
	type WantedFor,
} from "../realisticFrontOffice/outlook.ts";

// What a team holds, and its key (keyOf).
type Own = { sig: string; h: Holdings };

// THE SMART CPU'S WORTH (docs/smart-cpu.md, "The goal, worked out").
//
// A team's goal is titles: its franchise value, the outlook's discounted
// title chances over the next ten seasons (realisticFrontOffice/outlook.ts),
// for what it holds. What a deal does to that is the deal's use to it.
//
// But a team doesn't give anything away for less than the market would pay
// for it, and doesn't count what it gets at less than the market would pay
// it back: each side of a deal is worth to the team the more of its use and
// its market price. A piece's price is the second-highest use for it of all
// the league's teams, by their own goals: what an auction would bring; a
// package's, what its pieces fetch apart (SmartView.priceNow).
//
// And a team takes an offer only if no team keen on what it gives would
// really give more (owner, 2026-11-13: "the cpu would not be willing to send
// me good player if another good team would give up more than i'm currently
// offering"): bestRealOffer.

export type Holdings = { players: Player[]; picks: DraftPick[] };

export type Assets = { pids: number[]; dpids: number[] };

export const smartSettings = {
	// Six: for the league's best players four pieces seldom paid - in
	// random-players leagues the best real offer for a top-30 player came to
	// a median 69% of his price, 99 of 227 turned down at four pieces. With
	// value for value and what it gets priced as the team will stand
	// (2026-11-20), two leagues played four seasons moved 12 top-30 players at
	// six, 6 at four, 5 before; firsts paid for players 27 or older rated
	// under 60, 13, 21 and 27. A market moment takes 40% longer (48 s to 67 s
	// on a desktop).
	//
	// Eight, and all its firsts (2026-12-28): at six, the seller of a star got
	// what fit, not what the buyer would pay. On one day of the owner's league
	// Orlando was sure of 0.01 of a title for Tyus Jones (82) and Indiana of
	// 0.23, a first it had still at home; at eight, 0.05 and 0.11.
	offerSize: 8,
	// A buyer's nearest picks considered for an offer.
	offerPicks: 14,
	// Players of a buyer's considered for an offer, best first.
	offerCandidates: 8,
	// Players past offerSize a buyer may add to match salaries.
	fillers: 2,
	// Which: of the ways a buyer could make the salaries work, the one that
	// leaves it best off (SmartView.fillSalary) - not only its players it
	// would miss least, first.
	fillByDollar: true,
	// A roster over the limit cuts one of its lowest-valued players it would
	// owe least after the season (cheapestToCut), the one whose release costs
	// it least.
	// Two: each tried costs a franchise value, on every roster over the limit
	// (in the preseason, nearly every deal's), and the two lowest valued
	// hold the cut nearly always (try 1 cut the lowest outright).
	cutCandidates: 2,
	// Whom a team lets go of a player it would bring in, decided once on what
	// it holds with him (SmartView.withIncoming) - not afresh on every roster.
	decideOnce: true,
	// What a team counts (titles) for each player it trades away within a
	// year of trading for him, and each it buys back within a year of trading
	// him away: a cost, not a lock (owner's call). Without, 77 players were
	// traded again within a year and Devin Booker played for four teams in one
	// season (the owner's league). At 0.005, contenders still flipped a
	// player within weeks for a gain the size of the model's noise - Walker
	// Kessler went through GSW twice in a season - and half the flips gained
	// the flipping side under 0.009.
	flipCost: 0.01,
	// And for a flip right after the trade, this many times more again, down
	// to none flipRecentSeasons on. At the flat cost alone, contenders on
	// vanilla's rules still passed players straight along all season - in a
	// third of the deals in a busy season the team gave up a player it had got
	// that season, Kendall Brown was traded four times in one, and the side
	// that flipped gained a median 2.4% of a title by it (the owner's league,
	// 2026-11-17). Still a cost, not a lock.
	flipRecent: 5,
	flipRecentSeasons: 0.5,
	// A pick worth at least what the market would pay for the prospect it is
	// expected to land, on the rookie deal of his slot, off its draft's own
	// class (the next draft's for drafts whose class isn't out). Priced by
	// what a typical pick becomes, the 2033 firsts fetched 2-11% of a title
	// while the 2032 first-rounders they became fetched 10-63%: humans could
	// buy CPU picks for little and sell the rookies back dear, and contenders
	// gave firsts away for bench players (the owner's league).
	// On, the owner's league's next-draft firsts (2025) fetched 23-26% of a
	// title where a top-three pick was expected and 2-4% late, against 19-27%
	// and about 4% for the previous draft's rookies at those places (off:
	// 7% and 1-1.6%), and teams traded 8 firsts a season, not 21.
	picksAsRookies: true,
	// A pick in a draft past the next is priced by the next draft's class,
	// discounted a season for each draft between, never by its own class:
	// prospects years from their draft can't be judged, and in a real-players
	// league the classes for every draft to come are in the file. Priced by
	// their own classes, undiscounted, picks in later drafts fetched several
	// times what any team bid for them and more than the next draft's: in
	// League 10 (2019) MIL's 2021 first 0.71 of a title against bids of
	// 0.08, its 2019 first 0.13; a 2021 second 0.25 against 0.01. Teams out
	// of the race took them for young players as if they were worth that.
	laterPicksByNextClass: true,
	// What a team gets from another team in a trade counts at its own use for
	// the players, and above it only for the picks (their floor stands in for
	// title chances past the outlook's seasons); what it gives still counts
	// at least at its market price. A price is the league's second-highest
	// use - what a team would gain, not what it can pay. The market's best
	// real offers come to a quarter to three fifths of it (League 10, 2019).
	// Counting players got at it, teams out of the race traded on the gap
	// alone: in every deal of a League 7 season and of offseasons in Leagues 8
	// and 10, the seller's own goal moved -0.02 to +0.02 of a title and the
	// rest of its gain was the price of what it got (docs/smart-cpu.md).
	boughtAtUse: true,
	// VALUE FOR VALUE: and the players it gets count at their price as far as
	// that makes up for the price of what it gives - never past it, so no
	// deal is made on the gap between players' prices and their use alone.
	// At their use only, a team out of the race could sell its star only for
	// picks: in random-players leagues every best real offer for a top-30
	// player was worth -0.1 to -1.5 of a title to his team - Washington's 23-
	// year-old 68 (0.16 of use to it, a price of 0.82) for two young players
	// and two firsts priced 0.71 together (0.38 of use to it, its own goal up
	// 0.05) was -0.57, the players' price counted at nothing - while the buyer
	// would have gained 1.5 (2026-11-20).
	valueForValue: true,
	// What a team gets priced past its use to the team as it will stand once
	// it has given what it gives - in its place, not beside it. Beside it, a
	// package that replaced a star read as of more use to the seller than it
	// would be, and so its price past that as less.
	gotAsItWillStand: true,
	// THE OFFER A BUYER WOULD MAKE, in the market: one that clears the
	// market's test for it - its margin of error - cut back to that from the
	// most it would give, and built salary first too where salary must go
	// back (SmartView.clearingOffer). Built to its break-even by its use
	// alone, the seller's favourites first, a contender's offer for a star
	// was its own core player for him, or the most it could give, and died
	// at its margin: in the owner's League 27 Brooklyn (14-35) never sold
	// Michael Porter Jr. (29, 63, $40.8M, his deal ending, under 1% to
	// re-sign) - worth 0.38 of a title to the Lakers and to Oklahoma City,
	// none to Brooklyn - as the Lakers, San Antonio and New York offered
	// nothing they would take, Oklahoma City Jalen Williams (64, $41.5M) and
	// picks for a gain of 0.0003 against a margin of 0.16 (2026-11-21).
	offerClears: true,
	// What a deal gains a team in the market's prices - what it gets past
	// its use to it, past what it gives - counts toward the deal clearing its
	// margin of error only at this share (SmartView.sureWorthNow); a price
	// given up counts in full. A price is what the keenest teams would gain,
	// and the market's best real offers come to a quarter to three fifths of
	// it (League 10). Counted whole, teams out of the race sold the young
	// players they had for picks years away from the favourites, their own
	// goal falling - in a League 12 run from the 2018 draft Golden State gave
	// Cedi Osman (23, 56/65) for Dallas's 2022 first (-0.014 by its goal, the
	// pick 0.175 in price against 0.010 of use), Milwaukee Tyler Dorsey (23,
	// 54/62) for four scrubs and Dallas's 2023 picks (-0.118), Cleveland
	// Patrick McCaw for John Henson and a 2022 first (-0.037) - and took
	// players they had no use for with a second thrown in.
	// A team drafts by the same sure worth: the prospect's use to it, and his
	// price past that at this share. Priced whole, every team drafted by what
	// contenders - the keenest teams, whose gain sets a price - want: players
	// ready now, older and with less upside (League 12: Abrines, 23, 34th on
	// the board, at #7; Huerter, 16th, at #4); by its use alone a bad team
	// passed on the draft's best prospect when he would likely not re-sign
	// with it, as if it could not trade him.
	premiumRealized: 0.25,
	// TITLE CHANCES TRADED FOR BUILDING. The seasons a team is building
	// toward (outlook.ts buildToward) count its strength years out as if it
	// will be in the race by then, and a deal that gives up title chances as
	// they stand for those is sure only as far as this share of what it
	// builds makes them good. Taken at its word, Portland, third in the
	// league's title odds (6.7% this season, 20% over the seasons ahead),
	// gave Franz Wagner (27, 78, signed for two more) for a 66, a 60 and a
	// 55, its odds 14% after it, as the better team for it (owner's league,
	// 2026-12-28).
	builtRealized: 0.25,
	// A FIRST COUNTS FOR MORE than its price, to every team trading one -
	// given or got (SmartView.dealPartsNow). Picks are priced by what they
	// become and players by what they add to a team's title chances, and by
	// that a contender's 57 went for two and a half late firsts (owner,
	// 2026-11-22: "I think maybe we just need a slight buff to 1sts value").
	// The seasons a team builds toward are played with the role players it
	// will have added (outlook.ts building), and most firsts become role
	// players, so what one does for a team halved: this makes good most of it
	// to the team getting it, all of it to the one giving it (firstsKept).
	// Set by where a star should go (owner, 2026-12-28): the Lakers, at 0.3%
	// to win the title, sell Killian Hayes (27, 70) for Milwaukee's next five
	// firsts - at 0.75 they don't. At 1.1 Atlanta sold Cooper Flagg (22, 65)
	// for four late ones.
	firstsBuff: 1,
	// To the team giving it: at 0.25 New Orleans gave six for a 67, Oklahoma
	// City one for a 65 aged 30 with no shot at the title.
	firstsKept: 1.5,
	// Its own decisions on whom to let go looked at again (settle).
	settleOwn: true,
	// WHAT A SELLER COULD GET ELSEWHERE, IN THE MARKET (owner, 2026-12-28: "if
	// two teams can get better via a deal ... they should be willing to do the
	// deal. And they also shouldn't do something that they could and will get a
	// better deal elsewhere"). At a market moment a player's price is what
	// another CPU team would really pay for him (realPrices.ts), not what the
	// league's second keenest team would gain if it got him for nothing: that
	// was about all the keenest could gain once it sent back his salary (a
	// median 98%), so paying it left nothing; it counted the same two or three
	// favorites' wants for a hundred players at once, and humans', whom this
	// market never sells to; and it never came down when nobody paid. In the
	// owner's league (2028, March) 68 one-for-one swaps between CPU teams were
	// good for both and it made none, 64 of them for the price. A human's
	// offer is still judged by the league's bids, as before.
	realPrices: true,
};

// Seasons, with the phases between (a season's phases run 0 to 8).
const whenOf = (season: number, phase: number) =>
	season + Math.max(0, phase) / 9;

// Flips a deal makes for a team: players it gives away that it traded for
// within the past year, and players it takes back that it traded away
// within the past year - each the more the sooner after that trade it comes
// (smartSettings.flipRecent).
export const flipsIn = (
	tid: number,
	out: readonly Player[],
	inn: readonly Player[],
) => {
	const now = whenOf(g.get("season"), g.get("phase"));
	const since = (x: { season: number; phase: number }) =>
		now - whenOf(x.season, x.phase);
	const weight = (x: { season: number; phase: number }) =>
		1 +
		smartSettings.flipRecent *
			Math.max(0, 1 - since(x) / smartSettings.flipRecentSeasons);
	let n = 0;
	for (const p of out) {
		const last = p.transactions?.at(-1);
		if (last?.type === "trade" && last.tid === tid && since(last) < 1) {
			n += weight(last);
		}
	}
	for (const p of inn) {
		const back = p.transactions?.findLast(
			(x) => x.type === "trade" && x.fromTid === tid && since(x) < 1,
		);
		if (back) {
			n += weight(back);
		}
	}
	return n;
};

// How the real offers searched for came out (for tests and the arena).
export const offerStats = {
	tried: 0,
	empty: 0,
	// No legal offer: not enough salary to send back, or the players that
	// would match it cost the buyer more than the deal gains it.
	cantMatch: 0,
	fillersTooDear: 0,
	illegal: 0,
	buyerSaysNo: 0,
};

// What a seller is after in an offer (the trading block's "What are you
// looking for?", smartCpu/screens.ts): the buyer starts with the first of
// `lead` it would give - in `rank` order, the seller's favourite first
// among equals - and with none it makes no offer; then any of `next` it
// would give, then the rest as always; and nothing it puts in fails
// `allowed`.
export type OfferAsk = {
	lead?: (x: Player | DraftPick) => boolean;
	rank?: (x: Player | DraftPick) => number;
	next?: (x: Player | DraftPick) => boolean;
	allowed?: (p: Player) => boolean;
};

// Watchers of each offer a buyer tries as it cuts one back to clear its
// margin (tests, probes: a no-op with none watching).
export const offerWatchers: ((t: {
	buyer: number;
	seller: number;
	offer: Holdings;
	worth: number;
	sure: number;
	margin: number;
	clears: boolean;
}) => void)[] = [];

export type OfferClears = (
	buyer: number,
	worth: number,
	sure: number,
	margin: number,
) => boolean;

const plus = (h: Holdings, x: Player | DraftPick): Holdings =>
	"pid" in x
		? { players: [...h.players, x], picks: h.picks }
		: { players: h.players, picks: [...h.picks, x] };

// A package's pieces, each alone.
const piecesOf = (h: Holdings): Holdings[] => [
	...h.players.map((p) => ({ players: [p], picks: [] })),
	...h.picks.map((dp) => ({ players: [], picks: [dp] })),
];

const minus = (h: Holdings, x: Player | DraftPick): Holdings =>
	"pid" in x
		? { players: h.players.filter((p) => p.pid !== x.pid), picks: h.picks }
		: { players: h.players, picks: h.picks.filter((dp) => dp.dpid !== x.dpid) };

// Players traded away as the game counts them for its players' mood
// (trade/processTrade.ts): a bad player hardly at all, one just drafted not
// at all.
export const tradedAwayCount = (players: readonly Player[]) => {
	const phase = g.get("phase");
	const season = g.get("season");
	let n = 0;
	for (const p of players) {
		if (!helpers.justDrafted(draftedAs(p), phase, season)) {
			n += helpers.sigmoid(p.valueNoPot / 100, 30, 0.47);
		}
	}
	return n;
};

// Money a team would owe players it released, on top of what it owes now.
export type Dead = readonly { amount: number; exp: number }[];

// WHOM A TEAM CUTS (owner, 2026-11-27, after Dallas, one over the limit in
// the 2025 preseason, released Tyreke Evans, 36, with three seasons left at
// $24M, rather than a player at the minimum): of the players it can spare,
// one of those it would owe least after this season. A player released
// still counts against the cap as he did on the roster, so the cap reads the
// same either way, and the GM cut him because the sim would have played him;
// but a contract kept can still be traded - dumped, matched against a better
// player's salary, run out as an expiring deal - and one released is owed
// for nothing for good. Which of them goes is the GM's choice as before.
// Those owed within a season at the minimum of the least count as owed
// alike.
export const cheapestToCut = <T>(
	candidates: readonly T[],
	owedIfReleased: (x: T) => Dead,
): T[] => {
	const first = g.get("season") + (g.get("phase") > PHASE.PLAYOFFS ? 1 : 0);
	const later = candidates.map((x) =>
		owedIfReleased(x).reduce(
			(sum, d) => sum + d.amount * Math.max(0, d.exp - first),
			0,
		),
	);
	const least = Math.min(...later);
	return candidates.filter((_, i) => later[i]! <= least + g.get("minContract"));
};

// The least valuable players a team picks its cuts from.
export const CUT_POOL = 8;

const salaryOf = (players: readonly Player[]) =>
	players.reduce((sum, p) => sum + contractOf(p).amount, 0);

// A player as the GM keys him: who, and on what terms.
// Where a pick is in the whole draft, from "round:pick" (ClassBoard.order).
const slotOf = (at: string, numTeams: number) => {
	const [round, pick] = at.split(":").map(Number);
	return (round! - 1) * numTeams + pick! - 1;
};

const termsOf = (p: Player) => {
	const c = contractOf(p);
	return `${p.pid}:${c.amount}:${c.exp}`;
};

// What a team's holdings were when their key was read: its players and
// their terms, its picks and where each is.
type Terms = {
	players: readonly Player[];
	amounts: number[];
	exps: number[];
	picks: readonly DraftPick[];
	at: number[];
};
const termsNow = (h: Holdings): Terms => {
	const amounts: number[] = [];
	const exps: number[] = [];
	for (const p of h.players) {
		const c = contractOf(p);
		amounts.push(c.amount);
		exps.push(c.exp);
	}
	return {
		players: [...h.players],
		amounts,
		exps,
		picks: [...h.picks],
		at: h.picks.map((dp) => dp.pick),
	};
};
const sameTerms = (h: Holdings, t: Terms) => {
	if (
		h.players.length !== t.players.length ||
		h.picks.length !== t.picks.length
	) {
		return false;
	}
	for (let i = 0; i < h.players.length; i++) {
		const p = h.players[i]!;
		if (p !== t.players[i]) {
			return false;
		}
		const c = contractOf(p);
		if (c.amount !== t.amounts[i] || c.exp !== t.exps[i]) {
			return false;
		}
	}
	for (let i = 0; i < h.picks.length; i++) {
		const dp = h.picks[i]!;
		if (dp !== t.picks[i] || dp.pick !== t.at[i]) {
			return false;
		}
	}
	return true;
};

// What a bid (SmartView.matchedNow) is read on that can change while the
// teams' holdings stand: each player's value (a roster over the limit cuts
// its least valuable players first, and a value moves with every game
// played) and terms, and where each pick is - the team's, then the
// package's.
const bidInputs = (h: Holdings, a: Holdings) => {
	const inputs: number[] = [];
	for (const x of [h, a]) {
		for (const p of x.players) {
			const c = contractOf(p);
			inputs.push(p.value, c.amount, c.exp);
		}
		for (const dp of x.picks) {
			inputs.push(dp.pick);
		}
	}
	return inputs;
};
const sameBidInputs = (inputs: number[], h: Holdings, a: Holdings) => {
	let i = 0;
	for (const x of [h, a]) {
		for (const p of x.players) {
			const c = contractOf(p);
			if (
				inputs[i] !== p.value ||
				inputs[i + 1] !== c.amount ||
				inputs[i + 2] !== c.exp
			) {
				return false;
			}
			i += 3;
		}
		for (const dp of x.picks) {
			if (inputs[i] !== dp.pick) {
				return false;
			}
			i += 1;
		}
	}
	return i === inputs.length;
};

// Prices against places (0 the best finish), as the best decreasing fit
// (pooling neighbours that rise), then at each place 0 to n - 1: between
// the nearest fitted places, and flat beyond the ends.
const decreasingAt = (rows: { x: number; p: number }[], n: number) => {
	const sorted = [...rows].sort((a, b) => a.x - b.x);
	const blocks: { x: number; p: number; w: number }[] = [];
	for (const r of sorted) {
		blocks.push({ x: r.x, p: r.p, w: 1 });
		while (blocks.length > 1 && blocks.at(-2)!.p < blocks.at(-1)!.p) {
			const b = blocks.pop()!;
			const a = blocks.pop()!;
			const w = a.w + b.w;
			blocks.push({
				x: (a.x * a.w + b.x * b.w) / w,
				p: (a.p * a.w + b.p * b.w) / w,
				w,
			});
		}
	}
	const at: number[] = [];
	for (let k = 0; k < n; k++) {
		if (blocks.length === 0) {
			at.push(0);
			continue;
		}
		const j = blocks.findIndex((b) => b.x >= k);
		if (j === 0) {
			at.push(blocks[0]!.p);
		} else if (j === -1) {
			at.push(blocks.at(-1)!.p);
		} else {
			const a = blocks[j - 1]!;
			const b = blocks[j]!;
			const t = b.x === a.x ? 0 : (k - a.x) / (b.x - a.x);
			at.push(a.p + t * (b.p - a.p));
		}
	}
	return at;
};

// A team's own part of what is kept by team.
const byTeam = <K, V>(kept: Map<number, Map<K, V>>, tid: number) => {
	let own = kept.get(tid);
	if (!own) {
		own = new Map();
		kept.set(tid, own);
	}
	return own;
};

// This season and next, and the seasons after.
export const nearOf = (seasons: readonly number[]) =>
	(seasons[0] ?? 0) + (seasons[1] ?? 0);
export const laterOf = (seasons: readonly number[]) =>
	Math.sumPrecise(seasons.slice(2));

// A team's franchise value on some holdings, and what it would be by its title
// chances as they stand, not counting the seasons it is building toward for
// more (outlook.ts buildToward).
// `asItStands` only where it was asked for (valued), and with it each season's
// title chances as they stand and what each season is worth to it.
type Valued = {
	value: number;
	asItStands?: number;
	seasons?: { odds: number[]; worths: number[] };
	// Whom it lets go of this roster, once looked at again (settleDeal).
	settled?: LetGoDecisions;
};

// What the league looks like to the GM, for as long as the outlook it was
// made with: every team's holdings, read afresh from the league each time
// (trades, signings, the draft and humans' moves are seen at once), and its
// values, kept while a team's players, their contracts and its picks are as
// they were.
export class SmartView {
	outlook: LeagueOutlook;
	humans: Set<number>;
	private holdings = new Map<
		number,
		{ sig: string; h: Holdings; terms: Terms; read: number; base: Own }
	>();
	// THE DRAFT'S PICKS AS READ (classReadsOf): a pick of the draft is keyed by
	// the prospect it is read as by the team holding it, which changes with
	// each pick made. Counted up each time the class board or the pick on the
	// clock changes, when a team's own key is read again and the league's bids
	// are forgotten.
	private boardSeen?: ClassBoard;
	private clockSeen?: ClassBoard["clock"];
	private boardRead = 0;
	private readNow() {
		const board = this.outlook.classBoard;
		if (board) {
			board.wants ??= this.wantOf;
		}
		if (board !== this.boardSeen || board?.clock !== this.clockSeen) {
			this.boardSeen = board;
			this.clockSeen = board?.clock;
			this.boardRead += 1;
			this.version += 1;
			this.leagueBids.clear();
			this.roughs.clear();
			this.matched.clear();
		}
		return this.boardRead;
	}
	// Values by team, then by what the team holds (its own key), then by the
	// holdings valued - a key in parts, not joined into one long string for
	// each of the hundreds of thousands of values a market moment reads.
	private values = new Map<number, Map<string, Map<string, Valued>>>();
	// Each team's strength path on its holdings, and deals' margins.
	private paths = new Map<number, Map<string, number[]>>();
	private margins = new Map<number, Map<string, number>>();
	// The market's price tables, worked out once a view: each coming draft's
	// prospects as rookies (classPrices), and the next draft's picks by where
	// they land (slotPricesNow) - the whole league's bids.
	private tables: {
		// What a pick in the next draft fetches, by round and by where its
		// team is expected to finish (pickFloorNow), for which draft.
		slots?: Map<number, number[]>;
		slotsDraft?: number;
		// What each draft's prospects fetch as rookies, best first
		// (picksAsRookies), by draft, and the prospects they were priced from.
		classes?: Map<number, number[]>;
		prospects?: string;
	} = {};
	// The league's bids (leagueBidNow), as the teams' holdings stand: bumped,
	// and the bids forgotten, whenever a team's holdings change.
	private version = 0;
	private leagueBids = new Map<string, number>();
	// Each team's rough want for a package (leagueBidNow), and its bid as the
	// trade rules let it take it in (matchedNow), as the teams' holdings
	// stand - forgotten with the league's bids, and each kept with what it was
	// read on (bidInputs), read again if any of that has changed. A package
	// is priced again for every deal it is in, by the same teams.
	private roughs = new Map<
		string,
		Map<number, { rough: number; h: Holdings; inputs: number[] }>
	>();
	private matched = new Map<
		string,
		{
			m: { use: number; net: number } | undefined;
			h: Holdings;
			inputs: number[];
		}
	>();

	constructor(outlook: LeagueOutlook, humans: Iterable<number>) {
		this.outlook = outlook;
		this.humans = new Set(humans);
	}

	// A team's players and picks as they stand.
	async holdingsOf(tid: number): Promise<Holdings> {
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		const picks = (
			await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid)
		).filter((dp) => typeof dp.season === "number");
		const had = this.holdings.get(tid);
		const read = this.readNow();
		// The same players on the same terms, and the same picks read the same
		// way: what it held (keyOf would be the same).
		if (had && had.read === read && sameTerms({ players, picks }, had.terms)) {
			return had.h;
		}
		const base = this.wantsWith(tid, { players, picks });
		const sig = this.keyOf({ players, picks }, [], tid);
		if (had && had.sig === sig) {
			had.read = read;
			return had.h;
		}
		const h = { players, picks };
		this.holdings.set(tid, {
			sig,
			h,
			terms: termsNow(h),
			read,
			base: base ?? { sig, h },
		});
		if (had) {
			this.forgetOwn(tid, had.base.sig !== (base?.sig ?? sig));
		}
		this.version += 1;
		this.leagueBids.clear();
		this.roughs.clear();
		this.matched.clear();
		// It changes only as the team trades, and so what it holds.
		this.tradedAway.set(tid, await tradedAwayOf(tid));
		return h;
	}

	// All worked out for what a team held until now, that nobody can ask for
	// again: a view lives as long as its outlook (all of free agency), and
	// its teams' holdings change many times in it. Its values only once it holds
	// something else than picks of this draft read as somebody else.
	private forgetOwn(tid: number, changed: boolean) {
		if (changed) {
			this.values.delete(tid);
			this.incoming.delete(tid);
		}
		this.paths.delete(tid);
		this.margins.delete(tid);
		this.uses.delete(tid);
	}

	// Players each team has traded away, as the game counts them for its
	// players' mood (this season, the last two).
	private tradedAway = new Map<number, TradedAway>();

	// THE TRADE PENALTY: a team that trades away many players lowers the mood
	// of the players it keeps, and so its chance of re-signing them (the
	// game's mood, "trades": past about five players a season, each one more
	// counts; tradePenalty.ts). What trading these players away does to it,
	// or nothing if it costs nothing.
	private tradingFor(tid: number, gone: number) {
		const tradedAway = this.tradedAway.get(tid);
		if (!tradedAway || !(gone > 0)) {
			return undefined;
		}
		for (let y = 0; y < 3; y++) {
			if (moodShiftFromTrading(tradedAway, gone, y) !== 0) {
				return { tradedAway, extra: gone };
			}
		}
		return undefined;
	}

	// Whom each team lets go when contracts run out, decided on what it holds
	// and kept for every other roster of its (as try 1's market does), so a
	// deal's roster decides afresh only on the players it brings in. Deciding
	// afresh for every roster was 83% of a franchise value's time. Its picks of
	// this draft are left out of it (holdings' `base`) and decided on as pieces
	// a deal brings in are: whoever they are read as changes with every pick
	// made, and a pick it has is judged as one it is offered.
	private letGo = new Map<number, { sig: string; known: LetGoDecisions }>();
	letGoNow(tid: number) {
		return this.letGo.get(tid)?.known;
	}

	// A team's own holdings' key (keyOf), read again only if a player's terms
	// or a pick have changed since it was read: they are valued at every
	// value of the team's.
	private sigOf(tid: number, h: Holdings) {
		const own = this.holdings.get(tid);
		if (
			own &&
			own.h === h &&
			own.read === this.readNow() &&
			sameTerms(h, own.terms)
		) {
			return own.sig;
		}
		return this.keyOf(h, [], tid);
	}

	// Holdings' key: the players on their terms, the picks where each is - one
	// of the draft's as the prospect it is read as by `tid` (classReadsOf) -
	// and money owed to players released.
	private keyOf(h: Holdings, dead: Dead = [], tid?: number) {
		const reads = classReadsOf(this.outlook, h.picks, tid, h.players);
		return `${h.players.map(termsOf).sort().join(",")}|${h.picks
			.map((dp, i) => {
				const p = reads[i];
				return p === undefined
					? `${dp.dpid}:${dp.pick}`
					: `${dp.dpid}:${dp.pick}@${p?.pid ?? "-"}`;
			})
			.sort()
			.join(",")}|${dead.map((d) => `${d.amount}:${d.exp}`).join(",")}`;
	}

	// A team's franchise value with these players, picks and money owed to
	// players released, as worked out by the outlook; whom it lets go
	// decided on its own roster.
	private raw(tid: number, h: Holdings, dead: Dead, gone = 0) {
		return this.valued(tid, h, dead, gone).value;
	}
	private valued(
		tid: number,
		h: Holdings,
		dead: Dead,
		gone = 0,
		// Its title chances as they stand too (asItStands).
		stands = false,
		// Whom it lets go looked at again on this roster (settleDeal).
		again = false,
	): Valued {
		const own = this.holdings.get(tid);
		const ownSig = own?.base.sig ?? "";
		const trading = this.tradingFor(tid, gone);
		const sig =
			dead.length === 0 ? this.sigOf(tid, h) : this.keyOf(h, dead, tid);
		const key = trading ? `${sig}#gone${gone}` : sig;
		const values = byTeam(this.values, tid);
		let byOwn = values.get(ownSig);
		if (!byOwn) {
			byOwn = new Map();
			values.set(ownSig, byOwn);
		}
		let v = byOwn.get(key);
		if (
			v !== undefined &&
			!(stands && v.asItStands === undefined) &&
			!(again && !v.settled)
		) {
			return v;
		}
		let known = this.letGo.get(tid);
		if (known && known.sig !== ownSig) {
			known = undefined;
		}
		if (!known && own && sig !== this.keyOf(own.base.h, [], tid)) {
			// Its own roster first, to decide on.
			this.raw(tid, own.base.h, []);
			known = this.letGo.get(tid);
		}
		const recording: LetGoDecisions | undefined =
			!known && own ? { decisions: new Map(), record: true } : undefined;
		const decided: { letGo?: LetGoDecisions; after?: () => void } =
			known && own && smartSettings.decideOnce
				? this.withIncoming(tid, own.base, known.known, h, dead)
				: { letGo: known?.known };
		const outlook =
			dead.length > 0
				? {
						...this.outlook,
						deadMoney: new Map(this.outlook.deadMoney).set(tid, [
							...(this.outlook.deadMoney.get(tid) ?? []),
							...dead,
						]),
					}
				: this.outlook;
		const pathOf = (letGo: LetGoDecisions | undefined, builtOnly: boolean) => {
			valueCount.n += 1;
			return teamStrengths(
				outlook,
				tid,
				h.players,
				h.picks,
				trading,
				undefined,
				letGo,
				undefined,
				undefined,
				builtOnly,
			);
		};
		let settled = v?.settled;
		let path = pathOf(settled ?? decided.letGo ?? recording, !stands);
		let value = v?.value ?? franchiseValue(outlook, path, tid);
		decided.after?.();
		if (recording) {
			recording.record = false;
			let known = recording;
			if (smartSettings.settleOwn && !trading && dead.length === 0) {
				({ known, value } = this.settle(known, value, (letGo) =>
					franchiseValue(outlook, pathOf(letGo, true), tid),
				));
				if (stands && known !== recording) {
					path = pathOf(known, false);
				}
			}
			this.letGo.set(tid, { sig: ownSig, known });
		} else if (again && !settled && decided.letGo) {
			({ known: settled, value } = this.settle(decided.letGo, value, (letGo) =>
				franchiseValue(outlook, pathOf(letGo, true), tid),
			));
			if (stands) {
				path = pathOf(settled, false);
			}
		}
		v = {
			value,
			asItStands: stands ? franchiseValue(outlook, path, tid, true) : undefined,
			seasons: stands
				? {
						odds: this.oddsOf(tid, path),
						worths: seasonWorths(outlook, path, tid),
					}
				: undefined,
			settled,
		};
		byOwn.set(key, v);
		return v;
	}

	// ITS OWN DECISIONS, LOOKED AT AGAIN: whom a team lets go is decided one
	// player at a time, each before those after him are, while a player a deal
	// brings in is decided on last, knowing all the others (withIncoming). So
	// a team seemed to gain by trading a player for his exact copy - up to
	// 0.04 of a title, as big as a real trade's gain (in a 2028 season Atlanta
	// gave Maledon, a 62, for a 62 a year older who fades faster).
	// Each decision is made again with the rest as they are, and kept where
	// the team is better for it, until none changes: nobody is worth trading
	// for a decision the team can make about its own.
	private settle(
		known: LetGoDecisions,
		value: number,
		valueOf: (letGo: LetGoDecisions) => number,
	): { known: LetGoDecisions; value: number } {
		for (let round = 0; round < 10; round++) {
			let changed = false;
			for (const [key, was] of known.decisions) {
				const trying: LetGoDecisions = {
					decisions: new Map(known.decisions).set(key, {
						...was,
						gone: !was.gone,
					}),
					record: false,
					addFresh: true,
				};
				const again = valueOf(trying);
				if (again > value + 1e-6) {
					known = trying;
					value = again;
					changed = true;
				}
			}
			if (!changed) {
				break;
			}
		}
		return { known, value };
	}

	// Whom a team lets go of a player or pick it would bring in: decided once,
	// on what it holds with him, and kept for every roster of its he is on -
	// as it decides on its own players once, on what it holds. Deciding afresh
	// on each roster was 45% of a market moment's time (a veteran's re-signing
	// is weighed over every season ahead, and a deal's rosters are many).
	private incoming = new Map<
		number,
		Map<string, Map<string, { gone: boolean; room: number }>>
	>();
	// What each team holds, by its players' terms and its picks, while it
	// holds it.
	private heldSets = new Map<
		number,
		{ sig: string; terms: Set<string>; picks: Set<number> }
	>();
	private withIncoming(
		tid: number,
		own: Own,
		known: LetGoDecisions,
		h: Holdings,
		dead: Dead,
	): { letGo: LetGoDecisions; after?: () => void } {
		let held = this.heldSets.get(tid);
		if (held?.sig !== own.sig) {
			held = {
				sig: own.sig,
				terms: new Set(own.h.players.map(termsOf)),
				picks: new Set(own.h.picks.map((dp) => dp.dpid)),
			};
			this.heldSets.set(tid, held);
		}
		const ownTerms = held.terms;
		const ownPicks = held.picks;
		const arriving: Holdings[] = [
			...h.players
				.filter((p) => !ownTerms.has(termsOf(p)))
				.map((p) => ({ players: [p], picks: [] })),
			...h.picks
				.filter((dp) => !ownPicks.has(dp.dpid))
				.map((dp) => ({ players: [], picks: [dp] })),
		];
		if (arriving.length === 0) {
			return { letGo: known };
		}
		const none = { players: [], picks: [] };
		// Its decisions on him once made, from a roster it decided them on.
		const addedFrom = (trying: LetGoDecisions) => {
			const added = new Map<string, { gone: boolean; room: number }>();
			for (const [k, d] of trying.decisions) {
				if (known.decisions.get(k) !== d) {
					added.set(k, d);
				}
			}
			return added;
		};
		const incoming = byTeam(this.incoming, tid);
		const keyFor = (a: Holdings) => `${own.sig}#${this.keyOf(a, [], tid)}`;
		// The roster valued is the one to decide on - what it holds with him
		// alone (a signing, nearly always): decided as it is valued.
		const only = arriving.length === 1 ? arriving[0]! : undefined;
		if (
			only &&
			dead.length === 0 &&
			!incoming.has(keyFor(only)) &&
			this.keyOf(this.swappedFrom(own.h, none, only), [], tid) ===
				this.keyOf(h, [], tid)
		) {
			const trying: LetGoDecisions = {
				decisions: new Map(known.decisions),
				record: false,
				addFresh: true,
			};
			return {
				letGo: trying,
				after: () => incoming.set(keyFor(only), addedFrom(trying)),
			};
		}
		const decisions = new Map(known.decisions);
		for (const a of arriving) {
			const key = keyFor(a);
			let added = incoming.get(key);
			if (!added) {
				const trying: LetGoDecisions = {
					decisions: new Map(known.decisions),
					record: false,
					addFresh: true,
				};
				const withHim = this.swappedFrom(own.h, none, a);
				valueCount.n += 1;
				teamStrengths(
					this.outlook,
					tid,
					withHim.players,
					withHim.picks,
					undefined,
					undefined,
					trying,
					true,
				);
				added = addedFrom(trying);
				incoming.set(key, added);
			}
			for (const [k, d] of added) {
				decisions.set(k, d);
			}
		}
		return { letGo: { decisions, record: false } };
	}

	// What a team owes a player it releases (nothing for one just drafted).
	owedIfReleased(p: Player): Dead {
		const phase = g.get("phase");
		const season = g.get("season");
		if (helpers.justDrafted(draftedAs(p), phase, season)) {
			return [];
		}
		const c = contractOf(p);
		return [{ amount: c.amount, exp: c.exp }];
	}

	// A team's franchise value with these holdings, on the roster it will
	// have once games are played: over the limit, it releases whoever costs
	// it least, one at a time, owing them what it must.
	// `gone`: how many players it trades away to hold this, as the game counts
	// them (tradedAwayCount) - what that costs it in its players' mood.
	value(tid: number, h: Holdings, dead: Dead = [], gone = 0): number {
		return this.raw(tid, ...this.afterCuts(tid, h, dead, gone), gone);
	}

	// The holdings and money owed once a roster over the limit is cut to it,
	// one release at a time, each the one that costs the team least.
	afterCuts(
		tid: number,
		h: Holdings,
		dead: Dead = [],
		gone = 0,
	): [Holdings, Dead] {
		const phase = g.get("phase");
		const first = g.get("season") + (phase > PHASE.PLAYOFFS ? 1 : 0);
		// In the offseason a player whose contract is up leaves or is
		// re-signed, not cut.
		const signedNow = (x: Holdings) =>
			x.players.filter((p) => contractOf(p).exp >= first);
		let now = h;
		let owed = dead;
		let signed = signedNow(now);
		while (signed.length > g.get("maxRosterSize")) {
			let best: { v: number; h: Holdings; dead: Dead } | undefined;
			for (const p of cheapestToCut(
				[...signed]
					.sort((a, b) => a.value - b.value || a.pid - b.pid)
					.slice(0, CUT_POOL),
				(x) => this.owedIfReleased(x),
			).slice(0, smartSettings.cutCandidates)) {
				const next = {
					players: now.players.filter((x) => x !== p),
					picks: now.picks,
				};
				const nextDead = [...owed, ...this.owedIfReleased(p)];
				const v = this.raw(tid, next, nextDead, gone);
				if (!best || v > best.v) {
					best = { v, h: next, dead: nextDead };
				}
			}
			now = best!.h;
			owed = best!.dead;
			signed = signedNow(now);
		}
		return [now, owed];
	}

	async assetsOf(a: Assets) {
		const players: Player[] = [];
		for (const pid of a.pids) {
			const p = await idb.cache.players.get(pid);
			if (p) {
				players.push(p);
			}
		}
		const picks: DraftPick[] = [];
		for (const dpid of a.dpids) {
			const dp = await idb.cache.draftPicks.get(dpid);
			if (dp) {
				picks.push(dp);
			}
		}
		return { players, picks };
	}

	// Every team's holdings read and the draft classes priced, for the work
	// done without waiting (the `...Now` methods: free agency prices
	// signings in one go). Read again before each such batch.
	// With a step, each draft class priced (the time it takes).
	async prime(step?: SearchStep) {
		for (const tid of this.outlook.teams.keys()) {
			await this.holdingsOf(tid);
		}
		await this.classPrices(step);
	}

	// Each coming draft's prospects priced as rookies on the deal of the slot
	// they would go at (by value), best first - what a pick there fetches as
	// the player it becomes (picksAsRookies), by the whole league's bids.
	// Kept while the classes are the same.
	async classPrices(step?: SearchStep) {
		if (!smartSettings.picksAsRookies) {
			return;
		}
		for (const tid of this.outlook.teams.keys()) {
			await this.holdingsOf(tid);
		}
		const tables = this.tables;
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		// The classes as they stand: in the draft, each pick takes one out.
		const pool = `${this.nextDraft()}:${prospects
			.map((p) => `${p.pid}:${p.value}`)
			.sort()
			.join(",")}`;
		if (tables.classes && tables.prospects === pool) {
			return;
		}
		const timer = mark();
		const classes = new Map<number, number[]>();
		const n = this.outlook.numTeams;
		const numPicks = n * g.get("numDraftRounds");
		const salary = pickSalaries();
		// Under way, the best prospect left goes to the first pick left, on that
		// pick's rookie deal.
		const board = this.outlook.classBoard;
		const seasons = [...new Set(prospects.map((p) => p.draft.year))].filter(
			(season) =>
				!(
					season < this.nextDraft() - (g.get("phase") >= PHASE.DRAFT ? 1 : 0) ||
					(smartSettings.laterPicksByNextClass && season > this.nextDraft())
				),
		);
		for (const [k, season] of seasons.entries()) {
			step?.(k, seasons.length);
			const rookies = prospects
				.filter((p) => p.draft.year === season)
				.sort((a, b) => b.value - a.value || a.pid - b.pid)
				.slice(0, board?.season === season ? board.order.length : numPicks)
				.map((p, k) => {
					const slot =
						board?.season === season ? slotOf(board.order[k]!, n) : k;
					const round = Math.floor(slot / n) + 1;
					return {
						...p,
						contractDemand: {
							amount: salary({ slot, round, years: 1, ovr: 0 }),
							exp: season + getRookieContractLength(round),
							rookie: true,
						},
					} as Player;
				});
			for (const tid of this.outlook.teams.keys()) {
				await ensureRetention(this.outlook, rookies, tid);
			}
			classes.set(
				season,
				rookies
					.map((r) =>
						Math.max(0, this.leagueBidNow({ players: [r], picks: [] }, [])),
					)
					.sort((a, b) => b - a),
			);
		}
		tables.classes = classes;
		tables.prospects = pool;
		lap("class prices", timer);
	}

	// WHOM EACH TEAM'S PICKS OF THIS DRAFT ARE FOR (ClassBoard.wants): what each
	// prospect would do for it, all of them on the pay of one same pick, on what
	// it holds besides its picks of this draft - on top of those, read as
	// somebody already, a prospect like him did it little, and the read would
	// have hung on the one before it. Each read once it is asked for, and kept
	// while what the team holds is the same.
	private wants = new Map<
		number,
		{
			sig: string;
			valueWith: (p: Player, by: WantedFor) => number;
			read: Record<WantedFor, Map<number, number>>;
		}
	>();
	private wantsWith(tid: number, h: Holdings): Own | undefined {
		if (!this.outlook.classBoard) {
			return undefined;
		}
		const base = {
			players: h.players,
			picks: h.picks.filter((dp) => !isClassPick(this.outlook, dp)),
		};
		const sig = this.keyOf(base, [], tid);
		if (this.wants.get(tid)?.sig !== sig) {
			this.wants.set(tid, {
				sig,
				valueWith: this.prospectValues(tid, base),
				read: { goal: new Map(), now: new Map(), later: new Map() },
			});
		}
		return { sig, h: base };
	}
	private wantOf = (tid: number, p: Player, by: WantedFor = "goal") => {
		const own = this.wants.get(tid);
		if (!own) {
			return undefined;
		}
		const read = own.read[by];
		let use = read.get(p.pid);
		if (use === undefined) {
			use = own.valueWith(p, by);
			read.set(p.pid, use);
		}
		return use;
	};

	// What a prospect of the draft would add to what a team's seasons are worth
	// to it on these holdings (all of them, or some: WantedFor): whom it lets go
	// decided on the holdings once, and then on him.
	private prospectValues(tid: number, base: Holdings) {
		const pathOf = (
			picks: readonly PickLike[],
			letGo: LetGoDecisions,
			builtOnly: boolean,
		) => {
			valueCount.n += 1;
			return teamStrengths(
				this.outlook,
				tid,
				base.players,
				picks,
				undefined,
				undefined,
				letGo,
				undefined,
				undefined,
				builtOnly,
			);
		};
		const worthOf = (path: number[], by: WantedFor) =>
			by === "goal"
				? franchiseValue(this.outlook, path, tid)
				: by === "now"
					? nearOf(this.oddsOf(tid, path))
					: laterOf(seasonWorths(this.outlook, path, tid));
		let own: LetGoDecisions | undefined;
		const without = new Map<WantedFor, number>();
		return (p: Player, by: WantedFor) => {
			if (!own) {
				own = { decisions: new Map(), record: true };
				without.set("goal", worthOf(pathOf(base.picks, own, true), "goal"));
				own.record = false;
			}
			let none = without.get(by);
			if (none === undefined) {
				none = worthOf(pathOf(base.picks, own, by !== "now"), by);
				without.set(by, none);
			}
			const path = pathOf(
				[
					...base.picks,
					{
						originalTid: tid,
						season: this.outlook.classBoard!.season,
						round: 1,
						pick: Math.ceil(this.outlook.numTeams / 2),
						readAs: p,
					},
				],
				{ decisions: new Map(own.decisions), record: false, addFresh: true },
				by !== "now",
			);
			return worthOf(path, by) - none;
		};
	}

	// These holdings with each pick of this draft as the prospect left who does
	// the most for the team now, or later: what a deal leaves it able to have. A
	// contender offered the 1st pick for its 3rd would take a younger player
	// there than the ready one it reads its own as, and can still take the ready
	// one.
	choosingFor(tid: number, h: Holdings, by: WantedFor): Holdings {
		const goal = classReadsOf(this.outlook, h.picks, tid, h.players);
		const reads = classReadsOf(this.outlook, h.picks, tid, h.players, by);
		if (reads.every((p, i) => p === goal[i])) {
			return h;
		}
		return {
			players: h.players,
			picks: h.picks.map((dp, i) => {
				const p = reads[i];
				return p && p !== goal[i] ? { ...dp, readAs: p } : dp;
			}),
		};
	}

	// What a pick fetches as the player it is expected to land (picksAsRookies):
	// its draft's class for the next draft (or the one under way), else the
	// next draft's (laterPicksByNextClass, or a draft whose class isn't out),
	// discounted for the seasons until its draft. Undefined with it off.
	private rookieFloorNow(dp: DraftPick) {
		const classes = this.tables.classes;
		if (!smartSettings.picksAsRookies || !classes || classes.size === 0) {
			return undefined;
		}
		const next = this.nextDraft();
		const own =
			smartSettings.laterPicksByNextClass && (dp.season as number) > next
				? undefined
				: classes.get(dp.season as number);
		const prices = own ?? classes.get(next) ?? [...classes.values()][0]!;
		const n = this.outlook.numTeams;
		const at = (k: number) => prices[(dp.round - 1) * n + k] ?? 0;
		let price: number;
		if (dp.pick > 0) {
			const board = this.outlook.classBoard;
			const left =
				own && board?.season === dp.season
					? board.places.get(`${dp.round}:${dp.pick}`)
					: undefined;
			price = left === undefined ? at(dp.pick - 1) : (prices[left] ?? 0);
		} else {
			price = 0;
			for (const [k, w] of finishWeights(this.outlook, dp).entries()) {
				price += w * at(k);
			}
		}
		const later = Math.max(0, (dp.season as number) - next);
		return (own ? 1 : PATIENCE ** later) * price;
	}

	// A team's payroll as the trade rules count it (with players released),
	// kept while what it holds is as it was.
	private tradePayrolls = new Map<number, { sig: string; payroll: number }>();
	async tradePayroll(tid: number) {
		await this.holdingsOf(tid);
		const sig = this.holdings.get(tid)!.sig;
		const had = this.tradePayrolls.get(tid);
		if (had && had.sig === sig) {
			return had.payroll;
		}
		const payroll = await getPayroll(tid);
		this.tradePayrolls.set(tid, { sig, payroll });
		return payroll;
	}

	// THE MARGIN OF ERROR (marketSettings.margins): how far off this team's
	// own read of giving `give` for `get` can be, in titles - each player who
	// moves, his on-court value and his career, and each pick, through every
	// season he is expected to be there, by what a point is worth to this
	// team then (realisticFrontOffice/margin.ts, by its own curves).
	marginNow(tid: number, give: Holdings, get: Holdings) {
		const h = this.heldNow(tid);
		const sig = this.sigOf(tid, h);
		const key = `${sig}#${this.keyOf(give, [], tid)}#${this.keyOf(get, [], tid)}`;
		const margins = byTeam(this.margins, tid);
		let m = margins.get(key);
		if (m !== undefined) {
			return m;
		}
		const path = this.pathOf(tid, h, sig);
		const assets = (x: Holdings) => [
			...x.players.map((p) => ({ kind: "player" as const, p })),
			...x.picks.map((dp) => ({ kind: "pick" as const, dp })),
		];
		m = marginOf(
			this.outlook,
			{ tid, players: h.players, picks: h.picks, path },
			assets(give),
			assets(get),
			{ tid, onCourtError: SMART_ON_COURT_ERROR },
		);
		margins.set(key, m);
		return m;
	}

	// A team's strength season by season on what it holds (cached with the
	// margin's paths).
	pathNow(tid: number) {
		const h = this.heldNow(tid);
		return this.pathOf(tid, h, this.sigOf(tid, h));
	}
	private pathOf(tid: number, h: Holdings, sig: string) {
		const paths = byTeam(this.paths, tid);
		let path = paths.get(sig);
		if (!path) {
			path = teamStrengths(this.outlook, tid, h.players, h.picks);
			paths.set(sig, path);
		}
		return path;
	}

	// A team's title chances season by season as its trades count them: on
	// what it holds, a player hurt now back for the playoffs (the outlook's
	// own odds count him out all season).
	titleChancesNow(tid: number) {
		return this.oddsOf(tid, this.pathNow(tid));
	}
	private oddsOf(tid: number, path: readonly number[]) {
		const { title } = curvesFor(this.outlook, tid);
		return path.map((s, y) => curveAt(title[y]!, s));
	}

	// A team's seasons ahead on these holdings, cut to the limit, as its value
	// of them has them (valued) - with the same decisions on whom it lets go
	// later, looked at again on any roster but its own (settleDeal): its title
	// chances as they stand, and what each season is worth to it, counting what
	// it builds toward. Decided over again for each roster, they moved by up to
	// a third for a pick two places earlier.
	seasonsNow(tid: number, h: Holdings, gone = 0) {
		const [cut, owed] = this.afterCuts(tid, h, [], gone);
		const settled = h !== this.heldNow(tid) && this.settlesDeals(tid);
		return this.valued(tid, cut, owed, gone, true, settled).seasons!;
	}

	// A team's holdings as last read.
	heldNow(tid: number) {
		const had = this.holdings.get(tid);
		if (!had) {
			throw new Error(`smartCpu: team ${tid} not read (prime the view)`);
		}
		return had.h;
	}

	// Holdings with `out` gone and `inn` added (a player in both is replaced:
	// the same player on new terms).
	swappedFrom(h: Holdings, out: Holdings, inn: Holdings): Holdings {
		const outP = new Set(out.players.map((p) => p.pid));
		const outD = new Set(out.picks.map((dp) => dp.dpid));
		const players = h.players.filter((p) => !outP.has(p.pid));
		const picks = h.picks.filter((dp) => !outD.has(dp.dpid));
		return {
			players: [
				...players,
				...inn.players.filter((p) => !players.some((x) => x.pid === p.pid)),
			],
			picks: [
				...picks,
				...inn.picks.filter((dp) => !picks.some((x) => x.dpid === dp.dpid)),
			],
		};
	}

	// A team's holdings with `out` gone and `inn` added.
	async swapped(tid: number, out: Holdings, inn: Holdings): Promise<Holdings> {
		return this.swappedFrom(await this.holdingsOf(tid), out, inn);
	}

	// What these assets do to a team's goal: its use for them, whether it
	// holds them (what it would lose) or not (what it would gain).
	useOfNow(tid: number, a: Holdings, h = this.heldNow(tid)) {
		const none = { players: [], picks: [] };
		const held =
			a.players.some((p) => h.players.some((x) => x.pid === p.pid)) ||
			a.picks.some((dp) => h.picks.some((x) => x.dpid === dp.dpid));
		return held
			? this.value(tid, h) - this.value(tid, this.swappedFrom(h, a, none))
			: this.value(tid, this.swappedFrom(h, none, a)) - this.value(tid, h);
	}

	// A rough read of the same, to rank what to look at closely: the roster
	// it would have, not yet cut to the limit (each cut weighed is two more
	// franchise values; what a deal is worth is always worked out in full).
	roughUseOfNow(tid: number, a: Holdings, h = this.heldNow(tid)) {
		const none = { players: [], picks: [] };
		const held =
			a.players.some((p) => h.players.some((x) => x.pid === p.pid)) ||
			a.picks.some((dp) => h.picks.some((x) => x.dpid === dp.dpid));
		return held
			? this.raw(tid, h, []) - this.raw(tid, this.swappedFrom(h, a, none), [])
			: this.raw(tid, this.swappedFrom(h, none, a), []) - this.raw(tid, h, []);
	}

	async useOf(tid: number, a: Holdings) {
		await ensureRetention(this.outlook, a.players, tid);
		return this.useOfNow(tid, a, await this.holdingsOf(tid));
	}

	// Each of a team's players' use to it, on what it holds.
	private uses = new Map<number, Map<string, Map<number, number>>>();
	usesOf(tid: number, h: Holdings) {
		const key = this.sigOf(tid, h);
		const usesByKey = byTeam(this.uses, tid);
		let uses = usesByKey.get(key);
		if (!uses) {
			uses = new Map();
			for (const p of h.players) {
				uses.set(p.pid, this.useOfNow(tid, { players: [p], picks: [] }, h));
			}
			usesByKey.set(key, uses);
		}
		return uses;
	}

	// A team's payroll once games are played: its players under contract then
	// and what it owes players it released.
	payrollNow(tid: number, h = this.heldNow(tid)) {
		const phase = g.get("phase");
		const first = g.get("season") + (phase > PHASE.PLAYOFFS ? 1 : 0);
		return (
			salaryOf(h.players.filter((p) => contractOf(p).exp >= first)) +
			(this.outlook.deadMoney.get(tid) ?? [])
				.filter((d) => d.exp >= first)
				.reduce((sum, d) => sum + d.amount, 0)
		);
	}

	// Whether the trade rules let a team give `out` and take `inn`, on its
	// salaries (trade/summary.ts: over the cap after it, a team may take in
	// no more than softCapTradeSalaryMatch% of what it sends; under a hard
	// cap, nothing that leaves it over and taking on money).
	salariesWork(tid: number, out: Holdings, inn: Holdings) {
		const capType = g.get("salaryCapType");
		if (capType === "none") {
			return true;
		}
		const sent = salaryOf(out.players);
		const taken = salaryOf(inn.players);
		const after = this.payrollNow(tid) + taken - sent;
		if (after <= g.get("salaryCap")) {
			return true;
		}
		if (capType === "hard") {
			return taken <= sent;
		}
		return sent > 0
			? Math.floor((100 * taken) / sent) <= g.get("softCapTradeSalaryMatch")
			: taken === 0;
	}

	// What a team would really bid for a package it doesn't hold: its use
	// for it, taken in as the trade rules allow. Over the cap after it, the
	// team sends back salary to match (its least valuable players first, as
	// many as the rule needs) - without this an expensive contract looked as
	// easy to sell as a cheap one, and a free agent worth as much to the
	// market at any salary.
	bidNow(tid: number, a: Holdings) {
		const matched = this.matchedNow(tid, a);
		return matched && matched.net >= 0 ? matched.use : -Infinity;
	}

	// What a team would gain from a package it doesn't hold once it has sent
	// back the salary the trade rules need for it (its players it would miss
	// least, any of them): its use for it, and its net past what it sends -
	// or undefined where it couldn't send enough. A buyer's real want for a
	// player on a big contract: the Lakers' use for Michael Porter Jr.
	// ($40.8M) was 0.385 of a title, past the three rotation players it would
	// send for his salary 0.11 (the owner's League 27).
	matchedNow(tid: number, a: Holdings) {
		const key = `${tid}#${this.keyOf(a, [], tid)}`;
		const h = this.heldNow(tid);
		const had = this.matched.get(key);
		if (had && had.h === h && sameBidInputs(had.inputs, h, a)) {
			return had.m && { ...had.m };
		}
		const m = this.matchedFresh(tid, a);
		this.matched.set(key, { m: m && { ...m }, h, inputs: bidInputs(h, a) });
		return m;
	}

	private matchedFresh(tid: number, a: Holdings) {
		const h = this.heldNow(tid);
		if (a.players.some((p) => h.players.some((x) => x.pid === p.pid))) {
			const use = this.useOfNow(tid, a, h);
			return { use, net: use };
		}
		const incoming = salaryOf(a.players);
		const capType = g.get("salaryCapType");
		const none = { players: [], picks: [] };
		if (incoming <= 0 || capType === "none") {
			const use = this.useOfNow(tid, a, h);
			return { use, net: use };
		}
		const payroll = this.payrollNow(tid, h);
		const cap = g.get("salaryCap");
		if (payroll + incoming <= cap) {
			const use = this.useOfNow(tid, a, h);
			return { use, net: use };
		}
		const need =
			capType === "soft"
				? (incoming * 100) / g.get("softCapTradeSalaryMatch")
				: incoming - Math.max(0, cap - payroll);
		// Over the cap after it, it must send salary back: its bid stands only
		// if some trade it would still gain from does that - the players it
		// would miss least, until the salary matches (any of them, tradable
		// today or not: a price is what the market would pay over the weeks
		// ahead). The players it sends are part of what it pays, so its bid is
		// still its use for the package; a team no such trade suits doesn't
		// bid.
		const use = this.useOfNow(tid, a, h);
		const uses = this.usesOf(tid, h);
		const fillers: Player[] = [];
		let sent = 0;
		for (const p of [...h.players].sort(
			(x, y) => uses.get(x.pid)! - uses.get(y.pid)! || x.pid - y.pid,
		)) {
			if (sent >= need) {
				break;
			}
			fillers.push(p);
			sent += contractOf(p).amount;
		}
		if (sent < need) {
			return undefined;
		}
		const net =
			this.value(
				tid,
				this.swappedFrom(h, { players: fillers, picks: [] }, a),
				[],
				tradedAwayCount(fillers),
			) - this.value(tid, this.swappedFrom(h, none, none));
		return { use, net };
	}

	// A package's market price: each piece at what the league would pay for
	// it (leagueBidNow), a pick in a later draft at least what it will fetch
	// once its draft is next (pickFloorNow) - what it fetches sold piece by
	// piece, as a team can always sell it; a piece nobody would take, no
	// price. Whole, by the keenest teams' bids for all of it, a first sent
	// with players nobody bid for lost what it fetches alone: in the owner's
	// League 27, Boston's 2031 first (0.06 alone, 0.02 of use to it) and Ron
	// Harper Jr. and Amari Williams fetched 0.02 together, and Boston gave
	// them and two seconds for Luke Kennard (31, 51/51) as if the first cost
	// nothing (2026-11-21).
	priceNow(a: Holdings, not: readonly number[]) {
		let sum = 0;
		for (const one of piecesOf(a)) {
			const each = this.piecePriceNow(one, not);
			if (each === Number.NEGATIVE_INFINITY) {
				return each;
			}
			sum += each;
		}
		return sum;
	}

	// At a market moment, what each player would really fetch
	// (smartSettings.realPrices): set as it opens, gone when it is over.
	realPrices: RealPrices | undefined;

	// One piece's market price (priceNow).
	piecePriceNow(one: Holdings, not: readonly number[]) {
		const p = one.players[0];
		const real = p && this.realPrices?.priceOf(p.pid, not);
		if (real !== undefined) {
			return real;
		}
		const bid = this.leagueBidNow(one, not);
		const dp = one.picks[0];
		if (dp) {
			const floor = this.pickFloorNow(dp);
			if (floor > 0) {
				return Math.max(bid, floor);
			}
		}
		return bid;
	}

	// The draft whose picks are next to be made.
	private nextDraft() {
		return g.get("season") + (g.get("phase") >= PHASE.DRAFT ? 1 : 0);
	}

	// What a pick in a later draft is worth to any team holding it: what a
	// pick where its team is expected to finish fetches in the next draft
	// now, discounted for the seasons until its own draft - a team can always
	// keep it and sell it then. Without it, a pick several drafts away sold
	// for a tenth of what it would fetch once its draft came (the title
	// chances it brings fall outside the seasons the outlook sees), and a GM
	// gave every first it had for veterans. 0 for the next draft's picks.
	pickFloorNow(dp: DraftPick) {
		const next = this.nextDraft();
		if (typeof dp.season !== "number") {
			return 0;
		}
		const asRookie = this.rookieFloorNow(dp);
		if (dp.season <= next || dp.pick > 0) {
			return asRookie ?? 0;
		}
		const slots = this.slotPricesNow(dp.round);
		if (!slots) {
			return asRookie ?? 0;
		}
		const weights = finishWeights(this.outlook, dp);
		let price = 0;
		for (const [k, w] of weights.entries()) {
			price += w * (slots[k] ?? 0);
		}
		return Math.max(asRookie ?? 0, PATIENCE ** (dp.season - next) * price);
	}

	// The next draft's picks in a round, priced, by where each team is
	// expected to finish: decreasing (a better finish never fetches more),
	// place by place in between: the whole league's bids, worked out once a
	// view for each draft.
	private slotPricesNow(round: number) {
		const tables = this.tables;
		const next = this.nextDraft();
		if (tables.slotsDraft !== next) {
			tables.slots = new Map();
			tables.slotsDraft = next;
		}
		let slots = tables.slots!.get(round);
		if (!slots) {
			const timer = mark();
			const rows: { x: number; p: number }[] = [];
			for (const tid of this.outlook.teams.keys()) {
				for (const dp of this.heldNow(tid).picks) {
					if (dp.season === next && dp.round === round) {
						const p = this.leagueBidNow({ players: [], picks: [dp] }, [tid]);
						if (Number.isFinite(p)) {
							rows.push({ x: expectedPlace(this.outlook, dp), p });
						}
					}
				}
			}
			slots = decreasingAt(rows, this.outlook.numTeams);
			tables.slots!.set(round, slots);
			lap("slot prices", timer);
		}
		return slots;
	}

	// THE LEAGUE'S BID for one player or pick: the second-highest real bid
	// of all teams other than `not` (bidNow: its use, where it could take it
	// under the trade rules) - read keenest first by each team's rough want
	// (its roster not cut, about the most its real bid can be), until no team
	// left could beat the second; none able to take it, no price. Set by the
	// six most valuable franchises alone, a star whose salary none of them
	// could send back had no price, and his team sold him at his use to it:
	// in a replay of the owner's League 27, Indiana Tyrese Haliburton (27,
	// 67) for Desmond Bane and a 2032 first, Denver Nikola Jokić (32, 76)
	// for four players and no picks (owner, 2026-11-21: "Should not be
	// capped at just top 6 ... I want the engine to be fluid and natural").
	private leagueBidNow(a: Holdings, not: readonly number[]) {
		const key = `${not.join(",")}|${a.players.map((p) => p.pid).join(",")}|${a.picks.map((dp) => dp.dpid).join(",")}`;
		const had = this.leagueBids.get(key);
		if (had !== undefined) {
			return had;
		}
		const pieceKey = this.keyOf(a);
		let roughs = this.roughs.get(pieceKey);
		if (!roughs) {
			roughs = new Map();
			this.roughs.set(pieceKey, roughs);
		}
		const wants: { tid: number; rough: number }[] = [];
		for (const tid of this.outlook.teams.keys()) {
			if (!not.includes(tid)) {
				const h = this.heldNow(tid);
				const had = roughs.get(tid);
				let rough = had?.rough;
				if (!had || had.h !== h || !sameBidInputs(had.inputs, h, a)) {
					rough = this.roughUseOfNow(tid, a, h);
					roughs.set(tid, { rough, h, inputs: bidInputs(h, a) });
				}
				wants.push({ tid, rough: rough! });
			}
		}
		wants.sort((x, y) => y.rough - x.rough || x.tid - y.tid);
		let first = Number.NEGATIVE_INFINITY;
		let second = Number.NEGATIVE_INFINITY;
		for (const { tid, rough } of wants) {
			if (second > Number.NEGATIVE_INFINITY && rough <= second) {
				break;
			}
			const bid = this.bidNow(tid, a);
			if (bid > first) {
				second = first;
				first = bid;
			} else if (bid > second) {
				second = bid;
			}
		}
		const price = second > Number.NEGATIVE_INFINITY ? second : first;
		this.leagueBids.set(key, price);
		return price;
	}

	async price(a: Holdings, not: readonly number[]) {
		// Every team's bid counts: every team read as it stands.
		for (const tid of this.outlook.teams.keys()) {
			await this.holdingsOf(tid);
		}
		if (a.picks.length > 0) {
			await this.classPrices();
		}
		for (const tid of this.outlook.teams.keys()) {
			if (!not.includes(tid)) {
				await ensureRetention(this.outlook, a.players, tid);
			}
		}
		return this.priceNow(a, not);
	}

	// A team's change in worth from giving `out` and getting `inn` (from
	// `partner`): its goal, and what it gives at least its market price -
	// what it gets too, as far as it keeps it once its roster is cut to the
	// limit (a player it must release it can't sell), but of what it gets
	// from another team only its picks (boughtAtUse; a drafted prospect is
	// priced whole - the draft goes by the share of it a team can be sure of,
	// sureWorthNow).
	dealWorthNow(
		tid: number,
		partner: number,
		out: Holdings,
		inn: Holdings,
		h = this.heldNow(tid),
	) {
		const { goal, got, given, flip } = this.dealPartsNow(
			tid,
			partner,
			out,
			inn,
			h,
		);
		return goal + got - given - flip;
	}

	// The roster a deal would really leave a team with, whom it lets go looked at
	// again as on its own (settle): searched for on the decisions of the roster
	// it has, a deal reads up to 0.04 of a title worse than it is, 0.003 at the
	// mean of 160 swaps. Read so from then on; too slow for every offer tried
	// (75 rosters played each), it is for the ones a day comes down to. Not for
	// a team with picks of this draft: they are decided on as pieces it would
	// get in what it holds too (letGo), so its own roster isn't looked at again
	// with them either.
	private settlesDeals(tid: number) {
		const own = this.holdings.get(tid);
		return !own || own.sig === own.base.sig;
	}
	settleDeal(tid: number, out: Holdings, inn: Holdings) {
		if (!this.settlesDeals(tid)) {
			return;
		}
		const after = this.swappedFrom(this.heldNow(tid), out, inn);
		const gone = tradedAwayCount(out.players);
		this.valued(
			tid,
			...this.afterCuts(tid, after, [], gone),
			gone,
			false,
			true,
		);
	}

	// The same, its parts: the team's goal, the title chances it trades for
	// building toward others (`traded`), the premiums on what it gets and
	// gives, and the cost of flipping.
	dealPartsNow(
		tid: number,
		partner: number,
		out: Holdings,
		inn: Holdings,
		h = this.heldNow(tid),
	) {
		const after = this.swappedFrom(h, out, inn);
		const gone = tradedAwayCount(out.players);
		const goal = this.value(tid, after, [], gone) - this.value(tid, h);
		const [cut, owed] = this.afterCuts(tid, after, [], gone);
		const kept = new Set(cut.players);
		const keptIn = {
			players:
				smartSettings.boughtAtUse && partner >= 0
					? []
					: inn.players.filter((p) => kept.has(p)),
			picks: inn.picks,
		};
		const not = [tid, partner];
		const firsts = (x: Holdings) => {
			let sum = 0;
			for (const dp of x.picks) {
				if (dp.round === 1) {
					const price = this.piecePriceNow({ players: [], picks: [dp] }, not);
					sum += Number.isFinite(price) ? Math.max(0, price) : 0;
				}
			}
			return sum;
		};
		// Title chances as they stand given up, as far as the seasons it is
		// building toward make them good: worked out where they're asked for
		// (sureWorthNow), as it plays those seasons a second time.
		const tradedNow = () => {
			const stands =
				this.valued(tid, cut, owed, gone, true).asItStands! -
				this.valued(tid, h, [], 0, true).asItStands!;
			return Math.max(0, Math.min(-stands, goal - stands));
		};
		// A first given for a first is no first given up: what counts for more
		// is what the deal leaves it with, up or down. Each side of a swap
		// counted alone, at firstsKept against firstsBuff, a team turned down
		// the 5th pick for its 6th (the owner's league, 2028 draft).
		const firstsUp = firsts(inn) - firsts(out);
		const buffed =
			goal +
			firstsUp *
				(firstsUp > 0 ? smartSettings.firstsBuff : smartSettings.firstsKept);
		const given = this.premiumNow(tid, out, not, h);
		// What it gets is priced past its use to the team as it will stand -
		// in place of what it gives, not beside it (gotAsItWillStand).
		const base = smartSettings.gotAsItWillStand
			? this.swappedFrom(h, out, { players: [], picks: [] })
			: h;
		let got = this.premiumNow(tid, keptIn, not, base);
		if (
			smartSettings.valueForValue &&
			smartSettings.boughtAtUse &&
			partner >= 0 &&
			given > got
		) {
			const players = inn.players.filter((p) => kept.has(p));
			if (players.length > 0) {
				const all = this.premiumNow(
					tid,
					{ players, picks: inn.picks },
					not,
					base,
				);
				got += Math.min(Math.max(0, all - got), given - got);
			}
		}
		return {
			goal: buffed,
			get traded() {
				return tradedNow();
			},
			got,
			given,
			flip: smartSettings.flipCost * flipsIn(tid, out.players, inn.players),
		};
	}

	// What a deal gains a team counting on no more of the market's prices than
	// it can be sure of getting (smartSettings.premiumRealized): what it gets
	// past what it gives in price, past their use to it, at that share - and
	// what it gives up in price, in full. The same of the seasons it is
	// building toward, where they are to make good title chances it gives up
	// (smartSettings.builtRealized).
	sureWorthNow(
		tid: number,
		partner: number,
		out: Holdings,
		inn: Holdings,
		h = this.heldNow(tid),
	) {
		const { goal, traded, got, given, flip } = this.dealPartsNow(
			tid,
			partner,
			out,
			inn,
			h,
		);
		const net = got - given;
		return (
			goal -
			(1 / smartSettings.builtRealized - 1) * traded +
			(net > 0 ? smartSettings.premiumRealized * net : net) -
			flip
		);
	}

	async sureWorth(tid: number, partner: number, out: Holdings, inn: Holdings) {
		await this.dealWorth(tid, partner, out, inn);
		return this.sureWorthNow(tid, partner, out, inn);
	}

	// What the market would pay for a package past its use to the team
	// holding it - what it gives up selling below market, or gains buying
	// below it - as far as the team can still get that price. A player whose
	// deal ends this season can be sold only until it does, and after it
	// only if he stays: his part counts as far as he stays with the team.
	// Counted whole, a team losing a player for nothing held out for a price
	// it could never get: in League 7, Otto Porter Jr. (0.25 to stay) was
	// priced at 0.67 titles against 0.03 to PHO, and no offer was enough;
	// in League 6, Cam Reddish (none) turned down four players for a price
	// of 0.25 against 0.004, and Mudiay (0.01) D'Angelo Russell.
	// A package's market price as premiumNow counts it: piece by piece
	// (priceNow), a piece nobody would take at its use to the team. Where a
	// package had no price whole, a first sent with salary nobody else could
	// absorb went at its bare use: in League 12 runs Dallas a 2024 first
	// (priced 0.31, of use 0.02 to it) with two players on the minimum for
	// Aaron Nesmith (42/58), Chicago two firsts (0.38 each) with Jabari Brown
	// for Marvin Bagley.
	packagePriceNow(
		tid: number,
		x: Holdings,
		not: readonly number[],
		h = this.heldNow(tid),
	) {
		let sum = 0;
		for (const one of piecesOf(x)) {
			const each = this.piecePriceNow(one, not);
			sum +=
				each > Number.NEGATIVE_INFINITY ? each : this.useOfNow(tid, one, h);
		}
		return sum;
	}

	private premiumNow(
		tid: number,
		a: Holdings,
		not: readonly number[],
		h: Holdings,
	) {
		const over = (x: Holdings) =>
			Math.max(
				0,
				this.packagePriceNow(tid, x, not, h) - this.useOfNow(tid, x, h),
			);
		const whole = over(a);
		if (!(whole > 0)) {
			return 0;
		}
		const season = g.get("season");
		let premium = whole;
		for (const p of a.players) {
			if (contractOf(p).exp > season) {
				continue;
			}
			const kept = this.keptChanceNow(tid, p);
			if (kept >= 1) {
				continue;
			}
			const alone =
				a.players.length === 1 && a.picks.length === 0
					? whole
					: over({ players: [p], picks: [] });
			premium -= (1 - kept) * alone;
		}
		return Math.max(0, premium);
	}

	// A team's chance of still having a player once his contract runs out:
	// his chance of being willing to re-sign with it, and whether it would
	// re-sign him at his market salary itself, as its own outlook decides
	// (letGo - each of his halves on its own, where his future is split). By
	// his willingness alone, a team that would never pay his ask held out
	// for a price it could not get after the deadline: in a random-players
	// league Cincinnati turned down nine offers for a 25-year-old 69 on a
	// rookie deal, counting him 89% kept, and he signed with St. Louis for
	// $36.3M a year (2026-11-21).
	keptChanceNow(tid: number, p: Player) {
		const stay = this.outlook.retention.get(retentionKey(p.pid, tid)) ?? 1;
		const own = this.holdings.get(tid);
		const known = this.letGo.get(tid);
		if (
			!own ||
			!known ||
			known.sig !== own.base.sig ||
			!own.h.players.some((x) => x.pid === p.pid)
		) {
			return stay;
		}
		const whole = known.known.decisions.get(`vet:${p.pid}`);
		if (whole) {
			return whole.gone ? 0 : stay;
		}
		const halves = [0, 1]
			.map((half) => known.known.decisions.get(`vet:${p.pid}:${half}`))
			.filter((d) => d !== undefined);
		if (halves.length === 0) {
			return stay;
		}
		return (stay * halves.filter((d) => !d.gone).length) / halves.length;
	}

	async dealWorth(tid: number, partner: number, out: Holdings, inn: Holdings) {
		await ensureRetention(this.outlook, inn.players, tid);
		await this.holdingsOf(tid);
		await this.price(inn, [tid, partner]);
		await this.price(out, [tid, partner]);
		return this.dealWorthNow(tid, partner, out, inn);
	}

	// A buyer's real offer for what a seller gives: its players and nearest
	// picks, the seller's favourite first, as many as still leave it better
	// off by its goal, within the trade rules on salary (what it would miss
	// least added to match), and good for it by its full worth - or
	// nothing. The market's offers, and the trade screens' (smartCpu/
	// screens.ts) - there with what the seller is after, if it said.
	// The players a buyer adds to an offer to send back the salary the trade
	// rules need, up to offerSize + fillers pieces in all: of the ways it
	// could - its players it would miss least first, those it would miss
	// least for each dollar they send first, or the one contract it would
	// miss least that does it alone - the one that leaves it best off, or
	// none that work. Least missed first alone, it sent minimum contracts
	// that never added up to a big salary: at one moment of the owner's
	// League 13, 124 of 296 offers had no legal way to match, and every
	// contender but one had none for Karl-Anthony Towns ($30.9M, 11% to
	// re-sign with San Antonio, worth nothing to it and 0.06 to 0.17 of a
	// title to each of them) - as Kevin Durant, Greg Monroe and Ryan
	// Anderson left their losing teams for nothing when their deals ran out
	// (2026-11-20).
	fillSalary(
		buyer: number,
		held: Holdings,
		out: Holdings,
		offer: Holdings,
		allowed: (p: Player) => boolean,
		matches: (o: Holdings) => boolean,
		sellerMayTake: (o: Holdings) => boolean,
	): Holdings | undefined {
		const s = smartSettings;
		const most = s.offerSize + s.fillers;
		const uses = this.usesOf(buyer, held);
		const use = (p: Player) => uses.get(p.pid)!;
		const pay = (p: Player) => Math.max(1, contractOf(p).amount);
		const rest = held.players.filter(
			(x) => allowed(x) && !offer.players.some((y) => y.pid === x.pid),
		);
		const pieces = (o: Holdings) => o.players.length + o.picks.length;
		const greedy = (order: readonly Player[]) => {
			let o = offer;
			for (const p of order) {
				if (matches(o) || pieces(o) >= most) {
					break;
				}
				const next = plus(o, p);
				if (sellerMayTake(next)) {
					o = next;
				}
			}
			return matches(o) ? o : undefined;
		};
		const byUse = [...rest].sort((a, b) => use(a) - use(b) || a.pid - b.pid);
		const ways = [greedy(byUse)];
		if (s.fillByDollar) {
			ways.push(
				greedy(
					[...rest].sort(
						(a, b) => use(a) / pay(a) - use(b) / pay(b) || a.pid - b.pid,
					),
				),
			);
			if (pieces(offer) < most) {
				const single = byUse.find(
					(p) => matches(plus(offer, p)) && sellerMayTake(plus(offer, p)),
				);
				if (single) {
					ways.push(plus(offer, single));
				}
			}
		}
		const found = ways.filter((o): o is Holdings => o !== undefined);
		if (found.length <= 1) {
			return found[0];
		}
		let best = found[0]!;
		let bestValue = Number.NEGATIVE_INFINITY;
		for (const o of found) {
			const v = this.value(
				buyer,
				this.swappedFrom(held, o, out),
				[],
				tradedAwayCount(o.players),
			);
			if (v > bestValue) {
				best = o;
				bestValue = v;
			}
		}
		return best;
	}

	async offerFrom(
		buyer: number,
		seller: number,
		out: Holdings,
		ask?: OfferAsk,
		// The market's test of a deal for the buyer (offerClears): its worth,
		// sure worth and margin of error.
		clears?: OfferClears,
	) {
		const s = smartSettings;
		await ensureRetention(this.outlook, out.players, buyer);
		const held = await this.holdingsOf(buyer);
		const m1 = mark();
		const allowed = (p: Player) =>
			smartTradable(p) && (ask?.allowed?.(p) ?? true);
		// Its players and its nearest picks (as NBA teams pay: a deal
		// without picks was every one of the GM's first 72), best for the
		// seller first - all its players, when the seller says what it is
		// after. Best as the seller counts a deal (dealWorthNow): its use for
		// a piece, or the market's price if more. Ranked by its use alone, a
		// seller out of the race - whose use for nearly anything is about
		// nothing - was offered whatever came first: in League 7 the best
		// teams paid for stars with filler while their young players and
		// picks stayed home.
		// (What dealWorth reads first, read once for the whole offer: the
		// teams that set prices and the draft classes don't change while it
		// is made, and read for each piece they were 40% of a moment.)
		const none = { players: [], picks: [] };
		await this.classPrices();
		await this.holdingsOf(seller);
		const sellerHeld = this.heldNow(seller);
		const givenOut =
			smartSettings.valueForValue && smartSettings.boughtAtUse
				? this.premiumNow(seller, out, [seller, buyer], sellerHeld)
				: 0;
		// At a market moment, by the seller's rough read of each player, the
		// scan's (a fifth of a moment's time went on reading each in full, to
		// rank them only).
		const real = this.realPrices;
		const roughly = (p: Player) => {
			const a = { players: [p], picks: [] };
			const use = this.roughUseOfNow(seller, a, sellerHeld);
			const price = this.piecePriceNow(a, [seller, buyer]);
			return use + Math.min(Math.max(0, price - use), givenOut);
		};
		const toSeller = async (a: Holdings) => {
			for (const tid of this.outlook.teams.keys()) {
				if (tid !== buyer) {
					await ensureRetention(this.outlook, a.players, tid);
				}
			}
			// And value for value: a player's price past his use to it, as far
			// as it makes up for the price it gives (the pieces' prices are the
			// same whoever they are offered for; the deal's whole worth for
			// each piece was half again a moment's time).
			const worth = this.dealWorthNow(seller, buyer, none, a);
			if (givenOut > 0 && a.players.length > 0) {
				const premium = this.premiumNow(
					seller,
					{ players: a.players, picks: [] },
					[seller, buyer],
					sellerHeld,
				);
				return worth + Math.min(premium, givenOut);
			}
			return worth;
		};
		const scored: { x: Player | DraftPick; v: number }[] = [];
		for (const p of held.players.filter(allowed)) {
			scored.push({
				x: p,
				v: real ? roughly(p) : await toSeller({ players: [p], picks: [] }),
			});
		}
		scored.sort((a, b) => b.v - a.v);
		const candidates: { x: Player | DraftPick; v: number }[] = ask
			? scored
			: scored.slice(0, s.offerCandidates);
		for (const dp of [...held.picks]
			.sort(
				(a, b) =>
					(a.season as number) - (b.season as number) ||
					a.round - b.round ||
					a.dpid - b.dpid,
			)
			.slice(0, s.offerPicks)) {
			candidates.push({
				x: dp,
				v: await toSeller({ players: [], picks: [dp] }),
			});
		}
		candidates.sort((a, b) => b.v - a.v);
		lap("offer: scoring", m1);
		const m2 = mark();
		// Within the trade rules on salary: the seller takes in no more than
		// they let it, and the buyer sends back as much as they make it.
		const taken = salaryOf(out.players);
		const sellerPayroll = await this.tradePayroll(seller);
		const buyerPayroll = await this.tradePayroll(buyer);
		const sellerMayTake = (o: Holdings) =>
			salaryRulesAllow(seller, sellerPayroll, salaryOf(o.players), taken);
		const buyerMatches = (o: Holdings) =>
			salaryRulesAllow(buyer, buyerPayroll, taken, salaryOf(o.players));
		// Searching, the goal alone (the full worth is checked below). Its
		// holdings are read, and what it would get has its chance of
		// staying with it (its want, above).
		const gains = (o: Holdings) =>
			this.value(
				buyer,
				this.swappedFrom(held, o, out),
				[],
				tradedAwayCount(o.players),
			) -
				this.value(buyer, held) >
			0;
		let offer: Holdings = { players: [], picks: [] };
		let order = candidates;
		// The salary first, then what the seller wants most on top, while it
		// still gains - as a GM builds a trade for a big contract around the
		// salary it must send.
		const salaryFirst = () => {
			const most = s.offerSize + s.fillers;
			let o = this.fillSalary(
				buyer,
				held,
				out,
				{ players: [], picks: [] },
				allowed,
				buyerMatches,
				sellerMayTake,
			);
			if (!o || !gains(o)) {
				return { offer: o, gains: false };
			}
			for (const { x } of order) {
				if (o.players.length + o.picks.length >= most) {
					break;
				}
				if (
					"pid" in x
						? o.players.some((y) => y.pid === x.pid)
						: o.picks.some((y) => y.dpid === x.dpid)
				) {
					continue;
				}
				const next = plus(o, x);
				if (sellerMayTake(next) && buyerMatches(next) && gains(next)) {
					o = next;
				}
			}
			return { offer: o, gains: true };
		};
		if (ask) {
			// What the seller is after first: the first of `lead` it would
			// give (none, no offer), then any of `next`.
			const rank = ask.rank;
			const lead = ask.lead;
			const first = lead
				? (rank
						? [...candidates].sort((a, b) => rank(b.x) - rank(a.x) || b.v - a.v)
						: candidates
					).find(
						({ x }) =>
							lead(x) && sellerMayTake(plus(offer, x)) && gains(plus(offer, x)),
					)
				: undefined;
			if (lead && !first) {
				offerStats.tried += 1;
				offerStats.empty += 1;
				lap("offer: greedy", m2);
				return undefined;
			}
			if (first) {
				offer = plus(offer, first.x);
			}
			order = [
				...candidates.filter((c) => c !== first && ask.next?.(c.x)),
				...candidates.filter((c) => c !== first && !ask.next?.(c.x)),
			];
		}
		for (const { x } of order) {
			if (offer.players.length + offer.picks.length >= s.offerSize) {
				break;
			}
			const next = plus(offer, x);
			if (sellerMayTake(next) && gains(next)) {
				offer = next;
			}
		}
		offerStats.tried += 1;
		if (offer.players.length === 0 && offer.picks.length === 0) {
			offerStats.empty += 1;
			lap("offer: greedy", m2);
			return undefined;
		}
		// Short of salary to send back: as many of its players as the rules
		// need (as NBA teams fill a trade), if it still gains - those that
		// cost it least for the salary they send (smartSettings.
		// fillByDollar), the cheapest way it has of making the salaries work.
		if (!buyerMatches(offer)) {
			let filled = this.fillSalary(
				buyer,
				held,
				out,
				offer,
				allowed,
				buyerMatches,
				sellerMayTake,
			);
			// What it would pay already spent, the salary on top was more than
			// he is worth to it: the salary first, then what the seller wants
			// most on top, while it still gains - as a GM builds a trade for a
			// big contract around the salary it must send.
			if (s.fillByDollar && !ask && !(filled && gains(filled))) {
				const first = salaryFirst();
				filled = first.gains ? first.offer : (filled ?? first.offer);
			}
			if (!filled) {
				offerStats.cantMatch += 1;
				lap("offer: greedy", m2);
				return undefined;
			}
			offer = filled;
			if (!gains(offer)) {
				offerStats.fillersTooDear += 1;
				lap("offer: greedy", m2);
				return undefined;
			}
		}
		lap("offer: greedy", m2);
		// Its full worth first: most offers fail there (172 of 299 at a moment
		// of the owner's League 13), and the trade rules' check reads the
		// database.
		const m3 = mark();
		let inn = offer;
		if (clears && s.offerClears && !ask) {
			const cleared = await this.clearingOffer(
				buyer,
				seller,
				out,
				offer,
				() =>
					buyerMatches({ players: [], picks: [] })
						? undefined
						: salaryFirst().offer,
				candidates,
				(o) => buyerMatches(o) && sellerMayTake(o),
				clears,
			);
			if (!cleared) {
				offerStats.buyerSaysNo += 1;
				lap("offer: checks", m3);
				return undefined;
			}
			inn = cleared;
		} else if ((await this.dealWorth(buyer, seller, inn, out)) <= 0) {
			offerStats.buyerSaysNo += 1;
			lap("offer: checks", m3);
			return undefined;
		}
		const legal = await summary([
			{
				tid: buyer,
				pids: offer.players.map((p) => p.pid),
				dpids: offer.picks.map((dp) => dp.dpid),
				pidsExcluded: [],
				dpidsExcluded: [],
			},
			{
				tid: seller,
				pids: out.players.map((p) => p.pid),
				dpids: out.picks.map((dp) => dp.dpid),
				pidsExcluded: [],
				dpidsExcluded: [],
			},
		]);
		if (legal.warning) {
			offerStats.illegal += 1;
			lap("offer: checks", m3);
			return undefined;
		}
		lap("offer: checks", m3);
		return { offer: inn };
	}

	// The offer a buyer would make in the market (smartSettings.offerClears):
	// the way it built one cut back, the piece the seller wants least first
	// (as the rules let it go), to the most it could give that clears
	// `clears` for the buyer - found by halving, each try a franchise value
	// or two; and where that leaves the seller nothing, the salary first
	// instead (`second`), the better for the seller of the two. None
	// clearing, none.
	private async clearingOffer(
		buyer: number,
		seller: number,
		out: Holdings,
		first: Holdings,
		second: () => Holdings | undefined,
		ranked: readonly { x: Player | DraftPick; v: number }[],
		legal: (o: Holdings) => boolean,
		clears: OfferClears,
	) {
		const id = (x: Player | DraftPick) =>
			"pid" in x ? `p${x.pid}` : `d${x.dpid}`;
		const wanted = new Map(ranked.map((c) => [id(c.x), c.v]));
		// Each piece the rules let go, the one the seller wants least first.
		const cutBack = (w: Holdings) => {
			const chain = [w];
			for (;;) {
				const now = chain.at(-1)!;
				const least = [...now.players, ...now.picks].sort(
					(a, b) =>
						(wanted.get(id(a)) ?? Number.NEGATIVE_INFINITY) -
						(wanted.get(id(b)) ?? Number.NEGATIVE_INFINITY),
				);
				let next: Holdings | undefined;
				for (const x of least) {
					const without = minus(now, x);
					if (
						without.players.length + without.picks.length > 0 &&
						legal(without)
					) {
						next = without;
						break;
					}
				}
				if (!next) {
					return chain;
				}
				chain.push(next);
			}
		};
		const clearsFor = async (w: Holdings) => {
			const worth = await this.dealWorth(buyer, seller, w, out);
			const sure = this.sureWorthNow(buyer, seller, w, out);
			const margin = this.marginNow(buyer, w, out);
			const ok = clears(buyer, worth, sure, margin);
			for (const watch of offerWatchers) {
				watch({ buyer, seller, offer: w, worth, sure, margin, clears: ok });
			}
			return ok;
		};
		// The most it could give that clears: the fewest pieces cut. Nothing
		// where all of it wouldn't be enough for the seller, as less won't be.
		const most = async (w: Holdings) => {
			if (!((await this.dealWorth(seller, buyer, out, w)) > 0)) {
				return undefined;
			}
			const chain = cutBack(w);
			if (await clearsFor(chain[0]!)) {
				return chain[0]!;
			}
			let lo = 1;
			let hi = chain.length - 1;
			if (hi < lo || !(await clearsFor(chain[hi]!))) {
				return undefined;
			}
			while (lo < hi) {
				const mid = Math.floor((lo + hi) / 2);
				if (await clearsFor(chain[mid]!)) {
					hi = mid;
				} else {
					lo = mid + 1;
				}
			}
			return chain[lo]!;
		};
		const one = await most(first);
		const oneWorth = one
			? await this.dealWorth(seller, buyer, out, one)
			: Number.NEGATIVE_INFINITY;
		if (oneWorth > 0) {
			return one;
		}
		const other = second();
		if (!other || this.keyOf(other) === this.keyOf(first)) {
			return one;
		}
		const two = await most(other);
		const twoWorth = two
			? await this.dealWorth(seller, buyer, out, two)
			: Number.NEGATIVE_INFINITY;
		return twoWorth > oneWorth ? two : one;
	}

	// THE MARKET: the best real offer for `out` from the CPU teams (not
	// `seller`, not `not`): each its own players, as many as still leave it
	// better off by its own worth, legal under the trade rules, and what that
	// offer is worth to the seller. The teams are asked keenest first - by
	// their use for it, or as the market ranks them (`among`: what each would
	// gain from it once it has sent back its salary) - for as long as one
	// could still beat the offers in hand: a team can give the seller no more
	// than its want for it past what the seller needs for it (his use to it,
	// and his price past that as far as it can still get it). That is only
	// about so - a team can send back what the seller makes more of than it
	// does - so the teams are asked down to the third best offer in hand, not
	// the second: as far as the seller would ask with the winner out of the
	// running (verdict, `beat` an offer in hand), so a buyer the market picks
	// is never turned down for an offer it passed over (an arena league with
	// the playoff scale on: a prospect sold for 0.006 of a title when a team
	// it never asked, its want 0.0005 past his need, offered 0.016).
	async bestRealOffer(
		seller: number,
		out: Holdings,
		not: number,
		// Teams that may not buy now.
		skip: ReadonlySet<number> = new Set(),
		among?: readonly { tid: number; want: number }[],
		// The market's test of a deal for a buyer (offerClears).
		clears?: OfferClears,
		// Only whether some team would beat this worth to the seller (a
		// human's offer): asked no further than one that does.
		beat?: number,
	) {
		const m0 = mark();
		let bidders = among;
		if (!bidders) {
			// Each CPU team's want for it once it has sent back its salary.
			await this.price(out, [seller]);
			const wants = [];
			for (const tid of this.outlook.teams.keys()) {
				if (tid !== seller && !this.humans.has(tid) && !skip.has(tid)) {
					await ensureRetention(this.outlook, out.players, tid);
					const m = this.matchedNow(tid, out);
					if (m) {
						wants.push({ tid, want: m.net });
					}
				}
			}
			bidders = wants.sort((a, b) => b.want - a.want || a.tid - b.tid);
		}
		await this.price(out, [seller]);
		const needs = -this.dealWorthNow(seller, -1, out, {
			players: [],
			picks: [],
		});
		lap("offer: wants", m0);
		let best: { buyer: number; worth: number; offer: Holdings } | undefined;
		// The next best offer's worth to the seller: what the winner must
		// beat (the market trims its offer to about that).
		let second = Number.NEGATIVE_INFINITY;
		// The three best worths in hand: asked down to the third. Not `beat`
		// among them: a bidder's want past what the seller needs is no bound
		// on what its offer is worth to the seller (the premiums on what it
		// gets count too), so with a human's offer as the third, the market
		// stopped short of the team that would really give more - in an arena
		// league a seller took a 63 for a 53 at 0.0054 of a title, when its
		// next bidder down offered 0.0062 (worth.test.ts, the market).
		const top: number[] = [];
		const inHand = (worth: number) => {
			top.push(worth);
			top.sort((a, b) => b - a);
			top.length = Math.min(top.length, 3);
		};
		for (const { tid: buyer, want } of bidders) {
			if (
				want - needs <= Math.max(0, top[2] ?? Number.NEGATIVE_INFINITY) ||
				(beat !== undefined && best && best.worth > beat)
			) {
				break;
			}
			if (
				buyer === not ||
				buyer === seller ||
				this.humans.has(buyer) ||
				skip.has(buyer)
			) {
				continue;
			}
			const made = await this.offerFrom(buyer, seller, out, undefined, clears);
			if (!made) {
				continue;
			}
			const inn = made.offer;
			const m3 = mark();
			const worth = await this.dealWorth(seller, buyer, out, inn);
			lap("offer: checks", m3);
			inHand(worth);
			if (!best || worth > best.worth) {
				if (best) {
					second = Math.max(second, best.worth);
				}
				best = { buyer, worth, offer: inn };
			} else {
				second = Math.max(second, worth);
			}
		}
		return best && { ...best, second };
	}

	// What a team says to a deal: how far it comes out ahead (> 0 is yes) -
	// by its worth, and not below the best real offer elsewhere for what it
	// gives up.
	async verdict(
		tid: number,
		partner: number,
		out: Assets,
		inn: Assets,
		{ market = true }: { market?: boolean } = {},
	) {
		const o = await this.assetsOf(out);
		const i = await this.assetsOf(inn);
		const worth = await this.dealWorth(tid, partner, o, i);
		if (
			!market ||
			worth <= 0 ||
			(o.players.length === 0 && o.picks.length === 0)
		) {
			return { worth, gain: worth };
		}
		const best = await this.bestRealOffer(
			tid,
			o,
			partner,
			new Set(),
			undefined,
			undefined,
			worth,
		);
		return {
			worth,
			best,
			gain: best ? Math.min(worth, worth - best.worth) : worth,
		};
	}
}
