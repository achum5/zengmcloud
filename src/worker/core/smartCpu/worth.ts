import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { DraftPick, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { getPayrollSeason } from "../../util/getPayrollSeason.ts";
import {
	amountOf,
	contractOf,
	draftedAs,
	lastSeasonOf,
} from "../realisticFrontOffice/contractOf.ts";
import summary from "../trade/summary.ts";
import { expectedFromCollege } from "../collegeLevel/draftClass.ts";
import { lap, mark, valueCount } from "./clock.ts";
import type { SearchStep } from "../../util/searchProgress.ts";
import { pieceId, type RealPrices } from "./realPrices.ts";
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
	DecisionsOver,
	ensureRetention,
	expectedPlace,
	finishWeights,
	raceAgain,
	seasonsOf,
	seasonsValue,
	type Seasons,
	PATIENCE,
	retentionKey,
	seasonWorths,
	stillToCome,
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
	// The small pieces a buyer looks at adding back to an offer it had to cut.
	addBack: 4,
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
	// WHAT IS STILL TO COME OF A PICK COUNTS ONCE MORE, to every team trading it -
	// given or got (SmartView.upsideOf). The seasons a team builds toward are played
	// with the role players it will have added (outlook.ts building), so what a
	// piece that is mostly expected to be a role player does for a team by then
	// all but vanishes, and with it the chance that it turns into more. A first
	// is all still to come: by its use and price alone a contender's 57 went for
	// two and a half late ones (owner, 2026-11-22). So is most of a prospect,
	// and until 2026-12-29 only firsts were made up for: Chicago gave two
	// 22-year-olds for a first four drafts away, Utah a 24-year-old for two,
	// their title chances down a tenth and a quarter. Now a pick counts by the
	// prospect it is expected to land, and a prospect against it, on what a deal
	// leaves a team with (comingCounts).
	// Set by where a star should go (owner, 2026-12-28): the Lakers, at 0.3%
	// to win the title, sell Killian Hayes (27, 70) for Milwaukee's next five
	// firsts - at 0.75 they don't. At 1.25 (and 1.9 to the team giving it) stars
	// went for less, each first dearer to the buyer and good for more to the
	// seller: Tyus Jones (32, 82) for four, not five and Devin Booker, Tre Mann
	// for one, not three, and Jordan Walsh (25, 73, signed for four seasons) for
	// two.
	upsideGot: 1,
	// To the team giving it: at 0.25 New Orleans gave six firsts for a 67,
	// Oklahoma City one for a 65 aged 30 with no shot at the title.
	upsideKept: 1.5,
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
	// A pick alone, in the auction for it, read between a few of its draft and
	// round (SmartView.pickUseNear) instead of in full for every team.
	picksNear: true,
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

// How far past what it must be a deal is for a team, in titles (over 0, it is
// a deal): by what it gains, what it can be sure of and its margin of error.
export type OfferClears = (
	tid: number,
	worth: number,
	sure: number,
	margin: number,
	// What it would give and get.
	give: Holdings,
	get: Holdings,
) => number;

// How many keys of rosters just valued are kept (SmartView.sigOf).
const SIGS_KEPT = 6;

// Something back from the seller (SmartView.sweetened): looked for where an
// offer is this close to a deal, from this many offers past the one the buyer
// could make, at most this many pieces, each the best of the few that do the
// most for the side that is short.
const SWEETEN_WITHIN = 0.05;
const SWEETEN_FROM = 3;
const SWEETENERS = 3;
const SWEETENERS_TRIED = 4;

const oneOf = (x: Player | DraftPick): Holdings =>
	"pid" in x ? { players: [x], picks: [] } : { players: [], picks: [x] };
const plus = (h: Holdings, x: Player | DraftPick): Holdings =>
	"pid" in x
		? { players: [...h.players, x], picks: h.picks }
		: { players: h.players, picks: [...h.picks, x] };

// A buyer's picks considered for an offer (smartSettings.offerPicks).
export const nearestPicks = (picks: readonly DraftPick[]) =>
	[...picks]
		.sort(
			(a, b) =>
				(a.season as number) - (b.season as number) ||
				a.round - b.round ||
				a.dpid - b.dpid,
		)
		.slice(0, smartSettings.offerPicks);

// A package's pieces, each alone.
const piecesOf = (h: Holdings): Holdings[] => [
	...h.players.map((p) => ({ players: [p], picks: [] })),
	...h.picks.map((dp) => ({ players: [], picks: [dp] })),
];

const pieceIn = (h: Holdings, x: Player | DraftPick) =>
	"pid" in x
		? h.players.some((p) => p.pid === x.pid)
		: h.picks.some((dp) => dp.dpid === x.dpid);

const minus = (h: Holdings, x: Player | DraftPick): Holdings =>
	"pid" in x
		? { players: h.players.filter((p) => p.pid !== x.pid), picks: h.picks }
		: { players: h.players, picks: h.picks.filter((dp) => dp.dpid !== x.dpid) };

// What a deal is worth to a team, past its use, for the picks it leaves it up or
// down: what is still to come of them counts once more, and more short than past
// (smartSettings.upsideGot, upsideKept). On what the deal leaves it with, not each
// side alone: a first for a first is nothing given up.
//
// Its players' stands against that and never past it: a prospect is what a first
// is hoped to become, so one given for picks takes from what they count for more,
// up to all of it, and one got for picks makes up for theirs. With no picks up or
// down there is nothing to stand against, and he is worth what he does for the
// team. Counted on his own as well, a star's team took a prospect's growth twice
// and his new team was out of it twice over: Detroit was to give Luka Dončić (30,
// 74) for a 24-year-old 60 and a 57 on $32M, and Indiana, whose title odds he
// doubled, had nothing left to add a first with (2026-12-30). Not counted at all,
// prospects went for firsts far off (2026-12-29).
const upsideCounts = (up: number) =>
	up * (up > 0 ? smartSettings.upsideGot : smartSettings.upsideKept);
export type Coming = { players: number; picks: number };
const NOTHING_COMING: Coming = { players: 0, picks: 0 };
export const comingCounts = (got: Coming, given: Coming) => {
	const picks = upsideCounts(got.picks - given.picks);
	const both = picks + upsideCounts(got.players - given.players);
	return picks > 0
		? helpers.bound(both, 0, picks)
		: helpers.bound(both, picks, 0);
};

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
	players.reduce((sum, p) => sum + amountOf(p), 0);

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

// A number for each thing a key is made of (SmartView.keyOf), and the
// characters a list of them is in a key.
type Numbers = Map<number, { a: number; b: number; id: number }[]>;
// Least first, where they stand: a team's few, mostly in order already.
const inOrder = (ids: number[]) => {
	for (let i = 1; i < ids.length; i++) {
		const id = ids[i]!;
		let j = i;
		while (j > 0 && ids[j - 1]! > id) {
			ids[j] = ids[j - 1]!;
			j -= 1;
		}
		ids[j] = id;
	}
	return ids;
};
const NUMBER_BITS = 15;
const numbersKey = (ids: readonly number[]) => {
	let key = String.fromCharCode(ids.length);
	for (const id of ids) {
		key += String.fromCharCode(
			id & ((1 << NUMBER_BITS) - 1),
			id >>> NUMBER_BITS,
		);
	}
	return key;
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
		amounts.push(amountOf(p));
		exps.push(lastSeasonOf(p));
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
	const season = getPayrollSeason();
	for (let i = 0; i < h.players.length; i++) {
		const p = h.players[i]!;
		if (
			p !== t.players[i] ||
			amountOf(p, season) !== t.amounts[i] ||
			lastSeasonOf(p) !== t.exps[i]
		) {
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
// played) and terms, and where each pick is - the team's, and the
// package's.
const bidInputs = (x: Holdings) => {
	const inputs: number[] = [];
	const season = getPayrollSeason();
	for (const p of x.players) {
		inputs.push(p.value, amountOf(p, season), lastSeasonOf(p));
	}
	for (const dp of x.picks) {
		inputs.push(dp.pick);
	}
	return inputs;
};
const sameInputs = (a: readonly number[], b: readonly number[]) =>
	a.length === b.length && a.every((x, i) => x === b[i]);

// What a team's read of a package is made on: what the team holds
// (SmartView.ownInputs), the package's own inputs, the race for the title, and
// for a pick of this draft who is left.
type ReadOn = {
	own: number;
	inputs: number[];
	race: number;
	board: number;
};
// How many packages' reads a view keeps, by every team and by one.
const ROUGHS_KEPT = 2_000;
const MATCHED_KEPT = 20_000;

// Prices against places (0 the best finish), as the best decreasing fit
// (pooling neighbours that rise), then at each place 0 to n - 1: between
// the nearest fitted places, and flat beyond the ends.
// Each place's the most of its own and any after it: whoever a pick can get,
// every pick before it can.
const mostFrom = (at: number[]) => {
	const most = [...at];
	for (let k = most.length - 2; k >= 0; k--) {
		most[k] = Math.max(most[k]!, most[k + 1]!);
	}
	return most;
};

// What each place of a class is worth, its prospects best first: a place takes
// as much of each as he is expected to be in the class, one after another, until
// it is full. With all of them sure to be in it, one each.
export const byPlace = <T extends { chance: number }>(
	inOrder: readonly T[],
	worth: (x: T) => number,
	places: number,
) => {
	const at: number[] = [];
	let filled = 0;
	let sum = 0;
	for (const x of inOrder) {
		let left = x.chance;
		while (left > 1e-9 && at.length < places) {
			const share = Math.min(left, 1 - filled);
			filled += share;
			left -= share;
			sum += share * worth(x);
			if (filled > 1 - 1e-9) {
				at.push(sum);
				filled = 0;
				sum = 0;
			}
		}
	}
	if (sum > 0 && at.length < places) {
		at.push(sum);
	}
	return at;
};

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
// `asItStands` only where it was asked for (valued). Each with the seasons it
// was read from, to be read again when the race for the title has changed
// (raceNow).
type Valued = {
	value: number;
	seasons: Seasons;
	asItStands?: number;
	standing?: Seasons;
	race: number;
	// Whom it lets go of this roster, once looked at again (settleDeal), and the
	// race (SmartView.race) that was in.
	settled?: LetGoDecisions;
	settledIn?: number;
};

// Who a team deals with: one team, or in a trade of three or more the one each
// piece comes from or goes to.
export type Partner = number | ((x: Player | DraftPick) => number);
const partnerFor = (partner: Partner, x: Player | DraftPick) =>
	typeof partner === "number" ? partner : partner(x);

// The teams whose bids for a package's pieces don't count, or whose for each.
type NotBidding =
	| readonly number[]
	| ((x: Player | DraftPick) => readonly number[]);

// Who makes no bid for what a team gives up: it, and the team it goes to.
const notBiddingOut = (tid: number, partner: Partner): NotBidding =>
	typeof partner === "number"
		? [tid, partner]
		: (x: Player | DraftPick) => [tid, partner(x)];

// Who makes no bid for what a team gets in a deal: it, who it deals with, and
// any other team that is giving some of it up there (a trade of three teams or
// more). Bid on by the team sending him, at his use to it and with no salary to
// send back, a player was worth more to the next one than the same player
// straight from the one it deals with.
const notBidding = (tid: number, partner: Partner, inn: Holdings) => [
	...new Set([
		tid,
		...(typeof partner === "number"
			? [partner]
			: [...inn.players, ...inn.picks].map(partner)),
		...[...inn.players, ...inn.picks]
			.map((piece) => piece.tid)
			.filter((holder) => holder >= 0),
	]),
];

// A piece's worth to a team, in parts (partsNear).
export type NearParts = { use: number; past: number; coming: number };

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
		{
			sig: string;
			h: Holdings;
			terms: Terms;
			read: number;
			// When last seen to be all it holds (asItStands), and on these terms.
			at: number;
			termsAt: number;
			// What it holds besides its picks of this draft (letGo).
			base: Own;
		}
	>();
	// THE LEAGUE AS IT STANDS, by number: another each time a row of it is
	// written (Cache.writes), its payroll season turns or the draft's picks are
	// read afresh. What was read or checked at this one stands: a market day
	// asked a million times whether any player's contract had changed, and in all
	// but the few moments a trade is made nothing had been written (2026-12-29).
	private standing = 0;
	private standsOn: {
		cache?: typeof idb.cache;
		writes?: number;
		season?: number;
		read?: number;
	} = {};
	private asItStands() {
		const read = this.readNow();
		const { cache } = idb;
		const { writes } = cache;
		const season = getPayrollSeason();
		const on = this.standsOn;
		if (
			on.writes !== writes ||
			on.cache !== cache ||
			on.season !== season ||
			on.read !== read
		) {
			this.standsOn = { cache, writes, season, read };
			this.standing += 1;
		}
		return this.standing;
	}
	// THE DRAFT'S PICKS AS READ (classReadsOf): a pick of the draft is keyed by
	// the prospect it is read as by the team holding it, which changes with
	// each pick made. Counted up each time the class board changes, when a
	// team's own key is read again and the league's bids are forgotten.
	private boardSeen?: ClassBoard;
	private boardRead = 0;
	private readNow() {
		const board = this.outlook.classBoard;
		if (board) {
			board.wants ??= this.wantOf;
		}
		if (board !== this.boardSeen) {
			this.boardSeen = board;
			this.boardRead += 1;
			this.leagueBids.clear();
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
		// And how much of that is for what they are still to become
		// (stillToCome).
		coming?: Map<number, number[]>;
		// Who was in the pool for each, and the league as it stood when they were
		// last seen to be (asItStands).
		prospects?: Map<number, string>;
		classesAt?: number;
	} = {};
	// The league's bids (leagueBidNow), as the teams' holdings stand: forgotten
	// whenever a team's holdings change.
	private leagueBids = new Map<string, number>();
	// Each team's rough want for a package (leagueBidNow), and its bid as the
	// trade rules let it take it in (matchedNow), each kept with what it was
	// read on, read again if any of that has changed. A package is priced again
	// for every deal it is in, by the same teams, and most of them stand as they
	// did when another team has dealt or made its pick.
	private roughs = new Map<
		string,
		Map<number, { rough: number; on: ReadOn }>
	>();
	private matched = new Map<
		string,
		{ m: { use: number; net: number } | undefined; on: ReadOn }
	>();
	private readOn(tid: number, a: Holdings): ReadOn {
		return {
			own: this.ownInputs(tid),
			inputs: bidInputs(a),
			race: this.race,
			board: this.boardFor(a),
		};
	}
	private stillOn(on: ReadOn, tid: number, a: Holdings) {
		return (
			on.race === this.race &&
			on.own === this.ownInputs(tid) &&
			on.board === this.boardFor(a) &&
			sameInputs(on.inputs, bidInputs(a))
		);
	}
	// Counted up whenever a team's own inputs or holdings change.
	private owns = new Map<
		number,
		{ h: Holdings; inputs: number[]; at: number; n: number }
	>();
	private ownInputs(tid: number) {
		const h = this.heldNow(tid);
		const at = this.asItStands();
		const had = this.owns.get(tid);
		if (had && had.h === h) {
			if (had.at === at) {
				return had.n;
			}
			if (sameInputs(had.inputs, bidInputs(h))) {
				had.at = at;
				return had.n;
			}
		}
		const n = (had?.n ?? 0) + 1;
		this.owns.set(tid, { h, inputs: bidInputs(h), at, n });
		return n;
	}
	// (A pick of this draft is read by who is left.)
	private boardFor(a: Holdings) {
		return a.picks.some((dp) => isClassPick(this.outlook, dp))
			? this.boardRead
			: 0;
	}

	constructor(outlook: LeagueOutlook, humans: Iterable<number>) {
		this.outlook = outlook;
		this.humans = new Set(humans);
	}

	// A team's players and picks as they stand.
	async holdingsOf(tid: number): Promise<Holdings> {
		const at = this.asItStands();
		const stands = this.holdings.get(tid);
		if (stands?.at === at) {
			return stands.h;
		}
		const players = await idb.cache.players.indexGetAll("playersByTid", tid);
		const picks = (
			await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid)
		).filter((dp) => typeof dp.season === "number");
		const had = this.holdings.get(tid);
		const read = this.readNow();
		// The same players on the same terms, and the same picks read the same
		// way: what it held (keyOf would be the same).
		if (had && had.read === read && sameTerms({ players, picks }, had.terms)) {
			had.at = at;
			had.termsAt = at;
			return had.h;
		}
		const base = this.wantsWith(tid, { players, picks });
		const sig = this.keyOf({ players, picks }, [], tid);
		if (had && had.sig === sig) {
			had.read = read;
			had.at = at;
			had.termsAt = at;
			return had.h;
		}
		const h = { players, picks };
		this.holdings.set(tid, {
			sig,
			h,
			terms: termsNow(h),
			read,
			at,
			termsAt: at,
			base: base ?? { sig, h },
		});
		if (had) {
			this.forgetOwn(tid, had.base.sig !== (base?.sig ?? sig));
		}
		this.changes.set(tid, (this.changes.get(tid) ?? 0) + 1);
		this.pickAnchors.clear();
		this.leagueBids.clear();
		// It changes only as the team trades, and so what it holds.
		this.tradedAway.set(tid, await tradedAwayOf(tid));
		return h;
	}

	// Every team's.
	private async readAll() {
		const at = this.asItStands();
		if (this.allReadAt === at) {
			return;
		}
		for (const tid of this.outlook.teams.keys()) {
			await this.holdingsOf(tid);
		}
		this.allReadAt = at;
	}
	private allReadAt = -1;

	// How many times what each team holds has changed since the view was made:
	// a read of two teams stands while neither's has.
	private changes = new Map<number, number>();
	changesOf(tid: number) {
		return this.changes.get(tid) ?? 0;
	}

	// THE RACE AS IT STANDS: the title odds worked out again if rosters have
	// changed since they last were (raceAgain), and what every team makes of
	// everything with them. What each roster would be season by season stands
	// (Valued.seasons); only what that is worth against the others changes.
	race = 0;
	async raceNow() {
		if (!(await raceAgain(this.outlook))) {
			return false;
		}
		this.race += 1;
		// (Whom its picks of this draft are for goes by it too.)
		for (const [tid, own] of this.wants) {
			this.wants.set(tid, this.wantsOn(tid, own.sig, own.base));
		}
		this.boardSeen = undefined;
		this.margins.clear();
		this.uses.clear();
		this.pickUses.clear();
		this.leagueBids.clear();
		return true;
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
		this.pickUses.delete(tid);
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
		const at = this.asItStands();
		if (own && own.h === h) {
			if (
				own.termsAt === at ||
				(own.read === this.boardRead && sameTerms(h, own.terms))
			) {
				own.termsAt = at;
				return own.sig;
			}
			return this.keyOf(h, [], tid);
		}
		// A deal's rosters are each valued a few times in a row.
		const { sigs } = this;
		for (const x of sigs) {
			if (x.h === h && x.at === at && x.tid === tid) {
				return x.sig;
			}
		}
		const sig = this.keyOf(h, [], tid);
		sigs[this.nextSig] = { h, at, tid, sig };
		this.nextSig = (this.nextSig + 1) % SIGS_KEPT;
		return sig;
	}
	private sigs: { h: Holdings; at: number; tid: number; sig: string }[] = [];
	private nextSig = 0;

	// Holdings' key: the players on their terms, the picks where each is - one
	// of the draft's as the prospect it is read as by `tid` (classReadsOf) -
	// and money owed to players released. Each has a number of its own, two
	// characters of the key, and how many of each kind go before them: spelled
	// out, a key was 500 characters, made and looked up for every roster
	// valued.
	private keyOf(h: Holdings, dead: Dead = [], tid?: number) {
		const season = getPayrollSeason();
		const { players, picks } = h;
		const ids: number[] = [];
		for (const p of players) {
			ids.push(
				this.numberOf(
					this.playerNumbers,
					p.pid,
					amountOf(p, season),
					lastSeasonOf(p),
				),
			);
		}
		let key = numbersKey(inOrder(ids));
		ids.length = 0;
		const reads = this.outlook.classBoard
			? classReadsOf(this.outlook, picks, tid, players)
			: undefined;
		for (let i = 0; i < picks.length; i++) {
			const dp = picks[i]!;
			const read = reads?.[i];
			ids.push(
				this.numberOf(
					this.pickNumbers,
					dp.dpid,
					dp.pick,
					// (No read, read as nobody, or as him.)
					read === undefined ? -2 : (read?.pid ?? -1),
				),
			);
		}
		key += numbersKey(inOrder(ids));
		ids.length = 0;
		for (const d of dead) {
			ids.push(this.numberOf(this.deadNumbers, d.exp, d.amount, 0));
		}
		return key + numbersKey(ids);
	}
	// The numbers in the keys: each player's by his terms, each pick's by where
	// it is and whom it is read as, and money owed by how much until when.
	private playerNumbers: Numbers = new Map();
	private pickNumbers: Numbers = new Map();
	private deadNumbers: Numbers = new Map();
	private lastNumber = 0;
	private numberOf(numbers: Numbers, who: number, a: number, b: number) {
		let own = numbers.get(who);
		if (!own) {
			own = [];
			numbers.set(who, own);
		}
		for (const x of own) {
			if (x.a === a && x.b === b) {
				return x.id;
			}
		}
		this.lastNumber += 1;
		own.push({ a, b, id: this.lastNumber });
		return this.lastNumber;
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
		if (v !== undefined && v.race !== this.race) {
			v.race = this.race;
			v.value = seasonsValue(this.outlook, v.seasons, tid);
			if (v.standing) {
				v.asItStands = seasonsValue(this.outlook, v.standing, tid, true);
			}
		}
		if (
			v !== undefined &&
			!(stands && v.asItStands === undefined) &&
			!(again && v.settledIn !== this.race)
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
		let settledIn = v?.settledIn;
		let path = pathOf(settled ?? decided.letGo ?? recording, !stands);
		let seasons = v?.seasons ?? seasonsOf(path);
		let value = v?.value ?? seasonsValue(outlook, seasons, tid);
		// (Settling tries one roster after another: the seasons of the one kept.)
		const valueWith = (letGo: LetGoDecisions) => {
			const tried = seasonsOf(pathOf(letGo, true));
			return { value: seasonsValue(outlook, tried, tid), seasons: tried };
		};
		decided.after?.();
		if (recording) {
			recording.record = false;
			let known = recording;
			if (smartSettings.settleOwn && !trading && dead.length === 0) {
				({ known, value, seasons } = this.settle(
					known,
					{ value, seasons },
					valueWith,
				));
				settledIn = this.race;
				if (stands && known !== recording) {
					path = pathOf(known, false);
				}
			}
			this.letGo.set(tid, { sig: ownSig, known });
		} else if (again && settledIn !== this.race && decided.letGo) {
			({
				known: settled,
				value,
				seasons,
			} = this.settle(settled ?? decided.letGo, { value, seasons }, valueWith));
			settledIn = this.race;
			if (stands) {
				path = pathOf(settled, false);
			}
		}
		const standing = stands ? seasonsOf(path, true) : undefined;
		v = {
			value,
			seasons,
			asItStands: standing && seasonsValue(outlook, standing, tid, true),
			standing,
			race: this.race,
			settled,
			settledIn,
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
		{ value, seasons }: Pick<Valued, "value" | "seasons">,
		valueOf: (letGo: LetGoDecisions) => Pick<Valued, "value" | "seasons">,
	): { known: LetGoDecisions } & Pick<Valued, "value" | "seasons"> {
		// The decisions made the other way round on what is known now and found
		// no better, and those that were looked at where one that wasn't was
		// changed: any other nobody looks at makes the same of the roster.
		if (!(known.decisions instanceof Map)) {
			known = { ...known, decisions: new Map(known.decisions) };
		}
		const tried = new Set<{ gone: boolean; room: number }>();
		let looked: Set<string> | undefined;
		for (let round = 0; round < 10; round++) {
			let changed = false;
			for (const [key, was] of known.decisions) {
				// (As it is known now: one changed since may be on other terms.)
				const asKnown = known.decisions.get(key) === was;
				if (tried.has(was) || (asKnown && looked && !looked.has(key))) {
					continue;
				}
				const trying: LetGoDecisions = {
					decisions: new DecisionsOver(known.decisions, [
						[key, { ...was, gone: !was.gone }],
					]),
					record: false,
					addFresh: true,
					looked: new Set(),
				};
				const again = valueOf(trying);
				if (again.value > value + 1e-6) {
					known = {
						...trying,
						decisions: new Map(trying.decisions),
						looked: undefined,
					};
					({ value, seasons } = again);
					changed = true;
					tried.clear();
					looked = undefined;
				} else {
					tried.add(was);
					if (asKnown && !trying.looked!.has(key)) {
						looked = trying.looked;
					}
				}
			}
			if (!changed) {
				break;
			}
		}
		return { known, value, seasons };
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
			const decisions = new DecisionsOver(known.decisions);
			return {
				letGo: { decisions, record: false, addFresh: true },
				after: () => incoming.set(keyFor(only), new Map(decisions.own)),
			};
		}
		const decisions = new DecisionsOver(known.decisions);
		for (const a of arriving) {
			const key = keyFor(a);
			let added = incoming.get(key);
			if (!added) {
				const tried = new DecisionsOver(known.decisions);
				const withHim = this.swappedFrom(own.h, none, a);
				valueCount.n += 1;
				teamStrengths(
					this.outlook,
					tid,
					withHim.players,
					withHim.picks,
					undefined,
					undefined,
					{ decisions: tried, record: false, addFresh: true },
					true,
				);
				added = tried.own;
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
			x.players.filter((p) => lastSeasonOf(p) >= first);
		const most = g.get("maxRosterSize");
		let now = h;
		let owed = dead;
		if (h.players.length <= most) {
			return [now, owed];
		}
		let signed = signedNow(now);
		while (signed.length > most) {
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
		await this.readAll();
		await this.classPrices(step);
	}

	// Each coming draft's prospects priced as rookies on the deal of the slot
	// they would go at (by value), best first - what a pick there fetches as
	// the player it becomes (picksAsRookies), by the whole league's bids.
	// Each class kept while it is the same: in the draft, each pick takes one
	// out of it.
	async classPrices(step?: SearchStep) {
		if (!smartSettings.picksAsRookies) {
			return;
		}
		const { tables } = this;
		// Nothing written since: the classes are as they were.
		if (tables.classes && tables.classesAt === this.asItStands()) {
			return;
		}
		await this.readAll();
		const next = this.nextDraft();
		const underWay = g.get("phase") === PHASE.DRAFT;
		const inPool = Map.groupBy(
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED),
			(p) => p.draft.year,
		);
		const seasons = [...new Set([...inPool.keys(), next])].filter(
			(season) =>
				season >= next - (underWay ? 1 : 0) &&
				(season <= next || !smartSettings.laterPicksByNextClass),
		);
		const classes = (tables.classes ??= new Map());
		const coming = (tables.coming ??= new Map());
		const priced = (tables.prospects ??= new Map());
		for (const [k, season] of seasons.entries()) {
			const pool = inPool.get(season) ?? [];
			const key = pool
				.map((p) => `${p.pid}:${p.value}`)
				.sort()
				.join(",");
			if (priced.get(season) === key) {
				continue;
			}
			step?.(k, seasons.length);
			const timer = mark();
			// Those still at school who are expected in it, each by his chance of
			// it: read as only those already in the pool, a league's next class
			// was the eight from overseas, and no pick past the 8th of any draft
			// to come was priced as the player it lands. Milwaukee's firsts three
			// to six drafts away went at three for the 20th pick of tonight's (the
			// owner's league, 2028 draft).
			const inClass = [
				...pool.map((p) => ({ p, chance: 1 })),
				...(await expectedFromCollege(season)),
			];
			const at = await this.classPriced(season, inClass);
			priced.set(season, key);
			if (at.prices.length > 0) {
				classes.set(season, at.prices);
				coming.set(season, at.coming);
			} else {
				classes.delete(season);
				coming.delete(season);
			}
			lap("class prices", timer);
		}
		tables.classesAt = this.asItStands();
	}

	private bidsTonight = { race: -1, prices: new Map<number, number>() };
	// One class priced, place by place: what each prospect fetches as a rookie,
	// best first, as far as he is expected to be in it, and how much of that is
	// for what he is still to become.
	private async classPriced(
		season: number,
		inClass: readonly { p: Player; chance: number }[],
	) {
		const n = this.outlook.numTeams;
		// Under way, the best prospect left goes to the first pick left, on that
		// pick's rookie deal.
		const board = this.outlook.classBoard;
		const order = board?.season === season ? board.order : undefined;
		const numPicks = order?.length ?? n * g.get("numDraftRounds");
		const salary = pickSalaries();
		const rookies: { r: Player; chance: number }[] = [];
		let before = 0;
		for (const { p, chance } of [...inClass].sort(
			(a, b) => b.p.value - a.p.value || a.p.pid - b.p.pid,
		)) {
			const k = Math.floor(before + 1e-9);
			if (k >= numPicks) {
				break;
			}
			before += chance;
			const slot = order ? slotOf(order[k]!, n) : k;
			const round = Math.floor(slot / n) + 1;
			rookies.push({
				r: {
					...p,
					contractDemand: {
						amount: salary({ slot, round, years: 1, ovr: 0 }),
						exp: season + getRookieContractLength(round),
						rookie: true,
					},
				} as Player,
				chance,
			});
		}
		const all = rookies.map((x) => x.r);
		for (const tid of this.outlook.teams.keys()) {
			await ensureRetention(this.outlook, all, tid);
		}
		// Between two picks of a draft under way each prospect left keeps his:
		// what one team fewer, or on another roster, would bid is no news for the
		// rest of them until the race is another one.
		if (this.bidsTonight.race !== this.race) {
			this.bidsTonight = { race: this.race, prices: new Map() };
		}
		const bidFor = (r: Player) =>
			Math.max(0, this.leagueBidNow({ players: [r], picks: [] }, []));
		const fetched = rookies
			.map(({ r, chance }) => {
				const price = order
					? this.bidsTonight.prices.getOrInsertComputed(r.pid, () => bidFor(r))
					: bidFor(r);
				return {
					chance,
					price,
					coming: price > 0 ? price * stillToCome(r) : 0,
				};
			})
			.sort((a, b) => b.price - a.price);
		return {
			prices: byPlace(fetched, (x) => x.price, numPicks),
			coming: mostFrom(byPlace(fetched, (x) => x.coming, numPicks)),
		};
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
			base: Holdings;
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
			this.wants.set(tid, this.wantsOn(tid, sig, base));
		}
		return { sig, h: base };
	}
	private wantsOn(tid: number, sig: string, base: Holdings) {
		return {
			sig,
			base,
			valueWith: this.prospectValues(tid, base),
			read: { goal: new Map(), now: new Map(), later: new Map() },
		};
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
				? seasonsValue(this.outlook, seasonsOf(path), tid)
				: by === "now"
					? nearOf(this.oddsOf(tid, path))
					: laterOf(seasonWorths(this.outlook, seasonsOf(path), tid));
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
	private rookieFloorNow(dp: DraftPick, classes = this.tables.classes) {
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
	// later, looked at again as a deal's are (settleDeal): its title
	// chances as they stand, and what each season is worth to it, counting what
	// it builds toward. Decided over again for each roster, they moved by up to
	// a third for a pick two places earlier.
	seasonsNow(tid: number, h: Holdings, gone = 0) {
		const v = this.valued(
			tid,
			...this.afterCuts(tid, h, [], gone),
			gone,
			true,
			this.settlesDeals(tid),
		);
		return {
			odds: this.oddsOf(tid, v.standing!.at),
			worths: seasonWorths(this.outlook, v.seasons, tid),
		};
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

	// ABOUT WHAT A PICK DOES FOR A TEAM THAT DOESN'T HOLD IT, to rank by: read in
	// full for a few picks of each draft and round - where the best, the middle
	// and the worst of them are expected to land - and in between for the rest,
	// as a team's use for a pick goes by when it is and where it lands. Read in
	// full for every team, the league's picks alone were a fifth of a market
	// moment.
	private pickUses = new Map<
		number,
		Map<string, { x: number; use: number }[]>
	>();
	private pickAnchors = new Map<string, { x: number; dp: DraftPick }[]>();
	private anchorsFor(season: DraftPick["season"], round: number) {
		const key = `${season}:${round}`;
		let anchors = this.pickAnchors.get(key);
		if (!anchors) {
			anchors = [];
			for (const tid of this.outlook.teams.keys()) {
				for (const dp of this.heldNow(tid).picks) {
					if (dp.season === season && dp.round === round) {
						anchors.push({ x: expectedPlace(this.outlook, dp), dp });
					}
				}
			}
			anchors.sort((a, b) => a.x - b.x || a.dp.dpid - b.dp.dpid);
			this.pickAnchors.set(key, anchors);
		}
		return anchors;
	}

	// What a piece counts for that it is still to become (stillToCome): of a
	// player, as much of what he does for the team that has him; of a pick, as
	// much of its price as the prospect it is expected to land is.
	upsideOf(x: Player | DraftPick, a: number, b: number) {
		if ("pid" in x) {
			if (x.tid < 0) {
				return 0;
			}
			const share = stillToCome(x);
			return share > 0
				? share *
						Math.max(0, this.usesOf(x.tid, this.heldNow(x.tid)).get(x.pid) ?? 0)
				: 0;
		}
		// (Tonight's picks by the class: what one would fetch now is what a team
		// would pay past the holder's own use for it, RealPrices.)
		const tonight = x.pick > 0 ? this.pickFloorNow(x) : 0;
		const price = tonight > 0 ? tonight : this.pickPriceNear(x, a, b);
		return price === 0 ? 0 : Math.min(price, this.pickComingNow(x) ?? price);
	}
	// By where the pick is, or may land, so that a better one has never less of
	// it: read off the one prospect the class has going there, the 4th pick had
	// less to come than the 6th, and 70 of the 339 better picks of the owner's
	// 2028 draft were turned down for a team's own. Undefined where a pick isn't
	// priced as a rookie.
	private pickComingNow(dp: DraftPick) {
		const { classes, coming } = this.tables;
		const asRookie = this.rookieFloorNow(dp, coming);
		if (asRookie === undefined || dp.pick > 0) {
			return asRookie;
		}
		const next = this.nextDraft();
		const slots = this.slotPricesNow(dp.round);
		const prices = classes?.get(next);
		const comes = coming?.get(next);
		if (!slots || !prices || !comes) {
			return asRookie;
		}
		let had = this.slotsComing.get(slots);
		if (had?.comes !== comes) {
			const from = (dp.round - 1) * slots.length;
			had = {
				comes,
				at: mostFrom(
					slots.map((price, k) => {
						const landed = prices[from + k] ?? 0;
						return landed > 0 ? (price * comes[from + k]!) / landed : price;
					}),
				),
			};
			this.slotsComing.set(slots, had);
		}
		let sum = 0;
		for (const [k, w] of finishWeights(this.outlook, dp).entries()) {
			sum += w * (had.at[k] ?? 0);
		}
		const later = Math.max(0, (dp.season as number) - next);
		return Math.max(asRookie, PATIENCE ** later * sum);
	}
	private slotsComing = new WeakMap<
		number[],
		{ comes: number[]; at: number[] }
	>();

	// The same of what a team would get: of its players, as much of what they
	// would do for it - on the roster the deal leaves it (`left`), as what it gives
	// is read on the one it has. By what he did for the team giving him, a prospect
	// behind a contender's ten men counted for next to nothing to the one that
	// would play him: Sacramento got two seconds and spare parts for Ace Bailey at
	// 23. Without `left`, about what he would add to the roster it has, to rank by.
	private comingGot(
		tid: number,
		partner: Partner,
		inn: Holdings,
		left?: Holdings,
	): Coming {
		let picks = 0;
		for (const dp of inn.picks) {
			picks += this.upsideOf(dp, tid, partnerFor(partner, dp));
		}
		let players = 0;
		for (const p of inn.players) {
			// A prospect it drafts, or is to draft, no team gives up: he counts by
			// what he does for it alone.
			const share = p.tid < 0 || p.tid === tid ? 0 : stillToCome(p);
			if (!(share > 0) || (left && !left.players.includes(p))) {
				continue;
			}
			const one = { players: [p], picks: [] };
			players +=
				share *
				Math.max(
					0,
					left ? this.useOfNow(tid, one, left) : this.roughUseOfNow(tid, one),
				);
		}
		return { players, picks };
	}
	// And of what it gives.
	private comingGiven(tid: number, partner: Partner, out: Holdings): Coming {
		const sum = (pieces: readonly (Player | DraftPick)[]) => {
			let all = 0;
			for (const x of pieces) {
				all += this.upsideOf(x, tid, partnerFor(partner, x));
			}
			return all;
		};
		return { players: sum(out.players), picks: sum(out.picks) };
	}

	// ABOUT WHAT A PIECE IS TO A TEAM IN A DEAL, to rank by (dealPartsNow has it in
	// full): what it is worth to one getting it, and what it costs one giving it
	// up - its use, and for a pick its price where that is more, and what is still
	// to come of it.
	worthNear(tid: number, partner: number, x: Player | DraftPick) {
		const upside = comingCounts(
			this.comingGot(tid, partner, oneOf(x)),
			NOTHING_COMING,
		);
		return (
			upside +
			("pid" in x
				? this.roughUseOfNow(tid, { players: [x], picks: [] })
				: Math.max(
						this.pickUseNear(tid, x),
						this.pickPriceNear(x, tid, partner),
					))
		);
	}
	costNear(
		tid: number,
		partner: number,
		x: Player | DraftPick,
		// How much what is still to come of a pick counts once more.
		kept = smartSettings.upsideKept,
	) {
		if ("pid" in x) {
			return this.usesOf(tid, this.heldNow(tid)).get(x.pid) ?? 0;
		}
		return (
			kept * this.upsideOf(x, tid, partner) +
			Math.max(
				this.roughUseOfNow(tid, { players: [], picks: [x] }),
				this.pickPriceNear(x, tid, partner),
			)
		);
	}
	// The same in parts, for a deal to be added up from its pieces (thirdTeam.ts):
	// what it does for the team that has it and the one that gets it, what of its
	// price is past that, and what of it is still to come. `plays`: a player the
	// team getting him would play (the scan's first look).
	partsNear(
		from: number,
		to: number,
		x: Player | DraftPick,
		plays: boolean,
	): { given: NearParts; got: NearParts } {
		const a = oneOf(x);
		const price = this.piecePriceNow(a, [from, to]);
		const past = (use: number) =>
			Number.isFinite(price) ? Math.max(0, price - use) : 0;
		if ("pid" in x) {
			const has = this.usesOf(from, this.heldNow(from)).get(x.pid) ?? 0;
			const use = plays ? this.roughUseOfNow(to, a) : 0;
			const share = stillToCome(x);
			const kept =
				contractOf(x).exp <= g.get("season") ? this.keptChanceNow(from, x) : 1;
			return {
				given: {
					use: has,
					past: kept * past(has),
					coming: share * Math.max(0, has),
				},
				got: { use, past: past(use), coming: share * Math.max(0, use) },
			};
		}
		const has = this.roughUseOfNow(from, a);
		const use = this.pickUseNear(to, x);
		const coming = this.upsideOf(x, from, to);
		return {
			given: { use: has, past: past(has), coming },
			got: { use, past: past(use), coming },
		};
	}
	private pickPriceNear(dp: DraftPick, a: number, b: number) {
		const price = this.piecePriceNow({ players: [], picks: [dp] }, [a, b]);
		return Number.isFinite(price) ? Math.max(0, price) : 0;
	}
	pickUseNear(tid: number, dp: DraftPick) {
		const a = { players: [], picks: [dp] };
		// One of this draft's, its order set, is the prospect it is read as.
		if (dp.pick > 0) {
			return this.roughUseOfNow(tid, a);
		}
		const own = byTeam(this.pickUses, tid);
		const key = `${dp.season}:${dp.round}`;
		let read = own.get(key);
		if (!read) {
			const all = this.anchorsFor(dp.season, dp.round).filter(
				(y) => y.dp.tid !== tid,
			);
			const last = all.length - 1;
			const at =
				last < 0
					? []
					: all[last]!.x - all[0]!.x < 3
						? [all[Math.floor(last / 2)]!]
						: [all[0]!, all[Math.floor(last / 2)]!, all[last]!];
			read = at.map((y) => ({
				x: y.x,
				use: this.roughUseOfNow(tid, { players: [], picks: [y.dp] }),
			}));
			own.set(key, read);
		}
		if (read.length === 0) {
			return this.roughUseOfNow(tid, a);
		}
		const x = expectedPlace(this.outlook, dp);
		if (x <= read[0]!.x) {
			return read[0]!.use;
		}
		for (let i = 1; i < read.length; i++) {
			const hi = read[i]!;
			if (x <= hi.x) {
				const lo = read[i - 1]!;
				return hi.x === lo.x
					? hi.use
					: lo.use + ((x - lo.x) / (hi.x - lo.x)) * (hi.use - lo.use);
			}
		}
		return read.at(-1)!.use;
	}

	// About what a team would gain from a player it doesn't hold past the salary
	// it must send back for him (matchedNow), to rank by: its use for him less
	// what each it would send does for it now.
	netNear(
		tid: number,
		x: Player | DraftPick,
		use: number,
	): { net: number; sent: Player[] } | undefined {
		const h = this.heldNow(tid);
		const incoming = "pid" in x ? amountOf(x) : 0;
		const capType = g.get("salaryCapType");
		if (incoming <= 0 || capType === "none") {
			return { net: use, sent: [] };
		}
		const room = g.get("salaryCap") - this.payrollNow(tid, h);
		if (incoming <= room) {
			return { net: use, sent: [] };
		}
		const need =
			capType === "soft"
				? (incoming * 100) / g.get("softCapTradeSalaryMatch")
				: incoming - Math.max(0, room);
		let amount = 0;
		let net = use;
		const sent: Player[] = [];
		for (const x of this.fillersOf(tid, h)) {
			if (amount >= need) {
				break;
			}
			amount += amountOf(x.p);
			net -= x.does;
			sent.push(x.p);
		}
		return amount >= need ? { net, sent } : undefined;
	}
	private fillers = new Map<
		number,
		{ sig: string; list: { p: Player; does: number }[] }
	>();
	private fillersOf(tid: number, h: Holdings) {
		const sig = this.sigOf(tid, h);
		let had = this.fillers.get(tid);
		if (had?.sig !== sig) {
			const uses = this.usesOf(tid, h);
			had = {
				sig,
				list: h.players
					.map((p) => ({
						p,
						does: uses.get(p.pid)!,
					}))
					.sort((x, y) => x.does - y.does || x.p.pid - y.p.pid),
			};
			this.fillers.set(tid, had);
		}
		return had!.list;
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
			salaryOf(h.players.filter((p) => lastSeasonOf(p) >= first)) +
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
		const had = this.matched.get(key);
		if (had && this.stillOn(had.on, tid, a)) {
			return had.m && { ...had.m };
		}
		const m = this.matchedFresh(tid, a);
		if (this.matched.size > MATCHED_KEPT) {
			this.matched.clear();
		}
		this.matched.set(key, { m: m && { ...m }, on: this.readOn(tid, a) });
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
			sent += amountOf(p);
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

	// At a market moment, what each player would really fetch, and on draft night
	// each of the draft's picks (smartSettings.realPrices): set as it opens, gone
	// when it is over.
	realPrices: RealPrices | undefined;

	// One piece's market price (priceNow).
	piecePriceNow(one: Holdings, not: readonly number[]) {
		const x = one.players[0] ?? one.picks[0];
		const real = x && this.realPrices?.priceOf(pieceId(x), not);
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
			if (this.roughs.size > ROUGHS_KEPT) {
				this.roughs.clear();
			}
			roughs = new Map();
			this.roughs.set(pieceKey, roughs);
		}
		const wants: { tid: number; rough: number }[] = [];
		for (const tid of this.outlook.teams.keys()) {
			if (!not.includes(tid)) {
				const h = this.heldNow(tid);
				const had = roughs.get(tid);
				let rough = had?.rough;
				if (!had || !this.stillOn(had.on, tid, a)) {
					rough =
						smartSettings.picksNear &&
						a.players.length === 0 &&
						a.picks.length === 1
							? this.pickUseNear(tid, a.picks[0]!)
							: this.roughUseOfNow(tid, a, h);
					roughs.set(tid, { rough, on: this.readOn(tid, a) });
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
		await this.readAll();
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
		partner: Partner,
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
	// (75 rosters played each), it is for the ones a day comes down to. The roster
	// it has too, where the race has changed since: against a plan made for
	// another race, what the deal seemed to gain was only the better plan, and
	// Denver and Chicago each gained 0.03 of a title from trading a 21-year-old at
	// the end of the bench for the other's (2026-12-29).
	// Not for a team with picks of this draft: they are decided on as pieces it
	// would get in what it holds too (letGo), so its own roster isn't looked at
	// again with them either.
	private settlesDeals(tid: number) {
		const own = this.holdings.get(tid);
		return !own || own.sig === own.base.sig;
	}
	settleDeal(tid: number, out: Holdings, inn: Holdings) {
		if (!this.settlesDeals(tid)) {
			return;
		}
		const h = this.heldNow(tid);
		const after = this.swappedFrom(h, out, inn);
		const gone = tradedAwayCount(out.players);
		this.valued(tid, ...this.afterCuts(tid, h), 0, false, true);
		this.valued(
			tid,
			...this.afterCuts(tid, after, [], gone),
			gone,
			false,
			true,
		);
	}

	// What a team must get for these to be no worse off without them: its use for
	// them, and their price past that as far as it can still get it. Not what is
	// still to come of its picks, which counts by what the deal leaves it up or
	// down (comingCounts), and so by what it gets.
	needsNow(tid: number, partner: number, out: Holdings) {
		return (
			comingCounts(NOTHING_COMING, this.comingGiven(tid, partner, out)) -
			this.dealWorthNow(tid, partner, out, { players: [], picks: [] })
		);
	}

	// The same, its parts: the team's goal, the title chances it trades for
	// building toward others (`traded`), the premiums on what it gets and
	// gives, and the cost of flipping.
	dealPartsNow(
		tid: number,
		partner: Partner,
		out: Holdings,
		inn: Holdings,
		h = this.heldNow(tid),
	) {
		const after = this.swappedFrom(h, out, inn);
		const gone = tradedAwayCount(out.players);
		const [cut, owed] = this.afterCuts(tid, after, [], gone);
		const goal = this.raw(tid, cut, owed, gone) - this.value(tid, h);
		const kept = new Set(cut.players);
		const fromATeam = typeof partner !== "number" || partner >= 0;
		const keptIn = {
			players:
				smartSettings.boughtAtUse && fromATeam
					? []
					: inn.players.filter((p) => kept.has(p)),
			picks: inn.picks,
		};
		const not = notBiddingOut(tid, partner);
		const notFor = notBidding(tid, partner, inn);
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
		// is what the deal leaves it with still to come, up or down. Each side of
		// a swap counted alone, one at more than the other, a team turned down the
		// 5th pick for its 6th (the owner's league, 2028 draft).
		const withUpside =
			goal +
			comingCounts(
				this.comingGot(tid, partner, inn, cut),
				this.comingGiven(tid, partner, out),
			);
		const given = this.premiumNow(tid, out, not, h);
		// What it gets is priced past its use to the team as it will stand -
		// in place of what it gives, not beside it (gotAsItWillStand).
		const base = smartSettings.gotAsItWillStand
			? this.swappedFrom(h, out, { players: [], picks: [] })
			: h;
		let got = this.premiumNow(tid, keptIn, notFor, base);
		if (
			smartSettings.valueForValue &&
			smartSettings.boughtAtUse &&
			fromATeam &&
			given > got
		) {
			const players = inn.players.filter((p) => kept.has(p));
			if (players.length > 0) {
				const all = this.premiumNow(
					tid,
					{ players, picks: inn.picks },
					notFor,
					base,
				);
				got += Math.min(Math.max(0, all - got), given - got);
			}
		}
		return {
			goal: withUpside,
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
		partner: Partner,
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

	async sureWorth(tid: number, partner: Partner, out: Holdings, inn: Holdings) {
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
		not: NotBidding,
		h = this.heldNow(tid),
	) {
		let sum = 0;
		for (const one of piecesOf(x)) {
			const each = this.piecePriceNow(
				one,
				typeof not === "function" ? not(one.players[0] ?? one.picks[0]!) : not,
			);
			sum +=
				each > Number.NEGATIVE_INFINITY ? each : this.useOfNow(tid, one, h);
		}
		return sum;
	}

	private premiumNow(tid: number, a: Holdings, not: NotBidding, h: Holdings) {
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
			if (lastSeasonOf(p) > season) {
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

	async dealWorth(tid: number, partner: Partner, out: Holdings, inn: Holdings) {
		await ensureRetention(this.outlook, inn.players, tid);
		await this.holdingsOf(tid);
		await this.price(inn, notBidding(tid, partner, inn));
		await this.price(out, typeof partner === "number" ? [tid, partner] : [tid]);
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
		const pay = (p: Player) => Math.max(1, amountOf(p));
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
		// And for the seller: an offer it could take is looked for first.
		takes?: OfferClears,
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
		// What is still to come of a piece counts for more as far as it makes up
		// for the picks in `out` (comingCounts).
		const comingOut = {
			players: 0,
			picks: this.comingGiven(seller, buyer, out).picks,
		};
		const givenAlone = comingCounts(NOTHING_COMING, comingOut);
		const comesFor = (coming: Coming) =>
			comingCounts(coming, comingOut) - givenAlone;
		// At a market moment, by the seller's rough read of each player, the
		// scan's (a fifth of a moment's time went on reading each in full, to
		// rank them only).
		const real = this.realPrices;
		const roughly = (p: Player) => {
			const a = { players: [p], picks: [] };
			const use = this.roughUseOfNow(seller, a, sellerHeld);
			const price = this.piecePriceNow(a, [seller, buyer]);
			return (
				use +
				Math.min(Math.max(0, price - use), givenOut) +
				comesFor(this.comingGot(seller, buyer, a))
			);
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
			const coming = this.comingGot(seller, buyer, a);
			const worth =
				this.dealWorthNow(seller, buyer, none, a) +
				comesFor(coming) -
				comingCounts(coming, NOTHING_COMING);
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
		for (const dp of nearestPicks(held.picks)) {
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
		// Searching, the goal alone, with what is still to come of each piece
		// as the deal will count it (the full worth is checked below; an offer
		// searched for without fell there whenever it had prospects or picks
		// in it). Its holdings are read, and what it would get has its chance
		// of staying with it (its want, above).
		const stillComing = new Map<Player | DraftPick, number>();
		const comingOf = (pieces: readonly (Player | DraftPick)[]) => {
			let sum = 0;
			for (const piece of pieces) {
				let upside = stillComing.get(piece);
				if (upside === undefined) {
					upside = this.upsideOf(piece, buyer, seller);
					stillComing.set(piece, upside);
				}
				sum += upside;
			}
			return sum;
		};
		const got = this.comingGot(buyer, seller, out);
		const gains = (o: Holdings) =>
			this.value(
				buyer,
				this.swappedFrom(held, o, out),
				[],
				tradedAwayCount(o.players),
			) -
				this.value(buyer, held) +
				comingCounts(got, {
					players: comingOf(o.players),
					picks: comingOf(o.picks),
				}) >
			0;
		let offer: Holdings = { players: [], picks: [] };
		let order = candidates;
		// The salary first, then what the seller wants most on top, while it
		// still gains - as a GM builds a trade for a big contract around the
		// salary it must send.
		const salaryFirst = (by: readonly { x: Player | DraftPick }[] = order) => {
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
			// The players it sends for the salary take none of the places of what it
			// pays with: Milwaukee, six on the minimum for a $33M player, had room
			// left for three of its five firsts.
			const most = o.players.length + s.offerSize;
			for (const { x } of by) {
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
				this.tried = offer;
				offerStats.cantMatch += 1;
				lap("offer: greedy", m2);
				return undefined;
			}
			if (!gains(filled)) {
				this.tried = offer;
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
		// What it could pay with, the most to the seller for what it costs the
		// buyer first. The seller's favorites first, Atlanta offered its first
		// for a 65 of 28, too much for it and not enough for Philadelphia, where
		// two prospects and three seconds were better for both.
		const cheapest = () =>
			candidates
				.filter((c) => c.v > 0)
				.map((c) => ({
					x: c.x,
					rate: c.v / Math.max(1e-6, this.costNear(buyer, seller, c.x)),
				}))
				.sort((a, b) => b.rate - a.rate);
		let inn = offer;
		let given = out;
		if (clears && s.offerClears && !ask) {
			const cleared = await this.clearingOffer(
				buyer,
				seller,
				out,
				offer,
				[
					() =>
						buyerMatches({ players: [], picks: [] })
							? undefined
							: salaryFirst().offer,
					() => salaryFirst(cheapest()).offer,
				],
				candidates,
				(o) => buyerMatches(o) && sellerMayTake(o),
				clears,
				takes,
				(inn, out) =>
					salaryRulesAllow(
						buyer,
						buyerPayroll,
						salaryOf(out.players),
						salaryOf(inn.players),
					) &&
					salaryRulesAllow(
						seller,
						sellerPayroll,
						salaryOf(inn.players),
						salaryOf(out.players),
					),
			);
			if (!cleared) {
				offerStats.buyerSaysNo += 1;
				lap("offer: checks", m3);
				return undefined;
			}
			({ offer: inn, out: given } = cleared);
		} else if ((await this.dealWorth(buyer, seller, inn, out)) <= 0) {
			offerStats.buyerSaysNo += 1;
			lap("offer: checks", m3);
			return undefined;
		}
		const legal = await summary([
			{
				tid: buyer,
				pids: inn.players.map((p) => p.pid),
				dpids: inn.picks.map((dp) => dp.dpid),
				pidsExcluded: [],
				dpidsExcluded: [],
			},
			{
				tid: seller,
				pids: given.players.map((p) => p.pid),
				dpids: given.picks.map((dp) => dp.dpid),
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
		return { offer: inn, out: given };
	}

	// The offer a buyer would make in the market (smartSettings.offerClears):
	// the way it built one cut back, the piece the seller wants least first
	// (as the rules let it go), to the most it could give that clears
	// `clears` for the buyer - found by halving, each try a franchise value
	// or two. Where the seller wouldn't take that, built the `others` ways in
	// turn, until it would; then with something back from the seller
	// (sweetened). None it would take, the best for it; none clearing, none.
	private async clearingOffer(
		buyer: number,
		seller: number,
		out: Holdings,
		first: Holdings,
		others: readonly (() => Holdings | undefined)[],
		ranked: readonly { x: Player | DraftPick; v: number }[],
		legal: (o: Holdings) => boolean,
		clears: OfferClears,
		// And the seller's, for an offer it could take - and what else it might
		// give for one (sweetened), as the rules on salary let it.
		takes: OfferClears | undefined,
		legalWith: (inn: Holdings, out: Holdings) => boolean,
	) {
		const id = (x: Player | DraftPick) =>
			"pid" in x ? `p${x.pid}` : `d${x.dpid}`;
		const pieces = (h: Holdings) => [...h.players, ...h.picks];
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
			const ok = clears(buyer, worth, sure, margin, w, out) > 0;
			for (const watch of offerWatchers) {
				watch({ buyer, seller, offer: w, worth, sure, margin, clears: ok });
			}
			return ok;
		};
		// Offers a little more than it could give, the least first.
		const tooMuch: Holdings[] = [];
		// The most it could give that clears: the fewest pieces cut. Nothing
		// where all of it wouldn't be enough for the seller, as less won't be.
		const most = async (w: Holdings) => {
			const all = await this.dealWorth(seller, buyer, out, w);
			if (!(all > 0)) {
				if (!(all <= this.fellShort!)) {
					this.fellShort = all;
					this.tried = w;
				}
				return undefined;
			}
			const chain = cutBack(w);
			if (await clearsFor(chain[0]!)) {
				return chain[0]!;
			}
			let lo = 1;
			let hi = chain.length - 1;
			if (hi < lo || !(await clearsFor(chain[hi]!))) {
				tooMuch.push(...chain.reverse().slice(0, SWEETEN_FROM));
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
			// Then what went before the piece that was too much, as much of it as
			// still clears: Indiana, a first more than it could pay for a prospect,
			// had left its two seconds out with it, and they were enough.
			let offer = chain[lo]!;
			tooMuch.push(...chain.slice(0, lo).reverse().slice(0, SWEETEN_FROM));
			const inLast = new Set(pieces(chain[lo - 1]!).map(id));
			const small = pieces(w)
				.filter((x) => !inLast.has(id(x)) && (wanted.get(id(x)) ?? 0) > 0)
				.sort((a, b) => wanted.get(id(b))! - wanted.get(id(a))!)
				.slice(0, smartSettings.addBack);
			for (const x of small) {
				const next = plus(offer, x);
				if (legal(next) && (await clearsFor(next))) {
					offer = next;
				}
			}
			return offer;
		};
		// What an offer is to the seller: its worth, and whether it could be sure
		// enough of it to take it (the market's test of a deal for the seller).
		const toSeller = async (w: Holdings) => {
			const worth = await this.dealWorth(seller, buyer, out, w);
			return {
				worth,
				taken:
					worth > 0 &&
					(!takes || (await this.pastFor(takes, seller, buyer, out, w)) > 0),
			};
		};
		// The first way of building it the seller would take, or the best of them.
		let best: { offer: Holdings; worth: number } | undefined;
		const seen = new Set<string>();
		for (const way of [() => first, ...others]) {
			const w = way();
			if (!w || seen.has(this.keyOf(w))) {
				continue;
			}
			seen.add(this.keyOf(w));
			const offer = await most(w);
			if (!offer) {
				continue;
			}
			const { worth, taken } = await toSeller(offer);
			if (taken) {
				return { offer, out };
			}
			if (worth > (best?.worth ?? Number.NEGATIVE_INFINITY)) {
				best = { offer, worth };
			}
		}
		const back =
			takes &&
			(await this.sweetened(
				buyer,
				seller,
				out,
				tooMuch,
				legalWith,
				clears,
				takes,
			));
		return back ?? (best && { offer: best.offer, out });
	}

	// How far past its test a deal is for a team.
	private async pastFor(
		test: OfferClears,
		tid: number,
		partner: number,
		give: Holdings,
		get: Holdings,
	) {
		const worth = await this.dealWorth(tid, partner, give, get);
		return test(
			tid,
			worth,
			this.sureWorthNow(tid, partner, give, get),
			this.marginNow(tid, give, get),
			give,
			get,
		);
	}

	// SOMETHING BACK FROM THE SELLER. An offer that is more than enough for the
	// seller and a little too much for the buyer can still be a deal: the seller
	// adds what does the most for the buyer of what it can spare - a bench
	// player for a contender with a hole there, a second. Of `offers`, the least
	// of them first, the first the seller would take.
	private async sweetened(
		buyer: number,
		seller: number,
		out: Holdings,
		offers: readonly Holdings[],
		legal: (inn: Holdings, out: Holdings) => boolean,
		clears: OfferClears,
		takes: OfferClears,
	): Promise<{ offer: Holdings; out: Holdings } | undefined> {
		let offer: Holdings | undefined;
		let spare = 0;
		for (const x of offers) {
			spare = await this.pastFor(takes, seller, buyer, out, x);
			if (spare > 0) {
				offer = x;
				break;
			}
		}
		if (!offer) {
			return undefined;
		}
		let past = await this.pastFor(clears, buyer, seller, offer, out);
		if (past + Math.min(spare, SWEETEN_WITHIN) < 0) {
			return undefined;
		}
		const held = this.heldNow(seller);
		const rest: { x: Player | DraftPick; costs: number; does: number }[] = [];
		for (const x of [
			...held.players.filter((p) => smartTradable(p) && !pieceIn(out, p)),
			...nearestPicks(held.picks).filter((dp) => !pieceIn(out, dp)),
		]) {
			const costs = this.costNear(seller, buyer, x);
			const does = costs < spare ? this.worthNear(buyer, seller, x) : 0;
			if (does > 0) {
				rest.push({ x, costs, does });
			}
		}
		rest.sort((a, b) => b.does - a.does);
		let give = out;
		for (let n = 0; n < SWEETENERS; n++) {
			let next: { give: Holdings; past: number; spare: number } | undefined;
			for (const { x } of rest
				.filter((y) => !pieceIn(give, y.x) && y.costs < spare)
				.slice(0, SWEETENERS_TRIED)) {
				const more = plus(give, x);
				if (!legal(offer, more)) {
					continue;
				}
				const at = await this.pastFor(clears, buyer, seller, offer, more);
				if (at > (next?.past ?? past)) {
					const left = await this.pastFor(takes, seller, buyer, more, offer);
					if (left > 0) {
						next = { give: more, past: at, spare: left };
					}
				}
			}
			if (!next) {
				return undefined;
			}
			({ give, past, spare } = next);
			if (past > 0) {
				return { offer, out: give };
			}
		}
		return undefined;
	}

	// THE MARKET: the best real offer for `out` from the CPU teams (not
	// `seller`, not `not`): each its own players, as many as still leave it
	// better off by its own worth, legal under the trade rules, and what that
	// offer is worth to the seller. The teams are asked keenest first - by
	// what each would gain from it once it has sent back its salary - for as
	// long as one could still beat the offers in hand: a team can give the
	// seller no more than its want for it past what the seller needs for it (his
	// use to it, and his price past that as far as it can still get it). That is
	// only about so - a team can send back what the seller makes more of than it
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
		// The market's test of a deal for a buyer (offerClears).
		clears?: OfferClears,
		// Only whether some team would beat this worth to the seller (a
		// human's offer): asked no further than one that does.
		beat?: number,
	) {
		const m0 = mark();
		// Each CPU team's want for it once it has sent back its salary.
		await this.price(out, [seller]);
		const bidders: { tid: number; want: number }[] = [];
		for (const tid of this.outlook.teams.keys()) {
			if (tid !== seller && !this.humans.has(tid) && !skip.has(tid)) {
				await ensureRetention(this.outlook, out.players, tid);
				const m = this.matchedNow(tid, out);
				if (m) {
					bidders.push({ tid, want: m.net });
				}
			}
		}
		bidders.sort((a, b) => b.want - a.want || a.tid - b.tid);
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

	// One team's real offer for a player, or a pick on draft night, at a market
	// moment, and what it is worth to the seller. What it would pay is its bid
	// from then on (RealPrices.offered).
	async realOfferFrom(
		buyer: number,
		seller: number,
		out: Holdings,
		clears?: OfferClears,
		takes?: OfferClears,
	) {
		this.fellShort = undefined;
		this.tried = undefined;
		const made = await this.offerFrom(
			buyer,
			seller,
			out,
			undefined,
			clears,
			takes,
		);
		const worth = made
			? await this.dealWorth(seller, buyer, made.out, made.offer)
			: this.fellShort;
		const x = out.players[0] ?? out.picks[0];
		let pays = Number.NEGATIVE_INFINITY;
		if (x && worth !== undefined) {
			pays = worth + this.needsNow(seller, buyer, out);
		}
		if (x) {
			this.realPrices?.offered(pieceId(x), buyer, pays);
		}
		return {
			offer: made?.offer,
			out: made?.out ?? out,
			worth: worth ?? pays,
			pays,
			tried: made?.offer ?? this.tried,
		};
	}
	// What all a buyer could give was worth to the seller, where that wasn't
	// enough (clearingOffer).
	private fellShort: number | undefined;
	// What a buyer with no offer to make would have paid with: not enough for the
	// seller, or more than the rules on salary let it (thirdTeam.ts).
	private tried: Holdings | undefined;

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
			worth,
		);
		return {
			worth,
			best,
			gain: best ? Math.min(worth, worth - best.worth) : worth,
		};
	}
}
