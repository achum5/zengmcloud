import { BestFirst } from "../../../common/BestFirst.ts";
import type { DraftPick, Player } from "../../../common/types.ts";
import { amountOf } from "../realisticFrontOffice/contractOf.ts";
import { ensureRetention } from "../realisticFrontOffice/outlook.ts";
import type { Purses } from "./market.ts";
import { pieceId } from "./realPrices.ts";
import { salaryRules, smartTradable } from "./tradeRules.ts";
import {
	comingCounts,
	nearestPicks,
	smartSettings,
	type Holdings,
	type NearParts,
	type OfferClears,
	type Partner,
	type SmartView,
} from "./worth.ts";

// A THIRD TEAM, WHERE NO TWO CAN MAKE THE DEAL (docs/smart-cpu.md). A team that
// would gain the most from a player often can't buy him: it can't send his
// team enough salary that team may take, or has nothing his team wants. So some
// of what it gives goes to a third team, which has the cap room or a use for it
// and pays his team with something of its own:
//
//   the seller -> him -> the buyer
//   the buyer -> what the third team can use -> the third team
//   the third team -> what it pays for that -> the seller
//   the buyer -> the rest of what it pays -> the seller
//
// Each of the three deals with the other two, as the NBA has it. Nobody judges
// any of it differently than a trade of two: every side has to gain all a side of
// one has to (the market's own test), and keeps to the same rules on salary.

export type ThirdTeam = {
	tid: number;
	// What it gets from the buyer, and gives the seller.
	gets: Holdings;
	gives: Holdings;
	gain?: number;
	sure?: number;
};

// One side of a deal.
export type DealSide = {
	tid: number;
	partner: Partner;
	give: Holdings;
	get: Holdings;
};

export const both = (a: Holdings, b: Holdings): Holdings => ({
	players: [...a.players, ...b.players],
	picks: [...a.picks, ...b.picks],
});
const holds = (h: Holdings, x: Player | DraftPick) =>
	"pid" in x ? h.players.includes(x) : h.picks.includes(x);

export type DealOf = {
	seller: number;
	buyer: number;
	out: Holdings;
	offer: Holdings;
	third?: ThirdTeam;
};

// What each team in a deal gives and gets, the seller's first, then the buyer's.
export const sidesOf = ({
	seller,
	buyer,
	out,
	offer,
	third,
}: DealOf): [DealSide, DealSide, ...DealSide[]] => {
	if (!third) {
		return [
			{ tid: seller, partner: buyer, give: out, get: offer },
			{ tid: buyer, partner: seller, give: offer, get: out },
		];
	}
	const { tid, gets, gives } = third;
	return [
		{
			tid: seller,
			partner: (x) => (holds(gives, x) ? tid : buyer),
			give: out,
			get: both(offer, gives),
		},
		{
			tid: buyer,
			partner: (x) => (holds(gets, x) ? tid : seller),
			give: both(offer, gets),
			get: out,
		},
		{
			tid,
			partner: (x) => (holds(gives, x) ? seller : buyer),
			give: gives,
			get: gets,
		},
	];
};

export const thirdTeamSettings = {
	on: true,
	// How far short of the market's test the two sides of a try may be.
	short: 0.15,
	// How many sides of a deal are read in full a round, and how many deals of
	// each try.
	reads: 200,
	looksEach: 6,
	// How many times a deal that falls a little short is put right, and how far
	// short is too far.
	fixes: 4,
	fixWithin: 0.05,
};

// A player nobody has a deal for, and what a team asked would pay for him: too
// little for his team, or more than the rules on salary let it.
export type Try = {
	seller: number;
	buyer: number;
	x: Player | DraftPick;
	out: Holdings;
	offer: Holdings;
	// The third teams there was no deal with for it, each as it was then
	// (SmartView.changesOf): neither of the two having dealt since, only one
	// that has is worth another look.
	looked: Map<number, number>;
};

// What a package does for a team, added up from its pieces (worth.ts NearParts).
type Parts = {
	use: number;
	// Of its price past that, its players' and its picks'.
	players: number;
	picks: number;
	comingPlayers: number;
	comingPicks: number;
};
const noParts = (): Parts => ({
	use: 0,
	players: 0,
	picks: 0,
	comingPlayers: 0,
	comingPicks: 0,
});
const NOTHING = noParts();
const addParts = (a: Parts, b: Parts) => {
	a.use += b.use;
	a.players += b.players;
	a.picks += b.picks;
	a.comingPlayers += b.comingPlayers;
	a.comingPicks += b.comingPicks;
};
const partsOf = (x: Player | DraftPick, near: NearParts): Parts =>
	"pid" in x
		? {
				use: near.use,
				players: near.past,
				picks: 0,
				comingPlayers: near.coming,
				comingPicks: 0,
			}
		: {
				use: near.use,
				players: 0,
				picks: near.past,
				comingPlayers: 0,
				comingPicks: near.coming,
			};
// About what a side can be sure of gaining, as sureWorthNow has it.
const sureNear = (give: Parts, get: Parts) => {
	const given = give.players + give.picks;
	const got = get.picks + Math.max(0, Math.min(get.players, given - get.picks));
	const net = got - given;
	return (
		get.use -
		give.use +
		comingCounts(
			{ players: get.comingPlayers, picks: get.comingPicks },
			{ players: give.comingPlayers, picks: give.comingPicks },
		) +
		(net > 0 ? smartSettings.premiumRealized * net : net)
	);
};

// The most a side could gain from what it gets.
const most = ({ use, players, picks, comingPlayers, comingPicks }: Parts) =>
	use + players + picks + comingPlayers + comingPicks;

type Near = {
	x: Player | DraftPick;
	// To the team that gives it up, and to the one that gets it.
	given: Parts;
	got: Parts;
	salary: number;
	// What the two gain by it, each alone.
	gain: number;
	worth: number;
};
type Lot = Omit<Near, "x"> & { pieces: readonly Near[] };

const lotOf = (pieces: readonly Near[]): Lot => {
	const lot = {
		pieces,
		given: noParts(),
		got: noParts(),
		salary: 0,
		gain: 0,
		worth: 0,
	};
	for (const x of pieces) {
		addParts(lot.given, x.given);
		addParts(lot.got, x.got);
		lot.salary += x.salary;
		lot.gain += x.gain;
	}
	lot.worth = sureNear(NOTHING, lot.got);
	return lot;
};
const holdingsOf = (pieces: readonly (Player | DraftPick)[]): Holdings => ({
	players: pieces.filter((x) => "pid" in x),
	picks: pieces.filter((x) => "dpid" in x),
});
// Every one and every two of a team's pieces, as far as they are among the best
// few for what they gain the two teams at their size of salary: what a third team
// is for is as often the salary as the piece.
const BANDS = [0, 4_000, 9_000, 18_000, 32_000, Infinity];
const PER_BAND = 10;
const lotsFrom = (near: readonly Near[]): Lot[] => {
	const bands = BANDS.map(() => [] as { pieces: Near[]; gain: number }[]);
	const add = (pieces: Near[], gain: number, salary: number) => {
		bands[BANDS.findIndex((most) => salary <= most)]!.push({ pieces, gain });
	};
	for (const [i, x] of near.entries()) {
		add([x], x.gain, x.salary);
		for (let j = i + 1; j < near.length; j++) {
			const y = near[j]!;
			add([x, y], x.gain + y.gain, x.salary + y.salary);
		}
	}
	return bands.flatMap((band) =>
		band
			.sort((a, b) => b.gain - a.gain)
			.slice(0, PER_BAND)
			.map(({ pieces }) => lotOf(pieces)),
	);
};

export type FoundDeal = DealOf & { x: Player | DraftPick };

// A deal looked at in full: how far past the market's test each side is.
type Looked = {
	deal: FoundDeal & { third: ThirdTeam };
	past: number[];
};

type Found = {
	of: Base;
	third: number;
	sale: Lot;
	payment: Lot;
	score: number;
};
// A try, read in full, and how far past the market's test each side of it is.
type Base = Try & { seller: number; past: [number, number] };

const pieces = (h: Holdings) => [...h.players, ...h.picks];
const taken = ({ out, offer, third }: DealOf, x: Player | DraftPick) =>
	[out, offer, third!.gets, third!.gives].some((h) => holds(h, x));

export const thirdTeamDeals = async ({
	view,
	cpu,
	tries,
	purses,
	test,
	least,
}: {
	view: SmartView;
	cpu: ReadonlySet<number>;
	tries: readonly Try[];
	purses: Purses;
	test: OfferClears;
	// What every side has to gain (marketSettings.minGain).
	least: number;
}): Promise<FoundDeal[]> => {
	const settings = thirdTeamSettings;
	const may = new Map<number, ReturnType<typeof salaryRules>>();
	for (const tid of cpu) {
		may.set(tid, salaryRules(tid, await view.tradePayroll(tid)));
	}
	const nears = new Map<string, Near[]>();
	const nearOf = (from: number, to: number) =>
		nears.getOrInsertComputed(`${from}:${to}`, () => {
			const h = view.heldNow(from);
			return [...h.players.filter(smartTradable), ...nearestPicks(h.picks)].map(
				(x) => {
					const near = purses.partsNear(from, to, x);
					const given = partsOf(x, near.given);
					const got = partsOf(x, near.got);
					return {
						x,
						given,
						got,
						salary: "pid" in x ? amountOf(x) : 0,
						gain: sureNear(given, NOTHING) + sureNear(NOTHING, got),
						worth: sureNear(NOTHING, got),
					};
				},
			);
		});
	const lots = new Map<string, Lot[]>();
	const lotsOf = (from: number, to: number) =>
		lots.getOrInsertComputed(`${from}:${to}`, () => lotsFrom(nearOf(from, to)));
	const payments = new Map<string, Lot[]>();
	const paymentsOf = (from: number, to: number) =>
		payments.getOrInsertComputed(`${from}:${to}`, () =>
			lotsOf(from, to)
				.filter((x) => x.worth > 0)
				.sort((a, b) => b.worth - a.worth),
		);
	const salary = (h: Holdings) =>
		h.players.reduce((sum, p) => sum + amountOf(p), 0);

	let reads = 0;
	const pastOf = async ({ tid, partner, give, get }: DealSide) => {
		reads += 1;
		await ensureRetention(view.outlook, get.players, tid);
		const worth = await view.dealWorth(tid, partner, give, get);
		return test(
			tid,
			worth,
			view.sureWorthNow(tid, partner, give, get),
			view.marginNow(tid, give, get),
			give,
			get,
		);
	};
	const thirdsFor = ({ seller, buyer, looked }: Try) =>
		[...cpu].filter(
			(tid) =>
				tid !== seller &&
				tid !== buyer &&
				looked.get(tid) !== view.changesOf(tid),
		);
	const notWith = ({ looked }: Try, tid: number) =>
		looked.set(tid, view.changesOf(tid));
	const bases: Base[] = [];
	for (const x of tries) {
		if (thirdsFor(x).length === 0) {
			continue;
		}
		const [seller, buyer] = sidesOf(x);
		bases.push({ ...x, past: [await pastOf(seller), await pastOf(buyer)] });
	}

	// By the rough reads, each piece's added up: what sending some of what the
	// buyer has to a third team for some of its own does for each.
	const heads = new BestFirst<Found>();
	for (const of of bases) {
		const { seller, buyer, out, offer, past } = of;
		if (past[0] + past[1] < -settings.short) {
			for (const third of thirdsFor(of)) {
				notWith(of, third);
			}
			continue;
		}
		const inOffer = new Set<Player | DraftPick>(pieces(offer));
		const toSeller = new Map(nearOf(buyer, seller).map((y) => [y.x, y]));
		const sent = salary(out);
		const offered = salary(offer);
		for (const third of thirdsFor(of)) {
			let best: Found | undefined;
			for (const sale of lotsOf(buyer, third)) {
				// Of it, what was to go to the seller, and what wasn't.
				let lost = 0;
				let more = 0;
				let gone = 0;
				let added = 0;
				for (const y of sale.pieces) {
					if (inOffer.has(y.x)) {
						lost += toSeller.get(y.x)?.worth ?? 0;
						gone += y.salary;
					} else {
						more += sureNear(y.given, NOTHING);
						added += y.salary;
					}
				}
				const buyerPast = past[1] + more;
				if (
					buyerPast <= (best?.score ?? -settings.short) ||
					!may.get(buyer)!(sent, offered + added)
				) {
					continue;
				}
				const pays = most(sale.got);
				for (const payment of paymentsOf(third, seller)) {
					const sellerPast = past[0] - lost + payment.worth;
					const atLeast = best?.score ?? -settings.short;
					if (sellerPast <= atLeast) {
						break;
					}
					if (
						pays - payment.given.use - least <= atLeast ||
						!may.get(third)!(sale.salary, payment.salary) ||
						!may.get(seller)!(offered - gone + payment.salary, sent)
					) {
						continue;
					}
					const score = Math.min(
						buyerPast,
						sellerPast,
						sureNear(payment.given, sale.got) - least,
					);
					if (score > atLeast) {
						best = { of, third, sale, payment, score };
					}
				}
			}
			if (best) {
				heads.add(best, best.score);
			} else {
				notWith(of, third);
			}
		}
	}

	const dealOf = ({ of, third, sale, payment }: Found): Looked["deal"] => {
		const sold = new Set(sale.pieces.map(({ x }) => x));
		return {
			seller: of.seller,
			buyer: of.buyer,
			x: of.x,
			out: of.out,
			offer: holdingsOf(pieces(of.offer).filter((x) => !sold.has(x))),
			third: {
				tid: third,
				gets: holdingsOf([...sold]),
				gives: holdingsOf(payment.pieces.map(({ x }) => x)),
			},
		};
	};
	// What each side said to what it gives and gets, whoever with: a team that is
	// far from a deal with one third team is as far from it with any.
	const said = new Map<string, number>();
	const sideKey = ({ tid, give, get }: DealSide) =>
		`${tid}|${[give, get].map((h) =>
			pieces(h)
				.map(pieceId)
				.sort((a, b) => a - b)
				.join(),
		)}`;
	// A deal in full, the third team's side first, as it is mostly what fails:
	// nothing where one of them is too far from it. Only what a fix has changed is
	// read again.
	const look = async (
		deal: Looked["deal"],
		had?: Looked,
	): Promise<Looked | undefined> => {
		const sides = sidesOf(deal);
		const keys = sides.map(sideKey);
		const before = had && sidesOf(had.deal).map(sideKey);
		const tooFar = (past: number | undefined) =>
			past !== undefined && past <= -settings.fixWithin;
		if (keys.some((key) => tooFar(said.get(key)))) {
			return undefined;
		}
		const past: number[] = [];
		for (const i of [2, 1, 0]) {
			past[i] =
				before?.[i] === keys[i] ? had!.past[i]! : await pastOf(sides[i]!);
			said.set(keys[i]!, past[i]!);
			if (tooFar(past[i])) {
				return undefined;
			}
		}
		return { deal, past };
	};
	const allowed = (deal: DealOf) =>
		sidesOf(deal).every(({ tid, give, get }) =>
			may.get(tid)!(salary(get), salary(give)),
		);
	// A deal a little short for one of them, put right with what the others can
	// spare: the one piece more, or the one fewer, that by the rough reads leaves
	// the one it does the least for best off.
	const better = ({ deal, past }: Looked) => {
		const { seller, buyer, offer, third, out } = deal;
		const roads = [
			[1, 0, buyer, seller, offer],
			[1, 2, buyer, third.tid, third.gets],
			[2, 0, third.tid, seller, third.gives],
			[0, 1, seller, buyer, out],
		] as const;
		let best: Looked["deal"] | undefined;
		let bestLeast = Math.min(...past);
		for (const [i, road] of roads.entries()) {
			const [from, to, fromTid, toTid, h] = road;
			const now = pieces(h);
			for (const y of nearOf(fromTid, toTid)) {
				const inIt = now.includes(y.x);
				if (inIt ? i === 3 || (i > 0 && now.length === 1) : taken(deal, y.x)) {
					continue;
				}
				const sign = inIt ? -1 : 1;
				const then = [...past];
				then[from]! += sign * sureNear(y.given, NOTHING);
				then[to]! += sign * y.worth;
				const least = Math.min(...then);
				if (least > bestLeast) {
					const changed = holdingsOf(
						inIt ? now.filter((x) => x !== y.x) : [...now, y.x],
					);
					const next: Looked["deal"] = {
						...deal,
						...(i === 0 ? { offer: changed } : undefined),
						...(i === 3 ? { out: changed } : undefined),
						third: {
							...third,
							...(i === 1 ? { gets: changed } : undefined),
							...(i === 2 ? { gives: changed } : undefined),
						},
					};
					if (allowed(next)) {
						best = next;
						bestLeast = least;
					}
				}
			}
		}
		return best;
	};
	// The same between the two of them, if putting it right has made it one they
	// would make without the third.
	const straight = async ({ third, ...deal }: Looked["deal"]) => {
		for (const offer of [deal.offer, both(deal.offer, third.gets)]) {
			const two = { ...deal, offer };
			if (pieces(offer).length > 0 && allowed(two)) {
				const [seller, buyer] = sidesOf(two);
				if ((await pastOf(seller)) > 0 && (await pastOf(buyer)) > 0) {
					return two;
				}
			}
		}
	};
	const done: FoundDeal[] = [];
	const had = new Set<Player | DraftPick>();
	const looksAt = new Map<Base, number>();
	const before = reads;
	while (heads.size > 0 && reads - before < settings.reads) {
		const head = heads.take()!;
		if (had.has(head.of.x)) {
			continue;
		}
		const asked = looksAt.get(head.of) ?? 0;
		const first =
			asked < settings.looksEach ? await look(dealOf(head)) : undefined;
		if (!first) {
			notWith(head.of, head.third);
			continue;
		}
		let at = first;
		looksAt.set(head.of, asked + 1);
		for (let n = 0; n < settings.fixes && Math.min(...at.past) <= 0; n++) {
			const next = better(at);
			const then: Looked | undefined = next && (await look(next, at));
			if (!then) {
				break;
			}
			if (Math.min(...then.past) <= Math.min(...at.past)) {
				break;
			}
			at = then;
		}
		if (Math.min(...at.past) > 0) {
			done.push((await straight(at.deal)) ?? at.deal);
			had.add(head.of.x);
		} else {
			notWith(head.of, head.third);
		}
	}
	return done;
};
