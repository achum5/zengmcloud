import { player, team } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { COMPOSITE_WEIGHTS, POSITIONS } from "../../../common/constants.ts";
import { tradeSides } from "../../../common/tradeSides.ts";
import { BestFirst } from "../../../common/BestFirst.ts";
import { last, orderBy, range } from "../../../common/utils.ts";
import type {
	DraftPick,
	Player,
	TradeTeam,
	TradeTeams,
} from "../../../common/types.ts";
import { amountOf } from "../realisticFrontOffice/contractOf.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { ownReadNear } from "../smartCpu/humanTrades.ts";
import { salaryRules } from "../smartCpu/tradeRules.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { FAIR_SHARE } from "./fairDeal.ts";
import isUntradable from "./isUntradable.ts";
import { isWanted, paidTooMuch, wantsPlayer } from "./lookingForPlayer.ts";
import {
	askOf,
	makesNoTrades,
	type LookingFor,
	type TradeValuer,
} from "./makeItWork.ts";
import { askCpu } from "./propose.ts";
import summary from "./summary.ts";
import { NEXT_TO_NOTHING } from "./workForAll.ts";

// A THIRD TEAM, WHERE IT GETS THE USER MORE THAN ANY ONE TEAM CAN. Most of what
// a CPU team would give for what the user offers breaks the salary cap: it can't
// send enough salary back, or the user can't take it. So it sends some of it to
// a third team instead, which pays the user for it:
//
//   the user -> what is offered -> the buyer
//   the buyer -> what the user can't or needn't take (the sale) -> the third
//   the third -> what it pays for that (the payment) -> the user
//   the buyer -> the rest of its offer -> the user
//
// (Of several pieces the user offers, some can go to the third team.) Every team
// deals with the other two, as the NBA has it, and keeps to the cap on its own
// side. Each CPU team is asked about its whole side as if it made all of it with
// the user (propose.ts askCpu), so nothing is got past one of them by way of
// another.
//
// The search is by value, each piece's alone added up, which is nearly what the
// whole comes to: the best deal for the user that fits is asked about first, in
// full, then the next. A third team has to add something: a deal isn't one if
// either CPU team would do about as well for the user alone. What counts as best is BBGM's trade value on the neutral
// footing, as for a deal between two people (fairDeal.ts).

type Package = { pids: number[]; dpids: number[] };
const NOTHING: Package = { pids: [], dpids: [] };

type Piece = {
	tid: number;
	kind: keyof Package;
	id: number;
	salary: number;
	// What it is worth to the user, and if it's of the sort asked for
	worth: number;
	asked: boolean;
	// What the team giving it up loses, by BBGM's trade value and about what by
	// its own read
	cost: number;
	costNear: number;
	x: Player | DraftPick;
};

// Some of a team's pieces.
type Lot = Pick<Piece, "asked" | "cost" | "costNear" | "salary" | "worth"> & {
	pieces: readonly Piece[];
};
const lotOf = (pieces: readonly Piece[]): Lot => {
	const lot = {
		pieces,
		asked: false,
		cost: 0,
		costNear: 0,
		salary: 0,
		worth: 0,
	};
	for (const x of pieces) {
		lot.asked ||= x.asked;
		lot.cost += x.cost;
		lot.costNear += x.costNear;
		lot.salary += x.salary;
		lot.worth += x.worth;
	}
	return lot;
};

// Every one and every two of them.
const lotsOf = (pieces: readonly Piece[]) =>
	pieces.flatMap((x, i) => [
		lotOf([x]),
		...pieces.slice(i + 1).map((y) => lotOf([x, y])),
	]);

// (In order, as a saved trade has them.)
const idsOf = (pieces: readonly Piece[]): Package => {
	const ids = (kind: keyof Package) =>
		pieces
			.filter((x) => x.kind === kind)
			.map((x) => x.id)
			.sort((a, b) => a - b);
	return { pids: ids("pids"), dpids: ids("dpids") };
};

// Of a team's pieces, those looked at: its players, the best first, as many as
// a basketball team has, and its best picks and its least.
const MOST_PLAYERS = 18;
const BEST_PICKS = 4;
const LEAST_PICKS = 2;

// Between two deals worth the same, the one with fewer pieces: this much (a
// second-round pick is worth about 0.1) for each.
const EACH_PIECE = 0.02;

// How many different sides CPU teams are asked about for each buyer (a deal
// that's found is mostly among the first two or three), and each team about what
// it would do alone.
const MOST_ASKED = 6;
const MOST_ASKED_ALONE = 12;

// As many as there are trade proposals: the best.
const MOST_DEALS = 5;

// What the user asked for on the trading block, as makeItWork has it: a player
// at a position or of some sort if that was asked for, picks if only picks, and
// for the rest more of what was asked for.
const askedFor = (lookingFor: LookingFor | undefined) => {
	if (!lookingFor) {
		return { asked: () => true, counts: () => 1, refused: () => false };
	}
	const { bestCurrentPlayers, draftPicks, prospects, skills } = lookingFor;
	const want = lookingFor.player;
	const positions = new Set(
		[...lookingFor.positions].flatMap((pos) =>
			__SPORT === "basketball"
				? POSITIONS.filter((pos2) => pos2.includes(pos))
				: [pos],
		),
	);
	const aPlayer = positions.size > 0 || wantsPlayer(want);
	const onlyPicks =
		draftPicks && !prospects && !bestCurrentPlayers && skills.size === 0;
	return {
		refused: (x: Player | DraftPick) => "pid" in x && paidTooMuch(x, want),
		asked: (x: Player | DraftPick) => {
			if ("dpid" in x) {
				return !aPlayer;
			}
			return aPlayer
				? (positions.size === 0 || positions.has(last(x.ratings).pos)) &&
						isWanted(x, want)
				: !onlyPicks;
		},
		// Up to twice its worth for each
		counts: (x: Player | DraftPick) => {
			if ("dpid" in x) {
				return draftPicks ? 2 : 1;
			}
			const ratings = last(x.ratings);
			let counts = 1;
			for (const skill of skills) {
				const { ratings: of, weights } = COMPOSITE_WEIGHTS[skill]!;
				counts += player.compositeRating(ratings, of, weights, false);
			}
			if (prospects) {
				counts += helpers.bound((ratings.pot - ratings.ovr) / 20, 0, 1);
			}
			if (bestCurrentPlayers) {
				counts += helpers.bound(x.valueNoPot / x.value, 0, 1);
			}
			return counts;
		},
	};
};

// A deal found by value: what each team sends where.
type Found = {
	score: number;
	buyer: number;
	// What of the user's the buyer gets
	offered: readonly Piece[];
	toUser: readonly Piece[];
	third?: {
		tid: number;
		// The rest of it
		offered: readonly Piece[];
		sale: readonly Piece[];
		payment: readonly Piece[];
	};
};

// How many times a team has been asked, in full.
type Tries = { asked: number };

// What a CPU team would pay with, for what it gets.
type Purse = { pieces: Piece[]; budget: number; budgetNear: number };

const teamsOf = (userTid: number, deal: Found): TradeTeams => {
	const { buyer, offered, third, toUser } = deal;
	const gives: [tid: number, toTid: number, pieces: readonly Piece[]][] = [
		[userTid, buyer, offered],
		[buyer, userTid, toUser],
		...(third
			? ([
					[userTid, third.tid, third.offered],
					[buyer, third.tid, third.sale],
					[third.tid, userTid, third.payment],
				] satisfies typeof gives)
			: []),
	];
	const teams = [userTid, buyer, ...(third ? [third.tid] : [])].map(
		(tid): TradeTeam => {
			const mine = gives.filter(([from]) => from === tid);
			const to = (kind: keyof Package) =>
				Object.fromEntries(
					mine.flatMap(([, toTid, pieces]) =>
						idsOf(pieces)[kind].map((id) => [id, toTid]),
					),
				);
			return {
				tid,
				...idsOf(mine.flatMap(([, , pieces]) => pieces)),
				pidsExcluded: [],
				dpidsExcluded: [],
				...(third ? { to: { pids: to("pids"), dpids: to("dpids") } } : {}),
			};
		},
	);
	return teams as unknown as TradeTeams;
};

/**
 * A search for deals with a third team in them, each better for the user than
 * any of the two-team offers there are and than what either of the CPU teams in
 * it would do alone: the best few, each with another buyer. It can be asked
 * again while the league stays as it is.
 *
 * @param tids Every CPU team, any of which could be the third
 * @param valuer What makeItWork went by for the offers
 */
export const thirdTeamSearch = async ({
	lookingFor,
	tids,
	valuer,
}: {
	lookingFor?: LookingFor;
	tids: readonly number[];
	valuer: TradeValuer;
}) => {
	const userTid = g.get("userTid");
	const ask = askedFor(lookingFor);
	const neutral = new ValueChangeCalculator({ neutral: true });
	const vanilla = new ValueChangeCalculator();
	const near = smartVanillaOn() ? await ownReadNear() : undefined;
	const change = (
		by: TradeValuer,
		tid: number,
		gets: Package,
		loses: Package,
	) =>
		by.evaluate({
			tid,
			pidsAdd: gets.pids,
			pidsRemove: loses.pids,
			dpidsAdd: gets.dpids,
			dpidsRemove: loses.dpids,
			tradingPartnerTid: userTid,
		});

	// Everything that could be in it, and what it's worth
	const pieceOf = async (x: Player | DraftPick): Promise<Piece> => {
		const kind = "pid" in x ? "pids" : "dpids";
		const id = "pid" in x ? x.pid : x.dpid;
		const alone = { ...NOTHING, [kind]: [id] };
		const byUser = x.tid === userTid;
		return {
			tid: x.tid,
			kind,
			id,
			salary: "pid" in x ? amountOf(x) : 0,
			worth:
				ask.counts(x) * (await change(neutral, userTid, alone, NOTHING)) -
				EACH_PIECE,
			asked: ask.asked(x),
			cost: byUser ? 0 : -(await change(vanilla, x.tid, NOTHING, alone)),
			costNear: 0,
			x,
		};
	};
	const teams = tids.filter((tid) => !makesNoTrades(tid));
	const mayTake = new Map<number, ReturnType<typeof salaryRules>>();
	for (const tid of [userTid, ...teams]) {
		mayTake.set(tid, salaryRules(tid, await team.getPayroll(tid)));
	}
	const all = new Map<string, Piece>();
	const pieces = new Map<number, Piece[]>();
	for (const tid of [userTid, ...teams]) {
		const held = {
			pids: (await idb.cache.players.indexGetAll("playersByTid", tid)).filter(
				(p) => !isUntradable(p).untradable,
			),
			dpids: await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid),
		};
		const best = {
			pids: [] as Piece[],
			dpids: [] as Piece[],
		};
		for (const kind of ["pids", "dpids"] as const) {
			for (const x of held[kind]) {
				const piece = await pieceOf(x);
				all.set(`${kind}${piece.id}`, piece);
				best[kind].push(piece);
			}
			best[kind] = orderBy(best[kind], (x) => x.worth, "desc");
		}
		const { pids, dpids } = best;
		pieces.set(tid, [
			...pids.slice(0, MOST_PLAYERS),
			...dpids.slice(0, BEST_PICKS),
			...dpids.slice(BEST_PICKS).slice(-LEAST_PICKS),
		]);
	}
	if (near) {
		for (const tid of teams) {
			for (const x of pieces.get(tid)!) {
				x.costNear = await near.gives(tid, x.x);
			}
		}
	}
	// What a team gains by getting them: by trade value, which goes by the team's
	// strategy alone...
	const strategies = new Map(
		(await idb.cache.teams.getAll()).map((t) => [t.tid, t.strategy]),
	);
	const gains = new Map<string, Map<Piece, number>>();
	for (const tid of teams) {
		const strategy = strategies.get(tid)!;
		if (!gains.has(strategy)) {
			const byPiece = new Map<Piece, number>();
			for (const x of all.values()) {
				const one = { ...NOTHING, [x.kind]: [x.id] };
				byPiece.set(x, await change(vanilla, tid, one, NOTHING));
			}
			gains.set(strategy, byPiece);
		}
	}
	const gets = (tid: number, lot: readonly Piece[]) => {
		const byPiece = gains.get(strategies.get(tid)!)!;
		let sum = 0;
		for (const x of lot) {
			sum += byPiece.get(x)!;
		}
		return sum;
	};
	// ...and about what by its own read.
	const gainsNear = new Map<string, number>();
	const getsNear = async (tid: number, lot: readonly Piece[]) => {
		let sum = 0;
		if (near) {
			for (const { id, kind, x } of lot) {
				const key = `${tid}${kind}${id}`;
				let value = gainsNear.get(key);
				if (value === undefined) {
					value = await near.gets(tid, x);
					gainsNear.set(key, value);
				}
				sum += value;
			}
		}
		return sum;
	};

	const purseOf = async (
		tid: number,
		lot: readonly Piece[],
	): Promise<Purse> => {
		const budget = gets(tid, lot);
		const budgetNear = await getsNear(tid, lot);
		return {
			budget,
			budgetNear,
			pieces:
				budget > 0 && budgetNear >= 0
					? pieces
							.get(tid)!
							.filter((x) => x.cost < budget && x.costNear <= budgetNear)
					: [],
		};
	};
	const affords = ({ budget, budgetNear }: Purse, lot: Lot) =>
		lot.cost < budget && lot.costNear <= budgetNear;

	// WHAT EACH WOULD SAY, in full.
	const said = new Map<string, boolean>();
	// How much too well the sum of its pieces reads a deal for a team, where it
	// said no: as much as what it's asked about next, for the same pieces, has
	// to read better.
	const tooWell = new Map<string, number>();
	const piecesIn = ({ pids, dpids }: Package) => [
		...pids.map((id) => all.get(`pids${id}`)!),
		...dpids.map((id) => all.get(`dpids${id}`)!),
	];
	// What each could pay with, the best for the user first.
	const payments = new Map(
		teams.map((tid) => [
			tid,
			orderBy(
				lotsOf(pieces.get(tid)!).filter(
					(lot) => lot.worth > 0 && !lot.pieces.some((x) => ask.refused(x.x)),
				),
				(lot) => lot.worth,
				"desc",
			),
		]),
	);
	// The team a deal gets the user the most from.
	const mainGiver = ({ third, toUser }: Found) => {
		let most: Piece | undefined;
		for (const x of [...toUser, ...third!.payment]) {
			if (!most || x.worth > most.worth) {
				most = x;
			}
		}
		return most!.tid;
	};
	/**
	 * @param buyers CPU teams to ask what they would give for it
	 * @param offered What the user gives up
	 * @param offers The two-team offers there are
	 */
	return async ({
		buyers,
		offered,
		offers,
	}: {
		buyers: readonly number[];
		offered: Package;
		offers: readonly TradeTeams[];
	}): Promise<TradeTeams[]> => {
		// What the user offers, and the ways of sharing it out between a buyer and a
		// third team (every way, up to three pieces).
		const offeredPieces = (["pids", "dpids"] as const).flatMap((kind) =>
			offered[kind].flatMap((id) => all.get(`${kind}${id}`) ?? []),
		);
		const n = offeredPieces.length;
		const shares = (n <= 3 ? range(1, 2 ** n) : [2 ** n - 1]).map((share) => ({
			buyers: lotOf(offeredPieces.filter((_, i) => share & (1 << i))),
			thirds: lotOf(offeredPieces.filter((_, i) => !(share & (1 << i)))),
		}));
		const sent = lotOf(offeredPieces).salary;
		const userMay = (salary: number) => mayTake.get(userTid)!(salary, sent);
		// As many as in a two-team offer
		const mostPieces = 4 + n;

		// What else of its own a buyer would give the user, the best first, as far
		// as the user may take it: one of those asked for before the others, if
		// there has to be one.
		const restOf = (
			purse: Purse,
			sale: Lot,
			taken: number,
			mustAsk: boolean,
		) => {
			const got: Piece[] = [];
			let { cost, costNear } = sale;
			let salary = taken;
			const add = (x: Piece) => {
				if (
					x.worth <= 0 ||
					ask.refused(x.x) ||
					cost + x.cost >= purse.budget ||
					costNear + x.costNear > purse.budgetNear ||
					!userMay(salary + x.salary) ||
					got.includes(x) ||
					sale.pieces.includes(x)
				) {
					return false;
				}
				got.push(x);
				cost += x.cost;
				costNear += x.costNear;
				salary += x.salary;
				return true;
			};
			if (mustAsk) {
				purse.pieces.find((x) => x.asked && add(x));
			}
			for (const x of purse.pieces) {
				if (got.length + sale.pieces.length >= mostPieces) {
					break;
				}
				add(x);
			}
			return lotOf(got);
		};

		// By its own read
		const takesSide = async (deal: TradeTeams, side: number, tries: Tries) => {
			const { tid, gives, gets } = tradeSides(deal)[side]!;
			const idKey = ({ pids, dpids }: Package) =>
				`${pids.toSorted().join()}|${dpids.toSorted().join()}`;
			const getsKey = `${tid}|${idKey(gets)}`;
			const key = `${getsKey}|${idKey(gives)}`;
			let yes = said.get(key);
			if (yes === undefined) {
				const reads =
					(await getsNear(tid, piecesIn(gets))) -
					lotOf(piecesIn(gives)).costNear;
				yes =
					reads >= (tooWell.get(getsKey) ?? 0) &&
					(await vanilla.evaluate(askOf(deal, side))) > 0;
				if (yes) {
					tries.asked += 1;
					const gain = await valuer.evaluate(askOf(deal, side));
					yes = gain > 0;
					if (!yes) {
						tooWell.set(getsKey, reads - gain);
					}
				}
				said.set(key, yes);
			}
			return yes;
		};
		// And as it answers the user, which takes longer
		const allTake = async (deal: TradeTeams) => {
			const sides = tradeSides(deal);
			for (const side of sides.slice(1)) {
				const answer = await askCpu(
					side,
					sides.filter((other) => other !== side),
					{ valuer: vanilla, sayWhy: false },
				);
				if (!answer.ok) {
					return false;
				}
			}
			return !(await summary(deal)).warning;
		};

		// What the user can do with two teams: the best of the offers there are that
		// keep to the cap...
		let best = 0;
		for (const offer of offers) {
			const sides = tradeSides(offer).map((side) => ({
				tid: side.tid,
				gives: lotOf(
					side.gives.pids
						.map((id) => all.get(`pids${id}`))
						.filter((x) => x !== undefined),
				).salary,
				gets: lotOf(
					[
						...side.gets.pids.map((id) => all.get(`pids${id}`)),
						...side.gets.dpids.map((id) => all.get(`dpids${id}`)),
					].filter((x) => x !== undefined),
				),
			}));
			if (
				sides.every((side) =>
					mayTake.get(side.tid)?.(side.gets.salary, side.gives),
				)
			) {
				best = Math.max(best, sides[0]!.gets.worth);
			}
		}
		// By more than a second-round pick, and than two even deals may be apart
		const beyond = (score: number) =>
			score * (1 + FAIR_SHARE) + NEXT_TO_NOTHING;
		best = beyond(best);
		// ...and the best one team would do alone by its own read, as far as it has
		// to be known: if it's as good as `score`.
		const alone = new Map<number, Tries & { deals: Found[]; best?: number }>();
		const aloneAsGood = async (tid: number, score: number) => {
			let known = alone.get(tid);
			if (!known) {
				const purse = await purseOf(tid, offeredPieces);
				const deals: Found[] = [];
				for (const first of [lotOf([]), ...lotsOf(purse.pieces)]) {
					if (
						!userMay(first.salary) ||
						!affords(purse, first) ||
						first.pieces.some((x) => ask.refused(x.x))
					) {
						continue;
					}
					const rest = restOf(purse, first, first.salary, !first.asked);
					if (
						(first.asked || rest.asked) &&
						mayTake.get(tid)!(sent, first.salary + rest.salary)
					) {
						deals.push({
							buyer: tid,
							offered: offeredPieces,
							toUser: [...first.pieces, ...rest.pieces],
							score: first.worth + rest.worth,
						});
					}
				}
				known = {
					asked: 0,
					deals: orderBy(deals, (deal) => deal.score, "asc"),
				};
				alone.set(tid, known);
			}
			// The best first, until it says yes
			while (known.best === undefined) {
				const deal = known.deals.at(-1);
				if (!deal || beyond(deal.score) < score) {
					return false;
				}
				if (known.asked >= MOST_ASKED_ALONE) {
					// (It may, for all that is known)
					return true;
				}
				if (await takesSide(teamsOf(userTid, deal), 1, known)) {
					known.best = deal.score;
				}
				known.deals.pop();
			}
			return beyond(known.best) >= score;
		};

		// THE SEARCH. Each buyer's deals are followed along lines, one for each sale
		// to each third team, down what that one could pay from the best for the user;
		// the best deal at the head of any line is the next to be asked about.

		// Each deal is another one: no team is the buyer, or gives the most, in two.
		const done = new Set<number>();
		// What a buyer said no to for its side of it: the same with any third team.
		const turnedDown = new Set<Lot>();
		type Line = {
			next: number;
			head: Found | undefined;
			toUser: Lot | undefined;
			buyer: number;
			third: number;
			purse: Purse;
			sale: Lot;
			// The rest of the buyer's offer, if the payment leaves room for it
			rest: Lot;
			share: (typeof shares)[number];
			// What the third team would pay, at most
			pays: number;
			// (Infinity until it has been read)
			paysNear: number;
			paysIn: number;
		};
		const follow = (line: Line) => {
			const { buyer, purse, rest, sale, share, third } = line;
			const list = payments.get(third)!;
			const buyerMay = mayTake.get(buyer)!;
			const thirdMay = mayTake.get(third)!;
			line.head = undefined;
			while (line.next < list.length) {
				const payment = list[line.next]!;
				if (payment.worth + rest.worth <= best) {
					return;
				}
				line.next += 1;
				if (
					payment.cost >= line.pays ||
					payment.costNear > line.paysNear ||
					!thirdMay(line.paysIn, payment.salary) ||
					!userMay(payment.salary)
				) {
					continue;
				}
				const fits =
					userMay(payment.salary + rest.salary) &&
					(payment.asked || rest.asked);
				const toUser = fits
					? rest
					: restOf(purse, sale, payment.salary, !payment.asked);
				const score =
					payment.worth + toUser.worth - EACH_PIECE * sale.pieces.length;
				if (
					score > best &&
					// (Next to what the buyer could do the same without them)
					!(
						share.thirds.pieces.length === 0 &&
						beyond(toUser.worth) >= score &&
						userMay(toUser.salary) &&
						buyerMay(sent, toUser.salary)
					) &&
					!turnedDown.has(toUser) &&
					(payment.asked || toUser.asked) &&
					buyerMay(share.buyers.salary, sale.salary + toUser.salary)
				) {
					line.toUser = toUser;
					line.head = {
						score,
						buyer,
						offered: share.buyers.pieces,
						toUser: toUser.pieces,
						third: {
							tid: third,
							offered: share.thirds.pieces,
							sale: sale.pieces,
							payment: payment.pieces,
						},
					};
					if (!done.has(mainGiver(line.head))) {
						return;
					}
					line.head = undefined;
				}
			}
		};

		const lines = new BestFirst<Line>();
		for (const buyer of buyers) {
			if (!pieces.has(buyer)) {
				continue;
			}
			for (const share of shares) {
				const purse = await purseOf(buyer, share.buyers.pieces);
				for (const sale of lotsOf(purse.pieces)) {
					if (!affords(purse, sale)) {
						continue;
					}
					const rest = restOf(purse, sale, 0, false);
					for (const third of teams) {
						if (third === buyer) {
							continue;
						}
						const pays = gets(third, [...sale.pieces, ...share.thirds.pieces]);
						const line: Line = {
							next: 0,
							head: undefined,
							toUser: undefined,
							buyer,
							third,
							purse,
							sale,
							rest,
							share,
							pays,
							paysNear: Infinity,
							paysIn: sale.salary + share.thirds.salary,
						};
						follow(line);
						if (line.head) {
							lines.add(line, line.head.score);
						}
					}
				}
			}
		}

		const deals: TradeTeams[] = [];
		const tries = new Map<number, Tries>();
		while (lines.size > 0 && deals.length < MOST_DEALS) {
			const line = lines.take()!;
			const deal = line.head!;
			const third = deal.third!;
			const next = () => {
				follow(line);
				if (line.head) {
					lines.add(line, line.head.score);
				}
			};
			if (done.has(mainGiver(deal)) || turnedDown.has(line.toUser!)) {
				next();
				continue;
			}
			if (!tries.has(deal.buyer)) {
				tries.set(deal.buyer, { asked: 0 });
			}
			const asked = tries.get(deal.buyer)!;
			const both = [deal.buyer, third.tid];
			if (
				done.has(deal.buyer) ||
				asked.asked >= MOST_ASKED ||
				// (Further down the line is worth less)
				both.some((tid) => beyond(alone.get(tid)?.best ?? 0) >= deal.score)
			) {
				continue;
			}
			if (line.paysNear === Infinity) {
				line.paysNear = await getsNear(third.tid, [
					...third.sale,
					...third.offered,
				]);
				if (lotOf(third.payment).costNear > line.paysNear) {
					next();
					continue;
				}
			}
			const teams = teamsOf(userTid, deal);
			if (!(await takesSide(teams, 1, asked))) {
				turnedDown.add(line.toUser!);
				next();
				continue;
			}
			if (!(await takesSide(teams, 2, asked))) {
				next();
				continue;
			}
			if (
				(await aloneAsGood(deal.buyer, deal.score)) ||
				(await aloneAsGood(third.tid, deal.score))
			) {
				continue;
			}
			if (await allTake(teams)) {
				deals.push(teams);
				done.add(deal.buyer);
				done.add(mainGiver(deal));
			} else {
				next();
			}
		}
		return deals;
	};
};
