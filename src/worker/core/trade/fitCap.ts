import { team } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	destinationOf,
	tradedWith,
	tradeSides,
	withPiece,
} from "../../../common/tradeSides.ts";
import { orderBy } from "../../../common/utils.ts";
import type { DraftPick, Player, TradeTeams } from "../../../common/types.ts";
import { amountOf } from "../realisticFrontOffice/contractOf.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { ownReadNear, ownReadValuer } from "../smartCpu/humanTrades.ts";
import { salaryRules, salaryShort } from "../smartCpu/tradeRules.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { dealEvenness, FAIR_FLOOR } from "./fairDeal.ts";
import { askOf, offLimits, type PieceInTrade } from "./makeItWork.ts";
import { askCpu } from "./propose.ts";
import summary from "./summary.ts";
import { NEXT_TO_NOTHING } from "./workForAll.ts";

// A TRADE MADE TO FIT THE SALARY CAP. Everything in it stays, and as little as
// will do is added, from any of the teams to any other: salary to match, and
// what evens that out. Each CPU team has to take its side of what comes out as
// it would if it were proposed (propose.ts askCpu), and a trade between people
// stays as even as it was. Nothing ruled out on the Trade page is added.
//
// The search is by value, each piece's alone added up, which is nearly what the
// whole comes to: from the trade as it is, one more piece at a time, keeping
// the most promising trades at each step (a beam search). Those that fit, the
// best for the user first, are then asked about in full. Where a team says no to
// one its pieces' sum says yes to, the search is run again with that learned.

type Kind = "pids" | "dpids";

// One more piece, to one of the other teams (both by place in the trade).
type Move = {
	from: number;
	to: number;
	piece: Kind;
	id: number;
	salary: number;
	players: number;
	// To anybody on the neutral footing, which is what it is to the user
	worth: number;
	// To the two teams, if they are CPU teams: by BBGM's trade value, and about
	// what by their own read (both on BBGM's scale)
	got: number;
	gotNear: number;
	given: number;
	givenNear: number;
	// What having it in the trade at all costs
	penalty: number;
	hash: number;
};

// A team's side, added up.
type Side = {
	incoming: number;
	outgoing: number;
	roster: number;
	value: number;
	near: number;
	// How far it is from one that goes, 0 if it does
	gap: number;
};

type State = {
	moves: readonly Move[];
	sides: readonly Side[];
	// Which pairs of teams deal with each other
	links: number;
	worth: number;
	score: number;
	hash: number;
};

// What it costs to put one more piece in, whoever's it is, so that as little as
// will do changes hands: a second-round pick, and a share of what it is worth.
// (Without that share, two starters went out and another man's starter came in,
// where one player at the end of the bench would do.) Half of it for one that
// was there when the trade was last made to fit, so that ruling one out changes
// no more of the rest than it has to.
const EACH_PIECE = NEXT_TO_NOTHING;
const MOVED_COUNTS = 0.25;

// It is made to fit, not made better: what the user comes out ahead by counts
// only so much, next to what it costs them.
const GAIN_COUNTS = 0.1;

// Of each team's picks, those looked at: its best and its least.
const MOST_PICKS = 14;

// The most pieces added, and trades looked at for each one more.
const MOST_ADDED = 6;
const LOOKED_AT = 30_000;
const LEAST_KEPT = 60;

// How many trades are asked about in full, before the search is run again with
// what was learned, and how many times it is run.
const ASKED_A_ROUND = 8;
const MOST_ROUNDS = 4;

// What a side that isn't right yet costs a trade while it is being searched
// for, in trade value: salary by the share of the cap it is short, a player too
// many, a team that deals with too few of the others, and how much more than
// it is worth a gap counts.
const WHOLE_CAP = 6;
const ONE_TOO_MANY = 0.3;
const TOO_FEW = 0.5;
const GAP_COUNTS = 2;

const byPerson = (tid: number) => g.get("userTids").includes(tid);

const numLinks = (links: number, side: number, n: number) => {
	let count = 0;
	for (let i = 0; i < n; i++) {
		if (i !== side && links & linkOf(side, i)) {
			count += 1;
		}
	}
	return count;
};
// (A trade has 5 teams at most: 10 pairs)
const linkOf = (a: number, b: number) =>
	1 << (a < b ? (b * (b - 1)) / 2 + a : (a * (a - 1)) / 2 + b);

/**
 * The trade with the least added that gets it under the salary cap's rules and
 * that every team would make, the best for the user of those found. The same
 * teams if nothing has to be added, or undefined if nothing was found.
 *
 * @param had Pieces it had in it when it was last made to fit, which it may have
 * again, but need not.
 */
const fitCap = async (
	start: TradeTeams,
	had: readonly PieceInTrade[] = [],
): Promise<TradeTeams | undefined> => {
	const n = start.length;
	const sides0 = tradeSides(start);
	const vanilla = new ValueChangeCalculator();
	const neutral = new ValueChangeCalculator({ neutral: true });
	const isCpu = start.map(({ tid }, i) => i > 0 && !byPerson(tid));
	const anyCpu = isCpu.includes(true);
	const smart = anyCpu && smartVanillaOn();
	const near = smart ? await ownReadNear() : undefined;
	const valuer = smart ? await ownReadValuer(vanilla) : vanilla;
	const evenness0 =
		isCpu.filter(Boolean).length < n - 1
			? await dealEvenness(start)
			: undefined;

	// WHAT EACH PIECE IS WORTH, and to whom.
	const alone = (
		by: ValueChangeCalculator,
		tid: number,
		partner: number,
		gets: boolean,
		piece: Kind,
		id: number,
	) => {
		const one = [id];
		const none: number[] = [];
		return by.evaluate({
			tid,
			pidsAdd: gets && piece === "pids" ? one : none,
			pidsRemove: !gets && piece === "pids" ? one : none,
			dpidsAdd: gets && piece === "dpids" ? one : none,
			dpidsRemove: !gets && piece === "dpids" ? one : none,
			tradingPartnerTid: partner,
		});
	};
	const userTid = start[0].tid;
	const nears = { value: 0, near: 0 };
	const moveOf = async (
		from: number,
		to: number,
		piece: Kind,
		x: Player | DraftPick,
	): Promise<Move> => {
		const id = "pid" in x ? x.pid : x.dpid;
		const fromTid = start[from]!.tid;
		const toTid = start[to]!.tid;
		const worth = -(await alone(neutral, fromTid, toTid, false, piece, id));
		const move: Move = {
			from,
			to,
			piece,
			id,
			salary: "pid" in x ? amountOf(x) : 0,
			players: "pid" in x ? 1 : 0,
			worth,
			got: 0,
			gotNear: 0,
			given: 0,
			givenNear: 0,
			penalty:
				(EACH_PIECE + MOVED_COUNTS * Math.abs(worth)) *
				(had.some((y) => y.piece === piece && y.id === id) ? 0.5 : 1),
			// (Added up in any order, it comes to the same.)
			hash: Math.floor(Math.random() * 2 ** 48),
		};
		if (isCpu[to]) {
			move.got = await alone(vanilla, toTid, userTid, true, piece, id);
			move.gotNear = (await near?.gets(toTid, x)) ?? 0;
		}
		if (isCpu[from]) {
			move.given = -(await alone(vanilla, fromTid, userTid, false, piece, id));
			move.givenNear = (await near?.gives(fromTid, x)) ?? 0;
			nears.value += Math.abs(move.given);
			nears.near += Math.abs(move.givenNear);
		}
		return move;
	};

	const moves: Move[] = [];
	const inIt: Move[] = [];
	const rosterSizes: number[] = [];
	for (const [from, t] of start.entries()) {
		const players = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		rosterSizes.push(players.length);
		const picks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			t.tid,
		);
		const held = [
			...players.map((x) => ({ piece: "pids" as const, id: x.pid, x })),
			...picks.map((x) => ({ piece: "dpids" as const, id: x.dpid, x })),
		];
		const mayAdd: { piece: Kind; x: Player | DraftPick; worth: number }[] = [];
		for (const { piece, id, x } of held) {
			if (t[piece].includes(id)) {
				const toTid = destinationOf(start, t, piece, id);
				const to = start.findIndex(({ tid }) => tid === toTid);
				inIt.push(await moveOf(from, to, piece, x));
			} else if (!offLimits(t, x)) {
				const partner = start[from === 0 ? 1 : 0].tid;
				mayAdd.push({
					piece,
					x,
					worth: -(await alone(neutral, t.tid, partner, false, piece, id)),
				});
			}
		}
		const mayAddPicks = orderBy(
			mayAdd.filter(({ piece }) => piece === "dpids"),
			({ worth }) => worth,
			"desc",
		);
		const half = MOST_PICKS / 2;
		for (const { piece, x } of [
			...mayAdd.filter((one) => one.piece === "pids"),
			...(mayAddPicks.length > MOST_PICKS
				? [...mayAddPicks.slice(0, half), ...mayAddPicks.slice(-half)]
				: mayAddPicks),
		]) {
			for (let to = 0; to < n; to++) {
				if (to !== from) {
					moves.push(await moveOf(from, to, piece, x));
				}
			}
		}
	}
	const nearScale = nears.near > 0 ? nears.value / nears.near : 1;

	// WHAT EACH SIDE COMES TO.
	const cap = g.get("salaryCap");
	const payrolls: number[] = [];
	for (const { tid } of start) {
		payrolls.push(await team.getPayroll(tid));
	}
	const may = start.map(({ tid }, i) => salaryRules(tid, payrolls[i]!));
	const short = start.map(({ tid }, i) => salaryShort(tid, payrolls[i]!));
	// How much better than the sum of its pieces says a side has to be, from what
	// the team said no to
	const tooWell = start.map(() => ({ value: 0, near: 0 }));
	const values0: number[] = [];
	for (const [i] of start.entries()) {
		values0.push(isCpu[i] ? await vanilla.evaluate(askOf(start, i)) : 0);
	}
	const maxRoster = start.map((_, i) => {
		const after =
			rosterSizes[i]! -
			sides0[i]!.gives.pids.length +
			sides0[i]!.gets.pids.length;
		// (A CPU team lets somebody go.)
		return isCpu[i]
			? Infinity
			: Math.max(after, rosterSizes[i]!, g.get("maxRosterSize"));
	});

	const gapOf = (side: number, s: Omit<Side, "gap">) => {
		let gap = 0;
		if (!may[side]!(s.incoming, s.outgoing)) {
			gap +=
				0.01 +
				(WHOLE_CAP * short[side]!(s.incoming, s.outgoing)) / Math.max(1, cap);
		}
		if (s.roster > maxRoster[side]!) {
			gap += ONE_TOO_MANY * (s.roster - maxRoster[side]!);
		}
		if (isCpu[side]) {
			const value = s.value - tooWell[side]!.value;
			if (value <= 0) {
				gap += 0.001 - value;
			}
			const nearly = s.near - tooWell[side]!.near;
			if (nearly < 0) {
				gap += -nearly * nearScale;
			}
		} else if (evenness0 && (side > 0 || !anyCpu)) {
			// A person's: no further from even than it was
			const lean0 = evenness0.leans[side]!;
			const lean = Math.abs(lean0 + s.value);
			const most = Math.max(Math.abs(lean0), FAIR_FLOOR);
			if (lean > most) {
				gap += lean - most;
			}
		}
		return gap;
	};
	const added = (side: number, s: Side, move: Move): Side => {
		const gets = move.to === side;
		const sign = gets ? 1 : -1;
		const next = {
			incoming: s.incoming + (gets ? move.salary : 0),
			outgoing: s.outgoing + (gets ? 0 : move.salary),
			roster: s.roster + sign * move.players,
			value:
				s.value +
				(isCpu[side] ? (gets ? move.got : -move.given) : sign * move.worth),
			near: s.near + (gets ? move.gotNear : -move.givenNear),
			gap: 0,
		};
		next.gap = gapOf(side, next);
		return next;
	};
	const linksGap = (links: number) => {
		let gap = 0;
		if (n > 2) {
			for (let i = 0; i < n; i++) {
				gap += TOO_FEW * Math.max(0, 2 - numLinks(links, i, n));
			}
		}
		return gap;
	};
	const scoreOf = (worth: number, penalty: number) =>
		(worth < 0 ? worth : (anyCpu ? GAIN_COUNTS : -1) * worth) - penalty;

	const first = (): State => {
		let sides = start.map((_, i): Side => ({
			incoming: 0,
			outgoing: 0,
			roster: rosterSizes[i]!,
			value: 0,
			near: 0,
			gap: 0,
		}));
		for (const move of inIt) {
			sides = sides.map((s, i) =>
				i === move.from || i === move.to ? added(i, s, move) : s,
			);
		}
		// (As a whole, its value is known.)
		sides = sides.map((s, i) => {
			const side = { ...s, value: values0[i]! };
			return { ...side, gap: gapOf(i, side) };
		});
		let links = 0;
		const places = new Map(start.map(({ tid }, i) => [tid, i]));
		for (const [tid, others] of tradedWith(start)) {
			for (const other of others) {
				links |= linkOf(places.get(tid)!, places.get(other)!);
			}
		}
		return { moves: [], sides, links, worth: 0, score: 0, hash: 0 };
	};

	// THE SEARCH: every trade it comes by that fits, by value.
	const keep = Math.max(
		LEAST_KEPT,
		Math.round(LOOKED_AT / (moves.length || 1)),
	);
	const search = () => {
		const fits: State[] = [];
		let states = [first()];
		const penalties = new Map<State, number>([[states[0]!, 0]]);
		const gapIn = ({ links, sides }: State) =>
			sides.reduce((sum, { gap }) => sum + gap, linksGap(links));
		for (let depth = 0; depth < MOST_ADDED + n - 2; depth++) {
			const seen = new Set<number>();
			const next: {
				state: State;
				move: Move;
				from: Side;
				to: Side;
				gap: number;
				penalty: number;
				score: number;
				rank: number;
			}[] = [];
			for (const state of states) {
				const gap0 = state.sides.reduce((sum, { gap }) => sum + gap, 0);
				for (const move of moves) {
					const hash = state.hash + move.hash;
					if (
						seen.has(hash) ||
						state.moves.some((x) => x.id === move.id && x.piece === move.piece)
					) {
						continue;
					}
					seen.add(hash);
					const s0 = state.sides[move.from]!;
					const s1 = state.sides[move.to]!;
					const from = added(move.from, s0, move);
					const to = added(move.to, s1, move);
					const gap =
						Math.max(0, gap0 - s0.gap - s1.gap) +
						from.gap +
						to.gap +
						linksGap(state.links | linkOf(move.from, move.to));
					const penalty = penalties.get(state)! + move.penalty;
					const worth =
						state.worth +
						(move.to === 0 ? move.worth : move.from === 0 ? -move.worth : 0);
					const score = scoreOf(worth, penalty);
					next.push({
						state,
						move,
						from,
						to,
						gap,
						penalty,
						score,
						rank: score - GAP_COUNTS * gap,
					});
				}
			}
			next.sort((a, b) => b.rank - a.rank);
			states = [];
			for (const one of next.slice(0, keep)) {
				const { from, move, penalty, score, state, to } = one;
				const child: State = {
					moves: [...state.moves, move],
					sides: state.sides.map((s, i) =>
						i === move.from ? from : i === move.to ? to : s,
					),
					links: state.links | linkOf(move.from, move.to),
					worth:
						state.worth +
						(move.to === 0 ? move.worth : move.from === 0 ? -move.worth : 0),
					score,
					hash: state.hash + move.hash,
				};
				penalties.set(child, penalty);
				states.push(child);
				// (From its sides, not the running sum)
				if (gapIn(child) === 0) {
					fits.push(child);
				}
			}
			if (states.length === 0) {
				break;
			}
		}
		return orderBy(fits, ({ score }) => score, "desc");
	};

	// WHAT EACH WOULD SAY, in full.
	const allTake = async (teams: TradeTeams, state: State) => {
		if ((await summary(teams)).warning) {
			return false;
		}
		const sides = tradeSides(teams);
		// (The quicker question first, of each)
		for (const [i, side] of state.sides.entries()) {
			if (!isCpu[i]) {
				continue;
			}
			const value = await valuer.evaluate(askOf(teams, i));
			if (!(value > 0)) {
				// By trade value, or by its own read, which is given as it is
				const byValue = near ? await vanilla.evaluate(askOf(teams, i)) : value;
				if (byValue > 0) {
					tooWell[i]!.near = Math.max(tooWell[i]!.near, side.near - value);
				} else {
					tooWell[i]!.value = Math.max(tooWell[i]!.value, side.value - byValue);
				}
				return false;
			}
		}
		for (const [i, side] of sides.entries()) {
			if (
				isCpu[i] &&
				!(
					await askCpu(
						side,
						sides.filter((other) => other !== side),
						{ valuer: vanilla, sayWhy: false },
					)
				).ok
			) {
				return false;
			}
		}
		if (evenness0) {
			const { evenFor, leans } = await dealEvenness(teams);
			for (const [i, lean] of leans.entries()) {
				if (
					!isCpu[i] &&
					(i > 0 || !anyCpu) &&
					!evenFor[i] &&
					Math.abs(lean) > Math.abs(evenness0.leans[i]!) + FAIR_FLOOR
				) {
					return false;
				}
			}
		}
		return true;
	};

	// (Nothing to add)
	if (await allTake(start, first())) {
		return start;
	}

	const asked = new Set<number>();
	for (let round = 0; round < MOST_ROUNDS; round++) {
		let askedNow = 0;
		for (const state of search()) {
			// (Not one that what was learned since says no to)
			if (
				asked.has(state.hash) ||
				state.sides.some((side, i) => gapOf(i, side) > 0)
			) {
				continue;
			}
			if (askedNow >= ASKED_A_ROUND) {
				break;
			}
			asked.add(state.hash);
			askedNow += 1;
			let teams = start;
			for (const { from, to, piece, id } of state.moves) {
				teams = withPiece(teams, start[from]!.tid, start[to]!.tid, piece, id);
			}
			if (await allTake(teams, state)) {
				return teams;
			}
		}
		if (askedNow === 0) {
			return;
		}
	}
};

export default fitCap;
