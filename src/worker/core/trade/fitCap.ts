import { team } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	destinationOf,
	MAX_TRADE_TEAMS,
	tradedWith,
	tradeSides,
	withDestinations,
	withPiece,
} from "../../../common/tradeSides.ts";
import { last, orderBy } from "../../../common/utils.ts";
import type {
	DraftPick,
	Player,
	TradeTeam,
	TradeTeams,
} from "../../../common/types.ts";
import { amountOf } from "../realisticFrontOffice/contractOf.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import {
	ownDirection,
	ownReadNear,
	ownReadValuer,
} from "../smartCpu/humanTrades.ts";
import { salaryRules, salaryShort } from "../smartCpu/tradeRules.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { dealEvenness, FAIR_FLOOR } from "./fairDeal.ts";
import { askOf, offLimits, type PieceInTrade } from "./makeItWork.ts";
import { askCpu } from "./propose.ts";
import summary from "./summary.ts";
import { NEXT_TO_NOTHING } from "./workForAll.ts";

// A TRADE MADE TO WORK, THE SALARY CAP TOO. Everything in it stays, and as little
// as will do is added, from any of the teams to any other: salary to match, and
// what evens that out. Each CPU team has to take its side of what comes out as
// it would if it were proposed (propose.ts askCpu), and it is fair for people,
// or where nothing makes it that, as even as it was. Nothing ruled out on the
// Trade page is added.
//
// The search is by value, each piece's alone added up, which is nearly what the
// whole comes to: from the trade as it is, one more piece at a time, keeping
// the most promising trades at each step (a beam search). Those that fit, the
// best for the user first, are then asked about in full. Where a team says no to
// one its pieces' sum says yes to, the search is run again with that learned.
//
// ANOTHER TEAM COMES IN only where nothing the teams in it have will do: each
// CPU team there is is tried as one more, all of them searched at once and the
// best of all those trades asked about first. It takes its side as any CPU team
// does, and deals with two of the others, as the NBA has it.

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
	// And how much better now it makes them (the margin they'd win by)
	gotNow: number;
	givenNow: number;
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
	// How much better it is now
	now: number;
	// How far it is from one that goes, 0 if it does
	gap: number;
};

type State = {
	moves: readonly Move[];
	sides: Side[];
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

// What being worse now than a team takes costs a trade, a point of the margin it
// would win by, and how much better it has to be than one that wasn't.
const NOW_COUNTS = 0.2;
const A_LITTLE = 0.2;

// What a team has said no to costs a trade this much more, so the search goes
// on to others.
const SAID_NO = 0.1;

// With every other team to try, fewer trades are looked at for each.
const LOOKED_AT_EACH = 5_000;
const LEAST_KEPT_EACH = 20;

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

type Held = { piece: Kind; id: number; x: Player | DraftPick; worth: number };

// WHAT EVERYTHING IS WORTH, and to whom, each asked once.
const appraise = async () => {
	const vanilla = new ValueChangeCalculator();
	const neutral = new ValueChangeCalculator({ neutral: true });
	const smart = smartVanillaOn();
	const near = smart ? await ownReadNear() : undefined;
	const valuer = smart ? await ownReadValuer(vanilla) : vanilla;
	const userTid = g.get("userTid");
	const strategies = new Map(
		(await idb.cache.teams.getAll()).map((t) => [t.tid, t.strategy]),
	);

	const known = new Map<string, number>();
	const ask = async (key: string, work: () => Promise<number>) => {
		let value = known.get(key);
		if (value === undefined) {
			value = await work();
			known.set(key, value);
		}
		return value;
	};
	const alone = (
		by: ValueChangeCalculator,
		tid: number,
		partner: number | undefined,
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

	// How good a team is now (the margin it would win by), with a side of a trade
	const teamNow = async (
		tid: number,
		gives: readonly number[],
		gets: readonly Player[],
	) =>
		team.ovr(
			[
				...(await idb.cache.players.indexGetAll("playersByTid", tid)).filter(
					(p) => !gives.includes(p.pid),
				),
				...gets,
			].map((p) => {
				const { ovr, pos } = last(p.ratings);
				return { injury: p.injury, ratings: { ovr, pos }, value: p.value };
			}),
			{ rating: "ovr" },
		);
	const goodNow = new Map<number, number>();
	const betterNow = async (
		tid: number,
		gives: readonly number[],
		gets: readonly Player[],
	) => {
		let now = goodNow.get(tid);
		if (now === undefined) {
			now = await teamNow(tid, [], []);
			goodNow.set(tid, now);
		}
		return (await teamNow(tid, gives, gets)) - now;
	};

	const held = new Map<number, Held[]>();
	const players = new Map<number, Player>();
	return {
		smart,
		betterNow,
		playerOf: (pid: number) => players.get(pid)!,
		near,
		neutral,
		valuer,
		vanilla,
		// All a team has
		heldBy: async (tid: number) => {
			let all = held.get(tid);
			if (!all) {
				all = [];
				for (const x of [
					...(await idb.cache.players.indexGetAll("playersByTid", tid)),
					...(await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid)),
				]) {
					if ("pid" in x) {
						players.set(x.pid, x);
					}
					const piece = "pid" in x ? "pids" : "dpids";
					const id = "pid" in x ? x.pid : x.dpid;
					const worth = -(await alone(
						neutral,
						tid,
						undefined,
						false,
						piece,
						id,
					));
					all.push({ piece, id, x, worth });
				}
				held.set(tid, all);
			}
			return all;
		},
		// To a CPU team that gets it, or gives it up (by trade value, every team of
		// the same strategy reads a piece it gets alike)
		got: (tid: number, { piece, id }: Held) =>
			ask(`got${strategies.get(tid)}${piece}${id}`, () =>
				alone(vanilla, tid, userTid, true, piece, id),
			),
		gotNow: (tid: number, { x }: Held) =>
			smart && "pid" in x
				? ask(`gotNow${tid}p${x.pid}`, () => betterNow(tid, [], [x]))
				: 0,
		givenNow: (tid: number, { x }: Held) =>
			smart && "pid" in x
				? ask(
						`givenNow${x.pid}`,
						async () => -(await betterNow(tid, [x.pid], [])),
					)
				: 0,
		gotNear: (tid: number, { piece, id, x }: Held) =>
			near ? ask(`gotNear${tid}${piece}${id}`, () => near.gets(tid, x)) : 0,
		given: (tid: number, { piece, id }: Held) =>
			ask(
				`given${piece}${id}`,
				async () => -(await alone(vanilla, tid, userTid, false, piece, id)),
			),
		givenNear: (tid: number, { piece, id, x }: Held) =>
			near ? ask(`givenNear${piece}${id}`, () => near.gives(tid, x)) : 0,
	};
};
type Appraised = Awaited<ReturnType<typeof appraise>>;

// A side a team has said no to: what it was to get and give up, besides what was
// in the trade from the start.
type No = { gets: readonly Move[]; gives: readonly Move[] };
const noOf = ({ moves }: State, side: number): No => ({
	gets: moves.filter((move) => move.to === side),
	gives: moves.filter((move) => move.from === side),
});
const isIn = (move: Move, moves: readonly Move[]) =>
	moves.some((x) => x.id === move.id && x.piece === move.piece);
// It gets no more than it did then, and gives up no less, so it's no again.
const noBetter = (now: No, no: No) =>
	now.gets.every((x) => (x.got <= 0 && x.gotNear <= 0) || isIn(x, no.gets)) &&
	no.gives.every(
		(x) => (x.given <= 0 && x.givenNear <= 0) || isIn(x, now.gives),
	) &&
	// (Nor is it rid of anything, or spared it)
	now.gives.every(
		(x) => (x.given >= 0 && x.givenNear >= 0) || isIn(x, no.gives),
	) &&
	no.gets.every((x) => (x.got >= 0 && x.gotNear >= 0) || isIn(x, now.gets));

// WHAT TEAMS HAVE SAID, in any trade with the same start: the sides each said no
// to, and the least it is about to be better now, for one out to win now that
// said no to getting worse.
type Learned = { noes: Map<number, No[]>; leasts: Map<number, number> };

// WHAT IS FAIR FOR PEOPLE, whom nobody asks: even, or only no further from it
// than it was. And for the user too, where the others are all people: where a
// CPU team is asked, what the user gives is the user's to say.
type Fair = { even: boolean; userToo: boolean };

// THE TRADES BETWEEN THESE TEAMS that might do, and what each would say.
const fitter = async (
	league: Appraised,
	start: TradeTeams,
	had: readonly PieceInTrade[],
	{ leasts, noes }: Learned,
	{ even, userToo }: Fair,
) => {
	const { near, smart, valuer, vanilla } = league;
	const n = start.length;
	const sides0 = tradeSides(start);
	const isCpu = start.map(({ tid }, i) => i > 0 && !byPerson(tid));
	const evenness0 =
		isCpu.filter(Boolean).length < n - 1
			? await dealEvenness(start)
			: undefined;

	const nears = { value: 0, near: 0 };
	const moveOf = async (
		from: number,
		to: number,
		held: Held,
	): Promise<Move> => {
		const { id, piece, worth, x } = held;
		const fromTid = start[from]!.tid;
		const toTid = start[to]!.tid;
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
			gotNow: 0,
			givenNow: 0,
			penalty:
				(EACH_PIECE + MOVED_COUNTS * Math.abs(worth)) *
				(had.some((y) => y.piece === piece && y.id === id) ? 0.5 : 1),
			// (Added up in any order, it comes to the same.)
			hash: Math.floor(Math.random() * 2 ** 48),
		};
		if (isCpu[to]) {
			move.got = await league.got(toTid, held);
			move.gotNear = await league.gotNear(toTid, held);
			move.gotNow = await league.gotNow(toTid, held);
		}
		if (isCpu[from]) {
			move.given = await league.given(fromTid, held);
			move.givenNear = await league.givenNear(fromTid, held);
			move.givenNow = await league.givenNow(fromTid, held);
			nears.value += Math.abs(move.given);
			nears.near += Math.abs(move.givenNear);
		}
		return move;
	};

	const moves: Move[] = [];
	const inIt: Move[] = [];
	const rosterSizes: number[] = [];
	for (const [from, t] of start.entries()) {
		const held = await league.heldBy(t.tid);
		rosterSizes.push(held.filter(({ piece }) => piece === "pids").length);
		const mayAdd: Held[] = [];
		for (const one of held) {
			const { piece, id, x } = one;
			if (t[piece].includes(id)) {
				const toTid = destinationOf(start, t, piece, id);
				const to = start.findIndex(({ tid }) => tid === toTid);
				inIt.push(await moveOf(from, to, one));
			} else if (!offLimits(t, x)) {
				mayAdd.push(one);
			}
		}
		const mayAddPicks = orderBy(
			mayAdd.filter(({ piece }) => piece === "dpids"),
			({ worth }) => worth,
			"desc",
		);
		const half = MOST_PICKS / 2;
		for (const one of [
			...mayAdd.filter(({ piece }) => piece === "pids"),
			...(mayAddPicks.length > MOST_PICKS
				? [...mayAddPicks.slice(0, half), ...mayAddPicks.slice(-half)]
				: mayAddPicks),
		]) {
			for (let to = 0; to < n; to++) {
				if (to !== from) {
					moves.push(await moveOf(from, to, one));
				}
			}
		}
	}
	// Whether the salary cap would allow it if each sent out all it may, which is
	// all any other team could help with
	const possible = () =>
		start.every((_, i) => {
			const most = new Map<string, number>();
			let incoming = 0;
			for (const { from, id, piece, salary } of [...inIt, ...moves]) {
				if (from === i) {
					most.set(`${piece}${id}`, salary);
				}
			}
			for (const { salary, to } of inIt) {
				incoming += to === i ? salary : 0;
			}
			return may[i]!(
				incoming,
				[...most.values()].reduce((sum, salary) => sum + salary, 0),
			);
		});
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
	const tooWell = start.map(() => ({ value: 0, near: 0, now: 0 }));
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
			const worse =
				(leasts.get(start[side]!.tid) ?? -Infinity) -
				(s.now - tooWell[side]!.now);
			if (worse > 0) {
				gap += NOW_COUNTS * worse;
			}
		} else if (evenness0 && (side > 0 || userToo)) {
			const lean0 = evenness0.leans[side]!;
			const lean = Math.abs(lean0 + s.value);
			const most = even
				? FAIR_FLOOR * (n - 1)
				: Math.max(Math.abs(lean0), FAIR_FLOOR);
			if (lean > most) {
				gap += lean - most;
			}
		}
		return gap;
	};
	const saidNo = (state: State, side: number) => {
		const known = noes.get(start[side]!.tid);
		if (!known) {
			return false;
		}
		const now = noOf(state, side);
		return known.some((no) => noBetter(now, no));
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
			now: s.now + (gets ? move.gotNow : -move.givenNow),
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
		(worth < 0 ? worth : (userToo ? -1 : GAIN_COUNTS) * worth) - penalty;

	const first = (): State => {
		let sides = start.map((_, i): Side => ({
			incoming: 0,
			outgoing: 0,
			roster: rosterSizes[i]!,
			value: 0,
			near: 0,
			now: 0,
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
	const search = (lookedAt: number, leastKept: number) => {
		const keep = Math.max(
			leastKept,
			Math.round(lookedAt / (moves.length || 1)),
		);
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
				for (const i of [move.from, move.to]) {
					if (saidNo(child, i)) {
						const side = child.sides[i]!;
						child.sides[i] = { ...side, gap: side.gap + SAID_NO };
					}
				}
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
		const no = (side: number) => {
			const { tid } = start[side]!;
			noes.set(tid, [...(noes.get(tid) ?? []), noOf(state, side)]);
			return false;
		};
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
				return no(i);
			}
		}
		for (const [i, side] of sides.entries()) {
			if (!isCpu[i]) {
				continue;
			}
			const said = await askCpu(
				side,
				sides.filter((other) => other !== side),
				{ valuer: vanilla, sayWhy: false },
			);
			if (!said.ok) {
				const direction = smart
					? await ownDirection(side.tid, side.gives, side.gets)
					: undefined;
				if (direction?.reason === "now" && direction.past < 0) {
					// How much worse now it may be: between not at all and this
					const { past, past0 } = direction;
					const now = await league.betterNow(
						side.tid,
						side.gives.pids,
						side.gets.pids.map((pid) => league.playerOf(pid)),
					);
					leasts.set(
						side.tid,
						Math.max(
							leasts.get(side.tid) ?? -Infinity,
							now < 0 ? (now * past0) / (past0 - past) : now + A_LITTLE,
						),
					);
					tooWell[i]!.now = Math.max(
						tooWell[i]!.now,
						state.sides[i]!.now - now,
					);
				}
				return no(i);
			}
		}
		if (evenness0) {
			const { evenFor, leans } = await dealEvenness(teams);
			for (const [i, lean] of leans.entries()) {
				if (
					!isCpu[i] &&
					(i > 0 || userToo) &&
					!evenFor[i] &&
					(even || Math.abs(lean) > Math.abs(evenness0.leans[i]!) + FAIR_FLOOR)
				) {
					return false;
				}
			}
		}
		return true;
	};

	return {
		possible,
		nothingAdded: first,
		search,
		teamsOf: (state: State) => {
			let teams = start;
			for (const { from, to, piece, id } of state.moves) {
				teams = withPiece(teams, start[from]!.tid, start[to]!.tid, piece, id);
			}
			return teams;
		},
		// By value, with what has been learned since
		fits: (state: State) =>
			state.sides.every(
				(side, i) => gapOf(i, side) === 0 && !(isCpu[i] && saidNo(state, i)),
			),
		allTake,
	};
};
type Fitter = Awaited<ReturnType<typeof fitter>>;

// The best for the user of the trades any of these come by that every team in
// it would make.
const bestOf = async (
	fitters: readonly Fitter[],
	lookedAt: number,
	leastKept: number,
) => {
	const found = new Map<Fitter, State[]>();
	const asked = new Set<number>();
	let learned = new Set(fitters);
	for (let round = 0; round < MOST_ROUNDS; round++) {
		for (const one of learned) {
			found.set(one, one.search(lookedAt, leastKept));
		}
		learned = new Set();
		const all = orderBy(
			[...found].flatMap(([from, states]) =>
				states.map((state) => ({ from, state })),
			),
			({ state }) => state.score,
			"desc",
		);
		let askedNow = 0;
		for (const { from, state } of all) {
			// (Not one that what was learned since says no to)
			if (asked.has(state.hash) || !from.fits(state)) {
				continue;
			}
			if (askedNow >= ASKED_A_ROUND) {
				break;
			}
			asked.add(state.hash);
			askedNow += 1;
			const teams = from.teamsOf(state);
			if (await from.allTake(teams, state)) {
				return teams;
			}
			learned.add(from);
		}
		if (askedNow === 0) {
			return;
		}
	}
};

/**
 * The trade with the least added that the salary cap's rules allow and that
 * every team would make, the best for the user of those found. The same
 * teams if nothing has to be added, or undefined if nothing was found.
 *
 * @param had Pieces that were put in it for the user before, which it may have
 * again, but need not.
 * @param others Teams that one of could come into it, if it takes that.
 */
const fitCap = async (
	start: TradeTeams,
	had: readonly PieceInTrade[] = [],
	others: readonly TradeTeam[] = [],
): Promise<TradeTeams | undefined> => {
	const league = await appraise();
	const people = start.slice(1).filter(({ tid }) => byPerson(tid));
	const userToo = people.length === start.length - 1;

	for (const even of people.length > 0 ? [true, false] : [false]) {
		const fair: Fair = { even, userToo };
		const learned: Learned = { noes: new Map(), leasts: new Map() };
		const alone = await fitter(league, start, had, learned, fair);
		if (await alone.allTake(start, alone.nothingAdded())) {
			return start;
		}
		if (!alone.possible()) {
			return;
		}
		const fit = await bestOf([alone], LOOKED_AT, LEAST_KEPT);
		if (fit) {
			return fit;
		}

		if (start.length < MAX_TRADE_TEAMS) {
			const withAnother = [];
			for (const t of others) {
				withAnother.push(
					await fitter(
						league,
						withDestinations([...start, t]) as TradeTeams,
						had,
						learned,
						fair,
					),
				);
			}
			const fitWith = await bestOf(
				withAnother,
				LOOKED_AT_EACH,
				LEAST_KEPT_EACH,
			);
			if (fitWith) {
				return fitWith;
			}
		}
	}
};

export default fitCap;
