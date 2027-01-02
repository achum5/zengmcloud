import { idb } from "../../db/index.ts";
import {
	dealsWithTooFew,
	destinationOf,
	isMultiTeam,
	tradedWith,
	tradeSides,
	withPiece,
} from "../../../common/tradeSides.ts";
import { orderBy } from "../../../common/utils.ts";
import type { TradeTeam, TradeTeams } from "../../../common/types.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import isUntradable from "./isUntradable.ts";
import { askOf, type PieceInTrade } from "./makeItWork.ts";

// WHAT WOULD MAKE A TRADE WORK FOR EVERY TEAM IN IT, however many. The user
// makes the trade, and each of the others judges its whole side as if it made
// all of it with the user (propose.ts askCpu). So each is brought to it on its
// own, the way the one other team of a trade between two is:
//
// - What a team has left to give goes to the user.
// - What a team still wants comes from what the other teams put in for the
//   user here, if that will do it, or else from the user's own.
//
// Teams with something to give go first, so there is something to pass on. No
// piece the user put in is taken out or sent elsewhere. And if it's then a
// trade where a team deals with only one of the others, which the NBA doesn't
// allow, the least piece that puts that right is thrown in, and it is worked
// out again with that in it.

// How one of the other teams is brought to a trade.
export type Approach = {
	// How far the trade is in this team's favor.
	lean: (teams: TradeTeams, side: number) => Promise<number>;
	// It would do it as it stands.
	happy: (teams: TradeTeams, side: number) => Promise<boolean>;
	// The trade with what it takes, or undefined if nothing does it.
	workOut: (
		teams: TradeTeams,
		side: number,
		passOn: PieceInTrade[],
	) => Promise<TradeTeams | undefined>;
};

export type WorkedOut =
	| { teams: TradeTeams; cantDo?: undefined }
	// The team nothing would do it for
	| { teams?: undefined; cantDo: number };

// Trade value (what a player one standard deviation better than the average is
// worth being 1) that is no more than a second-round pick's.
export const NEXT_TO_NOTHING = 0.11;

const PIECES = ["pids", "dpids"] as const;

// Bringing one team to it can move how another sees it, by a little (where a
// team in it will be picking): it is asked again, this many times at most.
const MAX_ROUNDS = 3;

const isIn = (teams: TradeTeams, side: number) => {
	const { gives, gets } = tradeSides(teams)[side]!;
	return [gives, gets].some(
		({ pids, dpids }) => pids.length > 0 || dpids.length > 0,
	);
};

// The pieces put in since, by teams other than this one, for the user.
const putInForUser = (
	teams: TradeTeams,
	start: TradeTeams,
	side: number,
): PieceInTrade[] =>
	teams.flatMap((t, i) =>
		i === 0 || i === side
			? []
			: PIECES.flatMap((piece) =>
					t[piece]
						.filter(
							(id) =>
								!start[i]![piece].includes(id) &&
								destinationOf(teams, t, piece, id) === teams[0].tid,
						)
						.map((id) => ({ tid: t.tid, piece, id })),
				),
	);

const bringAll = async (
	start: TradeTeams,
	approaches: readonly Approach[],
): Promise<WorkedOut> => {
	let sides = start.map((_, side) => side).slice(1);
	if (isMultiTeam(start)) {
		const leans = new Map<number, number>();
		for (const side of sides) {
			leans.set(side, await approaches[side - 1]!.lean(start, side));
		}
		sides = orderBy(
			sides.filter((side) => isIn(start, side)),
			(side) => leans.get(side)!,
			"desc",
		);
	}

	let teams = start;
	for (let round = 0; round < MAX_ROUNDS; round++) {
		let changed = false;
		for (const side of sides) {
			const approach = approaches[side - 1]!;
			if (round > 0 && (await approach.happy(teams, side))) {
				continue;
			}
			const worked = await approach.workOut(
				teams,
				side,
				putInForUser(teams, start, side),
			);
			if (!worked) {
				return { cantDo: side };
			}
			changed ||= worked !== teams;
			teams = worked;
		}
		if (!changed || sides.length === 1) {
			break;
		}
	}
	return { teams };
};

type Link = PieceInTrade & { toTid: number; worth: number };

// The pieces that would get a team that deals with too few of the others to
// deal with one more, the least each could give the other: a draft pick, if
// there is one worth next to nothing. First those from the one of the two that
// comes out of the trade ahead of the other. None if every team deals with
// enough of them.
const leastLinks = async (teams: TradeTeams) => {
	const tid = dealsWithTooFew(teams);
	if (tid === undefined) {
		return [];
	}
	const partners = tradedWith(teams);
	let others = teams.filter(
		(t) => t.tid !== tid && !partners.get(tid)!.has(t.tid),
	);
	// One that needs another too, if any
	const alsoShort = others.filter((t) => partners.get(t.tid)!.size < 2);
	if (alsoShort.length > 0) {
		others = alsoShort;
	}

	const valuer = new ValueChangeCalculator({ neutral: true });
	const dvs = new Map<number, number>();
	for (const [side, { tid }] of teams.entries()) {
		dvs.set(tid, await valuer.evaluate(askOf(teams, side)));
	}
	const t = teams.find((t) => t.tid === tid)!;
	const least = async (from: TradeTeam, to: TradeTeam) => {
		let link: Link | undefined;
		for (const piece of ["dpids", "pids"] as const) {
			const held =
				piece === "dpids"
					? (
							await idb.cache.draftPicks.indexGetAll(
								"draftPicksByTid",
								from.tid,
							)
						).map((dp) => dp.dpid)
					: (await idb.cache.players.indexGetAll("playersByTid", from.tid))
							.filter((p) => !isUntradable(p).untradable)
							.map((p) => p.pid);
			for (const id of held) {
				if (from[piece].includes(id) || from[`${piece}Excluded`].includes(id)) {
					continue;
				}
				const dv = await valuer.evaluate({
					tid: from.tid,
					pidsAdd: [],
					pidsRemove: piece === "pids" ? [id] : [],
					dpidsAdd: [],
					dpidsRemove: piece === "dpids" ? [id] : [],
					tradingPartnerTid: to.tid,
				});
				const worth = Math.max(NEXT_TO_NOTHING, Math.abs(dv));
				if (!link || worth < link.worth) {
					link = { tid: from.tid, piece, id, toTid: to.tid, worth };
				}
			}
		}
		return link;
	};

	const ahead: Link[] = [];
	const behind: Link[] = [];
	for (const other of others) {
		for (const [from, to] of [
			[t, other],
			[other, t],
		] as const) {
			const link = await least(from, to);
			if (link) {
				(dvs.get(from.tid)! >= dvs.get(to.tid)! ? ahead : behind).push(link);
			}
		}
	}
	return [ahead, behind].flatMap((links) =>
		orderBy(links, (link) => link.worth),
	);
};

// `approaches`: how each of the teams after the first is brought to it.
export const workForAll = async (
	teams: TradeTeams,
	approaches: readonly Approach[],
): Promise<WorkedOut> => {
	let start = teams;
	let result = await bringAll(start, approaches);
	// (Each link is one more pair of teams that deal with each other.)
	for (let i = 0; i < teams.length && result.teams; i++) {
		let linked: WorkedOut | undefined;
		for (const { tid, toTid, piece, id } of await leastLinks(result.teams)) {
			const withLink = withPiece(start, tid, toTid, piece, id);
			linked = await bringAll(withLink, approaches);
			if (linked.teams) {
				start = withLink;
				break;
			}
		}
		if (!linked?.teams) {
			break;
		}
		result = linked;
	}
	return result;
};
