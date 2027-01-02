import type { DraftPick, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { tradeDifficulty } from "../../util/difficulty.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import {
	ensureRetention,
	type LeagueOutlook,
} from "../realisticFrontOffice/outlook.ts";
import type { TradeValuer } from "../trade/makeItWork.ts";
import { timed } from "./clock.ts";
import { primedView, viewFor } from "./signing.ts";
import type { SearchStep } from "../../util/searchProgress.ts";
import { tradeReasons } from "./tradeReasons.ts";
import {
	laterOf,
	nearOf,
	tradedAwayCount,
	type Assets,
	type Holdings,
} from "./worth.ts";

// A HUMAN'S OFFER, BY THE GM'S WORTH (docs/smart-cpu.md, layer 2). A CPU
// team takes it if it gains by layer 1's worth and no CPU team keen on what
// it gives would really give more (the market rule, owner 2026-11-13). No
// trade difficulty: whether the GM needs one is for the bench to say.

export type SmartHumanVerdict = {
	gain: number;
	worth: number;
	// The deal is good, but a CPU team would really give more.
	betterElsewhere: boolean;
};

export const smartJudgeOffer = (
	cpuTid: number,
	humanTid: number,
	out: Assets,
	inn: Assets,
) => timed("human offers", () => judgeNow(cpuTid, humanTid, out, inn));

const judgeNow = async (
	cpuTid: number,
	humanTid: number,
	// What the CPU team gives and gets.
	out: Assets,
	inn: Assets,
): Promise<SmartHumanVerdict> => {
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	await view.prime();
	const players: Player[] = [];
	for (const pid of [...out.pids, ...inn.pids]) {
		const p = await idb.cache.players.get(pid);
		if (p) {
			players.push(p);
		}
	}
	for (const tid of outlook.teams.keys()) {
		await ensureRetention(outlook, players, tid);
	}
	const v = await view.verdict(cpuTid, humanTid, out, inn);
	return {
		gain: v.gain,
		worth: v.worth,
		betterElsewhere: v.worth > 0 && !(v.gain > 0),
	};
};

// What a CPU team says when it turns an offer down, by how far it is from a
// deal (titles of its worth).
export const smartRejection = (v: SmartHumanVerdict) => {
	if (v.betterElsewhere) {
		return 'Trade rejected! "I can get more than that elsewhere."';
	}
	const message =
		v.worth > -0.005
			? "Close, but not quite good enough."
			: v.worth > -0.03
				? "That's not a good deal for me."
				: "What, are you crazy?!";
	return `Trade rejected! "${message}"`;
};

// THE SMART CPU ON VANILLA'S RULES (realisticFrontOffice/isOn.ts,
// smartVanillaOn). A human's offer vanilla takes at the league's trade
// difficulty, a CPU team still turns down if it goes against the team's
// direction - a contender left weaker this season and next, a rebuilding team
// left weaker after that - or, both teams contenders, if it helps the human's
// team more than the CPU team in title chances this season and next: no
// poaching a contender's star to double one's own chances - or if by its own
// worth it comes out behind (the owner's call, 2026-11-23): at a trade
// difficulty of 3.5, vanilla's value had 1.9% Dallas give Jason Kidd (37,
// 60) for Marvin Williams (24, 57/62, $7.5M to 2014), a sixth of a title by
// its own read, where the direction checks have nothing to say about a team
// in the middle (docs/smart-cpu.md). Not on an easy trade difficulty (below
// 0), which is there to give the human a discount.
export const humanTradeSettings = { ownRead: true };

// Title chances this season and next at which a team is a contender, and at
// or under which it is rebuilding.
export const CONTENDER = 0.03;
export const REBUILDING = 0.005;
// What a deal may cost a team in its direction before it says no (titles):
// a share of what it has, and at least the model's noise - near the top a
// bench swap moves title chances by a point.
export const DIRECTION_SLACK = 0.005;
export const DIRECTION_SHARE = 0.02;
// A rival contender's gain it won't give: more than this (titles, this season
// and next) and more than this many times its own gain.
export const RIVAL_FLOOR = 0.01;
export const RIVAL_RATIO = 1.5;

export type SmartGuard = (
	| { ok: true }
	| {
			ok: false;
			reason: "now" | "later" | "rival" | "value";
			message: string;
	  }
) & {
	// Title chances this season and next, before and after, for explaining:
	// the CPU team's, and the rival's it won't help.
	cpu?: [number, number];
	human?: [number, number];
	// The deal's worth to the CPU team by its own read (titles), when asked.
	worth?: number;
};

// A team's whole side of a deal.
type Side = { tid: number; gives: Assets; gets: Assets };

const ownReadOn = () => humanTradeSettings.ownRead && tradeDifficulty() >= 0;

export const smartGuardOffer = (
	cpuTid: number,
	humanTid: number,
	// What the CPU team gives and gets.
	out: Assets,
	inn: Assets,
	others?: readonly Side[],
) => timed("human offers", () => guardNow(cpuTid, humanTid, out, inn, others));

const guardNow = async (
	cpuTid: number,
	humanTid: number,
	out: Assets,
	inn: Assets,
	others?: readonly Side[],
) => {
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	await view.prime();
	return guardWith(view, outlook, cpuTid, humanTid, out, inn, others);
};

// Why a CPU team took a person's offer, for its Trade Summary - read before
// the trade is made. None where its own read had it behind (an easy trade
// difficulty's discount): it has no reason of its own to give.
export const whyTookOffer = (
	cpuTid: number,
	humanTid: number,
	// What the CPU team gives and gets.
	out: Assets,
	inn: Assets,
) =>
	timed("human offers", async () => {
		const view = await primedView();
		const o = await view.assetsOf(out);
		const i = await view.assetsOf(inn);
		if (!((await view.dealWorth(cpuTid, humanTid, o, i)) >= 0)) {
			return undefined;
		}
		return (
			await tradeReasons(view, [
				{ tid: cpuTid, partner: humanTid, give: o, get: i },
			])
		)[0];
	});

// THE DIRECTION A TEAM IS HELD TO, if it has one: a contender's this season and
// next, a rebuilding team's after that. `past`: how far what it would hold is
// from the least it takes (titles), below 0 if it's against its direction.
//
// A pick of this draft is whoever does the most for its direction, before and
// after: it can still choose him (choosingFor).
const directionOf = (
	view: ReturnType<typeof viewFor>,
	tid: number,
	held: Holdings,
	// Its title chances this season and next
	near: number,
) => {
	const reason =
		near >= CONTENDER
			? ("now" as const)
			: near <= REBUILDING
				? ("later" as const)
				: undefined;
	if (!reason) {
		return undefined;
	}
	// The seasons after as the team counts them, building toward some for more:
	// by title chances as they stand, a rebuilding team turned down a better
	// pick for being nearer to that and no nearer to a title before it.
	const read = (h: Holdings, gone: number) => {
		const { odds, worths } = view.seasonsNow(
			tid,
			view.choosingFor(tid, h, reason),
			gone,
		);
		return reason === "now" ? nearOf(odds) : laterOf(worths);
	};
	const was = read(held, 0);
	const least = was - Math.max(DIRECTION_SLACK, DIRECTION_SHARE * was);
	return {
		reason,
		message: `Trade rejected! "${
			reason === "now"
				? "We're trying to win now."
				: "We're building for later."
		}"`,
		past: (h: Holdings, gone = 0) => read(h, gone) - least,
	};
};

// The same on a view and outlook of the caller's (the DBA replay's).
export const guardWith = async (
	view: ReturnType<typeof viewFor>,
	outlook: LeagueOutlook,
	cpuTid: number,
	humanTid: number,
	out: Assets,
	inn: Assets,
	// The side of every other team in the deal. Of two teams: the human's, all
	// of this one's.
	others: readonly Side[] = [{ tid: humanTid, gives: inn, gets: out }],
): Promise<SmartGuard> => {
	const o = await view.assetsOf(out);
	const i = await view.assetsOf(inn);
	for (const tid of [cpuTid, humanTid]) {
		await ensureRetention(outlook, [...o.players, ...i.players], tid);
	}
	const cpuHeld = await view.holdingsOf(cpuTid);
	const cpuGets = view.swappedFrom(cpuHeld, o, i);
	const gone = tradedAwayCount(o.players);
	const cpuAfter = nearOf(view.seasonsNow(cpuTid, cpuGets, gone).odds);
	const cpuNear = nearOf(view.seasonsNow(cpuTid, cpuHeld).odds);
	const cpu: [number, number] = [cpuNear, cpuAfter];
	const direction = directionOf(view, cpuTid, cpuHeld, cpuNear);
	if (direction && direction.past(cpuGets, gone) < 0) {
		const { message, reason } = direction;
		return { ok: false, reason, message, cpu };
	}
	if (cpuNear >= CONTENDER) {
		for (const { tid, gives, gets } of others) {
			const held = await view.holdingsOf(tid);
			const before = nearOf(view.seasonsNow(tid, held).odds);
			if (!(before >= CONTENDER)) {
				continue;
			}
			const given = await view.assetsOf(gives);
			const got = await view.assetsOf(gets);
			await ensureRetention(outlook, [...given.players, ...got.players], tid);
			const after = nearOf(
				view.seasonsNow(
					tid,
					view.swappedFrom(held, given, got),
					tradedAwayCount(given.players),
				).odds,
			);
			const gain = after - before;
			const cpuGain = cpuAfter - cpuNear;
			if (gain > RIVAL_FLOOR && gain > RIVAL_RATIO * Math.max(0, cpuGain)) {
				return {
					ok: false,
					reason: "rival",
					message: 'Trade rejected! "I\'m not helping a rival contender."',
					cpu,
					human: [before, after],
				};
			}
		}
	}
	if (ownReadOn()) {
		const worth = await view.dealWorth(cpuTid, humanTid, o, i);
		if (worth < 0) {
			return {
				ok: false,
				reason: "value",
				message: smartRejection({ worth, gain: worth, betterElsewhere: false }),
				cpu,
				worth,
			};
		}
		return { ok: true, cpu, worth };
	}
	return { ok: true, cpu };
};

// A search's valuer (trade/makeItWork.ts) that also asks the CPU team's own
// read: a deal vanilla takes but the team reads as a loss comes back as that
// loss, below every deal it takes and above every deal vanilla turns down, so
// "What would make this work" asks the human for more, and the trading block
// and trade proposals offer only what the team would stand by. Each piece
// the search tries is sized by vanilla alone, and the team's read asked only
// of those it would pick.
export const ownReadValuer = async (
	base: TradeValuer,
	setup?: SearchStep,
): Promise<TradeValuer> => {
	if (!ownReadOn()) {
		return base;
	}
	const view = await primedView(setup);
	return {
		evaluatePiece: (s) => base.evaluate(s),
		async evaluate(s) {
			const dv = await base.evaluate(s);
			if (!(dv > 0) || s.tradingPartnerTid === undefined) {
				return dv;
			}
			const worth = await timed("human offers", async () =>
				view.dealWorth(
					s.tid,
					s.tradingPartnerTid!,
					await view.assetsOf({ pids: s.pidsRemove, dpids: s.dpidsRemove }),
					await view.assetsOf({ pids: s.pidsAdd, dpids: s.dpidsAdd }),
				),
			);
			// A loss of nothing at all is still a loss: below 0.
			return worth >= 0 ? dv : Math.min(worth, -1e-9);
		},
	};
};

// About what a piece is worth to a CPU team that gets it from the user, and
// costs it to give up, by its own read - added up, close enough to ownReadValuer's
// to search by. None where the team's own read isn't asked.
export const ownReadNear = async () => {
	if (!ownReadOn()) {
		return undefined;
	}
	const view = await primedView();
	const userTid = g.get("userTid");
	return {
		gets: async (tid: number, x: Player | DraftPick) => {
			if ("pid" in x) {
				await ensureRetention(view.outlook, [x], tid);
			}
			return view.worthNear(tid, userTid, x);
		},
		gives: async (tid: number, x: Player | DraftPick) =>
			view.costNear(tid, userTid, x),
	};
};

// What the direction a CPU team is held to makes of a deal, for a search that
// was told no to go by: how far from the least it takes that is, and the same of
// no deal at all. Undefined if it's held to none.
export const ownDirection = async (tid: number, gives: Assets, gets: Assets) =>
	timed("human offers", async () => {
		const view = await primedView();
		const held = await view.holdingsOf(tid);
		const near = nearOf(view.seasonsNow(tid, held).odds);
		const direction = directionOf(view, tid, held, near);
		if (!direction) {
			return undefined;
		}
		const o = await view.assetsOf(gives);
		const i = await view.assetsOf(gets);
		await ensureRetention(view.outlook, [...o.players, ...i.players], tid);
		return {
			reason: direction.reason,
			past: direction.past(
				view.swappedFrom(held, o, i),
				tradedAwayCount(o.players),
			),
			past0: direction.past(held),
		};
	});
