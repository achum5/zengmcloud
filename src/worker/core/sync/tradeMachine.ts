// The trade machine: trades between two human GMs of a shared league.
//
// On the Trade page with a league mate's team, each GM offers a block - the
// players and picks of theirs they'd give that league mate (their side's
// checked pieces). Once both GMs of a pair have offered one, the machine finds
// the deal from the two blocks that is closest to even (trade/evenDeal.ts, BBGM's own valuation of each side) and
// shows it to both. Nothing is traded until BOTH GMs approve that exact deal;
// the second approval makes it, through BBGM's processTrade, published like
// any trade.
//
// Blocks and deals live in one room doc (control/tradeMachine), never in the
// league: they are what each GM is offering, not league history. Every write
// goes through a transaction (transactTradeMachine), and the approval that
// completes a deal also claims it, so two GMs approving at once can't both
// make the trade. A deal is found by whichever device changed a block (or
// pressed Find again) and stored as found - the other device reads it rather
// than working it out again - and it holds only while both blocks are what
// they were when it was found.

import { PHASE } from "../../../common/constants.ts";
import { getTradeBlockedReason } from "../../../common/transactionPhases.ts";
import { idb } from "../../db/index.ts";
import { g, toUI } from "../../util/index.ts";
import { team } from "../index.ts";
import { evenDealIssue, findEvenDeal } from "../trade/evenDeal.ts";
import isUntradable from "../trade/isUntradable.ts";
import processTrade from "../trade/processTrade.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { TradeTeams } from "../../../common/types.ts";
import type {
	SyncTransport,
	TradeMachineBlock,
	TradeMachineDeal,
	TradeMachineDoc,
	TradeMachineSide,
	TradeMachineWrite,
} from "./types.ts";

// A device that claimed a deal and never finished it (closed mid-trade) holds
// it this long before another approval may claim it again.
export const CLAIM_LEASE_MS = 2 * 60 * 1000;

let currentTransport: SyncTransport | undefined;
let unsubscribe: (() => void) | undefined;
let latestDoc: TradeMachineDoc | undefined;

export const setupTradeMachine = (transport: SyncTransport) => {
	teardownTradeMachine();
	if (!transport.subscribeTradeMachine || !transport.transactTradeMachine) {
		return;
	}
	currentTransport = transport;
	unsubscribe = transport.subscribeTradeMachine((doc) => {
		latestDoc = doc;
		void toUI("realtimeUpdate", [["tradeMachine"]]);
	});
};

export const teardownTradeMachine = () => {
	unsubscribe?.();
	unsubscribe = undefined;
	currentTransport = undefined;
	latestDoc = undefined;
};

// On in a shared league with two or more human teams.
export const tradeMachineOn = () =>
	currentTransport !== undefined && g.get("userTids").length > 1;

export const pairKey = (a: number, b: number) =>
	a < b ? `${a}_${b}` : `${b}_${a}`;

const sortedIds = (ids: number[]) =>
	[...new Set(ids)].toSorted((a, b) => a - b);

export const blockKey = (tid: number, toTid: number) => `${tid}_${toTid}`;

// What a team offers a league mate's team, if both are human teams, from this
// season, with something on it.
export const blockOf = (
	doc: TradeMachineDoc | undefined,
	tid: number,
	toTid: number,
	season: number,
	userTids: number[],
): TradeMachineBlock | undefined => {
	const block = doc?.blocks?.[blockKey(tid, toTid)];
	if (
		!block ||
		block.tid !== tid ||
		block.toTid !== toTid ||
		!userTids.includes(toTid) ||
		block.season !== season ||
		!userTids.includes(tid) ||
		block.pids.length + block.dpids.length === 0
	) {
		return undefined;
	}
	return block;
};

const blockText = (block: TradeMachineBlock | undefined) =>
	block
		? `${block.tid}:${sortedIds(block.pids).join(",")}/${sortedIds(block.dpids).join(",")}`
		: "-";

// Both blocks of a pair, in key order: what a deal was found from.
export const basisOf = (
	a: TradeMachineBlock | undefined,
	b: TradeMachineBlock | undefined,
) => {
	const [x, y] = (a?.tid ?? 0) < (b?.tid ?? 0) ? [a, b] : [b, a];
	return `${blockText(x)}|${blockText(y)}`;
};

export const dealHash = (sides: [TradeMachineSide, TradeMachineSide]) =>
	sides
		.map(
			(side) =>
				`${side.tid}:${sortedIds(side.pids).join(",")}/${sortedIds(side.dpids).join(",")}`,
		)
		.join("|");

// The pair's deal, if it was found from the blocks as they are now.
export const currentDeal = (
	doc: TradeMachineDoc | undefined,
	a: number,
	b: number,
	season: number,
	userTids: number[],
): TradeMachineDeal | undefined => {
	const deal = doc?.deals?.[pairKey(a, b)];
	if (!deal || deal.season !== season) {
		return undefined;
	}
	const basis = basisOf(
		blockOf(doc, a, b, season, userTids),
		blockOf(doc, b, a, season, userTids),
	);
	return deal.basis === basis ? deal : undefined;
};

export type ApprovalOutcome = "stale" | "waiting" | "execute";

// An approval, decided inside the transaction: the deal must still be the one
// the GM saw, found from the blocks as they are. The second approval claims
// the deal for its device (unless another device's claim is still live).
export const decideApproval = (
	doc: TradeMachineDoc,
	{
		tid,
		otherTid,
		hash,
		clientId,
		now,
		season,
		userTids,
	}: {
		tid: number;
		otherTid: number;
		hash: string;
		clientId: string;
		now: number;
		season: number;
		userTids: number[];
	},
): { writes: TradeMachineWrite[]; result: ApprovalOutcome } => {
	const key = pairKey(tid, otherTid);
	const deal = currentDeal(doc, tid, otherTid, season, userTids);
	if (!deal || deal.none || deal.hash !== hash) {
		return { writes: [], result: "stale" };
	}
	const approvals = { ...deal.approvals, [String(tid)]: hash };
	const otherApproved = approvals[String(otherTid)] === hash;
	const claimLive =
		deal.claim && deal.claim.by !== clientId
			? now - deal.claim.at < CLAIM_LEASE_MS
			: false;
	if (otherApproved && !claimLive) {
		return {
			writes: [
				[
					["deals", key],
					{ ...deal, approvals, claim: { by: clientId, at: now } },
				],
			],
			result: "execute",
		};
	}
	return {
		writes: [[["deals", key], { ...deal, approvals }]],
		result: "waiting",
	};
};

const teamName = (tid: number) => {
	const t = g.get("teamInfoCache")[tid];
	return t ? `${t.region} ${t.name}` : `Team ${tid}`;
};
const abbrevOf = (tid: number) => g.get("teamInfoCache")[tid]?.abbrev ?? "";

const transact = <T>(
	fn: (doc: TradeMachineDoc) => { writes: TradeMachineWrite[]; result: T },
): Promise<T> => {
	if (!currentTransport?.transactTradeMachine) {
		throw new Error("Connect to a shared league first.");
	}
	return currentTransport.transactTradeMachine(fn);
};

const notify = async (targetTid: number, body: string) => {
	try {
		await getSyncEngine()?.publishNotification({
			title: "Trade machine",
			body,
			targetTids: [targetTid],
			path: "trading_block",
		});
	} catch {
		// A missed push is harmless; the Trading Block shows everything.
	}
};

const toTradeTeams = (
	sides: [TradeMachineSide, TradeMachineSide],
	userTid: number,
): TradeTeams => {
	const mine = sides[0].tid === userTid ? sides[0] : sides[1];
	const theirs = sides[0].tid === userTid ? sides[1] : sides[0];
	return [
		{
			tid: mine.tid,
			pids: mine.pids,
			pidsExcluded: [],
			dpids: mine.dpids,
			dpidsExcluded: [],
		},
		{
			tid: theirs.tid,
			pids: theirs.pids,
			pidsExcluded: [],
			dpids: theirs.dpids,
			dpidsExcluded: [],
		},
	];
};

// Find the pair's deal from both blocks as they stand, and store it (in place
// of any earlier one, so approvals start over) - unless a block changed while
// it was being found.
const findAndStore = async (
	doc: TradeMachineDoc | undefined,
	tid: number,
	otherTid: number,
): Promise<TradeMachineDeal | undefined> => {
	const season = g.get("season");
	const userTids = g.get("userTids");
	const a = blockOf(doc, tid, otherTid, season, userTids);
	const b = blockOf(doc, otherTid, tid, season, userTids);
	if (!a || !b) {
		return undefined;
	}
	const basis = basisOf(a, b);
	const found = await findEvenDeal([
		{ tid: a.tid, pids: a.pids, dpids: a.dpids },
		{ tid: b.tid, pids: b.pids, dpids: b.dpids },
	]);
	const tids: [number, number] =
		tid < otherTid ? [tid, otherTid] : [otherTid, tid];
	let deal: TradeMachineDeal;
	if (found) {
		const byTid = new Map(found.teams.map((t, i) => [t.tid, i] as const));
		const side = (t: number): TradeMachineSide => {
			const team = found.teams[byTid.get(t)!]!;
			return { tid: t, pids: team.pids, dpids: team.dpids };
		};
		const sides: [TradeMachineSide, TradeMachineSide] = [
			side(tids[0]),
			side(tids[1]),
		];
		deal = {
			tids,
			season,
			basis,
			sides,
			dvs: [found.dvs[byTid.get(tids[0])!]!, found.dvs[byTid.get(tids[1])!]!],
			hash: dealHash(sides),
			at: Date.now(),
			foundBy: getSyncEngine()?.localName,
			approvals: {},
			claim: null,
		};
	} else {
		deal = {
			tids,
			season,
			basis,
			none: true,
			hash: "",
			at: Date.now(),
			foundBy: getSyncEngine()?.localName,
			approvals: {},
			claim: null,
		};
	}
	const stored = await transact((current) => {
		const now = basisOf(
			blockOf(current, tid, otherTid, season, userTids),
			blockOf(current, otherTid, tid, season, userTids),
		);
		if (now !== basis) {
			return { writes: [], result: false };
		}
		return {
			writes: [[["deals", pairKey(tid, otherTid)], deal]],
			result: true,
		};
	});
	syncDebugLog("tradeMachine:found", {
		pair: pairKey(tid, otherTid),
		none: !!deal.none,
		stored,
	});
	return stored ? deal : undefined;
};

// Offer (or take back, with nothing) this GM's block to a league mate, then
// find the deal if the league mate has offered one too.
export const setTradeMachineBlock = async (
	otherTid: number,
	pids: number[],
	dpids: number[],
) => {
	const tid = g.get("userTid");
	const season = g.get("season");
	const userTids = g.get("userTids");
	const block: TradeMachineBlock | null =
		pids.length + dpids.length > 0
			? {
					tid,
					toTid: otherTid,
					season,
					pids: sortedIds(pids),
					dpids: sortedIds(dpids),
					at: Date.now(),
					name: getSyncEngine()?.localName,
				}
			: null;
	const key = blockKey(tid, otherTid);
	const doc = await transact((current) => {
		const next: TradeMachineDoc = {
			...current,
			blocks: { ...current.blocks, [key]: block },
		};
		return { writes: [[["blocks", key], block]], result: next };
	});
	latestDoc = doc;

	if (block) {
		if (blockOf(doc, otherTid, tid, season, userTids)) {
			const deal = await findAndStore(doc, tid, otherTid);
			if (deal && !deal.none) {
				await notify(
					otherTid,
					`${abbrevOf(tid)} made you an offer. The machine found an even deal.`,
				);
			}
		} else {
			await notify(otherTid, `${abbrevOf(tid)} made you an offer.`);
		}
	}
	await toUI("realtimeUpdate", [["tradeMachine"]]);
};

export const findTradeMachineDeal = async (otherTid: number) => {
	await findAndStore(latestDoc, g.get("userTid"), otherTid);
	await toUI("realtimeUpdate", [["tradeMachine"]]);
};

// Why this deal can't be made now, or undefined.
const dealIssueNow = async (
	doc: TradeMachineDoc | undefined,
	deal: TradeMachineDeal,
): Promise<string | undefined> => {
	const tradeBlockedReason = getTradeBlockedReason({
		challengeNoTrades: g.get("challengeNoTrades"),
		gameOver: g.get("gameOver"),
		otherTeamsWantToHire: g.get("otherTeamsWantToHire"),
		phase: g.get("phase"),
		spectator: g.get("spectator"),
		tradesAfterDeadline: g.get("tradesAfterDeadline"),
	});
	if (tradeBlockedReason) {
		return `You're not allowed to make trades ${
			tradeBlockedReason === "phase" &&
			g.get("phase") === PHASE.AFTER_TRADE_DEADLINE
				? "after the trade deadline"
				: "now"
		}.`;
	}
	if (!deal.sides) {
		return "No deal fits both blocks.";
	}
	const season = g.get("season");
	const userTids = g.get("userTids");
	for (const side of deal.sides) {
		const toTid = side.tid === deal.tids[0] ? deal.tids[1] : deal.tids[0];
		const block = blockOf(doc, side.tid, toTid, season, userTids);
		for (const pid of side.pids) {
			const p = await idb.cache.players.get(pid);
			if (!p || p.tid !== side.tid || !block?.pids.includes(pid)) {
				return "This deal is out of date.";
			}
			const untradable = isUntradable(p);
			if (untradable.untradable) {
				return `${p.firstName} ${p.lastName}: ${untradable.untradableMsg}`;
			}
		}
		for (const dpid of side.dpids) {
			const dp = await idb.cache.draftPicks.get(dpid);
			if (!dp || dp.tid !== side.tid || !block?.dpids.includes(dpid)) {
				return "This deal is out of date.";
			}
		}
	}
	return evenDealIssue(toTradeTeams(deal.sides, deal.sides[0].tid));
};

export type ApproveResult = {
	status: "stale" | "waiting" | "done" | "failed";
	message?: string;
};

// This GM approves the pair's deal (the exact one it was shown, by hash). The
// second approval makes the trade on this device.
export const approveTradeMachineDeal = async (
	otherTid: number,
	hash: string,
): Promise<ApproveResult> => {
	const tid = g.get("userTid");
	const season = g.get("season");
	const userTids = g.get("userTids");
	const clientId = currentTransport?.clientId ?? "";

	const shown = currentDeal(latestDoc, tid, otherTid, season, userTids);
	if (!shown || shown.hash !== hash) {
		return { status: "stale", message: "This deal changed. Look again." };
	}
	const issue = await dealIssueNow(latestDoc, shown);
	if (issue) {
		return { status: "failed", message: issue };
	}

	const outcome = await transact((doc) =>
		decideApproval(doc, {
			tid,
			otherTid,
			hash,
			clientId,
			now: Date.now(),
			season,
			userTids,
		}),
	);
	syncDebugLog("tradeMachine:approve", {
		pair: pairKey(tid, otherTid),
		outcome,
	});

	if (outcome === "stale") {
		return { status: "stale", message: "This deal changed. Look again." };
	}
	if (outcome === "waiting") {
		await notify(
			otherTid,
			`${abbrevOf(tid)} approved a trade with you. It's yours to approve.`,
		);
		await toUI("realtimeUpdate", [["tradeMachine"]]);
		return { status: "waiting" };
	}

	// Both approved and this device holds the claim: make the trade, after one
	// more look at the league as it is now.
	const key = pairKey(tid, otherTid);
	const issueNow = await dealIssueNow(latestDoc, shown);
	if (issueNow) {
		await transact((doc) => {
			const deal = doc.deals?.[key];
			return deal && deal.hash === hash
				? { writes: [[["deals", key], { ...deal, claim: null }]], result: 0 }
				: { writes: [], result: 0 };
		});
		return { status: "failed", message: issueNow };
	}

	const teams = toTradeTeams(shown.sides!, tid);
	await processTrade(teams, undefined);
	for (const t of teams) {
		const tm = await idb.cache.teams.get(t.tid);
		await team.rosterAutoSort(t.tid, !!tm && !tm.keepRosterSorted);
	}

	// The deal is done, and so are the two blocks it was found from.
	await transact(() => ({
		writes: [
			[["deals", key], null],
			[["blocks", blockKey(tid, otherTid)], null],
			[["blocks", blockKey(otherTid, tid)], null],
		],
		result: 0,
	}));

	await toUI("realtimeUpdate", [["tradeMachine"]]);
	return {
		status: "done",
		message: `Trade with the ${teamName(otherTid)} done!`,
	};
};

// Take back this GM's approval of the pair's deal.
export const withdrawTradeMachineApproval = async (otherTid: number) => {
	const tid = g.get("userTid");
	const key = pairKey(tid, otherTid);
	await transact((doc) => {
		const deal = doc.deals?.[key];
		if (!deal?.approvals[String(tid)]) {
			return { writes: [], result: 0 };
		}
		const approvals = { ...deal.approvals };
		delete approvals[String(tid)];
		return { writes: [[["deals", key], { ...deal, approvals }]], result: 0 };
	});
	await toUI("realtimeUpdate", [["tradeMachine"]]);
};

// For the Trade page with a league mate's team: what each GM offers the
// other, and the deal found from both.
export const getTradeMachineState = (otherTid: number) => {
	const tid = g.get("userTid");
	const userTids = g.get("userTids");
	if (!tradeMachineOn() || otherTid === tid || !userTids.includes(otherTid)) {
		return undefined;
	}
	const season = g.get("season");
	return {
		myBlock: blockOf(latestDoc, tid, otherTid, season, userTids),
		theirBlock: blockOf(latestDoc, otherTid, tid, season, userTids),
		deal: currentDeal(latestDoc, tid, otherTid, season, userTids),
	};
};
