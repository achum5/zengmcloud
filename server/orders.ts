// WHAT A GM MAY ASK THE SERVER TO DO, and how it is played: by the game's own
// functions, as that GM's team. Anything not listed is refused.
//
// Those functions were written for a person at the game's own screen, and some
// take any player or team they are given. So who a move is about is checked
// here, against the team the sender's key opened (the room's rules put it on
// the order).

import api from "../src/worker/api/index.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import type { Conditions } from "../src/common/types.ts";

export type Order = {
	id: string;
	tid: number;
	name: string;
	param: any;
	// When the room took it in (the cloud's clock).
	at: number;
};

export type Answer = { ok: true } | { ok: false; why: string };

const conditions = {} as Conditions;
const main = api.main as any;

class Refused extends Error {}

const isPid = (x: unknown): x is number => Number.isInteger(x);

const own = async (pids: unknown, tid: number) => {
	if (!Array.isArray(pids) || pids.length === 0 || !pids.every(isPid)) {
		throw new Refused("That move isn't filled in right.");
	}
	for (const pid of pids) {
		const p = await idb.cache.players.get(pid);
		if (p?.tid !== tid) {
			throw new Refused(
				p
					? `${p.firstName} ${p.lastName} isn't on your team.`
					: "That player isn't on your team.",
			);
		}
	}
	return pids;
};

const said = (reply: unknown) => {
	if (typeof reply === "string") {
		throw new Refused(reply);
	}
};

const PLAYS: Record<string, (param: any, tid: number) => Promise<void>> = {
	sign: async ({ pid, amount, exp }) => {
		if (!isPid(pid) || typeof amount !== "number" || !Number.isInteger(exp)) {
			throw new Refused("That move isn't filled in right.");
		}
		said(await main.acceptContractNegotiation({ pid, amount, exp }));
	},
	release: async ({ pids }, tid) => {
		said(await main.releasePlayer({ pids: await own(pids, tid) }));
	},
	rosterOrder: async ({ pids }, tid) => {
		await main.reorderRosterDrag(await own(pids, tid));
	},
	playingTime: async ({ pid, ptModifier }, tid) => {
		await own([pid], tid);
		if (typeof ptModifier !== "number" || ptModifier < 0 || ptModifier > 2) {
			throw new Refused("That playing time isn't one of the choices.");
		}
		await main.updatePlayingTime({ pid, ptModifier });
	},
	simAtTip: async ({ value }) => {
		await main.updateSimAtTip(value === true);
	},
	// (Both sides have said yes to it before it is sent.)
	trade: async ({ give, get, to }, tid) => {
		if (!g.get("userTids").includes(to) || to === tid) {
			throw new Refused("There's no GM on that team.");
		}
		await own(give, tid);
		for (const pid of Array.isArray(get) ? get : []) {
			if ((await idb.cache.players.get(pid))?.tid !== to) {
				throw new Refused("A player in this trade has since moved.");
			}
		}
		const side = (tid: number, pids: number[]) => ({
			tid,
			pids,
			pidsExcluded: [],
			dpids: [],
			dpidsExcluded: [],
		});
		await main.createTrade([side(tid, give), side(to, await own(get, to))]);
		const { accepted, message } = await main.proposeTrade(false, conditions);
		if (!accepted) {
			throw new Refused(message ?? "The trade isn't allowed.");
		}
	},
	// The GM's own game tonight, ahead of its tip.
	simMyGame: async (_param, tid) => {
		const { season, game } = await import("../src/worker/core/index.ts");
		const mine = (await season.getSchedule(true)).find(
			({ homeTid, awayTid }) => homeTid === tid || awayTid === tid,
		);
		if (!mine) {
			throw new Refused("Your game tonight has already been played.");
		}
		await game.play(1, conditions, mine.gid);
	},
};

// Undefined: it broke off partway, and the league it was played on is no good.
export const playOrder = async (order: Order): Promise<Answer | undefined> => {
	const run = Object.hasOwn(PLAYS, order.name) ? PLAYS[order.name] : undefined;
	if (!run || !g.get("userTids").includes(order.tid)) {
		return { ok: false, why: "That isn't something a GM can do here." };
	}
	const before = g.get("userTid");
	g.setWithoutSavingToDB("userTid", order.tid);
	try {
		await run(order.param ?? {}, order.tid);
		return { ok: true };
	} catch (error) {
		if (error instanceof Refused) {
			return { ok: false, why: error.message };
		}
		console.error(`Order ${order.id} (${order.name}) failed`, error);
		return undefined;
	} finally {
		g.setWithoutSavingToDB("userTid", before);
	}
};
