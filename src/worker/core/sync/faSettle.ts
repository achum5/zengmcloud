// THE BOARDS SETTLED, in a league with a server of its own (server/): at the
// start of each day of free agency, and out of it before the next day's games,
// where whoever has been cut since goes the same way. (Anywhere else it's
// faBoard.ts that does it, for free agency alone.)

import { canSignFreeAgentsInPhase } from "../../../common/transactionPhases.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { offerAmount, type FaPrice } from "../../../common/faOffers.ts";
import type {
	FaDayResultItem,
	FaDayResults,
	Player,
} from "../../../common/types.ts";
import { orderBy } from "../../../common/utils.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { getHardCap } from "../../util/getHardCap.ts";
import { g, helpers } from "../../util/index.ts";
import { getContractDemand } from "../contract/index.ts";
import { player, season, team } from "../index.ts";
import {
	drawFreeAgents,
	type Claim,
	type Drawn,
	type TeamAfter,
	type Want,
} from "./faDraw.ts";
import { moodSum, oddsBands } from "./faOdds.ts";
import { tellRoom } from "./tellRoom.ts";
import type { FaBoardEntry } from "./types.ts";

const ROLL = 1000;

// When free agents are signed through the boards, and never at once.
export const settlesNow = () => {
	const phase = g.get("phase");
	return (
		phase === PHASE.FREE_AGENCY ||
		(!g.get("college") && canSignFreeAgentsInPhase(phase))
	);
};

// (One from free agency says nothing about whom a team wants in January.)
export const isForNow = (entry: FaBoardEntry) =>
	(entry.inSeason === true) === (g.get("phase") !== PHASE.FREE_AGENCY);

// Whether anybody on it is still to be had.
export const hasFreeAgents = async ({ pids }: FaBoardEntry) => {
	for (const pid of pids) {
		if ((await idb.cache.players.get(pid))?.tid === PLAYER.FREE_AGENT) {
			return true;
		}
	}
	return false;
};

export const priceFor = (p: Player, ask: number): FaPrice => ({
	normal: getContractDemand(p).amount,
	ask,
	minContract: g.get("minContract"),
	maxContract: g.get("maxContract"),
});

const rosterOf = (tid: number) =>
	idb.cache.players.indexGetAll("playersByTid", tid);

// How many more a GM would have their board sign: as many as they said, less
// whoever on it is theirs by now. (Undefined: they said nothing.)
export const mostLeft = async ({ tid, pids, most }: FaBoardEntry) => {
	if (most === undefined) {
		return;
	}
	const wanted = new Set(pids);
	return Math.max(
		0,
		most - (await rosterOf(tid)).filter(({ pid }) => wanted.has(pid)).length,
	);
};

// How many more it does: no more than there is room for, if they said nothing.
export const leftToSign = async (entry: FaBoardEntry) => {
	const spots = Math.max(
		0,
		g.get("maxRosterSize") - (await rosterOf(entry.tid)).length,
	);
	const left = await mostLeft(entry);
	if (left === undefined) {
		return spots;
	}
	// (There's a roster limit to every day of games.)
	return g.get("phase") === PHASE.FREE_AGENCY ? left : Math.min(left, spots);
};

type WantHere = Want & { p: Player; price: FaPrice; over?: number };

const teamAfter = async (entry: FaBoardEntry): Promise<TeamAfter<WantHere>> => {
	const { tid } = entry;
	const wants: WantHere[] = [];
	for (const pid of entry.pids) {
		const p = await idb.cache.players.get(pid);
		if (p?.tid !== PLAYER.FREE_AGENT) {
			continue;
		}
		const { willing, components, contractAmount } = await player.moodInfo(
			p,
			tid,
		);
		if (willing) {
			const price = priceFor(p, contractAmount);
			wants.push({
				pid,
				p,
				mood: moodSum(components),
				normal: price.normal,
				price,
				over: entry.offers?.[pid],
			});
		}
	}

	const payroll = await team.getPayroll(tid);
	const roster = await rosterOf(tid);
	const minContract = g.get("minContract");
	const cap = g.get("salaryCapType") === "none" ? Infinity : g.get("salaryCap");
	const hardCap = getHardCap(tid);
	// The same rules as contractNegotiation/accept.ts has.
	const fits = (amount: number, inHand: Claim[]) => {
		const with_ = inHand.reduce((sum, c) => sum + c.amount, payroll) + amount;
		const isMin = amount - 1 <= minContract;
		return (
			(with_ - 1 <= cap || isMin) &&
			(with_ - 1 <= hardCap ||
				(isMin && roster.length + inHand.length < g.get("maxRosterSize")))
		);
	};
	const left = await leftToSign(entry);
	return {
		tid,
		// (One a day in free agency, so that nobody's money does it all on the
		// first.)
		places: g.get("phase") === PHASE.FREE_AGENCY ? Math.min(1, left) : left,
		wants,
		pays: ({ price, over }, inHand) => {
			const offer = offerAmount(price, over);
			if (fits(offer, inHand)) {
				return offer;
			}
			// (As much of it as there is room for.)
			const room =
				Math.min(cap, hardCap) -
				inHand.reduce((sum, claim) => sum + claim.amount, payroll);
			const amount = Math.max(price.ask, Math.floor(room / 10) * 10);
			return amount < offer && fits(amount, inHand)
				? amount
				: fits(price.ask, inHand)
					? price.ask
					: undefined;
		},
	};
};

const resultOf = (
	{ after, winner }: Drawn<WantHere>,
	exp: number,
): FaDayResultItem => {
	const abbrevOf = (tid: number) => g.get("teamInfoCache")[tid]!.abbrev;
	const { want, amount } = after.find(({ tid }) => tid === winner)!;
	const item = {
		pid: want.pid,
		name: `${want.p.firstName} ${want.p.lastName}`,
		round: 1,
		amount,
		exp,
	};
	if (after.length === 1) {
		return {
			type: "unopposed",
			...item,
			tid: winner,
			abbrev: abbrevOf(winner),
		};
	}
	const all = orderBy(after, ["weight", "tid"], ["desc", "asc"]);
	const bands = oddsBands(
		all.map(({ weight }) => weight),
		ROLL,
	);
	const teams = all.map(({ tid, want, amount }, i) => ({
		tid,
		abbrev: abbrevOf(tid),
		mood: Math.round(want.mood * 10) / 10,
		amount,
		oddsPct: bands[i]!.pct,
		lo: bands[i]!.lo,
		hi: bands[i]!.hi,
	}));
	// (The draw has been made: this is where in the winner's range it came.)
	const { lo, hi } = teams.find(({ tid }) => tid === winner)!;
	return {
		type: "contest",
		...item,
		teams,
		roll: lo + Math.floor(Math.random() * (hi - lo + 1)),
		winnerTid: winner,
	};
};

const contractText = (amount: number, exp: number) =>
	`${helpers.formatCurrency(amount / 1000, "M")}/year through ${exp}`;

const tellTeams = (items: FaDayResultItem[]) => {
	for (const item of items) {
		if (item.type === "unopposed") {
			tellRoom({
				title: `You signed ${item.name}`,
				body: `${contractText(item.amount, item.exp)}.`,
				targetTids: [item.tid],
				path: "roster",
				post: false,
			});
		} else if (item.type === "contest") {
			const winner = item.teams.find(({ tid }) => tid === item.winnerTid)!;
			for (const t of item.teams) {
				const range = `Rolled ${item.roll}, your range was ${t.lo}–${t.hi} (${t.oddsPct}%).`;
				tellRoom(
					t === winner
						? {
								title: `You signed ${item.name}`,
								body: `${contractText(item.amount, item.exp)}. ${range}`,
								targetTids: [t.tid],
								path: "roster",
								post: {
									title: `${t.abbrev} won ${item.name}`,
									body: `${contractText(item.amount, item.exp)}. Rolled ${item.roll}. ${item.teams
										.map(
											({ abbrev, lo, hi, oddsPct }) =>
												`${abbrev} ${lo}–${hi} (${oddsPct}%)`,
										)
										.join(", ")}.`,
									color: t.tid,
									teams: item.teams.map(({ tid }) => tid),
									players: [{ pid: item.pid, name: item.name }],
								},
							}
						: {
								title: `You lost ${item.name}`,
								body: `${winner.abbrev} got him. ${range}`,
								targetTids: [t.tid],
								path: "free_agents",
								post: false,
							},
				);
			}
		}
	}
};

// What day this is, as its results are kept.
const dayNow = async (): Promise<
	Pick<FaDayResults, "key" | "daysLeft" | "day" | "date"> | undefined
> => {
	const year = g.get("season");
	const phase = g.get("phase");
	if (phase === PHASE.FREE_AGENCY) {
		const daysLeft = g.get("daysLeft");
		return { key: `${year}-${daysLeft}`, daysLeft };
	}
	if (phase === PHASE.PRESEASON) {
		return { key: `${year}-day0`, daysLeft: 0, day: 0 };
	}
	const next = (await season.getSchedule(true))[0];
	return next
		? {
				key: `${year}-day${next.day}`,
				daysLeft: 0,
				day: next.day,
				...(next.date === undefined ? {} : { date: next.date }),
			}
		: undefined;
};

export const settleFaBoards = async (boards: FaBoardEntry[]) => {
	const now = await dayNow();
	if (!now) {
		return;
	}
	const before =
		(await idb.cache.faDayResults.get(now.key)) ??
		((await (idb.league as any).get("faDayResults", now.key)) as
			| FaDayResults
			| undefined);
	// (A day is settled once, though it may take more than one try to play it:
	// then there are only the boards changed since.)
	const theirs = boards.filter(
		(entry) => isForNow(entry) && (!before || entry.at > before.at),
	);
	if (theirs.length === 0) {
		return;
	}
	changeTracker.beginSim();
	try {
		const teams = [];
		for (const entry of theirs) {
			teams.push(await teamAfter(entry));
		}
		const drawn = orderBy(
			drawFreeAgents(teams),
			({ pid, after }) =>
				after.find(({ want }) => want.pid === pid)!.want.p.value,
			"desc",
		);
		const items: FaDayResultItem[] = [];
		for (const draw of drawn) {
			const { p } = draw.after[0]!.want;
			const { exp } = getContractDemand(p);
			const { amount } = draw.after.find(({ tid }) => tid === draw.winner)!;
			items.push(resultOf(draw, exp));
			await player.sign(p, draw.winner, { amount, exp }, g.get("phase"));
			await idb.cache.players.put(p);
			await team.rosterAutoSort(draw.winner);
		}
		if (items.length === 0 && g.get("phase") !== PHASE.FREE_AGENCY) {
			return;
		}
		await idb.cache.faDayResults.put({
			...now,
			season: g.get("season"),
			items: [...(before?.items ?? []), ...items],
			at: Date.now(),
		});
		tellTeams(items);
	} finally {
		await changeTracker.savesStarted();
		changeTracker.endSim();
	}
};
