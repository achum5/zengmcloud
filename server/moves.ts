// WHETHER A GM MAY DO WHAT THEY ASK FOR: a check for every call of a GM's
// (sync/serverCalls.ts). The calls were written for a person at the game's own
// screen, and take any player or team they are given. So who a move is about,
// and everything its screen would only have offered, is checked here, as the
// GM whose key it came with (asUser). A check gives back what the call is run
// with; whatever isn't a legal move is Refused.

import { schoolTid } from "../src/common/college.ts";
import { MAX_LEVEL } from "../src/common/budgetLevels.ts";
import { checkCourt } from "../src/common/courtFile.ts";
import { PLAYER } from "../src/common/constants.ts";
import { isOffer } from "../src/common/faOffers.ts";
import { MAX_TRADE_TEAMS, isMultiTeam } from "../src/common/tradeSides.ts";
import type { TradeTeams } from "../src/common/types.ts";
import type { NoteInfo } from "../src/ui/views/Player/Note.tsx";
import api from "../src/worker/api/index.ts";
import { draft, season, trade } from "../src/worker/core/index.ts";
import { draftHeld, pickOf } from "../src/worker/core/sync/draftNight.ts";
import {
	ALREADY_PLAYED,
	isOwnGame,
} from "../src/worker/core/sync/ownGameSimGate.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";

export class Refused extends Error {}

const NOT_FILLED_IN = "That move isn't filled in right.";
const LONGEST_NOTE = 100_000;

export const need = (yes: unknown, why = NOT_FILLED_IN) => {
	if (!yes) {
		throw new Refused(why);
	}
};

// The GM's own team, or the school they coach.
const mine = (tid: unknown) => {
	const sid = g.get("userSid");
	need(
		tid === g.get("userTid") || (sid !== undefined && tid === schoolTid(sid)),
		"That isn't your team.",
	);
};

const own = async (pids: unknown) => {
	need(
		Array.isArray(pids) &&
			pids.length > 0 &&
			new Set(pids).size === pids.length &&
			pids.every(Number.isInteger),
	);
	for (const pid of pids as number[]) {
		const p = await idb.cache.players.get(pid);
		if (!p) {
			throw new Refused("That player isn't on your team.");
		}
		try {
			mine(p.tid);
		} catch {
			throw new Refused(`${p.firstName} ${p.lastName} isn't on your team.`);
		}
	}
	return pids as number[];
};

const ofMyTeam = (param: any) => {
	mine(param.tid);
	return param;
};
const onOff = (key: string) => (param: any) => {
	mine(param.tid);
	need(typeof param[key] === "boolean");
	return param;
};
const oneOf = (tids: unknown) => {
	if (tids !== undefined) {
		need(Array.isArray(tids) && tids.length === 1);
		mine((tids as unknown[])[0]);
	}
};

// (Only one with a player whose contract is up is written down. Anybody may
// start one with a free agent, which is checked as it is.)
const negotiating = async (pid: any) => {
	const { tid = g.get("userTid") } =
		(await idb.cache.negotiations.get(pid)) ?? {};
	need(tid === g.get("userTid"), "You aren't negotiating with him.");
};
const negotiationOf = async (pid: unknown) => {
	await negotiating(pid);
	const props = await api.main.getNegotiationProps(pid as number);
	if (typeof props === "string") {
		throw new Refused(props);
	}
	return props;
};

const JERSEY_NUMBER = /^\d{1,3}$/;

const isOwnNote = async (info: NoteInfo) => {
	switch (info.type) {
		case "player":
			return own([info.pid]);
		case "draftPick":
			return mine((await idb.cache.draftPicks.get(info.dpid))?.tid);
		case "teamSeason":
			return mine(info.tid);
		case "game": {
			const played = await idb.merged.games.get(info.gid);
			return mine(
				played?.teams.find(({ tid }) => tid === g.get("userTid"))?.tid,
			);
		}
	}
	throw new Refused("Only a commissioner can do that.");
};

// A game of theirs that is still to be played.
const ownGame = async (gid: number) => {
	const game = [
		...(await season.getSchedule(true)),
		...(await idb.cache.collegeSchedule()),
	].find((game) => game.gid === gid);
	if (!game) {
		throw new Refused(ALREADY_PLAYED);
	}
	need(isOwnGame(game), "You can only sim your own team's game.");
	return gid;
};

const asIs = (param: any) => param;
const rankedPids = (pids: any) => {
	need(Array.isArray(pids) && pids.length < 1000);
	return pids;
};
const withPid = (param: any) => {
	need(param.pid === undefined || Number.isInteger(param.pid));
	return param;
};

// (What each gives back is what its call takes: the types say so.)
type Api = typeof api;
type Label = {
	[Type in keyof Api & string]: `${Type}.${keyof Api[Type] & string}`;
}[keyof Api & string];
type ParamOf<L extends Label> = L extends `${infer Type}.${infer Name}`
	? Type extends keyof Api
		? Name extends keyof Api[Type]
			? Api[Type][Name] extends (...args: infer Args) => unknown
				? Args[0]
				: never
			: never
		: never
	: never;
type Checks = {
	[L in Label]?: (param: any) => ParamOf<L> | Promise<ParamOf<L>>;
};

export const CHECKS: Record<string, (param: any) => unknown> = {
	"actions.simGame": ownGame,
	"actions.liveGame": ownGame,

	// Only what he asks for: the amounts his negotiation has, for as long.
	"main.acceptContractNegotiation": async ({ pid, amount, exp }) => {
		const { contractOptions, p } = await negotiationOf(pid);
		const asked = [
			...contractOptions,
			{ amount: p.mood.user.contractAmount / 1000, exp: p.contract.exp },
		].find((option) => option.exp === exp);
		need(
			asked && Math.abs(asked.amount * 1000 - amount) <= 1,
			"That isn't what he's asking for any more.",
		);
		return { pid, amount, exp };
	},
	"main.cancelContractNegotiation": async (pid) => {
		need(await idb.cache.negotiations.get(pid));
		await negotiating(pid);
		return pid;
	},
	// (What each asks for is worked out here.)
	"main.reSignAll": async () => {
		const players = [];
		for (const { pid, tid } of await idb.cache.negotiations.getAll()) {
			if (tid === g.get("userTid")) {
				players.push((await negotiationOf(pid)).p);
			}
		}
		return players;
	},
	"main.releasePlayer": async ({ pids }) => ({ pids: await own(pids) }),
	"main.draftUser": async (pid) => {
		need(
			pickOf(g.get("userTid"), await draft.getOrder()),
			"It isn't your pick.",
		);
		const held = await draftHeld();
		need(
			!held,
			held === "start" ? "The draft hasn't started." : "The draft is paused.",
		);
		need(
			(await idb.cache.players.get(pid))?.tid === PLAYER.UNDRAFTED,
			"He isn't there to be drafted.",
		);
		return pid;
	},
	"main.proposeTrade": () => false,
	"main.dropTradeOffer": (hash) => {
		need(typeof hash === "string");
		return hash;
	},

	"main.reorderRosterDrag": own,
	"main.reorderDepthDrag": async ({ pos, sortedPids }) => {
		need(typeof pos === "string");
		// (A depth chart can have a spot nobody is in yet.)
		await own(sortedPids);
		return { pos, sortedPids };
	},
	"main.autoSortRoster": (param = {}) => {
		oneOf(param.tids);
		return param;
	},
	"main.resetPlayingTime": (tids) => {
		oneOf(tids);
		return tids;
	},
	"main.updatePlayingTime": async ({ pid, ptModifier }) => {
		await own([pid]);
		need(
			ptModifier >= 0 && ptModifier <= 2,
			"That playing time isn't one of the choices.",
		);
		return { pid, ptModifier };
	},
	"main.updateKeepRosterSorted": onOff("keepRosterSorted"),
	"main.updateRestInGarbageTime": onOff("restInGarbageTime"),
	"main.updatePlayThroughInjuries": (param) => {
		mine(param.tid);
		need(param.value >= 0 && param.value <= 1000);
		return param;
	},
	"main.updateRotation": ofMyTeam,
	"main.updateSimAtTip": (value) => value === true,

	"main.updateBudget": ({ budgetLevels, school, ...param }) => {
		need(budgetLevels && typeof budgetLevels === "object");
		const levelOf = (
			key: "coaching" | "facilities" | "health" | "scouting",
		) => {
			const level = budgetLevels[key];
			need(level === undefined || Number.isNaN(level) || level >= 1);
			return Math.min(Math.round(level ?? Number.NaN), MAX_LEVEL);
		};
		const { ticketPrice } = budgetLevels;
		need(Number.isNaN(ticketPrice) || ticketPrice >= 0);
		return {
			budgetLevels: {
				coaching: levelOf("coaching"),
				facilities: levelOf("facilities"),
				health: levelOf("health"),
				scouting: levelOf("scouting"),
				ticketPrice,
			},
			adjustForInflation: param.adjustForInflation === true,
			autoTicketPrice: param.autoTicketPrice === true,
			...(school ? { school: true } : {}),
		};
	},
	"main.toggleColaOptOut": () => undefined,
	"main.autoProtect": (tid) => {
		mine(tid);
		return tid;
	},
	"main.updateProtectedPlayers": async ({ tid, protectedPids }) => {
		mine(tid);
		const draft = g.get("expansionDraft");
		need(
			Array.isArray(protectedPids) &&
				draft.phase === "protection" &&
				protectedPids.length <= draft.numProtectedPlayers,
			"That's more players than you can protect.",
		);
		if (protectedPids.length > 0) {
			await own(protectedPids);
		}
		return { tid, protectedPids };
	},

	"main.preRetireJerseyNumber": async ({ tid, pid, number }) => {
		mine(tid);
		need(number === undefined || JERSEY_NUMBER.test(number));
		if (number !== undefined) {
			// (Whoever has played for them, wherever he plays now.)
			const p = await idb.cache.players.get(pid);
			need(
				p?.tid === tid || p?.stats.some((row) => row.tid === tid),
				"He hasn't played for your team.",
			);
		}
		return { tid, pid, number };
	},
	"main.retiredJerseyNumberDelete": ofMyTeam,
	"main.retiredJerseyNumberUpsert": ({ tid, i, info }) => {
		mine(tid);
		need(i === undefined || (Number.isInteger(i) && i >= 0));
		const { number, seasonRetired, seasonTeamInfo, pid, text } = info;
		need(
			JERSEY_NUMBER.test(number) &&
				[seasonRetired, seasonTeamInfo].every(Number.isInteger) &&
				(pid === undefined || Number.isInteger(pid)) &&
				typeof text === "string" &&
				text.length < 1000,
		);
		return {
			tid,
			i,
			info: { number, seasonRetired, seasonTeamInfo, pid, text },
		};
	},
	"main.setNote": async ({ editedNote, ...info }) => {
		need(typeof editedNote === "string" && editedNote.length < LONGEST_NOTE);
		await isOwnNote(info);
		return { ...info, editedNote };
	},

	// How their team, its players and its building look.
	"main.setTeamImage": (param) => {
		mine(param.tid);
		need(typeof param.imgURL === "string");
		return param;
	},
	"main.setJerseySkin": (param) => {
		mine(param.tid);
		need(param.side === "home" || param.side === "away");
		return param;
	},
	"main.resetTeamPlayersGear": ofMyTeam,
	"main.updateScoreBug": ofMyTeam,
	"main.updateTeamCourt": ({ tid, court, uploaded }) => {
		mine(tid);
		const checked = court === undefined ? undefined : checkCourt(court);
		if (typeof checked === "string") {
			throw new Refused(checked);
		}
		return { tid, court: checked, uploaded };
	},
	"main.updateTeamGear": ofMyTeam,
	"main.updateTeamStadium": ofMyTeam,
	"main.updateTeamUniform": ofMyTeam,
	"main.storeCourtPicture": asIs,
	"main.storeScoreBugFont": asIs,

	// (These go by whose bet it is and what the book has, and by whose school
	// it is.)
	"main.sportsbookPlaceBet": asIs,
	"main.sportsbookPlaceBetSlip": asIs,
	"main.collegeApplyForJob": asIs,
	"main.collegeFollowSchool": asIs,
	"main.collegeRecruitAction": withPid,
	"main.collegeRetentionAction": withPid,
	"main.collegeSchoolRecruitAction": withPid,
	"main.collegeSetAutoRecruit": ({ auto }) => ({ auto: auto === true }),
	"main.collegeSignWalkOn": (pid) => {
		need(
			g.get("college") && Number.isInteger(pid),
			"The league's server doesn't do that.",
		);
		return pid;
	},
	"main.collegeStayAction": withPid,

	"main.draftSetReady": (param) => {
		const { untilStep, unreadyOnTrade } =
			param !== null && typeof param === "object"
				? param
				: { untilStep: param, unreadyOnTrade: undefined };
		need(untilStep === null || Number.isFinite(untilStep));
		return { untilStep, unreadyOnTrade };
	},
	"main.draftBoardSet": rankedPids,
	"main.faBoardSet": (param) => {
		// (A page from before there were offers sends the ranking alone.)
		const {
			pids,
			offers = {},
			most,
		} = Array.isArray(param) ? { pids: param } : (param ?? {});
		rankedPids(pids);
		need(
			offers &&
				typeof offers === "object" &&
				!Array.isArray(offers) &&
				Object.keys(offers).length <= pids.length &&
				Object.values(offers).every(isOffer),
		);
		need(
			most === undefined ||
				(Number.isInteger(most) && most >= 0 && most <= 1000),
		);
		return { pids, offers, most };
	},

	"undoLog.undo": (key) => {
		need(Number.isInteger(key));
		return key;
	},
} satisfies Checks;

// The trade a GM has put together, with everybody in it where they say he is.
export const checkTrade = async (teams: unknown): Promise<TradeTeams> => {
	need(
		Array.isArray(teams) &&
			teams.length >= 2 &&
			teams.length <= MAX_TRADE_TEAMS,
	);
	const tids = (teams as TradeTeams).map(({ tid }) => tid);
	need(
		tids[0] === g.get("userTid") &&
			new Set(tids).size === tids.length &&
			tids.every((tid) => {
				const t = g.get("teamInfoCache")[tid];
				return t && !t.disabled;
			}),
	);
	need(
		(teams as TradeTeams).some(
			({ pids, dpids }) => pids.length + dpids.length > 0,
		),
	);
	// With more than two, everything in it says which of the others gets it.
	if (isMultiTeam(teams as TradeTeams)) {
		for (const t of teams as TradeTeams) {
			for (const piece of ["pids", "dpids"] as const) {
				need(
					t[piece].every((id) => {
						const to = t.to?.[piece]?.[id];
						return to !== undefined && to !== t.tid && tids.includes(to);
					}),
				);
			}
		}
	}
	const asked = structuredClone(teams as TradeTeams);
	const good = await trade.updatePlayers(structuredClone(asked));
	for (const [i, { pids, dpids }] of asked.entries()) {
		need(
			pids.every((pid) => good[i]!.pids.includes(pid)) &&
				dpids.every((dpid) => good[i]!.dpids.includes(dpid)),
			"Somebody in this trade has since moved.",
		);
	}
	return good;
};

// A number that isn't one is nobody's move. (The budget's say "as it was".)
export const allNumbers = (value: unknown): boolean =>
	typeof value === "number"
		? Number.isFinite(value)
		: value === null || typeof value !== "object"
			? true
			: Object.values(value).every(allNumbers);
