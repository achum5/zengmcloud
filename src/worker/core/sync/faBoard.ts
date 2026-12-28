// Multiplayer free-agency board: each user team ranks the free agents it wants
// (blind to the other teams), and when everyone readies up for the next FA day
// the boards resolve BEFORE the day sims, waiver-style:
//
//   - Round by round, each team's claim is its highest-ranked player who is
//     still a free agent, willing to sign with them, and affordable.
//   - A player claimed by one team signs unopposed. A player claimed by
//     several is decided by a single 1-100 roll, with each team's band sized
//     by mood: weight = 1.5^mood, so each +1 of mood multiplies your odds by
//     1.5. Equal moods = even odds.
//   - A team that lands a player is done for the day (one board signing per
//     team per day); losers roll again next round with their next claim.
//
// How each claim resolved - every band, every roll - is recorded to the
// faDayResults store (synced like any other data) so the whole room can see
// exactly what happened and why. No team's board is recorded, though: a board
// is that team's alone, never shown to anybody else. Contracts use the
// engine's own mood-adjusted asking price, and signings go through player.sign
// inside a capture window, so they publish like any other transaction.
//
// In a league with a server of its own it goes otherwise, in the season too:
// faSettle.ts.

import isEqual from "fast-deep-equal";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, toUI } from "../../util/index.ts";
import { player, team } from "../index.ts";
import { getContractDemand } from "../contract/index.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { syncDebugLog } from "./debugLog.ts";
import { isServed } from "./draftNight.ts";
import { moodSum, oddsBands } from "./faOdds.ts";
import { isForNow, settleFaBoards, settlesNow } from "./faSettle.ts";
import { ownBoards } from "./ownBoards.ts";
import { onlyWatches, partHere } from "./partHere.ts";
import { tellRoom } from "./tellRoom.ts";
import type { FaBoardEntry, FaWants, SyncTransport } from "./types.ts";
import type {
	FaDayResultItem,
	FaDayResults,
	FaRollTeam,
} from "../../../common/types.ts";

// Each +1 of mood multiplies a team's odds by this. Chosen deliberately gentle
// so upsets stay common (+1 mood -> 60/40, +3 vs 0 -> 77/23).
const MOOD_ODDS_BASE = 1.5;

let currentTransport: SyncTransport | undefined;
let unsubscribe: (() => void) | undefined;
// (Undefined until the room has said what they are: not the same as none.)
let latestBoards: Record<string, FaBoardEntry | null> | undefined;

export const setupFaBoard = (transport: SyncTransport) => {
	teardownFaBoard();
	currentTransport = transport;
	// (One with a server of its own has them elsewhere: ownBoards.ts.)
	if (isServed()) {
		return;
	}
	unsubscribe = transport.subscribeFaBoard?.((boards) => {
		hear(boards ?? {});
	});
	// A page rendered before the room finished connecting (every fresh mobile
	// load) computed its view as if there were no boards at all.
	void toUI("realtimeUpdate", [[]]);
};

const hear = (boards: Record<string, FaBoardEntry | null>) => {
	const before = shownPids();
	latestBoards = boards;
	// A page from before they came shows no board, and one of the team's other
	// devices may have changed it. (The other teams' are never shown.)
	if (!isEqual(before, shownPids())) {
		void toUI("realtimeUpdate", [[]]);
	}
};

export const teardownFaBoard = () => {
	unsubscribe?.();
	unsubscribe = undefined;
	currentTransport = undefined;
	latestBoards = undefined;
};

// The league's own server (server/) has no listener up between two days: it
// asks what the boards are as each is played.
let askRoom: (() => Promise<Record<string, FaBoardEntry | null>>) | undefined;
export const setFaBoardsAsker = (ask: typeof askRoom) => {
	askRoom = ask;
};

// What the boards are is asked of the room as a day is played. What the
// listener last said isn't enough: on a device that has only just loaded it has
// said nothing yet, and on one whose updates have gone quiet it says what was so
// then - and a team that had set its board since got nobody.
const askForBoards = async (): Promise<boolean> => {
	const transport = currentTransport;
	if (askRoom) {
		latestBoards = await askRoom();
	} else if (transport?.fetchFaBoards) {
		try {
			const boards = await transport.fetchFaBoards();
			if (currentTransport !== transport) {
				return false;
			}
			// (This device's own may still be on its way up: the listener has it.)
			const { clientId } = transport;
			hear(
				latestBoards && clientId in latestBoards
					? { ...boards, [clientId]: latestBoards[clientId]! }
					: boards,
			);
		} catch (error) {
			syncDebugLog("faBoard:no-answer", { error: String(error) });
			return false;
		}
	}
	return true;
};

// Publish this device's team board (empty clears it). Boards are per TEAM: the
// newest entry from any of a team's devices wins.
export const setFaBoard = async ({ pids }: FaWants) => {
	const engine = getSyncEngine();
	if (!engine || !currentTransport?.publishFaBoard) {
		throw new Error("Connect to a shared league first.");
	}
	await currentTransport.publishFaBoard(
		boardEntry({ pids }, { tid: g.get("userTid"), name: engine.localName }),
	);
};

// A team's board as the room keeps it.
export const boardEntry = (
	{ pids, offers, most }: FaWants,
	{ tid, name }: { tid: number; name: string },
): FaBoardEntry | null => {
	const clean = [...new Set(pids)].filter((pid) => typeof pid === "number");
	if (clean.length === 0) {
		return null;
	}
	const theirs = Object.fromEntries(
		clean.flatMap((pid) => (offers?.[pid] ? [[pid, offers[pid]]] : [])),
	);
	return {
		season: g.get("season"),
		tid,
		pids: clean,
		at: Date.now(),
		name,
		...(Object.keys(theirs).length > 0 ? { offers: theirs } : {}),
		...(most === undefined ? {} : { most }),
		...(g.get("phase") === PHASE.FREE_AGENCY ? {} : { inSeason: true }),
	};
};

// The newest board entry per team, for the current season, user teams only.
const boardsPerTeam = (
	boards = Object.values(latestBoards ?? {}),
): Map<number, FaBoardEntry> => {
	const season = g.get("season");
	const userTids = g.get("userTids");
	const newest = new Map<number, FaBoardEntry>();
	for (const entry of boards) {
		if (
			!entry ||
			entry.season !== season ||
			typeof entry.tid !== "number" ||
			!userTids.includes(entry.tid) ||
			!Array.isArray(entry.pids)
		) {
			continue;
		}
		const prev = newest.get(entry.tid);
		if (!prev || (entry.at ?? 0) > (prev.at ?? 0)) {
			newest.set(entry.tid, entry);
		}
	}
	for (const [tid, entry] of newest) {
		if (entry.pids.length === 0) {
			newest.delete(tid);
		}
	}
	return newest;
};

// This device's own team's current board (for the UI).
export const getMyFaBoard = (): FaBoardEntry | undefined => {
	if (isServed()) {
		const mine = boardsPerTeam([ownBoards()?.fa ?? null]).get(g.get("userTid"));
		return mine && isForNow(mine) ? mine : undefined;
	}
	// (A viewer looks at a team, and at nothing it keeps to itself.)
	if (!currentTransport || (onlyWatches() && !partHere()?.team)) {
		return undefined;
	}
	return boardsPerTeam().get(g.get("userTid"));
};

// Whether the room has said what this team's board is. Till then there is none to
// show, nor to change: what's sent takes the place of the one it has.
export const faBoardKnown = () =>
	isServed() ? ownBoards()?.known !== false : latestBoards !== undefined;

const shownPids = () =>
	faBoardKnown() ? (getMyFaBoard()?.pids ?? []) : undefined;

export const faBoardActive = (): boolean =>
	currentTransport !== undefined &&
	(isServed() ? settlesNow() : g.get("phase") === PHASE.FREE_AGENCY);

type Candidate = {
	pid: number;
	name: string;
	mood: number;
	amount: number;
	exp: number;
};

// Ahead of a day's games, or of the season's first.
export const settleBeforeGames = async () => {
	if (isServed() && g.get("phase") !== PHASE.FREE_AGENCY) {
		await resolveFaBoards();
	}
};

// Resolve every team's board for the FA day that's about to sim. Runs at the
// start of each free agency day (freeAgents/play.ts), inside the day's sim -
// so exactly once per day that actually runs, published with the day's
// changes. (It ran just before the day once, and a day that then didn't run
// left its board signings behind for the retry to settle a second time.)
//
// False: the room didn't say what the boards are, and the day has to wait.
export const resolveFaBoards = async (): Promise<boolean> => {
	const served = isServed();
	if (
		served ? !askRoom || !settlesNow() : g.get("phase") !== PHASE.FREE_AGENCY
	) {
		return true;
	}
	if (!(await askForBoards())) {
		return false;
	}
	const boards = boardsPerTeam();
	if (boards.size === 0) {
		return true;
	}
	if (served) {
		await settleFaBoards([...boards.values()]);
		return true;
	}

	const season = g.get("season");
	const daysLeft = g.get("daysLeft");
	const teamInfo = g.get("teamInfoCache");
	const abbrevFor = (tid: number) => teamInfo[tid]?.abbrev ?? `#${tid}`;

	const items: FaDayResultItem[] = [];

	changeTracker.beginSim();
	try {
		const salaryCapType = g.get("salaryCapType");

		// Per team: the ordered list of candidates it can actually sign today.
		// Refusals and cap problems are recorded once, up front (payroll can't
		// change mid-resolution since each team signs at most one player).
		const effective = new Map<number, Candidate[]>();
		for (const [tid, { pids }] of boards) {
			const rows: Candidate[] = [];
			const payroll = await team.getPayroll(tid);
			for (const pid of pids) {
				const p = await idb.cache.players.get(pid);
				if (!p) {
					continue;
				}
				const name = `${p.firstName} ${p.lastName}`;
				if (p.tid !== PLAYER.FREE_AGENT) {
					continue;
				}
				const mood = await player.moodInfo(p, tid);
				if (!mood.willing) {
					items.push({
						type: "refused",
						pid,
						name,
						tid,
						abbrev: abbrevFor(tid),
					});
					continue;
				}
				const amount = mood.contractAmount;
				if (
					salaryCapType !== "none" &&
					payroll + amount - 1 > g.get("salaryCap") &&
					amount - 1 > g.get("minContract")
				) {
					items.push({
						type: "ineligible",
						pid,
						name,
						tid,
						abbrev: abbrevFor(tid),
					});
					continue;
				}
				rows.push({
					pid,
					name,
					mood: moodSum(mood.components),
					amount,
					exp: getContractDemand(p).exp,
				});
			}
			effective.set(tid, rows);
		}

		const taken = new Set<number>();
		const done = new Set<number>();
		let round = 0;
		while (round < 100) {
			round += 1;

			// Current claims: each still-active team's best available candidate.
			const claims = new Map<number, (Candidate & { tid: number })[]>();
			for (const [tid, rows] of effective) {
				if (done.has(tid)) {
					continue;
				}
				const row = rows.find((r) => !taken.has(r.pid));
				if (!row) {
					done.add(tid);
					continue;
				}
				const list = claims.get(row.pid) ?? [];
				list.push({ ...row, tid });
				claims.set(row.pid, list);
			}
			if (claims.size === 0) {
				break;
			}

			for (const [pid, contenders] of claims) {
				taken.add(pid);
				let winner: Candidate & { tid: number };

				if (contenders.length === 1) {
					winner = contenders[0]!;
					items.push({
						type: "unopposed",
						pid,
						name: winner.name,
						round,
						tid: winner.tid,
						abbrev: abbrevFor(winner.tid),
						amount: winner.amount,
						exp: winner.exp,
					});
				} else {
					// Sort by tid for a stable display order; the roll doesn't care.
					contenders.sort((a, b) => a.tid - b.tid);
					const bands = oddsBands(
						contenders.map((c) => MOOD_ODDS_BASE ** c.mood),
					);
					const roll = 1 + Math.floor(Math.random() * 100);
					const winnerIndex = bands.findIndex(
						(b) => roll >= b.lo && roll <= b.hi,
					);
					winner = contenders[winnerIndex === -1 ? 0 : winnerIndex]!;
					const rollTeams: FaRollTeam[] = contenders.map((c, i) => ({
						tid: c.tid,
						abbrev: abbrevFor(c.tid),
						mood: Math.round(c.mood * 10) / 10,
						oddsPct: bands[i]!.pct,
						lo: bands[i]!.lo,
						hi: bands[i]!.hi,
					}));
					items.push({
						type: "contest",
						pid,
						name: winner.name,
						round,
						teams: rollTeams,
						roll,
						winnerTid: winner.tid,
						amount: winner.amount,
						exp: winner.exp,
					});
				}

				const p = await idb.cache.players.get(pid);
				if (p && p.tid === PLAYER.FREE_AGENT) {
					await player.sign(
						p,
						winner.tid,
						{ amount: winner.amount, exp: winner.exp },
						PHASE.FREE_AGENCY,
					);
					await idb.cache.players.put(p);
					await team.rosterAutoSort(winner.tid);
				}
				done.add(winner.tid);
			}
		}

		const results: FaDayResults = {
			key: `${season}-${daysLeft}`,
			season,
			daysLeft,
			items,
			at: Date.now(),
		};
		await idb.cache.faDayResults.put(results);
	} finally {
		changeTracker.endSim();
	}

	syncDebugLog("faBoard:resolved", {
		season,
		daysLeft,
		items: items.length,
	});

	// What came of it, to the teams involved.
	for (const item of items) {
		if (item.type === "unopposed") {
			tellRoom({
				title: `You signed ${item.name}`,
				body: `${helpers.formatCurrency(item.amount / 1000, "M")}/year through ${item.exp}.`,
				targetTids: [item.tid],
				path: "roster",
				post: false,
			});
		}
		if (item.type !== "contest") {
			continue;
		}
		const winner = item.teams.find((t) => t.tid === item.winnerTid);
		for (const t of item.teams) {
			const mine = t.tid === item.winnerTid;
			tellRoom({
				title: mine ? `You won ${item.name}` : `You lost ${item.name}`,
				body: mine
					? `Rolled ${item.roll}, your range was ${t.lo}–${t.hi} (${t.oddsPct}%).`
					: `${winner?.abbrev ?? "Another team"} won: rolled ${item.roll}, your range was ${t.lo}–${t.hi} (${t.oddsPct}%).`,
				targetTids: [t.tid],
				path: "free_agents",
				post: mine && {
					title: `${t.abbrev} won ${item.name}`,
					body: `Rolled ${item.roll}. ${item.teams
						.map(
							({ abbrev, lo, hi, oddsPct }) =>
								`${abbrev} ${lo}–${hi} (${oddsPct}%)`,
						)
						.join(", ")}.`,
					color: t.tid,
					teams: item.teams.map(({ tid }) => tid),
					players: [{ pid: item.pid, name: item.name }],
				},
			});
		}
	}
	return true;
};
