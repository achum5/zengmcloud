// The draft board, in a league with a server of its own (server/): each GM's
// ranking of the prospects, or of everybody there is in a fantasy draft. When
// their time is up, or they are away, the game picks the first of them who is
// still there (draft/runPicks.ts). A board is its team's alone, like the ones
// for free agents (faBoard.ts), and never shown to anybody else.

import isEqual from "fast-deep-equal";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import addFirstNameShort from "../../util/addFirstNameShort.ts";
import { g, toUI } from "../../util/index.ts";
import { player } from "../index.ts";
import { isServed } from "./draftNight.ts";
import { onlyWatches, partHere } from "./partHere.ts";
import type { DraftBoardEntry, SyncTransport } from "./types.ts";

type Boards = Record<string, DraftBoardEntry | null>;

let unsubscribe: (() => void) | undefined;
let latestBoards: Boards | undefined;

export const setupDraftBoard = (transport: SyncTransport) => {
	teardownDraftBoard();
	unsubscribe = transport.subscribeDraftBoard?.((boards) => {
		const before = getMyDraftBoard();
		const isFirst = latestBoards === undefined;
		latestBoards = boards ?? {};
		// (Other teams' are nothing to see, and a page from before there was one
		// has none to show.)
		if (isFirst || !isEqual(getMyDraftBoard(), before)) {
			void toUI("realtimeUpdate", [["playerMovement"]]);
		}
	});
};

export const teardownDraftBoard = () => {
	unsubscribe?.();
	unsubscribe = undefined;
	latestBoards = undefined;
};

// The server asks what the boards are as it picks for somebody.
let askRoom: (() => Promise<Boards>) | undefined;
export const setDraftBoardsAsker = (ask: typeof askRoom) => {
	askRoom = ask;
};

// A team's board as the room keeps it.
export const draftBoardEntry = (
	pids: number[],
	{ tid, name }: { tid: number; name: string },
): DraftBoardEntry | null => {
	const clean = [...new Set(pids)].filter((pid) => Number.isInteger(pid));
	return clean.length > 0 ? { tid, pids: clean, at: Date.now(), name } : null;
};

const pidsOf = (boards: Boards | undefined, tid: number) => {
	let newest: DraftBoardEntry | undefined;
	for (const entry of Object.values(boards ?? {})) {
		if (
			entry?.tid === tid &&
			Array.isArray(entry.pids) &&
			entry.at >= (newest?.at ?? 0)
		) {
			newest = entry;
		}
	}
	return newest?.pids ?? [];
};

// Every GM's, for the picks the game makes for them. (Undefined: they go by
// none.)
export const draftBoards = async () => {
	if (!askRoom || !isServed() || g.get("draftTimeOut") === "cpu") {
		return;
	}
	const boards = await askRoom();
	const userTids = g.get("userTids");
	return (tid: number) => (userTids.includes(tid) ? pidsOf(boards, tid) : []);
};

// This device's own team's board, to show, or undefined where there is none to
// make: with somebody else's team, or only watching.
export const getMyDraftBoard = (): number[] | undefined =>
	!unsubscribe || !isServed() || (onlyWatches() && !partHere()?.team)
		? undefined
		: pidsOf(latestBoards, g.get("userTid"));

// It as the pages show it: whoever on it can still be drafted.
export const draftBoardView = async () => {
	const pids = getMyDraftBoard();
	if (!pids || g.get("draftType") === "freeAgents") {
		return;
	}
	const season = g.get("season");
	const there: Player[] = [];
	for (const pid of pids) {
		const p = await idb.cache.players.get(pid);
		if (
			p &&
			p.tid < 0 &&
			p.tid !== PLAYER.FREE_AGENT &&
			p.tid !== PLAYER.RETIRED &&
			(p.draft.year >= season || g.get("phase") === PHASE.FANTASY_DRAFT)
		) {
			there.push(p);
		}
	}
	// (The prospects are out of a fantasy draft, and it's a board of its own.)
	const isUp = (p: Player) =>
		g.get("phase") !== PHASE.FANTASY_DRAFT || p.tid === PLAYER.UNDRAFTED;
	const up = there.filter(isUp);
	const players = addFirstNameShort(
		await player.formatAll(up, {
			attrs: ["pid", "firstName", "lastName", "age", "injury", "watch"],
			ratings: ["ovr", "pot", "skills", "pos"],
			season,
			showNoStats: true,
			showRookies: true,
			showDraftProspectRookieRatings: true,
			fuzz: true,
		}),
	);
	return {
		players: players.map((p, i) => ({ ...p, draftYear: up[i]!.draft.year })),
		others: there.filter((p) => !isUp(p)).map(({ pid }) => pid),
	};
};
