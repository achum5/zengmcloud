// This device's own team's boards, in a league with a server of its own: what
// its GM ranked for the draft (draftBoard.ts) and in free agency (faBoard.ts).
// Only the team's own devices can read them (server/rules.ts), so they are asked
// for by team, once a page has them to show.

import isEqual from "fast-deep-equal";
import { g, toUI } from "../../util/index.ts";
import { onlyWatches, partHere } from "./partHere.ts";
import type { OwnBoards, SyncTransport } from "./types.ts";

const AGAIN_AFTER_MS = 10_000;

let transport: SyncTransport | undefined;
type Listening = {
	tid: number;
	// Whether it's this device's person's own team.
	isTheirs: boolean;
	stop?: () => void;
	// (Undefined until the room has said what they are: not the same as none.)
	boards?: OwnBoards;
	deadAt?: number;
	again?: ReturnType<typeof setTimeout>;
};
let listening: Listening | undefined;

const refresh = () => {
	void toUI("realtimeUpdate", [["playerMovement"]]);
};

export const setupOwnBoards = (theTransport: SyncTransport) => {
	teardownOwnBoards();
	transport = theTransport;
	// (A page from before there was a room had none to show.)
	refresh();
};

const stopListening = () => {
	clearTimeout(listening?.again);
	listening?.stop?.();
	listening = undefined;
};

export const teardownOwnBoards = () => {
	stopListening();
	transport = undefined;
};

const listenTo = ({ tid, isTheirs }: Pick<Listening, "tid" | "isTheirs">) => {
	stopListening();
	const now: Listening = { tid, isTheirs };
	listening = now;
	now.stop = transport!.subscribeOwnBoards!(
		tid,
		({ fa, draft }) => {
			if (listening !== now) {
				return;
			}
			const boards = { fa, draft };
			// (That there are none is news too, the first time.)
			const isNews = !isEqual(boards, now.boards);
			now.boards = boards;
			if (isNews) {
				refresh();
			}
		},
		() => {
			if (listening !== now) {
				return;
			}
			// Somebody else's team, or the server hasn't heard whose it is yet: it
			// will have in a moment, if it's theirs.
			const before = now.boards;
			now.deadAt = Date.now();
			now.boards = undefined;
			if (before) {
				refresh();
			}
			if (isTheirs) {
				now.again = setTimeout(() => {
					listenTo(now);
				}, AGAIN_AFTER_MS);
			}
		},
	);
};

// Undefined where there are none to make: with nobody's team, only watching.
// `known`: whether the room has said what they are. Till then there are none to
// show, nor to change: what's sent takes the place of what it has.
export const ownBoards = (): (OwnBoards & { known: boolean }) | undefined => {
	const team = partHere()?.team;
	if (!transport?.subscribeOwnBoards || (onlyWatches() && !team)) {
		return;
	}
	const tid = g.get("userTid");
	const isTheirs = team?.tid === tid;
	if (
		listening?.tid !== tid ||
		listening.isTheirs !== isTheirs ||
		(listening.deadAt !== undefined &&
			Date.now() - listening.deadAt > AGAIN_AFTER_MS)
	) {
		listenTo({ tid, isTheirs });
	}
	const boards = listening?.boards;
	return { ...boards, known: boards !== undefined };
};
