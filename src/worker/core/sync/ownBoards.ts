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
let listening:
	| { tid: number; stop?: () => void; boards?: OwnBoards; deadAt?: number }
	| undefined;

export const setupOwnBoards = (theTransport: SyncTransport) => {
	teardownOwnBoards();
	transport = theTransport;
	// (A page from before there was a room had none to show.)
	void toUI("realtimeUpdate", [["playerMovement"]]);
};

export const teardownOwnBoards = () => {
	listening?.stop?.();
	listening = undefined;
	transport = undefined;
};

// Undefined where there are none to make: with nobody's team, only watching.
export const ownBoards = (): OwnBoards | undefined => {
	if (!transport?.subscribeOwnBoards || (onlyWatches() && !partHere()?.team)) {
		return;
	}
	const tid = g.get("userTid");
	if (
		listening?.tid !== tid ||
		(listening.deadAt !== undefined &&
			Date.now() - listening.deadAt > AGAIN_AFTER_MS)
	) {
		listening?.stop?.();
		const now: NonNullable<typeof listening> = { tid };
		listening = now;
		now.stop = transport.subscribeOwnBoards(
			tid,
			({ fa, draft }) => {
				if (listening !== now) {
					return;
				}
				const boards = { fa, draft };
				const isNews = !isEqual(boards, now.boards ?? {});
				now.boards = boards;
				if (isNews) {
					void toUI("realtimeUpdate", [["playerMovement"]]);
				}
			},
			() => {
				// (Somebody else's team now, or the server hasn't heard whose it is.)
				now.deadAt = Date.now();
				now.boards = undefined;
			},
		);
	}
	return listening.boards ?? {};
};
