import type { LiveBook } from "../../../common/liveFacts.ts";
import type { LiveScore } from "../../../common/types.ts";

// The games live on this device's screen, for the book (liveGames.ts), from
// whoever keeps their scores (sync/connect.ts).
export type LiveScreen = {
	games: () => readonly {
		gid: number;
		score?: LiveScore;
		// Nobody can say how it stands now: the screen it's played on has gone
		// quiet, or it's over there.
		off?: boolean;
	}[];
	book: (gid: number) => LiveBook | undefined;
};

export let liveScreen: LiveScreen = {
	games: () => [],
	book: () => undefined,
};
export const setLiveScreen = (screen: LiveScreen) => {
	liveScreen = screen;
};
