import { useEffect } from "react";
import { toWorker } from "./toWorker.ts";

// THE LIVE GAMES THIS PAGE HAS ON SCREEN, for the rest of the league to see
// who is watching which (worker/core/sync/liveWatchers.ts): each picture of
// one says so while it's up. None while the page is hidden.

const up = new Map<object, number>();

// (Going from one game to the next is one change, not two.)
const SETTLE_MS = 500;
// Said again this often: a page closed without a word stops counting.
const RESTATE_MS = 20_000;

let timer: ReturnType<typeof setTimeout> | undefined;
let said = "";

const say = () => {
	clearTimeout(timer);
	const gids =
		document.visibilityState === "visible" ? [...new Set(up.values())] : [];
	const key = gids.join();
	if (key !== "" || said !== "") {
		said = key;
		toWorker("main", "gamesOnScreen", gids).catch(() => {});
	}
	if (gids.length > 0) {
		timer = setTimeout(say, RESTATE_MS);
	}
};

const changed = () => {
	clearTimeout(timer);
	timer = setTimeout(say, SETTLE_MS);
};

// (At once: a phone freezes a hidden page.)
globalThis.document?.addEventListener("visibilitychange", say);
globalThis.window?.addEventListener("pageshow", say);

// This one is, while it's here. (None: not a live one, or not up yet.)
export const useOnScreen = (gid: number | undefined) => {
	useEffect(() => {
		if (gid === undefined) {
			return;
		}
		const me = {};
		up.set(me, gid);
		changed();
		return () => {
			up.delete(me);
			changed();
		};
	}, [gid]);
};
