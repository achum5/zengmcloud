import { logLineNow } from "../views/LiveGame/court3d/runLog.ts";

// LOAD THE PAGE AGAIN AS A NEW LOAD, NOT AS A RELOAD.
//
// On iOS a reload hands the new page the old one's view state: WebKit saves
// the zoom, the scroll position, the exposed rect and the obscured insets to
// the history item when a Reload starts, and puts them back when it completes
// (HistoryController::updateForReloadOrReplace, then
// FrameLoader::checkLoadCompleteForThisFrame -> WebPage::restorePageState). A
// plain navigation restores none of it, and neither does opening the app.
//
// This app draws itself after the load completes, so all of that lands on a
// near-empty page, and an installed app came back from "Update and refresh"
// with the bar at the foot of the live game floating mid-screen and the court
// half under the header - until it was swiped closed and opened again. A new
// load of the same address is what opening it again does.
//
// `why`, if the page asks for it itself: said in the 3D game's log, so a page
// that went in the middle of a game tells whether it was this (and which) or
// the browser throwing the page out (no line at all).
//
// (Said once: a newer version asks twice, as it is activated and as it takes
// the page over - initServiceWorker.tsx.)
let said = false;
export const freshReload = (why?: string) => {
	if (why !== undefined && !said) {
		said = true;
		logLineNow(`page loaded again: ${why}`);
	}
	const { pathname, search } = window.location;
	// (Without the #: the same address with one is only a jump within the
	// page, not a load.)
	window.location.replace(`${pathname}${search}`);
};

// A LIVE GAME IS NEVER LOADED AWAY UNDER ITS WATCHER.
//
// Every reload this page asks for by itself - a newer version of the game
// (initServiceWorker.tsx), a league mate's newer save format, a part of an
// old version gone (staleChunk.ts), the league's worker shut down by the
// browser (promiseWorker.ts) - used to go at once, whatever was on screen.
// In the middle of a live game that was the game gone: the page came back on
// the schedule with its final score on it. The game needs none of them to
// play to its end - its plays are all on the page, its 3D court stages in
// workers of its own - so each waits until no live game is playing here (it
// reached its final, or the page was left), then goes.
let playing = 0;
const waiting: (() => void)[] = [];

// A live game page playing (until its final, or it is left). Call the
// returned function once, when it is over here.
export const holdReloads = (): (() => void) => {
	playing += 1;
	let done = false;
	return () => {
		if (done) {
			return;
		}
		done = true;
		playing -= 1;
		if (playing === 0) {
			for (const fn of waiting.splice(0)) {
				fn();
			}
		}
	};
};

export const liveGamePlaying = () => playing > 0;

// `fn` now, or once no live game is playing here.
export const whenNoLiveGame = (fn: () => void) => {
	if (playing === 0) {
		fn();
	} else {
		waiting.push(fn);
	}
};

// freshReload, once no live game is playing here.
let reloadQueued = false;
export const freshReloadWhenFree = (why: string) => {
	if (reloadQueued) {
		return;
	}
	reloadQueued = true;
	if (playing > 0) {
		logLineNow(`page to load again after this game: ${why}`);
	}
	whenNoLiveGame(() => {
		freshReload(why);
	});
};
