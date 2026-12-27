import Bugsnag from "@bugsnag/browser";
import { PWBHost } from "promise-worker-bi";
import { freshReloadWhenFree } from "./freshReload.ts";
import { loadLogStep } from "./loadLog.ts";
import { asksNow } from "./pendingAsks.ts";
import { logLineNow } from "../views/LiveGame/court3d/runLog.ts";
import { sharedWorkerName, watchForStuckWorker } from "./handover.ts";
import { savedAnswers } from "../views/LiveGame/court3d/savedParts.ts";

const workerPath =
	__NODE_ENV === "production"
		? `/gen/worker-${window.bbgmVersion}.js`
		: "/gen/worker.js";
const workerName = sharedWorkerName();
const worker = window.useSharedWorker
	? new SharedWorker(workerPath, { type: "module", name: workerName })
	: new Worker(workerPath, { type: "module" });

export const promiseWorker = new PWBHost(worker);

// A worker whose own file didn't load (or didn't run) never answers, and
// nothing else says so: the loading screen takes it from here (index.html
// bootFailed - the game loaded again from the site). Once the worker has
// answered, bootFailed ignores it.
worker.addEventListener("error", (event) => {
	window.bootFailed?.(
		"backend",
		event instanceof ErrorEvent && event.message
			? event.message
			: "its file didn't load",
	);
});

// The worker's hello as it starts ([2, tab number] in promise-worker-bi's
// messages): in the loading screen's log, it tells a worker that never ran
// from one that ran but didn't answer, and tab 1+ = one this page shares
// with the game open elsewhere.
const helloHeard = new AbortController();
const onHello = (event: MessageEvent) => {
	if (Array.isArray(event.data) && event.data[0] === 2) {
		helloHeard.abort();
		window.bootLog?.(`backend started, tab ${event.data[1]}`);
	}
};
if (window.useSharedWorker) {
	(worker as SharedWorker).port.addEventListener("message", onHello, {
		signal: helloHeard.signal,
	});
	watchForStuckWorker({
		path: workerPath,
		name: workerName,
		heard: helloHeard.signal,
		log: (text) => {
			window.bootLog?.(text);
		},
		onGone: () => {
			window.location.reload();
		},
	});
} else {
	(worker as Worker).addEventListener("message", onHello, {
		signal: helloHeard.signal,
	});
}

promiseWorker.addEventListener("error", ({ error }) => {
	loadLogStep(`worker error ${error?.message ?? error}`);
	Bugsnag.notify(error);

	console.error("Error from worker:");
	console.error(error);
});

// As of Chrome 152 (and possibly somewhat earlier versions), Chrome seems to kill a shared worker processe if it's idle for like 30 minutes, while not doing anything to the main process in the tab (no freeze/discard). This leaves no visible error message, but makes the entire app non functional. This code listens for the worker being killed and schedules a reload for the next time the page becomes visible. In theory could reactivate the worker instead, but state could be in a weird place.
// This is also helpful in Safari which seems to restart workers in some situations, possibly when a tab is suspended/restored. promise-worker-bi 6.0.4 also emits a "close" event in that case.
//
// Not under a live game, though (see freshReloadWhenFree): it plays on to its
// final without the worker, and the page loads again then.
//
// What it went in the middle of said first, in the 3D log (see pendingAsks.ts):
// the asks it left unanswered, whether any worker of the game's still holds
// its lock (none = gone; one = a fresh one said hello), and whether the
// page's own storage still answers (it failing too = more than the worker
// went). A second and a half at most, then on as before.
const workerLocks = async (): Promise<string> => {
	try {
		const held = (await navigator.locks?.query())?.held;
		if (!held) {
			return "?";
		}
		return String(
			held.filter((lock) => lock.name?.startsWith("pwb-worker-")).length,
		);
	} catch {
		return "?";
	}
};
promiseWorker.addEventListener("close", () => {
	loadLogStep("worker closed, reloading");
	const asks = asksNow();
	const shown = document.visibilityState;
	void Promise.all([
		workerLocks(),
		Promise.race([
			savedAnswers(),
			new Promise<string>((resolve) => {
				setTimeout(resolve, 1500, "no answer in 1.5 s");
			}),
		]),
	])
		.catch(() => ["?", "?"])
		.then(([locks, storage]) => {
			logLineNow(
				`the league's worker went (page ${shown}): ${asks}; workers holding locks ${locks}; the page's own storage ${storage}`,
			);
			const why = "the league's worker was shut down by the browser";
			if (document.visibilityState === "visible") {
				freshReloadWhenFree(why);
			} else {
				const onVisible = () => {
					if (document.visibilityState === "visible") {
						document.removeEventListener("visibilitychange", onVisible);
						freshReloadWhenFree(why);
					}
				};
				document.addEventListener("visibilitychange", onVisible);
			}
		});
});
