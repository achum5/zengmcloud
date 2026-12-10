import { freshReload, whenNoLiveGame } from "./freshReload.ts";
import { local } from "./local.ts";
import { unregisterServiceWorkers } from "./unregisterServiceWorkers.ts";

// A PART OF THE GAME LOADED LATER (a 3D picture, a preview, a page) THAT IS
// NO LONGER THERE: a new version went live while this page was open, and the
// old one's files went with it (the server answers a missing file with the
// page itself - "text/html", not a script). The build keeps the last hours'
// files served (see tools/build/keepOldFiles.ts), so this is rare; when it
// still happens, loading the page again gets the new version whole.
const STALE =
	/failed to fetch dynamically imported module|error loading dynamically imported module|importing a module script failed|failed to load module script/i;

export const isStaleChunkError = (error: unknown) => {
	const message =
		typeof error === "string"
			? error
			: error && typeof error === "object" && "message" in error
				? error.message
				: undefined;
	return typeof message === "string" && STALE.test(message);
};

const KEY = "staleChunkReloads";
// Twice at most in this long: a plain load first; then, if the same old
// version came back (an installed app's own cache), without the service
// worker. After that the error shows, so a file really missing never loops.
const WITHIN_MS = 5 * 60_000;
const MOST = 2;

const reloadsSoFar = () => {
	const now = Date.now();
	const raw = sessionStorage.getItem(KEY);
	const times: number[] = raw ? JSON.parse(raw) : [];
	return times.filter((t) => typeof t === "number" && now - t < WITHIN_MS);
};

let pending = false;

const reload = async () => {
	let times: number[];
	try {
		times = reloadsSoFar();
		if (times.length >= MOST) {
			return;
		}
		sessionStorage.setItem(KEY, JSON.stringify([...times, Date.now()]));
	} catch {
		return;
	}
	if (times.length > 0) {
		try {
			await unregisterServiceWorkers();
		} catch {}
	}
	freshReload("a part of the game's old version was gone");
};

// True if the page will be loaded again for it - now, or (a sim going, a
// live game playing) as soon as it is done.
export const reloadForStaleChunk = (error: unknown) => {
	if (!isStaleChunkError(error)) {
		return false;
	}
	if (pending) {
		return true;
	}
	pending = true;
	// (And never under a live game playing here: see whenNoLiveGame.)
	const reloadWhenFree = () => {
		whenNoLiveGame(() => {
			void reload();
		});
	};
	if (!local.getState().gameSimInProgress) {
		reloadWhenFree();
	} else {
		const unsubscribe = local.subscribe((state) => {
			if (!state.gameSimInProgress) {
				unsubscribe();
				reloadWhenFree();
			}
		});
	}
	return true;
};

// The same for one loaded anywhere else, not under an error boundary.
export const watchForStaleChunks = () => {
	window.addEventListener("unhandledrejection", (event) => {
		reloadForStaleChunk(event.reason);
	});
};
