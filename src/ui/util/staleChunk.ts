import { freshReload } from "./freshReload.ts";
import { local } from "./local.ts";

// A PART OF THE GAME LOADED LATER (a 3D picture, a preview) THAT IS NO LONGER
// THERE: a new version went live while this page was open, and the old one's
// files went with it (the server answers a missing file with the page itself
// - "text/html", not a script). Loading the page again gets the new version
// whole.
const STALE =
	/failed to fetch dynamically imported module|error loading dynamically imported module|importing a module script failed|failed to load module script/i;

export const isStaleChunkError = (error: unknown) =>
	error instanceof Error && STALE.test(error.message);

const KEY = "staleChunkReload";
// (Once a minute at most: a file that is really missing never loops.)
const AGAIN_MS = 60_000;

// True if the page is being loaded again for it.
export const reloadForStaleChunk = (error: unknown) => {
	if (!isStaleChunkError(error) || local.getState().gameSimInProgress) {
		return false;
	}
	try {
		const last = Number(sessionStorage.getItem(KEY));
		if (last && Date.now() - last < AGAIN_MS) {
			return false;
		}
		sessionStorage.setItem(KEY, String(Date.now()));
	} catch {
		return false;
	}
	freshReload();
	return true;
};
