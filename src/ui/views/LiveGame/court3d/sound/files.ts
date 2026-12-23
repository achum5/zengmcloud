// THE GAME'S RECORDINGS, KEPT ON THIS DEVICE once fetched - in the browser's
// own store for a site's files, not in the page's memory: they come up again
// and again through a game (a crowd's next few seconds, the next cheer - see
// bank.ts Reel), and are there at once the next game, and with no network.

const STORE = "gameSound";
const storeOf = async (): Promise<Cache | undefined> => {
	try {
		return typeof caches === "undefined" ? undefined : await caches.open(STORE);
	} catch {
		// (None to be had: a private window, say.)
		return undefined;
	}
};

export const fileBytes = async (url: string): Promise<ArrayBuffer> => {
	const store = await storeOf();
	const kept = await store?.match(url).catch(() => undefined);
	if (kept) {
		return kept.arrayBuffer();
	}
	const res = await fetch(url);
	// (A file that isn't there comes back as the site's front page.)
	if (!res.ok || res.headers.get("content-type")?.includes("html")) {
		throw new Error(`${url}: ${res.status}`);
	}
	const data = await res.arrayBuffer();
	void store
		?.put(url, new Response(data.slice(0), { headers: res.headers }))
		.catch(() => {
			// (No room: fetched again next time.)
		});
	return data;
};

// Everything kept but these let go of: the files of a version before.
export const keepOnly = async (urls: readonly string[]) => {
	const store = await storeOf();
	if (!store) {
		return;
	}
	const now = new Set(urls);
	for (const req of await store.keys()) {
		const { pathname, search } = new URL(req.url);
		if (!now.has(pathname + search)) {
			await store.delete(req);
		}
	}
};
