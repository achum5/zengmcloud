import { registerQuotaErrorCallback } from "workbox-core/registerQuotaErrorCallback.js";
import { clientsClaim } from "workbox-core";
import { PrecacheController, PrecacheRoute } from "workbox-precaching";
import { CacheFirst } from "workbox-strategies";
import {
	NavigationRoute,
	registerRoute,
	setCatchHandler,
} from "workbox-routing";

// THE OFFLINE COPY HOLDS THIS BUILD'S OWN FILES AND NOTHING ELSE.
//
// The site answers a file it doesn't have with the page itself (vercel.json's
// catch-all: 200, text/html), and a new version goes live many times a day. A
// copy saved while one went live could hold the page under a script's name -
// the game's worker, the UI's bundle, or index.html from another version -
// and every load after that ran from it: stuck on "Loading backend..." for
// good, a hard refresh too (the league's shared worker is fetched through
// this service worker whatever the page did), until the copy was replaced.
//
// So: every file is saved only if it is byte for byte the one this build made
// (each manifest entry carries its sha384 - tools/build/buildSw.ts - and the
// browser checks it as the file arrives; a mismatch fails this install and the
// copy in use stays). A file kept from an earlier copy is checked the same way
// before it is taken into this one. And the page served under a file's name
// is never saved, nor used if an older copy has it: the file comes from the
// site instead.
const isThePage = (request, response) =>
	!!response &&
	/text\/html/.test(response.headers.get("content-type") ?? "") &&
	!/(\/|\.html)$/.test(new URL(request.url).pathname);

// Why this rather than ExpirationPlugin with maxEntries? It's smaller code, but more importantly, ExpirationPlugin adds to cache before checking maxEntries. With maxEntries of 1 and several MB per resource, that could prematurely trigger a quota error.
// Why this rather than normal precaching? Because on mobile we don't use real player stats by default, so it saves space if we never have to download that file. And if user plays only random players, that saves even more space. On the downside, this means real player data won't be cached until it's used, which could be confusing if you're offline.
class CacheOnlyOneItemPlugin {
	constructor(cacheName) {
		this._cacheName = cacheName;

		registerQuotaErrorCallback(() => this.deleteCache());
	}

	async cacheWillUpdate({ request, response }) {
		// Only cache successful response
		if (response.status === 200 && !isThePage(request, response)) {
			// Since we're only storing one item in the cache, just delete all old items
			const cache = await self.caches.open(this._cacheName);
			const keys = await cache.keys();
			for (const key of keys) {
				await cache.delete(key);
			}
			return response;
		}
		return null;
	}

	async deleteCache() {
		await self.caches.delete(this._cacheName);
	}
}

registerRoute(
	/\/gen\/real-player-data-/,
	new CacheFirst({
		cacheName: "real-player-data",
		plugins: [new CacheOnlyOneItemPlugin("real-player-data")],
	}),
);

registerRoute(
	/\/gen\/real-player-stats-/,
	new CacheFirst({
		cacheName: "real-player-stats",
		plugins: [new CacheOnlyOneItemPlugin("real-player-stats")],
	}),
);

// Will be filled in by tools/build/buildSw.ts
const manifest = self.__WB_MANIFEST;

const integrities = new Map();
for (const entry of manifest) {
	if (typeof entry !== "string" && entry.integrity) {
		integrities.set(
			new URL(entry.url, self.location.href).pathname,
			entry.integrity,
		);
	}
}

const sameBytes = async (response, integrity) => {
	const dash = integrity.indexOf("-");
	const algorithm = {
		sha256: "SHA-256",
		sha384: "SHA-384",
		sha512: "SHA-512",
	}[integrity.slice(0, dash)];
	if (!algorithm) {
		return true;
	}
	const digest = new Uint8Array(
		await crypto.subtle.digest(algorithm, await response.clone().arrayBuffer()),
	);
	let binary = "";
	for (const byte of digest) {
		binary += String.fromCharCode(byte);
	}
	return btoa(binary) === integrity.slice(dash + 1);
};

// A FILE THE COPY SHOULD HAVE BUT DOESN'T COMES FROM THE SITE AS IT IS NOW.
//
// Workbox asks the site for it with this build's sha384 on the request. Once a
// newer version is live the site has other bytes under the same address, the
// browser refuses them, and that file fails for good. For index.html that was
// every opening of the game: "FetchEvent.respondWith received an error:
// TypeError: Load failed". So only the install asks for this build's very
// bytes. Afterwards what the site has is served, and kept only if it is this
// build's own.
const controller = new PrecacheController({
	plugins: [
		{
			async requestWillFetch({ request, event }) {
				if (event?.type === "install" || !request.integrity) {
					return request;
				}
				return new Request(request, { integrity: "" });
			},
			async cacheWillUpdate({ request, response, event }) {
				if (
					!response ||
					response.status >= 400 ||
					isThePage(request, response)
				) {
					return null;
				}
				if (event?.type !== "install") {
					const integrity = integrities.get(new URL(request.url).pathname);
					if (integrity && !(await sameBytes(response, integrity))) {
						return null;
					}
				}
				return response;
			},
			async cachedResponseWillBeUsed({ request, cachedResponse, event }) {
				if (!cachedResponse || isThePage(request, cachedResponse)) {
					return null;
				}
				if (event?.type === "install") {
					const integrity = integrities.get(new URL(request.url).pathname);
					if (integrity && !(await sameBytes(cachedResponse, integrity))) {
						return null;
					}
				}
				return cachedResponse;
			},
		},
	],
});
controller.addToCacheList(manifest);

// THE SAVED FILES ARE SHARED BY EVERY VERSION'S SERVICE WORKER.
//
// Workbox has each version, as it takes over, delete whatever isn't its own.
// With versions going live minutes apart, "Update and refresh" can put one in
// charge while the next is still being saved: the files saved for the next
// one were deleted under it, and it took over later without them, index.html
// included. So a version only clears up when no newer one is there (the newer
// one does it in its turn), and an install isn't done until every file is
// seen to be there.
const openCopy = () => self.caches.open(controller.strategy.cacheName);

const savedUrls = async () =>
	new Set((await (await openCopy()).keys()).map((request) => request.url));

const wholeCopy = async () => {
	const saved = await savedUrls();
	return [...controller.getURLsToCacheKeys().values()].every((url) =>
		saved.has(url),
	);
};

// NOBODY IS IN THE GAME, so the copy in use couldn't open it: the browser
// looks for a new version after every opening, failed ones too. (With the game
// open the page itself is there.) Nor could it with its page gone.
const cantOpen = async () => {
	if (!self.registration.active) {
		return false;
	}
	const windows = await self.clients.matchAll({
		type: "window",
		includeUncontrolled: true,
	});
	return (
		windows.length === 0 ||
		![...(await savedUrls())].some(
			(url) => new URL(url).pathname === "/index.html",
		)
	);
};

const install = async (event) => {
	// Take over now, and save the files once the game is open (fillCopy). A
	// browser soon stops a service worker with no page of its own, so with a
	// download to finish first this one would never get to: the game stayed
	// shut however often it was tried.
	if (await cantOpen()) {
		await self.skipWaiting();
		return;
	}

	let tries = 0;
	do {
		if (tries === 3) {
			throw new Error("The offline copy lost files while it was being saved");
		}
		tries += 1;
		await controller.install(event);
	} while (!(await wholeCopy()));
};

// Whatever the copy still lacks, saved a file at a time. Cut short (a newer
// version live, the browser stopping it), the next opening goes on from there.
let filling;
const fillCopy = () => {
	filling ??= (async () => {
		const copy = await openCopy();
		const saved = await savedUrls();
		for (const [url, cacheKey] of controller.getURLsToCacheKeys()) {
			if (!saved.has(cacheKey)) {
				const response = await fetch(url, {
					integrity: controller.getIntegrityForCacheKey(cacheKey),
				});
				if (!response.ok) {
					throw new Error(`Couldn't save ${url}`);
				}
				await copy.put(cacheKey, response);
			}
		}
	})().catch(() => {
		filling = undefined;
	});
	return filling;
};

self.addEventListener("install", (event) => {
	event.waitUntil(install(event));
});

self.addEventListener("activate", (event) => {
	if (!self.registration.installing && !self.registration.waiting) {
		event.waitUntil(controller.activate(event));
	}
});

// OPENING THE GAME ALWAYS ANSWERS WITH A PAGE: the saved one, or the site's,
// or, with neither to be had, one that says so and can load again. An error
// here is the browser's own error page, which an installed app has no way out
// of.
const noPage = () =>
	new Response(
		`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>The game didn't load</title>
<meta name="viewport" content="width=device-width, initial-scale=1" />
<meta name="color-scheme" content="light dark" />
<style>
body { font: 16px system-ui, sans-serif; margin: 96px 15px; text-align: center; }
button { font: inherit; color: #fff; background: #0d6efd; border: 0; border-radius: 6px; padding: 8px 16px; }
</style>
</head>
<body>
<p>The game didn't load. Check your connection.</p>
<button type="button">Reload</button>
<script>
const load = () => location.replace(location.pathname + location.search);
document.querySelector("button").onclick = load;
addEventListener("online", load);
</script>
</body>
</html>`,
		{ status: 503, headers: { "content-type": "text/html; charset=utf-8" } },
	);

const PAGE_URL = "/index.html";
const savedPage = controller.createHandlerBoundToURL(PAGE_URL);
const pageIntegrity = integrities.get(PAGE_URL);

const openPage = async (options) => {
	options.event.waitUntil(fillCopy());

	try {
		// (The integrity lets a lost page be saved again.)
		const response = await savedPage({
			...options,
			params: { integrity: pageIntegrity },
		});
		if (response?.ok) {
			return response;
		}
	} catch {
		// (The phone's storage can fail too, not just the site.)
	}
	try {
		const response = await fetch(PAGE_URL, { cache: "no-store" });
		if (response.ok) {
			return response;
		}
	} catch {
		// Offline
	}
	return noPage();
};

// (Before the saved files' own route, which would take "/" for itself.)
registerRoute(
	new NavigationRoute(openPage, {
		denylist: [
			new RegExp("^/files"),
			new RegExp("^/fonts"),
			new RegExp("^/gen"),
			new RegExp("^/ico"),
			new RegExp("^/img"),
			new RegExp("^/manifest"),
			new RegExp("^/robots.txt"),
			new RegExp("^/sw.js"),
			new RegExp("^/upgrade-"),
		],
	}),
);

registerRoute(new PrecacheRoute(controller));

// Any other file whose saved copy couldn't be read or written.
setCatchHandler(({ request }) => fetch(request));

self.addEventListener("message", (event) => {
	if (event.data?.type === "SKIP_WAITING") {
		self.skipWaiting();
	}
});

// Without this, can get into weird situations with the update checking logic in initServiceWorker, where a service worker has activated but is not yet controlling the page, so we can't use the service worker to trigger refreshes
clientsClaim();
