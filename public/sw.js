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

// THE 3D GAME'S OWN FILES, KEPT ONCE A GAME HAS USED THEM: the arenas, the
// heads and their hair, the city films, what the games are staged from (its
// sounds have a store of their own: see court3d/sound/files.ts). Too much to
// save with every version (350 MB, most of it other teams' arenas), so none of
// it was - and the site has the browser ask after each of them again every
// time. A game's start was dozens of those questions, on a phone with a poor
// connection a long wait or all of it fetched again: the game played on a floor
// in the dark, and stopped as its arena came in.
//
// So each is saved under what is in it (KEPT_FILES: tools/build/buildSw.ts has
// each one's hash in this build). One that is the same in the next version is
// still there for it, and one that isn't is never served as it: no version
// number to remember to bump, and nothing asked of the site.
const KEPT = "game-files";
const KEPT_FILES = new Map(
	Object.entries(self.__GAME_FILES ?? {}).flatMap(([folder, files]) =>
		Object.entries(files).map(([name, hash]) => [`/${folder}/${name}`, hash]),
	),
);
// (This much of them at the most, the ones saved first let go of first: some
// 30 arenas and all that every game uses.)
const KEPT_MOST_BYTES = 150 * 1024 * 1024;
const keptKey = (path, bytes) =>
	`${path}?is=${KEPT_FILES.get(path)}${bytes === undefined ? "" : `&bytes=${bytes}`}`;

// The first of a file's sha256 (as buildSw.ts gameFiles writes it).
const KEPT_HASH_BYTES = 9;
const keptHash = async (body) => {
	const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", body));
	let binary = "";
	for (const byte of digest.subarray(0, KEPT_HASH_BYTES)) {
		binary += String.fromCharCode(byte);
	}
	return btoa(binary).replaceAll("+", "-").replaceAll("/", "_");
};

// What is saved, by its key without how long it is: looked through once, then
// kept up with (this service worker is the only one that writes).
let keptThere;
const keptNow = () => {
	keptThere ??= (async () => {
		const cache = await self.caches.open(KEPT);
		const there = new Map();
		for (const { url } of await cache.keys()) {
			const at = new URL(url);
			there.set(`${at.pathname}?is=${at.searchParams.get("is")}`, {
				url,
				bytes: Number(at.searchParams.get("bytes")),
			});
		}
		return { cache, there };
	})().catch((error) => {
		keptThere = undefined;
		throw error;
	});
	return keptThere;
};
// (No room left on the device for the game itself: these go first.)
registerQuotaErrorCallback(() => {
	keptThere = undefined;
	return self.caches.delete(KEPT);
});

const keep = async (path, response) => {
	if (response.status !== 200) {
		return;
	}
	const body = await response.arrayBuffer();
	// (The site a version on from this one, or its page under this name: not
	// this file.)
	if ((await keptHash(body)) !== KEPT_FILES.get(path)) {
		return;
	}
	const { cache, there } = await keptNow();
	let room = KEPT_MOST_BYTES - body.byteLength;
	for (const { bytes } of there.values()) {
		room -= bytes;
	}
	for (const [key, { url, bytes }] of there) {
		if (room >= 0) {
			break;
		}
		there.delete(key);
		await cache.delete(url);
		room += bytes;
	}
	const url = new URL(keptKey(path, body.byteLength), self.location.href).href;
	const type = response.headers.get("content-type");
	await cache.put(
		url,
		new Response(body, { headers: type ? { "content-type": type } : {} }),
	);
	there.set(keptKey(path), { url, bytes: body.byteLength });
};

// (On its way already, for another part of the game or fetched ahead: the one
// download answers them all.)
const comingIn = new Map();
const keptOrFetched = async ({ request, url, event }) => {
	const path = url.pathname;
	try {
		const { cache, there } = await keptNow();
		const has = there.get(keptKey(path));
		if (has) {
			const saved = await cache.match(has.url);
			if (saved) {
				return saved;
			}
			there.delete(keptKey(path));
		}
	} catch {
		// (The phone's storage can fail: from the site then.)
	}
	let coming = comingIn.get(path);
	if (!coming) {
		coming = fetch(request.url, { credentials: "same-origin" });
		comingIn.set(path, coming);
		event.waitUntil(
			coming
				.then((response) => keep(path, response.clone()))
				.catch(() => {})
				.then(() => comingIn.delete(path)),
		);
	}
	return (await coming).clone();
};
registerRoute(
	({ request, url, sameOrigin }) =>
		sameOrigin &&
		KEPT_FILES.has(url.pathname) &&
		// (A piece of a file: the browser's own business.)
		!request.headers.has("range"),
	keptOrFetched,
);
// (Those of versions gone by.)
const dropOldKept = async () => {
	const { cache, there } = await keptNow();
	for (const [key, { url }] of there) {
		if (keptKey(new URL(url).pathname) !== key) {
			there.delete(key);
			await cache.delete(url);
		}
	}
};
self.addEventListener("activate", (event) => {
	event.waitUntil(dropOldKept().catch(() => {}));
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
