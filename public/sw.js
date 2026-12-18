import { registerQuotaErrorCallback } from "workbox-core/registerQuotaErrorCallback.js";
import { clientsClaim } from "workbox-core";
import {
	addPlugins,
	createHandlerBoundToURL,
	precacheAndRoute,
} from "workbox-precaching";
import { CacheFirst } from "workbox-strategies";
import { NavigationRoute, registerRoute } from "workbox-routing";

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

addPlugins([
	{
		async cacheWillUpdate({ request, response }) {
			if (!response || response.status >= 400 || isThePage(request, response)) {
				return null;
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
]);

precacheAndRoute(manifest);

const handler = createHandlerBoundToURL("/index.html");
const navigationRoute = new NavigationRoute(handler, {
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
});
registerRoute(navigationRoute);

self.addEventListener("message", (event) => {
	if (event.data?.type === "SKIP_WAITING") {
		self.skipWaiting();
	}
});

// Without this, can get into weird situations with the update checking logic in initServiceWorker, where a service worker has activated but is not yet controlling the page, so we can't use the service worker to trigger refreshes
clientsClaim();
