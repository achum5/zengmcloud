// Drop this device's offline copy of the game, so the next load takes every
// file from the site: the service worker that serves it (scope "/") and the
// files it saved - unregistered alone, a new registration would take the
// saved files straight back. Push notifications' service worker (its own
// scope) stays: dropping it ended this device's notifications. The loading
// screen does the same (public/index.html freshLoad).
//
// Call if somehow we know that a newer version exists, like by checking against a previously loaded BBGM version or if there is a higher IndexedDB version than expected
export const unregisterServiceWorkers = async () => {
	if (window.navigator.serviceWorker) {
		const registrations =
			await window.navigator.serviceWorker.getRegistrations();
		for (const registration of registrations) {
			if (new URL(registration.scope).pathname === "/") {
				await registration.unregister();
			}
		}
	}
	if (window.caches) {
		for (const name of await window.caches.keys()) {
			if (name.startsWith("workbox-precache")) {
				await window.caches.delete(name);
			}
		}
	}
};
