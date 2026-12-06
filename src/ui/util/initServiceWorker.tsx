import { Workbox } from "workbox-window";
import { GAME_NAME } from "../../common/constants.ts";
import { freshReload } from "./freshReload.ts";
import { showNotification } from "./showNotification.ts";
import { useState } from "react";
import { ActionButton } from "../components/ActionButton.tsx";

const ServiceWorkerNotification = ({ workbox }: { workbox: Workbox }) => {
	const [updating, setUpdating] = useState(false);

	return (
		<>
			<b>Update Available</b>
			<div className="my-2">
				A new version of {GAME_NAME} has been downloaded and is ready to play.
			</div>
			<ActionButton
				variant="primary"
				processing={updating}
				processingText="Updating"
				onClick={() => {
					workbox.messageSkipWaiting();
					setUpdating(true);
				}}
			>
				Update and refresh
			</ActionButton>
		</>
	);
};

// Set once the service worker is registered (production only).
let updateNow: (() => void) | undefined;

const NEWER_APP_RELOAD_KEY = "syncNewerAppReloadAt";

// A league mate's version is in a format this build can't read
// (worker/core/sync/serialize.ts SYNC_FORMAT): load the new build now, before
// anything else of the league's syncs. Once in five minutes at most - if the
// new build isn't out to this device yet, a reload would only load this one
// again - and otherwise the notice stays up with a button.
export const updateForNewerLeagueData = () => {
	const last = Number(window.sessionStorage?.getItem(NEWER_APP_RELOAD_KEY));
	const reloadedRecently =
		Number.isFinite(last) && Date.now() - last < 5 * 60 * 1000;
	showNotification({
		type: "error",
		text: (
			<>
				<b>Update needed</b>
				<div className="my-2">
					A league mate is on a newer version of {GAME_NAME}.{" "}
					{reloadedRecently ? "" : "Updating..."}
				</div>
				<ActionButton
					variant="primary"
					processing={false}
					onClick={() => {
						window.sessionStorage?.setItem(
							NEWER_APP_RELOAD_KEY,
							String(Date.now()),
						);
						if (updateNow) {
							updateNow();
						} else {
							freshReload();
						}
					}}
				>
					Update and refresh
				</ActionButton>
			</>
		),
		persistent: true,
	});
	if (reloadedRecently) {
		return;
	}
	window.sessionStorage?.setItem(NEWER_APP_RELOAD_KEY, String(Date.now()));
	if (updateNow) {
		updateNow();
	} else {
		freshReload();
	}
};

export const initServiceWorker = async () => {
	// serviceWorker is undefined in an insecure context, like http://play.basketball-gm.test/
	if (!window.navigator.serviceWorker) {
		return;
	}

	if (window.releaseStage === "development") {
		if (window.navigator.serviceWorker.controller) {
			showNotification({
				type: "error",
				text: "Build loaded from service worker in dev",
				persistent: true,
			});
		}
	} else {
		const workbox = new Workbox("/sw.js");

		let updateAvailable = false;
		let updateAvailableNotificationShowing = false;

		const showUpdateAvailableNotification = () => {
			if (!updateAvailableNotificationShowing) {
				updateAvailableNotificationShowing = true;

				showNotification({
					extraClass: "",
					type: "info",
					text: <ServiceWorkerNotification workbox={workbox} />,
					persistent: true,
					onClose: () => {
						updateAvailableNotificationShowing = false;
					},
				});
			}
		};

		workbox.addEventListener("activated", (event) => {
			if (event.isExternal || updateAvailableNotificationShowing) {
				// Maybe another tab? Or (for reasons I don't understand) the first tab opened, if it was only opened once, even though clientsClaim is used in the sw and controlling event fires, and then an update happens
				freshReload();
			} else if (!event.isUpdate) {
				showNotification({
					extraClass: "",
					type: "info",
					text: `${GAME_NAME} is now fully loaded and will continue to work even if you are offline.`,
					persistent: true,
				});
			}
		});

		// Asked to update right away (updateForNewerLeagueData): take the new
		// build as soon as it's downloaded, or reload if none comes.
		let updatingNow = false;

		workbox.addEventListener("waiting", () => {
			updateAvailable = true;

			if (updatingNow) {
				workbox.messageSkipWaiting();
				return;
			}

			showUpdateAvailableNotification();
		});

		updateNow = () => {
			updatingNow = true;
			if (updateAvailable) {
				workbox.messageSkipWaiting();
				return;
			}
			void workbox
				.update()
				.catch(() => {})
				.then(() => {
					// A new build found is installing; "waiting" takes it from there.
					// None (or the check failed): a fresh load is all that's left.
					setTimeout(() => {
						if (!updateAvailable) {
							freshReload();
						}
					}, 15_000);
				});
		};

		// Should only happen when a new service worker takes over for a previous one, which should only happen in response to clicking the refresh button in response to the "waiting" event
		workbox.addEventListener("controlling", (event) => {
			if (
				event.isUpdate ||
				event.isExternal ||
				updateAvailableNotificationShowing ||
				updatingNow
			) {
				freshReload();
			}
		});

		try {
			await workbox.register();
		} catch (error) {
			// googlebot throws an error with the message "Rejected" on navigator.serviceWorker.register, IDK why, but this at least hides it from Bugsnag
			// https://stackoverflow.com/q/63301353/786644
			if (error.message === "Rejected") {
				return;
			}

			throw error;
		}

		// Check for updates in the background
		const watchForUpdates = () => {
			const ONE_HOUR = 60 * 60 * 1000;

			setTimeout(async () => {
				if (updateAvailable) {
					showUpdateAvailableNotification();
				} else {
					await workbox.update();
				}

				watchForUpdates();
			}, ONE_HOUR);
		};

		watchForUpdates();

		// And whenever the app comes back to the front. A phone that spends its
		// time switching apps barely runs the hourly timer (a backgrounded app's
		// timers are parked), so a league-mate could play on for days on a build
		// that predates every fix since.
		const CHECK_EVERY_MS = 5 * 60 * 1000;
		let lastCheck = Date.now();
		document.addEventListener("visibilitychange", () => {
			if (
				document.visibilityState !== "visible" ||
				Date.now() - lastCheck < CHECK_EVERY_MS
			) {
				return;
			}
			lastCheck = Date.now();
			if (updateAvailable) {
				showUpdateAvailableNotification();
			} else {
				void workbox.update().catch(() => {});
			}
		});
	}
};
