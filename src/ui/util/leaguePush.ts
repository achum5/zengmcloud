// PHONE NOTIFICATIONS IN A LEAGUE WITH A SERVER OF ITS OWN, which sends them
// itself (server/push.ts), by the web's own standard: this browser subscribes
// with that server's key, and tells it where to send them.
//
// Each league has a service worker registration of its own for them, at an
// address that says which league it is (public/firebase-messaging-sw.js): a
// registration takes one server's only.

import { create } from "zustand";
import { local, useLocal } from "./local.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";
import { toWorker } from "./toWorker.ts";

const WORKER = "/firebase-messaging-sw.js";
const scopeOf = (lid: number) => `/push/${lid}`;

// What the league's server was last told from here, or that they are off.
const OFF = "off";
const toldKey = (code: string) => `leaguePush-${code}`;
const toldFrom = (code: string) => safeLocalStorage.getItem(toldKey(code));
const useTold = create(() => ({ times: 0 }));
const setTold = (code: string, told: string | undefined) => {
	if (told === undefined) {
		safeLocalStorage.removeItem(toldKey(code));
	} else {
		safeLocalStorage.setItem(toldKey(code), told);
	}
	useTold.setState(({ times }) => ({ times: times + 1 }));
};

export const canPush = () =>
	typeof Notification !== "undefined" &&
	"serviceWorker" in navigator &&
	"PushManager" in window;

const registrationOf = async (lid: number) => {
	const there = await navigator.serviceWorker.getRegistration(scopeOf(lid));
	// (With none of its own, that's the game's.)
	return there && new URL(there.scope).pathname === scopeOf(lid)
		? there
		: undefined;
};

const register = async (lid: number) => {
	const registration = await navigator.serviceWorker.register(WORKER, {
		scope: scopeOf(lid),
	});
	const worker = registration.installing ?? registration.waiting;
	if (!registration.active && worker) {
		await new Promise<void>((resolve, reject) => {
			worker.addEventListener("statechange", () => {
				if (worker.state === "activated") {
					resolve();
				} else if (worker.state === "redundant") {
					reject(new Error("Couldn't turn them on. Try again."));
				}
			});
		});
	}
	return registration;
};

const bytesOf = (base64url: string) =>
	Uint8Array.from(
		atob(base64url.replaceAll("-", "+").replaceAll("_", "/")),
		(char) => char.charCodeAt(0),
	);

const subscribe = async (lid: number, pushKey: string) => {
	const { pushManager } = await register(lid);
	const key = bytesOf(pushKey);
	const before = await pushManager.getSubscription();
	if (before) {
		const its = before.options.applicationServerKey;
		if (its && String(new Uint8Array(its)) === String(key)) {
			return before;
		}
		// (Of a server it had before.)
		await before.unsubscribe();
	}
	return pushManager.subscribe({
		userVisibleOnly: true,
		applicationServerKey: key,
	});
};

// The open league, once it's known whose server it has, and for which of its
// teams this device's person would hear.
const openLeague = () => {
	const { lid, mpPart, mpRoom, mpSyncServer } = local.getState();
	return lid !== undefined && mpSyncServer && mpRoom?.pushKey
		? {
				lid,
				code: mpRoom.code,
				pushKey: mpRoom.pushKey,
				uid: mpRoom.uid,
				person: mpPart?.team ? mpPart.id : undefined,
				isKnown: mpPart !== undefined && mpRoom.people !== undefined,
			}
		: undefined;
};

const tell = async (
	{
		lid,
		code,
		pushKey,
		uid,
		person,
	}: NonNullable<ReturnType<typeof openLeague>>,
	again = false,
) => {
	const { endpoint, keys } = (await subscribe(lid, pushKey)).toJSON();
	const telling = JSON.stringify([uid, person, endpoint]);
	if (again || toldFrom(code) !== telling) {
		await toWorker("main", "askOfPeople", {
			name: "phone",
			param: { endpoint, p256dh: keys!.p256dh, auth: keys!.auth },
		});
		setTold(code, telling);
	}
};

export const useIsLeaguePushOn = () => {
	useLocal(["lid", "mpPart", "mpRoom"]);
	useTold();
	const league = openLeague();
	return (
		league !== undefined &&
		canPush() &&
		Notification.permission === "granted" &&
		![null, OFF].includes(toldFrom(league.code))
	);
};

export const turnOnLeaguePush = async () => {
	const permission = await Notification.requestPermission();
	if (permission !== "granted") {
		return;
	}
	const league = openLeague();
	if (!league) {
		throw new Error("Not connected.");
	}
	await tell(league, true);
};

export const turnOffLeaguePush = async () => {
	const league = openLeague();
	if (!league) {
		throw new Error("Not connected.");
	}
	await toWorker("main", "askOfPeople", { name: "phone", param: null });
	setTold(league.code, OFF);
	await dropLeaguePush(league.lid);
};

// On in every league of theirs once they let the game notify them, till they
// turn them off in one, and again wherever the browser has given this device
// another address since. True: as it should be.
export const keepLeaguePush = async () => {
	const league = openLeague();
	if (!league?.isKnown) {
		return false;
	}
	const { code, person } = league;
	const told = toldFrom(code);
	if (person === undefined) {
		if (told !== null && told !== OFF) {
			// (The server has let go of it with their part.)
			setTold(code, undefined);
		}
		return true;
	}
	if (
		told === OFF ||
		!canPush() ||
		(Notification.permission as string) !== "granted"
	) {
		return true;
	}
	await tell(league);
	return true;
};

// No more of a league that isn't on this device any more: its server hears it
// from whoever delivers them.
export const dropLeaguePush = async (lid: number) => {
	if (canPush()) {
		await (await registrationOf(lid))?.unregister();
	}
};
