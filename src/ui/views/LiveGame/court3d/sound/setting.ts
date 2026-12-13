import { useSyncExternalStore } from "react";
import { safeLocalStorage } from "../../../../util/safeLocalStorage.ts";

// GAME SOUND ON THIS DEVICE OR NOT (Global Settings, "Game Sound", and the
// speaker among the live game's controls): off until somebody turns it on.
// Off, nothing of it is fetched or run at all.

const KEY = "gameSound";

// Shown: the speaker, and Global Settings' "Game Sound" and its volume.
export const SOUND_SHOWN: boolean = true;

// (Read once and kept: the court asks every frame.)
let now: boolean | undefined;
export const soundHere = (): boolean => {
	if (!SOUND_SHOWN) {
		return false;
	}
	if (now === undefined) {
		try {
			now = safeLocalStorage.getItem(KEY) === "1";
		} catch {
			now = false;
		}
	}
	return now;
};

const told = new Set<() => void>();
export const setSound = (on: boolean) => {
	now = on;
	try {
		if (on) {
			safeLocalStorage.setItem(KEY, "1");
		} else {
			safeLocalStorage.removeItem(KEY);
		}
	} catch {
		// (Nowhere to keep it: on or off for this visit all the same.)
	}
	for (const tell of told) {
		tell();
	}
};
const listen = (tell: () => void) => {
	told.add(tell);
	return () => {
		told.delete(tell);
	};
};
// (Switched in the settings or at the speaker, the court has it at once.)
export const useSound = (): boolean => useSyncExternalStore(listen, soundHere);

// HOW LOUD, on this device (0 to 1): Global Settings' "Game Volume".
const VOLUME_KEY = "gameSoundVolume";
export const VOLUME_DEFAULT = 0.8;
let volume: number | undefined;
export const soundVolume = (): number => {
	if (volume === undefined) {
		let v = Number.NaN;
		try {
			v = Number(safeLocalStorage.getItem(VOLUME_KEY) ?? Number.NaN);
		} catch {
			// (Nowhere it is kept.)
		}
		volume = Number.isFinite(v) ? Math.min(1, Math.max(0, v)) : VOLUME_DEFAULT;
	}
	return volume;
};
const volumeTold = new Set<() => void>();
export const setSoundVolume = (v: number) => {
	volume = Math.min(1, Math.max(0, v));
	try {
		safeLocalStorage.setItem(VOLUME_KEY, String(volume));
	} catch {
		// (This visit only.)
	}
	for (const tell of volumeTold) {
		tell();
	}
};
// (The court's sound told at once when it changes.)
export const onSoundVolume = (tell: () => void): (() => void) => {
	volumeTold.add(tell);
	return () => {
		volumeTold.delete(tell);
	};
};
