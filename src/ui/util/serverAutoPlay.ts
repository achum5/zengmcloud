// AUTO PLAY ON THE LEAGUE'S OWN SERVER (common/leagueServer.ts), as a
// commissioner sets it here: shown as set at once, sent once the setting
// pauses, and the room's again when it has come back from there.

import { create } from "zustand";
import type { CommissionerAutoPlay } from "../../common/leagueServer.ts";
import { local } from "./local.ts";
import { toWorker } from "./toWorker.ts";

type Setting = Pick<CommissionerAutoPlay, "enabled" | "limits" | "rules">;

export const useServerAutoPlay = create<{ setting?: Setting }>(() => ({}));

// A number typed or a few boxes ticked go as one.
const PAUSE_MS = 1000;
// The room's word on it comes just after the answer.
const COMES_BACK_MS = 10_000;

let timer: ReturnType<typeof setTimeout> | undefined;
let comingBack = false;

const roomsAgain = () => {
	clearTimeout(timer);
	comingBack = false;
	useServerAutoPlay.setState({ setting: undefined });
};

const send = async (setting: Setting) => {
	let done = false;
	try {
		done = await toWorker("main", "setServerAutoPlay", {
			...setting,
			timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone,
		});
	} catch (error) {
		console.error("Could not set auto play", error);
	}
	if (useServerAutoPlay.getState().setting !== setting) {
		// (Set again since.)
		return;
	}
	if (done) {
		comingBack = true;
		timer = setTimeout(roomsAgain, COMES_BACK_MS);
	} else {
		roomsAgain();
	}
};

export const setServerAutoPlay = (setting: Setting) => {
	const now =
		setting.enabled !==
		(useServerAutoPlay.getState().setting ?? local.getState().mpAutoPlay)
			?.enabled;
	clearTimeout(timer);
	comingBack = false;
	useServerAutoPlay.setState({ setting });
	timer = setTimeout(() => void send(setting), now ? 0 : PAUSE_MS);
};

local.subscribe((state, before) => {
	if (
		state.lid !== before.lid ||
		(comingBack && state.mpAutoPlay !== before.mpAutoPlay)
	) {
		roomsAgain();
	}
});
