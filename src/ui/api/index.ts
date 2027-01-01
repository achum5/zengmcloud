import { runBeat } from "../util/runBeat.ts";
import { stepBeat } from "../util/stepBeat.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { router } from "../router/index.ts";
import { viewManager } from "../util/viewManager.tsx";
import type { GlancePictureAsk } from "../../common/glancePictures.ts";
import { loadLogWorkerLine } from "../util/loadLog.ts";
import { noteLeagueRefresh } from "../util/leagueRefresh.ts";
import { local, localActions } from "../util/local.ts";
import {
	showNotification,
	type ShowNotificationOptions,
} from "../util/showNotification.ts";
import type {
	LocalStateUI,
	UpdateEvents,
	GameAttributesLeague,
} from "../../common/types.ts";
import { crossTabEmitter } from "../util/crossTabEmitter.ts";
import { ads } from "../util/ads.ts";
import { clearStoredSync } from "../util/autoReconnectSync.ts";
import { analyticsEvent } from "../util/analyticsEvent.ts";
import { requestPersistentStorage } from "../util/requestPersistentStorage.tsx";
import {
	rememberedGraphParamsKeys,
	type RememberedGraphParams,
	type RememberedGraphParamsPage,
} from "../../common/rememberedGraphParams.ts";
import { safeLocalStorage } from "../util/safeLocalStorage.ts";
import { pushSyncDebugEntry } from "../util/syncDebugStore.ts";
import Bugsnag from "@bugsnag/browser";
import { registerGlobal } from "../../common/registerGlobal.ts";
import { watchedHere } from "../util/watchedHere.ts";

const initAds = (type: "accountChecked" | "uiRendered") => {
	ads.setLoadingDone(type);
};

const initGold = () => {
	ads.stop();
};

const deleteGames = (gids: number[]) => {
	localActions.deleteGames(gids);
};

const mergeGames = (games: LocalStateUI["games"]) => {
	localActions.mergeGames(games);
};

// Should only be called from Shared Worker, to move other tabs to new league because only one can be open at a time
const newLid = async (lid: number) => {
	const parts = window.location.pathname.split("/");

	if (parts[1] === "l" && Number.parseInt(parts[2]!) !== lid) {
		parts[2] = String(lid);
		const newPathname = parts.join("/");
		await realtimeUpdate(["firstRun"], newPathname);
		localActions.update({
			lid,
		});
	}
};

async function realtimeUpdate2(
	updateEvents: UpdateEvents = [],
	url?: string,
	raw?: Record<string, unknown>,
) {
	noteLeagueRefresh(updateEvents);
	const updated = realtimeUpdate(updateEvents, url, raw);
	if (viewManager.isAskingToLeave()) {
		// The worker doesn't wait for the user's answer. The rest of a sim would, and everything that comes in from an online league.
		void updated;
		return;
	}
	await updated;
}

// An online league moved on to another phase, and somebody else did that: to the page of that phase, unless something on this one isn't saved.
const followPhase = async (updateEvents: UpdateEvents, url: string) => {
	await realtimeUpdate2(updateEvents, router.shouldBlock ? undefined : url);
};

// The game this device is watching, opened on its page.
const openWatchedGame = async (url: string, raw: Record<string, unknown>) => {
	await realtimeUpdate2(["gameSim"], url, raw);
};

// One gone to from the picture on today's page, played there. False: it's no
// longer up.
const showWatchedGame = async (gid: number) =>
	(await watchedHere.show?.(gid)) ?? false;

const resetLeague = () => {
	localActions.resetLeague();
};

const setGameAttributes = (
	gameAttributes: Partial<GameAttributesLeague>,
	flagOverrides: LocalStateUI["flagOverrides"] | undefined,
) => {
	localActions.updateGameAttributes(gameAttributes, flagOverrides);
};

const showNotification2 = (options: ShowNotificationOptions) => {
	showNotification(options);
};

const showModal = () => {
	if (!window.enableLogging) {
		return;
	}

	// No ads for Gold members
	if (local.getState().gold !== false) {
		return;
	}

	// Max once/hour
	const date = new Date().toISOString().slice(0, 13);
	const lastDate = safeLocalStorage.getItem("lastDateShowModal");
	if (date === lastDate) {
		return;
	}
	safeLocalStorage.setItem("lastDateShowModal", date);

	const r = Math.random();

	if ((ads.adBlock() && r < 0.1) || r < 0.01) {
		localActions.update({
			showNagModal: true,
		});
	}
};

const updateLocal = (obj: Partial<LocalStateUI>) => {
	// The worker re-sends the room's auto play every few seconds (a reloaded tab
	// may never have heard it). A copy equal to the one shown is dropped, so
	// nothing re-renders for it.
	if (
		"mpAutoPlay" in obj &&
		JSON.stringify(obj.mpAutoPlay) ===
			JSON.stringify(local.getState().mpAutoPlay)
	) {
		const rest = { ...obj };
		delete rest.mpAutoPlay;
		if (Object.keys(rest).length === 0) {
			return;
		}
		obj = rest;
	}
	localActions.update(obj);
};

const crossTabEmit = (
	parameters: Parameters<(typeof crossTabEmitter)["emit"]>,
) => {
	crossTabEmitter.emit(...parameters);
};

const bugsnagNotify = (
	error: Error,
	metadata?: Record<string, Record<string, string>>,
) => {
	Bugsnag.notify(error, (event) => {
		if (metadata) {
			for (const [name, object] of Object.entries(metadata)) {
				event.addMetadata(name, object);
			}
		}
	});
};

// Dev-only: the worker runs in a SharedWorker, whose console output is hidden
// from the page console, so it forwards cloud-sync changeset logs here to be
// printed in the normal DevTools console.
const syncLog = (payload: {
	label: string;
	byStore: Record<string, number>;
	changes?: unknown[];
}) => {
	const args: unknown[] = [
		`%c[sync]%c ${payload.label}`,
		"color:#0d6efd;font-weight:bold",
		"",
		payload.byStore,
	];
	if (payload.changes) {
		args.push(payload.changes);
	}
	console.log(...args);
};

const syncDebugLog = (payload: Record<string, unknown>) => {
	const event = typeof payload.event === "string" ? payload.event : "event";
	console.log(
		`%c[sync-debug]%c ${event}`,
		"color:#d63384;font-weight:bold",
		"",
		payload,
	);
	// Also mirror into the in-app overlay, for phones with no reachable console.
	pushSyncDebugEntry(payload);
};

const getRememberedGraphParams = (
	page: RememberedGraphParamsPage,
): RememberedGraphParams | undefined => {
	const json = safeLocalStorage.getItem(rememberedGraphParamsKeys[page]);
	if (json === null) {
		return undefined;
	}
	try {
		return JSON.parse(json);
	} catch {
		return undefined;
	}
};

// The college games' second worker (worker/core/collegeLevel/helper.ts),
// one a page: the game's worker can't start one itself when it's shared.
let collegeSim: Worker | undefined;
const startCollegeSim = (port: MessagePort) => {
	collegeSim?.terminate();
	collegeSim = new Worker(
		__NODE_ENV === "production"
			? `/gen/collegeSim-${window.bbgmVersion}.js`
			: "/gen/collegeSim.js",
		{ type: "module" },
	);
	collegeSim.postMessage({ port }, [port]);
};

// This build can't read the league's newest synced data (sync/serialize.ts
// SYNC_FORMAT): update and reload.
const syncNeedsNewerApp = () => {
	void import("../util/initServiceWorker.tsx").then(
		({ updateForNewerLeagueData }) => {
			updateForNewerLeagueData();
		},
	);
};

// The league glance's pictures, drawn for the worker (it can't draw an SVG).
const drawGlancePictures = async (asks: GlancePictureAsk[]) => {
	const pictures = await import("../util/glancePictures.ts");
	return pictures.drawGlancePictures(asks);
};

const api = {
	analyticsEvent,
	loadLogLine: loadLogWorkerLine,
	bugsnagNotify,
	crossTabEmit,
	deleteGames,
	drawGlancePictures,
	followPhase,
	getRememberedGraphParams,
	initAds,
	initGold,
	leftOnlineLeague: clearStoredSync,
	mergeGames,
	newLid,
	openWatchedGame,
	showWatchedGame,
	realtimeUpdate: realtimeUpdate2,
	requestPersistentStorage,
	resetLeague,
	runBeat,
	setGameAttributes,
	showNotification: showNotification2,
	showModal,
	startCollegeSim,
	stepBeat,
	syncLog,
	syncDebugLog,
	syncNeedsNewerApp,
	updateLocal,
};

export default api;

registerGlobal({ api });
