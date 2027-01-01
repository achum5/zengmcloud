import { Cache, connectLeague, idb } from "../db/index.ts";
import { clearOldDatabase } from "../db/moveLeague.ts";
import { keepPacked } from "../db/packAway.ts";
import { league } from "../core/index.ts";
import { getConnectedLid, teardownSharedLeague } from "../core/sync/connect.ts";
import { loadPartHere } from "../core/sync/partHere.ts";
import { loadRoomClock } from "../core/sync/roomClock.ts";
import {
	g,
	helpers,
	local,
	toUI,
	updatePhase,
	updatePlayMenu,
	updateStatus,
} from "./index.ts";
import type { Conditions, League } from "../../common/types.ts";
import {
	ERROR_MESSAGE_ONE_TAB,
	ERROR_MESSAGE_LEAGUE_NOT_FOUND,
} from "../../common/constants.ts";
import { env } from "./env.ts";
import { endExhibition } from "./exhibitionPlayers.ts";
import { initUILocalGames } from "./initUILocalGames.ts";
import { repairAwardLabels } from "../core/awards/repairAwardLabels.ts";
import { errorText, loadLog, loadLogEnd, loadLogStart } from "./loadLog.ts";

// ReturnType rather than number because bbgm-rosters type checks this with Node types
let heartbeatIntervalID: ReturnType<typeof setInterval>;

// Heartbeat stuff would be better inside a single transaction, but Firefox doesn't like that.

const getLeague = async (lid: number) => {
	// Make sure this league exists before proceeding
	const l = await idb.meta.get("leagues", lid);

	if (l === undefined) {
		throw new Error(ERROR_MESSAGE_LEAGUE_NOT_FOUND);
	}

	return l;
};

const runHeartbeat = async (l: League) => {
	l.heartbeatID = env.heartbeatID;
	l.heartbeatTimestamp = Date.now();
	await idb.meta.put("leagues", l);
};

const stopHeartbeat = () => {
	clearInterval(heartbeatIntervalID);
};

const startHeartbeat = async (l: Awaited<ReturnType<typeof getLeague>>) => {
	await runHeartbeat(l);

	// Started right away rather than after a delay, so there's no pending timer that stopHeartbeat can't clear
	stopHeartbeat();
	const lid = l.lid;
	heartbeatIntervalID = setInterval(async () => {
		const l2 = await getLeague(lid);
		await runHeartbeat(l2);
	}, 1000);
};

// Check if loaded in another tab
const checkHeartbeat = async (lid: number) => {
	const l = await getLeague(lid);
	const { heartbeatID, heartbeatTimestamp } = l;

	if (heartbeatID === undefined || heartbeatTimestamp === undefined) {
		await startHeartbeat(l);
		return;
	}

	// If this is the same active tab (like on ctrl+R), no problem
	if (env.heartbeatID === heartbeatID) {
		await startHeartbeat(l);
		return;
	}

	// Difference between now and stored heartbeat in milliseconds
	const diff = Date.now() - heartbeatTimestamp;

	// If diff is greater than 5 seconds, assume other tab was closed
	if (diff > 5 * 1000) {
		await startHeartbeat(l);
		return;
	}

	throw new Error(ERROR_MESSAGE_ONE_TAB);
};

// beforeLeague runs when the user switches leagues (including the initial league selection).
let loadingNewLid: number | undefined;
export const beforeLeague = async (newLid: number, conditions?: Conditions) => {
	loadLogStart(
		`open league ${newLid} (was ${g.get("lid")}, shared worker ${env.useSharedWorker}, sync session ${getConnectedLid()})`,
	);
	try {
		await beforeLeagueSteps(newLid, conditions);
		loadLogEnd(
			loadingNewLid === newLid
				? `done, league loaded ${local.leagueLoaded}`
				: `stopped: league ${loadingNewLid} asked for meanwhile`,
		);
	} catch (error) {
		loadLogEnd(`error ${errorText(error)}`);
		throw error;
	}
};

const beforeLeagueSteps = async (newLid: number, conditions?: Conditions) => {
	// (Leaving a league keeps it loaded, so coming back to it skips
	// league.close, which would do this.)
	endExhibition();

	// Make sure league template FOR THE CURRENT LEAGUE is showing
	loadingNewLid = newLid;
	const previousLid = g.get("lid");
	const switchingDatabaseLid = newLid !== previousLid;

	if (switchingDatabaseLid) {
		// Mark the league as not-loaded IMMEDIATELY, before the old one starts
		// closing. Anything gated on local.leagueLoaded (e.g. a sync connect,
		// which the UI's auto-reconnect can fire the moment it sees the new lid)
		// must wait out the ENTIRE switch - starting one in the window between
		// here and league.close() let it read `g` mid-reset ("Attempt to get
		// g.userTid while it is not already set") or transact on the closing
		// database handle ("The database connection is closing").
		local.leagueLoaded = false;

		// A cloud-sync session belongs to ONE league file. If the live session
		// belongs to a DIFFERENT league than the one we're now loading, drop it so
		// the connection never carries over from one file to the next on this device
		// (e.g. loading a freshly uploaded league must NOT inherit the previous
		// league's room in the sync page).
		//
		// Keyed on the session's OWN lid, not "was a league previously open": on a
		// fresh load/refresh the reconnect restores THIS league's session (connected
		// for newLid), so we must leave it alone - disconnecting there would race the
		// reconnect and leave refresh stuck "disconnected". A session for a different
		// lid (or the just-uploaded new league, which has no session) is dropped.
		const sessionLid = getConnectedLid();
		if (sessionLid !== undefined && sessionLid !== newLid) {
			loadLog(`drop sync session of league ${sessionLid}`);
			await teardownSharedLeague({ clearPersisted: false });
		}
		loadLog("close previous league");
		await league.close();
	}

	if (loadingNewLid !== newLid) {
		return;
	}

	// Check after every async action
	// If this is a Web Worker, only one tab of a league can be open at a time

	if (!env.useSharedWorker) {
		loadLog("heartbeat check");
		stopHeartbeat();
		await checkHeartbeat(newLid);
	}

	if (loadingNewLid !== newLid) {
		return;
	}

	if (switchingDatabaseLid) {
		// Clear old game attributes from g, just to be sure
		helpers.resetG();
		loadLog("reset page");
		await toUI("resetLeague", []);

		if (loadingNewLid !== newLid) {
			return;
		}

		// Confirm league exists before proceeding
		const l = await getLeague(newLid);
		loadLog("open database");
		const leagueDB = await connectLeague(newLid);
		loadLog(`database open, version ${leagueDB.version}`);

		// Check before assigning idb.league, otherwise a slow connection to a league the user already navigated away from (like if it needed a slow upgrade) would replace the connection to the league they are actually viewing
		if (loadingNewLid !== newLid) {
			leagueDB.close();
			return;
		}

		idb.league = leagueDB;

		// Do this after connecting to league, in case there is an error during connection, the lid will still be in sync between worker and ui
		g.setWithoutSavingToDB("lid", newLid);

		// (Which games of the cache's are live goes by it.)
		await toUI("updateLocal", [{ mpClockOffset: loadRoomClock(l) }]);

		// Reuse existing cache, if it was just created while generating a new league
		// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
		if (!idb.cache || !idb.cache.newLeague || switchingDatabaseLid) {
			// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
			if (idb.cache) {
				idb.cache.stopAutoFlush();
			}

			idb.cache = new Cache();

			try {
				loadLog("fill cache");
				await idb.cache.fill();
				loadLog("cache filled");
			} catch (error) {
				// idb.cache.fill will throw an error in some situations, like if season is not in the database ("Undefined season"). In that case, unset lid, so the next attempt to open this league starts from scratch (see switchingDatabaseLid) rather than treating the partially filled cache as loaded
				// @ts-expect-error
				g.setWithoutSavingToDB("lid", undefined);

				throw error;
			}

			idb.cache.startAutoFlush();

			if (loadingNewLid !== newLid) {
				return;
			}
			// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
		} else if (idb.cache && idb.cache.newLeague) {
			idb.cache.newLeague = false;
		}
	}

	loadLog("load settings");
	await loadPartHere();
	await league.loadGameAttributes();
	loadLog("send settings to page");
	await initUILocalGames();

	// An award renamed before renaming carried through history left every past
	// season with the old label and no way to ever fix it from the settings.
	// Checked here because the settings are now loaded and this is the one
	// moment that needs no history: one small record per season, and nothing to
	// do at all in a league that was never renamed. Best effort - a label is
	// never a reason to fail a league load.
	loadLog("award names");
	try {
		await repairAwardLabels();
	} catch (error) {
		console.error("Award label repair failed", error);
	}

	if (loadingNewLid !== newLid) {
		return;
	}

	local.leagueLoaded = true;
	loadLog("league loaded, status + phase + play menu");
	void keepPacked(idb.cache);
	clearOldDatabase(newLid).catch((error) => {
		console.error("The league's old database couldn't be deleted", error);
	});

	await updateStatus();
	if (loadingNewLid !== newLid) {
		return;
	}
	await updatePhase(conditions);
	if (loadingNewLid !== newLid) {
		return;
	}
	await updatePlayMenu();
	if (loadingNewLid !== newLid) {
		return;
	}

	// If this is a Shared Worker, only one league can be open at a time
	if (env.useSharedWorker) {
		toUI("newLid", [g.get("lid")]);
	}
};

// beforeNonLeague runs when the user clicks a link back to the dashboard while in a league. beforeNonLeagueRunning is to handle extra realtimeUpdate request triggered by stopping gameSim in league.disconnect
let beforeNonLeagueRunning = false;
export const beforeNonLeague = async (conditions: Conditions) => {
	if (!beforeNonLeagueRunning) {
		try {
			beforeNonLeagueRunning = true;
			await league.stopAndSave();
			await toUI("resetLeague", [], conditions);

			if (!env.useSharedWorker) {
				stopHeartbeat();
			}

			beforeNonLeagueRunning = false;
		} catch (error) {
			beforeNonLeagueRunning = false;
			throw error;
		}
	}
};
