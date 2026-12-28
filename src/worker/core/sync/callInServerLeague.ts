// A CALL A PAGE MAKES IN A LEAGUE WITH A SERVER OF ITS OWN (worker/index.ts).
// Whatever changes the league is the server's to do: it's asked, and what it
// did comes back as a version of the league like anybody else's. The rest runs
// here, on this device's own copy, and is nobody else's business.

import { NotDone } from "../../../common/notDone.ts";
import type { Conditions } from "../../../common/types.ts";
import { SERVER_UNDO_FROM } from "../../../common/leagueServer.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g, local } from "../../util/index.ts";
import {
	isSimAuthorityLockedCall,
	PLAY_MENU_SIM_AUTHORITY_EXEMPT,
} from "./actionLabels.ts";
import { getSyncRequired } from "./connect.ts";
import { syncDebugLog } from "./debugLog.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { playGameOnServer } from "./gameOnServer.ts";
import { stillSyncOwner } from "./instanceOwner.ts";
import {
	askServerToCall,
	isCommissioner,
	leagueServer,
	maySim,
	simmedByServer,
	whyResting,
} from "./leagueServer.ts";
import { joinedMatesGame, whyWaitsForLiveGame } from "./liveGameCalls.ts";
import { decideOwnGameSimCall, isOwnGameSimCall } from "./ownGameSimGate.ts";
import { onlyWatches, partHere } from "./partHere.ts";
import {
	madeOnItsOwn,
	NO_CONNECTION,
	OPENED_AGAIN,
	turnDown,
} from "./refusals.ts";
import { whoAsksFor } from "./serverCalls.ts";

// (While it isn't connected, its row says so.)
export const inServerLeague = async () => {
	if (simmedByServer()) {
		return true;
	}
	const lid = g.get("lid");
	return (
		getSyncEngine() === undefined &&
		getSyncRequired() &&
		typeof lid === "number" &&
		(await idb.meta.get("leagues", lid))?.syncServer === true
	);
};

// (Stop, in the menu of whoever may have it sim, while the league's server sims.)
const stopsServer = (type: string, name: string, param: unknown) =>
	type === "playMenu" &&
	PLAY_MENU_SIM_AUTHORITY_EXEMPT.has(name) &&
	param !== "here" &&
	local.serverDoing !== undefined;

// Why it isn't even asked for.
const whyNotAsked = async (type: string, name: string, param: unknown) => {
	if (whoAsksFor(type, name) === "never") {
		return "That can't be done in an online league.";
	}
	const resting = whyResting();
	if (resting !== undefined) {
		return resting;
	}
	if (!leagueServer()) {
		return getSyncEngine()?.getAuthority() === undefined
			? NO_CONNECTION
			: "The league's server is starting. Try again in a moment.";
	}
	if (isOwnGameSimCall(type, name)) {
		const decision = await decideOwnGameSimCall(param);
		return decision.allow ? undefined : decision.reason;
	}
	const who = whoAsksFor(type, name, param);
	if (who === "gm" && onlyWatches()) {
		return partHere()?.team
			? "Only the team's GM can do that."
			: "You don't have a team in this league.";
	}
	if (who === "mod" ? !maySim() : who === "commissioner" && !isCommissioner()) {
		return isSimAuthorityLockedCall(type, name)
			? "The league's server is in charge of simming."
			: `Only a commissioner${who === "mod" ? " or mod" : ""} can do that.`;
	}
	return whyWaitsForLiveGame(type, name);
};

export const callInServerLeague = async (
	[type, name, param]: [string, string, unknown],
	conditions: Conditions,
	runHere: () => Promise<unknown>,
) => {
	const isHere =
		type === "undoLog" && name === "undo"
			? !(typeof param === "number" && param >= SERVER_UNDO_FROM)
			: whoAsksFor(type, name) === "here" ||
				// (The school somebody looks at who has none of their own.)
				(name === "collegeFollowSchool" && onlyWatches());
	if (isHere && !stopsServer(type, name, param)) {
		return changeTracker.runSuppressed(runHere);
	}
	const refused = (step: string, why: string) => {
		syncDebugLog("api:guard-refused", { type, name, step });
		return turnDown(type, name, why, conditions);
	};
	if (!getSyncEngine()) {
		// (Without a word, but for what somebody did here: it's on its way back,
		// and the header says so.)
		if (!isHere && !madeOnItsOwn(type, name)) {
			return refused("reconnecting", NO_CONNECTION);
		}
		syncDebugLog("api:guard-refused", { type, name, step: "reconnecting" });
		return;
	}
	if (!(await stillSyncOwner())) {
		return refused("owner", OPENED_AGAIN);
	}
	if (await joinedMatesGame(type, name, param, conditions)) {
		return;
	}
	if (!isHere) {
		const why = await whyNotAsked(type, name, param);
		if (why !== undefined) {
			return refused("server-league", why);
		}
	}
	const answer: Awaited<ReturnType<typeof askServerToCall>> = isOwnGameSimCall(
		type,
		name,
	)
		? await playGameOnServer(param as number, name === "liveGame", conditions)
		: await askServerToCall(type, name, param, conditions);
	if (answer.why === undefined) {
		return answer.value;
	}
	if (answer.threw) {
		// (As it does where it runs: the page may have something for it.)
		throw new NotDone(answer.why);
	}
	return refused("server", answer.why);
};
