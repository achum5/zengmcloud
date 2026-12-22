import type { ReactNode } from "react";
import { local } from "./local.ts";
import { notify } from "./notify.ts";
import { toWorker } from "./toWorker.ts";
import type { LogEventType } from "../../common/types.ts";
import { registerGlobal } from "../../common/registerGlobal.ts";
import { getLevelSideNow } from "./levelSideNow.ts";

// A pro team's news, which the college side doesn't pop up (and the pro side
// doesn't pop up a school's, level "college"): on each side of the
// Pro/College switch the other level isn't there (Alex 12-06).
const PRO_TEAM_NEWS = new Set<LogEventType>([
	"ageFraud",
	"award",
	"contract",
	"draft",
	"freeAgent",
	"gameLost",
	"gameTied",
	"gameWon",
	"hallOfFame",
	"healed",
	"healedList",
	"injured",
	"injuredList",
	"madePlayoffs",
	"playerFeat",
	"playoffs",
	"reSigned",
	"refuseToSign",
	"release",
	"retired",
	"retiredList",
	"rumor",
	"trade",
	"tragedy",
]);

export type ShowNotificationOptions = {
	extraClass?: string;
	hideInLiveGame?: boolean;
	onClose?: () => void;
	persistent?: boolean;
	text: ReactNode;
	type: LogEventType;
	// A school's news (logEvent's level, from its school tids): the college
	// side only.
	level?: "college";
};

export const showNotification = ({
	extraClass,
	hideInLiveGame,
	onClose,
	persistent,
	text,
	type,
	level,
}: ShowNotificationOptions) => {
	let title;

	if (!persistent) {
		const side = getLevelSideNow();
		if (
			level === "college"
				? side !== "college"
				: side === "college" && PRO_TEAM_NEWS.has(type)
		) {
			return;
		}
	}

	if (type === "gameWon" || type === "gameLost" || type === "gameTied") {
		if (local.getState().showLeagueTopBar) {
			return;
		}
	}

	if (type === "error") {
		title = "Error!";
	} else if (type === "changes") {
		title = "Changes since your last visit";
	} else if (type === "healedList") {
		title = "Recovered from injury";
	} else if (type === "injuredList") {
		title = "Injured this game";
	}

	if (persistent && extraClass === undefined) {
		extraClass = "notification-danger";
	}

	let showNotification = true;

	// Don't show non-critical notification if we're viewing a live game now. The additional liveGameInProgress check handles the case when an error occurs before the live game starts (such as roster size) and that should still be displayed
	if (
		(hideInLiveGame || !persistent) &&
		(window.location.pathname.includes("/live_game") ||
			window.location.pathname.includes("/daily_schedule/live"))
	) {
		const liveGameInProgress = local.getState().liveGameInProgress;
		if (liveGameInProgress) {
			showNotification = false;
		}
	}

	if (showNotification) {
		notify(text, title, {
			extraClass,
			onClose,
			persistent,
			type,
		});

		// Persistent notifications are very rare and should stop game sim when displayed. Run async for performance
		if (persistent) {
			toWorker("main", "getLocal", "autoPlayUntil").then((autoPlayUntil) => {
				if (!autoPlayUntil) {
					toWorker("playMenu", "stop", undefined);
				}
			});
		}
	}
};

registerGlobal({ showNotification });
