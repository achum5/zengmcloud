import { changeTracker } from "../db/changeTracker.ts";
import { idb } from "../db/index.ts";
import { clockGamesLiveTill } from "./clockGames.ts";
import { env } from "./env.ts";
import g from "./g.ts";
import { eventDate } from "./eventDate.ts";
import { toUIWithoutWaiting } from "./toUI.ts";
import { isCollegeEvent } from "../../common/college.ts";
import type {
	Conditions,
	DistributiveOmit,
	EventBBGMWithoutKey,
} from "../../common/types.ts";
import { inCollegeHistory } from "./collegeHistoryMode.ts";
import { showOrHoldNotification } from "./liveNotifications.ts";

// Really, pids, tids, and type should not be optional if saveToDb is true
type LogEventOptions<SaveToDb> = {
	extraClass?: string;
	// The games it's news of, where nothing else about it says so: its
	// pop-up waits for the last of them (liveNotifications.ts).
	gids?: number[];
	hideInLiveGame?: boolean;
	// The league it's news of, for its pop-up: "college", a school's, pops
	// up on the college side of the Pro/College switch only. Taken from the
	// event's tids when not given (a school's tid is the college level's).
	level?: "college";
	onClose?: () => void;
	persistent?: boolean;
	saveToDb?: SaveToDb;
	showNotification?: boolean;
} & DistributiveOmit<EventBBGMWithoutKey, "season">;

// conditions only needed when showNotification is true, otherwise this is never called
const logEvent = async <SaveToDb extends boolean = true>(
	{
		extraClass,
		gids,
		hideInLiveGame,
		level,
		onClose,
		persistent = false,
		saveToDb = true as SaveToDb,
		showNotification = true,
		...event
	}: LogEventOptions<SaveToDb>,
	conditions?: Conditions,
): Promise<SaveToDb extends true ? number : undefined> => {
	let result;
	if (saveToDb) {
		if (event.pids === undefined && event.tids === undefined) {
			throw new Error("Saved event must include pids or tids");
		}

		const save = async () => {
			const date = event.date ?? (await eventDate());
			const liveTill = clockGamesLiveTill();
			return idb.cache.events.add({
				...event,
				season: g.get("season"),
				...(date === undefined ? {} : { date }),
				...(liveTill === undefined ? {} : { liveTill }),
			});
		};
		result = await changeTracker.noteSave(save());
	}

	// (A league's own server has no screen: what the one it does this for is to
	// be told goes back with the answer.)
	if (env.onServer && !saveToDb && showNotification && event.text) {
		conditions?.asked?.said.push({
			text: event.text,
			type: event.type,
			persistent,
		});
	}

	// (Nothing pops up from College History's seasons.)
	if (showNotification && event.text && !env.onServer && !inCollegeHistory()) {
		const text = event.text;
		const show = () =>
			toUIWithoutWaiting(
				"showNotification",
				[
					{
						extraClass,
						hideInLiveGame,
						onClose,
						persistent,
						text,
						type: event.type,
						...(level === "college" || isCollegeEvent(event)
							? { level: "college" as const }
							: {}),
					},
				],
				conditions,
			);
		// (Not while it gives away a game still being played live -
		// liveNotifications.ts. Errors and other persistent ones always.)
		if (persistent) {
			show();
		} else {
			await showOrHoldNotification(
				{
					eid: typeof result === "number" ? result : undefined,
					text,
					type: event.type,
					tids: event.tids,
					gids,
					// (None outside a league, where nothing is held.)
					season: saveToDb ? g.get("season") : undefined,
				},
				show,
			);
		}
	}

	return result as SaveToDb extends true ? number : undefined;
};

export default logEvent;
