import { idb } from "../db/index.ts";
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

// Really, pids, tids, and type should not be optional if saveToDb is true
type LogEventOptions<SaveToDb> = {
	extraClass?: string;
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

		const date = event.date ?? (await eventDate());
		result = await idb.cache.events.add({
			...event,
			season: g.get("season"),
			...(date === undefined ? {} : { date }),
		});
	}

	// (Nothing pops up from College History's seasons.)
	if (showNotification && event.text && !inCollegeHistory()) {
		toUIWithoutWaiting(
			"showNotification",
			[
				{
					extraClass,
					hideInLiveGame,
					onClose,
					persistent,
					text: event.text,
					type: event.type,
					...(level === "college" || isCollegeEvent(event)
						? { level: "college" as const }
						: {}),
				},
			],
			conditions,
		);
	}

	return result as SaveToDb extends true ? number : undefined;
};

export default logEvent;
