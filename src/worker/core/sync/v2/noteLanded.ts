import { isSchoolTid } from "../../../../common/college.ts";
import { local } from "../../../util/index.ts";
import { lineupChanged } from "../../collegeLevel/helper.ts";
import { isTimelineAdvanceLabel } from "../actionLabels.ts";
import type { VersionedChangeset } from "./protocol.ts";

// WHAT ENDS IN THIS DEVICE'S MEMORY WHEN A LEAGUE MATE'S VERSION LANDS.
//
// The sim, a phase change, a move and a lineup each say when something kept in
// memory no longer holds. A league mate's never ran here, so nothing said so:
// a trade could be undone after the computer in charge had played the games
// with it, and a school's next game, played ahead on that computer, went by
// the lineup its coach had before he changed it on his phone.

const MOVES = new Set(["draft", "freeAgent", "reSigned", "trade"]);

export const noteLanded = ({
	action,
	changeset,
}: Pick<VersionedChangeset, "action" | "changeset">) => {
	// (util/UndoLog.ts)
	const { undoLog } = local;
	const advance = isTimelineAdvanceLabel(action);
	if (advance) {
		undoLog.invalidate("advanceDay");
	}

	const schools = new Set<number>();
	for (const { store, id, type, value } of changeset.changes) {
		if (type !== "put") {
			continue;
		}
		if (store === "games") {
			undoLog.invalidate("advanceDay");
		} else if (store === "gameAttributes" && id === "phase") {
			undoLog.invalidate("newPhase");
		} else if (store === "events" && MOVES.has(value?.type)) {
			undoLog.invalidate("transaction");
		} else if (
			!advance &&
			(store === "players" || store === "teams") &&
			isSchoolTid(value?.tid)
		) {
			schools.add(value.tid);
		}
	}
	for (const tid of schools) {
		lineupChanged(tid);
	}
};
