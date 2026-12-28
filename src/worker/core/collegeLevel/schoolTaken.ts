import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g, logEvent, updatePlayMenu, updateStatus } from "../../util/index.ts";
import { league } from "../index.ts";
import { getUserSidHistory } from "./userSidHistory.ts";

type Row = { value?: unknown } | null | undefined;

// TWO COACHES PICK THE SAME SCHOOL IN THE SAME SECOND of a shared league
// simmed by a device: neither device could know, and both coached it. The first
// in the room has it.

// Whether the school this device's user has just picked is in what came in
// (the row collegeUserSids) as well as in its own change, which was made
// without it.
export const pickedByBoth = (
	before: Row,
	mine: Row,
	room: Row,
): number | undefined => {
	const sid = g.get("userSid");
	const has = (row: Row) =>
		Array.isArray(row?.value) && row.value.includes(sid);
	return sid !== undefined && has(mine) && has(room) && !has(before)
		? sid
		: undefined;
};

// Back to before the pick: any school again if it was his first, else his to
// go back to the one he had (carousel.ts coachMoveError).
export const schoolTaken = async (sid: number) => {
	if (g.get("userSid") !== sid) {
		return;
	}
	const start = g.get("season") + (g.get("phase") >= PHASE.PLAYOFFS ? 1 : 0);
	const history = getUserSidHistory().filter((row) => row.start < start);
	await league.setGameAttributes({
		userSid: undefined,
		followSid: history.length > 0 ? sid : undefined,
		userSidHistory:
			history.length > 0 ? [...history, { start, sid: undefined }] : [],
	});
	await updateStatus();
	await updatePlayMenu();
	const s = await idb.cache.schools.get(sid);
	logEvent({
		type: "error",
		text: `Someone else picked ${s?.region ?? "that school"} a moment before you. Pick another school.`,
		saveToDb: false,
		persistent: true,
	});
};
