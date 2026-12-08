import { g } from "../../util/index.ts";

// left: a follow row's school given up that same season (no row of its own).
type Row = { start: number; sid: number | undefined; left?: number };

// The schools this device's user coached (userSidHistory), oldest first.
//
// Its rows have a "start", like a setting that changes by season, and until
// stage 33 g.get and setGameAttributes took it for one: g.get read the
// missing "value" of its last row, and a later switch was stored wrapped,
// {start, value: [rows]}, after the rows already there. So rows can hold
// rows; flattened in order, the later list wins for a season.
export const getUserSidHistory = (): Row[] => {
	const bySeason = new Map<number, Row>();
	const add = (rows: unknown) => {
		if (!Array.isArray(rows)) {
			return;
		}
		for (const row of rows) {
			if (!row || typeof row !== "object") {
				continue;
			}
			if (typeof row.start === "number" && "sid" in row) {
				bySeason.set(
					row.start,
					typeof row.left === "number"
						? { start: row.start, sid: row.sid, left: row.left }
						: { start: row.start, sid: row.sid },
				);
			}
			if (Array.isArray(row.value)) {
				add(row.value);
			}
		}
	};
	add(g.getRaw("userSidHistory"));
	return [...bySeason.values()].sort((a, b) => a.start - b.start);
};

// The school this device's user coached in a season.
export const userSidIn = (season: number) => {
	const history = getUserSidHistory();
	let sid: number | undefined;
	for (const entry of history) {
		if (entry.start <= season) {
			sid = entry.sid;
		}
	}
	return history.length > 0 ? sid : g.get("userSid");
};

// The same, strictly (like g.get("userTid", season) for a team): the school
// coached at the end of the season, or none - except a league from before the
// history was kept, whose school now is this season's.
export const userSidOf = (season: number) => {
	const history = getUserSidHistory();
	let sid: number | undefined;
	let found = false;
	for (const row of history) {
		if (row.start <= season) {
			sid = row.sid;
			found = true;
		}
	}
	return found
		? sid
		: season === g.get("season")
			? g.get("userSid")
			: undefined;
};
