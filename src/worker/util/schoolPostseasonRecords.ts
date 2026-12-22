import type { LiveShown } from "../../common/types.ts";
import { idb } from "../db/index.ts";

// A school's season row counts its postseason games (common/collegeTypes.ts
// SchoolSeason), where a pro team's counts its regular season only: these,
// from the headToHeads store's playoffs, are what to take off for its record
// going into the postseason (augmentSeries.ts).
// Each school's postseason games won and lost in a season, by tid.
// (liveShown: as its season row is shown, without a game still being played
// live - liveGameShown.ts.)
export const schoolPostseasonRecords = async (
	season: number,
	liveShown?: LiveShown,
) => {
	const out = new Map<number, { won: number; lost: number }>();
	const stored = await idb.merged.headToHeads.get(season);
	const row = stored && liveShown ? liveShown.headToHead(stored) : stored;
	for (const [t0, byT1] of Object.entries(row?.playoffs ?? {})) {
		for (const [t1, record] of Object.entries(byT1)) {
			for (const [tid, won, lost] of [
				[Number(t0), record.won, record.lost],
				[Number(t1), record.lost, record.won],
			] as const) {
				const current = out.getOrInsertComputed(tid, () => ({
					won: 0,
					lost: 0,
				}));
				current.won += won;
				current.lost += lost;
			}
		}
	}
	return out;
};
