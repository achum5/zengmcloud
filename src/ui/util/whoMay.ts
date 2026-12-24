import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { useLocal } from "./local.ts";

// WHAT THIS DEVICE'S PERSON MAY DO in the open league (common/leaguePeople.ts).
// Everything, but in a league with a server of its own, which plays nothing
// else for them (server/moves.ts): there, no page offers what it would refuse.

// The league's own things: its settings, its schedule, how its teams look.
export const useRunsLeague = () => {
	const { mpCommissioner, mpSyncServer } = useLocal([
		"mpCommissioner",
		"mpSyncServer",
	]);
	return !mpSyncServer || mpCommissioner;
};

// A team's own, as its GM or coach. (No team: the league's.)
export const useRunsTeam = (tid: number | undefined) => {
	const { mpOnlyWatches, userSid, userTid } = useLocal([
		"mpOnlyWatches",
		"userSid",
		"userTid",
	]);
	const runsLeague = useRunsLeague();
	return (
		runsLeague ||
		(tid !== undefined &&
			(isSchoolTid(tid)
				? sidOfTid(tid) === userSid
				: tid === userTid && !mpOnlyWatches))
	);
};
