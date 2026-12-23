import { isCollegeGid } from "../../common/college.ts";
import { helpers } from "./helpers.ts";
import { realtimeUpdate } from "./realtimeUpdate.ts";

// The picture on today's page (views/LiveGame/AllLive.tsx), while it is up:
// how the worker puts a game this device has gone to in it. Its own module, to
// keep the worker's way in (ui/api) free of the live game's code. And how any
// page goes to a live game there: `pick`, with today's page open (false: a
// game of the other level, which the other today has), or `wanted`, the one
// it's to have on when it opens.
export const watchedHere: {
	show?: (gid: number) => Promise<boolean>;
	pick?: (gid: number) => boolean;
	wanted?: number;
} = {};

// Today's page, playing a live game or not.
// (`college`: the college side's own today.)
export const watchHereUrl = (watch: boolean, college: boolean) =>
	college
		? helpers.leagueUrl([
				"daily_schedule",
				watch ? "live" : "today",
				0,
				"all",
				"college",
			])
		: helpers.leagueUrl(
				watch ? ["daily_schedule", "live"] : ["daily_schedule"],
			);

export const watchHere = (gid: number) => {
	if (!watchedHere.pick?.(gid)) {
		watchedHere.wanted = gid;
		void realtimeUpdate([], watchHereUrl(true, isCollegeGid(gid)));
	}
};
