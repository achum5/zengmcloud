import { createContext, useContext } from "react";
import { useLocal } from "../../util/local.ts";
import { helpers } from "../../util/helpers.ts";

// The hub's teams: the pro league's (teamInfoCache), or on the college
// Daily Schedule its schools, handed down by the page with the night's
// links and the coach's school standing in for the user's team.

export type HubTeam = {
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
};

export type HubTeams = {
	teams: Record<number, HubTeam>;
	userTid: number | undefined;
	// A night on the strip across the top.
	dayUrl: (season: number, day: number) => string;
	// (A college conference's, given its cid.)
	standingsUrl: (season: number, cid?: number) => string;
	// (No page of them all.)
	injuriesUrl?: undefined;
};

export const HubTeamsContext = createContext<HubTeams | undefined>(undefined);

export const useHubContext = () => useContext(HubTeamsContext);

// A team by tid, as teamInfoCache has it.
export const useHubTeam = () => {
	const hub = useHubContext();
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	return (tid: number): HubTeam | undefined =>
		hub ? hub.teams[tid] : teamInfoCache[tid];
};

export const useHubUserTid = () => {
	const hub = useHubContext();
	const { userTid } = useLocal(["userTid"]);
	return hub ? hub.userTid : userTid;
};

export const proDayUrl = (season: number, day: number) =>
	helpers.leagueUrl(["daily_schedule", season, day]);

// Teams a view hands down by tid (as they were a season; a school's by its
// own), for the hub's pieces off the hub.
export const hubTeamsOf = (
	teams: object,
	userTid: number | undefined,
): HubTeams => ({
	teams: { ...teams } as HubTeams["teams"],
	userTid,
	dayUrl: proDayUrl,
	standingsUrl: (season) => helpers.leagueUrl(["standings", season]),
});
