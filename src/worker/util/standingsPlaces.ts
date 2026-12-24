import type { LiveShown } from "../../common/types.ts";
import { team, season } from "../core/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
	type BaseTeam,
} from "./orderTeams.ts";

// WHERE EVERY TEAM STANDS, as the Standings page has it: by conference, or
// across the league where the playoffs are seeded that way.

export type StandingsPlace = {
	rank: number;
	// Games back of the group's best record. 0 where standings go by points.
	gb: number;
	// The teams it's placed among: a conference, undefined for the league.
	cid: number | undefined;
	won: number;
	lost: number;
	// "34-12", with ties and overtime losses where there are any.
	record: string;
};

type PlacedTeam = BaseTeam & {
	tid: number;
	seasonAttrs: { cid: number };
};

export const standingsPlaces = async <T extends PlacedTeam>(
	teams: T[],
	{
		byConf,
		season: ofSeason,
		liveShown,
	}: { byConf: boolean; season: number; liveShown?: LiveShown },
) => {
	const usePts = g.get("pointsFormula", ofSeason) !== "";
	const groups = byConf
		? g.get("confs", ofSeason).map(({ cid }) => ({
				cid: cid as number | undefined,
				teams: teams.filter((t) => t.seasonAttrs.cid === cid),
			}))
		: [{ cid: undefined, teams }];
	const places = new Map<number, StandingsPlace>();
	for (const group of groups) {
		const ordered = await orderTeams(group.teams, teams, {
			season: ofSeason,
			liveShown,
		});
		const gb = helpers.gbFromBest(ordered.map((t) => t.seasonAttrs));
		for (const [i, t] of ordered.entries()) {
			places.set(t.tid, {
				rank: i + 1,
				gb: usePts ? 0 : gb(t.seasonAttrs),
				cid: group.cid,
				won: t.seasonAttrs.won,
				lost: t.seasonAttrs.lost,
				record: helpers.formatRecord(t.seasonAttrs),
			});
		}
	}
	return places;
};

const readTeams = async (ofSeason: number, liveShown?: LiveShown) =>
	await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: ORDER_TEAMS_SEASON_ATTRS,
		stats: ORDER_TEAMS_STATS,
		season: ofSeason,
		showNoStats: true,
		liveShown,
	});

// A game as the places without it need it.
type PlayedGame = { won: { tid: number }; lost: { tid: number } };

// This season's places now: with liveShown, as every page has them while a
// game is live. `without`: and as they were before these games.
export const currentPlaces = async ({
	liveShown,
	without,
}: { liveShown?: LiveShown; without?: readonly PlayedGame[] } = {}) => {
	const ofSeason = g.get("season");
	const byConf = (await season.getPlayoffsByConf(ofSeason)) !== false;
	const teams = await readTeams(ofSeason, liveShown);
	const options = { byConf, season: ofSeason, liveShown };
	const now = await standingsPlaces(teams, options);
	if (!without) {
		return { now, before: undefined };
	}

	const byTid = new Map(
		teams.map((t) => [t.tid, { ...t, seasonAttrs: { ...t.seasonAttrs } }]),
	);
	for (const { won, lost } of without) {
		const winner = byTid.get(won.tid)?.seasonAttrs;
		const loser = byTid.get(lost.tid)?.seasonAttrs;
		if (!winner || !loser) {
			continue;
		}
		winner.won -= 1;
		loser.lost -= 1;
		if (winner.cid === loser.cid) {
			winner.wonConf -= 1;
			loser.lostConf -= 1;
		}
		if (winner.did === loser.did) {
			winner.wonDiv -= 1;
			loser.lostDiv -= 1;
		}
	}
	const earlier = [...byTid.values()];
	for (const { seasonAttrs } of earlier) {
		seasonAttrs.winp = helpers.calcWinp(seasonAttrs);
	}
	return { now, before: await standingsPlaces(earlier, options) };
};
