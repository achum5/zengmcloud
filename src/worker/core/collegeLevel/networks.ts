import { sidOfTid } from "../../../common/college.ts";
import {
	collegeNetworkFor,
	type CollegeNetwork,
} from "../../../common/collegeNetworks.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import {
	pollWeekRanks,
	type CollegeGameKind,
} from "../../../common/collegeTypes.ts";
import {
	REGIONS_DOWN,
	type CollegePlayoffSeries,
} from "../../../common/collegePlayoffSeries.ts";
import {
	collegeBugText,
	collegeRoundName,
	placingName,
	TOURNEY_KEY_OF_KIND,
	type CollegeTourneyNames,
} from "../../../common/collegeTourneyNames.ts";
import { getCollegeSeasonTournaments } from "./read.ts";
import { isChallengeNight, showcaseOf } from "./schedule.ts";
import { networksIn } from "../../../common/nationalBroadcasts.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";

// THE TV NETWORK A COLLEGE GAME IS ON, of the league's college networks
// (a School Info file's, see common/collegeNetworks.ts): undefined with none,
// or none for this game. Cosmetic, so nothing when it can't be told.

const BUILT_IN_CONF_ABBREVS = COLLEGE_CONFERENCES.map((conf) => conf.key);

// A school's conference as the file keys it: a conference the file added by
// its own key, a built-in one by its built-in abbreviation.
const confKeyOf = async (tid: number) => {
	const s = await idb.cache.schools.get(sidOfTid(tid));
	if (!s) {
		return undefined;
	}
	const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === s.cid);
	return conf?.key ?? BUILT_IN_CONF_ABBREVS[s.cid];
};

// Whether either school is in the Top 25 going into the game.
const rankedGoingIn = (season: number, day: number, tids: number[]) => {
	const polls = g.get("schoolPolls");
	if (polls?.season !== season) {
		return false;
	}
	const week = polls.weeks.findLast((w) => w.day < day);
	if (!week) {
		return false;
	}
	const ranks = pollWeekRanks(week);
	return tids.some((tid) => ranks.has(sidOfTid(tid)));
};

export const collegeBroadcastOf = async (game: {
	gid: number;
	season: number;
	day?: number;
	kind?: CollegeGameKind;
	teams: { tid: number }[];
}): Promise<CollegeNetwork | undefined> => {
	const networks = networksIn(g.get("collegeNetworks") ?? [], game.season);
	if (networks.length === 0) {
		return undefined;
	}
	try {
		const tids = game.teams.map((t) => t.tid);
		return collegeNetworkFor(networks as CollegeNetwork[], {
			gid: game.gid,
			kind: game.kind ?? "reg",
			conf: await confKeyOf(tids[0]!),
			ranked: rankedGoingIn(game.season, game.day ?? 0, tids),
			season: game.season,
		});
	} catch (error) {
		console.error(error);
		return undefined;
	}
};

// WHAT KIND OF GAME IT IS, as a broadcast's strip says it: an event's or
// tournament's name, region and round (a School Info file's names and
// line, common/collegeTourneyNames.ts), a conference challenge, a
// conference's league play, or a game out of conference.
export const collegeBugLine = async (game: {
	gid: number;
	season: number;
	day?: number;
	kind?: CollegeGameKind;
	teams: { tid: number }[];
}): Promise<string> => {
	const names = g.get("collegeTourneyNames");
	if (game.kind !== "reg" && game.kind !== "conf") {
		for (const row of await getCollegeSeasonTournaments(game.season)) {
			const line = bugLineInRow(row, game.gid, names);
			if (line !== undefined) {
				return line;
			}
		}
	}
	const confs = await Promise.all(
		game.teams.slice(0, 2).map((t) => confKeyOf(t.tid)),
	);
	if (game.kind === "conf") {
		const s = await idb.cache.schools.get(sidOfTid(game.teams[0]!.tid));
		const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === s?.cid);
		if (conf) {
			return `${conf.abbrev} Men's Basketball`;
		}
	} else if (
		confs[0] !== undefined &&
		confs[1] !== undefined &&
		game.day !== undefined
	) {
		const challenge = names?.challenges?.find(
			(c) =>
				(c.confs[0] === confs[0] && c.confs[1] === confs[1]) ||
				(c.confs[0] === confs[1] && c.confs[1] === confs[0]),
		);
		if (
			challenge &&
			isChallengeNight([confs[0], confs[1]], game.day, game.season)
		) {
			return collegeBugText(names?.bug?.challenge || "{name}", {
				name: challenge.name,
			});
		}
	}
	if (game.kind === "reg" && game.day !== undefined) {
		const showcase = showcaseOf(
			[sidOfTid(game.teams[0]!.tid), sidOfTid(game.teams[1]!.tid)],
			game.day,
			game.season,
		);
		if (showcase) {
			return showcase.name;
		}
	}
	return "Men's College Basketball";
};

// The strip's line for game `gid` if it's one of this tournament's.
export const bugLineInRow = (
	row: CollegePlayoffSeries,
	gid: number,
	names: CollegeTourneyNames | undefined,
) => {
	const info = row.college;
	const template = names?.bug?.[TOURNEY_KEY_OF_KIND[info.kind]];
	const numRounds = row.series.length;
	for (const [r, round] of row.series.entries()) {
		const i = round.findIndex((m) => m.gids?.includes(gid));
		if (i < 0) {
			continue;
		}
		let region: string | undefined;
		if (info.kind === "ncaa" && info.regions) {
			// Round 0's 64 places and the rounds of 64 to 8, region by region
			// down the bracket.
			const perRegion = r === 0 ? 16 : 8 / 2 ** (r - 1);
			if (perRegion >= 1) {
				region = info.regions[REGIONS_DOWN[Math.floor(i / perRegion)]!];
			}
		}
		return collegeBugText(template, {
			name: info.name,
			region,
			round: collegeRoundName(info.kind, numRounds - 1 - r, numRounds, names, {
				bug: true,
			}),
		});
	}
	// An event's placing games: the last round's for 3rd, 5th, 7th place,
	// earlier ones consolation games.
	for (const [r, round] of (info.placing ?? []).entries()) {
		const i = round.findIndex((m) => m.gids?.includes(gid));
		if (i < 0) {
			continue;
		}
		return collegeBugText(template, {
			name: info.name,
			round: r === numRounds - 1 ? placingName(3 + 2 * i) : "Consolation",
		});
	}
	return undefined;
};
