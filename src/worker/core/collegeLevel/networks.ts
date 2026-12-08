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
import type { CollegePlayoffSeries } from "../../../common/collegePlayoffSeries.ts";
import {
	collegeBugText,
	TOURNEY_KEY_OF_KIND,
	tourneyGameInRow,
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
export const collegeBugLine = async (game: CollegeLineGame): Promise<string> =>
	(await collegeLineOf(game)).line;

// The same, only when the game has a line of its own - a tournament's, an
// event's, a challenge's, a showcase's - not a conference's league play or a
// game out of conference ("": none): what a network's lead-in puts over its
// matchup bar (court3d/LeadInBar.tsx).
export const collegeOwnLine = async (
	game: CollegeLineGame,
): Promise<string> => {
	const { line, own } = await collegeLineOf(game);
	return own ? line : "";
};

type CollegeLineGame = {
	gid: number;
	season: number;
	day?: number;
	kind?: CollegeGameKind;
	teams: { tid: number }[];
};

const collegeLineOf = async (
	game: CollegeLineGame,
): Promise<{ line: string; own: boolean }> => {
	const line = await collegeLine(game);
	return typeof line === "string" ? { line, own: true } : line;
};

// (A line of the game's own as it is; a conference's or the plain one with
// `own` false.)
const collegeLine = async (
	game: CollegeLineGame,
): Promise<string | { line: string; own: false }> => {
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
			return { line: `${conf.abbrev} Men's Basketball`, own: false };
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
	return { line: "Men's College Basketball", own: false };
};

// The strip's line for game `gid` if it's one of this tournament's.
export const bugLineInRow = (
	row: CollegePlayoffSeries,
	gid: number,
	names: CollegeTourneyNames | undefined,
) => {
	const game = tourneyGameInRow(row, gid, names);
	if (!game) {
		return undefined;
	}
	return collegeBugText(names?.bug?.[TOURNEY_KEY_OF_KIND[game.kind]], {
		name: game.name,
		region: game.region,
		round: game.bugRound,
	});
};
