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
		});
	} catch (error) {
		console.error(error);
		return undefined;
	}
};

// A round of a bracket by how far from its last it is (0 the last).
const roundName = (kind: string, fromLast: number, numRounds: number) => {
	if (kind === "ncaa") {
		return (
			[
				"National Championship",
				"National Semifinal",
				"Regional Final",
				"Regional Semifinal",
				"Second Round",
				"First Round",
			][fromLast] ?? "Opening Round"
		);
	}
	return (
		["Championship", "Semifinal", "Quarterfinal"][fromLast] ??
		(fromLast === numRounds - 1 ? "First Round" : "Second Round")
	);
};

// WHAT KIND OF GAME IT IS, as a broadcast's strip says it: an event's or
// tournament's name and round, a conference's league play, or a game out of
// conference.
export const collegeBugLine = async (game: {
	gid: number;
	season: number;
	kind?: CollegeGameKind;
	teams: { tid: number }[];
}): Promise<string> => {
	const post = g.get("collegePostseason");
	if (post?.season === game.season) {
		for (const b of post.brackets) {
			for (const [r, round] of b.rounds.entries()) {
				const bg = round.find((x) => x.gid === game.gid);
				if (!bg) {
					continue;
				}
				if (b.kind === "event") {
					return bg.label ? `${b.name} · ${bg.label}` : b.name;
				}
				const name =
					b.kind === "ncaa"
						? g.get("collegeTourneyName")
						: b.kind === "nit"
							? g.get("collegeSecondTourneyName")
							: b.name;
				return `${name} · ${roundName(b.kind, b.rounds.length - 1 - r, b.rounds.length)}`;
			}
		}
	}
	if (game.kind === "conf") {
		const s = await idb.cache.schools.get(sidOfTid(game.teams[0]!.tid));
		const conf = (g.get("collegeConfs") ?? []).find((c) => c.cid === s?.cid);
		if (conf) {
			return `${conf.abbrev} Men's Basketball`;
		}
	}
	return "Men's College Basketball";
};
