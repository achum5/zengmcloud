import { confsByName } from "../../common/confs.ts";
import type { ByConf, LiveShown } from "../../common/types.ts";
import { season, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "./index.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	confRecord,
	orderTeams,
	type AsOf,
} from "./orderTeams.ts";
import type { StrengthOfSchedule } from "./getStrengthOfSchedule.ts";

// THE STANDINGS PAGE'S TABLES: who is in them and in what order. The same for
// the standings as they are now (views/standings.ts) and as they were on an
// earlier day (standingsThrough.ts) - only the teams' records differ.

export const getMaxPlayoffSeed = async (
	playoffSeason: number,
	playoffsByConf: ByConf,
) => {
	const { numPlayoffTeams, numPlayInTeams } =
		await season.getNumPlayoffTeams(playoffSeason);
	const numTotalPlayoffs = numPlayoffTeams + numPlayInTeams;

	const maxPlayoffSeed =
		playoffsByConf !== false
			? numTotalPlayoffs / playoffsByConf
			: numTotalPlayoffs;
	const maxPlayoffSeedNoPlayIn =
		maxPlayoffSeed -
		2 *
			(playoffsByConf !== false
				? numPlayInTeams / playoffsByConf
				: numPlayInTeams);

	return {
		maxPlayoffSeed,
		maxPlayoffSeedNoPlayIn,
	};
};

// The conferences and divisions of a season's standings, and its playoff
// spots. The college level: schools as teams, each conference its own
// division.
export const getStandingsGroups = async (
	ofSeason: number,
	college: boolean,
) => {
	if (!college) {
		const playoffsByConf = await season.getPlayoffsByConf(ofSeason);
		return {
			confs: g.get("confs", ofSeason),
			divs: g.get("divs", ofSeason),
			playoffsByConf,
			...(await getMaxPlayoffSeed(ofSeason, playoffsByConf)),
		};
	}

	// The conferences played that season (before its rows are made, every one
	// not deleted).
	const schoolRows = await idb.merged.teamSeasons.getAll({
		collegeSeason: ofSeason,
	});
	const confs = confsByName(
		(g.get("collegeConfs") ?? []).filter((conf) =>
			schoolRows.length > 0
				? schoolRows.some((ts) => ts.cid === conf.cid)
				: !conf.retired,
		),
	);
	return {
		confs: confs.map((conf) => ({
			cid: conf.cid,
			name: conf.name,
			abbrev: conf.abbrev,
			imgURL: conf.imgURL,
		})),
		divs: confs.map((conf) => ({
			did: conf.cid,
			cid: conf.cid,
			name: conf.name,
		})),
		playoffsByConf: false as const,
		maxPlayoffSeed: 0,
		maxPlayoffSeedNoPlayIn: 0,
	};
};

export const getStandingsTeams = async (
	ofSeason: number,
	college: boolean,
	// (Of the college level's: pro pages take live games out themselves.)
	liveShown: LiveShown | undefined,
) =>
	await team.getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: [
			...ORDER_TEAMS_SEASON_ATTRS,
			// (A school's place once its conference tournament is seeded:
			// orderTeams.)
			...(college ? (["confSeed"] as const) : []),
			"ptsPct",
			"wonHome",
			"lostHome",
			"tiedHome",
			"otlHome",
			"wonAway",
			"lostAway",
			"tiedAway",
			"otlAway",
			"lastTen",
			"streak",
			"abbrev",
			"region",
			"name",
			"clinchedPlayoffs",
			"imgURL",
			"imgURLSmall",
		],
		stats: ORDER_TEAMS_STATS,
		season: ofSeason,
		showNoStats: true,
		// Before the college season starts (its rows come with the pro regular
		// season), every school at 0-0, as pro teams show in the preseason.
		addDummySeason: college && ofSeason === g.get("season"),
		college,
		liveShown: college ? liveShown : undefined,
	});

export type StandingsTeam = Awaited<
	ReturnType<typeof getStandingsTeams>
>[number];

export const standingsRow = (
	t: StandingsTeam,
	extras: {
		ats: string;
		over500: string;
		sos: StrengthOfSchedule | undefined;
		// A school's Top 25 rank. (Set here: orderTeams hands back copies of the
		// teams it breaks ties between.)
		top25: number | undefined;
	},
) => ({
	...t,
	...extras,
	gb: {
		league: 0,
		conf: 0,
		div: 0,
	},
	rank: {
		playoffs: 0,
		league: 0,
		conf: 0,
		div: 0,
	},
});
export type StandingsRow = ReturnType<typeof standingsRow>;

// The teams in order, by league, conference and division, their games back and
// places set on them.
export const rankStandings = async (
	teams: StandingsRow[],
	{
		asOf,
		cid,
		college,
		confs,
		divs,
		liveShown,
		maxPlayoffSeed,
		playoffsByConf,
		season: ofSeason,
	}: {
		asOf?: AsOf;
		// Only this conference's (the college level, a page each): the others are
		// left empty.
		cid?: number;
		college: boolean;
		confs: readonly { cid: number }[];
		divs: readonly { did: number }[];
		// (Head-to-head tiebreakers too.)
		liveShown?: LiveShown;
		maxPlayoffSeed: number;
		playoffsByConf: ByConf;
		season: number;
	},
) => {
	const usePts = !college && g.get("pointsFormula", ofSeason) !== "";
	const orderTeamsOptions = {
		addTiebreakersField: true,
		asOf,
		// Schools: each conference by its conference games.
		college,
		season: ofSeason,
		liveShown,
	};

	const confGroups = await Promise.all(
		confs.map((conf) =>
			orderTeams(
				cid === undefined || conf.cid === cid
					? teams.filter((t) => t.seasonAttrs.cid === conf.cid)
					: [],
				teams,
				orderTeamsOptions,
			),
		),
	);
	const rankingGroups = {
		// (No table of every school on the college side: just their order.)
		league: [
			await orderTeams(teams, teams, {
				...orderTeamsOptions,
				skipTiebreakers: college,
			}),
		],
		conf: confGroups,
		// (A school's conference is its division.)
		div: college
			? confGroups
			: await Promise.all(
					divs.map((div) =>
						orderTeams(
							teams.filter((t) => t.seasonAttrs.did === div.did),
							teams,
							orderTeamsOptions,
						),
					),
				),
	};

	for (const [type, groups] of helpers.entries(rankingGroups)) {
		// (Games back in conference play, for schools.)
		const record = (t: StandingsRow) =>
			college && type !== "league" ? confRecord(t.seasonAttrs) : t.seasonAttrs;
		for (const group of groups) {
			const gb = helpers.gbFromBest(group.map(record));
			for (const [i, t] of group.entries()) {
				if (!usePts) {
					t.gb[type] = gb(record(t));
				}
				t.rank[type] = i + 1;
			}
		}
	}

	for (const t of teams) {
		if (college) {
			// The rank column shows the place in the conference (its tournament
			// seed), the Top 25 rank goes beside the name.
			t.rank.playoffs = t.rank.conf;
		} else {
			t.rank.playoffs = playoffsByConf ? t.rank.conf : t.rank.league;
			if (t.rank.playoffs > maxPlayoffSeed) {
				t.rank.playoffs = -1;
			}
		}
	}

	return {
		rankingGroups,
		// Don't show tiebreakers when everyone is tied 0-0
		showTiebreakers: teams.some(
			({ seasonAttrs: { won, lost, tied, otl } }) =>
				won > 0 || lost > 0 || tied > 0 || otl > 0,
		),
	};
};
