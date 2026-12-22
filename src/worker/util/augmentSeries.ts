import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type {
	PlayInTournament,
	PlayoffSeries,
	PlayoffSeriesTeam,
	PlayoffSeriesTeamAugmented,
} from "../../common/types.ts";
import hasTies from "../core/season/hasTies.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { getLiveShown } from "./liveGameShown.ts";
import { schoolPostseasonRecords } from "./schoolPostseasonRecords.ts";

// PLAYOFF BRACKETS AS PAGES SHOW THEM: each team's info and regular season
// record put on its spots. (Upstream BBGM has these in helpers.ts; here they
// read what a live game hides, which helpers, in every worker, can't.)

// (college: the college level's tournaments. Its schools' rows, and a
// school's row counts its postseason games, so its regular season is the
// season's less those.)
// (Pages only: a game still being played live isn't in a record yet -
// liveGameShown.ts.)
export const getAugmentTeam = async (
	season: number,
	college: boolean = false,
) => {
	const liveShown =
		season === g.get("season") ? await getLiveShown() : undefined;
	const teamSeasons = (
		await idb.merged.teamSeasons.getAll(
			college ? { collegeSeason: season } : { season },
		)
	).map((ts) => (liveShown ? liveShown.teamSeason(ts) : ts));
	const postseason = college
		? await schoolPostseasonRecords(season, liveShown)
		: undefined;

	const ties = hasTies(season);
	const otl = g.get("otl", season);

	return (team: PlayoffSeriesTeam): PlayoffSeriesTeamAugmented => {
		const t = g.get("teamInfoCache")[team.tid];
		const teamSeason = teamSeasons.find((ts) => ts.tid === team.tid);

		const info = teamSeason?.abbrev
			? {
					abbrev: teamSeason.abbrev,
					region: teamSeason.region,
					imgURL: teamSeason.imgURL,
					imgURLSmall: teamSeason.imgURLSmall,
				}
			: {
					abbrev: t?.abbrev ?? "",
					region: t?.region ?? "",
					imgURL: t?.imgURL,
					imgURLSmall: t?.imgURLSmall || team.imgURLSmall,
				};

		const regularSeason = teamSeason
			? {
					won: teamSeason.won,
					lost: teamSeason.lost,
					tied: ties ? teamSeason.tied : undefined,
					otl: otl ? teamSeason.otl : undefined,
				}
			: {
					won: 0,
					lost: 0,
					tied: ties ? 0 : undefined,
					otl: otl ? 0 : undefined,
				};

		// A school: its info now if it has no row that season, its logo its
		// own or its letter mark, its regular season without its postseason.
		if (isSchoolTid(team.tid)) {
			const s = g.get("schoolInfoCache")[sidOfTid(team.tid)];
			if (!teamSeason?.abbrev && s) {
				info.abbrev = s.abbrev;
				info.region = s.region;
			}
			info.imgURL = schoolLogo({
				sid: sidOfTid(team.tid),
				abbrev: info.abbrev,
				imgURL: info.imgURL,
			});
			const post = teamSeason ? postseason?.get(team.tid) : undefined;
			if (post) {
				regularSeason.won -= post.won;
				regularSeason.lost -= post.lost;
			}
		}

		return {
			...team,
			...info,
			regularSeason,
			colors:
				(teamSeason ? teamSeason.colors : team.colors) ?? DEFAULT_TEAM_COLORS,
		};
	};
};

// A bracket of the college level's (its schools' tids).
const isCollegeSeries = (series: PlayoffSeries["series"]) =>
	series.some((round) =>
		round.some(
			(m) => isSchoolTid(m.home.tid) || (!!m.away && isSchoolTid(m.away.tid)),
		),
	);

// Returns a copy of series with team info and regular season records added to each team
// (augmentTeam: one getAugmentTeam made for several brackets of a season.)
export const augmentSeries = async (
	series: PlayoffSeries["series"],
	season: number = g.get("season"),
	augmentTeamIn?: Awaited<ReturnType<typeof getAugmentTeam>>,
) => {
	const augmentTeam =
		augmentTeamIn ?? (await getAugmentTeam(season, isCollegeSeries(series)));

	return series.map((round) =>
		round.map(({ away, home, ...matchup }) => {
			return {
				...matchup,
				home: augmentTeam(home),
				away: away ? augmentTeam(away) : undefined,
			};
		}),
	);
};

// Like augmentSeries, but for play-in tournaments
export const augmentPlayIns = async (
	playIns: PlayInTournament[],
	season: number = g.get("season"),
) => {
	const augmentTeam = await getAugmentTeam(season);

	const augmentMatchup = ({
		away,
		home,
		...matchup
	}: PlayInTournament[number]) => {
		return {
			...matchup,
			home: augmentTeam(home),
			away: augmentTeam(away),
		};
	};

	type MatchupAugmented = ReturnType<typeof augmentMatchup>;

	return playIns.map(
		([matchup0, matchup1, matchup2]):
			| [MatchupAugmented, MatchupAugmented]
			| [MatchupAugmented, MatchupAugmented, MatchupAugmented] => {
			if (matchup2 === undefined) {
				return [augmentMatchup(matchup0), augmentMatchup(matchup1)];
			}

			return [
				augmentMatchup(matchup0),
				augmentMatchup(matchup1),
				augmentMatchup(matchup2),
			];
		},
	);
};
