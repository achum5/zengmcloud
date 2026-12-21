import {
	DEFAULT_TEAM_COLORS,
	PLAYER,
	SALARY_CAP_SCALE_LEGACY,
} from "../../common/constants.ts";
import { helpers as commonHelpers } from "../../common/helpers.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { leagueUrl, overtimeCounter, sigmoid } from "./simHelpers.ts";
import type {
	ByConf,
	DraftPick,
	PlayInTournament,
	PlayoffSeries,
	PlayoffSeriesTeam,
	PlayoffSeriesTeamAugmented,
} from "../../common/types.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { schoolPostseasonRecords } from "./schoolPostseasonRecords.ts";
import { leagueWordInProse } from "../../common/leagueWord.ts";
import hasTies from "../core/season/hasTies.ts";
import { roundContract as roundContractRaw } from "../../common/roundContract.ts";
import { timeBetweenGames } from "../../common/timeBetweenGames.ts";

// (college: the college level's tournaments. Its schools' rows, and a
// school's row counts its postseason games, so its regular season is the
// season's less those.)
// (Pages only: a game still being played live isn't in a record yet -
// liveGameShown.ts.)
const getAugmentTeam = async (season: number, college: boolean = false) => {
	const { getLiveShown } = await import("./liveGameShown.ts");
	const liveShown =
		season === g.get("season") ? await getLiveShown() : undefined;
	const teamSeasons = (
		await idb.merged.teamSeasons.getAll(
			college ? { collegeSeason: season } : { season },
		)
	).map((ts) => (liveShown ? liveShown.teamSeason(ts) : ts));
	const postseason = college
		? await schoolPostseasonRecords(season)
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
const augmentSeries = async (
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
const augmentPlayIns = async (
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

const calcWinp = ({
	lost,
	otl,
	tied,
	won,
}: {
	lost: number;
	otl?: number;
	tied?: number;
	won: number;
}) => {
	const actualOtl = typeof otl !== "number" || Number.isNaN(otl) ? 0 : otl;
	const actualLost = lost + actualOtl;

	// Some old leagues had NaN for tied...
	if (typeof tied !== "number" || Number.isNaN(tied)) {
		if (won + actualLost > 0) {
			return won / (won + actualLost);
		}

		return 0;
	}

	if (won + actualLost + tied > 0) {
		return (won + 0.5 * tied) / (won + actualLost + tied);
	}

	return 0;
};

// Used to fix links in the event log, which will be wrong if a league is exported and then imported. Would be better to do this on import!
const correctLinkLid = (lid: number, text: string) => {
	return text.replace(/\/l\/\d+\//g, `/l/${lid}/`);
};

const defaultTicketPrice = (
	popRank: number = g.get("numActiveTeams"),
	salaryCap: number = g.get("salaryCap"),
) => {
	return helpers.localeParseFloat(
		(
			1 +
			(salaryCap / SALARY_CAP_SCALE_LEGACY) * 36 +
			(25 *
				(salaryCap / SALARY_CAP_SCALE_LEGACY) *
				(g.get("numActiveTeams") - popRank)) /
				(g.get("numActiveTeams") - 1)
		).toFixed(2),
	);
};

// Calculate the number of games that team is behind team0
type teamWonLost = {
	lost: number;
	won: number;
};
const gb = (team0: teamWonLost, team: teamWonLost) => {
	return (team0.won - team0.lost - (team.won - team.lost)) / 2;
};

/**
 * Get the team abbreviation for a team ID.
 *
 * For instance, team ID 0 is Atlanta, which has an abbreviation of ATL.
 *
 * @memberOf util.helpers
 * @param {number|string} tid Integer team ID.
 * @return {string} Abbreviation
 */
const getAbbrev = (tid: number | string): string => {
	if (typeof tid === "string") {
		tid = Number.parseInt(tid);
	}

	if (tid === PLAYER.FREE_AGENT) {
		return "FA";
	}

	if (tid === PLAYER.UNDRAFTED) {
		return "DP";
	}

	if (tid === PLAYER.DOES_NOT_EXIST) {
		return "DNE";
	}

	if (tid === PLAYER.TOT) {
		return "TOT";
	}

	if (tid < 0 || Number.isNaN(tid)) {
		// Weird or retired
		return "";
	}

	// A school, on the college level (its stats rows' tid).
	if (isSchoolTid(tid)) {
		return g.get("schoolInfoCache")?.[sidOfTid(tid)]?.abbrev ?? "";
	}

	if (tid >= g.get("teamInfoCache").length) {
		tid = g.get("userTid");
	}

	return g.get("teamInfoCache")[tid]!.abbrev;
};

// Number of wins needed to win a matchup in a playoff round. Round -1 is the play-in tournament, which is single games.
const numGamesToWinRound = (
	round: number,
	season: number | "current" = "current",
) => {
	if (round === -1) {
		return 1;
	}

	const numGamesPlayoffSeries = g.get("numGamesPlayoffSeries", season)[round];
	if (
		numGamesPlayoffSeries === undefined ||
		Number.isNaN(numGamesPlayoffSeries)
	) {
		return 4;
	}

	return Math.ceil(numGamesPlayoffSeries / 2);
};

const pickDesc = async (dp: DraftPick, short?: "short") => {
	const season =
		dp.season === "fantasy"
			? "Fantasy draft"
			: dp.season === "expansion"
				? "Expansion draft"
				: dp.season;

	const extras: string[] = [];

	if (dp.pick > 0) {
		extras.push(
			commonHelpers.ordinal((dp.round - 1) * g.get("numActiveTeams") + dp.pick),
		);
	}

	if (dp.tid !== dp.originalTid) {
		const abbrev = g.get("teamInfoCache")[dp.originalTid]?.abbrev;
		if (abbrev) {
			extras.push(
				`from <a href="${leagueUrl([
					"roster",
					`${abbrev}_${dp.originalTid}`,
				])}">${abbrev}</a>`,
			);
		}
	}

	// Show record for traded pick, Cause in the trade UI there's no other way to see how good the team is.
	if (
		typeof dp.season === "number" &&
		dp.tid !== dp.originalTid &&
		dp.pick === 0
	) {
		const currentSeason = g.get("season");
		let teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[dp.originalTid, currentSeason],
		);
		const gp = teamSeason ? helpers.getTeamSeasonGp(teamSeason) : 0;
		if (gp === 0) {
			teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsByTidSeason",
				[dp.originalTid, currentSeason - 1],
			);
		}
		if (teamSeason && helpers.getTeamSeasonGp(teamSeason) > 0) {
			const record = commonHelpers.formatRecord(teamSeason);
			extras.push(record);
		}
	}

	let desc = `${season} ${commonHelpers.ordinal(dp.round)}`;
	if (extras.length === 0 || !short) {
		desc += " round pick";
	} else if (extras.length === 1) {
		desc += " round";
	}
	if (extras.length > 0) {
		desc += ` (${extras.join(", ")})`;
	}

	return desc;
};

/**
 * Delete all the things from the global variable g that are not stored in league databases.
 *
 * This is used to clear out values from other leagues, to ensure that the appropriate values are updated in the database when calling league.setGameAttributes.
 *
 * @memberOf util.helpers
 */
const resetG = () => {
	for (const key of commonHelpers.keys(g)) {
		if (key !== "lid" && typeof g[key] !== "function") {
			delete g[key];
		}
	}
};

const roundContract = (amount: number) => {
	const minContract = Object.hasOwn(g, "minContract")
		? g.get("minContract")
		: defaultGameAttributes.minContract;

	return roundContractRaw(amount, minContract);
};

const effectiveGameLength = () => {
	let gameLength = g.get("numPeriods") * g.get("quarterLength");
	if (__SPORT === "basketball" && g.get("elam") && !g.get("elamOvertime")) {
		gameLength -= g.get("elamMinutes");

		// Assume 2.3 pts per minute
		gameLength += g.get("elamPoints") / 2.3;
	}

	return gameLength;
};

const quarterLengthFactor = () => {
	// sqrt is to account for fatigue in short/long games. Also https://news.ycombinator.com/item?id=11032596
	return Math.sqrt(
		effectiveGameLength() /
			(defaultGameAttributes.numPeriods * defaultGameAttributes.quarterLength),
	);
};

const gameAndSeasonLengthScaleFactor = () => {
	return (
		(quarterLengthFactor() * g.get("numGames")) /
		defaultGameAttributes.numGames[0].value
	);
};

const daysLeft = (freeAgents: boolean, days?: number) => {
	const actualDays = days ?? g.get("daysLeft");

	let dayWeek;
	if (freeAgents) {
		dayWeek = helpers.plural("day", actualDays);
	} else {
		dayWeek = timeBetweenGames(actualDays);
	}
	return `${actualDays} ${dayWeek} left`;
};

const getTeamSeasonGp = (teamSeason: {
	won: number;
	lost: number;
	tied: number;
	otl: number;
}) => {
	return teamSeason.won + teamSeason.lost + teamSeason.tied + teamSeason.otl;
};

// Strips BBCode from strings like:
// [url=https://imgbb.com/][img]https://i.ibb.co/HTGQNH5P/RIO.png[/img][/url]
// [img]https://i.ibb.co/HTGQNH5P/RIO.png[/img]
const stripBbcode = (imgURL: string) => {
	if (!imgURL.trim().startsWith("[")) {
		return imgURL;
	}

	const matches = imgURL.match(/\[img[^\]]*](.*?)\[\/img]/i);
	if (matches?.[1] !== undefined) {
		return matches[1];
	}
	return imgURL;
};

const formatCurrency = (
	amount: number,
	initialUnits?: "M" | "",
	precision?: number,
): string => {
	return commonHelpers.formatCurrencyBase(
		g.get("currencyFormat"),
		amount,
		initialUnits,
		precision,
	);
};

// The national tournament's rounds, from the end: the title game, the
// national semifinals, the regional finals and semifinals, then the opening
// rounds. The game's own plain words (not the NCAA's trademarked ones): a
// School Info file's names go first (collegeRoundInProse).
export const COLLEGE_ROUNDS_FROM_END = [
	"national championship",
	"national semifinals",
	"regional finals",
	"regional semifinals",
	"second round",
	"first round",
];

// The national tournament's round `fromLast` from its end (0 the title
// game), as the School Info file names it ("Sweet 16", its tourneyNames'
// rounds, common/collegeTourneyNames.ts), if it does.
const collegeRoundInFile = (fromLast: number): string | undefined =>
	(Object.hasOwn(g, "collegeTourneyNames")
		? g.get("collegeTourneyNames")
		: undefined
	)?.rounds?.national?.[fromLast] || undefined;

// That round as the pages say it: the file's name, else the game's own.
export const collegeRoundInProse = (fromLast: number): string | undefined =>
	collegeRoundInFile(fromLast) ?? COLLEGE_ROUNDS_FROM_END[fromLast];

// The national tournament as the pages say it: the file's name ("NCAA
// Tournament"), else the game's own, a plain "national tournament".
const collegeTourneyInProse = () => {
	const name = Object.hasOwn(g, "collegeTourneyName")
		? g.get("collegeTourneyName")
		: undefined;
	return !name || name === defaultGameAttributes.collegeTourneyName
		? "national tournament"
		: name;
};

const playoffRoundName = (
	...args: Parameters<typeof commonHelpers.playoffRoundName>
) => {
	const [currentRound, numPlayoffRounds] = args;
	if (Object.hasOwn(g, "college") && g.get("college") && currentRound >= 0) {
		const name = collegeRoundInProse(numPlayoffRounds - 1 - currentRound);
		if (name) {
			return name;
		}
	}
	return commonHelpers.playoffRoundName(...args);
};

const roundsWonText = ({
	playoffRoundsWon,
	numPlayoffRounds,
	playoffsByConf,
	showMissedPlayoffs,
	college = Object.hasOwn(g, "college") && g.get("college"),
}: {
	playoffRoundsWon: number;
	numPlayoffRounds: number;
	playoffsByConf: ByConf;
	showMissedPlayoffs?: boolean;
	// The national tournament's words: a college league's, or a school's
	// season on the college level.
	college?: boolean;
}) => {
	if (playoffRoundsWon >= 0) {
		if (playoffRoundsWon === numPlayoffRounds) {
			return college
				? "national champions"
				: `${leagueWordInProse(
						(key) => (Object.hasOwn(g, key) ? g.get(key) : undefined),
						false,
					)} champs`;
		}
		if (college) {
			// "made Sweet 16" with a School Info file's names, "made regional
			// semifinals" with the game's own.
			if (playoffRoundsWon === numPlayoffRounds - 1) {
				return `made ${collegeRoundInFile(0) ?? "title game"}`;
			}
			return playoffRoundsWon === 0
				? `made ${collegeTourneyInProse()}`
				: `made ${collegeRoundInProse(numPlayoffRounds - 1 - playoffRoundsWon) ?? commonHelpers.playoffRoundName(playoffRoundsWon, numPlayoffRounds, playoffsByConf)}`;
		}

		const roundName = commonHelpers.playoffRoundName(
			playoffRoundsWon,
			numPlayoffRounds,
			playoffsByConf,
		);

		// Put this above "made playoffs" to handle the 2 team playoff case
		if (playoffRoundsWon === numPlayoffRounds - 1) {
			if (playoffsByConf === 2) {
				return "conference champs";
			}

			return `made ${roundName}`;
		}

		if (playoffRoundsWon === 0) {
			// Put this early so as to not glorify just making the playoffs with some fancier text
			return "made playoffs";
		}

		const confChampionshipRound =
			playoffsByConf === false
				? undefined
				: numPlayoffRounds - Math.log2(playoffsByConf);

		if (
			confChampionshipRound !== undefined &&
			playoffRoundsWon === confChampionshipRound
		) {
			return "conference champs";
		}

		return `made ${roundName}`;
	}

	return showMissedPlayoffs
		? college
			? `missed ${collegeTourneyInProse()}`
			: "missed playoffs"
		: "";
};

const helpers = {
	...commonHelpers,
	augmentPlayIns,
	getAugmentTeam,
	playoffRoundName,
	augmentSeries,
	calcWinp,
	correctLinkLid,
	defaultTicketPrice,
	effectiveGameLength,
	formatCurrency,
	gb,
	getAbbrev,
	getTeamSeasonGp,
	leagueUrl,
	numGamesToWinRound,
	overtimeCounter,
	pickDesc,
	quarterLengthFactor,
	resetG,
	roundContract,
	sigmoid,
	daysLeft,
	gameAndSeasonLengthScaleFactor,
	stripBbcode,
	roundsWonText,
};

export default helpers;
