import { faBoardShown } from "../core/sync/index.ts";
import {
	coarseRules,
	collegeSchoolLink,
	onProSide,
} from "../util/proCollege.ts";
import { WEEKS_PER_ROUND } from "../core/collegeLevel/portal.ts";
import { recruitingBoard } from "../core/collegeLevel/recruitingBoard.ts";
import {
	amateurUniform,
	lastSchoolRow,
	prospectUniform,
} from "../../common/prospectColors.ts";
import {
	PLAYER,
	PLAYER_STATS_TABLES,
	RATINGS,
	getPlayerStatsTableStats,
	PLAYER_SUMMARY,
	DEFAULT_JERSEY,
	PHASE,
} from "../../common/constants.ts";
import { draft, player, season as seasonCore } from "../core/index.ts";
import { seasonDays } from "../core/player/dailyProgsLeague.ts";
import { idb } from "../db/index.ts";
import { TRADING_CARDS_SHOWN } from "../../common/tradingCardsShown.ts";
import coarsenInjuryDrops, {
	type ShownInjuryDrop,
} from "../core/player/coarsenInjuryDrops.ts";
import { feedAbout } from "../util/socialFeed.ts";
import {
	coarsenRating,
	coarseRowFacts,
	exemptFromCoarseRatings,
	proRatingsFrom,
	revealedThrough,
	seasonShownCoarse,
} from "../../common/coarsenRating.ts";
import { g, helpers } from "../util/index.ts";
import type {
	MenuItemHeader,
	MenuItemLink,
	Player,
	PlayerAwardBuiltIn,
	PlayerStatAttr,
	PlayerAwardSimple,
	RatingsHistory,
} from "../../common/types.ts";
import {
	asScoutedBy,
	collegeClassLabel,
	collegeStatsRows,
	type StatsLevel,
	schoolTid,
	sidOfTid,
	isCollegeEvent,
	isCollegeTid,
	isSchoolTid,
} from "../../common/college.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { defineView, keepType } from "../util/defineView.ts";
import { last, orderBy } from "../../common/utils.ts";
import { formatEventText } from "../util/formatEventText.ts";
import { upgradeFace } from "../util/face.ts";
import { choice } from "../../common/random.ts";
import { getTeamColors } from "../util/getTeamColors.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import { shownTradableOn, waitingToBeTraded } from "../core/game/tradableOn.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { timeBetweenGames } from "../../common/timeBetweenGames.ts";
import { pressTidsOf } from "../util/pressConference.ts";
import { processPlayersHallOfFame } from "../util/processPlayersHallOfFame.ts";
import { getNoteTeammates } from "../util/getNoteTeammates.ts";
import {
	loadContractValueContexts,
	valueForPlayer,
} from "../util/contractValues.ts";
import type { ContractValueBreakdown } from "../../common/contractValue.ts";
import { getGroupPrefix } from "../core/awards/prefixes.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { getPlayerPantheon } from "../util/pantheonPlayer.ts";
import type { LeagueUrlParts } from "../../ui/router/types.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	comingDraftClass,
	lastPickNow,
	PROJECTED_IN,
} from "../core/collegeLevel/draftClass.ts";
import { rosterStayOdds } from "../core/collegeLevel/stay.ts";

export const processInputs = (
	params: RouteParams<"player"> | RouteParams<"relatives">,
) => {
	// (His page on one side: /college his college career, /pro his pro one.
	// Neither: the page's own side - see LevelSwitch.tsx pageSide.)
	const level =
		"level" in params && (params.level === "college" || params.level === "pro")
			? params.level
			: undefined;
	// (Opened from the Pantheon, today's or a past season's.)
	const pantheonSeason =
		"pantheon" in params && params.pantheon !== undefined
			? Number.parseInt(params.pantheon)
			: undefined;
	const pantheon =
		pantheonSeason === undefined
			? undefined
			: Number.isNaN(pantheonSeason)
				? ("current" as const)
				: pantheonSeason;
	return {
		pid: params.pid !== undefined ? Number.parseInt(params.pid) : undefined,
		level: pantheon === undefined ? level : ("pro" as const),
		pantheon,
	};
};

export const getPlayerProfileStats = () => {
	const stats = new Set<PlayerStatAttr>();
	for (const info of Object.values(PLAYER_STATS_TABLES)) {
		for (const stat of getPlayerStatsTableStats(info.stats)) {
			stats.add(stat);
		}
	}

	return Array.from(stats);
};

export type PlayerAwardBuiltInWithPrefix = PlayerAwardBuiltIn & {
	groupPrefix?: string;
};

// An injury as the player page shows it. Where the ratings are coarse, the
// ovr/pot drop is how far the tens digit fell rather than the exact loss.
type ShownInjury = Omit<Player["injuries"][number], "ovrDrop" | "potDrop"> & {
	ovrDrop?: ShownInjuryDrop;
	potDrop?: ShownInjuryDrop;
};

const shownInjuries = (p: Player): ShownInjury[] => {
	const rules = coarseRules();
	const coarse =
		g.get("hideRatingsOnesDigit") && !exemptFromCoarseRatings(p.tid, rules);
	if (!coarse) {
		return p.injuries;
	}

	// (Each season as his ratings table shows it.)
	const facts = coarseRowFacts(p, rules);
	return p.injuries.map((injury, i) => ({
		...injury,
		...coarsenInjuryDrops(p, i, {
			fuzz: true,
			isExactSeason: (season) => !seasonShownCoarse(true, facts, season, rules),
		}),
	}));
};

// A season's ratings day by day (player.format's "daily") placed on the
// season's days for the ratings table's periods (ratingsLog.ts
// historyPeriods): the season under way through its last day played, on its
// calendar or league days, and on league days the playoff rounds' names.
const placeRatingsHistories = async (
	rows: { season: number; daily?: RatingsHistory }[],
) => {
	const histories = rows.filter((row) => row.daily !== undefined);
	if (histories.length === 0) {
		return;
	}
	const current = g.get("season");
	const days = histories.some((row) => row.season === current)
		? await seasonDays()
		: undefined;
	for (const { season, daily } of histories) {
		const history = daily!;
		if (season === current && days) {
			if (history.start === undefined && history.regular === undefined) {
				if (days.start !== undefined) {
					history.start = days.start;
				} else if (days.regular !== undefined) {
					history.regular = days.regular;
				}
			}
			history.through = history.end ?? days.counted;
		} else {
			history.through = history.end ?? history.days.at(-1)?.day;
		}
		if (
			history.start === undefined &&
			history.days.some((day) => day.round !== undefined)
		) {
			const numRounds = g.get("numGamesPlayoffSeries", season).length;
			const byConf = await seasonCore.getPlayoffsByConf(season);
			history.roundNames = Array.from({ length: numRounds }, (_, round) =>
				helpers.upperCaseFirstLetter(
					helpers.playoffRoundName(round, numRounds, byConf),
				),
			);
		}
	}
};

// When a player on a team who can't be traded yet can be: his night on the
// NBA calendar ("Dec 15"), else the wait left.
const tradableWhen = (p: Player) => {
	if (!waitingToBeTraded(p) || p.tid < 0) {
		return undefined;
	}
	const on = shownTradableOn(p);
	if (on !== undefined) {
		return formatGameDate(on, "monthDay");
	}
	if (p.daysUntilTradable !== undefined) {
		return `in ${p.daysUntilTradable} ${p.daysUntilTradable === 1 ? "day" : "days"}`;
	}
	return `in ${p.gamesUntilTradable} ${timeBetweenGames(p.gamesUntilTradable)}`;
};

export const getPlayer = async <
	SeasonRange extends [number, number] | undefined = undefined,
>(
	pRaw: Player,
	seasonRange?: SeasonRange,
	// Restrict the aggregated careerStats to a single team (for per-team career
	// totals). Filters the stat rows exactly like the rest of player.formatAll does.
	tid?: number,
	// Restrict to an arbitrary set of seasons (for a selected-rows subtotal).
	seasons?: number[],
	// Which of his careers: his pro rows, or his college lines (the rows
	// with a school's tid) - one league or the other, the same page.
	level: StatsLevel = "pro",
) => {
	const stats = getPlayerProfileStats();

	// A game still being played live on somebody's screen isn't in his line,
	// highs or injuries yet.
	const liveShown = await getLiveShown();

	const p = await player.format(pRaw, {
		attrs: [
			"pid",
			"name",
			"tid",
			"abbrev",
			"age",
			"ageAtDeath",
			"hgt",
			"weight",
			"born",
			"diedYear",
			"contract",
			"draft",
			"draftAbbrev",
			"face",
			"appearances",
			"injury",
			"injuries",
			"salaries",
			"salariesTotal",
			"awards",
			"imgURL",
			"faceSourceURL",
			"watch",
			"college",
			"collegeYear0",
			"collegeStars",
			"collegeRecruitYear0",
			"relatives",
			"untradable",
			"jerseyNumber",
			"experience",
			"note",
			"srID",
		],
		ratings: [
			"season",
			"abbrev",
			"tid",
			"age",
			"ovr",
			"pot",
			...RATINGS,
			"skills",
			"pos",
			"injuryIndex",
			"godMode",
			"daily",
		],
		stats: ["season", "tid", "abbrev", "age", "jerseyNumber", ...stats],
		seasonType: ["regularSeason", "playoffs", "combined"],
		showRookies: true,
		fuzz: true,
		mergeStats: "totAndTeams",
		seasonRange,
		seasons,
		tid,
		liveShown,
		level,
	});

	if (!p) {
		return;
	}

	await placeRatingsHistories(p.ratings);

	return {
		...p,

		// Where his pro ratings rows start, if he went to a school: coarse
		// ratings can cover one level only.
		proRatingsFrom: proRatingsFrom(pRaw),

		// The seasons of his this device was shown exact while he was on its own
		// team, which stay exact.
		revealedThrough: revealedThrough(pRaw, coarseRules()),

		// Filter out rows with no games played
		stats: p.stats.filter((row) => (row.gp ?? 0) > 0),

		injuries: shownInjuries(liveShown ? liveShown.player(pRaw) : pRaw),

		// When he can be traded, if he can't yet: "Dec 15", or the wait left.
		tradableWhen: tradableWhen(pRaw),

		// Handle prefixing awards
		awards: p.awards.map(
			(award): PlayerAwardSimple | PlayerAwardBuiltInWithPrefix => {
				if (award.type === undefined && award.group) {
					const { group, ...awardWithoutGroup } = award;
					return {
						...awardWithoutGroup,
						groupPrefix: getGroupPrefix(award, award.season),
					};
				}

				return award;
			},
		),
	};
};

type JerseyNumberInfo = {
	number: string;
	start: number;
	end: number;
	t?: {
		tid: number;
		colors: [string, string, string];
		jersey?: string;
		name: string;
		region: string;
	};
	retiredIndex: number;
	// The team retires it when he retires.
	preRetired: boolean;
};

// The numbers he wore, team by team, from his stats rows (his pro rows, or
// on the college level his college lines).
const jerseyNumberInfosOf = async (
	stats: {
		gp?: number;
		jerseyNumber?: string;
		season: number;
		tid: number;
	}[],
	pid: number,
	teams: Awaited<ReturnType<typeof idb.cache.teams.getAll>>,
) => {
	const jerseyNumberInfos: JerseyNumberInfo[] = [];
	let prevKey: string = "";
	for (const ps of stats) {
		const jerseyNumber = ps.jerseyNumber;
		if (jerseyNumber === undefined || ps.gp === 0 || ps.tid === PLAYER.TOT) {
			continue;
		}

		const ts = await getTeamInfoBySeason(ps.tid, ps.season);
		let t;
		if (ts && ts.colors && ts.name !== undefined && ts.region !== undefined) {
			t = {
				tid: ps.tid,
				colors: ts.colors,
				jersey: ts.jersey,
				name: ts.name,
				region: ts.region,
			};
		}

		// Don't include jersey in key, because it's not visible in the jersey number display
		const key = JSON.stringify([
			jerseyNumber,
			t?.tid,
			t?.colors?.map((x) => x.toUpperCase()),
			t?.name,
			t?.region,
		]);

		if (key === prevKey) {
			const prev = jerseyNumberInfos.at(-1)!;
			prev.end = ps.season;
		} else {
			// (A school's row isn't among the pro teams.)
			const t2 = isSchoolTid(ps.tid)
				? await idb.cache.teams.get(ps.tid)
				: teams[ps.tid];
			const retiredIndex =
				t2?.retiredJerseyNumbers?.findIndex(
					(info) => info.pid === pid && info.number === jerseyNumber,
				) ?? -1;

			jerseyNumberInfos.push({
				number: jerseyNumber,
				start: ps.season,
				end: ps.season,
				t,
				retiredIndex,
				preRetired:
					t2?.preRetiredJerseyNumbers?.some(
						(row) => row.pid === pid && row.number === jerseyNumber,
					) ?? false,
			});
		}

		prevKey = key;
	}

	return jerseyNumberInfos;
};

export const getCommon = async (
	pid: number | undefined,
	season: number | undefined,
	view: "player" | "player_game_log",
	// His pro career, or his college one (the college side's game log).
	level: StatsLevel = "pro",
) => {
	if (pid === undefined) {
		// https://stackoverflow.com/a/59923262/786644
		const returnValue = {
			type: "error" as const,
			errorMessage: "Player not found.",
		};
		return returnValue;
	}

	const pRaw = await idb.merged.players.get(pid);

	if (!pRaw) {
		// https://stackoverflow.com/a/59923262/786644
		const returnValue = {
			type: "error" as const,
			errorMessage: "Player not found.",
		};
		return returnValue;
	}

	await upgradeFace(pRaw);

	const pWithoutMood = await getPlayer(
		pRaw,
		undefined,
		undefined,
		undefined,
		level,
	);

	if (!pWithoutMood) {
		// https://stackoverflow.com/a/59923262/786644
		const returnValue = {
			type: "error" as const,
			errorMessage: "Player not found.",
		};
		return returnValue;
	}

	const p = {
		...pWithoutMood,
		mood:
			pWithoutMood.tid !== PLAYER.RETIRED
				? await player.moodInfos(pRaw)
				: undefined,
	};

	// Account for extra free agent demands
	if (p.mood && p.tid === PLAYER.FREE_AGENT) {
		p.contract.amount = p.mood.user.contractAmount / 1000;
	}

	const willingToSign = !!(p.mood && p.mood.user && p.mood.user.willing);

	const draftStatus = await draft.getUserDraftStatus(pRaw);

	const canChangeProgs = player.canChangeProgs(pRaw);

	const retired = p.tid === PLAYER.RETIRED;

	let teamName = "";
	if (p.tid >= 0 && !isSchoolTid(p.tid)) {
		teamName = `${g.get("teamInfoCache")[p.tid]?.region} ${
			g.get("teamInfoCache")[p.tid]?.name
		}`;
	} else if (p.tid === PLAYER.FREE_AGENT) {
		teamName = "Free Agent";
	} else if (
		p.tid === PLAYER.UNDRAFTED ||
		p.tid === PLAYER.UNDRAFTED_FANTASY_TEMP
	) {
		teamName = "Draft Prospect";
	} else if (p.tid === PLAYER.RETIRED) {
		teamName = "Retired";
	}

	const teams = await idb.cache.teams.getAll();

	const jerseyNumberInfos = await jerseyNumberInfosOf(p.stats, pid, teams);

	// WHAT UNIFORM HE WORE THAT YEAR.
	//
	// The appearance gallery stacks a headshot for every season of a career, and
	// dressing all of them in today's jersey makes a four-team journeyman look
	// like a one-team lifer. The colors come from the team AS IT WAS, not as it
	// is: a franchise that has since rebranded or relocated is the wrong picture
	// of 2011, and teamSeasons remembers what it actually looked like.
	//
	// One uniform per season, picked by games played, so a midseason trade shows
	// the jersey he spent the year in rather than whichever stats row happened
	// to sort last. Playoff rows are skipped because they duplicate the team
	// with a smaller sample.
	const appearanceTeams: Record<
		number,
		{
			abbrev: string;
			colors: [string, string, string];
			imgURL?: string;
			imgURLSmall?: string;
			jersey?: string;
			name: string;
			region: string;
			jerseyNumber?: string;
			college?: boolean;
			tid?: number;
		}
	> = {};
	{
		const gpBySeason: Record<number, number> = {};
		for (const ps of p.stats) {
			// The typeof checks matter: player.formatAll rows can carry tid as
			// undefined, and undefined < 0 is false - an undefined smuggled into
			// getTeamInfoBySeason becomes an invalid IndexedDB key, and that
			// DataError killed the entire player page.
			if (
				ps.playoffs ||
				typeof ps.tid !== "number" ||
				ps.tid < 0 ||
				typeof ps.season !== "number"
			) {
				continue;
			}
			const gp = ps.gp ?? 0;
			// Ties go to the later row, which for a deadline trade is the team
			// he finished the season with.
			if (gpBySeason[ps.season] !== undefined && gp < gpBySeason[ps.season]!) {
				continue;
			}
			const ts = await getTeamInfoBySeason(ps.tid, ps.season);
			if (!ts) {
				continue;
			}
			gpBySeason[ps.season] = gp;
			appearanceTeams[ps.season] = {
				abbrev: ts.abbrev,
				colors: ts.colors,
				imgURL: ts.imgURL,
				imgURLSmall: ts.imgURLSmall,
				jersey: ts.jersey,
				name: ts.name,
				region: ts.region,
				jerseyNumber: ps.jerseyNumber,
				college: isSchoolTid(ps.tid) || undefined,
				tid: ps.tid,
			};
		}

		// A stats row only exists once the regular season starts, so between the
		// draft and opening night a player has a ratings row for the new season
		// and nothing else - and the gallery would show his newest season as
		// "No team". The ratings rows carry a tid too, so they fill the gap.
		//
		// A ratings row's tid is DERIVED - player.formatAll works it out from that
		// season's stats rows, so for exactly the seasons this loop exists for
		// (no stats yet) it is often undefined, and for a draft prospect it is
		// undefined or negative. Both are genuinely "no team" and stay empty;
		// only a real tid is a key worth looking up.
		for (const pr of p.ratings) {
			if (
				appearanceTeams[pr.season] !== undefined ||
				typeof pr.tid !== "number" ||
				pr.tid < 0
			) {
				continue;
			}
			const ts = await getTeamInfoBySeason(pr.tid, pr.season);
			if (!ts) {
				continue;
			}
			appearanceTeams[pr.season] = {
				abbrev: ts.abbrev,
				colors: ts.colors,
				imgURL: ts.imgURL,
				imgURLSmall: ts.imgURLSmall,
				jersey: ts.jersey,
				name: ts.name,
				region: ts.region,
				jerseyNumber:
					pr.season === g.get("season") ? p.jerseyNumber : undefined,
				college: isSchoolTid(pr.tid) || undefined,
				tid: pr.tid,
			};
		}
	}

	let teamColors;
	let teamJersey;
	// The season those are the team's look in, if not today (its jersey
	// pictures then on his face - see PortraitSeason).
	let teamLookSeason: number | undefined;
	// The team (or school) that look is, for its jersey picture on his face
	// (see MyFace).
	let teamLookTid: number | undefined;
	let bestPos;
	if (p.tid === PLAYER.RETIRED) {
		const info = processPlayersHallOfFame([p])[0]!;
		const legacyTid = info.legacyTid;
		bestPos = info.bestPos;

		// Randomly pick a season that he played on this team, and use that for colors
		const teamJerseyNumberInfos = jerseyNumberInfos.filter(
			(info) => info.t && info.t.tid === legacyTid,
		);
		if (teamJerseyNumberInfos.length > 0) {
			const info = choice(teamJerseyNumberInfos);
			const look = await getTeamInfoBySeason(legacyTid, info.end);
			if (look) {
				teamColors = look.colors;
				teamJersey = look.jersey;
				teamLookSeason = info.end;
				teamLookTid = legacyTid;
			}
		}
	} else {
		bestPos = last(p.ratings).pos;
	}
	// A draft prospect wears his last school's uniform, else his college's
	// colors, or his country's.
	const uniform = prospectUniform(p);
	if (uniform) {
		// (His raw rows: the page's own leave college seasons out on the pro side.)
		const schoolRow = lastSchoolRow(pRaw.stats);
		const school = schoolRow
			? await getTeamInfoBySeason(schoolRow.tid, schoolRow.season)
			: undefined;
		if (schoolRow && school) {
			teamColors = school.colors;
			teamJersey = school.jersey;
			teamLookSeason =
				schoolRow.season < g.get("season") ? schoolRow.season : undefined;
			teamLookTid = schoolRow.tid;
		} else {
			teamColors = uniform.colors;
			teamJersey = uniform.jersey;
			teamLookSeason = undefined;
			teamLookTid = undefined;
		}
	}
	if (teamColors === undefined) {
		teamColors = await getTeamColors(p.tid);
		if (p.tid >= 0) {
			teamLookTid = p.tid;
		}
	}
	if (teamJersey === undefined) {
		teamJersey = (await idb.cache.teams.get(p.tid))?.jersey ?? DEFAULT_JERSEY;
	}

	// Quick links to other players...
	let customMenu: MenuItemHeader | undefined;
	let customMenuInfo:
		| {
				title: string;
				players: Player[];
		  }
		| undefined;
	if (p.tid >= 0) {
		// ...on same team

		customMenuInfo = {
			title: "Roster",
			players: await idb.cache.players.indexGetAll("playersByTid", p.tid),
		};
	} else if (p.tid === PLAYER.FREE_AGENT) {
		// ...also free agents

		customMenuInfo = {
			title: "Free Agents",
			players: await idb.cache.players.indexGetAll("playersByTid", p.tid),
		};
	} else if (p.tid === PLAYER.UNDRAFTED) {
		// ...in same draft class

		customMenuInfo = {
			title: "Draft Class",
			players: (
				await idb.cache.players.indexGetAll("playersByTid", p.tid)
			).filter((p2) => p2.draft.year === p.draft.year),
		};
	}

	if (customMenuInfo) {
		const liveShown = await getLiveShown();
		const children: MenuItemLink[] = orderBy(
			customMenuInfo.players,
			"value",
			"desc",
		).map((p2) => {
			// (A transfer in the portal as your school has scouted him, as on
			// his page.)
			const ratings = last(
				asScoutedBy(liveShown ? liveShown.player(p2) : p2, g.get("userSid"))
					.ratings,
			);

			const age = g.get("season") - p2.born.year;

			let description = `${age}yo`;

			if (!g.get("challengeNoRatings")) {
				// Assembled here rather than through player.formatAll, so the coarse
				// rounding has to be applied by hand or this dropdown quietly shows
				// exact ratings in a league that hides them.
				const rules = coarseRules();
				const coarse = seasonShownCoarse(
					!!g.get("hideRatingsOnesDigit"),
					coarseRowFacts(p2, rules),
					ratings.season,
					rules,
				);
				const show = (value: number) => {
					const fuzzed = player.fuzzRating(value, ratings.fuzz);
					return coarse ? coarsenRating(fuzzed) : fuzzed;
				};

				description += `, ${show(ratings.ovr)}/${show(ratings.pot)}`;
			}

			const path: LeagueUrlParts =
				view === "player_game_log"
					? level === "college"
						? ["player_game_log", p2.pid, season ?? g.get("season"), "college"]
						: ["player_game_log", p2.pid, season]
					: ["player", p2.pid];

			return {
				type: "link",
				league: true,
				path,
				text: `${ratings.pos} ${p2.firstName} ${p2.lastName} (${description})`,
			};
		});

		customMenu = {
			type: "header",
			long: customMenuInfo.title,
			short: customMenuInfo.title,
			league: true,
			children,
		};
	}

	const statSummary = Object.values(PLAYER_SUMMARY);

	let statTablesKeys = Object.keys(PLAYER_STATS_TABLES);
	if (__SPORT === "baseball" && (bestPos === "SP" || bestPos === "RP")) {
		// Primarily a pitcher, so show pitching stats first - keep in sync with playerGameLog.ts
		statTablesKeys = statTablesKeys.map((key) => {
			if (key === "pitching") {
				return "batting";
			}

			if (key === "batting") {
				return "pitching";
			}

			return key;
		});
	}
	const statTables = statTablesKeys.map((key) => ({
		key,
		...PLAYER_STATS_TABLES[key]!,
	}));

	let teamURL;
	if (p.tid >= 0) {
		teamURL = helpers.leagueUrl(["roster", `${p.abbrev}_${p.tid}`]);
	} else if (p.tid === PLAYER.FREE_AGENT) {
		teamURL = helpers.leagueUrl(["free_agents"]);
	} else if (
		p.tid === PLAYER.UNDRAFTED ||
		p.tid === PLAYER.UNDRAFTED_FANTASY_TEMP
	) {
		teamURL = helpers.leagueUrl(["draft_scouting"]);
	}

	// Being recruited out of high school on the college level.
	if (isCollegeTid(p.tid) && !pRaw.school && pRaw.recruit) {
		const committed =
			pRaw.recruit.committed === undefined
				? undefined
				: g.get("schoolInfoCache")[pRaw.recruit.committed];
		teamName = committed
			? `High School Recruit, committed to ${committed.region}`
			: "High School Recruit";
		teamURL = helpers.leagueUrl(["free_agents", "college"]);
	}

	// In the transfer portal: in it, as a pro free agent is a Free Agent.
	if (isCollegeTid(p.tid) && pRaw.school && pRaw.recruit?.transfer) {
		const committed =
			pRaw.recruit.committed === undefined
				? undefined
				: g.get("schoolInfoCache")[pRaw.recruit.committed];
		teamName = committed
			? `Transfer Portal, committed to ${committed.region}`
			: "Transfer Portal";
		teamURL = helpers.leagueUrl(["free_agents", "college"]);
	} else if (isCollegeTid(p.tid) && pRaw.school) {
		// In school on the college level: his school, as a pro's team.
		const school = g.get("schoolInfoCache")[pRaw.school.sid];
		if (school) {
			teamName = `${school.region} ${school.name}`;
			teamURL = helpers.leagueUrl([
				"roster",
				`${school.abbrev}_${schoolTid(pRaw.school.sid)}`,
			]);
		}
	}

	if (season !== undefined) {
		// The contract he had then, rather than his current one
		if (season !== g.get("season")) {
			p.contract = player.formatContractInSeason(pRaw, season);
		}

		// Age/experience
		if (p.stats.length > 0) {
			const offset = season - g.get("season");
			p.age = Math.max(0, p.age + offset);
			const offset2 = season - p.stats.at(-1)!.season;
			p.experience = Math.max(0, p.experience + offset2);

			// Jersey number
			const stats = p.stats.findLast(
				(row) => row.season === season && !row.playoffs && row.tid >= 0,
			);
			if (stats) {
				if (stats.jerseyNumber !== undefined) {
					p.jerseyNumber = stats.jerseyNumber;
				}

				const info = await getTeamInfoBySeason(stats.tid, stats.season);
				if (info) {
					teamName = `${info.region} ${info.name}`;
					teamColors = info.colors;
					teamJersey = info.jersey;
					teamLookSeason = season < g.get("season") ? season : undefined;
					teamLookTid = stats.tid;
				}

				teamURL = helpers.leagueUrl([
					"roster",
					`${stats.abbrev}_${stats.tid}`,
					season,
				]);
			}
		}
	}

	let randomDebutsForeverPids;
	if (g.get("randomDebutsForever") !== undefined && p.srID !== undefined) {
		randomDebutsForeverPids = [];
		for await (const { value: p2 } of idb.league
			.transaction("players")
			.store.index("srID")
			.iterate(p.srID)) {
			randomDebutsForeverPids.push(p2.pid);
		}

		// No point showing if there are no other versions
		if (randomDebutsForeverPids.length === 1) {
			randomDebutsForeverPids = undefined;
		}
	}

	// Names the note can link, scoped per season - only computed when there IS a
	// note, so an ordinary player page pays nothing for it.
	const noteTeammates = await getNoteTeammates(pRaw);

	// What each season of this contract actually bought, priced against the
	// league in THAT season - a win cost something different in 2005 than it
	// does now, so every season is calibrated on its own. Only seasons he was
	// paid for and played in produce a number; future years of a deal have no
	// production to price yet, and come back undefined.
	const contractValues = new Map<number, ContractValueBreakdown>();
	if (__SPORT === "basketball") {
		const paidSeasons = (p.salaries ?? []).map((s: any) => s.season);
		const contexts = await loadContractValueContexts(paidSeasons);
		for (const salary of p.salaries ?? []) {
			const context = contexts.get(salary.season);
			if (!context) {
				continue;
			}
			const stats = (p.stats as any[]).findLast(
				(row) => row.season === salary.season && !row.playoffs,
			);
			const value = valueForPlayer(
				{ pid, salary: salary.amount, stats },
				context,
			);
			if (value) {
				contractValues.set(salary.season, value);
			}
		}
	}

	return {
		type: "normal" as const,
		contractValues: [...contractValues],
		bestPos,
		canChangeProgs,
		customMenu,
		amateurUniform: amateurUniform(p),
		appearanceTeams,
		draftStatus,
		jerseyNumberInfos,
		noteTeammates,
		// (As every page has him: a game still being played live isn't in his
		// numbers yet.)
		pRaw: await (async () => {
			const liveShown = await getLiveShown();
			return liveShown ? liveShown.player(pRaw) : pRaw;
		})(),
		pid,
		player: p,
		randomDebutsForeverPids,
		retired,
		statSummary,
		statTables,
		teamColors,
		teamJersey,
		teamLookSeason,
		teamLookTid,
		teamName,
		teamURL,
		willingToSign,
	};
};

// Retired players don't change, so no need to update them except on playerMovement
const keepPrevOutput = {
	retired: keepType<boolean>(),
};

// What a player's page has on the college level that a pro's doesn't: his
// NIL by season (where a pro's Salaries are), the school he's at now (class,
// draft odds) and, once he's left, the school his College line names.
// Undefined if he never went to a school. (His college career itself is
// collegeCareerOf: the pro page's own player, on his college lines.)
export const playerCollege = async (p: Player) => {
	if (!p.school) {
		return undefined;
	}
	const schools = await getSchools();
	const school = schools.get(p.school.sid);
	const collegeRows = collegeStatsRows(p.stats);

	// His NIL by season, as a pro's Salaries: what each season paid, this
	// season's in bold and next season's (agreed, or signed out of high
	// school) in italics.
	const season = g.get("season");
	const nil: {
		season: number;
		tid: number;
		abbrev: string;
		amount: number;
		type: "past" | "current" | "future";
	}[] = [];
	const nilRow = (rowSeason: number, sid: number, amount: number) => {
		nil.push({
			season: rowSeason,
			tid: schoolTid(sid),
			abbrev: schools.get(sid)?.abbrev ?? "",
			amount,
			type:
				rowSeason < season
					? "past"
					: rowSeason === season
						? "current"
						: "future",
		});
	};
	for (const row of p.school.paid ?? []) {
		nilRow(row.season, row.sid, row.nil);
	}
	if (
		isCollegeTid(p.tid) &&
		p.school.exit === undefined &&
		!p.recruit?.transfer
	) {
		const last = nil.at(-1)?.season;
		let next: number | undefined;
		if (p.school.year0 > season) {
			next = p.school.year0;
		} else if (last === undefined || last < season) {
			// (Before the season starts.)
			next = season;
		} else if (
			g.get("phase") > PHASE.PLAYOFFS &&
			g.get("collegeStayOpen") !== season
		) {
			// He's agreed to come back.
			next = season + 1;
		}
		if (next !== undefined && (last === undefined || next > last)) {
			nilRow(next, p.school.sid, p.school.nil ?? 0);
		}
	}

	// His odds for the coming draft (collegeLevel/declare.ts): an
	// underclassman's chance of going, or once he's going pro (Stay or
	// Leave), of going through with it.
	let draft:
		| {
				season: number;
				chance: number;
				// His projected pick (undefined: projected to go undrafted) and
				// his place on Draft Scouting's list (draftClass.ts
				// comingDraftClass), as that page has them.
				pick?: number;
				rank?: number;
				ifGoes: boolean;
				declared: boolean;
				// Out of eligibility after this season: in it for sure.
				final?: boolean;
		  }
		| undefined;
	// His mood about coming back to his school (BBGM's, as a pro's about
	// re-signing; the school roster's).
	let mood;
	if (isCollegeTid(p.tid) && school) {
		const board = await comingDraftClass();
		mood = (await rosterStayOdds([p], board)).get(p.pid)?.mood;
		const odds = board.odds.get(p.pid);
		const shown = board.shown.get(p.pid);
		if (odds) {
			draft = {
				season: board.draftSeason,
				chance: odds.chance,
				pick: shown && shown.pick <= lastPickNow() ? shown.pick : undefined,
				rank: shown?.rank,
				// (Projected to go back to school: the pick is where he'd go.)
				ifGoes: !odds.final && odds.chance < PROJECTED_IN,
				declared: board.declared,
				final: odds.final,
			};
		}
	}

	return {
		nil,
		current:
			isCollegeTid(p.tid) && school
				? {
						draft,
						mood,
						// (The school you coach.)
						mine: g.get("userSid") === school.sid,
						sid: school.sid,
						abbrev: school.abbrev,
						region: school.region,
						name: school.name,
						classLabel: collegeClassLabel(
							{ collegeYear0: p.school.year0 },
							g.get("season"),
						),
						// (Still in high school: his recruiting stars.)
						stars:
							p.school.year0 > g.get("season") ? p.school.stars : undefined,
					}
				: undefined,
		// The school he played for last, once he's left (his College line).
		lastSchool:
			!isCollegeTid(p.tid) && collegeRows.length > 0
				? (() => {
						const sid = sidOfTid(collegeRows.at(-1)!.tid);
						const s = schools.get(sid);
						return s
							? {
									tid: schoolTid(sid),
									abbrev: s.abbrev,
									region: s.region,
									name: s.name,
									// His last season there (the roster his College line
									// opens).
									season: collegeRows.at(-1)!.season,
								}
							: undefined;
					})()
				: undefined,
	};
};

// His recruitments that are over (p.recruitments), oldest first, for his
// page: the schools by name, each school's moves under it. Undefined if he
// has none.
export const playerRecruitments = async (p: Player) => {
	const rows = p.recruitments ?? [];
	if (rows.length === 0) {
		return undefined;
	}
	const schools = await getSchools();
	const schoolOf = (sid: number) => {
		const s = schools.get(sid);
		return {
			tid: schoolTid(sid),
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
		};
	};
	return rows.map((row) => ({
		season: row.season,
		rank: row.rank,
		stars: row.stars,
		ask: row.ask,
		// Out of the portal: weeks are rounds of WEEKS_PER_ROUND.
		weeksPerRound: row.transfer ? WEEKS_PER_ROUND : undefined,
		from: row.transfer
			? {
					...schoolOf(row.transfer.fromSid),
					released: !!row.transfer.released,
					why: row.transfer.why ?? [],
				}
			: undefined,
		signed:
			row.sid !== undefined
				? { ...schoolOf(row.sid), nil: row.nil, late: !!row.late }
				: undefined,
		schools: row.schools.map((x) => ({
			...schoolOf(x.sid),
			offer: x.offer,
			visit: !!x.visit,
			moves: row.moves.filter((move) => move.sid === x.sid),
		})),
	}));
};

// His college career on his page: the pro page's own player (getPlayer, the
// same stats tables, career lines, team rows and ratings) on his college
// lines, the schools as his teams. Undefined if he never went to a school.
export const collegeCareerOf = async (pRaw: Player) => {
	if (!pRaw.school) {
		return undefined;
	}
	const p = await getPlayer(pRaw, undefined, undefined, undefined, "college");
	if (!p) {
		return undefined;
	}
	return {
		stats: p.stats,
		careerStats: p.careerStats,
		careerStatsPlayoffs: p.careerStatsPlayoffs,
		careerStatsCombined: p.careerStatsCombined,
		ratings: p.ratings,
		jerseyNumberInfos: await jerseyNumberInfosOf(
			p.stats,
			pRaw.pid,
			await idb.cache.teams.getAll(),
		),
	};
};

export default defineView({
	id: "player",
	processInputs,
	keepPrevOutput,
	load: async ({ inputs, updateEvents, prevInputs, prevOutput }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			!prevOutput.retired ||
			prevInputs?.pid !== inputs.pid ||
			prevInputs?.level !== inputs.level ||
			prevInputs?.pantheon !== inputs.pantheon
		) {
			const topStuff = await getCommon(inputs.pid, undefined, "player");

			if (topStuff.type === "error") {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage: topStuff.errorMessage,
				};
				return returnValue;
			}

			const p = topStuff.player;
			const liveShown = await getLiveShown();

			const eventsAllStored = orderBy(
				[
					...(await idb.merged.events.getAll({ pid: topStuff.pid })),
					...(p.draft.dpid !== undefined
						? await idb.merged.events.getAll({ dpid: p.draft.dpid })
						: []),
				],
				"eid",
				"asc",
			);
			// (Nothing from a game still being played live: his feat in it, the
			// injury he picked up.)
			const eventsAll = liveShown
				? liveShown.events(eventsAllStored)
				: eventsAllStored;
			// (His college feats too.)
			const feats = [];
			for (const event of eventsAll) {
				if (event.type === "playerFeat") {
					feats.push({
						eid: event.eid,
						// (Shown on the college side of his page only.)
						college: isCollegeEvent(event),
						season: event.season,
						date: event.date,
						text: await formatEventText(event),
					});
				}
			}
			// The rumor mill (smartCpu/rumors.ts): this season's talk about him
			// since he last moved - once traded or signed, it's old news - the
			// newest first.
			const lastMove = eventsAll.findLast(
				(event) =>
					event.type === "trade" ||
					event.type === "freeAgent" ||
					event.type === "reSigned" ||
					event.type === "release" ||
					event.type === "draft",
			);
			const rumors = eventsAll
				.filter(
					(event) =>
						event.type === "rumor" &&
						event.season === g.get("season") &&
						(lastMove === undefined || event.eid > lastMove.eid),
				)
				.reverse()
				.slice(0, 3)
				.map((event) => ({
					eid: event.eid,
					date: event.date,
					text: helpers.correctLinkLid(g.get("lid"), event.text as any),
				}));
			const eventsFiltered = eventsAll.filter((event) => {
				// undefined is a temporary workaround for bug from commit 999b9342d9a3dc0e8f337696e0e6e664e7b496a4
				return !(
					event.type === "rumor" ||
					event.type === "award" ||
					event.type === "injured" ||
					event.type === "healed" ||
					event.type === "hallOfFame" ||
					event.type === "playerFeat" ||
					event.type === "tragedy" ||
					(event.type === "tradingCard" && !TRADING_CARDS_SHOWN) ||
					event.type === undefined
				);
			});

			const events = [];
			for (const event of eventsFiltered) {
				events.push({
					eid: event.eid,
					// (A college move: on the college side of his page only.)
					college: isCollegeEvent(event),
					text: await formatEventText(event),
					season: event.season,
					date: event.date,
					// (The press conference that introduced him - see
					// pressConference.ts.)
					pressTids: await pressTidsOf(event, { pid: p.pid }),
				});
			}

			const leaders = await player.getLeaders(topStuff.pRaw);

			// The feed about him, when the league has it on: what he said and what
			// was said about him this week.
			let social;
			if (g.get("socialFeed")) {
				try {
					social = await feedAbout({
						season: g.get("season"),
						pid: p.pid,
						limit: 6,
						daysBack: 10,
					});
				} catch (error) {
					console.error("player: feed failed", error);
				}
			}

			// What only a college player's page has (NIL, his school now), and
			// his college career: the same page on his college lines.
			const college = await playerCollege(topStuff.pRaw);
			const collegeCareer = await collegeCareerOf(topStuff.pRaw);
			const recruitments = await playerRecruitments(topStuff.pRaw);

			// Being recruited (or in the portal) on the college level: what the
			// Recruiting page knows about him, and your moves.
			let recruiting;
			if (g.get("collegeLevel") && topStuff.pRaw.recruit) {
				const board = await recruitingBoard(topStuff.pRaw.pid);
				const recruit = board.recruits[0];
				// (Following, with no school: what everyone can see of him.)
				if (recruit) {
					recruiting = {
						recruit,
						school: board.school,
						portal: board.portal,
						week: board.week,
						maxTargets: board.maxTargets,
						listCount: board.listCount,
					};
				}
			}

			return {
				...topStuff,
				// The board free agents are signed by, where they are.
				faBoard:
					topStuff.pRaw.tid === PLAYER.FREE_AGENT
						? await faBoardShown()
						: undefined,
				college,
				// The league's school his College line names (its History).
				collegeSchool: collegeSchoolLink(topStuff.pRaw),
				// The side of a league with the college level he's on: a draft
				// prospect out of college is a pro (LevelSwitch.tsx).
				proSide: onProSide(topStuff.pRaw),
				collegeCareer,
				recruiting,
				recruitments,
				events,
				level: inputs.level,
				// Opened from the Pantheon, the page comes with its section, to
				// open at it. (Any other time that asks for it once it's open.)
				pantheonSeason: inputs.pantheon,
				pantheon:
					inputs.pantheon === undefined
						? undefined
						: await getPlayerPantheon({
								pid: p.pid,
								season: inputs.pantheon,
							}),
				feats,
				leaders,
				ratings: RATINGS,
				rumors,
				social,
			};
		}
	},
});
