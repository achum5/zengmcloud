import clsx from "clsx";
import { useEffect } from "react";
import { createWithEqualityFn } from "zustand/traditional";
import {
	isSchoolTid,
	schoolTid,
	isCollegeTid,
} from "../../../common/college.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { useViewData } from "../../util/viewManager.tsx";
import type { LocalStateUI } from "../../../common/types.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { setLevelSideNow } from "../../util/levelSideNow.ts";

// A pro league running its college level: the same pages show either, and
// this flips between them - a team page to the same page for a school, the
// standings to the college conferences, and back.

// Team pages that have a school version, by view id.
const TEAM_PAGES: Record<string, string> = {
	roster: "roster",
	schedule: "schedule",
	gameLog: "game_log",
	lineups: "lineups",
	rotation: "rotation",
	teamFinances: "team_finances",
	teamHistory: "team_history",
	headToHead: "head2head",
	draftTeamHistory: "draft_team_history",
};
// (Those with no season in their URL.)
const NO_SEASON = new Set([
	"rotation",
	"team_finances",
	"team_history",
	"draft_team_history",
]);

let lastSchoolTid: number | undefined;

// The school the college side shows when a page doesn't name one: the one
// this device's user coaches or follows, else (not picked yet) the last one
// looked at, or the top-ranked one.
const defaultSchoolTid = (
	schoolSid: number | undefined,
	schoolPolls: LocalStateUI["schoolPolls"],
) =>
	schoolSid !== undefined
		? schoolTid(schoolSid)
		: (lastSchoolTid ??
			(schoolPolls?.weeks.at(-1)?.sids[0] !== undefined
				? schoolTid(schoolPolls.weeks.at(-1)!.sids[0]!)
				: schoolTid(0)));

// Pages that belong to neither level (notes, settings, tools): they keep
// whichever side you were on, menus and scores bar included.
const NEUTRAL_PAGES = new Set([
	"account",
	"achievements",
	"autoPlaySchedule",
	"comparePlayers",
	"courtDecals",
	"dangerZone",
	"deleteOldData",
	"exportLeague",
	"faceConverter",
	"godMode",
	"globalSettings",
	"inbox",
	"keyboardShortcuts",
	"message",
	"multiplayerSync",
	"settings",
	"speedLog",
]);

// A player's page: the side he's on (worker/util/proCollege.ts onProSide,
// the rule pro lists count him by) - in school, a recruit, or done at the
// college level without the pros: the college side. On the pro side (a pro,
// or a draft prospect, from overseas or out of college): never in school,
// the pro side; out of college, the side its URL names (/college, /pro),
// else the side you were on (his college career on the college side, his
// pro one on the pro side - Player/index.tsx).
const playerPageSide = (data: Record<string, unknown>): Side | undefined => {
	const tid = (data.player as { tid?: number } | undefined)?.tid;
	if (tid === undefined) {
		return "pro";
	}
	if (isCollegeTid(tid) || data.proSide === false) {
		return "college";
	}
	const collegeRows = (data.collegeCareer as { stats?: unknown[] } | undefined)
		?.stats?.length;
	if (!collegeRows) {
		return "pro";
	}
	if (data.level === "college" || data.level === "pro") {
		return data.level;
	}
	return undefined;
};

// The side a page is on: college, pro, or neither (undefined).
const pageSide = (
	idLoaded: string | undefined,
	data: Record<string, unknown>,
	tid: number | undefined,
): Side | undefined => {
	if (idLoaded === "player") {
		return playerPageSide(data);
	}
	if (
		idLoaded === "top25" ||
		idLoaded === "top25Ballots" ||
		idLoaded === "bracketology" ||
		idLoaded === "scoutingReport" ||
		idLoaded === "recruiting" ||
		idLoaded === "retention" ||
		// (Free Agents and Re-sign Players' college pages say so: college.)
		(idLoaded === "customizePlayer" && data.college !== undefined) ||
		data.type === "college" ||
		data.college === true ||
		(tid !== undefined && isSchoolTid(tid))
	) {
		return "college";
	}
	if (idLoaded === undefined || NEUTRAL_PAGES.has(idLoaded)) {
		return undefined;
	}
	return "pro";
};

type Side = "pro" | "college";

// To the other side's page as a page of its own: nothing of this one is
// kept (a college night's schools, its day, its switch), even where both
// sides are the same page.
const switchTo = (url: string) => realtimeUpdate(["firstRun"], url);

// The side each league was last on, on this device.
const SIDE_KEY = "bbgmLevelSide";
const readSides = (): Record<string, Side> => {
	try {
		const saved = JSON.parse(safeLocalStorage.getItem(SIDE_KEY) ?? "{}");
		return saved && typeof saved === "object" ? saved : {};
	} catch {
		return {};
	}
};
const useSides = createWithEqualityFn<{ sides: Record<string, Side> }>(() => ({
	sides: readSides(),
}));
const saveSide = (lid: number, side: Side) => {
	const sides = { ...useSides.getState().sides, [lid]: side };
	useSides.setState({ sides });
	safeLocalStorage.setItem(SIDE_KEY, JSON.stringify(sides));
};

// Which side of a pro league with a college level is shown: the page's own
// level, or on a page of neither, the side you were last on (a college-only
// league starts on the college side). Undefined with no college level.
export const useLevelSide = (): Side | undefined => {
	const { collegeLevel, lid, schoolInfoCache, spectator } = useLocal([
		"collegeLevel",
		"lid",
		"schoolInfoCache",
		"spectator",
	]);
	const { idLoaded, data } = useViewData();
	const stored = useSides((state) =>
		lid === undefined ? undefined : state.sides[lid],
	);
	if (!collegeLevel || schoolInfoCache.length === 0) {
		return undefined;
	}
	const tid = typeof data.tid === "number" ? data.tid : undefined;
	return (
		pageSide(idLoaded, data, tid) ?? stored ?? (spectator ? "college" : "pro")
	);
};

// Today on the side shown (the top bar's date, the scores bar's today): each
// league's own (worker collegeLevel/proDays.ts calendarTodays).
export const useCalendarToday = () => {
	const { calendarDate, collegeCalendarDate } = useLocal([
		"calendarDate",
		"collegeCalendarDate",
	]);
	return useLevelSide() === "college" ? collegeCalendarDate : calendarDate;
};

// On the college side, the school the Team menu opens (its page's, or
// defaultSchoolTid); undefined on the pro side.
export const useCollegeTeamTid = () => {
	const { schoolPolls, schoolSid } = useLocal(["schoolPolls", "schoolSid"]);
	const { data } = useViewData();
	if (useLevelSide() !== "college") {
		return undefined;
	}
	const tid = typeof data.tid === "number" ? data.tid : undefined;
	if (tid !== undefined && isSchoolTid(tid)) {
		return tid;
	}
	// A player's page or Edit Player: his school (or his last one).
	const playerCollege = data.college as
		| { current?: { sid: number }; sid?: number; lastSchool?: { tid: number } }
		| undefined;
	const playerSid = playerCollege?.current?.sid ?? playerCollege?.sid;
	return playerSid !== undefined
		? schoolTid(playerSid)
		: (playerCollege?.lastSchool?.tid ??
				defaultSchoolTid(schoolSid, schoolPolls));
};

// Every team or every school, and the Watch List stays the Watch List.
const levelTeam = (toCollege: boolean, teamPart: unknown) =>
	teamPart === "watch" || teamPart === "college_watch"
		? toCollege
			? "college_watch"
			: "watch"
		: toCollege
			? "college"
			: "all";

// The stats pages, which show every team or every school.
const statsPageUrl = (
	idLoaded: string | undefined,
	toCollege: boolean,
	season: number,
	// The page's season as given, which may be "career" or "all".
	seasonPart?: unknown,
	// The page's team as given ("watch": the Watch List stays the Watch List).
	teamPart?: unknown,
) => {
	if (idLoaded === "playerStats") {
		// (Career Totals stays Career Totals.)
		const team = levelTeam(toCollege, teamPart);
		if (seasonPart === "career") {
			return helpers.leagueUrl(["player_stats", team, "career", "totals"]);
		}
		return helpers.leagueUrl([
			"player_stats",
			team,
			seasonPart === "all" ? "all" : season,
		]);
	}
	if (idLoaded === "playerGraphs") {
		const type = toCollege ? "college" : "regularSeason";
		return helpers.leagueUrl([
			"player_graphs",
			season,
			"perGame",
			type,
			"pts",
			season,
			"perGame",
			type,
			"trb",
			// (The page's default: a fifth of the season's games.)
			"auto",
		]);
	}
	if (idLoaded === "leaders") {
		return toCollege
			? helpers.leagueUrl(["leaders", season, "perGame", "college"])
			: helpers.leagueUrl(["leaders", season]);
	}
	if (idLoaded === "playerRatings" || idLoaded === "injuries") {
		const page = idLoaded === "playerRatings" ? "player_ratings" : "injuries";
		return helpers.leagueUrl([
			page,
			levelTeam(toCollege, teamPart),
			idLoaded === "injuries" ? "current" : season,
		]);
	}
	if (idLoaded === "leagueFinances") {
		return toCollege
			? helpers.leagueUrl(["league_finances", season, "college"])
			: helpers.leagueUrl(["league_finances", season]);
	}
	// Each level's twins: Free Agents and Recruiting (the Transfer Portal in
	// its weeks), re-signing and Stay or Leave, Power Rankings and the Top 25.
	if (idLoaded === "freeAgents" || idLoaded === "recruiting") {
		return helpers.leagueUrl(
			toCollege ? ["free_agents", "college"] : ["free_agents"],
		);
	}
	if (
		idLoaded === "upcomingFreeAgents" ||
		idLoaded === "negotiationList" ||
		idLoaded === "retention"
	) {
		return helpers.leagueUrl(
			toCollege ? ["negotiation", "college"] : ["upcoming_free_agents"],
		);
	}
	if (idLoaded === "top25" && !toCollege) {
		return helpers.leagueUrl(["power_rankings", season]);
	}
	if (idLoaded === "scoutingReport" && !toCollege) {
		return helpers.leagueUrl(["watch_list"]);
	}
	if (idLoaded === "bracketology" && !toCollege) {
		return helpers.leagueUrl(["playoffs", season]);
	}
	if (idLoaded === "sportsbook" || idLoaded === "sportsbookGame") {
		return helpers.leagueUrl(
			toCollege ? ["sportsbook", "college"] : ["sportsbook"],
		);
	}
	if (idLoaded === "powerRankings") {
		return toCollege
			? helpers.leagueUrl(["power_rankings", season, "college"])
			: helpers.leagueUrl(["power_rankings", season]);
	}
	if (idLoaded === "awardRaces" || idLoaded === "seasonPreview") {
		const page = idLoaded === "awardRaces" ? "award_races" : "season_preview";
		return helpers.leagueUrl(
			toCollege ? [page, season, "college"] : [page, season],
		);
	}
	if (idLoaded === "leadersYears" || idLoaded === "leadersProgressive") {
		const page =
			idLoaded === "leadersYears" ? "leaders_years" : "leaders_progressive";
		return helpers.leagueUrl(
			toCollege
				? [page, "pts", "perGame", "college"]
				: [page, "pts", "perGame", "regularSeason"],
		);
	}
	if (idLoaded === "milestoneWatch") {
		return helpers.leagueUrl(
			toCollege ? ["milestone_watch", "college"] : ["milestone_watch"],
		);
	}
	if (idLoaded === "editAwardWinners") {
		return helpers.leagueUrl(
			toCollege
				? ["edit_award_winners", season, "college"]
				: ["edit_award_winners", season],
		);
	}
	if (idLoaded === "history") {
		return toCollege
			? helpers.leagueUrl(["history", season, "college"])
			: helpers.leagueUrl(["history", season]);
	}
	if (idLoaded === "historyAll") {
		return helpers.leagueUrl(
			toCollege ? ["history_all", "college"] : ["history_all"],
		);
	}
	if (idLoaded === "teamRecords") {
		return helpers.leagueUrl(
			toCollege
				? ["team_records", "by_team", "all", "college"]
				: ["team_records"],
		);
	}
	if (idLoaded === "awardsRecords") {
		return helpers.leagueUrl(
			toCollege
				? ["awards_records", "champion", "college"]
				: ["awards_records"],
		);
	}
	if (idLoaded === "playoffs") {
		return toCollege
			? helpers.leagueUrl(["playoffs", season, "college"])
			: helpers.leagueUrl(["playoffs", season]);
	}
	if (idLoaded === "manageConfs" || idLoaded === "manageTeams") {
		const page = idLoaded === "manageConfs" ? "manage_confs" : "manage_teams";
		return helpers.leagueUrl(toCollege ? [page, "college"] : [page]);
	}
	if (idLoaded === "transactions" || idLoaded === "news") {
		return helpers.leagueUrl([
			idLoaded,
			levelTeam(toCollege, teamPart),
			season,
		]);
	}
	if (idLoaded === "dailySchedule") {
		// (Each level's next night.)
		return toCollege
			? helpers.leagueUrl(["daily_schedule", "today", 0, "all", "college"])
			: helpers.leagueUrl(["daily_schedule"]);
	}
	if (idLoaded === "playerFeats" || idLoaded === "playerBios") {
		const page = idLoaded === "playerFeats" ? "player_feats" : "player_bios";
		return helpers.leagueUrl([page, levelTeam(toCollege, teamPart), season]);
	}
	if (idLoaded === "leagueStats") {
		return helpers.leagueUrl(
			toCollege ? ["league_stats", "college"] : ["league_stats"],
		);
	}
	if (idLoaded === "playerRatingDists" || idLoaded === "teamStatDists") {
		const page =
			idLoaded === "playerRatingDists"
				? "player_rating_dists"
				: "team_stat_dists";
		return helpers.leagueUrl(
			toCollege ? [page, season, "college"] : [page, season],
		);
	}
	if (idLoaded === "playerStatDists") {
		return helpers.leagueUrl(
			toCollege
				? ["player_stat_dists", season, "perGame", "college"]
				: ["player_stat_dists", season],
		);
	}
	if (idLoaded === "advancedPlayerSearch") {
		return helpers.leagueUrl([
			"advanced_player_search",
			season,
			season,
			"singleSeason",
			toCollege ? "college" : "regularSeason",
			"perGame",
			"[]",
			"[]",
		]);
	}
	if (idLoaded === "hallOfFame") {
		return helpers.leagueUrl(
			toCollege ? ["hall_of_fame", "college"] : ["hall_of_fame"],
		);
	}
	if (idLoaded === "teamGraphs") {
		// (Both axes: schools and teams can't share a graph.)
		const type = toCollege ? "college" : "regularSeason";
		return helpers.leagueUrl([
			"team_graphs",
			season,
			"standings",
			type,
			"winp",
			season,
			"team",
			type,
			"mov",
		]);
	}
	if (idLoaded === "watchList") {
		return helpers.leagueUrl([
			"watch_list",
			"perGame",
			toCollege ? "college" : "regularSeason",
		]);
	}
	if (idLoaded === "gmHistory") {
		return helpers.leagueUrl(
			toCollege ? ["gm_history", "college"] : ["gm_history"],
		);
	}
	if (idLoaded === "exportPlayers") {
		return helpers.leagueUrl(
			toCollege
				? ["export_players", season, "college"]
				: ["export_players", season],
		);
	}
	if (idLoaded === "exportStats") {
		return helpers.leagueUrl(
			toCollege ? ["export_stats", "college"] : ["export_stats"],
		);
	}
	if (idLoaded === "leagueDashboard") {
		return helpers.leagueUrl(
			toCollege ? ["dashboard", "college"] : ["dashboard", "pro"],
		);
	}
	if (idLoaded === "teamStats") {
		return toCollege
			? helpers.leagueUrl(["team_stats", season, "team", "college"])
			: helpers.leagueUrl(["team_stats", season]);
	}
};

export const LevelSwitch = () => {
	const {
		collegeLeagueLogo,
		leagueLogo,
		lid,
		schoolPolls,
		schoolSid,
		season,
		userTid,
	} = useLocal([
		"collegeLeagueLogo",
		"leagueLogo",
		"lid",
		"schoolPolls",
		"schoolSid",
		"season",
		"userTid",
	]);
	const { idLoaded, data } = useViewData();
	const side = useLevelSide();
	// (For notifications, util/showNotification.ts.)
	setLevelSideNow(side);

	const tid = typeof data.tid === "number" ? data.tid : undefined;
	useEffect(() => {
		if (tid !== undefined && isSchoolTid(tid)) {
			lastSchoolTid = tid;
		}
	}, [tid]);

	// A page of one level puts you on its side, and you stay there on pages
	// of neither.
	const page = pageSide(idLoaded, data, tid);
	useEffect(() => {
		if (side !== undefined && page !== undefined && lid !== undefined) {
			if (useSides.getState().sides[lid] !== page) {
				saveSide(lid, page);
			}
		}
	}, [side, page, lid]);

	if (side === undefined || lid === undefined) {
		return null;
	}

	const pageSeason = typeof data.season === "number" ? data.season : season;
	const college = side === "college";

	const teamPage = idLoaded ? TEAM_PAGES[idLoaded] : undefined;

	const go = (toCollege: boolean) => {
		if (toCollege === college) {
			return;
		}
		saveSide(lid, toCollege ? "college" : "pro");
		// No school coached or followed yet on this device: pick one to follow
		// first (Alex 12-06).
		if (toCollege && schoolSid === undefined) {
			switchTo(helpers.leagueUrl(["new_team", "college"]));
			return;
		}
		// A pro who went to college: his page on the other side.
		const pid = (data.player as { pid?: number } | undefined)?.pid;
		if (
			idLoaded === "player" &&
			pid !== undefined &&
			((data.collegeCareer as { stats?: unknown[] } | undefined)?.stats
				?.length ?? 0) > 0 &&
			!isCollegeTid((data.player as { tid: number }).tid)
		) {
			switchTo(
				helpers.leagueUrl(["player", pid, toCollege ? "college" : "pro"]),
			);
			return;
		}
		// A page of neither level stays put; its menus change sides.
		if (page === undefined) {
			return;
		}
		let url;
		// Create A Player: a new pro, or a new player at a school.
		if (
			idLoaded === "customizePlayer" &&
			(data.p as { pid?: number } | undefined)?.pid === undefined
		) {
			switchTo(
				helpers.leagueUrl(
					toCollege ? ["customize_player", "college"] : ["customize_player"],
				),
			);
			return;
		}
		// A player's game log: his college games or his pro games, newest
		// season of each.
		if (idLoaded === "playerGameLog") {
			const pid = (data.player as { pid?: number } | undefined)?.pid;
			const newest = data.otherSideSeason as number | undefined;
			if (pid !== undefined && newest !== undefined) {
				switchTo(
					helpers.leagueUrl(
						toCollege
							? ["player_game_log", pid, newest, "college"]
							: ["player_game_log", pid, newest],
					),
				);
				return;
			}
		}
		// Frivolities: the college level's list and its Teams ones.
		let frivolityUrl: string | undefined;
		if (idLoaded === "frivolities") {
			frivolityUrl = helpers.leagueUrl(
				toCollege ? ["frivolities", "college"] : ["frivolities"],
			);
		} else if (idLoaded === "rosterContinuity") {
			frivolityUrl = helpers.leagueUrl(
				toCollege
					? ["frivolities", "roster_continuity", "college"]
					: ["frivolities", "roster_continuity"],
			);
		} else if (
			idLoaded === "frivolitiesTeamSeasons" &&
			typeof data.type === "string"
		) {
			frivolityUrl = helpers.leagueUrl(
				toCollege
					? ["frivolities", "teams", data.type, "college"]
					: ["frivolities", "teams", data.type],
			);
		}
		// Countries: the college level's players by country, and a country's
		// best players.
		if (idLoaded === "countries") {
			frivolityUrl = helpers.leagueUrl(
				toCollege
					? ["frivolities", "countries", "college"]
					: ["frivolities", "countries"],
			);
		}
		if (
			idLoaded === "most" &&
			data.type === "country" &&
			typeof data.arg === "string"
		) {
			frivolityUrl = toCollege
				? helpers.leagueUrl([
						"frivolities",
						"most",
						"country",
						window.encodeURIComponent(data.arg),
						"college",
					])
				: helpers.leagueUrl([
						"frivolities",
						"most",
						"country",
						window.encodeURIComponent(data.arg),
					]);
		}
		// Head-to-Head: the college level's is a conference's schools.
		if (idLoaded === "headToHeadAll") {
			frivolityUrl = helpers.leagueUrl(
				toCollege
					? ["head2head_all", "all", "combined", "college"]
					: ["head2head_all"],
			);
		}
		// Notes: the same kind of notes on the other side (no draft picks on
		// the college side).
		if (idLoaded === "notes" && typeof data.type === "string") {
			const type =
				toCollege && data.type === "draftPick" ? "player" : data.type;
			frivolityUrl = helpers.leagueUrl(
				toCollege ? ["notes", type, "college"] : ["notes", type],
			);
		}
		if (frivolityUrl) {
			switchTo(frivolityUrl);
			return;
		}
		// Your Teams stays Your Teams: the picks from your teams, or the pros
		// from your schools.
		if (
			idLoaded === "draftTeamHistory" &&
			(data.team === "your_teams" || data.team === "college_your_teams")
		) {
			switchTo(
				helpers.leagueUrl([
					"draft_team_history",
					toCollege ? "college_your_teams" : "your_teams",
				]),
			);
			return;
		}
		const statsUrl = statsPageUrl(
			idLoaded,
			toCollege,
			pageSeason,
			data.season,
			data.team,
		);
		if (statsUrl) {
			url = statsUrl;
		} else if (toCollege) {
			const school = defaultSchoolTid(schoolSid, schoolPolls);
			url = teamPage
				? helpers.leagueUrl(
						NO_SEASON.has(teamPage)
							? [teamPage as "team_history", helpers.getTeamUrlPart(school)]
							: [
									teamPage as "roster",
									helpers.getTeamUrlPart(school),
									pageSeason,
								],
					)
				: helpers.leagueUrl(["standings", pageSeason, "college"]);
		} else {
			url =
				teamPage && tid !== undefined
					? helpers.leagueUrl(
							NO_SEASON.has(teamPage)
								? [teamPage as "team_history", helpers.getTeamUrlPart(userTid)]
								: [
										teamPage as "roster",
										helpers.getTeamUrlPart(userTid),
										pageSeason,
									],
						)
					: helpers.leagueUrl(["standings", pageSeason]);
		}
		switchTo(url);
	};

	// The words, or the leagues' logos where Real Team Info gave them.
	const sideButton = (
		isCollege: boolean,
		label: string,
		logo: string | undefined,
	) => (
		<button
			type="button"
			className={clsx(isCollege === college && "active")}
			aria-pressed={isCollege === college}
			onClick={() => go(isCollege)}
			title={logo ? label : undefined}
		>
			{logo ? <img src={logo} alt={label} /> : label}
		</button>
	);
	return (
		<div className="level-switch" role="group" aria-label="Pro or college">
			{sideButton(false, "Pro", leagueLogo || undefined)}
			{sideButton(true, "College", collegeLeagueLogo || undefined)}
		</div>
	);
};
