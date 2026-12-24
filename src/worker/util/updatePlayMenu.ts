import {
	PHASE,
	NO_LOTTERY_DRAFT_TYPES,
	ALL_STAR_GAME_ONLY,
	TIME_BETWEEN_GAMES,
} from "../../common/constants.ts";
import { draft, season } from "../core/index.ts";
import { env } from "./env.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import local from "./local.ts";
import lock from "./lock.ts";
import * as sim from "./sim.ts";
import { toUI } from "./toUI.ts";
import type { Option } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { isAllStarGame, isTradeDeadline } from "../../common/specialGames.ts";
import { getLiveGate, nightShown } from "./liveGameGate.ts";
import { collegeCarouselState } from "./collegeCarouselState.ts";
import {
	collegeGamesTonight,
	collegeLevelOn,
	collegeTonightThrough,
} from "../core/collegeLevel/season.ts";
import { getCollegeSeasonTournaments } from "../core/collegeLevel/read.ts";
import { collegeCalendar } from "../core/collegeLevel/calendar.ts";
import { calendarToday } from "../core/collegeLevel/proDays.ts";
import { portalOpen } from "../core/collegeLevel/portal.ts";
import type { CollegeStage } from "../../common/types.ts";

// WHERE THE COLLEGE SEASON IS, for the top bar on the college side (its
// words and the page they open, ui NavBar.tsx), as the pros' phase is theirs:
// it runs on the pros' phases, the regular season's stretch by its own nights
// and tournaments.
const collegeStage = async (): Promise<CollegeStage | undefined> => {
	if (!collegeLevelOn()) {
		return undefined;
	}
	const phase = g.get("phase");
	if (phase === PHASE.PRESEASON) {
		return "preseason";
	}
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		const season = g.get("season");
		const rows = await getCollegeSeasonTournaments(season);
		const national = rows.find((row) => row.college.kind === "ncaa");
		if (national) {
			// (Over: the rest of the pros' regular season, nothing in college.)
			return national.college.champion !== undefined
				? "proRegularSeason"
				: "national";
		}
		if (rows.some((row) => row.college.kind === "confTourney")) {
			return "confTourneys";
		}
		// (Its opener not tonight yet: still the preseason.)
		const through = await collegeTonightThrough();
		return through !== undefined && through < collegeCalendar(season).opener
			? "preseason"
			: "regularSeason";
	}
	// The pros' playoffs: nothing in college till their Finals are over
	// (Alex, 2026-12-08), unless Stay or Leave opened here before that
	// changed (a league saved then).
	if (phase === PHASE.PLAYOFFS) {
		return g.get("collegeStayOpen") === g.get("season")
			? "stayOrLeave"
			: "proPlayoffs";
	}
	// The pros' draft lottery: who stays, who leaves (stay.ts). (Its portal
	// open already: saved when it opened here.)
	if (phase === PHASE.DRAFT_LOTTERY) {
		return portalOpen() ? "portal" : "stayOrLeave";
	}
	// From the pros' draft to their preseason: the transfer portal
	// (portal.ts).
	if (phase >= PHASE.DRAFT && phase <= PHASE.FREE_AGENCY) {
		return "portal";
	}
	return undefined;
};

// The college season's stretch by its own words, for the top bar on the
// college side.
const collegePhaseNow = async () => {
	const stage = await collegeStage();
	if (stage === undefined) {
		return undefined;
	}
	const names = {
		preseason: "preseason",
		regularSeason: "regular season",
		confTourneys: "conference tournaments",
		national: g.get("collegeTourneyName") || "National Tournament",
		// (Only the pros playing: the college offseason waits for theirs,
		// Alex 2026-12-08.)
		proRegularSeason: "Waiting on NBA Finals",
		proPlayoffs: "Waiting on NBA Finals",
		stayOrLeave: "Stay or Leave",
		portal: "transfer portal",
	};
	if (stage === "confTourneys") {
		const rows = await getCollegeSeasonTournaments(g.get("season"));
		return {
			stage,
			name: names[stage],
			confTourneyCids: rows
				.filter((row) => row.college.kind === "confTourney")
				.map((row) => row.college.cid!),
		};
	}
	return { stage, name: names[stage] };
};

const updatePlayMenu = async () => {
	if (__NODE_ENV === "test" || env.onServer) {
		return;
	}

	const autoPlaySeasonsLeft = local.autoPlayUntil
		? local.autoPlayUntil.season - g.get("season")
		: 0;

	const allOptions = {
		stop: {
			label: "Stop",
		},
		day: {
			label: "One day",
			keyboardShortcut: "secondary",
		},
		week: {
			label: "One week",
			keyboardShortcut: "week",
		},
		month: {
			label: "One month",
			keyboardShortcut: "month",
		},
		untilAllStarGame: {
			label: `Until All-Star ${ALL_STAR_GAME_ONLY ? "game" : "events"}`,
			keyboardShortcut: "allStarGame",
		},
		untilTradeDeadline: {
			label: "Until trade deadline",
			keyboardShortcut: "tradeDeadline",
		},
		viewAllStar: {
			url: helpers.leagueUrl(
				ALL_STAR_GAME_ONLY ? ["all_star", "teams"] : ["all_star"],
			),
			label: `All-Star ${ALL_STAR_GAME_ONLY ? "teams" : "events"}`,
		},
		untilPlayoffs: {
			label: "Until playoffs",
			keyboardShortcut: "secondary",
		},
		// The college side's stops (season.getDaysLeftSchedule).
		untilConfTourneys: {
			label: "Until conference tournaments",
			keyboardShortcut: "tradeDeadline",
		},
		untilNationalTourney: {
			label: `Until ${g.get("collegeTourneyName") || "National Tournament"}`,
			keyboardShortcut: "allStarGame",
		},
		throughNationalTourney: {
			label: `Through ${g.get("collegeTourneyName") || "National Tournament"}`,
			keyboardShortcut: "secondary",
		},
		dayLiveCollege: {
			url: helpers.leagueUrl(["daily_schedule", "today", 0, "all", "college"]),
			label: `One ${TIME_BETWEEN_GAMES} (live)`,
			keyboardShortcut: "live",
		},
		untilEndOfRound: {
			label: "Until end of round",
			keyboardShortcut: "week",
		},
		untilEndOfPlayIn: {
			label: "Until end of play-in tournament",
			keyboardShortcut: "month",
		},
		throughPlayoffs: {
			label: "Through playoffs",
			keyboardShortcut: "secondary",
		},
		dayLive: {
			url: helpers.leagueUrl(["daily_schedule", "today"]),
			label: `One ${TIME_BETWEEN_GAMES} (live)`,
			keyboardShortcut: "live",
		},
		viewDraftLottery: {
			url: helpers.leagueUrl(["draft_lottery"]),
			label: "View draft lottery",
		},
		untilDraft: {
			label: "Until draft",
			keyboardShortcut: "secondary",
		},
		onePick: {
			label: "One pick",
		},
		untilYourNextPick: {
			label: "Until your next pick",
		},
		untilEnd: {
			label: "Until end of draft",
		},
		viewDraft: {
			url: helpers.leagueUrl(["draft"]),
			label: "View draft",
		},
		untilResignPlayers: {
			label: g.get("college")
				? "Until retention"
				: g.get("salaryCapType") === "hard" || !g.get("draftPickAutoContract")
					? "Re-sign players and sign rookies"
					: "Re-sign players with expiring contracts",
		},
		untilFreeAgency: {
			label: g.get("college")
				? "Open the transfer portal"
				: "Until free agency",
			keyboardShortcut: "secondary",
		},
		untilPreseason: {
			label: g.get("college") ? "Until signing day" : "Until preseason",
			keyboardShortcut: "secondary",
		},
		untilRegularSeason: {
			label: "Until regular season",
		},
		contractNegotiationList: {
			url: helpers.leagueUrl(["negotiation"]),
			label: "Continue re-signing players",
		},
		message: {
			url: helpers.leagueUrl(["message"]),
			label: "Read new message",
		},
		newLeague: {
			url: "/new_league",
			label: "Try again in a new league",
		},
		newTeam: {
			url: helpers.leagueUrl(["new_team"]),
			label: "Try again with a new team",
		},
		newTeamGood: {
			url: helpers.leagueUrl(["new_team"]),
			label: "Other teams want to hire you!",
		},
		// The college coaching carousel (collegeLevel/carousel.ts).
		newSchool: {
			url: helpers.leagueUrl(["new_team", "college"]),
			label: "Try again with a new school",
		},
		newSchoolGood: {
			url: helpers.leagueUrl(["new_team", "college"]),
			label: "Other schools want to hire you!",
		},
		newSchoolOpenings: {
			url: helpers.leagueUrl(["new_team", "college"]),
			label: "See job openings",
		},
		seasonSummary: {
			url: helpers.leagueUrl(["history"]),
			label: "View season summary",
		},
		stopAuto: {
			label: `Stop auto play (${autoPlaySeasonsLeft} season${
				autoPlaySeasonsLeft === 1 ? "" : "s"
			} left)`,
		},
		expansionDraft: {
			url: helpers.leagueUrl(["expansion_draft"]),
			label: "Continue expansion draft setup",
		},
		autoRelocate: {
			url: helpers.leagueUrl(["auto_relocate"]),
			label: "Vote on proposed team relocation",
		},
		autoExpand: {
			url: helpers.leagueUrl(["auto_expand"]),
			label: "Vote on proposed league expansion",
		},
	} satisfies Record<
		string,
		{
			keyboardShortcut?: Option["keyboardShortcut"];
			label: string;
			url?: string;
		}
	>;

	let keys: (keyof typeof allOptions)[] = [];

	// The phase as shown: while a game whose tip-off moved the phase on is
	// still being played live (the Finals' last game won the title), the
	// menu is the one it tipped off in - see util/liveGameGate.ts. A sim
	// asked for from it waits for that game's final (worker/index.ts).
	const gate = await getLiveGate();
	const phase = gate.phase ?? g.get("phase");
	const phaseHeld = gate.phase !== undefined;

	if (
		phase === PHASE.DRAFT ||
		phase === PHASE.FANTASY_DRAFT ||
		phase === PHASE.EXPANSION_DRAFT
	) {
		const draftPicks = await draft.getOrder();
		const nextPick = draftPicks[0];

		if (
			nextPick &&
			g.get("userTids").includes(nextPick.tid) &&
			!g.getRaw("spectator")
		) {
			keys = ["viewDraft"];
		} else if (draftPicks.some((dp) => g.get("userTids").includes(dp.tid))) {
			keys = ["onePick", "untilYourNextPick", "viewDraft"];
		} else {
			keys = ["onePick", "untilEnd", "viewDraft"];
		}
	} else if (phase === PHASE.PRESEASON) {
		// Preseason
		keys = ["untilRegularSeason"];
	} else if (
		phase === PHASE.REGULAR_SEASON ||
		phase === PHASE.AFTER_TRADE_DEADLINE
	) {
		const untilMore: typeof keys = [];

		const schedule = await season.getSchedule();
		const tradeDeadlineIndex = schedule.findIndex((game) =>
			isTradeDeadline(game.homeTid, game.awayTid),
		);
		const allStarIndex = schedule.findIndex((game) =>
			isAllStarGame(game.homeTid, game.awayTid),
		);

		// > rather than >= because if it's the next game already, no need to "play until"
		if (tradeDeadlineIndex > 0 && allStarIndex > 0) {
			if (tradeDeadlineIndex < allStarIndex) {
				untilMore.push("untilTradeDeadline", "untilAllStarGame");
			} else {
				untilMore.push("untilAllStarGame", "untilTradeDeadline");
			}
		} else if (tradeDeadlineIndex > 0) {
			untilMore.push("untilTradeDeadline");
		} else if (allStarIndex > 0) {
			untilMore.push("untilAllStarGame");
		}

		// Regular season - pre trading deadline
		keys = bySport<typeof keys>({
			football: ["week", "dayLive", "month", ...untilMore, "untilPlayoffs"],
			default: [
				"day",
				"dayLive",
				"week",
				"month",
				...untilMore,
				"untilPlayoffs",
			],
		});

		if (allStarIndex === 0) {
			keys.unshift("viewAllStar");
		}
	} else if (phase === PHASE.PLAYOFFS) {
		// Playoffs
		if (
			bySport({
				baseball: true,
				basketball: true,
				football: false,
				hockey: true,
			})
		) {
			keys = [
				"day",
				"dayLive",
				"untilEndOfRound",
				"untilEndOfPlayIn",
				"throughPlayoffs",
			];
		} else {
			keys = [
				"week",
				"dayLive",
				"untilEndOfRound",
				"untilEndOfPlayIn",
				"throughPlayoffs",
			];
		}

		// If playoff contains no rounds with more than one game, then untilEndOfRound is not needed
		const maxGames = Math.max(...g.get("numGamesPlayoffSeries", "current"));
		if (maxGames <= 1) {
			keys = keys.filter((key) => key !== "untilEndOfRound");
		}

		if (g.get("playIn")) {
			const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
			if (!playoffSeries || playoffSeries.currentRound > -1) {
				keys = keys.filter((key) => key !== "untilEndOfPlayIn");
			}
		} else {
			keys = keys.filter((key) => key !== "untilEndOfPlayIn");
		}

		const schedule = await season.getSchedule();
		const allStarIndex = schedule.findIndex((game) =>
			isAllStarGame(game.homeTid, game.awayTid),
		);
		if (allStarIndex === 0) {
			keys.unshift("viewAllStar");
		}
	} else if (phase === PHASE.DRAFT_LOTTERY) {
		const repeatSeasonType = g.get("repeatSeason")?.type;
		if (
			repeatSeasonType === "playersAndRosters" ||
			g.get("forceHistoricalRosters")
		) {
			keys = ["untilPreseason"];
		} else {
			if (
				g.get("draftType") === "freeAgents" ||
				repeatSeasonType === "players"
			) {
				// For draftType freeAgents - special case in actions.ts will call the draft phases before this automatically
				// For repeatSeasonType players - there is no draft
				keys = ["untilResignPlayers"];
			} else {
				// Offseason - pre draft
				keys = !NO_LOTTERY_DRAFT_TYPES.has(g.get("draftType"))
					? ["viewDraftLottery", "untilDraft"]
					: ["untilDraft"];
			}

			if (g.get("otherTeamsWantToHire")) {
				keys.push("newTeamGood");
			}
		}
	} else if (phase === PHASE.AFTER_DRAFT) {
		// Offseason - post draft
		keys = ["untilResignPlayers"];
	} else if (phase === PHASE.RESIGN_PLAYERS) {
		// Offseason - re-sign players
		keys = g.get("college")
			? ["untilFreeAgency"]
			: ["contractNegotiationList", "untilFreeAgency"];
	} else if (phase === PHASE.FREE_AGENCY) {
		// Offseason - free agency
		keys = ["day", "week", "untilPreseason"];
	}

	// College jobs, from the national title game to the pro draft.
	const carousel = collegeCarouselState();
	if (phase === PHASE.PLAYOFFS || phase === PHASE.DRAFT_LOTTERY) {
		if (carousel === "offers") {
			keys.push("newSchoolGood");
		} else if (carousel === "openings") {
			keys.push("newSchoolOpenings");
		}
	}

	// (And nothing the season's end brought: the owner's message, a summary
	// of the season, a new job, all made at the tip-off of its last game.)
	const unreadMessage = !phaseHeld && (await lock.unreadMessage());

	if (g.get("autoRelocate") && !phaseHeld) {
		keys = ["autoRelocate"];
	}

	if (g.get("autoExpand") && !phaseHeld) {
		keys = ["autoExpand"];
	}

	if (g.get("expansionDraft").phase === "protection") {
		keys = ["expansionDraft"];
	}

	if (unreadMessage) {
		keys = ["message"];
	}

	if (local.unviewedSeasonSummary && !phaseHeld) {
		keys = ["seasonSummary"];
	}

	const simState = sim.getState();
	if (simState === "running" || local.serverDoing !== undefined) {
		keys = ["stop"];
	} else if (simState === "stopping") {
		// Nothing can be started until the sim loop finishes its current day
		keys = [];
	}

	if (lock.get("newPhase")) {
		keys = [];
	}

	// If there is an unread message, it's from the owner saying the player is fired, so let the user see that first.
	if (g.get("gameOver") && !unreadMessage && !phaseHeld) {
		keys = ["newTeam", "newLeague"];
	}

	// Fired as a school's coach: a new school first, as BBGM's game over.
	if (carousel === "fired" && !unreadMessage && !phaseHeld) {
		keys = ["newSchool", "newLeague"];
	}

	if (local.autoPlayUntil) {
		keys = ["stopAuto"];
	}

	const toOptions = (ids: typeof keys) => {
		const out: Option[] = ids.map((id) => {
			return {
				...allOptions[id],
				id,
			};
		});

		// Set first option to always be primary
		if (out[0]) {
			out[0].keyboardShortcut = "primary";
		}
		return out;
	};
	const someOptions = toOptions(keys);

	// The college side's menu: the regular season's pro stops (trade
	// deadline, All-Star, playoffs) give way to the college season's.
	let collegeKeys = keys;
	if (g.get("collegeLevel") && keys.includes("untilPlayoffs")) {
		// (Only those still ahead, as the pros' trade deadline and All-Star
		// break.)
		const stops: (
			| "untilConfTourneys"
			| "untilNationalTourney"
			| "throughNationalTourney"
		)[] = [];
		for (const [stop, target] of [
			["untilConfTourneys", "confTourneys"],
			["untilNationalTourney", "nationalTourney"],
			["throughNationalTourney", "nationalTitle"],
		] as const) {
			if ((await season.getDaysLeftSchedule(target)) > 0) {
				stops.push(stop);
			}
		}
		const gamesTonight = await collegeGamesTonight();
		collegeKeys = [];
		for (const key of keys) {
			if (key === "dayLive") {
				// (Only with college games tonight: before the opener, or on a
				// night with none, there's nothing to watch yet.)
				if (gamesTonight) {
					collegeKeys.push("dayLiveCollege");
				}
			} else if (key === "untilPlayoffs") {
				// (The college season over: on to the pros' playoffs, the next
				// stop on the clock both play on.)
				if (stops.length === 0) {
					collegeKeys.push(key);
				}
				collegeKeys.push(...stops);
			} else if (
				key !== "untilTradeDeadline" &&
				key !== "untilAllStarGame" &&
				key !== "viewAllStar"
			) {
				collegeKeys.push(key);
			}
		}
	}
	let collegeOptions =
		collegeKeys === keys ? someOptions : toOptions(collegeKeys);
	// And the offseason's steps by their college names (the college's
	// offseason runs alongside the pros': Stay or Leave from the end of their
	// playoffs to their draft, then a round of the transfer portal each
	// phase - Alex, 2026-12-08).
	if (g.get("collegeLevel")) {
		const phase = g.get("phase");
		const collegeLabels: Partial<Record<string, Partial<Option>>> = {
			throughPlayoffs: { label: "Until Stay or Leave" },
			untilDraft: { label: "Open the transfer portal" },
			untilResignPlayers: { label: "Next transfer portal round" },
			untilFreeAgency: { label: "Next transfer portal round" },
		};
		if (
			phase === PHASE.DRAFT_LOTTERY &&
			g.get("collegeStayOpen") === g.get("season")
		) {
			collegeOptions = [
				{
					...allOptions.contractNegotiationList,
					id: "contractNegotiationList",
					label: "Continue Stay or Leave",
					url: helpers.leagueUrl(["negotiation", "college"]),
				},
				...collegeOptions,
			];
		}
		// (Re-signing is the pros' alone.)
		collegeOptions = collegeOptions.filter(
			(option) =>
				option.id !== "contractNegotiationList" ||
				phase !== PHASE.RESIGN_PLAYERS,
		);
		collegeOptions = collegeOptions.map((option) =>
			collegeLabels[option.id]
				? { ...option, ...collegeLabels[option.id] }
				: option,
		);
		// (Its first option the primary one, as the pros'.)
		collegeOptions = collegeOptions.map((option, i) =>
			i === 0
				? { ...option, keyboardShortcut: "primary" as const }
				: option.keyboardShortcut === "primary"
					? { ...option, keyboardShortcut: undefined }
					: option,
		);
	}

	toUI("updateLocal", [
		{
			// Today's date for the top bar changes when the play menu does: after
			// each day (simmed here or on a league mate's device), at each phase,
			// on load, and when a live game ends - while a playoff game is still
			// being played live, its night stays today (see nightShown).
			calendarDate: nightShown(await calendarToday(), gate),
			calendarOpeningNight: await season.getOpeningNight(),
			playMenuOptions: someOptions,
			collegePlayMenuOptions: collegeOptions,
			collegePhase: await collegePhaseNow(),
		},
	]);
};

export default updatePlayMenu;
