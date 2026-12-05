import { getLiveShown } from "../util/liveGameShown.ts";
import {
	PHASE,
	RATINGS,
	REMAINING_PLAYOFF_TEAMS_PHASES,
} from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import type {
	Player,
	PlayerAttr,
	PlayerRatingAttr,
	PlayerStatAttr,
	PlayInTournament,
	PlayoffSeries,
	PlayoffSeriesTeam,
} from "../../common/types.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import {
	loadContractValueContext,
	valueForPlayer,
} from "../util/contractValues.ts";
import { buffOvrDH } from "./depth.ts";
import { actualPhase } from "../util/actualPhase.ts";
import { player, season } from "../core/index.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	collegeClassLabel,
	isSchoolTid,
	isCollegeTid,
} from "../../common/college.ts";
import { getCollegeSeasonPlayers } from "../db/merged/players.ts";
import { onProSide } from "../util/proCollege.ts";

// The teams a page of players can show: on a league with the college level,
// every school ("college") or one too: the same pages on the college level,
// a school as the team.
export const validatePlayersTeam = (team: string | undefined) =>
	g.get("collegeLevel")
		? validateTeam(
				team,
				["all", "playoffs", "watch", "college", "college_watch"],
				true,
			)
		: validateTeam(team, ["all", "playoffs", "watch"]);

export const isCollegeTeam = (team: number | string) =>
	team === "college" ||
	team === "college_watch" ||
	(typeof team === "number" && isSchoolTid(team));

export const processInputs = (
	params: RouteParams<"playerBios"> | RouteParams<"playerRatings">,
) => {
	// The table's page lives in the URL so it can be linked to. Anything that
	// isn't a positive integer means page 1 - the table clamps to the last real
	// page itself, since how many there are depends on the per-page setting and
	// any active filter, which the worker doesn't know about.
	// Only the ratings routes carry a page; this handler also serves playerBios
	const parsedPage = Number.parseInt(
		("page" in params ? params.page : undefined) as string,
	);
	const page = Number.isNaN(parsedPage) || parsedPage < 1 ? 1 : parsedPage;

	return {
		page,
		season: validateSeason(params.season),
		team: validatePlayersTeam(params.team),
	};
};

export const extraRatings = bySport({
	baseball: ["ovrs", "pots"],
	basketball: [],
	football: ["ovrs", "pots"],
	hockey: ["ovrs", "pots"],
} as const);

export const getActivePlayoffTids = async () => {
	const tids = new Set<number>();
	const phase = actualPhase();
	if (!REMAINING_PLAYOFF_TEAMS_PHASES.has(phase)) {
		return tids;
	}

	let series: PlayoffSeries["series"];
	let playIns: PlayoffSeries["playIns"];

	const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
	let currentRound;
	if (playoffSeries) {
		series = playoffSeries.series;
		playIns = playoffSeries.playIns;
		currentRound = playoffSeries.currentRound;
	} else {
		const result = await season.genPlayoffSeries();
		series = result.series;
		playIns = result.playIns;
		currentRound = playIns ? -1 : 0;
	}

	let actualCurrentRound;
	if (currentRound === -1 && playIns) {
		const saveMatchupBoth = (matchup: PlayInTournament[0]) => {
			tids.add(matchup.away.tid);
			tids.add(matchup.home.tid);
		};
		const saveMatchupWinner = (matchup: PlayInTournament[0]) => {
			if (matchup.away.won === 1) {
				tids.add(matchup.away.tid);
			} else if (matchup.home.won === 1) {
				tids.add(matchup.home.tid);
			}
		};
		const saveMatchupWinnerOrBoth = (matchup: PlayInTournament[0]) => {
			if (matchup.away.won === 0 && matchup.home.won === 0) {
				tids.add(matchup.away.tid);
				tids.add(matchup.home.tid);
			} else if (matchup.away.won === 1) {
				tids.add(matchup.away.tid);
			} else if (matchup.home.won === 1) {
				tids.add(matchup.home.tid);
			}
		};

		for (const playIn of playIns) {
			const game78 = playIn[0];
			const game910 = playIn[1];
			const gameFinal = playIn[2];

			if (gameFinal) {
				// First round of play-in has happened, so take the winner of game78 and the winner (or both if it hasn't happened yet) of gameFinal
				saveMatchupWinner(game78);
				saveMatchupWinnerOrBoth(gameFinal);
			} else {
				// First round of play-in is ongoing, so both teams from game78 are still alive and only the winner (or both if it hasn't happened yet) of game910
				saveMatchupBoth(game78);
				saveMatchupWinnerOrBoth(game910);
			}
		}
		actualCurrentRound = 0;
	} else {
		actualCurrentRound = currentRound;
	}

	const matchups = series[actualCurrentRound];
	const numGamesInRound =
		g.get("numGamesPlayoffSeries", "current")[actualCurrentRound] ?? Infinity;
	if (matchups) {
		const saveTid = (t: PlayoffSeriesTeam) => {
			if (!t.pendingPlayIn) {
				tids.add(t.tid);
			}
		};

		// Save any teams that have won their series, or are in a series that is not over yet
		for (const matchup of matchups) {
			if (!matchup.away) {
				saveTid(matchup.home);
			} else {
				if (matchup.away.won >= numGamesInRound) {
					saveTid(matchup.away);
				} else if (matchup.home.won >= numGamesInRound) {
					saveTid(matchup.home);
				} else {
					saveTid(matchup.away);
					saveTid(matchup.home);
				}
			}
		}
	}

	return tids;
};

export const getPlayers = async (
	season: number,
	team: number | "all" | "playoffs" | "watch" | "college" | "college_watch",
	attrs: Readonly<PlayerAttr[]>,
	ratings: Readonly<PlayerRatingAttr[]>,
	stats: Readonly<PlayerStatAttr[]>,
) => {
	// The college level: the season's college players, their college rows
	// as the stats and the school as the team.
	const college = isCollegeTeam(team);

	let filter: ((p: Player) => boolean) | undefined;
	if (team === "watch" || team === "college_watch") {
		filter = (p) => p.watch !== undefined;
	} else if (team === "playoffs") {
		const playoffTids = await getActivePlayoffTids();
		filter = (p) => playoffTids.has(p.tid);
	}

	const tid = typeof team === "number" ? team : undefined;

	const playersAll = college
		? (await getCollegeSeasonPlayers(season)).filter(filter ?? (() => true))
		: await idb.merged.players.getAll(
				g.get("season") === season
					? { nonRetired: true }
					: { activeSeason: season },
				{
					// With the college level on, its players (high school recruits
					// too) are on the college side until they leave for the draft.
					filter: g.get("collegeLevel")
						? (p) => onProSide(p) && (!filter || filter(p))
						: filter,
				},
			);

	// showNoStats for current season (so draft picks etc show up on their correct team) or for no team (so free agents show up)
	const showNoStats = season === g.get("season") || tid === undefined;

	const playersMaybeWithoutStats = await player.formatAll(playersAll, {
		liveShown: await getLiveShown(),
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"age",
			"contract",
			"injury",
			"hof",
			"watch",
			"tid",
			"abbrev",
			"draft",
			"awards",
			...attrs,
		],
		ratings: ["ovr", "pot", "skills", "pos", ...ratings],
		stats: ["abbrev", "tid", "jerseyNumber", ...stats],
		season,
		showNoStats,
		showRookies: true,
		fuzz: true,
		level: college ? "college" : "pro",
	});

	// stats can only be undefined with showRookies and no showNoStats. But showRookies only has an effect for the current season, when showNoStats is always true, so this doesn't actually remove anything. It's just to make the types work
	let players = playersMaybeWithoutStats.filter(
		(p): p is typeof p & { stats: NonNullable<(typeof p)["stats"]> } =>
			p.stats !== undefined,
	);

	// player.formatAll `tid` option doesn't work well enough (factoring in showNoStats and showRookies), so let's do it manually
	// For the current season, use the current abbrev (including FA), not the last stats abbrev
	// For other seasons, use the stats abbrev for filtering
	if (g.get("season") === season) {
		if (tid !== undefined) {
			players = players.filter((p) => p.tid === tid);
		}

		for (const p of players) {
			p.stats.abbrev = p.abbrev;
			p.stats.tid = p.tid;
		}
	} else if (tid !== undefined) {
		players = players.filter((p) => p.stats.tid === tid);
	}

	if (__SPORT === "baseball") {
		for (const p of players) {
			buffOvrDH(p);
		}
	}

	// A college player's class, and his NIL where a pro has a contract.
	const out: ((typeof players)[number] & {
		classLabel?: string;
		nil?: number;
	})[] = players;
	if (college) {
		const rawByPid = new Map(playersAll.map((p) => [p.pid, p]));
		const current = season === g.get("season");
		for (const p of out) {
			const raw = rawByPid.get(p.pid)!;
			p.contract = { ...p.contract, amount: 0, exp: season };
			p.classLabel = raw.school
				? collegeClassLabel({ collegeYear0: raw.school.year0 }, season)
				: "";
			p.nil = current && isCollegeTid(raw.tid) ? raw.school?.nil : undefined;
		}
	}

	return out;
};

const updatePlayers = async ({
	inputs,
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		(inputs.season === g.get("season") && updateEvents.has("playerMovement")) ||
		(updateEvents.has("newPhase") && g.get("phase") === PHASE.PRESEASON) ||
		(inputs.team === "playoffs" && updateEvents.has("gameSim")) ||
		inputs.season !== prevInputs?.season ||
		inputs.team !== prevInputs?.team
	) {
		const ratings = bySport({
			baseball: RATINGS,
			basketball: [
				"hgt",
				"stre",
				"spd",
				"jmp",
				"endu",
				"ins",
				"dnk",
				"ft",
				"fg",
				"tp",
				"oiq",
				"diq",
				"drb",
				"pss",
				"reb",
			],
			football: [
				"hgt",
				"stre",
				"spd",
				"endu",
				"thv",
				"thp",
				"tha",
				"bsc",
				"elu",
				"rtr",
				"hnd",
				"pbk",
				"rbk",
				"pcv",
				"tck",
				"prs",
				"rns",
				"kpw",
				"kac",
				"ppw",
				"pac",
			],
			hockey: [
				"hgt",
				"stre",
				"spd",
				"endu",
				"pss",
				"wst",
				"sst",
				"stk",
				"oiq",
				"chk",
				"blk",
				"fcf",
				"diq",
				"glk",
			],
		} as const);

		const playersRaw = addFirstNameShort(
			await getPlayers(
				inputs.season,
				inputs.team,
				["salary"],
				[...ratings, ...extraRatings],
				["vorp", "gp"],
			),
		);

		// Priced against the whole league, deliberately loaded separately rather
		// than reusing the rows above: those have already been filtered to a team
		// or the playoff field, and calibrating off a subset would re-price wins
		// against that subset's own payroll.
		const college = isCollegeTeam(inputs.team);
		const contractValueContext = college
			? undefined
			: await loadContractValueContext(inputs.season);
		const players = playersRaw.map((p) => ({
			...p,
			contractValue: contractValueContext
				? valueForPlayer(p, contractValueContext)
				: undefined,
		}));

		return {
			college,
			team: inputs.team,
			season: inputs.season,
			players,
			ratings,
		};
	}
};

export default defineView({
	id: "playerRatings",
	processInputs,
	load: async (args) => {
		// The table's page comes from the URL, and changing it must not re-query
		// every player in the league - it's the same rows, just a different slice
		// of them. So it rides alongside the players rather than being part of
		// their guard.
		return Object.assign({}, await updatePlayers(args), {
			page: args.inputs.page,
		});
	},
});
