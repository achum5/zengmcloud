import {
	allStarSideLook,
	homeCourtForGame,
	localBroadcastsOfGame,
	resolveArenaAds,
	resolveCourt,
	resolveLeadInBars,
	resolveScoreBug,
	resolveStadium,
	scoreBugOfGame,
} from "../util/courtPictures.ts";
import { player, team } from "../core/index.ts";
import {
	followedClockWatch,
	getFollowedBroadcastPayload,
} from "../core/sync/connect.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import {
	makeAbbrevsUnique,
	setTeamInfo,
	type TeamSeasonOverride,
} from "./gameLog.ts";
import { primeTimeFor } from "../core/game/primeTime.ts";
import { takeArenaLooks } from "../core/game/replayLooks.ts";
import { siteTeamDecals } from "../util/confMarks.ts";
import { putHands } from "../util/courtHands.ts";
import { gamecastInfo, putCollegeLine } from "./liveGameInfo.ts";
import { nationalBroadcastOf, nationalTag } from "./nationalBroadcast.ts";
import { leagueBalls } from "../util/realBall.ts";
import { realBallOf } from "../../common/realBall.ts";
import { realTrophyShapeOf } from "../../common/realTrophyShapes.ts";
import { leagueTrophyShapes } from "../util/realTrophyShapes.ts";
import { cityFilmOf } from "../../common/cityFilm.ts";
import type {
	AllStars,
	ArenaLooks,
	ReplayLooks,
	CourtStyle,
	FrozenRatings,
	Game,
	GameSite,
} from "../../common/types.ts";
import type { TeamGear } from "../../common/playerGear.ts";
import { defineView } from "../util/defineView.ts";
import {
	COURT_RATING_KEYS,
	courtRatingsFor,
	FIELD_RATING_KEYS,
	frozenRatingsOf,
	thawRatings,
} from "../util/courtRatings.ts";
import { STARTING_NUM_TIMEOUTS } from "../../common/constants.ts";
import { formatClock } from "../../common/formatClock.ts";
import { getPeriodName } from "../../common/getPeriodName.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { teamLookThen } from "../util/realLooksThen.ts";
import {
	replayBuilding,
	replayTeamBugs,
	withRealLooks,
} from "../util/replayRealLooks.ts";

// How everyone looked the night of a saved game, for the 3D court: each
// court's uploaded pictures filled in, to draw. Undefined when the replay
// kept none, or they cannot be read - today's looks it is.
export const looksThatNight = async (
	gid: number,
	boxScore: Parameters<typeof homeCourtForGame>[1],
): Promise<{ looks: ReplayLooks } | undefined> => {
	try {
		const row =
			(await idb.cache.liveGamePlayByPlay.get(gid)) ??
			(await (idb.league as any).get("liveGamePlayByPlay", gid));
		if (!row?.looks) {
			return undefined;
		}
		// (In its season's real look - see replayRealLooks.ts.)
		const looks: ReplayLooks =
			__SPORT === "basketball"
				? await withRealLooks(row.looks, boxScore)
				: row.looks;
		const homeTid = boxScore.teams[0]?.tid;
		const teams = Object.fromEntries(
			await Promise.all(
				Object.entries(looks.teams).map(async ([tid, t]) => {
					const court = await resolveCourt(t.court);
					return [
						tid,
						{
							...t,
							court:
								Number(tid) === homeTid
									? await homeCourtForGame(court, boxScore)
									: court,
							...(t.stadium
								? { stadium: await resolveStadium(t.stadium) }
								: {}),
							// (Football's field gets them too.)
							...(__SPORT === "football" && Number(tid) === homeTid
								? {
										stadium: await homeCourtForGame(
											t.stadium ? await resolveStadium(t.stadium) : undefined,
											boxScore,
										),
									}
								: {}),
						},
					] as const;
				}),
			),
		);
		return { looks: { ...looks, teams } };
	} catch {
		return undefined;
	}
};
import { isAllStarTid } from "../../common/specialGames.ts";
import {
	collegeClassLabel,
	isSchoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { COLLEGE_RULES } from "../core/collegeLevel/sim.ts";
import {
	collegeBroadcastOf,
	collegeBugLine,
	collegeOwnLine,
} from "../core/collegeLevel/networks.ts";
import { addTourney } from "../core/collegeLevel/tourneyGames.ts";
import { updateRecordForGameResult } from "../../common/updateRecordForGameResult.ts";

const processInputs = (params: RouteParams<"liveGame">, ctxBBGM: any) => {
	const obj: {
		// The Live Games page's old address.
		all: boolean;
		fromAction: boolean;
		gid?: number;
		playByPlay?: unknown[];
		// A multiplayer follower watching someone else's live sim: the game record
		// travels in the payload (rather than being read from idb) so the view
		// doesn't depend on the separate changeset sync having landed it yet.
		boxScore?: any;
		mpFollower?: boolean;
		// A rewatch of a saved live game (not a fresh sim). Shows a "Replay" label
		// and doesn't set the live-sim-in-progress lock.
		replay?: boolean;
		// A replay opened at a play (see GameRecap): the events in by then.
		startAt?: number;
	} = {
		all: params.type === "all",
		fromAction: !!ctxBBGM.fromAction,
	};

	if (ctxBBGM.playByPlay !== undefined) {
		obj.gid = ctxBBGM.gidOneGame;
		obj.playByPlay = ctxBBGM.playByPlay;
		obj.boxScore = ctxBBGM.boxScore;
		obj.mpFollower = !!ctxBBGM.mpFollower;
		obj.replay = !!ctxBBGM.replay;
		if (obj.replay && typeof ctxBBGM.startAt === "number") {
			obj.startAt = ctxBBGM.startAt;
		}
	}

	return obj;
};

// IS THIS THE CHAMPIONSHIP? Drives the trophy at center court in the live-game
// graphic, and the confetti when the series ends.
//
// BOTH ARE FACTS ABOUT THE GAME BEING WATCHED, and the game record carries
// them: writeGameStats stamps `finals` on a final-round game and stores each
// side's series record as it stood after it. This used to be re-derived from
// the league as it is RIGHT NOW - the current phase, the current season's
// playoffSeries, whether the current round happens to be the last one - which
// gives the same answer only while the game is being played for the first
// time. Watch that same game back in replay and every one of those reads
// describes some other moment, so the trophy went missing from every finals
// rewatch. Reported from a live league.
//
// Pure, and takes only the game, which is the whole point.
export const championshipStakes = (game: {
	finals?: boolean;
	numGamesToWinSeries?: number;
	teams: [{ playoffs?: { won: number } }, { playoffs?: { won: number } }];
}): { finals: boolean; confetti: boolean } => {
	const finals = game.finals === true;
	return {
		finals,
		// The series ended here: one side reached the wins it needed, counting
		// this game. Only ever celebrated for the final round - winning a
		// semi-final is not a championship.
		confetti:
			finals &&
			game.numGamesToWinSeries !== undefined &&
			Math.max(
				game.teams[0].playoffs?.won ?? 0,
				game.teams[1].playoffs?.won ?? 0,
			) >= game.numGamesToWinSeries,
	};
};

// A school's national title game: the last game of the national tournament's
// bracket. Schools play no series, so their games carry no `finals` of the
// pros' (it brings the pros' trophy and colors to the floor with it).
const isNationalTitle = async (game: Game) => {
	if (
		!isSchoolTid(game.teams[0].tid) ||
		(game as { kind?: string }).kind !== "ncaa"
	) {
		return false;
	}
	const row = (await idb.merged.playoffSeries.getCollege(game.season)).find(
		(row) => row.college.kind === "ncaa",
	);
	const last = row?.series.at(-1);
	return (
		last?.length === 1 &&
		(last[0]!.gids as number[] | undefined)?.includes(game.gid) === true
	);
};

// Which round (from 0) a playoff game with no date is in, by its series.
const playoffRoundOf = async (game: Game) => {
	if (!game.playoffs || game.date !== undefined) {
		return;
	}
	const [a, b] = game.teams.map((t) => t.tid);
	const row = await idb.merged.playoffSeries.get(game.season);
	const round = row?.series.findLastIndex((series) =>
		series.some(({ home, away }) =>
			home.tid === a ? away?.tid === b : home.tid === b && away?.tid === a,
		),
	);
	return round === undefined || round < 0 ? undefined : round;
};

// WHICH COURT A LIVE-SIM SIDE IS DRAWN ON.
//
// Normally the team's own, found by tid. But a SYNTHETIC GAME'S tid IS AN
// ARRAY INDEX, NOT A TEAM: an intrasquad scrimmage numbers its two squads 0
// and 1, and an exhibition numbers its two sides the same way, so the lookup
// handed those games whatever courts the league's first two teams happen to
// own. The field report is a Cleveland scrimmage wearing Cleveland's logo and
// colors - which came from the override - on Boston's parquet, green key and
// TD Garden rails, which came from tid 1. Half one court, half another.
//
// An override is a synthetic game saying who its teams really are, so it
// settles the court too, INCLUDING saying there is not one (plain
// hardwood), never whatever floor tid 0 owns today.
export const liveSimCourt = ({
	override,
	teamCourt,
}: {
	override: TeamSeasonOverride | undefined;
	// The court belonging to the league team with this side's tid. Only read
	// when there is no override, because only then does the tid mean anything.
	teamCourt: CourtStyle | undefined;
}): CourtStyle | undefined => (override ? override.court : teamCourt);

export const boxScoreToLiveSim = async ({
	allStars,
	boxScore,
	confetti,
	playByPlay,
	teamSeasonOverrides,
}: {
	allStars: AllStars | undefined;
	boxScore: Game;
	confetti: boolean;
	playByPlay: unknown[];
	teamSeasonOverrides?: [TeamSeasonOverride, TeamSeasonOverride];
}) => {
	const otl = g.get("otl", "current");

	// Stats to set to 0
	const resetStatsPlayer = [...player.stats.raw];
	if (player.stats.byPos) {
		resetStatsPlayer.push(...player.stats.byPos);
	}
	const resetStatsTeam = [...team.stats.raw];
	if (team.stats.byPos) {
		resetStatsTeam.push(...team.stats.byPos);
	}

	const initialBoxScore: any = boxScore;

	// Each man's ratings, for the 3D game to play him by.
	if (__SPORT === "basketball" || __SPORT === "football") {
		try {
			// (As they were at tip-off, where the game kept them: the same men
			// on every device and every time - see courtRatings.ts.)
			// (A league-mate's live game being followed: its broadcast brings
			// them - see startLiveBroadcast. An exhibition game brings its own
			// too, played outside any league.)
			const sent: FrozenRatings | undefined = initialBoxScore.frozenRatings;
			delete initialBoxScore.frozenRatings;
			const frozen =
				sent ??
				(__SPORT === "basketball" && typeof initialBoxScore.gid === "number"
					? await frozenRatingsOf(initialBoxScore.gid)
					: undefined);
			// (How the device that simmed it stages a game: every device the
			// same way - see CourtSwitches.)
			if (frozen?.switches) {
				initialBoxScore.courtSwitches = frozen.switches;
			}
			// (And how much its league shot threes.)
			if (frozen?.era !== undefined) {
				initialBoxScore.courtEra = frozen.era;
			}
			const rated = frozen
				? thawRatings(frozen)
				: await courtRatingsFor(
						initialBoxScore.teams.flatMap((t: any) =>
							(t.players ?? []).map((p: any) => p.pid),
						),
						initialBoxScore.season ?? g.get("season"),
						__SPORT === "football" ? FIELD_RATING_KEYS : COURT_RATING_KEYS,
					);
			for (const t of initialBoxScore.teams) {
				for (const p of t.players ?? []) {
					if (rated[p.pid]) {
						p.courtRatings = rated[p.pid];
					}
				}
			}
		} catch (error) {
			// Cosmetic: without them, everybody plays the way he always did.
			console.error("Failed to load court ratings", error);
		}
	}

	// A college game (school tids): played by the college rules
	// (collegeLevel/sim.ts withCollegeRules), so it's shown by them too.
	const college = isSchoolTid(boxScore.teams[0].tid);

	if (__SPORT === "basketball") {
		resetStatsTeam.push("ba");

		initialBoxScore.elam = college
			? COLLEGE_RULES.elam
			: allStars
				? g.get("elamASG")
				: g.get("elam");
		initialBoxScore.elamOvertime = g.get("elamOvertime");
		// When a team is in the bonus, for the 3D score bug.
		initialBoxScore.foulsUntilBonus = college
			? COLLEGE_RULES.foulsUntilBonus
			: g.get("foulsUntilBonus");
	}
	const quarterLength = college
		? COLLEGE_RULES.quarterLength!
		: g.get("quarterLength");

	initialBoxScore.overtime = "";
	initialBoxScore.quarter = "";

	// Initialize quarterShort so there is something to display immediately
	initialBoxScore.quarterShort = bySport({
		baseball: "1",
		default:
			initialBoxScore.numPeriods === 0
				? "OT"
				: `${getPeriodName(initialBoxScore.numPeriods, true)}1`,
	});

	// Basketball clock is in seconds
	const clock = __SPORT === "basketball" ? quarterLength * 60 : quarterLength;
	initialBoxScore.time = formatClock(clock);
	initialBoxScore.gameOver = false;
	delete initialBoxScore.shootout;

	for (const i of [0, 1] as const) {
		const t = initialBoxScore.teams[i];

		// Fix records, taking out result of this game
		updateRecordForGameResult(t, initialBoxScore, otl, -1);

		const seasonRow = await setTeamInfo(
			t,
			i,
			allStars,
			initialBoxScore,
			teamSeasonOverrides?.[i],
		);
		// Attach the team's custom court style (basketball) so the live-game court
		// graphic can draw the home team's court.
		//
		// A SYNTHETIC GAME'S tid IS AN ARRAY INDEX, NOT A TEAM. An intrasquad
		// scrimmage numbers its two squads 0 and 1, and an exhibition numbers
		// its two sides the same way, so looking the court up by tid handed
		// those games whatever courts the league's first two teams happen to
		// own. The field report: a Cleveland scrimmage drawn with Cleveland's
		// logo and colors - which come from the override - on Boston's parquet,
		// green key and TD Garden rails, which came from tid 1. Half one court,
		// half another.
		//
		// An override is a synthetic game saying who its teams really are, so
		// it settles the court too, INCLUDING saying there is not one.
		if (__SPORT === "basketball") {
			const override = teamSeasonOverrides?.[i];
			let teamCourt: CourtStyle | undefined;
			let jerseySkins = override?.jerseySkins;
			let jerseyNow: string | undefined;
			let teamGear: TeamGear | undefined = override?.gear;
			// Only worth asking when the tid is a real team AND nothing has
			// already said otherwise - the lookup is the whole fault above.
			if (!override && t.tid >= 0) {
				try {
					const team = await idb.cache.teams.get(t.tid);
					jerseyNow = team?.jersey;
					// (A past season's, for a replay saved before replays kept
					// their own.)
					const look = teamLookThen({
						team,
						row: seasonRow,
						rows:
							boxScore.season < g.get("season")
								? await idb.merged.teamSeasons.getAll({ tid: t.tid })
								: [],
						season: boxScore.season,
						currentSeason: g.get("season"),
					});
					teamCourt = look.court;
					jerseySkins = look.jerseySkins;
					// (This season's games only: a replay keeps its own, and an
					// older game with none kept wears none.)
					teamGear = look.gear;
				} catch {
					// Court styling is cosmetic; fall back to defaults.
				}
			}
			// (Its uploaded pictures filled in, to draw - and at home, its own
			// version's pictures and the league's decals for the game laid on
			// it.)
			t.court = await resolveCourt(liveSimCourt({ override, teamCourt }));
			// The All-Star game: its own uniforms and floor, if Real Team Info
			// gave the league them (see allStarSideLook).
			if (allStars && !override) {
				const look = await allStarSideLook(i === 0);
				if (look.court) {
					t.court = look.court;
				}
				if (look.jerseySkins) {
					t.jerseySkins = look.jerseySkins;
				}
			}
			if (i === 0) {
				t.court = await homeCourtForGame(t.court, boxScore);
			}
			// What the team wears in the 3D game: the jersey it wore that
			// season, or the one it has made its own now, and its uniforms
			// drawn from pictures.
			const jersey = seasonRow?.jersey ?? jerseyNow;
			if (jersey !== undefined) {
				t.jersey = jersey;
			}
			if (jerseySkins !== undefined) {
				t.jerseySkins = jerseySkins;
			}
			// Its own gear (Team Gear), as it is now.
			if (teamGear) {
				t.gear = teamGear;
			}
		}
		// Football: the team's home stadium, helmet and uniforms drawn from
		// pictures for the 3D game, as it has set them - a real team's only,
		// for the reason above.
		if (__SPORT === "football" && !teamSeasonOverrides?.[i] && t.tid >= 0) {
			try {
				const team = await idb.cache.teams.get(t.tid);
				if (team?.stadium) {
					t.stadium = await resolveStadium(team.stadium);
				}
				if (team?.helmet) {
					t.helmet = team.helmet;
				}
				if (team?.jerseySkins !== undefined) {
					t.jerseySkins = team.jerseySkins;
				}
			} catch {
				// Cosmetic; the 3D game picks its own.
			}
		}
		// (And at home, its own version's pictures and the league's decals for
		// the game laid on its field.)
		if (__SPORT === "football" && i === 0) {
			t.stadium = await homeCourtForGame(t.stadium, boxScore);
		}
		t.ptsQtrs = [];

		for (const stat of resetStatsTeam) {
			if (Object.hasOwn(t, stat)) {
				t[stat] = 0;
			}
		}

		// Special reset of shootout stats to undefined, since that is used in the UI to identify if we're in a shootout yet
		delete t.sPts;
		delete t.sAtt;

		for (let j = 0; j < t.players.length; j++) {
			const p = t.players[j];

			// Fix for players who were hurt this game - don't show right away! And handle players playing through an injury who were injured again.
			if (p.injury.newThisGame) {
				p.injury = p.injuryAtStart
					? {
							...p.injuryAtStart,
							playingThrough: true,
						}
					: {
							type: "Healthy",
							gamesRemaining: 0,
						};
			}

			for (const stat of resetStatsPlayer) {
				if (Object.hasOwn(p, stat)) {
					p[stat] = 0;
				}
			}
		}
	}
	makeAbbrevsUnique(initialBoxScore.teams);

	// For FBGM, build up scoringSummary from events, to handle deleting a score due to penalty
	if (
		bySport({
			baseball: true,
			basketball: false,
			football: true,
			hockey: true,
		})
	) {
		initialBoxScore.scoringSummary = [];
	}

	if (STARTING_NUM_TIMEOUTS !== undefined) {
		// (An engine with more of them says so before the game starts. Otherwise
		// the first time they're said is when one has been used.)
		const said = (playByPlay as any[]).find(({ type }) => type === "timeouts");
		const timeouts = Math.max(STARTING_NUM_TIMEOUTS, ...(said?.timeouts ?? []));
		for (const t of initialBoxScore.teams) {
			t.timeouts = timeouts;
			t.startingTimeouts = timeouts;
		}
	}

	return {
		confetti,
		events: playByPlay,
		initialBoxScore,
		otl,
		quarterLength,
	};
};

// The game as the live game page starts it - its play-by-play and the box
// score it plays into, made just as load does below - for whatever wants it
// before the page does: the 3D court staged while this device is asked
// whether to watch a league-mate's game (see liveFollowPreview).
export const liveSimOf = async (playByPlay: unknown[], boxScore: Game) => {
	let allStars;
	if (isAllStarTid(boxScore.teams[0].tid)) {
		allStars = await idb.merged.allStars.get(boxScore.season);
		if (!allStars) {
			return undefined;
		}
	}
	const { finals, confetti } = championshipStakes(boxScore);
	const nationalTitle = await isNationalTitle(boxScore);
	const out = await boxScoreToLiveSim({
		allStars,
		boxScore,
		confetti,
		playByPlay,
	});
	(out.initialBoxScore as any).finals = finals;
	if (nationalTitle) {
		(out.initialBoxScore as any).nationalTitle = true;
	}
	return out;
};

// THE COLLEGE BROADCAST'S LEAD-IN (court3d/LeadIn.tsx): each school's
// conference by its abbreviation, home first, and each man's class
// ("FR" to "5TH") that season, for the starters' bars.
const collegeLeadIn = async (
	boxScore: {
		season: number;
		teams: { tid: number; players?: { pid: number }[] }[];
	},
	// A neutral floor's (see GameSite).
	site: GameSite | undefined,
) => {
	const confs = g.get("collegeConfs") ?? [];
	const confOf = async (tid: number) => {
		const s = await idb.cache.schools.get(sidOfTid(tid));
		return s ? confs.find((c) => c.cid === s.cid)?.abbrev : undefined;
	};
	const classes: Record<number, string> = {};
	for (const t of boxScore.teams) {
		for (const { pid } of t.players ?? []) {
			const p = await idb.cache.players.get(pid);
			const label = p?.school
				? collegeClassLabel({ collegeYear0: p.school.year0 }, boxScore.season)
				: "";
			if (label) {
				classes[pid] = label;
			}
		}
	}
	// Where it's played, as a network's lead-in writes it: a neutral floor's
	// building and town, or the home school's (its venue, as broadcasts name
	// it - School Info's).
	let where: { arena?: string; city?: string; state?: string } | undefined;
	if (site) {
		where = {
			...(site.arena ? { arena: site.arena } : {}),
			city: site.city,
			...(site.state ? { state: site.state } : {}),
		};
	} else {
		const home = await idb.cache.schools.get(sidOfTid(boxScore.teams[0]!.tid));
		if (home?.venue) {
			const city = home.venue.city ?? home.location?.city;
			const state = home.venue.state ?? home.state;
			where = {
				arena: home.venue.name,
				...(city ? { city } : {}),
				...(state ? { state } : {}),
			};
		}
	}
	return {
		confs: [
			await confOf(boxScore.teams[0]!.tid),
			await confOf(boxScore.teams[1]!.tid),
		],
		classes,
		...(where ? { site: where } : {}),
	};
};

// A game's page, from its play-by-play and its row: what it plays, and all
// that goes with it. Undefined: an All-Star Game whose teams are gone.
// (Every picture of a live game is from here, the smaller ones on today's page
// too - see the worker api's getLiveGame - so that each has all of it.)
export const loadLiveGame = async ({
	gid,
	playByPlay,
	boxScore: sent,
	replay,
	startAt,
}: {
	gid: number;
	playByPlay: unknown[];
	// (See processInputs.)
	boxScore?: any;
	replay?: boolean;
	startAt?: number;
}) => {
	// A multiplayer follower gets the game record in the broadcast payload, so
	// it doesn't have to wait for the separate changeset sync to land the game
	// row before it can render the live sim. Everyone else reads it from idb.
	const boxScoreRaw = sent ?? (await idb.merged.games.get(gid));

	if (!boxScoreRaw) {
		throw new Error("Invalid gid");
	}

	// Copy because boxScoreToLiveSim modifies the box score. The broadcast
	// payload's box score is already a copy.
	const boxScore: Game = sent ?? helpers.deepCopy(boxScoreRaw);

	const allStarGame = isAllStarTid(boxScore.teams[0].tid);
	let allStars;

	if (allStarGame) {
		// That season's, for a rewatched old All-Star game.
		allStars = await idb.merged.allStars.get(boxScore.season);

		if (!allStars) {
			return undefined;
		}
	}

	const { finals, confetti } = championshipStakes(boxScore);
	const nationalTitle = await isNationalTitle(boxScore);

	// The season series and the standings, for the gamecast (see
	// liveGameInfo.ts) - read before boxScoreToLiveSim empties the box
	// score, and cosmetic, so never in the way of the game.
	let info;
	if (__SPORT === "basketball" && !allStarGame) {
		try {
			info = await gamecastInfo(boxScore);
		} catch {
			// The cards just don't show.
		}
	}

	const out = await boxScoreToLiveSim({
		allStars,
		boxScore,
		confetti,
		playByPlay,
	});
	(out.initialBoxScore as any).finals = finals;
	if (nationalTitle) {
		(out.initialBoxScore as any).nationalTitle = true;
	}
	// The league's real game ball that season, if it has one (see
	// common/realBall.ts).
	const ball = realBallOf(leagueBalls(), boxScore.season);
	if (ball) {
		(out.initialBoxScore as any).ball = ball;
	}
	// And, a title game, its trophy's shape (see common/realTrophyShapes.ts).
	const trophyShape = finals
		? realTrophyShapeOf(leagueTrophyShapes(), boxScore.season)
		: undefined;
	if (trophyShape) {
		(out.initialBoxScore as any).trophyShape = trophyShape;
	}
	// Football: under the lights for the title game, or two of the
	// league's better teams; in the afternoon otherwise.
	if (__SPORT === "football" && !allStarGame) {
		(out.initialBoxScore as any).primeTime =
			finals ||
			(await primeTimeFor(boxScore.season, [
				boxScore.teams[0].tid,
				boxScore.teams[1].tid,
			]));
	}
	if (info) {
		(out.initialBoxScore as any).gamecast = info;
	}
	// The broadcast's own score bug, if it has one: a national network's
	// (see nationalBroadcastOf), or the teams' (see scoreBugForGame).
	// A college game: never the pro networks, but one of the college
	// networks a School Info file lists (collegeLevel/networks.ts).
	const collegeGame = isSchoolTid(boxScore.teams[0].tid);
	const national = collegeGame
		? await collegeBroadcastOf(boxScore as any)
		: await nationalBroadcastOf(boxScore);
	// A rewatch: how everyone looked that night, for the 3D court (see
	// looksThatNight) - and the teams' own bugs as it shows them.
	const then = replay ? await looksThatNight(gid, boxScore) : undefined;
	const replayBugs =
		replay && __SPORT === "basketball"
			? await replayTeamBugs(boxScore, then?.looks)
			: undefined;
	(out.initialBoxScore as any).scoreBug = await resolveScoreBug(
		national?.scoreBug ?? (await scoreBugOfGame(boxScore.teams, replayBugs)),
	);
	// A college game's bug: what kind of game it is
	// (collegeLevel/networks.ts). (Each side's Top 25 rank going in is
	// the game's own: teams[].rank.)
	if (collegeGame) {
		try {
			const ib = out.initialBoxScore as any;
			ib.bugLine = await collegeBugLine(boxScore as any);
			// Its network's lead-in bars, if the file gives it any - over
			// the matchup bar, the game's own line, if it has one.
			if (national?.leadIn) {
				ib.leadInBars = await resolveLeadInBars(national.leadIn);
				ib.leadInTitle = await collegeOwnLine(boxScore as any);
			}
		} catch (error) {
			console.error(error);
		}
		// Its line for the header, the efficiency ratings' (the one the
		// schedule and scores bar quoted), never the pro total's math.
		await putCollegeLine(out.initialBoxScore as any, boxScore);
		// A tournament game's tournament, region and round (the header,
		// the recap), each side's seed (by its name everywhere, in its
		// Top 25 rank's place).
		await addTourney(out.initialBoxScore as any);
	}
	// A pro game's broadcast's lead-in (court3d/LeadIn.tsx): a
	// national network's own bars, if the file gives it any (a team's
	// own broadcast's come with its bug - see ScoreBugStyle.leadIn) -
	// and where it's played, as they write it: the home team's
	// building and town (Team Info's venue).
	if (!collegeGame && __SPORT === "basketball") {
		try {
			const ib = out.initialBoxScore as any;
			if (national?.leadIn) {
				ib.leadInBars = await resolveLeadInBars(national.leadIn);
			}
			const homeTeam = await idb.cache.teams.get(boxScore.teams[0].tid);
			const venue = homeTeam?.venue;
			// (And the city it is in, from the air: see cityPlay.ts.)
			if (homeTeam && !boxScore.neutralSite) {
				ib.cityFilm = cityFilmOf(homeTeam, venue?.city, boxScore, {
					numGames: g.get("numGames", boxScore.season),
					round: await playoffRoundOf(boxScore),
				});
			}
			if (venue) {
				ib.leadIn = {
					site: {
						arena: venue.name,
						...(venue.city ? { city: venue.city } : {}),
						...(venue.state ? { state: venue.state } : {}),
					},
				};
			}
		} catch (error) {
			console.error(error);
		}
	}
	// Or each team's own, for the viewer to pick from.
	if (!national && !collegeGame && __SPORT === "basketball") {
		(out.initialBoxScore as any).localBroadcasts = await localBroadcastsOfGame(
			boxScore.teams,
			replayBugs,
		);
	}
	// And its logo, for the header. (Not a college game's: its score
	// bug and lead-in carry the network.)
	if (national && !collegeGame && __SPORT === "basketball") {
		try {
			(out.initialBoxScore as any).national = await nationalTag(national);
		} catch {}
		// And what the boards round the floor show on its games.
		if (national.arenaAds) {
			try {
				(out.initialBoxScore as any).boardAds = await resolveArenaAds(
					national.arenaAds,
				);
			} catch (error) {
				console.error(error);
			}
		}
	}

	// A rewatch of a saved game: flag it and build a small "2026 Playoffs" /
	// "2026 Regular Season" label for the header.
	let arenaThen: ArenaLooks | undefined;
	let looksThen: ReplayLooks | undefined;
	if (replay) {
		(out.initialBoxScore as any).replay = true;
		if (startAt !== undefined) {
			(out as any).startAt = startAt;
		}
		const tourney: string | undefined = (out.initialBoxScore as any).tourney;
		const label = tourney
			? `${boxScore.season} ${tourney}`
			: boxScore.playoffs
				? `${boxScore.season} Playoffs`
				: `${boxScore.season} Regular Season`;
		(out.initialBoxScore as any).replayLabel = label;
		// How everyone looked that night, for the 3D court.
		if (then) {
			(out.initialBoxScore as any).replayLooks = then.looks;
			arenaThen = then.looks.arena;
			looksThen = then.looks;
		}
	}
	// The hand each man shoots and dribbles with, where it is known.
	if (__SPORT === "basketball") {
		try {
			await putHands(out.initialBoxScore as any, looksThen, boxScore.season);
		} catch (error) {
			// Cosmetic: without them, everybody's by chance.
			console.error("Failed to load hands", error);
		}
	}
	// The home team's building, for the 3D court: as it was that night
	// on a replay that kept it, otherwise as of the game's season.
	(out.initialBoxScore as any).arena =
		arenaThen ??
		(await takeArenaLooks(
			boxScore.teams[0].tid,
			boxScore.season,
			boxScore.site,
			// (A replay that kept none: its name and its banners' style its
			// season's, as Apply Team Info has them.)
			replay && __SPORT === "basketball"
				? await replayBuilding(boxScore.teams[0].tid, boxScore.season)
				: {},
			boxScore.teams[1].tid,
		));

	// A neutral floor with the two teams' logos on it (see
	// CourtTeamSlot): this game's, painted in.
	const arena = (out.initialBoxScore as any).arena as ArenaLooks | undefined;
	if (arena?.site?.court?.teamSlots?.length) {
		try {
			const decals = await siteTeamDecals(arena.site, boxScore);
			(out.initialBoxScore as any).arena = {
				...arena,
				site: { ...arena.site, court: { ...arena.site.court, decals } },
			};
		} catch {
			// Cosmetic: the floor without them.
		}
	}

	// The college broadcast's lead-in (court3d/LeadIn.tsx).
	if (collegeGame && __SPORT === "basketball") {
		try {
			(out.initialBoxScore as any).leadIn = await collegeLeadIn(
				out.initialBoxScore as any,
				boxScore.site,
			);
		} catch (error) {
			console.error("Failed to load the lead-in", error);
		}
	}

	// A college game: the page is on the college side of the header
	// switch (its scores bar and ticker the school's).
	return isSchoolTid(boxScore.teams[0].tid)
		? { ...out, college: true as const }
		: out;
};

// The game this device is following, for the picture on today's page (ui
// LiveGame/AllLive.tsx): as its own page would have it, and where it is on the
// league's clock.
export const followedLiveGame = async () => {
	const payload = getFollowedBroadcastPayload();
	if (!payload) {
		return undefined;
	}
	const game = await loadLiveGame({
		gid: payload.gid,
		playByPlay: payload.playByPlay,
		// (loadLiveGame empties it to play into.)
		boxScore: helpers.deepCopy(payload.boxScore),
	});
	const watch = followedClockWatch();
	return {
		gid: payload.gid,
		game,
		watch: watch?.gid === payload.gid ? watch : undefined,
	};
};

export default defineView({
	id: "liveGame",
	processInputs,
	load: async ({ inputs, updateEvents }) => {
		const redirectToMenu = {
			redirectUrl: helpers.leagueUrl(["daily_schedule"]),
		};

		// (Where the Live Games page was: today's page has them now.)
		if (inputs.all) {
			return { redirectUrl: helpers.leagueUrl(["daily_schedule", "live"]) };
		}

		// A follower already parked on this page can miss the navigation that
		// carries a new broadcast's payload (same-URL refreshes can be dropped by
		// the view queue), leaving it replaying the PREVIOUS game's props. The sync
		// layer caches the followed broadcast's payload, so a plain load of this
		// page (or an explicit "mpLiveBroadcast" refresh from the recovery effect)
		// can serve the current broadcast without the navigation.
		let { gid, playByPlay } = inputs;
		let inputBoxScore = inputs.boxScore;
		if (
			(playByPlay === undefined || playByPlay.length === 0) &&
			(updateEvents.has("firstRun") || updateEvents.has("mpLiveBroadcast"))
		) {
			const payload = getFollowedBroadcastPayload();
			if (payload) {
				gid = payload.gid;
				playByPlay = payload.playByPlay;
				// boxScoreToLiveSim mutates the box score in place, so hand it a copy -
				// a later load of this page needs the cached one pristine.
				inputBoxScore = helpers.deepCopy(payload.boxScore);
			}
		}

		if (
			updateEvents.has("firstRun") &&
			!inputs.fromAction &&
			(playByPlay === undefined || playByPlay.length === 0)
		) {
			return redirectToMenu;
		}

		if (
			gid !== undefined &&
			playByPlay !== undefined &&
			playByPlay.length > 0
		) {
			return (
				(await loadLiveGame({
					gid,
					playByPlay,
					boxScore: inputBoxScore,
					replay: inputs.replay,
					startAt: inputs.startAt,
				})) ?? redirectToMenu
			);
		}
	},
});
