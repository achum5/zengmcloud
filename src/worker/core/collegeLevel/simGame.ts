import g from "../../util/g.ts";
import type { GamesOut } from "../../../common/types.ts";
import type {
	CollegeSides,
	CollegeSimTuning,
} from "../GameSim.basketball/index.ts";

// ONE COLLEGE GAME, PLAYED: the same code on the game's own worker and on
// the college games' second worker (src/collegeSim), so a game comes out the
// same wherever it is played. The college rules are already in g wherever
// this runs (withCollegeRules, or the helper's copy of g). What comes back
// is the game sim's result as the pro writer takes it (writeGameStats.ts
// gameSimToBoxScore), less what it never reads.

export type CollegeGameToPlay = {
	gid: number;
	day: number;
	neutralSite?: boolean;
	// Two teams from processTeam (loadTeams.ts), home first.
	teams: [unknown, unknown];
	// Played with every play kept: a game the night's recap video cuts
	// (recapReels.ts). Generating them rolls no dice, so the game comes out
	// the same either way.
	playByPlay?: true;
};

export type PlayedCollegePlayer = {
	id: number;
	name: string;
	pos: string;
	stat: Record<string, number>;
	skills: string[];
	injury: {
		type: string;
		gamesRemaining: number;
		// The days he's out and the games they take in, as shown.
		daysRemaining?: number;
		gamesOut?: GamesOut;
		newThisGame?: boolean;
		// Played hurt (BBGM's Play Through Injuries): the box score says so,
		// and a new injury keeps the old one's (writePlayerStats).
		playingThrough?: boolean;
	};
	injuryAtStart?: unknown;
	jerseyNumber?: string;
	newInjury: boolean;
};

export type PlayedCollegeTeam = {
	id: number;
	ovr: number;
	won: number;
	lost: number;
	tied: number;
	otl: number;
	stat: Record<string, any>;
	playerFeat?: boolean;
	player: PlayedCollegePlayer[];
};

export type PlayedCollegeGame = {
	gid: number;
	day: number;
	overtimes: number;
	numPlayersOnCourt: number;
	neutralSite?: boolean;
	team: [PlayedCollegeTeam, PlayedCollegeTeam];
	clutchPlays: { text: string }[];
	flow?: unknown;
	shifts?: unknown[];
	onFloor?: unknown[];
	timeline?: unknown;
	scoringSummary?: unknown;
	// Only for a game watched live (live.ts) or cut for the night's recap
	// video (recapReels.ts): every play, as the live game page and the 3D
	// court read a pro game's.
	playByPlay?: unknown[];
	// Played live on somebody's screen: its row keeps when everything in its
	// box score happened (game/writeGameStats.ts).
	shownLive?: boolean;
};

// College players' three-point composites sit about 0.24-0.28 below pros' all
// the way up the spread (0.26 vs 0.50 at the median, 0.41 vs 0.64 at the
// 90th percentile, top 9 of every roster), so the pro sim's cut-offs leave
// most of them taking almost no threes. Deciding who shoots threes as if
// he were this much better (not quite the whole gap, with the college
// threePointTendencyFactor on top, sim.ts) gives the D1 mix: about 40% of
// shots, shooters take most of theirs from three, bigs few, and nobody only
// threes. Whether a three goes in still uses his own rating.
export const COLLEGE_THREE_TENDENCY_SHIFT = 0.25;

// The NCAA shot clock (the pro one is 24).
export const COLLEGE_SHOT_CLOCK = 30;

// Checked against real D1 2025-26 (every team's totals, 9,952 players' lines)
// over a simmed college season, 12-08 and 1-2.
export const COLLEGE_TUNING: CollegeSimTuning = {
	// Real 2025-26 players in a real players league shot, in D1, 72% rated
	// under 35, 78% at 45-54, 81% at 55-59, 84% at 60-64: the pro line for
	// good shooters, a floor under the weak ones (most college players' FT
	// ratings are far below pros'). League-wide 72%, as D1.
	ftFloor: [0.65, 0.3],
	// Free throws 15.6 -> 20.2 a team game (D1 20.5) without too many fouls.
	shootingFoulFactor: 1.84,
	// Pro composites run 0.2 higher than college ones at the median, so at
	// the pro sim's powers the top man took far too many: rebounds p90 7.7
	// and p10 1.3 a game (D1 6.3, 1.9), assists p90 4.8 (D1 3.5). Blocks
	// were a little too even. Usage: a school's pro prospect stands further
	// above his teammates than a pro star above his (non-pros were made 4
	// worse, 12-08), and took 20+ shots a game (scoring p99 23, max 32; D1
	// 20, 26).
	pickShift: { passing: 0.4, rebounding: 0.26, blocking: -0.04, usage: 0.055 },
	// The starters' five 137 of the 200 minutes, 32 the 90th percentile (D1 32).
	playsTheBest: 0.38,
	// ... and as tired as D1's shooting has them.
	fatigueScale: 1.3,
	// The same inside the arc, where they sit 0.15-0.25 below the pros': shots
	// from the places pros take them (of D1's twos about 3 in 5 are layups and
	// dunks), and two-pointers at D1's 52%. Jumpers from in between need it most:
	// that is where a college man's rating is furthest below a pro's.
	twoShift: { atRim: 0.07, lowPost: 0.11, midRange: 0.25 },
	threeTendencyShift: COLLEGE_THREE_TENDENCY_SHIFT,
};

// What a college game hands the game sim on top of the college rules in g
// (sim.ts COLLEGE_RULES).
export const COLLEGE_SIM_OPTIONS: {
	shotClock: number;
	college: CollegeSides;
} = {
	shotClock: COLLEGE_SHOT_CLOCK,
	college: [COLLEGE_TUNING, COLLEGE_TUNING],
};

type GameSimClass = new (options: any) => { run: () => any };

export const playCollegeGame = (
	GameSim: GameSimClass,
	game: CollegeGameToPlay,
	injuryRate: number,
	playByPlay = false,
): PlayedCollegeGame => {
	const result = new GameSim({
		gid: game.gid,
		day: game.day,
		teams: game.teams,
		doPlayByPlay: playByPlay,
		homeCourtFactor: 1,
		neutralSite: !!game.neutralSite,
		allStarGame: false,
		baseInjuryRate: injuryRate,
		...COLLEGE_SIM_OPTIONS,
	}).run();
	return {
		gid: game.gid,
		day: game.day,
		overtimes: result.overtimes,
		numPlayersOnCourt: result.numPlayersOnCourt,
		...(game.neutralSite ? { neutralSite: true } : {}),
		team: result.team.map((t: any) => ({
			id: t.id,
			ovr: t.ovr,
			won: t.won,
			lost: t.lost,
			tied: t.tied,
			otl: t.otl,
			stat: t.stat,
			...(t.playerFeat ? { playerFeat: true } : {}),
			player: t.player.map((p: any) => ({
				id: p.id,
				name: p.name,
				pos: p.pos,
				stat: p.stat,
				skills: p.skills,
				injury: {
					type: p.injury.type,
					gamesRemaining: p.injury.gamesRemaining,
					...(p.injury.daysRemaining !== undefined
						? { daysRemaining: p.injury.daysRemaining }
						: {}),
					...(p.injury.gamesOut ? { gamesOut: p.injury.gamesOut } : {}),
					...(p.injury.playingThrough ? { playingThrough: true } : {}),
				},
				...(p.injuryAtStart ? { injuryAtStart: p.injuryAtStart } : {}),
				jerseyNumber: p.jerseyNumber,
				newInjury: !!p.newInjury,
			})),
		})) as [PlayedCollegeTeam, PlayedCollegeTeam],
		clutchPlays: result.clutchPlays ?? [],
		flow: result.flow,
		shifts: result.shifts,
		onFloor: result.onFloor,
		timeline: result.timeline,
		scoringSummary: result.scoringSummary,
		...(playByPlay ? { playByPlay: result.playByPlay } : {}),
	};
};

// What the second worker is sent: games to play, and g as it is with the
// college rules in (only when it changed since the last job).
export type CollegeSimJob = {
	id: number;
	attrs?: Record<string, unknown>;
	injuryRate: number;
	games: CollegeGameToPlay[];
};

// What it answers: games played, or why it couldn't play them (then they
// are played on the game's own worker at once, not after a wait). And, once,
// that it's up, so one that never comes up isn't waited on again
// (helper.ts).
export type CollegeSimReply =
	| {
			id: number;
			played: PlayedCollegeGame[];
			error?: undefined;
	  }
	| {
			id: number;
			played?: undefined;
			error: string;
	  };
export type CollegeSimMessage = CollegeSimReply | { up: true };

// The second worker's side of the channel (src/collegeSim). `around` is for
// a test that serves in the game's own worker, where g has to have the
// college rules put in and taken out again (withCollegeRules); the second
// worker keeps the copy of g it is sent.
export const serveCollegeSim = (
	port: MessagePort,
	GameSim: GameSimClass,
	around?: <T>(run: () => T) => T,
	onClose?: () => void,
) => {
	port.onmessage = (event) => {
		const job = event.data as CollegeSimJob | { close: true };
		if ("close" in job) {
			port.close();
			onClose?.();
			return;
		}
		if (job.attrs && !around) {
			for (const [key, value] of Object.entries(job.attrs)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		}
		const play = () =>
			job.games.map((game) =>
				playCollegeGame(GameSim, game, job.injuryRate, !!game.playByPlay),
			);
		let reply: CollegeSimReply;
		try {
			reply = {
				id: job.id,
				played: around ? around(play) : play(),
			};
		} catch (error) {
			reply = {
				id: job.id,
				error:
					error instanceof Error
						? (error.stack ?? `${error.name}: ${error.message}`)
						: String(error),
			};
		}
		port.postMessage(reply satisfies CollegeSimMessage);
	};
	port.postMessage({ up: true } satisfies CollegeSimMessage);
};
