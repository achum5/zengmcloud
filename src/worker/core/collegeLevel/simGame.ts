import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeGameFlow,
} from "../../../common/collegeTypes.ts";
import g from "../../util/g.ts";
import { encodeOnFloor, encodeShifts } from "../../util/gameShifts.ts";
import { encodeShiftSecs, encodeTimeline } from "../../util/gameTimeline.ts";

// ONE COLLEGE GAME, PLAYED: the same code on the game's own worker and on
// the college games' second worker (src/collegeSim, helper.ts), so a game
// comes out the same wherever it is played. The college rules are already
// in g wherever this runs (withCollegeRules, or the helper's copy of g).
// What comes back is only what sim.ts saves.

export type CollegeGameToPlay = {
	gid: number;
	day: number;
	neutralSite?: boolean;
	// Two teams from processTeam (loadTeams.ts), home first.
	teams: [unknown, unknown];
};

export type PlayedCollegePlayer = {
	id: number;
	name: string;
	pos: string;
	// COLLEGE_BOX_STATS order.
	stats: number[];
	gamesRemaining: number;
	newInjury: boolean;
};

export type PlayedCollegeTeam = {
	id: number;
	pts: number;
	ptsQtrs: number[];
	// COLLEGE_TEAM_STATS order.
	stats: number[];
	players: PlayedCollegePlayer[];
};

export type PlayedCollegeGame = {
	gid: number;
	overtimes: number;
	teams: [PlayedCollegeTeam, PlayedCollegeTeam];
	flow: CollegeGameFlow;
};

const flowOf = (result: any): CollegeGameFlow => {
	const flow: CollegeGameFlow = {
		numPlayersOnCourt: result.numPlayersOnCourt,
	};
	const shifts = encodeShifts(result.shifts ?? [], result.numPlayersOnCourt);
	if (shifts.length > 0) {
		flow.shifts = shifts;
		flow.shiftSecs = encodeShiftSecs(
			result.shifts ?? [],
			result.numPlayersOnCourt,
		);
		if (result.onFloor?.length > 0) {
			flow.onFloor = encodeOnFloor(result.onFloor);
		}
	}
	if (result.timeline) {
		const { stints, scoring, scorers, periodEnds } = encodeTimeline(
			result.timeline,
		);
		if (stints.length > 0) {
			flow.stints = stints;
			flow.scoring = scoring;
			flow.periodEnds = periodEnds;
			if (scorers.some((code) => code >= 0)) {
				flow.scorers = scorers;
			}
		}
	}
	const pmBa: number[] = [];
	for (const t of result.team) {
		for (const p of t.player) {
			if ((p.stat.min ?? 0) > 0) {
				pmBa.push(p.id, p.stat.pm ?? 0, p.stat.ba ?? 0);
			}
		}
	}
	flow.pmBa = pmBa;
	return flow;
};

// College players' three-point composites sit about 0.24 below pros' all
// the way up the spread (0.26 vs 0.50 at the median, 0.41 vs 0.64 at the
// 90th percentile, top 9 of every roster), so the pro sim's cut-offs leave
// most of them taking almost no threes. Deciding who shoots threes as if
// he were this much better (not quite the whole gap, with the college
// threePointTendencyFactor on top, sim.ts) gives the D1 mix: about 40% of
// shots, shooters take most of theirs from three, bigs few, and nobody only
// threes. Whether a three goes in still uses his own rating.
export const COLLEGE_THREE_TENDENCY_SHIFT = 0.2;

// The NCAA shot clock (the pro one is 24).
export const COLLEGE_SHOT_CLOCK = 30;

type GameSimClass = new (options: any) => { run: () => any };

export const playCollegeGame = (
	GameSim: GameSimClass,
	game: CollegeGameToPlay,
	injuryRate: number,
): PlayedCollegeGame => {
	const result = new GameSim({
		gid: game.gid,
		day: game.day,
		teams: game.teams,
		doPlayByPlay: false,
		homeCourtFactor: 1,
		neutralSite: !!game.neutralSite,
		allStarGame: false,
		baseInjuryRate: injuryRate,
		threePointTendencyShift: COLLEGE_THREE_TENDENCY_SHIFT,
		shotClock: COLLEGE_SHOT_CLOCK,
	}).run();
	return {
		gid: game.gid,
		overtimes: result.overtimes,
		teams: result.team.map((t: any) => ({
			id: t.id,
			pts: t.stat.pts,
			ptsQtrs: t.stat.ptsQtrs,
			stats: COLLEGE_TEAM_STATS.map((key) => t.stat[key] ?? 0),
			players: t.player.map((p: any) => ({
				id: p.id,
				name: p.name,
				pos: p.pos,
				stats: COLLEGE_BOX_STATS.map((key) => p.stat[key] ?? 0),
				gamesRemaining: p.injury.gamesRemaining,
				newInjury: !!p.newInjury,
			})),
		})) as [PlayedCollegeTeam, PlayedCollegeTeam],
		flow: flowOf(result),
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

export type CollegeSimReply = {
	id: number;
	played: PlayedCollegeGame[];
};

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
			job.games.map((game) => playCollegeGame(GameSim, game, job.injuryRate));
		const reply: CollegeSimReply = {
			id: job.id,
			played: around ? around(play) : play(),
		};
		port.postMessage(reply);
	};
};
