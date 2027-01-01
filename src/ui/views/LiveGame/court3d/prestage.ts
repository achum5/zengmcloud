import {
	courtRosterOf,
	courtTeamsOf,
	introKindOf,
	seasonOf,
	stakesOf,
} from "./courtInput.ts";
import { type ClipLines, dropStagedCourt, stageCourt } from "./stageCourt.ts";
import { switchesOf } from "./switches.ts";
import { gameBowlKey, homeLeftOf } from "./neutralSite.ts";
import { fetchBowlAhead } from "./bowlData.ts";
import { gpuHere } from "./gpu/setting.ts";
import type { CourtInput } from "./director.ts";

// A LEAGUE-MATE'S LIVE GAME, STAGED WHILE THIS DEVICE IS ASKED WHETHER TO
// WATCH IT. A phone takes the better part of a minute to stage a whole game,
// and it used to start only once "Watch" was tapped and the page was up -
// so whoever watched sat on the warm-ups while the game they had said yes to
// went on without them. Staged from the same box score and play-by-play the
// page will start it from (see the worker's liveFollowPreview), read the same
// way the court reads them (courtInput.ts), it is the very staging the court
// then asks for (see stageCourt's keeping) - ready, or that much nearer.
//
// (`lines`: only the part of the game they are in - a recap's plays, staged
// ahead of their turn: see the Nightly Recap.)
// The game as its page stages it, read off the box score the same way (see
// courtInput.ts) - and, of a saved replay, staged ahead the same way (see
// ahead.ts).
export const courtInputOf = (
	events: any[],
	boxScore: any,
	gender: "female" | "male" | undefined,
): CourtInput => {
	const raw = courtTeamsOf(boxScore?.teams, boxScore?.replayLooks);
	return {
		events,
		players: courtRosterOf(raw[1], raw[0]),
		gid: boxScore?.gid,
		gender,
		intro: introKindOf(boxScore?.playoffs),
		stakes: stakesOf({
			playoffs: boxScore?.playoffs,
			finals: boxScore?.finals,
			numGamesToWinSeries: boxScore?.numGamesToWinSeries,
			gameOver: boxScore?.gameOver,
			won: boxScore?.won,
			teams: boxScore?.teams,
			season: boxScore?.season,
			nationalTitle: boxScore?.nationalTitle,
		}),
		season: seasonOf(boxScore),
		...homeLeftOf(raw[0], boxScore),
		// (Staged the way the device that simmed it stages a game, as the
		// court does - see switches.ts.)
		...switchesOf(boxScore),
	};
};

// THE BUILDING A GAME IS IN, its files on this device by the time its court
// asks for them (see bowlData.ts fetchBowlAhead) - or its court's to load, if
// `there` it can be told already.
export const buildingAhead = (
	boxScore: any,
	there: (key: string) => boolean = () => false,
) => {
	if (!gpuHere() || !boxScore || boxScore.practiceGym) {
		return;
	}
	const [home] = courtTeamsOf(boxScore.teams, boxScore.replayLooks);
	const key = gameBowlKey(home, seasonOf(boxScore), boxScore.arena);
	if (!there(key)) {
		fetchBowlAhead(key);
	}
};

export const prestageCourt = (
	events: any[],
	boxScore: any,
	gender: "female" | "male" | undefined,
	lines?: ClipLines,
) => {
	void stageCourt(
		courtInputOf(events, boxScore, gender),
		undefined,
		lines,
	).catch(() => {
		// The court stages it itself, if it is watched.
	});
	// (And its men's heads made, so that it has them from its first frame.)
	import("./headsAhead.ts")
		.then(({ headsAhead }) => headsAhead(boxScore))
		.catch(() => {});
	buildingAhead(boxScore);
};

// Turned down after all: not kept, and not staged on any further.
export const dropPrestaged = (gid: number) => {
	dropStagedCourt(gid);
};
