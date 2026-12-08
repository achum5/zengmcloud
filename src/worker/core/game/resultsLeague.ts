import { PHASE } from "../../../common/constants.ts";
import type {
	Game,
	GameResults,
	GamesOut,
	TeamSeason,
} from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { finances } from "../index.ts";
import type { FeatLevel } from "../player/checkStatisticalFeat.ts";

// WHOSE GAMES THESE ARE. BBGM's writers (writePlayerStats, writeTeamStats,
// writeGameStats) save a day's results as cbSaveResults (play.ts) hands them
// over: the pro league's, by its calendar, its user's team and its money. A
// pro league's college level is a second league in the same save and saves
// its games with the same writers (collegeLevel/sim.ts simCollegeGames).
// This says only where that league is not the pros'. Left out, a writer
// saves for the pro league, as it always has.
export type ResultsLeague = {
	// A playoff game: its stats in the playoffs rows, its head-to-head the
	// playoffs'. (Pro: the phase.)
	playoffs: (result: GameResults) => boolean;

	// Playoff games count in the won-lost record. (Pro: no.)
	playoffsInRecord: boolean;

	// A conference game, in the conference record. (Pro: the two teams'
	// conferences, writeTeamStats.)
	confGame?: (result: GameResults) => boolean;

	// The league's user teams: their injuries pop up and can stop the sim
	// (Stop On Injury).
	userTids: ReadonlySet<number>;

	// The health spending a new injury's length is drawn with.
	healthLevel: (tid: number) => Promise<number>;

	// Injuries in the news log, and in this device's injury forensics
	// (sync/injuryForensics.ts).
	injuryNews: boolean;

	// What a new injury shows: the days it keeps him out (as they'll read
	// after the day's countdown) and the games they take in. (Pro: on the NBA
	// calendar, classicDays.ts daysOutForNewInjury and injuryGamesOut.ts;
	// otherwise nothing, his classic days showing as games.)
	injuryDays?: (
		tid: number,
		gamesRemaining: number,
		result: GameResults,
	) => Promise<{ daysOut?: number; gamesOut?: GamesOut }>;

	// Statistical feats (player.checkStatisticalFeat).
	feats: boolean;

	// A game's league for its feats: its season, whether it's a postseason
	// game, its game length and teams' names, how its news is told
	// (checkStatisticalFeat.ts FeatLevel). (Pro: the pros', from g.)
	featLevel?: (result: GameResults) => FeatLevel;

	// Its games' stats count toward a player's value (player/value.ts).
	// (College: no, value reads pro rows only, so a college game changes a
	// player's value only by the ratings a long injury costs.)
	statsInValue: boolean;

	// Clutch plays (game winners) in the news log.
	clutchPlayNews: boolean;

	// One side's money for the game, on its season row. Returns the crowd,
	// read for the home side. (Pro: ticket, TV, merch, sponsors, salaries and
	// budget expenses, and fans' hype, writeTeamStats.)
	money?: (args: {
		result: GameResults;
		// 0 home, 1 away.
		t1: 0 | 1;
		teamSeason: TeamSeason;
	}) => Promise<number | undefined>;

	// A league whose playoffs are its own brackets, not the pros' series:
	// a playoff game's round and the matchup's winner, for the head-to-head.
	// (Pro: its series, writeGameStats.)
	bracketMatchup?: (
		game: Game,
	) => Promise<{ round: number; seriesWinner?: number }>;

	// Last touches on the box score before it is saved.
	boxScore?: (game: Game, result: GameResults) => Promise<void>;
};

// The pro league, as the writers always saved it.
export const proLeague = (): ResultsLeague => ({
	playoffs: () => g.get("phase") === PHASE.PLAYOFFS,
	playoffsInRecord: false,
	userTids: new Set([g.get("userTid")]),
	healthLevel: (tid) => finances.getLevelLastThree("health", { tid }),
	injuryNews: true,
	feats: true,
	statsInValue: true,
	clutchPlayNews: true,
});
