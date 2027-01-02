import type { GameAttributesLeague } from "../../../common/types.ts";
import g from "../../util/g.ts";

// THE COLLEGE GAME'S RULES. The college level is a second league beside the
// pros', and these are its settings (two 20 minute halves, the bonus, its
// tuning). BBGM's own code runs for it with them put in g (withCollegeRules):
// its games, its players' advanced stats, its leader boards' minimums.

export const COLLEGE_RULES: Partial<GameAttributesLeague> = {
	numPeriods: 2,
	quarterLength: 20,
	foulsNeededToFoulOut: 5,
	foulsUntilBonus: [7, 4, 2],
	// About 3.3 points a game, as in D1 (1.5 gave 2).
	homeCourtAdvantage: 2.5,
	// Tuned to D1 averages (the October college build, then real 2025-26 D1
	// team and player totals, 12-08; again after non-pros were made 4 ovr
	// worse later that day): at college talent levels the pro sim fouls too
	// little, blocks half as many shots and assists too many. (Blocks and
	// assists again 12-28, when what the shot is began to count, shotOdds.ts.)
	// Threes: a college shooter picks them like a pro who stands where he
	// does among his peers (COLLEGE_THREE_TENDENCY_SHIFT, simGame.ts), then a
	// little more often, for the D1 mix (about 40% of shots from three, the
	// pro sim about 33%). 3.5 here alone pinned every decent shooter at 100%
	// threes; nobody can reach 100% at up to 1.49.
	threePointTendencyFactor: 1.38,
	foulRateFactor: 1.7,
	// Free throws as the pros shoot them, with a floor for weak shooters
	// (COLLEGE_TUNING.ftFloor, simGame.ts). 1.75 here put every man rated
	// 48+ at the 95% cap (Alex 12-08: a 53 FT shooting 97%).
	ftAccuracyFactor: 1,
	orbFactor: 1.1,
	// As many shots a game as before teams played the end of a half by the clock
	// (1-1), at 82: the engine's sets are a touch quicker to make up for four
	// periods' last shots, and college has two.
	pace: 80.5,
	// The pro league's own tweaks never carry over.
	twoPointAccuracyFactor: 1,
	threePointAccuracyFactor: 1.04,
	turnoverFactor: 0.98,
	stealFactor: 1.05,
	blockFactor: 1.87,
	assistFactor: 0.7,
	threePointers: true,
	numPlayersOnCourt: 5,
	elam: false,
	elamASG: false,
};

// Its playoffs, where BBGM's code reads numGamesPlayoffSeries (the leader
// boards' postseason minimums): the national tournament's six rounds of one
// game.
export const COLLEGE_NUM_GAMES_PLAYOFF_SERIES = [1, 1, 1, 1, 1, 1];

export const withCollegeRules = <T>(run: () => T): T => {
	const saved = new Map<string, unknown>();
	for (const key of Object.keys(
		COLLEGE_RULES,
	) as (keyof GameAttributesLeague)[]) {
		saved.set(key, g.getRaw(key));
		g.setWithoutSavingToDB(key, COLLEGE_RULES[key] as any);
	}
	try {
		return run();
	} finally {
		for (const [key, value] of saved) {
			g.setWithoutSavingToDB(key as keyof GameAttributesLeague, value as any);
		}
	}
};
