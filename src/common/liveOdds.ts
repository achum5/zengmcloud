import {
	normalCdf,
	postedSpread,
	coverProbs,
	probIgnoringPush,
	BASKETBALL_MARGIN_SHRINK,
} from "./sportsbookOdds.ts";
import { GAME_S, winProb, type Standing } from "./winProb.ts";

// THE LINES ON A GAME BEING PLAYED: the moneyline, the spread and the total
// from where it stands - what's been scored, and the pregame lines' share of
// the time left.
//
// Measured, as the pregame lines were, against the engine: 36,000 games
// stopped at sixteen moments each and played on (worker/core/sportsbook/
// liveCalibration.test.ts makes them again). From the tip to two minutes
// left, whatever the score, each side of these lines comes in within a
// couple of points of as often as it's priced to.
//
// - The moneyline is the win chance drawn over the game (winProb.ts).
// - A lead isn't worth all of itself: the team behind presses, the one ahead
//   sits its starters. And the pregame margin comes in with the time left.
// - Points come at the pregame total's pace. A close finish has more of them
//   (fouls), a level one an overtime's worth, a rout fewer; and a game is
//   slow to start.

// The spread and the total come down with this long left, of regulation or an
// overtime: the finish is fouls and heaves, and no line is fair to it.
export const LINES_CLOSE_S = 120;

// How much of a lead is left at the end, by the share of 48 minutes to play:
// 1 - LEAD[0] * sqrt(x) - LEAD[1] * x - LEAD[2] * x^2.
const LEAD = [0.1515, 0.1176, 0.2268] as const;
// The final margin's variance: this, and the luck of the time left.
const MARGIN_FINISH_VAR = 2.47;
const MARGIN_LUCK = 268.4;
const MARGIN_LUCK_FADE = 0.781;

// Points over the pace: when it ends within CLOSE of level, and when it's
// level (the overtime: level this much more often than a plain curve says).
const CLOSE = 8.5;
const CLOSE_PTS = 3.3;
const LEVEL = 1.3;
const OVERTIME_FOUL_PTS = 4;
// Fewer, for every point past ROUT of a lead.
const ROUT = 15;
const ROUT_PTS = 0.115;
const ROUT_S = 720;
// The first minutes' slow start, made up by its rest.
const SLOW_START = 1.4;
const SLOW_START_SHARE = 0.05;
// The total's variance, an overtime aside.
const TOTAL_FINISH_VAR = 5.8;
const TOTAL_LUCK = 263;
// (And of the points in an overtime.)
const OVERTIME_VAR = 60;
// Half of all games come in this far under the average (a foul-filled finish
// has a long tail).
const TOTAL_SKEW = 0.2;

export type LiveGameOdds = {
	// The chance team 0 wins.
	win: number;
	// How many points team 0 is expected to win by, in the pregame margin's
	// terms, and how far off that a game ends.
	margin: number;
	sigma: number;
	// Points, both teams.
	expectedTotal: number;
	// Lines and the chances of team 0 covering, and of the over - and those at
	// any other line. Undefined once they're down.
	spread?: { line: number; cover: number; coverAt: (line: number) => number };
	total?: { line: number; over: number; overAt: (line: number) => number };
};

// How it ends from here: the margin a normal curve about `center`, for a side
// up by `lead` with `left` seconds to play.
const endsAbout = (
	lead: number,
	left: number,
	spread: number,
	regS: number,
) => {
	const x = left / GAME_S;
	const center =
		(1 - LEAD[0] * Math.sqrt(x) - LEAD[1] * x - LEAD[2] * x * x) * lead +
		(BASKETBALL_MARGIN_SHRINK * spread * left) / regS;
	const sigma = Math.sqrt(
		MARGIN_FINISH_VAR +
			(MARGIN_LUCK * (1 - Math.exp(-MARGIN_LUCK_FADE * x))) / MARGIN_LUCK_FADE,
	);
	const within = (k: number) =>
		normalCdf((k - center) / sigma) - normalCdf((-k - center) / sigma);
	const level = within(0.5);
	return {
		// (In the pregame margin's terms, as the spread is posted from.)
		margin: center / BASKETBALL_MARGIN_SHRINK,
		sigma,
		close: within(CLOSE) - level,
		level: Math.min(1, LEVEL * level),
	};
};

// THE LIVE SPREAD, wherever a live game's is shown: the pregame one at the
// tip, the margin itself at the end.
export const liveSpread = ({
	margin,
	secs,
	spread = 0,
	regS = GAME_S,
}: Standing): number => {
	if (secs <= 0) {
		return margin;
	}
	const end = endsAbout(margin, secs, spread, regS);
	return postedSpread(end.margin, end.sigma);
};

export const liveGameOdds = ({
	points,
	total,
	...standing
}: Standing & {
	// Scored so far, both teams.
	points: number;
	// The pregame total.
	total: number;
}): LiveGameOdds => {
	const {
		margin,
		secs,
		overtime = false,
		spread = 0,
		regS = GAME_S,
		otS = (regS * 5) / 48,
	} = standing;

	const end = endsAbout(margin, secs, spread, regS);

	const pace = total / regS;
	const overtimePts = pace * otS + OVERTIME_FOUL_PTS;
	// Over the pace: from here, less the share of it the pregame total has for
	// the time left. (It has none for an overtime under way.)
	const left = overtime ? 0 : secs / regS;
	const atTip = endsAbout(0, regS, spread, regS);
	const closePts = CLOSE_PTS * (end.close - left * atTip.close);
	const rout =
		ROUT_PTS *
		Math.min(1, secs / ROUT_S) *
		Math.max(0, Math.abs(margin) - ROUT);
	const slowStart =
		SLOW_START * left * Math.min(1, (1 - left) / SLOW_START_SHARE);
	const regular =
		points +
		pace * secs -
		left * atTip.level * overtimePts +
		closePts -
		rout +
		(overtime ? 0 : slowStart);
	const expectedTotal = regular + end.level * overtimePts;

	const out: LiveGameOdds = {
		win: winProb(standing),
		margin: end.margin,
		sigma: end.sigma,
		expectedTotal,
	};
	if (secs < LINES_CLOSE_S) {
		return out;
	}

	const line = postedSpread(out.margin, out.sigma);
	const coverAt = (by: number) =>
		probIgnoringPush(coverProbs(out.margin, -by, out.sigma));
	out.spread = { line, cover: coverAt(line), coverAt };

	const totalSigma = Math.sqrt(TOTAL_FINISH_VAR + (TOTAL_LUCK * secs) / GAME_S);
	const overtimeSigma = Math.sqrt(totalSigma ** 2 + OVERTIME_VAR);
	const middle = regular - TOTAL_SKEW;
	const over = (at: number) =>
		(1 - end.level) * (1 - normalCdf((at - middle) / totalSigma)) +
		end.level * (1 - normalCdf((at - middle - overtimePts) / overtimeSigma));
	// The half point nearest a coin flip.
	let at = Math.max(points, Math.floor(middle)) + 0.5;
	while (over(at) > 0.5) {
		at += 1;
	}
	if (at - 1 > points && over(at - 1) - 0.5 < 0.5 - over(at)) {
		at -= 1;
	}
	out.total = { line: at, over: over(at), overAt: over };
	return out;
};
