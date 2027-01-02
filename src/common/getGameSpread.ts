import { bySport } from "./sportFunctions.ts";
import { defaultGameAttributes } from "./defaultGameAttributes.ts";

// Every spread shown lands on a whole or half point - the sportsbook's line
// included, so the board, ScoreBox, the hub and the game's own page all quote
// the same number (a whole-number line can push; the book prices for it).
export const roundHalf = (x: number) => Math.round(x * 2) / 2;

// The pregame point spread from the HOME team's (teams[0]) perspective:
//   > 0  home favored by that many points
//   < 0  away favored by |that| points
//   0    pick'em
// This mirrors exactly what ScoreBox shows next to each game (favorite listed
// with the negative number). Returns undefined when the team OVRs aren't
// available (legacy games), so callers can omit the spread. `neutralSite` should
// already account for finals/playoff neutral courts (home-court advantage is
// dropped when true).
// Basketball, with the synergy difference known. Measured against the engine
// itself (spreadCalibration.test.ts): every pairing of three real seasons'
// rosters (2012, 2019, 2024), 16 sims a pairing - (0.087, 12.4), (0.190, 12.1)
// and (0.094, 13.3) for the realistic engine, 0.129 and 12.4 over all three; the
// original engine's own, the same way, (0.159, 11.3), (0.111, 12.0) and (0.117,
// 9.5). One set does for both (each engine within 0.03 points of its own best).
//
// Why the ovr slope drops from 0.3 when synergy is present: on natural rosters
// synergy and talent run together (r ~ 0.8), so the 0.3 slope was carrying
// synergy implicitly. Naming it splits the credit: two teams the same ovr apart
// can be a different SHAPE apart.
export const BASKETBALL_SYNERGY_OVR_SLOPE = 0.13;
export const BASKETBALL_SYNERGY_COEF = 12.2;

// PLAYOFF games are a different margin model: the engine plays them with
// synergy 2.5x as important and fatigue cut nearly in half (see
// GameSim.basketball), and the same measurement run with those parameters
// (spreadCalibration.test.ts, SPREAD_CALIBRATION_PLAYOFFS=1, the same three
// seasons) came back with the synergy coefficient getting on for DOUBLED and home
// court worth half as much again: (0.089, 20.7), (0.166, 20.4) and (0.075, 22.4).
// The split wobbles between them (synergy and talent are collinear on real
// rosters) but the combined effect transfers; these are all three together.
export const BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE = 0.12;
export const BASKETBALL_PLAYOFF_SYNERGY_COEF = 20.5;
// The ovr-only fallback's playoff slope, from the same runs' combined effect
// (a roster too thin to read a synergy still plays playoff games).
export const BASKETBALL_PLAYOFF_OVR_SLOPE = 0.37;
// Playoff home court / regular home court, basketball (4.909 / 3.3504).
export const BASKETBALL_PLAYOFF_HCA_FACTOR = 1.465;
// A playoff game scores less than the two teams' regular-season rates say, so
// a playoff total built from those rates comes down by this. Measured on real
// playoffs, not on the same rosters replayed: 2,073 playoff games over 24
// audited seasons (linesAudit.test.ts), with the team rates regressed as the
// lines read them, came in at 0.966 of the rates' total. (Replaying a
// regular-season matchup under playoff parameters gives 0.934, which is what
// this used to be - but real playoff teams play their stars more and the drop
// is smaller, so the over hit 61% of the time.)
export const BASKETBALL_PLAYOFF_TOTAL_FACTOR = 0.966;

// Home-court advantage in points at a given league setting (default setting is
// 1), before game-length scaling. The basketball number is measured against the
// engine on real rosters (the same 104,400-sim runs as the coefficients above);
// note it is roster-dependent - synthetic random-player leagues measure ~1.8 -
// so it describes leagues people actually play.
export const homeCourtAdvantagePoints = (homeCourtAdvantage: number): number =>
	bySport({
		baseball: 1,
		basketball: 3.3504,
		football: 3,
		hockey: 0.25,
	}) * homeCourtAdvantage;

// How margins scale with game length relative to the sport's default. Expected
// margins scale linearly with minutes played; per-game noise scales with its
// square root (more possessions average it out), so sigma consumers multiply by
// Math.sqrt of this.
export const gameLengthFactor = (
	numPeriods: number,
	quarterLength: number,
): number =>
	(numPeriods * quarterLength) /
	(defaultGameAttributes.numPeriods * defaultGameAttributes.quarterLength);

export const getGameSpread = ({
	ovr0,
	ovr1,
	homeCourtAdvantage,
	neutralSite,
	numPeriods,
	quarterLength,
	synergyDiff,
	playoffs,
}: {
	ovr0: number | undefined;
	ovr1: number | undefined;
	homeCourtAdvantage: number;
	neutralSite: boolean;
	numPeriods: number;
	quarterLength: number;
	// Home minus away pregame lineup synergy (synergyTotal units - see
	// pregameLineupSynergy in GameSim.basketball/synergy.ts). Basketball only;
	// when undefined the ovr-only model is used, so legacy callers and finished
	// games with no stored synergy keep their old numbers.
	synergyDiff?: number;
	// A playoff game (basketball): the engine plays those under different
	// parameters, so the measured playoff coefficients and the bigger playoff
	// home-court advantage apply - see the constants above.
	playoffs?: boolean;
}): number | undefined => {
	if (ovr0 === undefined || ovr1 === undefined) {
		return undefined;
	}

	const basketballPlayoffs = playoffs === true && __SPORT === "basketball";

	// From @nicidob https://github.com/nicidob/bbgm/blob/master/team_win_testing.ipynb
	// Default homeCourtAdvantage is 1.
	const actualHomeCourtAdvantage = neutralSite
		? 0
		: homeCourtAdvantagePoints(homeCourtAdvantage) *
			(basketballPlayoffs ? BASKETBALL_PLAYOFF_HCA_FACTOR : 1);

	let spread = bySport({
		baseball: () => (1 / 10) * (ovr0 - ovr1) + actualHomeCourtAdvantage,
		basketball: () =>
			synergyDiff !== undefined && Number.isFinite(synergyDiff)
				? (basketballPlayoffs
						? BASKETBALL_PLAYOFF_SYNERGY_OVR_SLOPE
						: BASKETBALL_SYNERGY_OVR_SLOPE) *
						(ovr0 - ovr1) +
					(basketballPlayoffs
						? BASKETBALL_PLAYOFF_SYNERGY_COEF
						: BASKETBALL_SYNERGY_COEF) *
						synergyDiff +
					actualHomeCourtAdvantage
				: (basketballPlayoffs ? BASKETBALL_PLAYOFF_OVR_SLOPE : 15 / 50) *
						(ovr0 - ovr1) +
					actualHomeCourtAdvantage,
		football: () => (3 / 10) * (ovr0 - ovr1) + actualHomeCourtAdvantage,
		hockey: () => (1.8 / 100) * (ovr0 - ovr1) + actualHomeCourtAdvantage,
	})();

	// Adjust for game length.
	spread *= gameLengthFactor(numPeriods, quarterLength);

	return roundHalf(spread);
};
