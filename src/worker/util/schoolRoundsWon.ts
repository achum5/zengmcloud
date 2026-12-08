import type { SchoolSeason } from "../../common/collegeTypes.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";

// Rounds of the 64-team bracket: 6 won is the national title (the opening
// round in bigger fields doesn't count, see SchoolSeason). A school's
// playoffRoundsWon counts these, as a pro team's counts its playoff rounds.
export const SCHOOL_TOURNEY_ROUNDS = 6;

// A season out of the national tournament: its Invitational run, if any.
export const schoolSecondTourneyText = (
	ss: Pick<SchoolSeason, "secondSeed" | "secondRoundsWon">,
) => {
	if (ss.secondSeed === undefined) {
		return "";
	}
	const name = g.get("collegeSecondTourneyName") || "Invitational";
	// 32 or 24 teams (seeds 1-8 on a bye, counted won): 5 rounds.
	const rounds = Math.ceil(Math.log2(g.get("collegeSecondTourneyField") || 24));
	return (ss.secondRoundsWon ?? 0) >= rounds ? `won ${name}` : `made ${name}`;
};

// "made regional finals", "national champions", "won the Invitational":
// BBGM's playoff run words (helpers.roundsWonText) on the national
// tournament, then the Invitational.
export const schoolRoundsWonText = (
	ss: Pick<SchoolSeason, "playoffRoundsWon" | "secondSeed" | "secondRoundsWon">,
) =>
	helpers.roundsWonText({
		playoffRoundsWon: ss.playoffRoundsWon,
		numPlayoffRounds: SCHOOL_TOURNEY_ROUNDS,
		playoffsByConf: false,
		college: true,
	}) || schoolSecondTourneyText(ss);

// The tournament page that run's words open: the Invitational's own
// (/playoffs/<season>/college/invitational), or undefined for the national
// tournament's.
export const schoolRoundsWonPage = (
	ss: Pick<SchoolSeason, "playoffRoundsWon" | "secondSeed">,
) =>
	ss.playoffRoundsWon < 0 && ss.secondSeed !== undefined
		? "invitational"
		: undefined;
