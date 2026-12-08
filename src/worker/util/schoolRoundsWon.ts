import type { SchoolSeason } from "../../common/collegeTypes.ts";
import g from "./g.ts";
import { COLLEGE_ROUNDS_FROM_END } from "./helpers.ts";

// Rounds of the 64-team bracket: 6 won is the national title (the opening
// round in bigger fields doesn't count, see SchoolSeason). A school's
// playoffRoundsWon counts these, as a pro team's counts its playoff rounds.
export const SCHOOL_TOURNEY_ROUNDS = 6;

// "made regional finals", "national champions", "won the Invitational", as
// the pro pages word a team's playoff run.
export const schoolRoundsWonText = (
	ss: Pick<SchoolSeason, "playoffRoundsWon" | "secondSeed" | "secondRoundsWon">,
) => {
	const won = ss.playoffRoundsWon;
	if (won >= SCHOOL_TOURNEY_ROUNDS) {
		return "national champions";
	}
	if (won === SCHOOL_TOURNEY_ROUNDS - 1) {
		return "made title game";
	}
	if (won >= 1) {
		return `made ${COLLEGE_ROUNDS_FROM_END[SCHOOL_TOURNEY_ROUNDS - 1 - won]}`;
	}
	if (won === 0) {
		return "made national tournament";
	}
	if (ss.secondSeed !== undefined) {
		const name = g.get("collegeSecondTourneyName") || "Invitational";
		// 32 or 24 teams (seeds 1-8 on a bye, counted won): 5 rounds.
		const rounds = Math.ceil(
			Math.log2(g.get("collegeSecondTourneyField") || 24),
		);
		return (ss.secondRoundsWon ?? 0) >= rounds ? `won ${name}` : `made ${name}`;
	}
	return "";
};

// The tournament page that run's words open: the Invitational's own
// (/playoffs/<season>/college/invitational), or undefined for the national
// tournament's.
export const schoolRoundsWonPage = (
	ss: Pick<SchoolSeason, "playoffRoundsWon" | "secondSeed">,
) =>
	ss.playoffRoundsWon < 0 && ss.secondSeed !== undefined
		? "invitational"
		: undefined;
