import { leagueWord } from "../../common/leagueWord.ts";
import { useLevelSide } from "../components/Controller/LevelSwitch.tsx";
import { local, useLocal } from "../util/local.ts";

// "League", or the league's own name in its place ("NBA", "NCAA": League
// Settings or Real Team Info's leagueNames), for the college level when
// college is true, else for the side the page is on.
export const useLeagueWord = (college?: boolean) => {
	const { leagueName, collegeLeagueName } = useLocal([
		"leagueName",
		"collegeLeagueName",
	]);
	const side = useLevelSide();
	return leagueWord(
		{ leagueName, collegeLeagueName },
		college ?? side === "college",
	);
};

// The same outside a component.
export const leagueWordNow = (college: boolean) =>
	leagueWord(local.getState(), college);
