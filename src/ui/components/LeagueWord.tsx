import { useLeagueWord } from "../hooks/useLeagueWord.ts";

// "League", or the league's own name ("NBA", "NCAA"): see useLeagueWord.
export const LeagueWord = ({ college }: { college?: boolean }) => (
	<>{useLeagueWord(college)}</>
);
