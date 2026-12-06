// THE WORD "LEAGUE" where the game names the league itself (the League menu,
// League Leaders/Stats/Finances/History, "league champs", "led the league
// in"), or the league's own name in its place: leagueName for the pros,
// collegeLeagueName for the college level, from League Settings or a Real
// Team Info file's leagueNames ("NBA", "NCAA"). The game has none of its own.
export const leagueWord = (
	names: { leagueName?: string; collegeLeagueName?: string },
	college: boolean,
): string =>
	(college ? names.collegeLeagueName : names.leagueName)?.trim() || "League";

// "League Leaders" -> "NBA Leaders" (the first "League" only).
export const withLeagueWord = (text: string, word: string) =>
	word === "League" ? text : text.replace(/\bLeague\b/, word);

// The same in the worker, from its game attributes (g).
export const leagueWordOf = (
	get: (key: "leagueName" | "collegeLeagueName") => string | undefined,
	college: boolean,
) =>
	leagueWord(
		{
			leagueName: get("leagueName"),
			collegeLeagueName: get("collegeLeagueName"),
		},
		college,
	);

// In a sentence: "league", or the name ("led the NBA in scoring").
export const leagueWordInProse = (
	get: (key: "leagueName" | "collegeLeagueName") => string | undefined,
	college: boolean,
) => {
	const word = leagueWordOf(get, college);
	return word === "League" ? "league" : word;
};
