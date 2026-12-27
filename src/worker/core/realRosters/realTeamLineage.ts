// WHICH REAL TEAM EACH FRANCHISE WAS, SEASON BY SEASON: its real team id
// (srID) and the abbreviation the game has for it from that season on, as the
// real players data tells it (scheduledEventsTeams, which only the data file
// holds, and that is not loaded outside of making a league - the test keeps
// this the same as it). A season a franchise sat out is the team it was before.
type Was = [from: number, srID: string, abbrev: string];

const FRANCHISES: Was[][] = [
	[[1947, "PRO", "PRO"]],
	[[1947, "BOS", "BOS"]],
	[[1947, "NYK", "NYC"]],
	[
		[1947, "PHW", "PHV"],
		[1963, "SFW", "GS"],
		[1972, "GSW", "GS"],
	],
	[[1947, "WSC", "WSC"]],
	[
		[1947, "TRH", "TOR"],
		[1996, "TOR", "TOR"],
	],
	[
		[1947, "CHS", "CHI"],
		[1967, "CHI", "CHI"],
	],
	[[1947, "STB", "STB"]],
	[
		[1947, "CLR", "CLE"],
		[1971, "CLE", "CLE"],
	],
	[
		[1947, "DTF", "DET"],
		[1949, "FTW", "FTW"],
		[1958, "DET", "DET"],
	],
	[[1947, "PIT", "PIT"]],
	[
		[1948, "BLB", "BLB"],
		[1962, "CHP", "CHP"],
		[1963, "CHZ", "CHZ"],
		[1964, "BAL", "BAL"],
		[1974, "CAP", "WAS"],
		[1975, "WSB", "WAS"],
		[1998, "WAS", "WAS"],
	],
	[
		[1949, "ROC", "ROC"],
		[1958, "CIN", "CIN"],
		[1973, "KCO", "KC"],
		[1976, "KCK", "KC"],
		[1986, "SAC", "SAC"],
	],
	[
		[1949, "MNL", "MNL"],
		[1961, "LAL", "LAL"],
	],
	[
		[1949, "INJ", "IND"],
		[1950, "INO", "IND"],
		[1977, "IND", "IND"],
	],
	[
		[1950, "SYR", "SYR"],
		[1964, "PHI", "PHI"],
	],
	[
		[1950, "TRI", "TRI"],
		[1952, "MLH", "MLG"],
		[1956, "STL", "STL"],
		[1969, "ATL", "ATL"],
	],
	[[1950, "AND", "AND"]],
	[
		[1950, "SHE", "SHE"],
		[1969, "MIL", "MIL"],
	],
	[[1950, "WAT", "WAT"]],
	[
		[1950, "DNN", "DEN"],
		[1977, "DEN", "DEN"],
	],
	[
		[1968, "SEA", "SEA"],
		[2009, "OKC", "OKC"],
	],
	[
		[1968, "SDR", "SDR"],
		[1972, "HOU", "HOU"],
	],
	[[1969, "PHO", "PHO"]],
	[
		[1971, "BUF", "BUF"],
		[1979, "SDC", "SDC"],
		[1985, "LAC", "LAC"],
	],
	[[1971, "POR", "POR"]],
	[
		[1975, "NOJ", "NOM"],
		[1980, "UTA", "UTA"],
	],
	[
		[1977, "NYN", "NYB"],
		[1978, "NJN", "NJ"],
		[2013, "BRK", "BKN"],
	],
	[[1977, "SAS", "SA"]],
	[[1981, "DAL", "DAL"]],
	[
		[1989, "CHH", "CHQ"],
		[2003, "NOH", "NOL"],
		[2014, "NOP", "NOL"],
	],
	[[1989, "MIA", "MIA"]],
	[[1990, "ORL", "ORL"]],
	[[1990, "MIN", "MIN"]],
	[
		[1996, "VAN", "VAN"],
		[2002, "MEM", "MEM"],
	],
	[
		[2005, "CHA", "CHA"],
		[2015, "CHO", "CHA"],
	],
	[[2029, "_SET", "SET"]],
	[[2029, "_LV", "LV"]],
];

const byID = new Map(
	FRANCHISES.flatMap((seasons) =>
		seasons.map(([, srID]) => [srID, seasons] as const),
	),
);

// The real team the franchise of `srID` was in `season`.
export const realTeamThen = (
	srID: string,
	season: number,
): { srID: string; abbrev: string } | undefined => {
	const was = byID.get(srID)?.findLast(([from]) => from <= season);
	return was ? { srID: was[1], abbrev: was[2] } : undefined;
};

// Every real team the franchise of `srID` has been, and from when.
export const realFranchise = (srID: string) =>
	(byID.get(srID) ?? []).map(([from, id]) => ({ from, srID: id }));
