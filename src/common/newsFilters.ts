// THE NEWS FEED'S FILTERS, one row of them on the page.
export type NewsFilter =
	| "all"
	| "games"
	| "moves"
	| "rumors"
	| "injuries"
	| "standings"
	| "awards"
	| "draft"
	| "league";

export const NEWS_FILTERS: { key: NewsFilter; label: string }[] = [
	{ key: "all", label: "All" },
	{ key: "games", label: "Games" },
	{ key: "moves", label: "Moves" },
	{ key: "rumors", label: "Rumors" },
	{ key: "injuries", label: "Injuries" },
	{ key: "standings", label: "Standings" },
	{ key: "awards", label: "Awards" },
	{ key: "draft", label: "Draft" },
	{ key: "league", label: "League" },
];
