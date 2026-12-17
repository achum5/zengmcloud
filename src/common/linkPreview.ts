// QUICK LOOKS AT WHAT A LINK OPENS (see ui/util/linkPreview.ts): what a link
// points at, and what its card shows. One kind of card per kind of thing; the
// worker fills them in (worker/api/linkPreview.ts).

export type LinkPreviewTarget =
	| { kind: "game"; gid: number }
	// A team's page (or a school's): its URL's team and season, as the page
	// reads them.
	| { kind: "team"; team: string; season?: string }
	// A player's page, on the side it opens on.
	| { kind: "player"; pid: number; level?: "pro" | "college" }
	// A season's summary (history/:season/:type), or its playoffs: the
	// season asked for only (exact), not the last one over.
	| { kind: "season"; season?: string; type?: string; exact?: boolean }
	// A draft class (draft_history/:season).
	| { kind: "draft"; season?: string }
	// A trade (trade_summary/:eid).
	| { kind: "trade"; eid: number }
	// A franchise's history (team_history/:team).
	| { kind: "franchise"; team: string }
	// A night of games (daily_schedule/:season/:day/:cid/:type).
	| { kind: "day"; season: string; day?: string; cid?: string; type?: string }
	// A playoff series (playoff_series/:season/:team/:opp).
	| { kind: "series"; season: string; team: string; opp: string }
	// Two teams all time (rivalry/:team/:opp).
	| { kind: "rivalry"; team: string; opp: string }
	// A season's standings (standings/:season/:type).
	| { kind: "standings"; season?: string; type?: string; conf?: string };

export const linkPreviewKey = (target: LinkPreviewTarget) =>
	JSON.stringify(target);

// A man the card pictures: his line in the game, or his averages before it.
export type LinkPreviewPlayer = {
	pid: number;
	name: string;
	pos?: string;
	pts: number;
	trb: number;
	ast: number;
	// Hurt now, for a game still to come.
	injury?: { type: string; gamesRemaining: number };
	// A team's man: his rating (coarse when the league shows them so).
	ovr?: number;
};

export type LinkPreviewTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	// A playoff game's: the team's seed and its series going in (to come) or
	// after it (played).
	playoffs?: { seed: number; won: number; lost: number };
	// A school's Top 25 rank.
	rank?: number;
	// Played: the score and each period's.
	pts?: number;
	ptsQtrs?: number[];
	players: LinkPreviewPlayer[];
};

export type LinkPreviewGame = {
	kind: "game";
	gid: number;
	season: number;
	date?: string;
	day?: number;
	// Played, being played live somewhere in the room, or still to come.
	status: "final" | "live" | "upcoming";
	overtime?: string;
	numPeriods: number;
	playoffs?: boolean;
	// Home first, as the box score has them.
	teams: [LinkPreviewTeam, LinkPreviewTeam];
	// The line, from the home side (positive: home favored), and the total.
	spread?: number;
	total?: number;
	network?: string;
};

// A stat with where it ranks in the league ("112.3, 4th").
export type LinkPreviewRanked = { value: number; rank?: number };

// A TEAM (or a school) AT A GLANCE: what the top of its page says.
export type LinkPreviewTeamCard = {
	kind: "team";
	tid: number;
	season: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
	school: boolean;
	won: number;
	lost: number;
	tied?: number;
	otl?: number;
	wonConf?: number;
	lostConf?: number;
	// Its place: in its conference (or the league), and its conference.
	place?: number;
	conf?: string;
	// A school's Top 25 rank.
	rank?: number;
	// "won title", "made playoffs" (none yet: empty).
	roundsWonText?: string;
	// Per game, and the opponents'.
	pts?: LinkPreviewRanked;
	oppPts?: LinkPreviewRanked;
	mov?: number;
	ovr?: number;
	// Its starting five (a past season's: its five who played most).
	players: LinkPreviewPlayer[];
};

// A PLAYER AT A GLANCE: the top of his page, compact - his bio in brief on
// the band (with his Overall and Potential), his page's ratings overview and
// its Summary table, from the page's own loader (views/player.ts getCommon).
export type LinkPreviewPlayerCard = {
	kind: "player";
	pid: number;
	// The season his face and team are from (his latest).
	season: number;
	name: string;
	jerseyNumber?: string;
	pos?: string;
	age?: number;
	hgt: number;
	weight: number;
	tid: number;
	abbrev?: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
	// The page's: retired players show no ratings.
	retired: boolean;
	// His ratings rows, as his page has them (RatingsOverview).
	ratings: any[];
	draftYear?: number;
	proFrom?: number;
	// His rows and career for the Summary (StatsSummary), as his page has
	// them; no Summary when he has no games.
	stats: any[];
	careerStats: Record<string, any>;
	statSummary: { name: string; onlyShowIf?: string[]; stats: string[] }[];
	// "$25.0M thru 2029", "Drafted 2021 #20", "Duke".
	bio: string[];
	skills: string[];
	injury?: { type: string; gamesRemaining: number };
};

// A team as a band shows it.
export type LinkPreviewBrand = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
};

// A man under a heading (an award, a pick), with what he did.
export type LinkPreviewTile = {
	pid?: number;
	label: string;
	name: string;
	sub?: string;
};

// A SEASON AT A GLANCE: its champion, the finals, its top awards.
export type LinkPreviewSeasonCard = {
	kind: "season";
	season: number;
	college: boolean;
	champ?: LinkPreviewBrand & { record?: string };
	// The champion's finals: the other team and the series.
	finals?: { opp: string; won: number; lost: number };
	awards: LinkPreviewTile[];
};

// A DRAFT CLASS AT A GLANCE: the first pick big, the next ones across.
export type LinkPreviewDraftCard = {
	kind: "draft";
	season: number;
	first?: LinkPreviewTile & { team?: LinkPreviewBrand };
	picks: LinkPreviewTile[];
	numPicks: number;
};

// A TRADE AT A GLANCE: what each side got.
export type LinkPreviewTradeCard = {
	kind: "trade";
	season: number;
	date?: string;
	teams: [
		LinkPreviewBrand & { assets: LinkPreviewTile[] },
		LinkPreviewBrand & { assets: LinkPreviewTile[] },
	];
};

// A FRANCHISE AT A GLANCE: its all-time record and titles, its best men.
export type LinkPreviewFranchiseCard = {
	kind: "franchise";
	team: LinkPreviewBrand;
	season: number;
	won: number;
	lost: number;
	tied: number;
	otl: number;
	numSeasons: number;
	playoffs: number;
	finals: number;
	titles: number;
	lastTitle?: number;
	players: LinkPreviewTile[];
};

// A game on a short line: both sides and the score, or when it's on.
export type LinkPreviewScore = {
	gid?: number;
	// Away first, as a schedule reads ("BOS 102 @ NYK 110").
	teams: [
		LinkPreviewBrand & { pts?: number; won?: boolean },
		LinkPreviewBrand & { pts?: number; won?: boolean },
	];
	overtime?: string;
	// Before it's played: its time ("7:30 PM"), "Live", or "If necessary".
	when?: string;
	// A heading for it: "G3", a season.
	label?: string;
};

// A NIGHT AT A GLANCE: its date and its games.
export type LinkPreviewDayCard = {
	kind: "day";
	season: number;
	day: number;
	date?: string;
	playoffs: boolean;
	games: LinkPreviewScore[];
	numGames: number;
};

// A PLAYOFF SERIES AT A GLANCE: where it stands, its games, its best men.
export type LinkPreviewSeriesCard = {
	kind: "series";
	season: number;
	label: string;
	numGamesToWin: number;
	// Home (the better seed) first.
	teams: [
		LinkPreviewBrand & { seed: number; won: number; record?: string },
		LinkPreviewBrand & { seed: number; won: number; record?: string },
	];
	games: LinkPreviewScore[];
	// Each side's best two, by points a game in it.
	players: [LinkPreviewPlayer[], LinkPreviewPlayer[]];
};

// TWO TEAMS ALL TIME: the record between them, their playoff series, the
// latest games.
export type LinkPreviewRivalryCard = {
	kind: "rivalry";
	season: number;
	college: boolean;
	teams: [
		LinkPreviewBrand & { won: number; seriesWon: number },
		LinkPreviewBrand & { won: number; seriesWon: number },
	];
	tied: number;
	numSeries: number;
	games: LinkPreviewScore[];
};

// A SEASON'S STANDINGS AT A GLANCE: the top of each conference.
export type LinkPreviewStandingsCard = {
	kind: "standings";
	season: number;
	groups: {
		name: string;
		teams: (LinkPreviewBrand & {
			rank: number;
			record: string;
			gb?: string;
		})[];
		numTeams: number;
	}[];
};

export type LinkPreview =
	| LinkPreviewGame
	| LinkPreviewTeamCard
	| LinkPreviewPlayerCard
	| LinkPreviewSeasonCard
	| LinkPreviewDraftCard
	| LinkPreviewTradeCard
	| LinkPreviewFranchiseCard
	| LinkPreviewDayCard
	| LinkPreviewSeriesCard
	| LinkPreviewRivalryCard
	| LinkPreviewStandingsCard;
