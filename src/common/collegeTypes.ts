// The college level inside a pro league: its schools, seasons, schedule and
// box scores live in stores of their own (schools, schoolSeasons,
// collegeSchedule, collegeGames), so no pro screen or pro code path ever
// sees them. College players live in the normal players store with
// tid PLAYER.COLLEGE and their school in p.school (p.college stays the
// school name BBGM shows, set when he leaves for the pros).

export type CollegeConf = {
	cid: number;
	name: string;
	abbrev: string;
	// 1 power, 2 high-major, 3 mid-major, 4 low-major.
	tier: 1 | 2 | 3 | 4;
};

export type School = {
	sid: number;
	cid: number;
	region: string;
	name: string;
	abbrev: string;
	colors: [string, string, string];
	state: string;
	// 1 to 100. Moves with winning, money and the school itself.
	prestige: number;
	facilities: number;
	pop: number;
	stadiumCapacity: number;
	imgURL?: string;
};

// Keyed by `${season}-${sid}`, not an auto-incremented number, so rows made
// on two synced devices can never collide.
export type SchoolSeason = {
	rid: string;
	sid: number;
	season: number;
	cid: number;
	gp: number;
	won: number;
	lost: number;
	wonConf: number;
	lostConf: number;
	wonHome: number;
	lostHome: number;
	wonAway: number;
	lostAway: number;
	pts: number;
	oppPts: number;
	streak: number;
	// Prestige as the season started.
	prestige: number;
	// Seed in the national tournament, undefined if not in it.
	seed?: number;
	// Rounds won in the national tournament (-1 not in it).
	tourneyRoundsWon: number;
	confTourneyRoundsWon: number;
	// Last poll rank this season, undefined if unranked.
	rank?: number;
};

export type CollegeGameKind = "reg" | "conf" | "confTourney" | "ncaa" | "nit";

export type CollegeScheduleGame = {
	gid: number;
	// College day of the season, 1-based. Several can fall on one pro day.
	day: number;
	homeSid: number;
	awaySid: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
};

export type CollegeBoxPlayer = {
	pid: number;
	name: string;
	pos: string;
	gs: number;
	min: number;
	pts: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	orb: number;
	drb: number;
	ast: number;
	tov: number;
	stl: number;
	blk: number;
	pf: number;
	injury?: string;
};

export type CollegeBoxTeam = {
	sid: number;
	pts: number;
	ptsQtrs: number[];
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	orb: number;
	drb: number;
	ast: number;
	tov: number;
	stl: number;
	blk: number;
	pf: number;
	// Absent in slim box scores.
	players?: CollegeBoxPlayer[];
};

export type CollegeGame = {
	gid: number;
	season: number;
	day: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
	overtimes: number;
	// Home first.
	teams: [CollegeBoxTeam, CollegeBoxTeam];
	won: { sid: number; pts: number };
	lost: { sid: number; pts: number };
};

// One season of a player's college stats (regular season and postseason
// together, like a college stat line). A store of its own rather than on the
// player, so a night of college games rewrites small rows, not whole players.
// Keyed by `${season}-${pid}` (see SchoolSeason).
export type CollegeStatsRow = {
	rid: string;
	pid: number;
	season: number;
	sid: number;
	gp: number;
	gs: number;
	min: number;
	pts: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	orb: number;
	drb: number;
	ast: number;
	tov: number;
	stl: number;
	blk: number;
	pf: number;
};

export type PlayerSchool = {
	sid: number;
	// Season of his first college season (freshman year).
	year0: number;
	stars?: number;
	// How his college career ended, once it has.
	exit?: "graduated" | "draft" | "transfer" | "quit";
};
