// The All-Star Game and the trade deadline are stored in the schedule as games between these placeholder tids, as [homeTid, awayTid]
export const ALL_STAR_GAME_TIDS = [-1, -2] as const;
export const ALL_STAR_GAME_ABBREV = "ASG";
// Its two sides' colors, home's first: blue and red, as their uniforms are.
export const ALL_STAR_COLORS: [
	[string, string, string],
	[string, string, string],
] = [
	["#1d428a", "#ffffff", "#c8102e"],
	["#c8102e", "#ffffff", "#1d428a"],
];
export const TRADE_DEADLINE_TIDS = [-3, -3] as const;
// A date with no games at all, as a schedule row of its own - only in a
// season built while the NBA calendar made those dates days (Nov 24-29,
// 2026). None are made now: the sim skips them (season/offDays.ts).
export const OFF_DAY_TIDS = [-4, -4] as const;

export const isAllStarGame = (homeTid: number, awayTid: number) =>
	homeTid === ALL_STAR_GAME_TIDS[0] && awayTid === ALL_STAR_GAME_TIDS[1];

export const isTradeDeadline = (homeTid: number, awayTid: number) =>
	homeTid === TRADE_DEADLINE_TIDS[0] && awayTid === TRADE_DEADLINE_TIDS[1];

export const isOffDay = (homeTid: number, awayTid: number) =>
	homeTid === OFF_DAY_TIDS[0] && awayTid === OFF_DAY_TIDS[1];

// A schedule row that's a day with no game on it: the trade deadline or an
// off day.
export const isNoGameDay = (homeTid: number, awayTid: number) =>
	isTradeDeadline(homeTid, awayTid) || isOffDay(homeTid, awayTid);

// tid of either All-Star team
export const isAllStarTid = (tid: number) =>
	tid === ALL_STAR_GAME_TIDS[0] || tid === ALL_STAR_GAME_TIDS[1];

// Whether tid is an All-Star team playing oppTid. The All-Star tids are also used for other things (like free agents), so a tid alone is not enough to know.
export const isAllStarTeamInGame = (tid: number, oppTid: number) =>
	isAllStarGame(tid, oppTid) || isAllStarGame(oppTid, tid);
