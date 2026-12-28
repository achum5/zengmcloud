import { addDays, nthWeekday } from "./calendarDates.ts";
import { slateOf } from "./nationalBroadcasts.ts";

// TIP TIMES, as the NBA sets them: each game at a time on the home team's
// own clock, in minutes after midnight ET of its night (the league's clock -
// 1170 for 7:30 PM ET). Fitted to every NBA game of 2024-25 and 2025-26
// (ESPN's scoreboard: tip, home team, national network; regular season and
// playoffs):
// - A weeknight game tips at its home team's own time: 7:00 PM local, or
//   7:30 in a big market (NY, LA, Boston, Toronto, Dallas, Miami, Atlanta -
//   the odds by market size below). 92% of weeknight games are at the
//   house time.
// - Saturdays mostly the same, a few earlier; Sundays 6 PM local, and about
//   a quarter in the afternoon (3:30 PM ET above all).
// - National games in their network's windows: doubleheaders at 7:00 and
//   9:30 PM ET (or 7:30 and 10:00; NBC's Tuesday 8:00 and 11:00), the
//   farther-west game late. Christmas all day from noon to 10:30 PM ET, MLK
//   Day from 1 PM, playoff weekends from 1 PM.
// - The season's last day, everybody at once by conference: the East at 6:00
//   PM ET and the West at 8:30, so nobody plays knowing how the others did.
// - Nothing before noon local or ET, or after 11 PM ET: a team far from the
//   league's clock (Honolulu, London) plays inside its window all the same.

export const NOON = 12 * 60;
const EVENING = 17 * 60;
const LATEST = 23 * 60;

// A uniform draw in [0, 1) that is always the same for the same things.
export const hash01 = (...parts: (string | number)[]) => {
	let h = 0x811c9dc5;
	const text = parts.join("|");
	for (let i = 0; i < text.length; i++) {
		h ^= text.charCodeAt(i);
		h = Math.imul(h, 0x01000193);
	}
	h ^= h >>> 16;
	h = Math.imul(h, 0x85ebca6b);
	h ^= h >>> 13;
	return (h >>> 0) / 2 ** 32;
};

const pick = <T>(weights: [T, number][], u: number): T => {
	const total = weights.reduce((sum, [, w]) => sum + w, 0);
	let x = u * total;
	for (const [value, w] of weights) {
		x -= w;
		if (x < 0) {
			return value;
		}
	}
	return weights.at(-1)![0];
};

// A team's own weeknight tip: 7:30 PM local in a big market, 7:00 PM
// otherwise - the odds of 7:30 a logistic in the market's size (fitted to
// the 30 teams' house times, by their BBGM populations: about 1 in 10 at 4
// million, half at 7, all at 15). Drawn once by the team's region, so a team
// keeps its time from season to season.
export const houseTip = (team: { region: string; pop: number }) => {
	const pop = Math.max(team.pop, 0.1);
	const odds = 1 / (1 + Math.exp(-(-7.7 + 4.05 * Math.log(pop))));
	return hash01("house", team.region) < odds ? 19 * 60 + 30 : 19 * 60;
};

// Weeknight and Saturday evening games, from the house time (minutes).
const WEEKNIGHT_SHIFT: [number, number][] = [
	[-60, 0.003],
	[-30, 0.014],
	[0, 0.925],
	[30, 0.045],
	[60, 0.01],
];
const SATURDAY_SHIFT: [number, number][] = [
	[-120, 0.065],
	[-90, 0.045],
	[-60, 0.06],
	[-30, 0.015],
	[0, 0.615],
	[30, 0.17],
	[60, 0.02],
];
// Sunday evening games, local.
const SUNDAY_EVENING: [number, number][] = [
	[15 * 60, 0.046],
	[17 * 60, 0.058],
	[17 * 60 + 30, 0.039],
	[18 * 60, 0.69],
	[18 * 60 + 30, 0.062],
	[19 * 60, 0.054],
	[19 * 60 + 30, 0.043],
	[20 * 60, 0.012],
];
// Day games, ET.
const AFTERNOON: [number, number][] = [
	[12 * 60, 0.02],
	[13 * 60, 0.17],
	[14 * 60, 0.04],
	[15 * 60, 0.22],
	[15 * 60 + 30, 0.53],
	[16 * 60, 0.02],
];

const at = (h: number, m = 0) => h * 60 + m;

// The night's national windows (ET) by weekday, 0 Sunday, each a list of
// window pairs and how often (2025-26: Peacock's Mondays, NBC's Tuesdays,
// ESPN's Wednesdays, Prime's Thursdays and Fridays, ABC's Saturdays, ABC's
// and NBC's Sundays).
const NATIONAL_WINDOWS: [number[], number][][] = [
	[[[at(15, 30), at(20)], 1]],
	[
		[[at(19), at(21, 30)], 0.6],
		[[at(19, 30), at(22)], 0.4],
	],
	[
		[[at(20), at(23)], 0.82],
		[[at(20), at(22)], 0.18],
	],
	[
		[[at(19), at(21, 30)], 0.6],
		[[at(19, 30), at(22)], 0.4],
	],
	[
		[[at(19, 30), at(22)], 0.7],
		[[at(19), at(21, 30)], 0.3],
	],
	[
		[[at(19), at(21, 30)], 0.5],
		[[at(19, 30), at(22)], 0.5],
	],
	[[[at(15, 30), at(20, 30)], 1]],
];
const MLK_WINDOWS = [at(13), at(14, 30), at(17), at(20)];
const OPENING_WINDOWS = [at(19, 30), at(22)];
const CLOSING_WINDOWS = [at(18), at(20, 30)] as const;

// Windows spread over the day from noon to 10:30 PM ET, on the half hour (5:
// noon, 2:30, 5:00, 8:00, 10:30 - Christmas).
const allDay = (n: number) => {
	if (n <= 1) {
		return [at(20)];
	}
	const out: number[] = [];
	for (let i = 0; i < n; i++) {
		const t = NOON + (i * (at(22, 30) - NOON)) / (n - 1);
		out.push(Math.round((t - 1e-6) / 30) * 30);
	}
	return out;
};

// A playoff night's windows (ET), by how many games and the weekday (2025
// and 2026: weekend afternoons from 1 PM; weeknights from 7 PM).
const playoffWindows = (n: number, weekday: number) => {
	const sat = weekday === 6;
	const sun = weekday === 0;
	if (n > 4) {
		return allDay(n);
	}
	if (sat || sun) {
		const table = sat
			? [
					[at(20, 30)],
					[at(15, 30), at(20, 30)],
					[at(13), at(15, 30), at(20, 30)],
				]
			: [[at(20)], [at(15, 30), at(19, 30)], [at(13), at(15, 30), at(19)]];
		return (
			table[n - 1] ??
			(sat
				? [at(13), at(15, 30), at(18), at(20, 30)]
				: [at(13), at(15, 30), at(19), at(21, 30)])
		);
	}
	return (
		[[at(20, 30)], [at(19), at(21, 30)], [at(19), at(20), at(22, 30)]][
			n - 1
		] ?? [at(18), at(19, 30), at(20, 30), at(22)]
	);
};

// How many of a night's games (not national) are day games.
const dayGameShare = (
	date: string | undefined,
	weekday: number,
	mlk: boolean,
) => {
	if (mlk) {
		return 0.45;
	}
	if (date !== undefined) {
		if (date.slice(5) === "12-31") {
			return 0.4;
		}
		const thanksgiving = nthWeekday(Number(date.slice(0, 4)), 11, 4, 4);
		if (date === addDays(thanksgiving, 1)) {
			return 0.15;
		}
	}
	return weekday === 0 ? 0.231 : weekday === 6 ? 0.048 : 0;
};

export type TipGame = {
	gid: number;
	homeTid: number;
	awayTid: number;
	// On a national network (see nationalNight).
	national: boolean;
};

export type TipTeam = {
	region: string;
	pop: number;
	// Minutes the team's clock is ahead of ET on the night (-180 for the
	// Pacific); 0 for a team off the map.
	offset: number;
	cid?: number;
};

export type TipNight = {
	season: number;
	// The night's date, on a calendar; and its weekday, 0 Sunday (with no
	// calendar, counted from a Tuesday opening night - nightOf).
	date?: string;
	day: number;
	weekday: number;
	openingDate?: string;
	// The regular season's last date.
	closingDate?: string;
	playoffs: boolean;
};

// Each window to one of the games, in order (both sorted, east first), as
// near as can be to each game's own time: fewest minutes off in all. More
// games than windows: each to its nearest.
const assignWindows = (wants: number[], windows: number[]): number[] => {
	const n = wants.length;
	const m = windows.length;
	if (n > m) {
		return wants.map((want) =>
			windows.reduce((best, w) =>
				Math.abs(w - want) < Math.abs(best - want) ? w : best,
			)!,
		);
	}
	// cost[i][j]: the first i games in the first j windows.
	const cost = Array.from({ length: n + 1 }, () =>
		new Array<number>(m + 1).fill(Infinity),
	);
	for (let j = 0; j <= m; j++) {
		cost[0]![j] = 0;
	}
	for (let i = 1; i <= n; i++) {
		for (let j = i; j <= m; j++) {
			cost[i]![j] = Math.min(
				cost[i]![j - 1]!,
				cost[i - 1]![j - 1]! + Math.abs(wants[i - 1]! - windows[j - 1]!),
			);
		}
	}
	const out = new Array<number>(n);
	let j = m;
	for (let i = n; i >= 1; i--) {
		while (j > i && cost[i]![j] === cost[i]![j - 1]) {
			j -= 1;
		}
		out[i - 1] = windows[j - 1]!;
		j -= 1;
	}
	return out;
};

// The last day's early games: those at home to the conferences farther east
// (half of them; with one conference, the games farther east).
const earlyOnLastDay = (
	games: TipGame[],
	teamOf: (tid: number) => TipTeam | undefined,
) => {
	const byConf = Map.groupBy(games, (game) => teamOf(game.homeTid)?.cid);
	const offsetOf = (game: TipGame) => teamOf(game.homeTid)?.offset ?? 0;
	const groups =
		byConf.size > 1 ? [...byConf.values()] : games.map((game) => [game]);
	const east = (group: TipGame[]) =>
		group.reduce((sum, game) => sum + offsetOf(game), 0) / group.length;
	groups.sort((a, b) => east(b) - east(a) || a[0]!.gid - b[0]!.gid);
	return new Set(groups.slice(0, Math.ceil(groups.length / 2)).flat());
};

// A time inside the league's window: not before noon ET or local, not after
// 11 PM ET.
const inWindow = (et: number, offset: number) =>
	Math.min(LATEST, Math.max(et, NOON, NOON - offset));

// THE NIGHT'S TIPS, by gid (minutes after midnight ET). `teamOf`: each
// team's place and market (undefined for an All-Star side).
export const nightTips = (
	games: TipGame[],
	night: TipNight,
	teamOf: (tid: number) => TipTeam | undefined,
): Map<number, number> => {
	const out = new Map<number, number>();
	const salt = (game: TipGame, what: string) =>
		hash01(
			what,
			night.season,
			night.date ?? night.day,
			game.homeTid,
			game.awayTid,
		);
	const offsetOf = (game: TipGame) => teamOf(game.homeTid)?.offset ?? 0;
	// The game's own evening time, ET.
	const houseEt = (game: TipGame) => {
		const home = teamOf(game.homeTid);
		return home ? houseTip(home) - home.offset : at(19, 30);
	};

	const slate =
		night.date !== undefined && !night.playoffs
			? slateOf(night.date, night.openingDate)
			: undefined;
	const allStar = (game: TipGame) => game.homeTid < 0 || game.awayTid < 0;

	if (
		!night.playoffs &&
		night.date !== undefined &&
		night.date === night.closingDate
	) {
		const last = games.filter((game) => !allStar(game));
		const early = earlyOnLastDay(last, teamOf);
		for (const game of last) {
			out.set(
				game.gid,
				inWindow(CLOSING_WINDOWS[early.has(game) ? 0 : 1], offsetOf(game)),
			);
		}
	}

	// Windows: in the playoffs every game's; otherwise the national games'.
	const windowed = games.filter(
		(game) =>
			!out.has(game.gid) && !allStar(game) && (night.playoffs || game.national),
	);
	if (windowed.length > 0) {
		const n = windowed.length;
		let windows: number[];
		if (night.playoffs) {
			windows = playoffWindows(n, night.weekday);
		} else if (slate === "christmas") {
			windows = allDay(n);
		} else if (slate === "mlkDay") {
			windows = MLK_WINDOWS;
		} else if (slate === "openingNight") {
			windows = OPENING_WINDOWS;
		} else {
			const options = NATIONAL_WINDOWS[night.weekday] ?? NATIONAL_WINDOWS[3]!;
			const u = hash01("windows", night.season, night.date ?? night.day);
			windows = pick(options, u);
			// Four (Fridays from January): both pairs, two networks'.
			if (n > windows.length && options.length > 1) {
				windows = [...new Set(options.flatMap(([w]) => w))].sort(
					(a, b) => a - b,
				);
			}
		}
		const sorted = [...windowed].sort(
			(a, b) => houseEt(a) - houseEt(b) || a.gid - b.gid,
		);
		const assigned = assignWindows(sorted.map(houseEt), windows);
		for (const [i, game] of sorted.entries()) {
			out.set(game.gid, inWindow(assigned[i]!, offsetOf(game)));
		}
	}

	const dayShare = dayGameShare(night.date, night.weekday, slate === "mlkDay");
	for (const game of games) {
		if (out.has(game.gid)) {
			continue;
		}
		if (allStar(game)) {
			out.set(game.gid, at(20));
			continue;
		}
		const home = teamOf(game.homeTid);
		const offset = home?.offset ?? 0;
		const house = home ? houseTip(home) : at(19, 30);
		let tip: number | undefined;
		if (salt(game, "day") < dayShare) {
			// Not before noon local.
			const ok = AFTERNOON.filter(([et]) => et + offset >= NOON);
			if (ok.length > 0) {
				tip = pick(ok, salt(game, "afternoon"));
			}
		}
		if (tip === undefined) {
			const local: [number, number][] =
				night.weekday === 0
					? SUNDAY_EVENING
					: (night.weekday === 6 ? SATURDAY_SHIFT : WEEKNIGHT_SHIFT).map(
							([shift, w]) => [house + shift, w],
						);
			const ok = local.filter(
				([t]) => t - offset >= EVENING && t - offset <= LATEST && t >= NOON,
			);
			tip =
				ok.length > 0
					? pick(ok, salt(game, "evening")) - offset
					: inWindow(house - offset, offset);
		}
		out.set(game.gid, tip);
	}
	return out;
};

// "7:30 PM" (ET, the league's clock).
export const formatTip = (tip: number) => {
	const h = Math.floor(tip / 60) % 24;
	const m = tip % 60;
	const h12 = h % 12 === 0 ? 12 : h % 12;
	return `${h12}:${String(m).padStart(2, "0")} ${h < 12 ? "AM" : "PM"}`;
};

// Minutes a time zone's clock is ahead of ET on a date (evening there; with
// no date, mid-January's). Off the map, 0.
const offsets = new Map<string, number>();
const partsFormat = new Map<string, Intl.DateTimeFormat>();
const wallMinutes = (timeZone: string, instant: Date) => {
	let format = partsFormat.get(timeZone);
	if (!format) {
		format = new Intl.DateTimeFormat("en-US", {
			timeZone,
			hourCycle: "h23",
			year: "numeric",
			month: "numeric",
			day: "numeric",
			hour: "numeric",
			minute: "numeric",
		});
		partsFormat.set(timeZone, format);
	}
	const parts: Record<string, number> = {};
	for (const p of format.formatToParts(instant)) {
		if (p.type !== "literal") {
			parts[p.type] = Number(p.value);
		}
	}
	return (
		Date.UTC(
			parts.year!,
			parts.month! - 1,
			parts.day!,
			parts.hour!,
			parts.minute!,
		) / 60_000
	);
};
export const offsetFromEt = (timeZone: string | undefined, date?: string) => {
	if (timeZone === undefined) {
		return 0;
	}
	const day = date ?? "2025-01-15";
	const key = `${timeZone} ${day}`;
	let offset = offsets.get(key);
	if (offset === undefined) {
		try {
			// 11 PM UTC: evening in the Americas.
			const instant = new Date(`${day}T23:00:00Z`);
			offset =
				wallMinutes(timeZone, instant) -
				wallMinutes("America/New_York", instant);
		} catch {
			offset = 0;
		}
		offsets.set(key, offset);
	}
	return offset;
};
