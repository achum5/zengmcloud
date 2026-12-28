import { dayNumber, weekdayOf } from "../../../common/calendarDates.ts";
import {
	nationalGamesOn,
	slateOf,
} from "../../../common/nationalBroadcasts.ts";
import { CHRISTMAS_GAMES, OPENING_GAMES } from "./generateCalendar.ts";
import { pairKey } from "./rivalries.ts";

// MARQUEE NIGHTS, as the NBA has them: opening night the champion's, its
// banner raised at home against one of the league's draws, with the other
// big matchups beside it; Christmas the five matchups the whole league
// wants to see; Rivals Week's national games the league's rivalries
// (rivalries.ts).
// The NBA sets these games first and makes the rest of its schedule around
// them, and so does the calendar: the games are picked here, of the ones the
// season has anyway, and generateCalendar.ts keeps them on their nights and
// arranges everybody's rest and travel around them.

export type MarqueeDraw = {
	// How much each team draws: its strength, hype and market, and last
	// season's finals (see marqueeDraw.ts). 0 to about 1.
	draw: Map<number, number>;
	// Last season's champion, who opens the season at home.
	champion?: number;
	// For Rivals Week: the user teams and each matchup's playoff history
	// (rivalries.ts), and from them the league's rivalries, the biggest first.
	users?: number[];
	playoffs?: Map<string, number>;
	rivals?: [number, number][];
};

export type MarqueePlan = {
	// The night of each game picked, by its place in `games`.
	dates: Map<number, string>;
	// The rivalries Rivals Week got.
	rivals: [number, number][];
};

// Rivals Week: how many of its matchups a team may play.
const RIVALS_A_TEAM = 2;

// How big a matchup is: the two teams' draws, the lesser counting again
// (two draws beat one great team and a dud).
const matchupScore = (draw: Map<number, number>, a: number, b: number) => {
	const da = draw.get(a) ?? 0;
	const db = draw.get(b) ?? 0;
	return da + db + 0.5 * Math.min(da, db);
};

// `games`: [homeTid, awayTid], the season's; `nights`: its nights, in order.
export const planMarqueeNights = (
	games: [number, number][],
	nights: string[],
	{ draw, champion, rivals = [] }: MarqueeDraw,
	random: () => number = Math.random,
): MarqueePlan => {
	const out: MarqueePlan = { dates: new Map(), rivals: [] };
	const opening = nights[0];
	if (opening === undefined || games.length === 0) {
		return out;
	}
	const numTeams = new Set(games.flat()).size;
	const fullSlate = Math.floor(numTeams / 2);

	// Each matchup's games, the bigger draw's home games first.
	const matchups = Map.groupBy(games.keys(), (i) => pairKey(...games[i]!));
	for (const list of matchups.values()) {
		list.sort(
			(i, j) =>
				(draw.get(games[j]![0]) ?? 0) - (draw.get(games[i]![0]) ?? 0) || i - j,
		);
	}
	const ranked = [...matchups]
		.map(([key, list]) => ({
			key,
			score: matchupScore(draw, ...games[list[0]!]!),
		}))
		.sort((a, b) => b.score - a.score || (a.key < b.key ? -1 : 1))
		.map(({ key }) => key);

	// The days each team has a game picked for.
	const days = new Map<number, number[]>();
	const pick = (i: number, date: string) => {
		out.dates.set(i, date);
		for (const tid of games[i]!) {
			days.set(tid, [...(days.get(tid) ?? []), dayNumber(date)]);
		}
	};
	const playsWithin = (tid: number, date: string, n: number) =>
		(days.get(tid) ?? []).some((d) => Math.abs(d - dayNumber(date)) <= n);
	// Fills a night with the biggest matchups left, no team in two.
	const fill = (date: string, room: number, skip = new Set<string>()) => {
		for (const key of ranked) {
			if (room <= 0) {
				break;
			}
			const i = matchups.get(key)!.find((game) => !out.dates.has(game));
			if (
				i !== undefined &&
				!skip.has(key) &&
				!games[i]!.some((tid) => playsWithin(tid, date, 0))
			) {
				pick(i, date);
				room -= 1;
			}
		}
	};

	// Opening night: the champion at home, against the biggest draw there is;
	// then the biggest matchups.
	let openingRoom = Math.min(OPENING_GAMES, fullSlate);
	if (champion !== undefined) {
		let ring: number | undefined;
		for (const [i, [home, away]] of games.entries()) {
			if (
				home === champion &&
				(ring === undefined ||
					(draw.get(away) ?? 0) > (draw.get(games[ring]![1]) ?? 0))
			) {
				ring = i;
			}
		}
		if (ring !== undefined) {
			pick(ring, opening);
			openingRoom -= 1;
		}
	}
	fill(opening, openingRoom);

	// Christmas: the biggest matchups not already seen on opening night.
	const last = nights.at(-1)!;
	const christmas = nights.find((date) => date.endsWith("-12-25"));
	if (christmas !== undefined && christmas !== last && christmas !== opening) {
		fill(
			christmas,
			Math.min(CHRISTMAS_GAMES, fullSlate),
			new Set([...out.dates.keys()].map((i) => pairKey(...games[i]!))),
		);
	}

	// Rivals Week: the rivalries, the biggest first, on its nights' national
	// games (nationalGamesOn), no matchup twice, no team on two nights running
	// or in more than RIVALS_A_TEAM.
	const week = nights
		.filter((date) => slateOf(date, opening) === "rivalsWeek" && date !== last)
		.map((date) => ({
			date,
			room: nationalGamesOn(date, weekdayOf(date), opening, fullSlate),
		}));
	const played = new Map<number, number>();
	for (const [a, b] of rivals) {
		const left = (matchups.get(pairKey(a, b)) ?? []).filter(
			(i) => !out.dates.has(i),
		);
		if (
			left.length === 0 ||
			[a, b].some((tid) => (played.get(tid) ?? 0) >= RIVALS_A_TEAM)
		) {
			continue;
		}
		const open = week.filter(
			({ date, room }) =>
				room > 0 && ![a, b].some((tid) => playsWithin(tid, date, 1)),
		);
		if (open.length === 0) {
			continue;
		}
		const night = open[Math.floor(random() * open.length)]!;
		pick(left[Math.floor(random() * left.length)]!, night.date);
		night.room -= 1;
		for (const tid of [a, b]) {
			played.set(tid, (played.get(tid) ?? 0) + 1);
		}
		out.rivals.push([a, b]);
	}
	return out;
};
