import type { RatingsLog } from "./types.ts";
import {
	addDays,
	daysBetween,
	formatDateRange,
	formatGameDate,
	formatMonth,
	weekdayOf,
} from "./calendarDates.ts";

// A SEASON'S RATINGS DAY BY DAY. With daily progs (worker/core/player/
// dailyProgs.ts) a season's ratings row moves all season. Its log keeps how:
// his ratings on opening night, and every day something on the row changed
// after it - a prog, an injury's loss, an edit - as the day and the new
// values of what changed (types.ts RatingsLog), written at the end of each sim
// day (dailyProgsLeague.ts). The player page's ratings table opens a season
// into its months, a month into its weeks, a week into its days
// (historyPeriods).
//
// Kept short: one string of changes a player-season (about 50 changes, 400
// characters in an 82-game season), so a college league's thousands of
// players carry it lightly. Every season he plays is kept (Alex,
// 2026-12-18); it goes when he retires (player/retire.ts).

// What a log keeps of the row, in this order for good (a saved log's indices
// are these).
export const LOG_KEYS = [
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
	"ovr",
	"pot",
] as const;
export type LogKey = (typeof LOG_KEYS)[number];

type Row = Record<string, unknown>;

// The row's values, LOG_KEYS order.
export const logValues = (row: Row): number[] =>
	LOG_KEYS.map((key) => row[key] as number);

const encodeValues = (values: ArrayLike<number>) =>
	Array.prototype.join.call(values, ",");

// A log beginning with the row as it is.
export const newRatingsLog = (row: Row, since?: number): RatingsLog => {
	const log: RatingsLog = { open: encodeValues(logValues(row)), days: "" };
	if (since !== undefined && since > 0) {
		log.since = since;
	}
	return log;
};

export type LogDay = {
	day: number;
	round?: number;
	changes: [number, number][];
};

const parseDay = (text: string): LogDay => {
	const colon = text.indexOf(":");
	const head = text.slice(0, colon);
	const r = head.indexOf("r");
	const out: LogDay = {
		day: Number(r < 0 ? head : head.slice(0, r)),
		changes: [],
	};
	if (r >= 0) {
		out.round = Number(head.slice(r + 1));
	}
	const body = text.slice(colon + 1);
	if (body !== "") {
		for (const change of body.split(",")) {
			const eq = change.indexOf("=");
			out.changes.push([
				Number(change.slice(0, eq)),
				Number(change.slice(eq + 1)),
			]);
		}
	}
	return out;
};

const encodeDay = ({ day, round, changes }: LogDay) =>
	`${day}${round === undefined ? "" : `r${round}`}:${changes
		.map(([i, value]) => `${i}=${value}`)
		.join(",")}`;

export const parseLogDays = (log: RatingsLog): LogDay[] =>
	log.days === "" ? [] : log.days.split(";").map(parseDay);

export const parseLogOpen = (log: RatingsLog): number[] =>
	log.open.split(",").map(Number);

// Every day's ratings (LOG_KEYS order), from opening night's on.
export const logStates = (log: RatingsLog) => {
	let state = parseLogOpen(log);
	const open = state;
	const days = parseLogDays(log).map(({ day, round, changes }) => {
		state = [...state];
		for (const [i, value] of changes) {
			state[i] = value;
		}
		return { day, round, state };
	});
	return { open, days };
};

// Where the log has the row now, LOG_KEYS order.
export const lastLogState = (log: RatingsLog): number[] => {
	const state = parseLogOpen(log);
	for (const { changes } of parseLogDays(log)) {
		for (const [i, value] of changes) {
			state[i] = value;
		}
	}
	return state;
};

// What on the row differs from `state` (LOG_KEYS order): [index, value now].
export const changesFrom = (
	state: ArrayLike<number>,
	row: Row,
): [number, number][] => {
	const out: [number, number][] = [];
	for (let i = 0; i < LOG_KEYS.length; i++) {
		const value = row[LOG_KEYS[i]!];
		if (typeof value === "number" && value !== state[i]) {
			out.push([i, value]);
		}
	}
	return out;
};

// The day's changes on the end of the log (with that day's earlier ones, if
// it already has some).
export const addLogDay = (
	log: RatingsLog,
	day: number,
	changes: [number, number][],
	round?: number,
) => {
	if (changes.length === 0) {
		return;
	}
	const cut = log.days.lastIndexOf(";");
	const lastText = log.days.slice(cut + 1);
	if (lastText !== "") {
		const last = parseDay(lastText);
		if (last.day === day) {
			const merged = new Map(last.changes);
			for (const [i, value] of changes) {
				merged.set(i, value);
			}
			last.changes = [...merged].sort((a, b) => a[0] - b[0]);
			log.days = `${log.days.slice(0, cut + 1)}${encodeDay(last)}`;
			return;
		}
	}
	const text = encodeDay({ day, round, changes });
	log.days = log.days === "" ? text : `${log.days};${text}`;
};

// --- The periods the player page opens a season into ----------------------

export type HistoryPeriod = {
	key: string;
	label: string;
	title?: string;
	// The last day it shows the ratings of (before opening night's games: -1
	// less than the log's first day).
	to: number;
	// The periods it opens into, where anything changed in it.
	children?: HistoryPeriod[];
	// A season of more than one ratings row: which of its rows this period
	// comes before (0 its first). Top-level periods only; theirs are inside.
	row?: number;
};

// League days: the regular season split into as many stretches as the NBA
// calendar has months of it (late October to mid April), each into about
// weeks, as the calendar's are.
const CLASSIC_PERIODS = 6;
const CLASSIC_PARTS = 4;
// (A season whose regular season's length isn't known.)
const CLASSIC_PERIOD_DAYS = 15;

const daysLabel = (from: number, to: number) =>
	from === to ? `Day ${from + 1}` : `Days ${from + 1}–${to + 1}`;

export const historyPeriods = ({
	start,
	regular,
	since,
	through,
	days,
	rows = [],
	roundName = (round) => (round < 0 ? "Play-in" : `Round ${round + 1}`),
}: {
	start?: string;
	regular?: number;
	since?: number;
	// The last day the season has gone through (undefined: none yet).
	through: number | undefined;
	// The days something changed, in order (on league days, a playoff day's
	// round: -1 the play-in tournament).
	days: readonly { day: number; round?: number }[];
	// The day each of the season's later ratings rows began (types.ts
	// RatingsLog rows): the periods are cut there, each part before its row.
	rows?: readonly number[];
	roundName?: (round: number) => string;
}): HistoryPeriod[] => {
	const first = since ?? 0;
	const dateOf = (day: number) => addDays(start!, day);
	// Which of the season's rows a period through `to` comes before.
	const rowOf = (to: number) => rows.filter((day) => day <= to).length;
	const out: HistoryPeriod[] = [
		since === undefined
			? { key: "open", label: "Preseason", to: first - 1 }
			: {
					key: "open",
					label:
						start === undefined
							? `Day ${since + 1}`
							: formatGameDate(dateOf(since), "monthDay"),
					to: first - 1,
				},
	];
	if (rows.length > 0) {
		out[0]!.row = rowOf(first - 1);
	}
	if (through === undefined || through < first) {
		return out;
	}

	// The days that changed in [from, to], as periods of their own.
	const dayPeriods = (from: number, to: number) => {
		const inside = days.filter(({ day }) => day >= from && day <= to);
		return inside.length === 0
			? undefined
			: inside.map(({ day }) =>
					start === undefined
						? { key: `d${day}`, label: `Day ${day + 1}`, to: day }
						: {
								key: `d${day}`,
								label: formatGameDate(dateOf(day), "monthDay"),
								title: formatGameDate(dateOf(day), "long"),
								to: day,
							},
				);
	};

	// The periods of [from, to], a part of the season between two of its rows
	// (the whole of it, with one row): a period cut by a row's day (`cutFrom`:
	// the part begins on one; `cutTo`: the next begins the day after it) is
	// labelled with the days it has.
	const build = (
		from: number,
		to: number,
		cutFrom: boolean,
		cutTo: boolean,
	): HistoryPeriod[] => {
		const list: HistoryPeriod[] = [];
		// A period of [a, b] (nominal: the days it would cover), shown through
		// `to` at most, opening into `inner` where anything changed.
		const period = (
			key: string,
			label: string,
			title: string | undefined,
			a: number,
			b: number,
			inner: (a: number, b: number) => HistoryPeriod[] | undefined,
		): HistoryPeriod => {
			const shownTo = Math.min(b, to);
			const node: HistoryPeriod = { key, label, to: shownTo };
			if (title !== undefined) {
				node.title = title;
			}
			if (days.some(({ day }) => day >= a && day <= shownTo)) {
				node.children = inner(a, shownTo);
			}
			return node;
		};
		// A label's last day: cut where the part is.
		const labelEnd = (b: number) => (cutTo ? Math.min(b, to) : b);

		if (start !== undefined) {
			// The NBA calendar: months, Monday-to-Sunday weeks in them, days.
			const weeks = (wFrom: number, wTo: number) => {
				const weekList: HistoryPeriod[] = [];
				let a = wFrom;
				while (a <= wTo) {
					// (Sunday is 0: on to it.)
					const b = Math.min(wTo, a + ((7 - weekdayOf(dateOf(a))) % 7));
					weekList.push(
						period(
							`w${a}`,
							formatDateRange(dateOf(a), dateOf(b)),
							undefined,
							a,
							b,
							dayPeriods,
						),
					);
					a = b + 1;
				}
				return weekList;
			};
			let a = from;
			while (a <= to) {
				const date = dateOf(a);
				const monthStart = `${date.slice(0, 8)}01`;
				const nextMonth = addDays(monthStart, 32).slice(0, 8);
				const b = daysBetween(start, `${nextMonth}01`) - 1;
				const cut =
					(cutFrom && a === from && date !== monthStart) || (cutTo && to < b);
				list.push(
					period(
						`m${date.slice(0, 7)}`,
						cut
							? formatDateRange(date, dateOf(Math.min(b, to)))
							: formatMonth(date, true),
						formatMonth(date),
						a,
						b,
						weeks,
					),
				);
				a = b + 1;
			}
			return list;
		}

		// League days: stretches of the regular season, parts of them, days;
		// the playoffs by round.
		const regularDays = regular ?? Infinity;
		const periodDays = Number.isFinite(regularDays)
			? Math.max(1, Math.ceil(regularDays / CLASSIC_PERIODS))
			: CLASSIC_PERIOD_DAYS;
		const parts = (pFrom: number, pTo: number) => {
			// (By the period's own days, from its start.)
			const periodStart = Math.floor(pFrom / periodDays) * periodDays;
			const periodEnd = Math.min(regularDays - 1, periodStart + periodDays - 1);
			const partDays = Math.ceil((periodEnd - periodStart + 1) / CLASSIC_PARTS);
			const partList: HistoryPeriod[] = [];
			for (let a = periodStart; a <= periodEnd && a <= pTo; a += partDays) {
				const b = Math.min(periodEnd, a + partDays - 1);
				if (b < pFrom) {
					continue;
				}
				const shownFrom = Math.max(a, pFrom);
				partList.push(
					period(
						`p${shownFrom}`,
						daysLabel(shownFrom, labelEnd(b)),
						undefined,
						shownFrom,
						b,
						dayPeriods,
					),
				);
			}
			return partList;
		};
		for (
			let a = Math.floor(from / periodDays) * periodDays;
			a <= to && a < regularDays;
			a += periodDays
		) {
			const shownFrom = Math.max(a, from);
			const b = Math.min(regularDays - 1, a + periodDays - 1);
			list.push(
				period(
					`s${a}`,
					daysLabel(shownFrom, labelEnd(b)),
					undefined,
					shownFrom,
					b,
					parts,
				),
			);
		}
		if (to >= regularDays) {
			// The playoffs: a round at a time, each from its first day that
			// changed anything.
			const playoffFrom = Math.max(regularDays, from);
			const playoffDays = days.filter(
				({ day }) => day >= playoffFrom && day <= to,
			);
			const rounds = [...new Set(playoffDays.map(({ round }) => round ?? 0))];
			const firstDayOf = (round: number) =>
				playoffDays.find((day) => (day.round ?? 0) === round)!.day;
			list.push(
				period("po", "Playoffs", undefined, playoffFrom, to, () =>
					rounds.map((round, i) => {
						const roundFrom = firstDayOf(round);
						const roundTo =
							i + 1 < rounds.length ? firstDayOf(rounds[i + 1]!) - 1 : to;
						return period(
							`r${round}`,
							roundName(round),
							undefined,
							roundFrom,
							roundTo,
							dayPeriods,
						);
					}),
				),
			);
		}
		return list;
	};

	// The season's parts, each before its row: the first up to the day the
	// second row began, and so on.
	for (let row = 0; row <= rows.length; row++) {
		const rowFrom = row === 0 ? -Infinity : rows[row - 1]!;
		const rowTo = row === rows.length ? Infinity : rows[row]! - 1;
		const from = Math.max(first, rowFrom);
		const to = Math.min(through, rowTo);
		if (from > to) {
			continue;
		}
		const part = build(from, to, rowFrom > first, rowTo < through);
		for (const period of part) {
			if (rows.length > 0) {
				period.row = row;
			}
			if (row > 0) {
				// (Keys of their own: a month can be in two parts.)
				prefixKeys(period, `b${rowFrom}.`);
			}
		}
		out.push(...part);
	}
	return out;
};

const prefixKeys = (period: HistoryPeriod, prefix: string) => {
	period.key = `${prefix}${period.key}`;
	for (const child of period.children ?? []) {
		prefixKeys(child, prefix);
	}
};

// The state a period shows: the last day's on or before its `to`, else the
// log's start.
export const stateThrough = <T>(
	open: T,
	days: readonly (T & { day: number })[],
	to: number,
): T => {
	let state = open;
	for (const day of days) {
		if (day.day > to) {
			break;
		}
		state = day;
	}
	return state;
};
