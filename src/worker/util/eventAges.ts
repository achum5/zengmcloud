import type { EventBBGM } from "../../common/types.ts";

// HOW OLD THE LEAGUE'S NEWS IS: days from each of a season's log lines to a
// night of it. On a calendar a line has its date. One without was logged
// before the season was on dates (the preseason's moves), so it is at least
// as old as the first day after it that is known. With only numbered days, a
// line is from the day of the last game mentioned before it.

const GAME_IN = /game_log\/[^"/]+\/\d+\/(\d+)/;
export const gidIn = (text: string | undefined) => {
	const m = text ? GAME_IN.exec(text) : undefined;
	return m ? Number(m[1]) : undefined;
};

// A night: its number, and its date on a calendar.
export type NewsNight = { day: number; date?: string };

export const daysBetween = (from: NewsNight, to: NewsNight) =>
	from.date !== undefined && to.date !== undefined
		? Math.round((Date.parse(to.date) - Date.parse(from.date)) / 86400000)
		: to.day - from.day;

// (No age for a line from between seasons, after the last night. A line from
// after `now` has one below 0.)
export const eventAges = (
	// In the order they were logged.
	events: Pick<EventBBGM, "eid" | "date" | "text">[],
	// The season's games played, by gid.
	nights: ReadonlyMap<number, NewsNight>,
	now: NewsNight,
): Map<number, number> => {
	const ages = new Map<number, number>();
	let first = now;
	for (const night of nights.values()) {
		if (night.day < first.day) {
			first = night;
		}
	}

	if (now.date === undefined) {
		let at = first;
		for (const e of events) {
			const night = nights.get(gidIn(e.text) ?? -1);
			if (night && night.day > at.day) {
				at = night;
			}
			ages.set(e.eid, daysBetween(at, now));
		}
		return ages;
	}

	const firstDated = events.findIndex((e) => e.date !== undefined);
	let next: string | undefined;
	for (let i = events.length - 1; i >= 0; i--) {
		const e = events[i]!;
		next = e.date ?? next;
		let date = next;
		if (e.date === undefined && (firstDated < 0 || i < firstDated)) {
			// (Before anything with a date: before the first night too.)
			date =
				first.date !== undefined && (!next || first.date < next)
					? first.date
					: next;
		}
		if (date !== undefined) {
			ages.set(
				e.eid,
				daysBetween({ day: 0, date }, { day: 0, date: now.date }),
			);
		}
	}
	return ages;
};
