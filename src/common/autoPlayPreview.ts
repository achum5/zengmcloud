import {
	clockBlock,
	collegeAtOnce,
	nextFireForRule,
	type AutoPlayAmount,
	type ScheduleRule,
} from "./scheduleTime.ts";

// One scheduled league day and what's on it (from the worker's season calendar).
export type PreviewDay = {
	day: number;
	// Its night, on a calendar schedule.
	date?: string;
	numGames: number;
	tradeDeadline?: boolean;
	allStar?: boolean;
	// The league pauses before this day. See common/simStopDays.ts.
	simStop?: boolean;
	// A date only college plays on: a sim day of its own, before the pro day
	// `day` (which has its own entry after it).
	collegeOnly?: boolean;
	// All its games are played: only its end is still to come (game/dayClose.ts).
	held?: boolean;
};

// How many league days each Play Menu preset advances. "days" isn't here - it
// carries its own count on the rule.
export type AmountDays = Record<"day" | "week" | "month", number>;

// What getAutoPlayPreview returns from the worker.
export type AutoPlayPreviewData = {
	phase: number;
	season: number;
	upcomingDays: PreviewDay[];
	amountDays: AmountDays;
	phaseEndNote?: string;
	// Whether this device's team's games are simmed at their tips (Team.simAtTip),
	// if it has one.
	simAtTip?: boolean;
	// Whether its season can have dates only college plays on.
	collegeOnlyDays?: boolean;
};

// One fire, resolved to the number of league days it will try to advance.
export type Fire = {
	at: number;
	// On the real clock, when its league day starts (at is when it ends).
	opensAt?: number;
	amount: AutoPlayAmount;
	// Only meaningful when amount is "days".
	numDays: number;
	ruleId: string;
	label?: string;
};

// A scheduled fire on the real clock, with the league days it will cover.
export type ProjectedFire = Fire & {
	fromDay: number;
	toDay: number;
	fromDate?: string;
	toDate?: string;
	numLeagueDays: number;
	numGames: number;
	events: string[];
	// True when this fire consumes the last known scheduled day (the current
	// phase's schedule runs out here).
	endsPhase: boolean;
};

// League days one fire advances. A preset asks the worker how long it is; a
// custom "N days" rule already knows.
export const stepDays = (
	fire: { amount: AutoPlayAmount; numDays: number },
	amountDays: AmountDays,
): number =>
	fire.amount === "days"
		? Math.max(1, Math.round(fire.numDays))
		: Math.max(1, amountDays[fire.amount] ?? 1);

// Has the league been simmed THROUGH a "stop after" target? True once the season
// has moved past the target's season, or (same season) the next day to play is
// past the target day - including when the schedule has run dry (nextDay
// undefined). Used to auto-stop after the selected sim.
export const hasPassedStop = (
	target: { season: number; day: number },
	curSeason: number,
	nextDay: number | undefined,
): boolean =>
	curSeason > target.season ||
	(curSeason === target.season &&
		(nextDay === undefined || nextDay > target.day));

// The next `max` fire times across all enabled rules, in chronological order.
// Walks the clock forward past each fire and re-asks every rule for its next
// fire, so overlapping rules interleave correctly.
export const nextFires = (
	rules: ScheduleRule[],
	from: Date,
	max: number,
	afterDeadline = false,
): Fire[] => {
	const enabled = rules.filter((rule) => rule.enabled);
	const out: Fire[] = [];
	let cursor = from.getTime();
	for (let i = 0; i < max; i++) {
		let best: Fire | undefined;
		for (const rule of enabled) {
			const at = nextFireForRule(rule, new Date(cursor), afterDeadline);
			if (at !== undefined && (best === undefined || at < best.at)) {
				const opensAt =
					rule.mode === "clock"
						? clockBlock(rule, at, afterDeadline).opensAt
						: undefined;
				best = {
					at,
					...(opensAt !== undefined ? { opensAt } : {}),
					amount: rule.amount,
					numDays: rule.numDays,
					ruleId: rule.id,
					label: rule.label,
				};
			}
		}
		if (!best) {
			break;
		}
		out.push(best);
		// Step just past this fire so the next iteration finds the following one.
		cursor = best.at + 1;
	}
	return out;
};

// Map each real-clock fire onto the league days it will advance, walking a cursor
// through the scheduled days. A fire advances up to its own step, but no further
// than the schedule reaches (BBGM caps a sim at the days left in the phase).
// Stops once the schedule is exhausted.
export const projectFires = (
	fires: Fire[],
	upcomingDays: PreviewDay[],
	amountDays: AmountDays,
	phaseEndNote: string | undefined,
): ProjectedFire[] => {
	const out: ProjectedFire[] = [];
	let cursor = 0;
	for (const fire of fires) {
		if (cursor >= upcomingDays.length) {
			break;
		}
		const step = stepDays(fire, amountDays);
		const end = Math.min(cursor + step, upcomingDays.length);
		const slice = upcomingDays.slice(cursor, end);
		const numGames = slice.reduce((sum, day) => sum + day.numGames, 0);

		const events: string[] = [];
		for (const day of slice) {
			if (day.tradeDeadline) {
				events.push("Trade deadline");
			}
			if (day.allStar) {
				events.push("All-Star Game");
			}
		}
		if (slice.every((day) => day.collegeOnly)) {
			events.push("College only");
		}
		const endsPhase = end >= upcomingDays.length;
		if (endsPhase && phaseEndNote) {
			events.push(phaseEndNote);
		}

		out.push({
			...fire,
			fromDay: slice[0]!.day,
			toDay: slice.at(-1)!.day,
			...(slice[0]!.date !== undefined && slice.at(-1)!.date !== undefined
				? { fromDate: slice[0]!.date, toDate: slice.at(-1)!.date }
				: {}),
			numLeagueDays: slice.length,
			numGames,
			events,
			endsPhase,
		});
		cursor = end;
	}
	return out;
};

// The schedule's sims over the days left, as projectFires does, except that
// the interval switches to the after-deadline one from the sim that plays the
// trade deadline onwards (or from the start, when the league is already past
// it). One fire at a time, since where the deadline falls on the clock depends
// on the fires before it.
export const projectSchedule = ({
	rules,
	from,
	max,
	upcomingDays,
	amountDays,
	phaseEndNote,
	afterDeadline,
}: {
	rules: ScheduleRule[];
	from: Date;
	max: number;
	upcomingDays: PreviewDay[];
	amountDays: AmountDays;
	phaseEndNote: string | undefined;
	afterDeadline: boolean;
}): ProjectedFire[] => {
	const out: ProjectedFire[] = [];
	const atOnce = collegeAtOnce(rules);
	let cursor = from.getTime();
	let days = upcomingDays;
	let pastDeadline = afterDeadline;
	while (out.length < max && days.length > 0) {
		if (atOnce && days[0]!.collegeOnly) {
			// Simmed as the day before it ends.
			const at = out.at(-1)?.at ?? from.getTime();
			out.push(
				...projectFires(
					[{ at, amount: "day", numDays: 1, ruleId: "" }],
					days,
					amountDays,
					phaseEndNote,
				),
			);
			days = days.slice(1);
			continue;
		}
		const fire = nextFires(rules, new Date(cursor), 1, pastDeadline)[0];
		if (!fire) {
			break;
		}
		const before = out.at(-1);
		if (fire.opensAt !== undefined && before && before.at > fire.opensAt) {
			// (Rules that overlap: a day starts once the one before it has ended.)
			fire.opensAt = before.at;
		}
		const projected = projectFires([fire], days, amountDays, phaseEndNote)[0];
		if (!projected) {
			break;
		}
		out.push(projected);
		const played = projected.numLeagueDays;
		if (days.slice(0, played).some((day) => day.tradeDeadline)) {
			pastDeadline = true;
		}
		days = days.slice(played);
		cursor = fire.at + 1;
	}
	return out;
};

// One line of the Auto Play Schedule table: a sim, or a stop the room has to
// ready up for.
export type ScheduleRow =
	| { type: "sim"; sim: ProjectedFire }
	| { type: "stop"; day: PreviewDay };

// projectSchedule over every day left, stops and all. The league still waits
// at a stop until everyone readies up, but the times after it are shown as if
// everyone had readied up the moment the league got there (Alex, 2026-12-07).
// A day stop is then played by the timer's next sim, like any other day
// (sync/draftReady.ts, timerCrossesStop). The trade deadline is crossed the
// moment the room is ready, not by the timer, so it takes no sim of its own:
// it sits at the time of the sim before it, and the after-deadline interval
// counts from there.
export const projectScheduleRows = ({
	rules,
	from,
	max,
	upcomingDays,
	amountDays,
	afterDeadline,
}: {
	rules: ScheduleRule[];
	from: Date;
	max: number;
	upcomingDays: PreviewDay[];
	amountDays: AmountDays;
	afterDeadline: boolean;
}): ScheduleRow[] => {
	const rows: ScheduleRow[] = [];
	let numSims = 0;
	// When the league last moved, and where the next fire is looked for.
	let last = from.getTime();
	let cursor = last;
	let pastDeadline = afterDeadline;
	let days = upcomingDays;
	while (days.length > 0 && numSims < max) {
		const first = days[0]!;
		if (first.simStop) {
			rows.push({ type: "stop", day: first });
			if (first.tradeDeadline) {
				const [crossed] = projectFires(
					[{ at: last, amount: "day", numDays: 1, ruleId: "" }],
					[first],
					amountDays,
					undefined,
				);
				rows.push({ type: "sim", sim: crossed! });
				numSims += 1;
				pastDeadline = true;
				days = days.slice(1);
				continue;
			}
		}

		// Up to the next stop: a sim never plays across one.
		const next = days.findIndex((day, i) => i > 0 && day.simStop);
		const stretch = next === -1 ? days : days.slice(0, next);
		const sims = projectSchedule({
			rules,
			from: new Date(cursor),
			max: max - numSims,
			upcomingDays: stretch,
			amountDays,
			phaseEndNote: undefined,
			afterDeadline: pastDeadline,
		});
		for (const sim of sims) {
			rows.push({ type: "sim", sim });
		}
		numSims += sims.length;
		const played = sims.reduce((sum, sim) => sum + sim.numLeagueDays, 0);
		if (sims.length === 0 || played < stretch.length) {
			// No more fires (or enough rows).
			break;
		}
		if (stretch.some((day) => day.tradeDeadline)) {
			pastDeadline = true;
		}
		last = sims.at(-1)!.at;
		cursor = last + 1;
		days = days.slice(stretch.length);
	}
	return rows;
};
