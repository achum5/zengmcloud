// Pure scheduling model + next-fire computation for the auto-simmer. Kept free
// of any worker/DOM imports so it can be unit-tested in isolation (the scheduler
// itself pulls in toWorker, which instantiates a real Worker).

import { PHASE } from "./constants.ts";
import { parseCourt3DSpeed, type Court3DSpeed } from "./court3dSpeeds.ts";

// "days" carries its own count in `numDays`, so a rule can sim any number of
// league days rather than only the three Play Menu presets.
export type AutoPlayAmount = "day" | "week" | "month" | "days";

export type ScheduleRule = {
	id: string;
	enabled: boolean;
	// Optional name, so a list of rules is readable at a glance.
	label?: string;
	// Days of week this rule runs, 0=Sun … 6=Sat. Empty = every day.
	days: number[];
	// "clock": fires as "every" does, on a real clock - the time up to each fire
	// is one league day's, and the fire is its end. See leagueClock.ts.
	mode: "at" | "every" | "clock";
	// mode "at": fire once at each of these "HH:MM" times.
	times: string[];
	// mode "every": fire every `everyMinutes` within the [start, end] window. An
	// end EARLIER than the start means the window runs overnight into the next
	// day, which is the normal shape for an unattended sim.
	start: string; // "HH:MM"
	end: string; // "HH:MM"
	everyMinutes: number;
	// Part of the season the rule runs in: "before" the trade deadline, "after"
	// it (pastDeadline), or absent for the whole season.
	season?: "before" | "after";
	// mode "clock": how fast its games' 3D plays (see clockGame.ts). Absent: 1x.
	speed3d?: Court3DSpeed;
	// A date only college plays on (the All-Star break) takes none of the
	// schedule's time: it's simmed as soon as the day before it has ended. The
	// whole schedule's, as the real clock is (collegeAtOnce).
	collegeAtOnce?: boolean;
	// Auto play turns itself off as the regular season ends. The whole
	// schedule's too (stopsAtPlayoffs). A countdown on a device always does.
	stopAtPlayoffs?: boolean;
	amount: AutoPlayAmount;
	// Only meaningful when amount is "days".
	numDays: number;
};

const makeId = (): string => {
	if (typeof crypto !== "undefined" && crypto.randomUUID) {
		return crypto.randomUUID();
	}
	return `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
};

export const newRule = (): ScheduleRule => ({
	id: makeId(),
	enabled: true,
	days: [],
	mode: "every",
	times: ["20:00"],
	start: "00:00",
	end: "23:59",
	everyMinutes: 30,
	amount: "day",
	numDays: 3,
});

const MODES = ["at", "every", "clock"];
const AMOUNTS = ["day", "week", "month", "days"];
const isText = (value: unknown) => typeof value === "string";

// A rule as another device sent it, with nothing in it but a rule's. (One from
// before there was all of it goes by what's new.) Undefined: it's none.
export const readRule = (value: any): ScheduleRule | undefined => {
	if (value === null || typeof value !== "object" || Array.isArray(value)) {
		return;
	}
	const {
		id,
		enabled,
		label,
		days,
		mode,
		times,
		start,
		end,
		everyMinutes,
		season,
		speed3d,
		collegeAtOnce,
		stopAtPlayoffs,
		amount,
		numDays,
	} = { ...newRule(), ...value };
	if (
		![id, start, end].every(isText) ||
		!(label === undefined || isText(label)) ||
		!Array.isArray(days) ||
		!days.every((day) => DAY_NAMES[day] !== undefined) ||
		!MODES.includes(mode) ||
		!Array.isArray(times) ||
		!times.every(isText) ||
		![everyMinutes, numDays].every(Number.isFinite) ||
		!(season === undefined || season === "before" || season === "after") ||
		!AMOUNTS.includes(amount)
	) {
		return;
	}
	return {
		id,
		enabled: enabled === true,
		...(label === undefined ? {} : { label }),
		days,
		mode,
		times,
		start,
		end,
		everyMinutes,
		...(season === undefined ? {} : { season }),
		...(speed3d === undefined ? {} : { speed3d: parseCourt3DSpeed(speed3d) }),
		...(collegeAtOnce === true ? { collegeAtOnce } : {}),
		...(stopAtPlayoffs === true ? { stopAtPlayoffs } : {}),
		amount,
		numDays,
	};
};

export const collegeAtOnce = (rules: readonly ScheduleRule[]) =>
	rules.some((rule) => rule.collegeAtOnce === true);

export const stopsAtPlayoffs = (rules: readonly ScheduleRule[]) =>
	rules.some((rule) => rule.stopAtPlayoffs === true);

export const DAY_NAMES = ["Su", "Mo", "Tu", "We", "Th", "Fr", "Sa"];

// "09:00" → "9:00 AM"
export const to12h = (hhmm: string): string => {
	const [hStr, m = "00"] = (hhmm ?? "").split(":");
	const h = Number(hStr);
	if (Number.isNaN(h)) {
		return hhmm;
	}
	const ampm = h < 12 ? "AM" : "PM";
	const h12 = h % 12 === 0 ? 12 : h % 12;
	return `${h12}:${m} ${ampm}`;
};

// What one fire of this rule advances, in words.
export const describeAmount = (rule: {
	amount: AutoPlayAmount;
	numDays: number;
}): string => {
	if (rule.amount === "days") {
		const n = Math.max(1, Math.round(rule.numDays));
		return n === 1 ? "1 day" : `${n} days`;
	}
	return rule.amount;
};

// One human-readable line describing a rule. Shown on the rule itself and
// broadcast to the other devices in the room, so both read the same way.
export const summarizeRule = (rule: ScheduleRule): string => {
	const days =
		rule.days.length === 0 || rule.days.length === 7
			? "every day"
			: [...rule.days]
					.sort((a, b) => a - b)
					.map((d) => DAY_NAMES[d])
					.join(",");
	const amount = `sim ${describeAmount(rule)}`;
	if (rule.mode === "at") {
		return `${days} at ${rule.times.map(to12h).join(", ")} — ${amount}`;
	}
	const overnight = crossesMidnight(rule.start, rule.end) ? " (overnight)" : "";
	const season =
		rule.season === "before"
			? "before the trade deadline, "
			: rule.season === "after"
				? "after the trade deadline, "
				: "";
	return `${season}${days}, every ${rule.everyMinutes} min ${to12h(rule.start)}–${to12h(rule.end)}${overnight} — ${amount}`;
};

const parseHHMM = (s: string): { h: number; m: number } | undefined => {
	const match = /^(\d{1,2}):(\d{2})$/.exec((s ?? "").trim());
	if (!match) {
		return undefined;
	}
	const h = Number(match[1]);
	const m = Number(match[2]);
	if (h < 0 || h > 23 || m < 0 || m > 59) {
		return undefined;
	}
	return { h, m };
};

// An end time earlier than the start means the window runs past midnight.
export const crossesMidnight = (start: string, end: string): boolean => {
	const s = parseHHMM(start);
	const e = parseHHMM(end);
	if (!s || !e) {
		return false;
	}
	return e.h * 60 + e.m < s.h * 60 + s.m;
};

const atOffset = (
	now: Date,
	dayOffset: number,
	h: number,
	m: number,
): number => {
	const d = new Date(now);
	d.setDate(d.getDate() + dayOffset);
	d.setHours(h, m, 0, 0);
	return d.getTime();
};

const dayMatches = (days: number[], dow: number): boolean =>
	days.length === 0 || days.includes(dow);

// Past the trade deadline, as rules kept to one side of it go: the playoffs
// are too.
export const pastDeadline = (phase: number) =>
	phase === PHASE.AFTER_TRADE_DEADLINE || phase === PHASE.PLAYOFFS;

// Whether a rule runs now: enabled, and in its part of the season.
export const ruleRuns = (
	rule: Pick<ScheduleRule, "enabled" | "season">,
	afterDeadline: boolean,
): boolean =>
	rule.enabled &&
	(rule.season === undefined || (rule.season === "after") === afterDeadline);

// The next time a rule should fire, strictly after `now`, or undefined if it
// never will (e.g. no valid times). Looks up to a week ahead. afterDeadline:
// the league is past the trade deadline, which decides whether a rule kept to
// one side of it runs.
export const nextFireForRule = (
	rule: ScheduleRule,
	now: Date,
	afterDeadline = false,
): number | undefined => {
	if (!ruleRuns(rule, afterDeadline)) {
		return undefined;
	}
	const nowMs = now.getTime();

	if (rule.mode === "at") {
		const times = rule.times
			.map(parseHHMM)
			.filter((t): t is { h: number; m: number } => t !== undefined);
		if (times.length === 0) {
			return undefined;
		}
		for (let offset = 0; offset <= 7; offset++) {
			const dow = new Date(atOffset(now, offset, 0, 0)).getDay();
			if (!dayMatches(rule.days, dow)) {
				continue;
			}
			let best: number | undefined;
			for (const t of times) {
				const fire = atOffset(now, offset, t.h, t.m);
				if (fire > nowMs && (best === undefined || fire < best)) {
					best = fire;
				}
			}
			if (best !== undefined) {
				return best;
			}
		}
		return undefined;
	}

	// mode "every" (and "clock")
	const start = parseHHMM(rule.start);
	const end = parseHHMM(rule.end);
	if (!start || !end) {
		return undefined;
	}
	const overnight = end.h * 60 + end.m < start.h * 60 + start.m;
	const everyMs = Math.max(1, rule.everyMinutes) * 60_000;

	// Start at -1 so an overnight window opened YESTERDAY and still running is
	// found. The day-of-week test is against the day the window OPENS.
	for (let offset = -1; offset <= 7; offset++) {
		const dayStart = atOffset(now, offset, start.h, start.m);
		const dayEnd = overnight
			? atOffset(now, offset + 1, end.h, end.m)
			: atOffset(now, offset, end.h, end.m);
		const dow = new Date(dayStart).getDay();
		if (!dayMatches(rule.days, dow)) {
			continue;
		}
		if (nowMs < dayStart) {
			return dayStart;
		}
		if (nowMs <= dayEnd) {
			const slots = Math.floor((nowMs - dayStart) / everyMs) + 1;
			const next = dayStart + slots * everyMs;
			if (next <= dayEnd) {
				return next;
			}
			// No more slots in this window; fall through to the next matching day.
		}
	}
	return undefined;
};

// The most recent time a rule fired, at or before `now`, or undefined if it
// didn't in the last week. The mirror of nextFireForRule.
export const prevFireForRule = (
	rule: ScheduleRule,
	now: Date,
	afterDeadline = false,
): number | undefined => {
	if (!ruleRuns(rule, afterDeadline)) {
		return undefined;
	}
	const nowMs = now.getTime();
	let best: number | undefined;
	const consider = (at: number) => {
		if (at <= nowMs && (best === undefined || at > best)) {
			best = at;
		}
	};

	if (rule.mode === "at") {
		const times = rule.times
			.map(parseHHMM)
			.filter((t): t is { h: number; m: number } => t !== undefined);
		for (let offset = 0; offset >= -7; offset--) {
			const dow = new Date(atOffset(now, offset, 0, 0)).getDay();
			if (!dayMatches(rule.days, dow)) {
				continue;
			}
			for (const t of times) {
				consider(atOffset(now, offset, t.h, t.m));
			}
		}
		return best;
	}

	// mode "every" (and "clock"): the last slot of each window opened by now (an overnight
	// window opened yesterday can hold the latest one).
	const start = parseHHMM(rule.start);
	const end = parseHHMM(rule.end);
	if (!start || !end) {
		return undefined;
	}
	const overnight = end.h * 60 + end.m < start.h * 60 + start.m;
	const everyMs = Math.max(1, rule.everyMinutes) * 60_000;
	for (let offset = 0; offset >= -8; offset--) {
		const dayStart = atOffset(now, offset, start.h, start.m);
		if (dayStart > nowMs) {
			continue;
		}
		const dayEnd = overnight
			? atOffset(now, offset + 1, end.h, end.m)
			: atOffset(now, offset, end.h, end.m);
		if (!dayMatches(rule.days, new Date(dayStart).getDay())) {
			continue;
		}
		const last = Math.min(nowMs, dayEnd);
		consider(dayStart + Math.floor((last - dayStart) / everyMs) * everyMs);
	}
	return best;
};

// ONE LEAGUE DAY OF A "clock" RULE, in real time: the everyMinutes up to a
// fire, or the time since the fire before it if that's less (a window whose
// length doesn't divide, straight into the next).
export type ClockBlock = { opensAt: number; closesAt: number };

export const clockBlock = (
	rule: ScheduleRule,
	closesAt: number,
	afterDeadline = false,
): ClockBlock => ({
	opensAt: Math.max(
		closesAt - Math.max(1, rule.everyMinutes) * 60_000,
		prevFireForRule(rule, new Date(closesAt - 1), afterDeadline) ?? -Infinity,
	),
	closesAt,
});
