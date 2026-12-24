// DRAFT NIGHT in a league with a server of its own: when the lottery and the
// draft start, how long a pick has, and the hours its clock runs. The settings
// are the league's (League Settings, Draft); the server goes by them
// (server/draftClock.ts), and the devices show what comes of them.
//
// A time of day is on the clock of whoever set it: "20:00 America/New_York".
// One nobody has set yet ("20:00") is on the clock auto play goes by.

const MINUTE_MS = 60_000;
const DAY_MINUTES = 24 * 60;

export const DRAFT_STARTS = ["time", "ready", "manual"] as const;
export type DraftStart = (typeof DRAFT_STARTS)[number];

// What becomes of a pick whose time is up.
export const DRAFT_TIME_OUTS = ["board", "cpu", "skip"] as const;
export type DraftTimeOut = (typeof DRAFT_TIME_OUTS)[number];

// The hours the clock runs, "" being all of them.
export type DraftHours = { from: number; to: number; timeZone: string };

const ONE_TIME = /^([01]\d|2[0-3]):([0-5]\d)(?: (\S+))?$/;
const TWO_TIMES =
	/^([01]\d|2[0-3]):([0-5]\d)-([01]\d|2[0-3]):([0-5]\d)(?: (\S+))?$/;

const isZone = (timeZone: string) => {
	try {
		new Intl.DateTimeFormat("en-US", { timeZone });
		return true;
	} catch {
		return false;
	}
};

// Minutes into the day, and whose day.
export const parseDraftTime = (time: unknown, theirZone: string) => {
	const [, hours, minutes, timeZone = theirZone] =
		(typeof time === "string" && ONE_TIME.exec(time)) || [];
	return hours === undefined || !isZone(timeZone)
		? undefined
		: { minutes: Number(hours) * 60 + Number(minutes), timeZone };
};

export const parseDraftHours = (
	hours: unknown,
	theirZone: string,
): DraftHours | undefined => {
	const [, h1, m1, h2, m2, timeZone = theirZone] =
		(typeof hours === "string" && TWO_TIMES.exec(hours)) || [];
	return h1 === undefined || !isZone(timeZone)
		? undefined
		: {
				from: Number(h1) * 60 + Number(m1),
				to: Number(h2) * 60 + Number(m2),
				timeZone,
			};
};

export const isDraftTime = (time: unknown) =>
	parseDraftTime(time, "UTC") !== undefined;
export const isDraftHours = (hours: unknown) =>
	hours === "" || parseDraftHours(hours, "UTC") !== undefined;

// By round, the last one being for the rounds after it too: minutes, or null
// for as long as it takes.
const LONGEST_PICK = 30 * DAY_MINUTES;
export const isDraftPickTime = (times: unknown) =>
	Array.isArray(times) &&
	times.length > 0 &&
	times.length <= 100 &&
	times.every(
		(time) =>
			time === null ||
			(typeof time === "number" && time > 0 && time <= LONGEST_PICK),
	);
export const pickTimeOf = (times: readonly (number | null)[], round: number) =>
	times[Math.min(Math.max(round, 1), times.length) - 1] ?? null;
export const pickTimeText = (minutes: number) => {
	const [n, unit] =
		minutes >= 120 && minutes % 60 === 0
			? [minutes / 60, "hour"]
			: minutes < 1
				? [Math.round(minutes * 60), "second"]
				: [minutes, "minute"];
	return `${n} ${unit}${n === 1 ? "" : "s"}`;
};

// The lottery as everybody watches it drawn: a moment for them all to be there,
// and then a pick at a time, the last one first.
export const LOTTERY_LEAD_MS = 10_000;
export const LOTTERY_PICK_MS = 3000;
export const lotteryOver = (startedAt: number, picks: number) =>
	startedAt + (picks + 1) * LOTTERY_PICK_MS;

// ------------------------------------------------------------ TIMES OF DAY

const formats = new Map<string, Intl.DateTimeFormat>();
const formatOf = (timeZone: string) => {
	let format = formats.get(timeZone);
	if (!format) {
		format = new Intl.DateTimeFormat("en-US", {
			timeZone,
			hourCycle: "h23",
			year: "numeric",
			month: "numeric",
			day: "numeric",
			hour: "numeric",
			minute: "numeric",
			second: "numeric",
		});
		formats.set(timeZone, format);
	}
	return format;
};

// What a clock on the wall there shows, as if it were UTC's.
const wallAt = (at: number, timeZone: string) => {
	const parts: Record<string, number> = {};
	for (const { type, value } of formatOf(timeZone).formatToParts(at)) {
		parts[type] = Number(value);
	}
	return Date.UTC(
		parts.year!,
		parts.month! - 1,
		parts.day,
		parts.hour,
		parts.minute,
		parts.second,
	);
};

// The moment its clock shows this. (In the hour a clock skips in spring, that
// is an hour later.)
const momentOf = (wall: number, timeZone: string) => {
	let at = wall;
	for (let i = 0; i < 3; i++) {
		at += wall - wallAt(at, timeZone);
	}
	return at;
};

const dayOf = (at: number, timeZone: string) => {
	const wall = new Date(wallAt(at, timeZone));
	return (day: number, minutes: number) =>
		momentOf(
			Date.UTC(
				wall.getUTCFullYear(),
				wall.getUTCMonth(),
				wall.getUTCDate() + day,
				0,
				minutes,
			),
			timeZone,
		);
};

// The first time it's that time of day, from a moment on.
export const nextTimeOfDay = (
	from: number,
	{ minutes, timeZone }: { minutes: number; timeZone: string },
) => {
	const on = dayOf(from, timeZone);
	for (let day = 0; ; day++) {
		const at = on(day, minutes);
		if (at >= from) {
			return at;
		}
	}
};

// The next stretch the clock runs in, or the one it is in.
const nextStretch = (from: number, hours: DraftHours) => {
	const on = dayOf(from, hours.timeZone);
	const overnight = hours.to <= hours.from ? 1 : 0;
	for (let day = -1; ; day++) {
		const closes = on(day + overnight, hours.to);
		if (closes > from) {
			return { opens: on(day, hours.from), closes };
		}
	}
};

const isAlways = (hours: DraftHours | undefined): hours is undefined =>
	!hours || hours.from === hours.to;

// When a clock with this long left from a moment on is out of time.
export const draftClockOut = (
	from: number,
	ms: number,
	hours: DraftHours | undefined,
) => {
	if (isAlways(hours)) {
		return from + ms;
	}
	let left = ms;
	let at = from;
	for (;;) {
		const { opens, closes } = nextStretch(at, hours);
		const starts = Math.max(at, opens);
		if (starts + left <= closes) {
			return starts + left;
		}
		left -= closes - starts;
		at = closes;
	}
};

// How much of a stretch of time the clock ran.
export const draftClockRan = (
	from: number,
	till: number,
	hours: DraftHours | undefined,
) => {
	if (isAlways(hours)) {
		return Math.max(0, till - from);
	}
	let ran = 0;
	let at = from;
	while (at < till) {
		const { opens, closes } = nextStretch(at, hours);
		ran += Math.max(0, Math.min(closes, till) - Math.max(at, opens));
		at = closes;
	}
	return ran;
};

// When it runs again, if it stands still.
export const draftClockOpens = (now: number, hours: DraftHours | undefined) => {
	if (isAlways(hours)) {
		return undefined;
	}
	const { opens } = nextStretch(now, hours);
	return opens > now ? opens : undefined;
};

// -------------------------------------------------------------- AS SHOWN

const twoDigits = (n: number) => String(n).padStart(2, "0");
const asTime = (minutes: number) => {
	const inDay = ((minutes % DAY_MINUTES) + DAY_MINUTES) % DAY_MINUTES;
	return `${twoDigits(Math.floor(inDay / 60))}:${twoDigits(inDay % 60)}`;
};

// The time of day there when it's this time here. (As of now: one of them may
// change its clocks before the other.)
export const timeOfDayIn = (
	{ minutes, timeZone }: { minutes: number; timeZone: string },
	there: string,
	now = Date.now(),
) => {
	const apart = (wallAt(now, there) - wallAt(now, timeZone)) / MINUTE_MS;
	return asTime(minutes + Math.round(apart));
};
