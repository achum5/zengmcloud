// WHAT THE SERVER MAY COST ITS OWNER. The project has an allowance, which fills
// up slowly and holds only so much, so that whatever goes wrong - a server that
// hangs or keeps going down, a stranger with the league's link - no 31 days
// cost more than the limit, and a league that ran into it goes on some hours
// later instead of next month.
//
// It goes by Google's own counts (usage.ts), of everything in the project,
// whoever caused it. So there is nothing here to keep, or to lose when a server
// goes down.

const HOUR_MS = 60 * 60_000;
const DAY_MS = 24 * HOUR_MS;
export const WINDOW_MS = 31 * DAY_MS;

// What a project used in a stretch of time, and what it held then.
export type Use = {
	// When it ended, and how long it was.
	at: number;
	ms: number;
	// The servers' (all of the project's), and the calls they took.
	seconds: number;
	calls: number;
	// The database's.
	reads: number;
	writes: number;
	deletes: number;
	sentBytes: number;
	putBytes: number;
	goneBytes: number;
	heldBytes: number;
	// The full copies'.
	fileBytes: number;
};

// Google's prices, in dollars (12-2026), for a server of the size
// public/multiplayer_setup.py makes: 1 vCPU and 4 GiB.
const GIB = 2 ** 30;
const HOURS_A_MONTH = 730;
const PRICE = {
	seconds: 0.000024 + 4 * 0.0000025,
	calls: 0.4 / 1e6,
	reads: 0.03 / 1e5,
	// (With its deletion later.)
	writes: 0.1 / 1e5,
	deletes: 0.01 / 1e5,
	sentBytes: 0.12 / GIB,
	heldBytes: 0.15 / GIB / HOURS_A_MONTH,
	fileBytes: 0.02 / GIB / HOURS_A_MONTH,
};
// Of the places the setup knows, these cost up to this much more.
const DEARER_PLACES = new Set(["asia-southeast1", "australia-southeast1"]);
const DEARER = 1.6;
// Free: this much of the database each day (Google's day, on the Pacific's
// clock), and this much sent in a month. (The server's free hours are for all
// the projects on the same card together, so they aren't counted on: it costs
// less than this makes it.)
const FREE_A_DAY = { reads: 50_000, writes: 20_000, deletes: 20_000 };
const FREE_SENT = 10 * GIB;
const FREE_HELD = GIB;
const GOOGLES_DAY_STARTS_MS = 8 * HOUR_MS;

// This much of the limit may go at once, and the rest comes back bit by bit.
const AT_ONCE = 1 / 5;
// Once it has run out, the server is back with this many hours' worth.
const BACK_WITH_HOURS = 6;

export type Spending = {
	// In dollars. Under 0: it has run out.
	left: number;
	// When there is enough again.
	backAt: number;
	// Whether the database alone uses more than comes back. (The server's door
	// shut doesn't stop that.)
	database: boolean;
};

export const spendingOf = (
	uses: readonly Use[],
	{ limit, place, now }: { limit: number; place: string; now: number },
): Spending => {
	const dearer = DEARER_PLACES.has(place) ? DEARER : 1;
	const holds = limit * AT_ONCE;
	const anHour = (limit - holds) / (WINDOW_MS / HOUR_MS);

	let left = holds;
	let sent = 0;
	let held = 0;
	let databaseToday = 0;
	let day: number | undefined;
	let used = { reads: 0, writes: 0, deletes: 0 };
	for (const use of uses) {
		const hours = use.ms / HOUR_MS;
		const today = Math.floor((use.at - 1 - GOOGLES_DAY_STARTS_MS) / DAY_MS);
		if (today !== day) {
			day = today;
			used = { reads: 0, writes: 0, deletes: 0 };
		}
		let database = 0;
		for (const key of ["reads", "writes", "deletes"] as const) {
			const before = Math.max(0, used[key] - FREE_A_DAY[key]);
			used[key] += use[key];
			database +=
				(Math.max(0, used[key] - FREE_A_DAY[key]) - before) * PRICE[key];
		}
		const sentBefore = Math.max(0, sent - FREE_SENT);
		sent += use.sentBytes;
		// (Google counts what is held only now and then: till then, all that was
		// put there and not taken away again.)
		held = Math.max(0, held + use.putBytes - use.goneBytes);
		database +=
			(Math.max(0, sent - FREE_SENT) - sentBefore) * PRICE.sentBytes +
			Math.max(0, Math.max(use.heldBytes, held) - FREE_HELD) *
				PRICE.heldBytes *
				hours;
		const cost =
			database +
			use.seconds * PRICE.seconds +
			use.calls * PRICE.calls +
			use.fileBytes * PRICE.fileBytes * hours;
		left = Math.min(holds, left + anHour * hours) - cost * dearer;
		if (use.at > now - DAY_MS) {
			databaseToday += database * dearer;
		}
	}
	const short = Math.max(0, BACK_WITH_HOURS * anHour - left);
	return {
		left,
		// (By then nothing of it counts any more.)
		backAt: now + Math.min(WINDOW_MS, (short / anHour) * HOUR_MS),
		database: databaseToday > 24 * anHour,
	};
};
