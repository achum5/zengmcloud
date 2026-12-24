// WHAT THE SERVER MAY COST ITS OWNER. The project has an allowance, which fills
// up slowly and holds only so much, so that whatever goes wrong - a server that
// hangs or keeps going down, a stranger with the league's link - no 31 days
// cost more than the limit, and a league that ran into it goes on some hours
// later instead of next month.
//
// It goes by Google's own counts (usage.ts), of everything in the project,
// whoever caused it. So there is nothing here to keep, or to lose when a server
// goes down.

import type { ServerBill } from "../src/common/leagueServer.ts";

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
const SERVER_GIB = 4;
const PRICE = {
	cpuSeconds: 0.000024,
	gibSeconds: 0.0000025,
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
// clock), and this much sent in a month.
const FREE_A_DAY = { reads: 50_000, writes: 20_000, deletes: 20_000 };
const FREE_SENT = 10 * GIB;
const FREE_HELD = GIB;
const GOOGLES_DAY_STARTS_MS = 8 * HOUR_MS;
// And each month, for all the projects on the same card together: of a server,
// and of files, those only in some places. (So they aren't counted on for the
// limit. It costs less than that makes it.)
const FREE_SERVER = {
	cpuSeconds: 180_000,
	gibSeconds: 360_000,
	calls: 2_000_000,
};
const FREE_FILES = 5 * GIB;
const FREE_FILES_IN = new Set(["us-central1", "us-east1", "us-west1"]);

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

type Where = { place: string };

// What each stretch of time cost, in dollars, and how much of what is free each
// day of the database was used by then.
const costsOf = (uses: readonly Use[], { place }: Where) => {
	const dearer = DEARER_PLACES.has(place) ? DEARER : 1;
	let sent = 0;
	let held = 0;
	let day: number | undefined;
	let used = { reads: 0, writes: 0, deletes: 0 };
	return uses.map((use) => {
		const hours = use.ms / HOUR_MS;
		const today = Math.floor((use.at - 1 - GOOGLES_DAY_STARTS_MS) / DAY_MS);
		if (today !== day) {
			day = today;
			used = { reads: 0, writes: 0, deletes: 0 };
		}
		let database = 0;
		let freeUsed = 0;
		for (const key of ["reads", "writes", "deletes"] as const) {
			const before = Math.max(0, used[key] - FREE_A_DAY[key]);
			used[key] += use[key];
			freeUsed = Math.max(freeUsed, used[key] / FREE_A_DAY[key]);
			database +=
				(Math.max(0, used[key] - FREE_A_DAY[key]) - before) * PRICE[key];
		}
		const sentBefore = Math.max(0, sent - FREE_SENT);
		sent += use.sentBytes;
		// (Google counts what is held only now and then: till then, all that was
		// put there and not taken away again.)
		held = Math.max(0, held + use.putBytes - use.goneBytes);
		const holds = Math.max(use.heldBytes, held);
		database +=
			(Math.max(0, sent - FREE_SENT) - sentBefore) * PRICE.sentBytes +
			Math.max(0, holds - FREE_HELD) * PRICE.heldBytes * hours;
		return {
			// (Without what is free of these two.)
			server: {
				cpuSeconds: use.seconds * PRICE.cpuSeconds * dearer,
				gibSeconds: use.seconds * SERVER_GIB * PRICE.gibSeconds * dearer,
				calls: use.calls * PRICE.calls * dearer,
			},
			files: use.fileBytes * PRICE.fileBytes * hours * dearer,
			database: database * dearer,
			freeUsed: Math.max(freeUsed, sent / FREE_SENT, holds / FREE_HELD),
		};
	});
};

export const spendingOf = (
	uses: readonly Use[],
	{ limit, place, now }: Where & { limit: number; now: number },
): Spending => {
	const holds = limit * AT_ONCE;
	const anHour = (limit - holds) / (WINDOW_MS / HOUR_MS);

	let left = holds;
	let databaseToday = 0;
	for (const [i, cost] of costsOf(uses, { place }).entries()) {
		const { at, ms } = uses[i]!;
		const { cpuSeconds, gibSeconds, calls } = cost.server;
		left =
			Math.min(holds, left + anHour * (ms / HOUR_MS)) -
			(cpuSeconds + gibSeconds + calls + cost.files + cost.database);
		if (at > now - DAY_MS) {
			databaseToday += cost.database;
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

// Google bills by the month, on the same clock.
export const monthStart = (now: number) => {
	const there = new Date(now - GOOGLES_DAY_STARTS_MS);
	return (
		Date.UTC(there.getUTCFullYear(), there.getUTCMonth()) +
		GOOGLES_DAY_STARTS_MS
	);
};

// What a month so far comes to for the owner, with what is free taken off, as
// if nothing else were on their card.
export const billOf = (
	uses: readonly Use[],
	{ limit, place }: Where & { limit: number },
): ServerBill => {
	const costs = costsOf(uses, { place });
	const sum = (values: number[]) => values.reduce((all, n) => all + n, 0);

	let server = 0;
	let serverFree = 0;
	for (const key of ["cpuSeconds", "gibSeconds", "calls"] as const) {
		// (Google takes it off in dollars, by its cheapest places' prices.)
		const free = FREE_SERVER[key] * PRICE[key];
		const cost = sum(costs.map((cost) => cost.server[key]));
		server += Math.max(0, cost - free);
		serverFree = Math.max(serverFree, cost / free);
	}

	const files = sum(costs.map((cost) => cost.files));
	const filesFree = FREE_FILES * PRICE.fileBytes * HOURS_A_MONTH;
	return {
		limit,
		server: { cost: server, freeUsed: serverFree },
		database: {
			cost: sum(costs.map((cost) => cost.database)),
			freeUsed: Math.max(0, ...costs.map((cost) => cost.freeUsed)),
		},
		files: FREE_FILES_IN.has(place)
			? { cost: Math.max(0, files - filesFree), freeUsed: files / filesFree }
			: { cost: files },
	};
};
