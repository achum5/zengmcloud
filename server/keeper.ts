// KEEPS THE PROJECT WITHIN WHAT IT MAY COST (spending.ts). Once it has run out,
// the server is shut: GMs' devices are told till when, and Google turns every
// call away at the door, for which it charges nothing. Where it's the database
// that costs, that is closed too. The league is as it was last saved. Later,
// when there is enough again, it all opens by itself.
//
// Every step can be done twice: whichever server comes next goes on from what
// is there.

import { spendingOf, WINDOW_MS, type Use } from "./spending.ts";

// It's looked at this often, also with the server asleep (Cloud Tasks wakes it
// for that): the database can be used without it.
export const CHECK_MS = 15 * 60_000;
export const nextCheck = (now: number) =>
	(Math.floor(now / CHECK_MS) + 1) * CHECK_MS;
// With Google's counts not to be had for this long, it's shut till they are.
const BLIND_MS = 60 * 60_000;
// Devices hear that it's shut before the database is.
const HEARD_MS = 10_000;
const WOKEN_IN_MS = 20_000;

const REST_FILE = "resting.json";
export type Resting = { since: number; till: number; database: boolean };

export type Surroundings = {
	files: {
		get(path: string): Promise<Uint8Array | undefined>;
		put(path: string, body: string, type: string): Promise<void>;
		drop(path: string): Promise<void>;
		list(prefix: string): Promise<string[]>;
	};
	usage(from: number, now: number): Promise<Use[]>;
	openDoor(open: boolean): Promise<void>;
	openDatabase(open: boolean): Promise<void>;
	// The devices of a league, till when. (Undefined: it's back.)
	tell(code: string, till: number | undefined): Promise<void>;
	wake(code: string, at: number): Promise<void>;
	checkAt(at: number): Promise<void>;
	// Nothing is being played or saved.
	idle(): Promise<void>;
	pause(ms: number): Promise<unknown>;
	log(event: string, data: Record<string, unknown>): void;
};

export class Keeper {
	// Whether Google's counts have been had.
	counted = false;
	// Whether the next look has been asked for: without it nothing would ever
	// open a shut server again.
	comesBack = false;
	private lastCounted = Date.now();
	private failed = false;
	private its: Surroundings;
	private limit: number;
	private place: string;
	private from: number;
	private onRest: (till: number | undefined) => void;

	constructor(
		its: Surroundings,
		{
			limit,
			place,
			from,
		}: {
			// Dollars in a month.
			limit: number;
			place: string;
			// What was used before this isn't counted.
			from: number;
		},
		onRest: Keeper["onRest"],
	) {
		this.its = its;
		this.limit = limit;
		this.place = place;
		this.from = from;
		this.onRest = onRest;
	}

	async resting(): Promise<Resting | undefined> {
		const saved = await this.its.files.get(REST_FILE);
		const resting = saved && JSON.parse(Buffer.from(saved).toString("utf8"));
		this.onRest(resting?.till);
		return resting;
	}

	private async leagues() {
		const files = await this.its.files.list("rooms/");
		return [...new Set(files.map((name) => name.split("/")[1]!))];
	}

	// (What can't be done now is no reason to leave the rest: it's done the next
	// time it's looked at.)
	private async attempt<T>(what: string, run: () => Promise<T>) {
		try {
			return await run();
		} catch (error) {
			this.failed = true;
			this.its.log("failed", { what, why: (error as Error).message });
		}
	}

	private forEachLeague(what: string, run: (code: string) => Promise<void>) {
		return this.attempt(what, async () => {
			for (const code of await this.leagues()) {
				await this.attempt(what, () => run(code));
			}
		});
	}

	private async spending(now: number) {
		try {
			const from = Math.max(this.from, now - WINDOW_MS);
			const uses = await this.its.usage(from, now);
			const spending = spendingOf(uses, {
				limit: this.limit,
				place: this.place,
				now,
			});
			const all = (key: keyof Use) =>
				Math.round(uses.reduce((sum, use) => sum + use[key], 0));
			this.its.log("spending", {
				left: Number(spending.left.toFixed(4)),
				seconds: all("seconds"),
				reads: all("reads"),
				writes: all("writes"),
				sentBytes: all("sentBytes"),
				putBytes: all("putBytes"),
				goneBytes: all("goneBytes"),
			});
			this.counted = true;
			this.lastCounted = now;
			return spending;
		} catch (error) {
			this.its.log("no counts", { why: (error as Error).message });
			return now - this.lastCounted < BLIND_MS
				? undefined
				: { left: 0, backAt: now, database: false };
		}
	}

	async look() {
		const now = Date.now();
		this.failed = false;
		await this.attempt("next check", () => this.its.checkAt(nextCheck(now)));
		this.comesBack = !this.failed;
		const resting = await this.attempt("resting", () => this.resting());
		const spending = await this.spending(now);
		if (!spending) {
			return;
		}
		const { left, backAt, database } = spending;
		if (left <= 0 || (resting && now < backAt)) {
			const till = nextCheck(Math.max(now, backAt - 1));
			await this.shut({
				since: resting?.since ?? now,
				// (Told once, and not again for a quarter of an hour more or less.)
				till:
					resting &&
					resting.till > now &&
					Math.abs(till - resting.till) <= CHECK_MS
						? resting.till
						: till,
				database: database || resting?.database === true,
			});
		} else if (resting) {
			await this.open(resting);
		}
	}

	private async shut(resting: Resting) {
		const { its } = this;
		// (From here on no server plays anything.)
		this.onRest(resting.till);
		its.log("shut", resting);
		await this.attempt("rest", () =>
			its.files.put(REST_FILE, JSON.stringify(resting), "application/json"),
		);
		await this.attempt("door", () => its.openDoor(false));
		await its.idle();
		await this.forEachLeague("tell", (code) => its.tell(code, resting.till));
		if (resting.database) {
			await its.pause(HEARD_MS);
			await this.attempt("database", () => its.openDatabase(false));
		}
	}

	private async open(resting: Resting) {
		const { its } = this;
		if (resting.database) {
			await this.attempt("database", () => its.openDatabase(true));
		}
		await this.attempt("door", () => its.openDoor(true));
		if (this.failed) {
			return;
		}
		// (Woken only once it's open, and asked for before: a server that goes
		// down in between leaves none asleep.)
		const at = Date.now() + WOKEN_IN_MS;
		await this.forEachLeague("wake", (code) => its.wake(code, at));
		await this.forEachLeague("tell", (code) => its.tell(code, undefined));
		await its.files.drop(REST_FILE);
		this.onRest(undefined);
		its.log("open", {});
	}
}
