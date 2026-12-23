// READS THE PHONE CUT OFF.
//
// When an iPhone puts the app away (another app, the screen locked), Safari
// aborts every database transaction in progress there and then, and says
// nothing until the app is back: the next thing asked of that transaction
// fails ("Attempt to iterate a cursor that doesn't exist", "... without an
// in-progress transaction"). Nothing is wrong with the database, and the same
// read asked again works. So a read is asked again rather than failing
// whatever wanted it - opening a league, 12-23. (A write is retried by what
// keeps it: Cache.flush, the heartbeat.)

// A transient IndexedDB transaction hiccup: the transaction went INACTIVE
// before one of its requests could run. WebKit does this under write pressure,
// and iOS aggressively kills in-flight transactions when a PWA is backgrounded
// ("Attempt to get a record from database without an in-progress
// transaction"). The failed operation here is always retried or best-effort
// and self-heals on the next attempt - reads (readAgain below), the cache's
// flush, the per-second league heartbeat, the phase-text cache, and the
// multiplayer sync watermark all re-run - so it must NOT be surfaced as a
// persistent, scary error toast. Worse, rethrowing it (connectIndexedDB.ts)
// forces the transaction to abort, which pops a SECOND toast. We detect these
// and keep them console-only: no toast, no rethrow.
export const isTransientTransactionError = (error: any): boolean => {
	if (!error) {
		return false;
	}
	if (
		error.name === "TransactionInactiveError" ||
		error.name === "InvalidStateError"
	) {
		return true;
	}
	const message = typeof error.message === "string" ? error.message : "";
	return /in-progress transaction|cursor that doesn't exist|aborted while its process was suspended|transaction (is )?(not active|inactive|has finished|is finished)/i.test(
		message,
	);
};

// An operation aborted is usually nothing wrong at all: a transaction the
// game cancelled itself (sync catching up, replacing stale work), or one the
// browser cut off as the app went into the background on a phone. Only when
// storage really is all but full is it worth telling anybody about.
export const isAbortError = (error: any): boolean =>
	!!error &&
	(error.name === "AbortError" ||
		(typeof error.message === "string" &&
			/operation was aborted/i.test(error.message)));

// Worth asking again: anything above, but not a connection that was closed
// (another league opened meanwhile), which stays closed.
const isInterruptedRead = (error: any): boolean =>
	(isTransientTransactionError(error) || isAbortError(error)) &&
	!/connection is clos/i.test(String(error.message));

const MAX_TRIES = 5;

// Run a read, again from its start if it was cut off. `read` must open its
// own transaction each time, and be safe to repeat. Only for reads.
export const readAgain = async <T>(read: () => Promise<T>): Promise<T> => {
	for (let tries = 1; ; tries++) {
		try {
			return await read();
		} catch (error) {
			if (tries >= MAX_TRIES || !isInterruptedRead(error)) {
				throw error;
			}
			console.log("Database read cut off, reading again", error);
			await new Promise<void>((resolve) => {
				setTimeout(resolve, 50 * tries);
			});
		}
	}
};

const READ_METHODS = [
	"get",
	"getKey",
	"getAll",
	"getAllKeys",
	"count",
	"getFromIndex",
	"getKeyFromIndex",
	"getAllFromIndex",
	"getAllKeysFromIndex",
	"countFromIndex",
] as const;

// A connection's own one-call reads (db.get, db.getAllFromIndex...), each a
// transaction of its own, asked again when cut off.
export const readAgainOnConnection = (db: object) => {
	const methods = db as Record<
		string,
		((...args: unknown[]) => Promise<unknown>) | undefined
	>;
	for (const name of READ_METHODS) {
		const read = methods[name];
		if (read) {
			methods[name] = (...args) => readAgain(() => read.apply(db, args));
		}
	}
};
