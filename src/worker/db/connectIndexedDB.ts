import { openDB, wrap } from "@dumbmatter/idb";
import type {
	IDBPDatabase,
	IDBPTransaction,
	StoreNames,
} from "@dumbmatter/idb";
import { WEBSITE_ROOT } from "../../common/constants.ts";
import { logEvent, toUI } from "../util/index.ts";
import { errorText, loadLog } from "../util/loadLog.ts";
import {
	isAbortError,
	isTransientTransactionError,
	readAgainOnConnection,
} from "./interruptedRead.ts";

const storageNearlyFull = async (): Promise<boolean> => {
	try {
		const storage = (globalThis as any).navigator?.storage;
		if (!storage?.estimate) {
			return false;
		}
		const { usage, quota } = (await storage.estimate()) as {
			usage?: number;
			quota?: number;
		};
		return (
			usage !== undefined &&
			quota !== undefined &&
			quota > 0 &&
			usage / quota > 0.9
		);
	} catch {
		return false;
	}
};

// If duplicate message is sent multiple times in a row (like IndexedDB transaction abort with many open requests), only show one
// ReturnType rather than number because bbgm-rosters type checks this with Node types
const debounceMessagesStore = new Map<string, ReturnType<typeof setTimeout>>();
const stopBecauseDebounce = (text: string) => {
	const timeoutID = debounceMessagesStore.get(text);
	if (timeoutID === undefined) {
		const newTimeoutID = setTimeout(() => {
			debounceMessagesStore.delete(text);
		}, 1000);
		debounceMessagesStore.set(text, newTimeoutID);
		return false;
	}
	return true;
};

const connectIndexedDB = async <DBTypes>({
	name,
	version,
	create,
	migrate,
	lid,
	quiet,
}: {
	name: string;
	version: number;
	lid: number;
	// Whoever uses the connection deals with its errors, a lost connection
	// included (core/league/importBuffer.ts): nothing is shown for them here
	quiet?: boolean;
	create: (db: IDBPDatabase<DBTypes>) => void;
	migrate: (a: {
		db: IDBPDatabase<DBTypes>;
		lid: number;
		oldVersion: number;
		transaction: IDBPTransaction<
			DBTypes,
			StoreNames<DBTypes>[],
			"versionchange"
		>;
	}) => Promise<void>;
}) => {
	const db = await openDB<DBTypes>(name, version, {
		async upgrade(db, oldVersion, newVersion, transaction) {
			loadLog(`${name}: upgrade ${oldVersion} -> ${newVersion}`);
			transaction.addEventListener("complete", () => {
				loadLog(`${name}: upgrade saved`);
			});
			transaction.addEventListener("abort", () => {
				loadLog(`${name}: upgrade aborted ${errorText(transaction.error)}`);
			});
			try {
				if (oldVersion === 0) {
					create(db);
				} else {
					await migrate({ db, lid, oldVersion, transaction });
				}
				loadLog(`${name}: upgrade steps run`);
			} catch (error) {
				loadLog(`${name}: upgrade failed ${errorText(error)}`);
				void toUI("bugsnagNotify", [error]);
				console.log(error);
				transaction.abort();
			}
		},
		blocked(currentVersion, blockedVersion) {
			loadLog(
				`${name}: open blocked by another open copy (version ${currentVersion} -> ${blockedVersion})`,
			);
			logEvent({
				type: "error",
				text: "Please close any other open tabs.",
				saveToDb: false,
			});
		},
		blocking() {
			db.close();
		},
		terminated() {
			loadLog(`${name}: connection terminated by the browser`);
			if (quiet) {
				return;
			}
			logEvent({
				type: "error",
				text: "Something bad happened. Please try restarting your browser.",
				saveToDb: false,
				persistent: true,
			});
		},
	});

	readAgainOnConnection(db);

	if (quiet) {
		return db;
	}

	const quotaErrorMessage = `browser isn't letting the game store any more data!<br><br>Try <a href="/">deleting some old leagues</a> or deleting old data (Tools > Delete Old Data within a league). Clearing space elsewhere on your hard drive might help too. <a href="https://${WEBSITE_ROOT}/manual/debugging/quota-errors/"><b>Read this for more info.</b></a>`;

	// (Aborted: a word only if storage really is all but full.)
	const warnIfFull = () => {
		void storageNearlyFull().then((full) => {
			const text = `Your ${quotaErrorMessage}`;
			if (full && !stopBecauseDebounce(text)) {
				logEvent({
					type: "error",
					text,
					saveToDb: false,
					persistent: true,
				});
			}
		});
	};

	// (Its `done`, which only writes wait for, would otherwise be reported as
	// an unhandled rejection.)
	const quietDone = (tx: IDBTransaction | null | undefined) => {
		if (tx) {
			wrap(tx).done.catch(() => {});
		}
	};

	db.addEventListener("abort", (event: any) => {
		console.log(`${name} database abort event`, event.target.error);

		// A transaction that aborted because it went inactive under load self-heals
		// on the next attempt; don't nag the user about it.
		if (isTransientTransactionError(event.target.error)) {
			quietDone(event.target);
			return;
		}
		if (isAbortError(event.target.error)) {
			quietDone(event.target);
			warnIfFull();
			return;
		}

		let text: string | undefined;
		if (
			event.target.error &&
			event.target.error.name === "QuotaExceededError"
		) {
			text = `Your ${quotaErrorMessage}`;
		} else if (event.target.error) {
			text = `${name} database abort event: ${event.target.error.message}<br><br>Maybe your ${quotaErrorMessage}`;
		}

		if (text && !stopBecauseDebounce(text)) {
			logEvent({
				type: "error",
				text,
				saveToDb: false,
				persistent: true,
			});
		}

		if (event.target.error) {
			throw event.target.error;
		}
	});
	db.addEventListener("error", (event: any) => {
		console.log(`${name} database error event`, event.target.error);

		// A transient inactive-transaction error self-heals on the next attempt.
		// Rethrowing it here (below) would force the transaction to abort and pop a
		// SECOND toast, so bail out entirely: console-only, no toast, no rethrow.
		if (isTransientTransactionError(event.target.error)) {
			quietDone(event.target.transaction);
			return;
		}
		if (isAbortError(event.target.error)) {
			quietDone(event.target.transaction);
			warnIfFull();
			return;
		}

		if (event.target.error) {
			let text: string;
			if (event.target.error.message.includes("abort")) {
				text = `${name} database error event: ${event.target.error.message}<br><br>Maybe your ${quotaErrorMessage}`;
			} else {
				text = `${name} database error event: ${event.target.error.message}`;
			}

			if (!stopBecauseDebounce(text)) {
				logEvent({
					type: "error",
					text,
					saveToDb: false,
					persistent: true,
				});
			}

			throw event.target.error;
		}
	});

	return db;
};

export default connectIndexedDB;
