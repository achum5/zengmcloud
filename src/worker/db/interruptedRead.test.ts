import { assert, describe, test } from "vitest";
import {
	isAbortError,
	isTransientTransactionError,
	readAgain,
} from "./interruptedRead.ts";

describe("isTransientTransactionError", () => {
	test("matches the iOS inactive-transaction hiccup that self-heals", () => {
		// The exact WebKit message + DOMException name for the reported bug.
		assert.strictEqual(
			isTransientTransactionError({
				name: "TransactionInactiveError",
				message:
					"Attempt to get a record from database without an in-progress transaction",
			}),
			true,
		);
		assert.strictEqual(
			isTransientTransactionError({
				name: "UnknownError",
				message:
					"Attempt to get a record from database without an in-progress transaction",
			}),
			true,
		);
		assert.strictEqual(
			isTransientTransactionError({ name: "InvalidStateError", message: "" }),
			true,
		);
		assert.strictEqual(
			isTransientTransactionError({
				name: "Error",
				message: "The transaction is inactive or finished.",
			}),
			true,
		);
	});

	test("does NOT match a real, actionable quota error", () => {
		// Genuine out-of-space must still surface its persistent toast.
		assert.strictEqual(
			isTransientTransactionError({
				name: "QuotaExceededError",
				message: "The quota has been exceeded.",
			}),
			false,
		);
	});

	test("does NOT match other genuine errors, or empty input", () => {
		assert.strictEqual(
			isTransientTransactionError({
				name: "ConstraintError",
				message: "Key already exists in the object store.",
			}),
			false,
		);
		assert.strictEqual(isTransientTransactionError(undefined), false);
		assert.strictEqual(isTransientTransactionError(null), false);
	});
});

describe("isAbortError", () => {
	test("an aborted operation - a cancelled transaction, the app put in the background - is one", () => {
		assert.isTrue(
			isAbortError({
				name: "AbortError",
				message: "The operation was aborted.",
			}),
		);
		assert.isTrue(
			isAbortError({ name: "Error", message: "The operation was aborted." }),
		);
	});
	test("running out of room, or anything else, is not", () => {
		assert.isFalse(
			isAbortError({ name: "QuotaExceededError", message: "Quota exceeded" }),
		);
		assert.isFalse(
			isAbortError({ name: "UnknownError", message: "Internal error" }),
		);
		assert.isFalse(isAbortError(null));
	});
});

describe("reads cut off as the phone puts the app away", () => {
	const cutOff = new DOMException(
		"Attempt to iterate a cursor that doesn't exist",
		"UnknownError",
	);

	test("a cursor gone with its transaction is the same hiccup", () => {
		assert.isTrue(isTransientTransactionError(cutOff));
	});

	test("are asked again", async () => {
		let tries = 0;
		const value = await readAgain(async () => {
			tries += 1;
			if (tries < 3) {
				throw cutOff;
			}
			return "row";
		});
		assert.strictEqual(value, "row");
		assert.strictEqual(tries, 3);
	});

	test("but not forever, and nothing else is", async () => {
		const failing = async (error: Error) => {
			let tries = 0;
			let thrown;
			try {
				await readAgain(async () => {
					tries += 1;
					throw error;
				});
			} catch (error_) {
				thrown = error_;
			}
			assert.strictEqual(thrown, error);
			return tries;
		};
		assert.strictEqual(await failing(cutOff), 5);
		assert.strictEqual(await failing(new Error("Some bug")), 1);
		// Another league was opened: this connection stays closed.
		assert.strictEqual(
			await failing(
				new DOMException(
					"The database connection is closing.",
					"InvalidStateError",
				),
			),
			1,
		);
	});
});
