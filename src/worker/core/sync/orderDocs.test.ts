import { afterEach, assert, beforeEach, test, vi } from "vitest";
import type { Firestore } from "firebase/firestore";

// The room's orders, and what goes wrong on the way there and back.
const room = vi.hoisted(() => ({
	docs: new Map<string, any>(),
	writes: 0,
	// What becomes of each try, in order (undefined: it goes through).
	tries: [] as ("lost" | "answerLost" | "hangs" | undefined)[],
	// How many reads fail before one gets there.
	readsFail: 0,
}));

vi.mock("firebase/firestore", () => {
	const failed = (code: string) => Object.assign(new Error(code), { code });
	return {
		doc: (_db: unknown, ...path: string[]) => path.join("/"),
		serverTimestamp: () => "now",
		onSnapshot: () => () => {},
		runTransaction: async (
			_db: unknown,
			update: (transaction: unknown) => Promise<void>,
		) => {
			let goes: (typeof room.tries)[number] | undefined;
			let write: [string, any] | undefined;
			await update({
				get: async (ref: string) => {
					if (room.readsFail > 0) {
						room.readsFail -= 1;
						throw failed("unavailable");
					}
					// (As server/rules.ts has it.)
					if (!room.docs.has(ref)) {
						throw failed("permission-denied");
					}
					return { data: () => room.docs.get(ref) };
				},
				set: (ref: string, data: unknown) => {
					goes = room.tries.shift();
					write = [ref, data];
				},
			});
			if (goes === "lost") {
				throw failed("unavailable");
			}
			if (room.docs.has(write![0])) {
				throw failed("permission-denied");
			}
			room.docs.set(...write!);
			room.writes += 1;
			if (goes === "answerLost") {
				throw failed("unavailable");
			}
			if (goes === "hangs") {
				return new Promise(() => {});
			}
		},
	};
});
vi.mock("firebase/auth", () => ({ getAuth: () => ({}) }));

import { putOrder } from "./orderDocs.ts";

const DAY = {
	tid: 3,
	name: "call",
	param: "One day",
	key: "k",
	uid: "u",
};
const send = async () => {
	const answer = putOrder({} as Firestore, "room", "id1", DAY).then(
		(sent) => ({ sent }),
		(error: Error) => ({ error: error.message }),
	);
	await vi.advanceTimersByTimeAsync(60_000);
	return answer;
};

beforeEach(() => {
	vi.useFakeTimers();
	room.docs.clear();
	room.writes = 0;
	room.tries = [];
	room.readsFail = 0;
});
afterEach(() => {
	vi.useRealTimers();
});

const SENT = { sent: { place: "id1", param: JSON.stringify("One day") } };

test("an order gets there once, whatever is lost on the way", async () => {
	assert.deepEqual(await send(), SENT);
	assert.strictEqual(room.writes, 1);
	for (const tries of [
		["lost"],
		["lost", "lost"],
		["answerLost"],
		["lost", "answerLost"],
		["hangs"],
	] as const) {
		for (const readsFail of [0, 3]) {
			room.docs.clear();
			room.writes = 0;
			room.tries = [...tries];
			room.readsFail = readsFail;
			assert.deepEqual(await send(), SENT, `${tries}, ${readsFail}`);
			assert.strictEqual(room.writes, 1);
		}
	}
});

test("one that may have got there isn't said to be lost", async () => {
	room.tries = ["answerLost"];
	room.readsFail = Infinity;
	const { error } = (await send()) as { error: string };
	assert.match(error, /whether it was done/);
	assert.strictEqual(room.writes, 1);
});

test("one that isn't allowed is turned down at once", async () => {
	// (Somebody else's there: not this one.)
	room.docs.set("leagues/room/orders/id1", { param: "x" });
	const { error } = (await send()) as { error: string };
	assert.strictEqual(error, "permission-denied");
	assert.strictEqual(room.writes, 0);
});
