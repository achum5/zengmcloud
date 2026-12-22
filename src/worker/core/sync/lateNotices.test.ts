import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { createLateNotices, type LateNotice } from "./lateNotices.ts";
import type { SyncNotification } from "./notifications.ts";

// A room: its one list of waiting messages, and the pushes made in it, one to
// an id.
const makeRoom = () => {
	const parked = new Map<string, LateNotice>();
	const pushes = new Map<string, { by: string; title: string; at: number }>();
	return {
		parked,
		pushes: () => [...pushes.values()],
		device: (clientId: string, online = () => true) => {
			const check = () => {
				if (!online()) {
					throw new Error("offline");
				}
			};
			return createLateNotices({
				transport: () => ({
					clientId,
					parkNotice: async (notice) => {
						check();
						parked.set(notice.id, structuredClone(notice));
					},
					fetchNotices: async () => {
						check();
						return [...parked.values()];
					},
					dropNotices: async (ids) => {
						check();
						for (const id of ids) {
							parked.delete(id);
						}
					},
				}),
				send: async ({ onceId, title }: SyncNotification) => {
					check();
					if (pushes.has(onceId!)) {
						return false;
					}
					pushes.set(onceId!, { by: clientId, title, at: Date.now() });
					return true;
				},
				now: Date.now,
				random: () => 0.5,
			});
		},
	};
};

const MINUTE = 60_000;
const notice = (title: string, minutes: number) => ({
	title,
	body: "",
	targetTids: [3],
	notBefore: Date.now() + minutes * MINUTE,
});

describe("phone messages waiting for a game to be over", () => {
	beforeEach(() => {
		vi.useFakeTimers({ now: 1_000_000 });
	});
	afterEach(() => {
		vi.useRealTimers();
	});

	test("the device that wrote it sends each as its game ends", async () => {
		const room = makeRoom();
		const closer = room.device("closer");
		const from = Date.now();
		await closer.hold(notice("late", 90));
		await closer.hold(notice("sooner", 20));
		assert.strictEqual(room.parked.size, 2);

		await vi.advanceTimersByTimeAsync(20 * MINUTE - 1000);
		assert.deepEqual(room.pushes(), []);
		await vi.advanceTimersByTimeAsync(80 * MINUTE);
		assert.deepEqual(room.pushes(), [
			{ by: "closer", title: "sooner", at: from + 20 * MINUTE },
			{ by: "closer", title: "late", at: from + 90 * MINUTE },
		]);
		assert.strictEqual(room.parked.size, 0);
	});

	test("another device sends it if that one is gone, and only once", async () => {
		const room = makeRoom();
		const closer = room.device("closer");
		await closer.hold(notice("late", 30));
		closer.stop();

		const b = room.device("b");
		const c = room.device("c");
		await vi.advanceTimersByTimeAsync(30 * MINUTE);
		// (Each saw the game end.)
		b.look(true);
		c.look(true);
		await vi.advanceTimersByTimeAsync(MINUTE);
		assert.deepEqual(room.pushes(), []);
		await vi.advanceTimersByTimeAsync(MINUTE);
		assert.strictEqual(room.pushes().length, 1);
		assert.strictEqual(room.parked.size, 0);
	});

	test("still here, the one that wrote it is first", async () => {
		const room = makeRoom();
		const closer = room.device("closer");
		const b = room.device("b");
		await closer.hold(notice("late", 30));
		b.look();
		await vi.advanceTimersByTimeAsync(40 * MINUTE);
		assert.deepEqual(
			room.pushes().map(({ by }) => by),
			["closer"],
		);
	});

	test("reconnected, that device picks its own back up", async () => {
		const room = makeRoom();
		const before = room.device("closer");
		const from = Date.now();
		await before.hold(notice("late", 30));
		before.stop();
		const after = room.device("closer");
		after.look();
		await vi.advanceTimersByTimeAsync(31 * MINUTE);
		assert.deepEqual(room.pushes(), [
			{ by: "closer", title: "late", at: from + 30 * MINUTE },
		]);
	});

	test("offline as the time comes, it goes out once back", async () => {
		const room = makeRoom();
		let online = true;
		const closer = room.device("closer", () => online);
		await closer.hold(notice("late", 10));
		online = false;
		await vi.advanceTimersByTimeAsync(12 * MINUTE);
		assert.deepEqual(room.pushes(), []);
		online = true;
		await vi.advanceTimersByTimeAsync(MINUTE);
		assert.strictEqual(room.pushes().length, 1);
		assert.strictEqual(room.parked.size, 0);
	});

	test("nobody was here for it: a day later it's dropped unsent", async () => {
		const room = makeRoom();
		const closer = room.device("closer");
		await closer.hold(notice("late", 10));
		closer.stop();
		await vi.advanceTimersByTimeAsync(24 * 60 * MINUTE);
		room.device("b").look();
		await vi.advanceTimersByTimeAsync(5 * MINUTE);
		assert.deepEqual(room.pushes(), []);
		assert.strictEqual(room.parked.size, 0);
	});
});
