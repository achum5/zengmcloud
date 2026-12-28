import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { createLateNotices, type LateNotice } from "./lateNotices.ts";
import { postOfRows } from "./gameRows.ts";
import type { ChannelPost, SyncNotification } from "./notifications.ts";

// A room: its one list of waiting messages, and the pushes made in it, one to
// an id.
const makeRoom = () => {
	const parked = new Map<string, LateNotice>();
	const pushes = new Map<string, { by: string; title: string; at: number }>();
	return {
		parked,
		pushes: () => [...pushes.values()],
		device: (
			clientId: string,
			online = () => true,
			more: Partial<Parameters<typeof createLateNotices>[0]> = {},
		) => {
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
				...more,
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
		await closer.tell(notice("late", 90));
		await closer.tell(notice("sooner", 20));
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
		await closer.tell(notice("late", 30));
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
		await closer.tell(notice("late", 30));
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
		await before.tell(notice("late", 30));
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
		await closer.tell(notice("late", 10));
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
		await closer.tell(notice("late", 10));
		closer.stop();
		await vi.advanceTimersByTimeAsync(24 * 60 * MINUTE);
		room.device("b").look();
		await vi.advanceTimersByTimeAsync(5 * MINUTE);
		assert.deepEqual(room.pushes(), []);
		assert.strictEqual(room.parked.size, 0);
	});

	describe("a game played live on somebody's screen", () => {
		const week = {
			title: "Your week: 3-1, up to 4th",
			body: "",
			targetTids: [3],
			gids: [70, 71],
			onceId: "week-2026-5-3",
		};
		let live: Set<number>;
		const isLive = (gids: readonly number[]) =>
			gids.some((gid) => live.has(gid));
		beforeEach(() => {
			live = new Set([71]);
		});

		test("what tells of it goes out as it ends, and not before", async () => {
			const room = makeRoom();
			const closer = room.device("closer", undefined, { isLive });
			const from = Date.now();
			await closer.tell({ ...week, onceId: "other", gids: [70], title: "A" });
			assert.strictEqual(await closer.tell(week), undefined);
			// (A trade says nothing of any game.)
			await closer.tell({
				title: "Trade",
				body: "",
				targetTids: null,
				onceId: "trade",
			});
			// However long it's played, and whatever else is looked at meanwhile.
			for (let i = 0; i < 150; i++) {
				closer.recheck();
				await vi.advanceTimersByTimeAsync(MINUTE);
			}
			assert.deepEqual(
				room.pushes().map(({ title }) => title),
				["A", "Trade"],
			);
			live.clear();
			closer.recheck();
			await vi.advanceTimersByTimeAsync(0);
			assert.deepEqual(room.pushes().at(-1), {
				by: "closer",
				title: week.title,
				at: from + 150 * MINUTE,
			});
			assert.strictEqual(room.parked.size, 0);
		});

		test("another device sends it if that one is gone, once it knows", async () => {
			const room = makeRoom();
			const closer = room.device("closer", undefined, { isLive });
			await closer.tell(week);
			closer.stop();
			// (Just opened: any game can be live till the room has said.)
			let known = false;
			const b = room.device("b", undefined, {
				isLive: (gids) => !known || isLive(gids),
			});
			b.look();
			await vi.advanceTimersByTimeAsync(10 * MINUTE);
			known = true;
			b.recheck();
			await vi.advanceTimersByTimeAsync(10 * MINUTE);
			assert.deepEqual(room.pushes(), []);
			live.clear();
			b.recheck();
			await vi.advanceTimersByTimeAsync(MINUTE);
			assert.deepEqual(room.pushes(), []);
			await vi.advanceTimersByTimeAsync(MINUTE);
			assert.deepEqual(
				room.pushes().map(({ by }) => by),
				["b"],
			);
		});

		test("Discord waits for it too, and has it once", async () => {
			const room = makeRoom();
			const sent: SyncNotification[] = [];
			const closer = room.device("closer", undefined, {
				isLive,
				send: async (notice) => {
					sent.push(notice);
					return true;
				},
			});
			const post = { title: "3-1 this week, up to 4th" };
			await closer.tell({ ...week, post });
			await vi.advanceTimersByTimeAsync(10 * MINUTE);
			assert.deepEqual(sent, []);
			live.clear();
			closer.recheck();
			await vi.advanceTimersByTimeAsync(0);
			assert.deepEqual(
				sent.map(({ targetTids, post }) => [targetTids, post]),
				[[[3], post]],
			);
		});

		const rows = [70, 71, 72].map((gid) => ({
			gids: [gid],
			text: `Score ${gid}`,
			best: [{ score: gid, line: `Star ${gid}` }],
		}));
		const scores = {
			title: "Scores",
			body: "",
			targetTids: [],
			gids: [70, 71, 72],
			rows,
			post: postOfRows("Scores", rows),
		};

		test("the day's other scores go to Discord now, its own later, whoever is left", async () => {
			const room = makeRoom();
			const posted: string[] = [];
			const more = (known = true) => ({
				isLive: (gids: readonly number[]) => !known || isLive(gids),
				send: async (notice: SyncNotification) => {
					assert.notProperty(notice, "rows");
					const { text, body } = notice.post as ChannelPost;
					posted.push(`${text} / ${body}`);
					return true;
				},
			});
			const closer = room.device("closer", undefined, more());
			await closer.tell(scores);
			const first = "Score 70\nScore 72 / Best games:\nStar 72\nStar 70";
			assert.deepEqual(posted, [first]);
			closer.stop();
			const b = room.device("b", undefined, more());
			const c = room.device("c", undefined, more());
			b.look();
			c.look();
			await vi.advanceTimersByTimeAsync(20 * MINUTE);
			assert.deepEqual(posted, [first]);
			live.clear();
			b.recheck();
			await vi.advanceTimersByTimeAsync(5 * MINUTE);
			assert.deepEqual(posted, [first, "Score 71 / Best games:\nStar 71"]);
			assert.strictEqual(room.parked.size, 0);

			// (Nothing known yet of what is live: all of it waits, as one.)
			await room.device("d", undefined, more(false)).tell(scores);
			assert.lengthOf(posted, 2);
			assert.strictEqual(room.parked.size, 1);
		});

		test("Discord waits for whoever is still in that game, the phones don't", async () => {
			const room = makeRoom();
			live.clear();
			const watched = new Set([71]);
			const sent: unknown[] = [];
			const closer = room.device("closer", undefined, {
				isLive,
				playing: async () => ({ busy: new Set(), all: [3], watched }),
				send: async ({ targetTids, post }) => {
					sent.push([targetTids, post && post.text]);
					return true;
				},
			});
			await closer.tell({ ...scores, targetTids: null });
			await closer.tell({ ...week, post: { title: "", text: "week" } });
			await closer.tell({ ...scores, gids: [70], rows: undefined });
			const now = [
				[null, "Score 70\nScore 72"],
				[[3], false],
				[[], scores.post.text],
			];
			assert.deepEqual(sent, now);
			await vi.advanceTimersByTimeAsync(10 * MINUTE);
			assert.deepEqual(sent, now);
			watched.clear();
			await vi.advanceTimersByTimeAsync(2 * MINUTE);
			assert.sameDeepMembers(sent.slice(3), [
				[[], "Score 71"],
				[[], "week"],
			]);
			assert.strictEqual(room.parked.size, 0);
		});

		test("a game left paused for a day is still told of at its end", async () => {
			const room = makeRoom();
			const closer = room.device("closer", undefined, { isLive });
			await closer.tell(week);
			await vi.advanceTimersByTimeAsync(24 * 60 * MINUTE);
			assert.deepEqual(room.pushes(), []);
			live.clear();
			closer.recheck();
			await vi.advanceTimersByTimeAsync(0);
			assert.lengthOf(room.pushes(), 1);
		});

		test("a GM watching on another device is told after it, the rest now", async () => {
			const room = makeRoom();
			live.clear();
			const busy = new Set([3]);
			const sent: [string, number[] | null][] = [];
			const closer = room.device("closer", undefined, {
				isLive,
				playing: async () => ({ busy, all: [1, 2, 3] }),
				send: async ({ title, targetTids }) => {
					sent.push([title, targetTids]);
					return true;
				},
			});
			await closer.tell(week);
			await closer.tell({
				title: "Playoff scores",
				body: "",
				targetTids: null,
				gids: [70],
			});
			await closer.tell({ title: "Trade", body: "", targetTids: null });
			await vi.advanceTimersByTimeAsync(20 * MINUTE);
			assert.deepEqual(sent, [
				["Playoff scores", [1, 2]],
				["Trade", null],
			]);
			busy.clear();
			await vi.advanceTimersByTimeAsync(2 * MINUTE);
			assert.sameDeepMembers(sent.slice(2), [
				[week.title, [3]],
				["Playoff scores", [3]],
			]);
			assert.strictEqual(room.parked.size, 0);
		});
	});
});
