import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	ORDER_GOOD_FOR_MS,
	SERVER_ID,
	serverIn,
	type CommissionerCall,
	type LeagueServer,
	type OrderAnswer,
	type ServerOrder,
} from "../../../common/leagueServer.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import * as toUI from "../../util/toUI.ts";
import { setSyncEngine } from "./engineHolder.ts";
import {
	askServerForAutoPlay,
	askServerToCall,
	inChargeHere,
	isCommissioner,
	leagueServerChanged,
	setupLeagueServer,
	teardownLeagueServer,
	wakeIfWaiting,
} from "./leagueServer.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";
import type { SyncTransport } from "./types.ts";

const pack = (value: unknown) =>
	compressSerialized(serializeChangeset(value as any));
const unpack = async (packed: unknown) =>
	deserializeChangeset(await decompressSerialized(packed as string)) as any;

// A room with a server: what it is sent, and what it answers.
class ServerRoom {
	server: LeagueServer = { url: "https://league.example" };
	sent = new Map<string, ServerOrder>();
	answers = new Map<string, OrderAnswer>();
	listening = new Map<string, (answer: OrderAnswer) => void>();
	wakes: number[] = [];
	up = true;
	offline = false;
	caughtUp = 0;
	answerWith: ((order: ServerOrder) => Promise<OrderAnswer>) | undefined;

	engine = {
		getAuthority: () => ({
			holderId: SERVER_ID,
			holderName: "The league's server",
			server: this.server,
		}),
		isAuthority: () => false,
		isCaughtUp: () => true,
		catchUp: async () => {
			this.caughtUp += 1;
			return true;
		},
		kickCatchUp: () => {},
	};

	transport: Partial<SyncTransport> = {
		sendOrder: async (id, order) => {
			if (this.offline) {
				throw new Error("offline");
			}
			this.sent.set(id, order);
		},
		subscribeOrderAnswer: (id, onAnswer) => {
			this.listening.set(id, onAnswer);
			return () => {
				this.listening.delete(id);
			};
		},
		fetchOrderAnswer: async (id) => this.answers.get(id),
		wakeServer: async () => {
			this.wakes.push(Date.now());
			if (!this.up) {
				return false;
			}
			for (const [id, order] of this.sent) {
				const answer = await this.answerWith?.(order);
				if (answer && !this.answers.has(id)) {
					this.answers.set(id, answer);
					this.listening.get(id)?.(answer);
				}
			}
			return true;
		},
	};

	enter(key?: string) {
		setSyncEngine(this.engine as any);
		setupLeagueServer(this.transport as SyncTransport, key);
	}
}

describe("who a device takes for the league's server", () => {
	const value = { url: "https://league.example", waiting: true };
	test("the server", () => {
		assert.strictEqual(serverIn(SERVER_ID, value)?.url, value.url);
	});
	test("nobody else, whatever they write", () => {
		assert.isUndefined(serverIn("somebody's device", value));
		assert.isUndefined(serverIn(SERVER_ID, { url: 3 }));
		assert.isUndefined(serverIn(SERVER_ID, undefined));
	});
});

describe("a league with a server", () => {
	let room: ServerRoom;

	beforeEach(async () => {
		vi.useFakeTimers();
		resetG();
		await resetCache();
		g.setWithoutSavingToDB("userTid", 7);
		g.setWithoutSavingToDB("lid", 12);
		room = new ServerRoom();
	});

	afterEach(() => {
		teardownLeagueServer();
		setSyncEngine(undefined);
		vi.useRealTimers();
	});

	test("only a commissioner's device is in charge", () => {
		room.enter();
		assert.isFalse(isCommissioner());
		assert.isFalse(inChargeHere());
		room.enter("key");
		assert.isTrue(isCommissioner());
		assert.isTrue(inChargeHere());
		// Without a server the key is nothing.
		room.server = undefined as any;
		assert.isFalse(isCommissioner());
	});

	test("what is pressed is asked for, and its answer comes home", async () => {
		room.enter("key");
		const shown = vi.spyOn(toUI, "toUIWithoutWaiting");
		const went = vi.spyOn(toUI, "toUI");
		room.answerWith = async ({ param }) => {
			const call: CommissionerCall = await unpack(param);
			assert.deepInclude(call, {
				type: "main",
				name: "autoSortRoster",
				param: { tids: [3] },
				tid: 7,
			});
			return {
				ok: true,
				version: 4,
				value: await pack({ day: 5 }),
				said: [{ type: "info", text: 'See <a href="/l/1/roster">it</a>' }],
				goTo: "/l/1/trade",
			};
		};
		const { value, why } = await askServerToCall(
			"main",
			"autoSortRoster",
			{ tids: [3] },
			{},
		);
		assert.isUndefined(why);
		assert.deepEqual(value, { day: 5 });
		assert.strictEqual([...room.sent.values()][0]!.key, "key");
		// This copy has what was done before the button lets go.
		assert.isAtLeast(room.caughtUp, 1);
		const popUp = shown.mock.calls.find(
			([name]) => name === "showNotification",
		);
		assert.strictEqual(
			(popUp![1][0] as any).text,
			'See <a href="/l/12/roster">it</a>',
		);
		const page = went.mock.calls.find(([name]) => name === "realtimeUpdate");
		assert.deepEqual(page![1], [[], "/l/12/trade"]);
		vi.restoreAllMocks();
		assert.strictEqual(room.listening.size, 0);
	});

	test("turned down, it says why and does nothing", async () => {
		room.enter("key");
		room.answerWith = async () => ({ ok: false, why: "Not now." });
		assert.deepEqual(await askServerToCall("playMenu", "day", undefined, {}), {
			why: "Not now.",
		});
		assert.strictEqual(room.caughtUp, 0);
	});

	test("offline, nothing is left waiting to happen later", async () => {
		room.enter("key");
		room.offline = true;
		const { why } = await askServerToCall("playMenu", "day", undefined, {});
		assert.match(why!, /Couldn't reach/);
		assert.strictEqual(room.sent.size, 0);
		assert.strictEqual(room.wakes.length, 0);
	});

	test("a server that turns calls away is called till it is up", async () => {
		room.enter("key");
		room.up = false;
		room.answerWith = async () => ({ ok: true });
		const asked = askServerForAutoPlay({
			enabled: false,
			rules: [],
			timeZone: "America/New_York",
		});
		await vi.advanceTimersByTimeAsync(40_000);
		assert.isAtLeast(room.wakes.length, 4);
		room.up = true;
		await vi.advanceTimersByTimeAsync(10_000);
		assert.isUndefined(await asked);
		const wakes = room.wakes.length;
		await vi.advanceTimersByTimeAsync(60_000);
		assert.strictEqual(room.wakes.length, wakes);
	});

	test("an answer the listener missed is found", async () => {
		room.enter("key");
		room.transport.subscribeOrderAnswer = () => () => {};
		room.answerWith = async () => ({ ok: false, why: "Heard." });
		const asked = askServerForAutoPlay({
			enabled: true,
			rules: [],
			timeZone: "America/New_York",
		});
		await vi.advanceTimersByTimeAsync(6000);
		assert.strictEqual(await asked, "Heard.");
	});

	test("no answer: it gives up, after the server would turn it down", async () => {
		room.enter("key");
		let why: string | undefined;
		void askServerToCall("playMenu", "day", undefined, {}).then((answer) => {
			why = answer.why;
		});
		await vi.waitFor(() => assert.strictEqual(room.sent.size, 1));
		await vi.advanceTimersByTimeAsync(ORDER_GOOD_FOR_MS);
		assert.isUndefined(why);
		await vi.advanceTimersByTimeAsync(20_000);
		assert.match(why!, /isn't answering/);
	});

	test("a sim shows as one from the press till the server is done", async () => {
		room.enter("key");
		const seen: (string | undefined)[] = [];
		room.answerWith = async () => {
			seen.push(local.serverDoing);
			room.server = { ...room.server, simming: "Playing (30 days left)" };
			await leagueServerChanged();
			return { ok: true };
		};
		await askServerToCall("playMenu", "month", undefined, {});
		seen.push(local.serverDoing);
		room.server = { url: room.server.url };
		await leagueServerChanged();
		seen.push(local.serverDoing);
		assert.deepEqual(seen, [
			"Waiting for the league's server...",
			"Playing (30 days left)",
			undefined,
		]);
	});

	test("a league mate's device shows no sim of the server's", async () => {
		room.enter();
		room.server = { ...room.server, simming: "Playing (30 days left)" };
		await leagueServerChanged();
		assert.isUndefined(local.serverDoing);
	});

	test("why a sim ended early is told once", async () => {
		const league: any = { lid: 12 };
		const before = idb.meta;
		let written = 0;
		(idb as any).meta = {
			get: async () => ({ ...league }),
			put: async (_store: string, row: any) => {
				written += 1;
				Object.assign(league, row);
			},
		};
		try {
			const at = Date.now() - 1000;
			room.server.stopped = { type: "error", text: "A roster is over.", at };
			room.enter();
			await leagueServerChanged();
			assert.strictEqual(written, 0);
			room.enter("key");
			await leagueServerChanged();
			await leagueServerChanged();
			assert.strictEqual(written, 1);
			assert.strictEqual(league.syncServerStopped, at);
		} finally {
			(idb as any).meta = before;
		}
	});

	test("it is woken for a change only when it waits for one", async () => {
		room.enter();
		wakeIfWaiting();
		await vi.advanceTimersByTimeAsync(0);
		assert.strictEqual(room.wakes.length, 0);
		room.server.waiting = true;
		wakeIfWaiting();
		wakeIfWaiting();
		await vi.advanceTimersByTimeAsync(0);
		assert.strictEqual(room.wakes.length, 1);
	});
});
