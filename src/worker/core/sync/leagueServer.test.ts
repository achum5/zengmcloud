import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	ORDER_GOOD_FOR_MS,
	SERVER_ID,
	serverIn,
	type LeagueServer,
	type OrderAnswer,
	type ServerCall,
	type ServerOrder,
} from "../../../common/leagueServer.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import type { TradeTeams } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import * as toUI from "../../util/toUI.ts";
import { setSyncEngine } from "./engineHolder.ts";
import {
	askServerForAutoPlay,
	askServerForTeam,
	askServerToCall,
	inChargeHere,
	isCommissioner,
	leagueServerChanged,
	seatHere,
	setServerKeys,
	setupLeagueServer,
	teardownLeagueServer,
	wakeIfWaiting,
	type ServerKeys,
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
		clientId: "this device",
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

	enter(keys: ServerKeys = {}) {
		setSyncEngine(this.engine as any);
		setupLeagueServer(this.transport as SyncTransport, keys, true);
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
		room.enter({ commissioner: "key" });
		assert.isTrue(isCommissioner());
		assert.isTrue(inChargeHere());
		// Without a server the key is nothing.
		room.server = undefined as any;
		assert.isFalse(isCommissioner());
	});

	test("what is pressed is asked for, and its answer comes home", async () => {
		room.enter({ commissioner: "key" });
		const shown = vi.spyOn(toUI, "toUIWithoutWaiting");
		const went = vi.spyOn(toUI, "toUI");
		room.answerWith = async ({ param }) => {
			const call: ServerCall = await unpack(param);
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
		room.enter({ commissioner: "key" });
		room.answerWith = async () => ({ ok: false, why: "Not now." });
		assert.deepEqual(await askServerToCall("playMenu", "day", undefined, {}), {
			why: "Not now.",
			threw: undefined,
		});
		assert.strictEqual(room.caughtUp, 0);
	});

	test("a GM asks with their team's key, and a commissioner with theirs", async () => {
		room.answerWith = async () => ({ ok: true });
		const keyOf = async (keys: ServerKeys) => {
			room.sent.clear();
			room.enter(keys);
			await askServerToCall("main", "releasePlayer", { pids: [1] }, {});
			return [...room.sent.values()][0]!.key;
		};
		assert.strictEqual(await keyOf({ team: "mine" }), "mine");
		assert.isFalse(isCommissioner());
		assert.strictEqual(
			await keyOf({ team: "mine", commissioner: "key" }),
			"key",
		);
		// (Opening a commissioner's link in a league that is here already.)
		room.enter({ team: "mine" });
		setServerKeys({ team: "mine", commissioner: "key" });
		assert.isTrue(isCommissioner());
	});

	test("a team is asked for with its key and as this device, by a commissioner too", async () => {
		room.enter({ team: "mine", commissioner: "key" });
		room.answerWith = async () => ({ ok: true });
		await askServerForTeam(3, "Ann");
		const { name, param, key, uid } = [...room.sent.values()][0]!;
		assert.deepEqual(
			{ name, param, key, uid },
			{
				name: "takeTeam",
				param: { tid: 3, name: "Ann" },
				key: "mine",
				uid: "this device",
			},
		);
		room.answerWith = async () => ({ ok: false, why: "Bo has that team." });
		room.sent.clear();
		let error: any;
		await askServerForTeam(4, "Ann").catch((error_) => {
			error = error_;
		});
		assert.strictEqual(error.message, "Bo has that team.");
	});

	test("nobody is told a team's key", async () => {
		room.enter({ team: "mine" });
		const seat = await seatHere();
		assert.match(seat!, /^[\da-f]{12}$/);
		room.enter();
		assert.isUndefined(await seatHere());
	});

	test("what went wrong there goes wrong here", async () => {
		room.enter({ team: "mine" });
		room.answerWith = async () => ({ ok: false, why: "Broken.", threw: true });
		assert.deepEqual(await askServerToCall("main", "ovr", undefined, {}), {
			why: "Broken.",
			threw: true,
		});
	});

	test("a trade goes with what is in it, and is cleared once it's with them", async () => {
		const teams: TradeTeams = [
			{ tid: 7, pids: [1], pidsExcluded: [], dpids: [], dpidsExcluded: [] },
			{ tid: 8, pids: [2], pidsExcluded: [], dpids: [], dpidsExcluded: [] },
		];
		await idb.cache.trade.put({ rid: 0, teams });
		room.enter({ team: "mine" });
		const propose = async (value: unknown) => {
			room.answerWith = async ({ param }) => {
				assert.deepEqual((await unpack(param)).trade, teams);
				return { ok: true, value: await pack(value) };
			};
			await askServerToCall("main", "proposeTrade", false, {});
			return (await idb.cache.trade.get(0))!.teams[0].pids.length;
		};
		assert.strictEqual(await propose({ accepted: false, message: "No." }), 1);
		assert.strictEqual(await propose({ accepted: false, offered: true }), 0);
	});

	test("offline, nothing is left waiting to happen later", async () => {
		room.enter({ commissioner: "key" });
		room.offline = true;
		const { why } = await askServerToCall("playMenu", "day", undefined, {});
		assert.match(why!, /Couldn't reach/);
		assert.strictEqual(room.sent.size, 0);
		assert.strictEqual(room.wakes.length, 0);
	});

	test("a server that turns calls away is called till it is up", async () => {
		room.enter({ commissioner: "key" });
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
		room.enter({ commissioner: "key" });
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
		room.enter({ commissioner: "key" });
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
		room.enter({ commissioner: "key" });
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

	test("while the server is shut for what it costs, nothing is sent to it", async () => {
		room.enter();
		const url = room.server.url;
		room.server = { url, resting: Date.now() + 60_000 };
		await leagueServerChanged();
		assert.isDefined(local.serverResting);
		const { why } = await askServerToCall("main", "draftUser", 1, {});
		assert.match(why!, /spending limit/);
		assert.strictEqual(room.sent.size, 0);

		room.answerWith = async () => ({ ok: true });
		room.server = { url };
		await leagueServerChanged();
		assert.isUndefined(local.serverResting);
		const answer = await askServerToCall("main", "draftUser", 1, {});
		assert.isUndefined(answer.why);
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
			room.enter({ commissioner: "key" });
			await leagueServerChanged();
			await leagueServerChanged();
			assert.strictEqual(written, 1);
			assert.strictEqual(league.syncServerStopped, at);
		} finally {
			(idb as any).meta = before;
		}
	});

	test("a rewind is told everybody who had the league, once", async () => {
		const at = Date.now() - 1000;
		const shown = vi.spyOn(toUI, "toUIWithoutWaiting");
		const told = async (row: any) => {
			const before = idb.meta;
			shown.mockClear();
			(idb as any).meta = {
				get: async () => ({ ...row }),
				put: async (_store: string, now: any) => {
					Object.assign(row, now);
				},
			};
			try {
				await leagueServerChanged();
				await leagueServerChanged();
			} finally {
				(idb as any).meta = before;
			}
			return shown.mock.calls
				.filter(([name]) => name === "showNotification")
				.map(([, [{ text }]]: any) => text);
		};
		room.server.rewound = {
			at,
			by: "Sam (BOS)",
			to: { at, text: "2027 regular season, day 12" },
		};
		room.enter();
		const [text, ...more] = await told({ lid: 12 });
		assert.match(
			text,
			/^Sam \(BOS\) rewound the league to .* \(2027 regular season, day 12\)\.$/,
		);
		assert.isEmpty(more);
		// (One that got the league since has nothing to hear.)
		assert.isEmpty(await told({ lid: 12, created: new Date() }));
		vi.restoreAllMocks();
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
