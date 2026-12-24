import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import type { PartHere } from "../../../common/leaguePeople.ts";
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
	askServerOfPeople,
	askServerToCall,
	inChargeHere,
	isCommissioner,
	leagueServerChanged,
	sayHello,
	setupLeagueServer,
	teardownLeagueServer,
	wakeIfWaiting,
} from "./leagueServer.ts";
import { keepPartHere } from "./partHere.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";
import type { SyncTransport } from "./types.ts";

const pack = (value: unknown) =>
	compressSerialized(serializeChangeset(value as any));
const GM: PartHere = { id: "a", team: { tid: 7 } };
const COMMISSIONER: PartHere = { ...GM, level: "commissioner" };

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
			return { place: id, param: "" };
		},
		subscribeOrderAnswer: ({ place: id }, onAnswer) => {
			this.listening.set(id, onAnswer);
			return () => {
				this.listening.delete(id);
			};
		},
		fetchOrderAnswer: async ({ place }) => this.answers.get(place),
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

	async enter(part: PartHere = {}) {
		setSyncEngine(this.engine as any);
		setupLeagueServer(
			this.transport as SyncTransport,
			{ device: "mine", commissioner: "before" },
			true,
		);
		await keepPartHere(part);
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
	const realMeta = idb.meta;

	beforeEach(async () => {
		(idb as any).meta = { get: async () => undefined, put: async () => {} };
		vi.useFakeTimers();
		resetG();
		await resetCache();
		g.setWithoutSavingToDB("userTid", 7);
		g.setWithoutSavingToDB("lid", 12);
		room = new ServerRoom();
	});

	afterEach(async () => {
		await keepPartHere(undefined);
		(idb as any).meta = realMeta;
		teardownLeagueServer();
		setSyncEngine(undefined);
		vi.useRealTimers();
	});

	test("a mod's device is in charge, and a commissioner's is one's", async () => {
		await room.enter(GM);
		assert.isFalse(isCommissioner());
		assert.isFalse(inChargeHere());
		await room.enter({ ...GM, level: "mod" });
		assert.isFalse(isCommissioner());
		assert.isTrue(inChargeHere());
		await room.enter({ ...GM, level: "coCommissioner" });
		assert.isTrue(isCommissioner());
		assert.isTrue(inChargeHere());
		// Without a server the part is nothing.
		room.server = undefined as any;
		assert.isFalse(isCommissioner());
	});

	test("what is pressed is asked for, and its answer comes home", async () => {
		await room.enter(COMMISSIONER);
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
		assert.strictEqual([...room.sent.values()][0]!.key, "mine");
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
		await room.enter(COMMISSIONER);
		room.answerWith = async () => ({ ok: false, why: "Not now." });
		assert.deepEqual(await askServerToCall("playMenu", "day", undefined, {}), {
			why: "Not now.",
			threw: undefined,
		});
		assert.strictEqual(room.caughtUp, 0);
	});

	test("everybody asks with their device's key, and as this device", async () => {
		room.answerWith = async () => ({ ok: true });
		for (const part of [GM, COMMISSIONER]) {
			room.sent.clear();
			await room.enter(part);
			await askServerToCall("main", "releasePlayer", { pids: [1] }, {});
			const [{ key, uid }] = [...room.sent.values()] as [ServerOrder];
			assert.deepEqual({ key, uid }, { key: "mine", uid: "this device" });
		}
	});

	test("somebody's part is asked for, and what comes back told", async () => {
		await room.enter(COMMISSIONER);
		room.answerWith = async () => ({
			ok: true,
			value: await pack({ id: "x", password: "K7MQ-2XPA" }),
		});
		assert.deepEqual(
			await askServerOfPeople("makePassword", { team: { tid: 3 } }),
			{ id: "x", password: "K7MQ-2XPA" },
		);
		const { name, param } = [...room.sent.values()][0]!;
		assert.deepEqual(
			{ name, param },
			{ name: "makePassword", param: { team: { tid: 3 } } },
		);
		room.answerWith = async () => ({ ok: false, why: "You can't do that." });
		let error: any;
		await askServerOfPeople("give", {}).catch((error_) => {
			error = error_;
		});
		assert.strictEqual(error.message, "You can't do that.");
	});

	test("a device says who it is, with what it has from before", async () => {
		await room.enter();
		room.answerWith = async () => ({ ok: true });
		assert.isTrue(await sayHello("Ann"));
		assert.deepEqual([...room.sent.values()][0]!.param, {
			name: "Ann",
			commissioner: "before",
		});
		room.answerWith = async () => ({ ok: false, why: "You're a viewer." });
		assert.isFalse(await sayHello("Ann"));
		// (Not heard at all is no answer.)
		room.offline = true;
		let failed = false;
		await sayHello("Ann").catch(() => {
			failed = true;
		});
		assert.isTrue(failed);
	});

	test("what went wrong there goes wrong here", async () => {
		await room.enter(GM);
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
		await room.enter(GM);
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
		await room.enter(COMMISSIONER);
		room.offline = true;
		const { why } = await askServerToCall("playMenu", "day", undefined, {});
		assert.match(why!, /Couldn't reach/);
		assert.strictEqual(room.sent.size, 0);
		assert.strictEqual(room.wakes.length, 0);
	});

	test("a server that turns calls away is called till it is up", async () => {
		await room.enter(COMMISSIONER);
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
		await room.enter(COMMISSIONER);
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
		await room.enter(COMMISSIONER);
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
		await room.enter(COMMISSIONER);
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
		await room.enter(GM);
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
		await room.enter(GM);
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
				written += row.syncServerStopped === undefined ? 0 : 1;
				Object.assign(league, row);
			},
		};
		try {
			const at = Date.now() - 1000;
			room.server.stopped = { type: "error", text: "A roster is over.", at };
			await room.enter(GM);
			await leagueServerChanged();
			assert.strictEqual(written, 0);
			await room.enter(COMMISSIONER);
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
		await room.enter(GM);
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
		await room.enter(GM);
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
