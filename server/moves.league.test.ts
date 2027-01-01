import {
	afterAll,
	assert,
	beforeAll,
	beforeEach,
	describe,
	test,
} from "vitest";
import { COLLEGE_GID_MIN, schoolTid } from "../src/common/college.ts";
import { PHASE, PLAYER } from "../src/common/constants.ts";
import type {
	OrderAnswer,
	OwnAttributes,
	ServerCall,
} from "../src/common/leagueServer.ts";
import { makeSeededRandom } from "../src/common/random.ts";
import { createArenaLeague } from "../src/test/arena/runLeague.ts";
import api from "../src/worker/api/index.ts";
import {
	draft,
	league,
	phase,
	player,
	season,
} from "../src/worker/core/index.ts";
import { setAfterActionHook } from "../src/worker/core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveHoldHook,
} from "../src/worker/core/sync/liveBroadcastHook.ts";
import {
	deserializeChangeset,
	decompressSerialized,
	serializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import {
	gmCalls,
	isListed,
	whoAsksFor,
} from "../src/worker/core/sync/serverCalls.ts";
import {
	setRoomAgreedToStopCheck,
	setRoomReadyRefresher,
	setTradeDeadlineGateActive,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { getOffers } from "../src/worker/core/trade/offers.ts";
import { changeTracker } from "../src/worker/db/changeTracker.ts";
import { connectMeta, idb } from "../src/worker/db/index.ts";
import { env } from "../src/worker/util/env.ts";
import { g } from "../src/worker/util/index.ts";
import { Boards, hear, playOrder, whyNot, type Turn } from "./calls.ts";
import { hashOfKey } from "./key.ts";
import { asUser, openCopy, packCopy, play, takeOverHooks } from "./league.ts";
import { CHECKS } from "./moves.ts";
import { LEVELS, type Level } from "../src/common/leaguePeople.ts";

// WHAT A GM MAY DO, with the key of their own team: every move of theirs is
// for that team, whatever the device that sent it says.

const conditions = {} as any;
const realRandom = Math.random;
let copy: Uint8Array;
let turn: Turn;
let sent = 0;

const keyOf = (tid: number) => hashOfKey(`team ${tid}`);
const room = {
	ready: {} as Record<string, any>,
	wanted: {} as Record<string, any>,
	async readyUps() {
		return this.ready;
	},
	async faBoards() {
		return this.wanted;
	},
	picks: {} as Record<string, any>,
	async draftBoards() {
		return this.picks;
	},
};

const ask = async (order: {
	name: string;
	param: unknown;
	key?: string;
	uid?: string;
}) => {
	sent += 1;
	const heard = await hear(
		{ id: `${sent}`, tid: 0, at: Date.now(), ...order },
		turn.people,
	);
	let answer!: OrderAnswer;
	const { records } = await play(async () => {
		const why = whyNot(heard, turn.people, false);
		if (why !== undefined) {
			answer = { ok: false, why };
			return;
		}
		const outcome = await playOrder(heard, turn);
		answer = outcome.answer;
	});
	return { answer, records };
};

const gm = (
	tid: number,
	label: string,
	param?: unknown,
	more: Partial<ServerCall> = {},
	level?: Level,
) => {
	const [type, name] = label.split(".");
	return ask({
		name: "call",
		param: serializeChangeset({ type, name, param, tid, ...more }),
		key: level ? hashOfKey(level) : keyOf(tid),
	});
};
const valueOf = async (answer: OrderAnswer) => {
	assert(answer.ok, answer.ok ? undefined : answer.why);
	return answer.value === undefined
		? undefined
		: deserializeChangeset(await decompressSerialized(answer.value));
};
const whyOf = (answer: OrderAnswer) => (answer.ok ? undefined : answer.why);

const roster = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid))
		.toSorted((a, b) => a.value - b.value)
		.map(({ pid }) => pid);
const picks = async (tid: number) =>
	(await idb.cache.draftPicks.getAll())
		.filter((dp) => dp.tid === tid)
		.map(({ dpid }) => dpid);
const side = (tid: number, pids: number[] = [], dpids: number[] = []) => ({
	tid,
	pids,
	pidsExcluded: [],
	dpids,
	dpidsExcluded: [],
});

beforeAll(async () => {
	await import(/* @vite-ignore */ "fake-indexeddb/auto" as string);
	Math.random = makeSeededRandom(12);
	(idb as any).league = undefined;
	(idb as any).meta = await connectMeta();
	takeOverHooks();
	await createArenaLeague(1);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await league.setGameAttributes({ userTids: [0, 1, 2], spectator: false });
	copy = await packCopy(0);
}, 600_000);

beforeEach(async () => {
	await openCopy(copy);
	room.ready = {};
	room.wanted = {};
	turn = {
		people: {
			list: [
				...[0, 1, 2].map((tid) => ({
					id: `gm${tid}`,
					name: `GM ${tid}`,
					team: { tid },
					devices: [{ key: hashOfKey(keyOf(tid)), uid: `gm${tid}` }],
				})),
				...LEVELS.map((level) => ({
					id: level,
					name: level,
					level,
					devices: [{ key: hashOfKey(hashOfKey(level)), uid: level }],
				})),
			],
			passwords: [],
			wrong: [],
		},
		ownerKey: "owner",
		devicesCalled: async () => [],
		putPhone: async () => {},
		boards: new Boards(room),
	};
});

afterAll(() => {
	Math.random = realRandom;
	idb.cache.stopAutoFlush();
	env.onServer = false;
	setAfterActionHook(async () => false);
	setClockGamesSimmedHook(async () => {});
	setLiveHoldHook(undefined);
	setTradeDeadlineGateActive(false);
	setRoomAgreedToStopCheck(undefined);
	setRoomReadyRefresher(undefined, undefined);
	changeTracker.disable();
	changeTracker.reset();
});

// (Another thing every screen may ask of the worker, and never of the league.)
const NOT_THE_LEAGUES = new Set(["processInputs"]);

test("somebody has thought about every call there is", () => {
	const unlisted = [];
	for (const [type, calls] of Object.entries(api)) {
		if (NOT_THE_LEAGUES.has(type)) {
			continue;
		}
		for (const name of Object.keys(calls)) {
			if (!isListed(type, name)) {
				unlisted.push(`${type}.${name}`);
			}
		}
	}
	assert.deepEqual(unlisted, []);
	assert.sameMembers(Object.keys(CHECKS), [...gmCalls()]);
	for (const label of gmCalls()) {
		const [type, name] = label.split(".") as [string, string];
		assert.equal(typeof (api as any)[type][name], "function", label);
	}
	assert.equal(whoAsksFor("main", "somethingNew"), "commissioner");
	// (Done on the device alone, he'd have the new photo nowhere else.)
	assert.equal(whoAsksFor("main", "faceConverterSetPhoto"), "commissioner");
	assert.equal(whoAsksFor("main", "faceConverterReset"), "commissioner");
});

// What another GM (of team 1) would ask for team 0, a move at a time.
const others = async (): Promise<Record<string, unknown[]>> => {
	const [pid, pid2] = await roster(0);
	const mine = await roster(1);
	const theirs = [pid, { pid, tid: 0 }];
	const game = (await season.getSchedule(true)).find(
		({ homeTid, awayTid }) => homeTid !== 1 && awayTid !== 1,
	)!;
	const free = (await idb.cache.players.indexGetAll("playersByTid", -1))[0]!;
	return {
		"actions.simGame": [game.gid, 999_999, undefined],
		"actions.liveGame": [game.gid],
		"main.acceptContractNegotiation": [
			{ pid, amount: 1000, exp: g.get("season") + 1 },
			{ pid: free.pid, amount: 1, exp: g.get("season") + 1 },
		],
		"main.autoProtect": [0],
		"main.autoSortRoster": [{ tids: [0] }, { tids: [1, 0] }],
		"main.cancelContractNegotiation": [pid],
		"main.draftUser": [free.pid, pid, "a"],
		"main.preRetireJerseyNumber": [
			{ tid: 0, pid, number: "4" },
			{ tid: 1, pid, number: "4" },
			{ tid: 1, pid: mine[0], number: "<b>" },
		],
		"main.releasePlayer": [
			{ pids: [pid] },
			{ pids: [mine[0], pid] },
			{ pids: [mine[0], mine[0]] },
			{ pids: [] },
			{ pids: [free.pid] },
			{},
		],
		"main.reorderDepthDrag": [{ pos: "QB", sortedPids: [pid, pid2] }],
		"main.reorderRosterDrag": [[pid, pid2], [...mine, pid], "a"],
		"main.resetPlayingTime": [[0], [1, 0]],
		"main.resetTeamPlayersGear": [{ tid: 0 }],
		"main.retiredJerseyNumberDelete": [{ tid: 0, i: 0 }],
		"main.retiredJerseyNumberUpsert": [
			{
				tid: 0,
				info: { number: "4", seasonRetired: 1, seasonTeamInfo: 1, text: "" },
			},
		],
		"main.setJerseySkin": [{ tid: 0, side: "home", url: undefined }],
		"main.setNote": [
			...theirs.slice(1).map(() => ({ type: "player", pid, editedNote: "x" })),
			{ type: "teamSeason", tid: 0, season: g.get("season"), editedNote: "x" },
			{ type: "day", day: 1, season: g.get("season"), editedNote: "x" },
			{ type: "draftPick", dpid: (await picks(0))[0], editedNote: "x" },
		],
		"main.setTeamImage": [{ tid: 0, imgURL: "https://x" }],
		"main.sportsbookPlaceBet": [
			{ tid: 0, market: {}, stake: 1, americanOdds: 100, label: "" },
		],
		"main.updateBudget": [
			{ budgetLevels: { ...levels, coaching: 0 } },
			{ budgetLevels: { ...levels, ticketPrice: -1 } },
			{},
		],
		"main.updateKeepRosterSorted": [
			{ tid: 0, keepRosterSorted: false },
			{ tid: 1, keepRosterSorted: "a" },
		],
		"main.updatePlayThroughInjuries": [
			{ tid: 0, value: 1 },
			{ tid: 1, value: -5 },
			{ tid: 1, value: Number.POSITIVE_INFINITY },
		],
		"main.updatePlayingTime": [
			{ pid, ptModifier: 0 },
			{ pid: mine[0], ptModifier: 9 },
			{ pid: mine[0], ptModifier: Number.NaN },
		],
		"main.updateProtectedPlayers": [{ tid: 0, protectedPids: [] }],
		"main.updateRestInGarbageTime": [{ tid: 0, restInGarbageTime: true }],
		"main.updateRotation": [{ tid: 0, rotation: {} }],
		"main.updateScoreBug": [{ tid: 0, bug: null }, { bug: null }],
		"main.updateTeamCourt": [
			{ tid: 0, court: undefined },
			{ tid: 1, court: { floor: 7 } },
		],
		"main.updateTeamGear": [{ tid: 0, gear: {} }],
		"main.updateTeamStadium": [{ tid: 0 }],
		"main.updateTeamUniform": [{ tid: 0, jersey: "jersey" }],
		"undoLog.undo": ["a", undefined],
	};
};
const levels = {
	coaching: 10,
	facilities: 10,
	health: 10,
	scouting: 10,
	ticketPrice: 25,
};

test("no move of a GM's is for anybody else's team", async () => {
	for (const [label, params] of Object.entries(await others())) {
		for (const param of params) {
			const { answer, records } = await gm(1, label, param);
			const what = `${label} ${JSON.stringify(param)}`;
			// (Nothing of theirs to undo is no move, and no trouble.)
			assert(!answer.ok, what);
			assert.equal(records, 0, what);
		}
	}
	// And whoever it says it is from, it's for the team its key opens.
	const [pid] = await roster(0);
	const said = await ask({
		name: "call",
		param: serializeChangeset({
			type: "main",
			name: "releasePlayer",
			param: { pids: [pid] },
			tid: 0,
		}),
		key: keyOf(1),
	});
	assert.match(whyOf(said.answer)!, /isn't on your team/);
});

test("what rewrites the league for everybody is a commissioner's", async () => {
	for (const [label, param] of [
		["main.updateGameAttributes", { salaryCap: 1 }],
		["main.updateGameAttributesGodMode", { godMode: true }],
		["main.upsertCustomizedPlayer", {}],
		["main.updateTeamInfo", {}],
		["main.revertTrade", 1],
		["main.setPlayerImage", {}],
		["playMenu.day", undefined],
		["playMenu.stop", undefined],
		["toolsMenu.autoPlaySeasons", {}],
	] as const) {
		const mods = label.startsWith("playMenu.");
		for (const level of [undefined, "mod"] as const) {
			if (level && mods) {
				continue;
			}
			const { answer, records } = await gm(1, label, param, {}, level);
			assert.equal(
				whyOf(answer),
				mods
					? "Only a commissioner or mod can do that."
					: "Only a commissioner can do that.",
				label,
			);
			assert.equal(records, 0);
		}
	}
	for (const label of ["main.evalOnWorker", "main.updateMultiTeamMode"]) {
		for (const level of [undefined, ...LEVELS]) {
			const { answer } = await gm(1, label, "1", {}, level);
			assert(!answer.ok, label);
		}
	}
	// Nobody's key, or none.
	for (const key of [undefined, "", "a", hashOfKey(keyOf(1))]) {
		const { answer } = await ask({
			name: "call",
			param: serializeChangeset({
				type: "main",
				name: "updateSimAtTip",
				param: true,
				tid: 1,
			}),
			key,
		});
		assert.equal(whyOf(answer), "You don't have a team in this league.");
	}
});

describe("a GM's own team", () => {
	test("is theirs to run", async () => {
		const mine = await roster(1);
		const order = mine.toReversed();
		for (const [label, param] of [
			["main.reorderRosterDrag", order],
			["main.updatePlayingTime", { pid: mine[0], ptModifier: 0.75 }],
			["main.updateKeepRosterSorted", { tid: 1, keepRosterSorted: false }],
			["main.updateRestInGarbageTime", { tid: 1, restInGarbageTime: false }],
			["main.updatePlayThroughInjuries", { tid: 1, value: 10 }],
			["main.updateSimAtTip", true],
			[
				"main.updateBudget",
				{
					budgetLevels: { ...levels, health: Number.NaN },
					adjustForInflation: false,
					autoTicketPrice: false,
				},
			],
			["main.setNote", { type: "player", pid: mine[0], editedNote: "x" }],
			["main.preRetireJerseyNumber", { tid: 1, pid: mine[0], number: "4" }],
			["main.updateTeamCourt", { tid: 1, court: { floor: "#c89a5b" } }],
			["main.autoSortRoster", undefined],
			["main.resetPlayingTime", undefined],
			["main.releasePlayer", { pids: [mine[0]] }],
		] as const) {
			const { answer, records } = await gm(1, label, param);
			await valueOf(answer);
			assert.isAbove(records, 0, label);
			if (label === "main.reorderRosterDrag") {
				const p = await idb.cache.players.get(order[2]!);
				assert.equal(p!.rosterOrder, 2);
			}
		}
		const t = (await idb.cache.teams.get(1))!;
		assert.equal(t.budget.coaching, 10);
		assert.equal(t.budget.ticketPrice, 25);
		assert.equal((await idb.cache.players.get(mine[0]!))!.tid, -1);
		// (Whoever the league was open as here, it is again.)
		assert.equal(g.get("userTid"), (await userTidOf())!);
	});

	test("holds the number of somebody who has played for it, wherever he is now", async () => {
		const [pid, other] = await roster(2);
		const p = (await idb.cache.players.get(pid!))!;
		p.stats.push({ ...p.stats.at(-1)!, tid: 1 });
		await idb.cache.players.put(p);
		const press = async (pid: number | undefined) =>
			whyOf(
				(
					await gm(1, "main.preRetireJerseyNumber", {
						tid: 1,
						pid,
						number: "4",
					})
				).answer,
			);
		assert.isUndefined(await press(pid));
		assert.equal(await press(other), "He hasn't played for your team.");
		const held = (await idb.cache.teams.get(1))!.preRetiredJerseyNumbers;
		assert.isTrue(held?.some((row) => row.pid === pid));
	});

	test("auto-recruit goes on as well as off", async () => {
		const check = CHECKS["main.collegeSetAutoRecruit"]!;
		assert.deepEqual(await check({ auto: true }), { auto: true });
		assert.deepEqual(await check({ auto: false }), { auto: false });
	});

	test("is theirs to undo a move of, and nobody else's", async () => {
		const [pid] = await roster(1);
		const undo = await valueOf(
			(await gm(1, "main.releasePlayer", { pids: [pid] })).answer,
		);
		const key = Number(
			typeof undo === "object" && undo !== null
				? (undo.undoKey ?? Object.values(undo)[0])
				: undo,
		);
		assert(Number.isInteger(key), JSON.stringify(undo));
		const theirs = await gm(2, "undoLog.undo", key);
		assert.equal(theirs.records, 0);
		assert.equal((await idb.cache.players.get(pid!))!.tid, -1);
		await valueOf((await gm(1, "undoLog.undo", key)).answer);
		assert.equal((await idb.cache.players.get(pid!))!.tid, 1);
	});

	test("plays its own next game, once", async () => {
		const game = (await season.getSchedule(true))[0]!;
		await league.setGameAttributes({ userTids: [game.homeTid] });
		turn.people.list[1]!.team = { tid: game.homeTid };
		const press = () =>
			ask({
				name: "call",
				param: serializeChangeset({
					type: "actions",
					name: "simGame",
					param: game.gid,
					tid: game.homeTid,
				}),
				key: keyOf(1),
			});
		assert(!whyOf((await press()).answer));
		assert(await idb.cache.games.get(game.gid));
		assert(!(await press()).answer.ok);
	});
});

test("the school a GM coaches, or coaching none follows, plays when they say", async () => {
	const schools = g.get("schoolInfoCache");
	const gid = COLLEGE_GID_MIN + 1;
	g.setWithoutSavingToDB("schoolInfoCache", { 3: {}, 4: {}, 5: {} } as any);
	await idb.cache.schedule.put({
		gid,
		homeTid: schoolTid(3),
		awayTid: schoolTid(4),
		day: 1,
	});
	const press = (own: OwnAttributes) =>
		asUser({ tid: 1, own }, async () => {
			try {
				return await CHECKS["actions.simGame"]!(gid);
			} catch (error) {
				return (error as Error).message;
			}
		});
	try {
		assert.equal((await press({ userSid: 3 })).value, gid);
		assert.equal((await press({ followSid: 4 })).value, gid);
		for (const own of [{}, { followSid: 5 }, { userSid: 5, followSid: 3 }]) {
			assert.equal(
				(await press(own)).value,
				"You can only sim your own team's game.",
			);
		}
		await idb.cache.schedule.delete(gid);
		assert.equal(
			(await press({ userSid: 3 })).value,
			"That game has already been played.",
		);
	} finally {
		g.setWithoutSavingToDB("schoolInfoCache", schools);
	}
});

const userTidOf = async () => {
	const row = await idb.cache.gameAttributes.get("userTid");
	const value: any = row!.value;
	return Array.isArray(value) ? value.at(-1).value : value;
};

test("a trade between GMs goes through once both have proposed it", async () => {
	const [a] = (await roster(1)) as [number];
	const [b] = (await roster(2)) as [number];
	const [c] = (await roster(0)) as [number];
	const mine = side(1, [a]);
	const theirs = side(2, [b]);
	const propose = async (tid: number, trade: unknown) => {
		const { answer } = await gm(tid, "main.proposeTrade", false, {
			trade: trade as any,
		});
		return answer.ok ? await valueOf(answer) : { why: answer.why };
	};
	// (Somebody else's player, their own trade, and nothing at all.)
	assert(
		(await propose(1, [side(1, [c]), theirs])).why,
		"a player of another team",
	);
	assert((await propose(0, [mine, theirs])).why, "two other teams");
	assert((await propose(1, [side(1), side(2)])).why, "nothing");
	assert((await propose(1, [mine, mine])).why, "with itself");
	assert((await propose(1, "a")).why, "not a trade");

	const offered = await propose(1, [mine, theirs]);
	assert.equal(offered.offered, true);
	assert.equal(offered.accepted, false);
	assert.equal((await idb.cache.players.get(a!))!.tid, 1);
	assert.equal(g.get("tradeOffers").length, 1);
	// Proposed again, it's still the one; another is another.
	await propose(1, [mine, theirs]);
	await propose(1, [mine, side(0, [c])]);
	assert.equal(g.get("tradeOffers").length, 2);
	// (Somebody it has nothing to do with can't turn it down.)
	const { hash } = g
		.get("tradeOffers")
		.find(({ hash }) => hash.includes(`${b}`))!;
	await gm(0, "main.dropTradeOffer", hash);
	assert.equal(g.get("tradeOffers").length, 2);

	const done = await propose(2, [theirs, mine]);
	assert.equal(done.accepted, true);
	assert.equal((await idb.cache.players.get(a!))!.tid, 2);
	assert.equal((await idb.cache.players.get(b!))!.tid, 1);
	// (Whoever offered it is to be told, and it's no offer any more.)
	assert.equal(
		g.get("tradeOffers").find((offer) => offer.hash === hash)!.accepted,
		true,
	);
	assert.equal((await getOffers()).length, 0);
	assert.equal(
		whyOf((await gm(1, "main.dropTradeOffer", "x")).answer),
		undefined,
	);
	assert.equal(g.get("tradeOffers").length, 0);
});

test("a trade of three teams goes through once all three GMs have proposed it", async () => {
	const [a] = (await roster(1)) as [number];
	const [b] = (await roster(2)) as [number];
	const [c] = (await roster(0)) as [number];
	const to = (pid: number, tid: number) => ({
		to: { pids: { [pid]: tid }, dpids: {} },
	});
	// 1's to 2, 2's to 0, 0's to 1
	const first = { ...side(1, [a]), ...to(a, 2) };
	const second = { ...side(2, [b]), ...to(b, 0) };
	const third = { ...side(0, [c]), ...to(c, 1) };
	const propose = async (tid: number, trade: unknown) => {
		const { answer } = await gm(tid, "main.proposeTrade", false, {
			trade: trade as any,
		});
		return answer.ok ? await valueOf(answer) : { why: answer.why };
	};
	// (Nobody said where one of them goes, or somewhere else altogether.)
	assert(
		(await propose(1, [side(1, [a]), second, third])).why,
		"to nobody in particular",
	);
	assert(
		(await propose(1, [{ ...first, ...to(a, 9) }, second, third])).why,
		"to a team that isn't in it",
	);
	assert((await propose(1, [first, second, second])).why, "a team twice");

	assert.equal((await propose(1, [first, second, third])).offered, true);
	assert.equal((await propose(0, [third, first, second])).offered, true);
	assert.equal((await getOffers()).length, 1);
	assert.equal((await idb.cache.players.get(a))!.tid, 1);

	assert.equal((await propose(2, [second, first, third])).accepted, true);
	assert.deepEqual(
		await Promise.all(
			[a, b, c].map(async (pid) => (await idb.cache.players.get(pid))!.tid),
		),
		[2, 0, 1],
	);
	for (const tid of [0, 1, 2]) {
		await gm(tid, "main.dropTradeOffer", "x");
	}
});

test("a GM readies up and lists free agents for their own team only", async () => {
	room.ready = {
		phone: {
			tid: 1,
			untilPick: 3,
			draftKey: `${g.get("season")}-${g.get("phase")}`,
			name: "",
		},
	};
	room.wanted = { phone: { tid: 1, pids: [1], season: 1, at: 1, name: "" } };
	await valueOf(
		(await gm(1, "main.draftSetReady", { untilStep: 7, tid: 2 })).answer,
	);
	assert.equal(turn.boards.ready.phone, null);
	assert.deepInclude(turn.boards.ready.team1, {
		tid: 1,
		untilPick: 7,
		name: "GM 1",
	});
	await valueOf((await gm(1, "main.draftSetReady", null)).answer);
	assert.equal(turn.boards.ready.team1, null);

	await valueOf((await gm(1, "main.faBoardSet", [5, 5, 6])).answer);
	assert.equal(turn.boards.wanted.phone, null);
	assert.deepInclude(turn.boards.wanted.team1, { tid: 1, pids: [5, 6] });
	assert(!(await gm(1, "main.faBoardSet", "a")).answer.ok);
	assert.notProperty(turn.boards.wanted, "team2");
});

test("a contract is signed for what he asks, and by the team he's with", async () => {
	for (const next of [
		PHASE.PLAYOFFS,
		PHASE.DRAFT,
		PHASE.AFTER_DRAFT,
		PHASE.RESIGN_PLAYERS,
	]) {
		await phase.newPhase(next, conditions);
	}
	const expOf = async (pid: number) =>
		(await player.format((await idb.cache.players.get(pid))!, {
			attrs: ["contract"],
		}))!.contract.exp;
	const { value: asked } = await asUser({ tid: 1 }, async () => {
		for (const { pid, tid } of await idb.cache.negotiations.getAll()) {
			const props: any =
				tid === 1 ? await api.main.getNegotiationProps(pid) : undefined;
			if (props?.p?.mood.user.willing) {
				return { pid, option: props.contractOptions[0] };
			}
		}
	});
	const { pid, option } = asked!;
	const amount = option.amount * 1000;
	const { exp } = option;
	const accept = (tid: number, param: unknown) =>
		gm(tid, "main.acceptContractNegotiation", param);
	assert(!(await accept(1, { pid, amount: 1, exp })).answer.ok);
	assert(!(await accept(1, { pid, amount, exp: exp + 9 })).answer.ok);
	assert(!(await accept(2, { pid, amount, exp })).answer.ok);
	assert(!(await gm(2, "main.cancelContractNegotiation", pid)).answer.ok);
	const value = await valueOf((await accept(1, { pid, amount, exp })).answer);
	assert.notTypeOf(value, "string");
	assert.equal(await expOf(pid), exp);

	// And all the others who are willing at once, for what the server has them
	// ask.
	const left = async (tid: number) =>
		(await idb.cache.negotiations.getAll()).filter((n) => n.tid === tid).length;
	const before = [await left(1), await left(2)];
	await valueOf(
		(
			await gm(1, "main.reSignAll", [
				{ pid, mood: { user: { willing: true, contractAmount: 1 } } },
			])
		).answer,
	);
	assert.isAtMost(await left(1), before[0]!);
	assert.equal(await left(2), before[1]);
});

test("free agents are signed by the boards alone", async () => {
	const free = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	);
	await valueOf(
		(await gm(1, "main.releasePlayer", { pids: (await roster(1)).slice(0, 2) }))
			.answer,
	);
	const [p] = free.toSorted((x, y) => x.value - y.value);
	const { pid } = p!;
	const amount = 5000;
	const exp = g.get("season") + 1;
	for (const next of [undefined, PHASE.FREE_AGENCY]) {
		if (next !== undefined) {
			await league.setGameAttributes({ phase: next });
		}
		const { answer } = await gm(1, "main.acceptContractNegotiation", {
			pid,
			amount,
			exp,
		});
		assert(!answer.ok || typeof (await valueOf(answer)) === "string");
		assert.equal((await idb.cache.players.get(pid))!.tid, PLAYER.FREE_AGENT);
	}

	const wants = { pids: [pid, 7], offers: { [pid]: 20 }, most: 1 };
	await valueOf((await gm(1, "main.faBoardSet", wants)).answer);
	assert.deepInclude(turn.boards.wanted.team1, { tid: 1, ...wants });
	for (const wrong of [
		{ ...wants, offers: { [pid]: 60 } },
		{ ...wants, offers: { [pid]: 7 } },
		{ ...wants, offers: [20] },
		{ ...wants, most: -1 },
		{ ...wants, most: 0.5 },
		{ ...wants, pids: "a" },
		{},
		null,
	]) {
		assert(
			!(await gm(1, "main.faBoardSet", wrong)).answer.ok,
			JSON.stringify(wrong),
		);
	}
});

test("a trade offer ends by itself, and a commissioner takes a trade back", async () => {
	const [a] = (await roster(1)) as [number];
	const [b] = (await roster(2)) as [number];
	const mine = side(1, [a]);
	const theirs = side(2, [b]);
	const propose = async (tid: number, trade: unknown) =>
		valueOf(
			(await gm(tid, "main.proposeTrade", false, { trade: trade as any }))
				.answer,
		);
	const tidOf = async (pid: number) => (await idb.cache.players.get(pid))!.tid;
	const DAY = 24 * 60 * 60_000;

	await propose(1, [mine, theirs]);
	assert.equal((await getOffers()).length, 1);
	const age = (ms: number) =>
		league.setGameAttributes({
			tradeOffers: g
				.get("tradeOffers")
				.map((offer) => ({ ...offer, at: offer.at - ms })),
		});
	await age(3 * DAY - 60_000);
	assert.equal((await getOffers()).length, 1);
	await age(60_000);
	assert.equal((await getOffers()).length, 0);
	// (Too late to say yes to it: this is one of their own.)
	assert.equal((await propose(2, [theirs, mine])).accepted, false);
	assert.equal(await tidOf(a), 1);
	assert.equal((await propose(1, [mine, theirs])).accepted, true);
	assert.equal(await tidOf(a), 2);

	const { eid } = (await idb.cache.events.getAll()).findLast(
		({ type }) => type === "trade",
	)!;
	assert.equal(g.get("godMode"), false);
	assert(!(await gm(1, "main.revertTrade", eid)).answer.ok);
	assert(!(await gm(0, "main.revertTrade", eid, {}, "mod")).answer.ok);
	assert.equal(await tidOf(a), 2);
	const why = await valueOf(
		(await gm(0, "main.revertTrade", eid, {}, "coCommissioner")).answer,
	);
	assert.isUndefined(why);
	assert.equal(await tidOf(a), 1);
	assert.equal(await tidOf(b), 2);
	// (Anything else of the kind is God Mode's still.)
	assert.isString(
		await valueOf(
			(await gm(0, "main.revertTransaction", eid, {}, "coCommissioner")).answer,
		),
	);
});

test("trades over for the season, so is every offer", async () => {
	const mine = side(1, (await roster(1)).slice(0, 1));
	const theirs = side(2, (await roster(2)).slice(0, 1));
	await valueOf(
		(
			await gm(1, "main.proposeTrade", false, {
				trade: [mine, theirs] as any,
			})
		).answer,
	);
	assert.equal(g.get("tradeOffers").length, 1);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	assert.equal(g.get("tradeOffers").length, 0);
});

test("a pick is made by the team on the clock", async () => {
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await phase.newPhase(PHASE.DRAFT, conditions);
	const [next] = await draft.getOrder();
	const prospect = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	)
		.filter((p) => p.draft.year === g.get("season"))
		.toSorted((a, b) => b.value - a.value)[0]!;
	next!.tid = 1;
	await idb.cache.draftPicks.put(next as any);
	assert(!(await gm(2, "main.draftUser", prospect.pid)).answer.ok);
	assert.equal(
		(await idb.cache.players.get(prospect.pid))!.tid,
		PLAYER.UNDRAFTED,
	);
	const { answer } = await gm(1, "main.draftUser", prospect.pid);
	await valueOf(answer);
	assert.equal((await idb.cache.players.get(prospect.pid))!.tid, 1);
}, 60_000);
