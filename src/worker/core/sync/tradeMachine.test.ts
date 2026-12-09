import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { last } from "../../../common/utils.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { player, team } from "../index.ts";
import {
	approveTradeMachineDeal,
	basisOf,
	blockKey,
	CLAIM_LEASE_MS,
	decideApproval,
	getTradeMachineState,
	pairKey,
	setTradeMachineBlock,
	setupTradeMachine,
	teardownTradeMachine,
} from "./tradeMachine.ts";
import type {
	SyncTransport,
	TradeMachineBlock,
	TradeMachineDoc,
	TradeMachineWrite,
} from "./types.ts";

// A room doc in memory, written the way Firestore's transaction writes it:
// each field path replaced whole.
class Room {
	doc: TradeMachineDoc = {};
	listeners = new Set<(doc: TradeMachineDoc | undefined) => void>();
	apply(writes: TradeMachineWrite[]) {
		const next = structuredClone(this.doc) as Record<string, any>;
		for (const [path, value] of writes) {
			let obj = next;
			for (const key of path.slice(0, -1)) {
				obj[key] ??= {};
				obj = obj[key];
			}
			obj[path.at(-1)!] = structuredClone(value);
		}
		this.doc = next;
		for (const listener of this.listeners) {
			listener(this.doc);
		}
	}
}

const transportFor = (room: Room, clientId: string) =>
	({
		clientId,
		subscribeTradeMachine(onChange) {
			room.listeners.add(onChange);
			onChange(room.doc);
			return () => room.listeners.delete(onChange);
		},
		async transactTradeMachine(fn) {
			const { writes, result } = fn(structuredClone(room.doc));
			room.apply(writes);
			return result;
		},
	}) as Pick<
		SyncTransport,
		"clientId" | "subscribeTradeMachine" | "transactTradeMachine"
	> as SyncTransport;

const A = 3;
const B = 12;

const block = (tid: number, pids: number[]): TradeMachineBlock => ({
	tid,
	toTid: tid === A ? B : A,
	season: 2025,
	pids,
	dpids: [],
	at: 1,
});

describe("decideApproval", () => {
	const blocks = {
		[blockKey(A, B)]: block(A, [1, 2]),
		[blockKey(B, A)]: block(B, [7]),
	};
	const basis = basisOf(block(A, [1, 2]), block(B, [7]));
	const docWith = (deal: object): TradeMachineDoc => ({
		blocks,
		deals: {
			[pairKey(A, B)]: {
				tids: [A, B],
				season: 2025,
				basis,
				hash: "h",
				at: 1,
				approvals: {},
				claim: null,
				...deal,
			},
		},
	});
	const opts = {
		tid: A,
		otherTid: B,
		hash: "h",
		clientId: "devA",
		now: 1_000_000,
		season: 2025,
		userTids: [A, B],
	};

	test("the first approval waits for the other GM", () => {
		const { result, writes } = decideApproval(docWith({}), opts);
		assert.strictEqual(result, "waiting");
		assert.deepStrictEqual((writes[0]![1] as any).approvals, { [A]: "h" });
	});

	test("the second approval claims the deal", () => {
		const { result, writes } = decideApproval(
			docWith({ approvals: { [B]: "h" } }),
			opts,
		);
		assert.strictEqual(result, "execute");
		assert.strictEqual((writes[0]![1] as any).claim.by, "devA");
	});

	test("an approval of another deal, or after a block changed, is stale", () => {
		assert.strictEqual(
			decideApproval(docWith({ approvals: { [B]: "h" } }), {
				...opts,
				hash: "other",
			}).result,
			"stale",
		);
		assert.strictEqual(
			decideApproval(
				{
					...docWith({ approvals: { [B]: "h" } }),
					blocks: { ...blocks, [blockKey(B, A)]: block(B, [8]) },
				},
				opts,
			).result,
			"stale",
		);
	});

	test("a live claim by another device holds; an old one doesn't", () => {
		const claimed = (at: number) =>
			docWith({ approvals: { [B]: "h" }, claim: { by: "devB", at } });
		assert.strictEqual(
			decideApproval(claimed(opts.now - 1000), opts).result,
			"waiting",
		);
		assert.strictEqual(
			decideApproval(claimed(opts.now - CLAIM_LEASE_MS - 1), opts).result,
			"execute",
		);
	});
});

describe("two GMs", () => {
	const room = new Room();

	beforeAll(async () => {
		resetG();
		g.setWithoutSavingToDB("userTids", [A, B]);
		g.setWithoutSavingToDB("userTid", A);
		const players = [];
		for (let tid = 0; tid < 30; tid++) {
			for (let i = 0; i < 13; i++) {
				const p = player.generate(tid, 24 + (i % 8), 2020, true, DEFAULT_LEVEL);
				const value = 40 + ((i * 5 + tid) % 11) * 2.5;
				last(p.ratings).ovr = Math.round(value);
				p.value = value;
				p.valueNoPot = value;
				players.push(p);
			}
		}
		await resetCache({
			players,
			teams: helpers.getTeamsDefault().map(team.generate),
		});
		idb.league = mockIDBLeague();
		local.playerOvrMeanStdStale = true;
	});

	afterAll(() => {
		teardownTradeMachine();
	});

	const roster = async (tid: number) =>
		(await idb.cache.players.indexGetAll("playersByTid", tid))
			.toSorted((x, y) => y.value - x.value)
			.map((p) => p.pid);

	test("a deal is made only once both approve", async () => {
		const aBlock = (await roster(A)).slice(0, 4);
		const bBlock = (await roster(B)).slice(0, 4);

		// A's device.
		setupTradeMachine(transportFor(room, "devA"));
		g.setWithoutSavingToDB("userTid", A);
		await setTradeMachineBlock(B, aBlock, []);

		// B's device puts up a block: the deal is found.
		setupTradeMachine(transportFor(room, "devB"));
		g.setWithoutSavingToDB("userTid", B);
		await setTradeMachineBlock(A, bBlock, []);
		const deal = getTradeMachineState(A)!.deal!;
		assert(deal.sides, "a deal was found");
		assert.strictEqual(
			deal.basis,
			basisOf(
				room.doc.blocks![blockKey(A, B)]!,
				room.doc.blocks![blockKey(B, A)]!,
			),
		);

		// B approves: nothing moves yet.
		const first = await approveTradeMachineDeal(A, deal.hash);
		assert.strictEqual(first.status, "waiting");
		for (const side of deal.sides) {
			for (const pid of side.pids) {
				assert.strictEqual((await idb.cache.players.get(pid))!.tid, side.tid);
			}
		}

		// A approves the same deal: the trade is made.
		setupTradeMachine(transportFor(room, "devA"));
		g.setWithoutSavingToDB("userTid", A);
		const second = await approveTradeMachineDeal(B, deal.hash);
		assert.strictEqual(second.status, "done");
		for (const side of deal.sides) {
			const other = side.tid === A ? B : A;
			for (const pid of side.pids) {
				assert.strictEqual((await idb.cache.players.get(pid))!.tid, other);
			}
		}

		// The deal and both offers are done.
		assert.strictEqual(room.doc.deals![pairKey(A, B)], null);
		assert.strictEqual(room.doc.blocks![blockKey(A, B)], null);
		assert.strictEqual(room.doc.blocks![blockKey(B, A)], null);
	});
});
