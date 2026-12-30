import { afterAll, assert, beforeAll, onTestFinished, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	advanceSeasons,
	createArenaLeague,
} from "../../../test/arena/runLeague.ts";
import { frontOfficeCuts } from "../realisticFrontOffice/cuts.ts";
import isUntradable from "../trade/isUntradable.ts";

// LAYER 2 (docs/smart-cpu.md): the GM's decisions, each a rule it keeps, on
// the test league (an arena league one season in, every team the CPU's, the
// smart CPU on).

const importNode = (name: string) => import(/* @vite-ignore */ name);
const env: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
// Every case's numbers, for reading (SMART_L2_OUT=<dir>).
const cases: Record<string, { what: string; value: number }[]> = {};
const note = (rule: string, what: string, value: number) => {
	(cases[rule] ??= []).push({ what, value });
};
const realRandom = Math.random;
let tids: number[];
const age = (p: Player) => g.get("season") - p.born.year;
const label = (p: Player) =>
	`${p.firstName} ${p.lastName} (tid ${p.tid}, ${age(p)}y ${p.ratings.at(-1)!.ovr}/${p.ratings.at(-1)!.pot})`;
const rosterOf = (tid: number) =>
	idb.cache.players.indexGetAll("playersByTid", tid);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(77);
	(idb as any).league = undefined;
	await createArenaLeague(9177);
	await advanceSeasons(1);
	g.setWithoutSavingToDB("smartCpu", true);
	tids = (await idb.cache.teams.getAll())
		.filter((t) => !t.disabled)
		.map((t) => t.tid);
}, 900_000);

afterAll(async () => {
	Math.random = realRandom;
	if (env.SMART_L2_OUT) {
		const fs = await importNode("node:fs/promises");
		await fs.writeFile(
			`${env.SMART_L2_OUT}/layer2-cases.json`,
			JSON.stringify(cases, null, 1),
		);
	}
});

test(
	"cuts: over the limit, a team releases a scrub, never one of its eight best",
	{ timeout: 900_000 },
	async () => {
		const bad: string[] = [];
		for (const tid of tids.filter((_, i) => i % 5 === 0)) {
			const roster = await rosterOf(tid);
			const top = new Set(
				[...roster]
					.sort((a, b) => b.value - a.value)
					.slice(0, 8)
					.map((p) => p.pid),
			);
			// Two free agents added, one decent and one a scrub, until it is two
			// over the limit.
			const pool = (await rosterOf(PLAYER.FREE_AGENT)).sort(
				(a, b) => b.value - a.value,
			);
			const added = [pool[0]!, pool.at(-1)!];
			const over = roster.length + added.length - g.get("maxRosterSize");
			for (const p of added) {
				p.tid = tid;
				await idb.cache.players.put(p);
			}
			const released = await frontOfficeCuts(await rosterOf(tid), over);
			for (const pid of released) {
				const p = (await idb.cache.players.get(pid))!;
				note("cuts", `team ${tid} releases ${label(p)}`, p.value);
				if (top.has(pid)) {
					bad.push(`team ${tid} released ${label(p)}, one of its eight best`);
				}
				// Back as he was, for the next team.
				p.tid = added.includes(p) ? PLAYER.FREE_AGENT : tid;
				await idb.cache.players.put(p);
			}
			for (const p of added) {
				p.tid = PLAYER.FREE_AGENT;
				await idb.cache.players.put(p);
			}
			assert.strictEqual(released.length, Math.max(0, over));
		}
		assert.deepStrictEqual(bad, []);
	},
);

test(
	"draft: with the first pick, every team takes one of the class's best, and the clearly best one when there is one",
	{ timeout: 1_800_000 },
	async () => {
		const { smartDraftChoice } = await import("./draft.ts");
		const prospects = (await rosterOf(PLAYER.UNDRAFTED)).sort(
			(a, b) => b.value - a.value,
		);
		const top3 = new Set(prospects.slice(0, 3).map((p) => p.pid));
		const clear = prospects[0]!.value - prospects[1]!.value >= 3;
		const wrong: string[] = [];
		const t0 = performance.now();
		for (const tid of tids) {
			const { choice } = await smartDraftChoice(
				{ dpid: -1, tid, round: 1, pick: 1 },
				prospects,
			);
			const rank = prospects.indexOf(choice!);
			note(
				"draft",
				`team ${tid} takes ${label(choice!)}, ${rank + 1} by value`,
				rank + 1,
			);
			if (!top3.has(choice!.pid) || (clear && rank !== 0)) {
				wrong.push(`team ${tid} took ${label(choice!)} (${rank + 1} by value)`);
			}
		}
		note(
			"draftSeconds",
			"a pick",
			(performance.now() - t0) / 1000 / tids.length,
		);
		assert.isAtLeast(prospects.length, 30);
		assert.deepStrictEqual(wrong, []);
	},
);

test(
	"human offers: a fleece is refused; less than the best real CPU offer is refused; more is taken",
	{ timeout: 1_800_000 },
	async () => {
		const { smartJudgeOffer } = await import("./humanTrades.ts");
		const { currentOutlook } =
			await import("../realisticFrontOffice/market.ts");
		const { viewFor } = await import("./signing.ts");
		const { marketSettings } = await import("./market.ts");
		const human = tids[0]!;
		const was = {
			userTids: g.get("userTids"),
			userTid: g.get("userTid"),
			spectator: g.get("spectator"),
		};
		g.setWithoutSavingToDB("userTids", [human]);
		g.setWithoutSavingToDB("userTid", human);
		g.setWithoutSavingToDB("spectator", false);
		onTestFinished(() => {
			g.setWithoutSavingToDB("userTids", was.userTids);
			g.setWithoutSavingToDB("userTid", was.userTid);
			g.setWithoutSavingToDB("spectator", was.spectator);
		});
		const view = viewFor(await currentOutlook());
		await view.prime();
		const ids = (players: Player[]) => ({
			pids: players.map((p) => p.pid),
			dpids: [],
		});
		const humanRoster = [...(await rosterOf(human))]
			.filter((p) => !isUntradable(p).untradable)
			.sort((a, b) => a.value - b.value);
		const wrong: string[] = [];
		let lowballs = 0;
		let fleeces = 0;
		let taken = 0;
		for (const seller of tids.filter((t) => t !== human)) {
			const mine = [...(await rosterOf(seller))]
				.filter((p) => !isUntradable(p).untradable)
				.sort((a, b) => b.value - a.value)
				.slice(2, 6);
			for (const x of mine) {
				const real = await view.bestRealOffer(
					seller,
					{ players: [x], picks: [] },
					human,
				);
				// The human's worst player for him - where the league would pay
				// for him at all: one nobody would pay for (a contract that costs
				// his team more than he gives it) may go for a minimum salary.
				const price = await view.price({ players: [x], picks: [] }, [
					seller,
					human,
				]);
				const fleece = await smartJudgeOffer(
					seller,
					human,
					ids([x]),
					ids([humanRoster[0]!]),
				);
				if (price > 0) {
					fleeces += 1;
				}
				note("humanFleece", label(x), fleece.gain);
				// (Past what a team makes a deal for: a spare part on a deal that
				// ends this season is worth no more to it than a scrub.)
				if (price > 0 && fleece.gain > marketSettings.minGain) {
					wrong.push(`${label(x)} taken for ${label(humanRoster[0]!)}`);
				}
				if (!real || !(real.worth > 0)) {
					continue;
				}
				// One of the human's players the seller would take alone for
				// him, by its worth, against the real offer elsewhere.
				for (const p of humanRoster) {
					const v = await smartJudgeOffer(seller, human, ids([x]), ids([p]));
					if (v.worth > 0 && v.worth < real.worth) {
						lowballs += 1;
						note("humanLowball", `${label(x)} for ${label(p)}`, v.gain);
						if (v.gain > 0 || !v.betterElsewhere) {
							wrong.push(`${label(x)} for ${label(p)}: ${v.gain}`);
						}
						break;
					}
					if (v.worth > real.worth) {
						taken += 1;
						note("humanTaken", `${label(x)} for ${label(p)}`, v.gain);
						if (!(v.gain > 0)) {
							wrong.push(`${label(x)} for ${label(p)} refused: ${v.gain}`);
						}
						break;
					}
				}
			}
		}
		assert.deepStrictEqual(wrong, []);
		assert.isAtLeast(fleeces, 50);
		assert.isAtLeast(lowballs + taken, 3);
	},
);

test(
	"human offers on vanilla's rules: a team in any spot turns down a deal it reads as a loss, but not on an easy trade difficulty",
	{ timeout: 1_800_000 },
	async () => {
		const { smartGuardOffer, whyTookOffer } = await import("./humanTrades.ts");
		const { currentOutlook } =
			await import("../realisticFrontOffice/market.ts");
		const { viewFor } = await import("./signing.ts");
		const human = tids[0]!;
		const was = {
			userTids: g.get("userTids"),
			userTid: g.get("userTid"),
			spectator: g.get("spectator"),
			difficulty: g.get("difficulty"),
			difficultyTrade: g.get("difficultyTrade"),
		};
		g.setWithoutSavingToDB("userTids", [human]);
		g.setWithoutSavingToDB("userTid", human);
		g.setWithoutSavingToDB("spectator", false);
		g.setWithoutSavingToDB("difficulty", 0);
		g.setWithoutSavingToDB("difficultyTrade", null);
		onTestFinished(() => {
			for (const [key, value] of Object.entries(was)) {
				g.setWithoutSavingToDB(key as any, value as any);
			}
		});
		const view = viewFor(await currentOutlook());
		await view.prime();
		const worst = [...(await rosterOf(human))]
			.filter((p) => !isUntradable(p).untradable)
			.sort((a, b) => a.value - b.value)[0]!;
		const wrong: string[] = [];
		const easy: string[] = [];
		let tried = 0;
		for (const seller of tids.filter((t) => t !== human)) {
			const best = [...(await rosterOf(seller))]
				.filter((p) => !isUntradable(p).untradable)
				.sort((a, b) => b.value - a.value)[0]!;
			// One nobody would pay for may go for anything (the test above).
			if (
				!(
					(await view.price({ players: [best], picks: [] }, [seller, human])) >
					0
				)
			) {
				continue;
			}
			const out = { pids: [best.pid], dpids: [] };
			const inn = { pids: [worst.pid], dpids: [] };
			// Only where the team's own read has him for the human's worst as
			// a loss: one it would lose for nothing anyway (his deal ending, no
			// chance of re-signing him, nothing to play for) is no loss to it.
			const read = await view.verdict(seller, human, out, inn, {
				market: false,
			});
			if (!(read.worth < 0)) {
				note("humanVanillaFleece", `${label(best)}: no loss`, read.worth);
				continue;
			}
			tried += 1;
			if (tried === 1) {
				// The Trade Summary's reasons: none for a deal it has behind.
				assert.isUndefined(await whyTookOffer(seller, human, out, inn));
				assert.isDefined(await whyTookOffer(human, seller, inn, out));
			}
			g.setWithoutSavingToDB("difficulty", 0);
			const guard = await smartGuardOffer(seller, human, out, inn);
			note("humanVanillaFleece", label(best), guard.worth ?? 0);
			if (guard.ok) {
				wrong.push(`${label(best)} for ${label(worst)}: ${read.worth}`);
			}
			g.setWithoutSavingToDB("difficulty", -0.25);
			const onEasy = await smartGuardOffer(seller, human, out, inn);
			if (!onEasy.ok && onEasy.reason === "value") {
				easy.push(`${label(best)} for ${label(worst)}`);
			}
		}
		assert.deepStrictEqual(wrong, []);
		assert.deepStrictEqual(easy, []);
		assert.isAtLeast(tried, 15);
	},
);

test(
	"free agency: the pool as it opened is kept with the league, so what is left is measured against it after a reload",
	{ timeout: 900_000 },
	async () => {
		const { notePoolLeft } = await import("./vanilla.ts");
		const { PHASE } = await import("../../../common/constants.ts");
		const was = {
			phase: g.get("phase"),
			faPoolAtOpen: g.get("faPoolAtOpen"),
		};
		onTestFinished(() => {
			g.setWithoutSavingToDB("phase", was.phase);
			g.setWithoutSavingToDB("faPoolAtOpen", was.faPoolAtOpen);
		});
		g.setWithoutSavingToDB("phase", PHASE.FREE_AGENCY);
		g.setWithoutSavingToDB("faPoolAtOpen", undefined);
		const pool = (await rosterOf(tids[0]!)).sort(
			(a, b) => b.valueNoPot - a.valueNoPot,
		);
		assert.strictEqual(await notePoolLeft(pool), 1);
		const atOpen = g.get("faPoolAtOpen");
		assert.strictEqual(atOpen?.season, g.get("season"));
		const saved = (await idb.cache.gameAttributes.getAll()).find(
			(row) => row.key === "faPoolAtOpen",
		);
		assert.deepStrictEqual(saved?.value, atOpen);
		// The best signed: less is left, against the pool as it opened.
		const left = await notePoolLeft(pool.slice(1));
		assert.isBelow(left, 1);
		assert.isAbove(left, 0);
		assert.deepStrictEqual(g.get("faPoolAtOpen"), atOpen);
	},
);

// Last: it trades.
test(
	"market: every deal a moment makes helps both sides, the market rule on; nobody deals twice; within the budget",
	{ timeout: 1_800_000 },
	async () => {
		const { marketMoment, marketSettings } = await import("./market.ts");
		// One round of it: in each a team deals once.
		const { offseasonRounds } = marketSettings;
		marketSettings.offseasonRounds = 1;
		const t0 = performance.now();
		const made = await marketMoment();
		marketSettings.offseasonRounds = offseasonRounds;
		const seconds = (performance.now() - t0) / 1000;
		note("marketSeconds", `a moment, ${made.length} deals`, seconds);
		const { marketStats } = await import("./market.ts");
		for (const [k, v] of Object.entries(marketStats)) {
			note("marketStats", k, v);
		}
		const seen = new Set<number>();
		const bad: string[] = [];
		for (const d of made) {
			const names = (h: {
				players: Player[];
				picks: { season: unknown; round: number; originalTid: number }[];
			}) =>
				[
					...h.players.map(label),
					...h.picks.map(
						(dp) =>
							`${dp.season} round ${dp.round} pick (from ${dp.originalTid})`,
					),
				].join(" + ");
			note(
				"deals",
				`${d.seller} sends ${names(d.out)} to ${d.buyer} for ${names(d.offer)}: seller ${d.sellerGain.toFixed(4)}, buyer ${d.buyerGain.toFixed(4)}`,
				Math.min(d.sellerGain, d.buyerGain),
			);
			if (!(d.sellerGain > 0 && d.buyerGain > 0)) {
				bad.push(`${d.seller}-${d.buyer}: ${d.sellerGain}, ${d.buyerGain}`);
			}
			for (const tid of [d.seller, d.buyer]) {
				if (seen.has(tid)) {
					bad.push(`team ${tid} dealt twice`);
				}
				seen.add(tid);
			}
			for (const p of d.out.players) {
				if ((await idb.cache.players.get(p.pid))!.tid !== d.buyer) {
					bad.push(`${label(p)} not with ${d.buyer}`);
				}
			}
		}
		// Each side's reasons are kept with the trade, for its Trade Summary.
		const events = (await idb.cache.events.getAll()).filter(
			(event) => event.type === "trade",
		);
		for (const d of made) {
			const event = events.findLast(
				(e) => e.tids[0] === d.seller && e.tids[1] === d.buyer,
			);
			for (const [i, h] of [d.out, d.offer].entries()) {
				const reasons = event?.reasons?.[i];
				if (
					reasons?.gives.length !== h.players.length ||
					!(reasons.before.length > 0) ||
					/NaN|undefined/.test(JSON.stringify(reasons)) ||
					JSON.stringify(reasons).includes("null")
				) {
					bad.push(`no reasons for side ${i} of ${d.seller}-${d.buyer}`);
				}
			}
		}
		assert.deepStrictEqual(bad, []);
		assert.isAtLeast(made.length, 1);
		assert.isBelow(seconds, 120);
		// Those it shopped rest the next moment: kept with the league as
		// written to it, so a reload or another device rests the same.
		const rested = g.get("smartMarketRested");
		assert.isAbove(rested?.length ?? 0, 0);
		const saved = (await idb.cache.gameAttributes.getAll()).find(
			(row) => row.key === "smartMarketRested",
		);
		assert.deepStrictEqual(saved?.value, rested);
	},
);

test(
	"free agents' asks: a free agent asking more than the minimum asks what a team with the room would sign him for",
	{ timeout: 1_800_000 },
	async () => {
		const { normalizeContractDemands } =
			await import("../freeAgents/normalizeContractDemands.ts");
		const { setContractDemandFromCurrentContract } =
			await import("../contract/index.ts");
		const { default: getPayroll } = await import("../team/getPayroll.ts");
		const { currentOutlook } =
			await import("../realisticFrontOffice/market.ts");
		const { ensureRetention } =
			await import("../realisticFrontOffice/outlook.ts");
		const { signedOn, smartSigningPrice, viewFor } =
			await import("./signing.ts");
		// A market: the best player of four teams a free agent, his team's room
		// opened by his salary.
		const moved: { p: Player; tid: number }[] = [];
		for (const tid of tids.filter((_, i) => i % 7 === 3)) {
			const p = (await rosterOf(tid)).sort((a, b) => b.value - a.value)[0]!;
			moved.push({ p, tid });
			setContractDemandFromCurrentContract(p);
			p.tid = PLAYER.FREE_AGENT;
			await idb.cache.players.put(p);
		}
		onTestFinished(async () => {
			for (const { p, tid } of moved) {
				p.tid = tid;
				delete p.contractDemand;
				await idb.cache.players.put(p);
			}
		});
		await normalizeContractDemands({ type: "dummyExpiringContracts" });
		const outlook = await currentOutlook();
		const view = viewFor(outlook);
		const none = { players: [], picks: [] };
		const minContract = g.get("minContract");
		const asking = (await rosterOf(PLAYER.FREE_AGENT))
			.filter((p) => p.contractDemand!.amount > 2 * minContract)
			.sort((a, b) => b.value - a.value)
			.slice(0, 8);
		const bad: string[] = [];
		for (const p of asking) {
			// A little under his ask: the auction stops a step either side of
			// where one team wants him.
			const contract = {
				amount: 0.9 * p.contractDemand!.amount,
				exp: p.contractDemand!.exp,
			};
			let takers = 0;
			for (const tid of tids) {
				if (g.get("salaryCap") - (await getPayroll(tid)) < contract.amount) {
					continue;
				}
				await ensureRetention(outlook, [p], tid);
				const h = await view.holdingsOf(tid);
				const { net } = smartSigningPrice(
					outlook,
					{ tid, players: h.players, picks: h.picks },
					p,
					contract,
				);
				const margin = view.marginNow(tid, none, {
					players: [signedOn(p, tid, contract)],
					picks: [],
				});
				if (net > margin) {
					takers += 1;
				}
			}
			note(
				"asks",
				`${label(p)} asks ${p.contractDemand!.amount} through ${p.contractDemand!.exp}: ${takers} teams would sign him for 90% of it`,
				takers,
			);
			if (takers === 0) {
				bad.push(
					`${label(p)} asks ${p.contractDemand!.amount}, nobody pays it`,
				);
			}
		}
		assert.isAtLeast(asking.length, 2);
		assert.deepStrictEqual(bad, []);
	},
);
