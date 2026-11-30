// THE AUTO PLAY PREVIEW IN A SHARED LEAGUE. The Auto Play times and schedule
// ask the worker for the days ahead on every league move, on every device -
// including the move a trade announces halfway through itself. A call that
// opens a capture window drains EVERYTHING pending when it ends, so the read
// published the trade's writes so far as a version of its own, and the trade
// went up in two: the owner's capture (2026-11-30) had 28 versions labelled
// "main.getAutoPlayPreview", one of 11 records right before a
// "main.proposeTrade" of 12. A pure read never opens one.

import { afterEach, assert, describe, test } from "vitest";
import { changeTracker } from "../../db/changeTracker.ts";
import { storeCounts } from "./v2/applyVersion.ts";

describe("auto play preview in a shared league", () => {
	test("the preview read skips capture", async () => {
		const source: string = await import(("node" + ":fs") as any).then(
			(fs: any) =>
				fs.readFileSync(
					new URL("../../index.ts", import.meta.url).pathname,
					"utf8",
				),
		);
		const skipBlock = source.slice(
			source.indexOf("const SKIP_CHANGESET_CAPTURE"),
			source.indexOf("const isChangesetSuppressedCall"),
		);
		assert.include(skipBlock, '"getAutoPlayPreview"');
	});

	describe("why: a captured call's drain takes another action's writes", () => {
		afterEach(() => {
			changeTracker.drain();
			changeTracker.disable();
		});

		test("an edit still running is split by a captured read that ends first", async () => {
			changeTracker.enable();
			let midTrade!: () => void;
			const halfway = new Promise<void>((resolve) => {
				midTrade = resolve;
			});
			let finishTrade!: () => void;
			const rest = new Promise<void>((resolve) => {
				finishTrade = resolve;
			});
			const trade = changeTracker.runCaptured(async () => {
				changeTracker.record("players", 1, "put");
				changeTracker.record("players", 2, "put");
				midTrade();
				await rest;
				changeTracker.record("players", 3, "put");
			});
			await halfway;

			// A captured read running meanwhile, its drain after it ends.
			await changeTracker.runCaptured(async () => {});
			const readsDrain = changeTracker.drain();

			finishTrade();
			await trade;
			const tradesDrain = changeTracker.drain();

			assert.deepEqual(
				readsDrain.map((change) => change.id),
				[1, 2],
			);
			assert.deepEqual(
				tradesDrain.map((change) => change.id),
				[3],
			);
		});

		test("an uncaptured read takes nothing, so the edit goes up whole", async () => {
			changeTracker.enable();
			let midTrade!: () => void;
			const halfway = new Promise<void>((resolve) => {
				midTrade = resolve;
			});
			let finishTrade!: () => void;
			const rest = new Promise<void>((resolve) => {
				finishTrade = resolve;
			});
			const trade = changeTracker.runCaptured(async () => {
				changeTracker.record("players", 1, "put");
				changeTracker.record("players", 2, "put");
				midTrade();
				await rest;
				changeTracker.record("players", 3, "put");
			});
			await halfway;

			// Skipped calls run suppressed and never drain (see worker/index.ts).
			await changeTracker.runSuppressed(async () => {});

			finishTrade();
			await trade;
			assert.deepEqual(
				changeTracker.drain().map((change) => change.id),
				[1, 2, 3],
			);
		});
	});

	test("a small version's stores, for the applied line in a capture", () => {
		assert.strictEqual(
			storeCounts([
				{ store: "players" },
				{ store: "events" },
				{ store: "players" },
			]),
			"players:2 events:1",
		);
		assert.strictEqual(storeCounts([]), "");
	});
});
