import { afterEach, assert, test, vi } from "vitest";
import { beginEdit, landBetweenEdits } from "./editTurns.ts";

// A league mate's version is written between this device's edits.

afterEach(() => {
	vi.useRealTimers();
});

const soon = () => new Promise((resolve) => setTimeout(resolve, 5));

test("a version waits for the edits under way, and the next edit for it", async () => {
	const log: string[] = [];
	const one = await beginEdit();
	const two = await beginEdit();
	const landing = landBetweenEdits(async () => {
		log.push("landing");
		await soon();
		log.push("landed");
	});
	one.end();
	one.end();
	await soon();
	assert.deepEqual(log, [], "the second is still under way");
	two.end();
	await soon();
	const three = beginEdit().then((turn) => {
		log.push("edit");
		turn.end();
	});
	await Promise.all([landing, three]);
	assert.deepEqual(log, ["landing", "landed", "edit"]);
});

test("one at a time, and one that fails doesn't stop the next", async () => {
	const log: string[] = [];
	const land = (name: string, fails = false) =>
		landBetweenEdits(async () => {
			log.push(`${name} starts`);
			await soon();
			log.push(`${name} ends`);
			if (fails) {
				throw new Error(name);
			}
			return name;
		});
	const first = land("first", true);
	const second = land("second");
	let error: unknown;
	try {
		await first;
	} catch (error_) {
		error = error_;
	}
	assert.match(String(error), /first/);
	assert.strictEqual(await second, "second");
	assert.deepEqual(log, [
		"first starts",
		"first ends",
		"second starts",
		"second ends",
	]);
	(await beginEdit()).end();
});

test("an edit that never ends holds it up only so long", async () => {
	vi.useFakeTimers();
	const { end } = await beginEdit();
	let landed = false;
	const landing = landBetweenEdits(async () => {
		landed = true;
	});
	await vi.advanceTimersByTimeAsync(4000);
	assert.isFalse(landed);
	await vi.advanceTimersByTimeAsync(2000);
	assert.isTrue(landed);
	await landing;
	// (And once: the next version doesn't wait for the same one again.)
	assert.strictEqual(await landBetweenEdits(async () => "next"), "next");
	end();
});

test("what two edits at once wrote is sent by the last to finish", async () => {
	vi.useFakeTimers();
	const trade = await beginEdit();
	const refresh = await beginEdit();
	assert.isFalse(refresh.done(), "half a trade is not its to send");
	refresh.end();
	assert.isTrue(trade.done());
	trade.end();

	// (One that goes on and on doesn't keep the others' from the room.)
	const long = await beginEdit();
	await vi.advanceTimersByTimeAsync(6000);
	const short = await beginEdit();
	assert.isTrue(short.done());
	short.end();
	long.end();
});
