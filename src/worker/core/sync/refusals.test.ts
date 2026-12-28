import { afterEach, assert, beforeEach, test, vi } from "vitest";
import * as toUI from "../../util/toUI.ts";
import { showRefusal } from "./refusals.ts";

const said: string[] = [];

beforeEach(() => {
	vi.useFakeTimers();
	said.length = 0;
	vi.spyOn(toUI, "toUIWithoutWaiting").mockImplementation(
		(name: string, args: any) => {
			if (name === "showNotification") {
				said.push(args[0].text);
			}
			return undefined as any;
		},
	);
});

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
});

test("what was turned away is said each time, and once in a while for a page's own", async () => {
	const twice = async (text: string, call?: [string, string]) => {
		for (let i = 0; i < 2; i++) {
			showRefusal({ type: "error", text, persistent: true }, {}, call);
			await vi.advanceTimersByTimeAsync(9_000);
		}
		return said.filter((x) => x === text).length;
	};
	assert.strictEqual(
		await twice("a", ["main", "retiredJerseyNumberUpsert"]),
		2,
	);
	assert.strictEqual(await twice("b", ["main", "sportsbookSettle"]), 1);
	assert.strictEqual(await twice("c", ["playMenu", "day"]), 1);
	assert.strictEqual(await twice("d"), 1);
});
