import { afterEach, assert, beforeEach, test, vi } from "vitest";
import { listenForHandover } from "../../worker/util/handover.ts";
import { watchForStuckWorker } from "./handover.ts";

// (Every channel hears the others at once, as the browser's do a moment later.)
const open = new Set<{ onmessage?: (event: { data: unknown }) => void }>();
class Channel {
	onmessage?: (event: { data: unknown }) => void;
	constructor() {
		open.add(this);
	}
	postMessage(data: unknown) {
		for (const other of open) {
			if (other !== this) {
				other.onmessage?.({ data });
			}
		}
	}
	close() {
		open.delete(this);
	}
}
let kept: Map<string, string>;
beforeEach(() => {
	vi.useFakeTimers();
	vi.stubGlobal("BroadcastChannel", Channel);
	kept = new Map();
	vi.stubGlobal("localStorage", {
		getItem: (key: string) => kept.get(key) ?? null,
		setItem: (key: string, value: string) => kept.set(key, value),
	});
});
afterEach(() => {
	open.clear();
	vi.useRealTimers();
	vi.unstubAllGlobals();
});

const worker = (save: () => Promise<void>) => {
	const did: string[] = [];
	listenForHandover({
		path: "/w.js",
		name: "",
		save: () => {
			did.push("save");
			return save();
		},
		shutDown: () => {
			did.push("shut down");
		},
	});
	return did;
};
const page = (path = "/w.js") => {
	const heard = new AbortController();
	const it = { heard, gone: 0 };
	watchForStuckWorker({
		path,
		name: "",
		heard: heard.signal,
		log: () => {},
		onGone: () => {
			it.gone += 1;
		},
	});
	return it;
};

test("out of reach: it saves, shuts down, and every page waiting goes to the same next one", async () => {
	const did = worker(async () => {});
	const pages = [page(), page()];
	await vi.advanceTimersByTimeAsync(8000);
	assert.deepStrictEqual(did, ["save", "shut down"]);
	assert.deepStrictEqual(
		pages.map((p) => p.gone),
		[1, 1],
	);
	assert.strictEqual(kept.size, 1);
});

test("stuck saving, on an answer from the stuck page maybe: it goes all the same", async () => {
	const did = worker(() => new Promise(() => {}));
	const { gone } = page();
	assert.strictEqual(gone, 0);
	await vi.advanceTimersByTimeAsync(30_000);
	assert.deepStrictEqual(did, ["save", "shut down"]);
});

test("heard from in time, or none there yet, or another build's: left alone", async () => {
	const did = worker(async () => {});
	const slow = page();
	page("/other.js");
	await vi.advanceTimersByTimeAsync(4500);
	slow.heard.abort();
	await vi.advanceTimersByTimeAsync(30_000);
	assert.deepStrictEqual(did, []);
	assert.strictEqual(slow.gone, 0);
	assert.strictEqual(kept.size, 0);
});
