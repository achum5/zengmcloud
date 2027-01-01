import { assert, beforeEach, test, vi } from "vitest";

const loads: string[] = [];
vi.mock("./toWorker.ts", () => ({
	toWorker: async (_type: string, name: string, { viewId }: any) => {
		if (name === "runBeforeGlobal") {
			loads.push(viewId);
			return { data: {}, inputs: {}, keepPrevOutputKeys: [] };
		}
	},
}));

const { router } = await import("../router/index.ts");
const { viewManager } = await import("./viewManager.tsx");

const page = (id: string) => (context: any) =>
	viewManager.fromRouter({
		Component: () => null,
		id,
		inLeague: false,
		context,
	});

// As the browser shows it: asked, and not answered yet.
let asked = 0;
let answer: (stay: boolean) => void;
const unsaved = () => {
	asked = 0;
	router.shouldBlock = (refresh) => {
		if (refresh) {
			return false;
		}
		asked += 1;
		const { promise, resolve } = Promise.withResolvers<boolean>();
		answer = resolve;
		return promise;
	};
};
const update = (url?: string) =>
	viewManager.fromRealtimeUpdate({
		url,
		refresh: false,
		updateEvents: ["gameSim"],
	});
const isDone = async (promise: Promise<unknown>) => {
	let done = false;
	void promise.then(() => {
		done = true;
	});
	await new Promise((resolve) => setTimeout(resolve, 50));
	return done;
};

beforeEach(async () => {
	router.shouldBlock = undefined;
	if (loads.length === 0) {
		await router.start({
			routes: { "/form": page("form"), "/a": page("a"), "/b": page("b") },
		});
	}
	await router.navigate("/form");
	loads.length = 0;
});

// A budget typed and not saved, and the league moves on: the page is asked to
// go to another one. Nobody may be there to answer.
test("REGRESSION: a page with something unsaved on it goes on being updated while the user is asked", async () => {
	unsaved();
	const leave = update("/a");
	assert.isTrue(viewManager.isAskingToLeave());
	assert.isTrue(await isDone(update()), "an update waited for the answer");
	assert.isFalse(await isDone(leave));
	assert.strictEqual(router.location.pathname, "/form");
	assert.include(loads, "form");
	assert.notInclude(loads, "a");

	answer(true);
	await leave;
	assert.isFalse(viewManager.isAskingToLeave());
	assert.strictEqual(router.location.pathname, "/form");
});

test("asked once however many pages are asked for, and the last one counts", async () => {
	unsaved();
	const leave = Promise.all([update("/a"), update("/b")]);
	assert.isFalse(await isDone(leave));
	assert.strictEqual(asked, 1);
	answer(false);
	await leave;
	assert.strictEqual(asked, 1);
	assert.strictEqual(router.location.pathname, "/b");
	assert.deepEqual(
		loads.filter((id) => id !== "form"),
		["b"],
	);
});

test("with nothing unsaved it just goes", async () => {
	await update("/a");
	assert.strictEqual(router.location.pathname, "/a");
});
