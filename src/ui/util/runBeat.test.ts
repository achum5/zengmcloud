import { afterEach, assert, beforeEach, test, vi } from "vitest";
import type { RunBeatStart } from "../../common/runBeat.ts";
import { runBeat } from "./runBeat.ts";

const start = (over: Partial<RunBeatStart> = {}): RunBeatStart => ({
	projectId: "proj",
	path: ["leagues", "room", "control", "runBeats"],
	token: "tok",
	uid: "me",
	run: "mrz1x2-abc",
	until: Date.now() + 10 * 60_000,
	...over,
});

let calls: { url: string; init: any }[];
let status: number;

beforeEach(() => {
	vi.useFakeTimers();
	calls = [];
	status = 200;
	vi.stubGlobal("fetch", async (url: string, init: unknown) => {
		calls.push({ url, init });
		if (status === 0) {
			throw new Error("offline");
		}
		return { status };
	});
});
afterEach(() => {
	runBeat({ stop: true });
	vi.unstubAllGlobals();
	vi.useRealTimers();
});

test("a beat is the server's time on this run's line, and nobody else's", async () => {
	runBeat({ start: start() });
	assert.lengthOf(calls, 0, "the claim was the first one");
	await vi.advanceTimersByTimeAsync(10_000);
	assert.lengthOf(calls, 1);
	const { url, init } = calls[0]!;
	assert.strictEqual(
		url,
		"https://firestore.googleapis.com/v1/projects/proj/databases/(default)/documents:commit",
	);
	assert.strictEqual(init.headers.Authorization, "Bearer tok");
	assert.deepEqual(JSON.parse(init.body).writes, [
		{
			update: {
				name: "projects/proj/databases/(default)/documents/leagues/room/control/runBeats",
				fields: { holderId: { stringValue: "me" } },
			},
			updateMask: { fieldPaths: ["holderId"] },
			updateTransforms: [
				{
					fieldPath: "beats.`mrz1x2-abc`.at",
					setToServerValue: "REQUEST_TIME",
				},
			],
			currentDocument: { exists: true },
		},
	]);
});

test("told again, it goes on beating every 10 s with what it was told", async () => {
	runBeat({ start: start() });
	for (let i = 0; i < 6; i++) {
		await vi.advanceTimersByTimeAsync(5_000);
		runBeat({ start: start({ token: `tok${i}` }) });
	}
	assert.lengthOf(calls, 3);
	assert.strictEqual(calls[2]!.init.headers.Authorization, "Bearer tok4");
	runBeat({ stop: true });
	await vi.advanceTimersByTimeAsync(60_000);
	assert.lengthOf(calls, 3);
});

test("offline it tries again; past its time, or refused, it stops", async () => {
	status = 0;
	runBeat({ start: start({ until: Date.now() + 35_000 }) });
	await vi.advanceTimersByTimeAsync(5 * 60_000);
	assert.lengthOf(calls, 3);
	status = 403;
	runBeat({ start: start() });
	await vi.advanceTimersByTimeAsync(5 * 60_000);
	assert.lengthOf(calls, 4);
});
