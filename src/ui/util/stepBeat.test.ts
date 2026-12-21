import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	stepBeatRequest,
	stepClaimStillOurs,
	type StepBeatStart,
} from "../../common/stepBeat.ts";
import { startStepBeat, stopStepBeat } from "./stepBeat.ts";

const start = (until = Date.now() + 10 * 60_000): StepBeatStart => ({
	projectId: "proj",
	path: ["leagues", "room", "control", "draftAdvance"],
	token: "tok",
	draftKey: "2027-8",
	run: "run-1",
	pick: 980,
	until,
});

const claimDoc = (
	updateTime: string,
	over: Record<string, unknown> = {},
): unknown => ({
	updateTime,
	fields: {
		draftKey: { stringValue: "2027-8" },
		holderRun: { stringValue: "run-1" },
		pick: { integerValue: "980" },
		...over,
	},
});

describe("the beat's request and check", () => {
	test("writes only the beat, onto the claim as last seen", () => {
		const first = stepBeatRequest(start(), 1, undefined);
		assert.include(first.url, "updateMask.fieldPaths=beat");
		assert.include(first.url, "currentDocument.exists=true");
		const next = stepBeatRequest(start(), 2, "2026-12-21T16:11:31.5Z");
		assert.include(
			next.url,
			`currentDocument.updateTime=${encodeURIComponent("2026-12-21T16:11:31.5Z")}`,
		);
		assert.deepEqual(JSON.parse(next.init.body!).fields.beat.mapValue.fields, {
			run: { stringValue: "run-1" },
			pick: { integerValue: "980" },
			n: { integerValue: "2" },
		});
	});

	test("a claim is still this step's only while this run holds it open", () => {
		assert.strictEqual(stepClaimStillOurs(claimDoc("t1"), start()), "t1");
		for (const over of [
			{ holderRun: { stringValue: "run-2" } },
			{ pick: { integerValue: "981" } },
			{ draftKey: { stringValue: "2027-9" } },
			{ completed: { booleanValue: true } },
			{ released: { booleanValue: true } },
		]) {
			assert.isUndefined(stepClaimStillOurs(claimDoc("t1", over), start()));
		}
		assert.isUndefined(stepClaimStillOurs(undefined, start()));
	});
});

describe("the page's beat", () => {
	let calls: { method: string; url: string }[];
	let answer: (
		method: string,
		url: string,
	) => { status: number; doc?: unknown };

	beforeEach(() => {
		vi.useFakeTimers();
		calls = [];
		vi.stubGlobal("fetch", async (url: string, init: { method: string }) => {
			calls.push({ method: init.method, url });
			const { status, doc } = answer(init.method, url);
			return {
				status,
				ok: status >= 200 && status < 300,
				json: async () => doc,
			};
		});
	});
	afterEach(() => {
		stopStepBeat();
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	test("beats at once, then every 10 s, each onto the claim it last saw", async () => {
		let t = 0;
		answer = () => ({ status: 200, doc: claimDoc(`t${++t}`) });
		startStepBeat(start());
		await vi.advanceTimersByTimeAsync(25_000);
		assert.strictEqual(calls.length, 3);
		assert.include(calls[0]!.url, "exists=true");
		assert.include(calls[1]!.url, "updateTime=t1");
		assert.include(calls[2]!.url, "updateTime=t2");
	});

	test("stops once the claim is another run's, even the same user's", async () => {
		answer = (method) =>
			method === "PATCH"
				? { status: 400 }
				: {
						status: 200,
						doc: claimDoc("t9", { holderRun: { stringValue: "run-2" } }),
					};
		startStepBeat(start());
		await vi.advanceTimersByTimeAsync(60_000);
		assert.deepEqual(
			calls.map((c) => c.method),
			["PATCH", "GET"],
		);
	});

	test("a claim changed only by a beat of its own (a lost answer) is beaten on", async () => {
		let t = 0;
		answer = (method, url) => {
			if (method === "GET") {
				return { status: 200, doc: claimDoc("fresh") };
			}
			if (url.includes("updateTime=t1")) {
				return { status: 400 };
			}
			return {
				status: 200,
				doc: claimDoc(url.includes("fresh") ? "t9" : `t${++t}`),
			};
		};
		startStepBeat(start());
		await vi.advanceTimersByTimeAsync(25_000);
		assert.deepEqual(
			calls.map((c) => c.method),
			["PATCH", "PATCH", "GET", "PATCH", "PATCH"],
		);
		assert.include(calls[3]!.url, "updateTime=fresh");
		assert.include(calls[4]!.url, "updateTime=t9");
	});

	test("refused by the rules (another user's claim) or the room gone: stops", async () => {
		for (const status of [403, 404]) {
			calls = [];
			answer = () => ({ status });
			startStepBeat(start());
			await vi.advanceTimersByTimeAsync(60_000);
			assert.strictEqual(calls.length, 1, `status ${status}`);
		}
	});

	test("offline for a moment: tries again next beat; never past the lease", async () => {
		answer = () => ({ status: 503 });
		startStepBeat(start(Date.now() + 35_000));
		await vi.advanceTimersByTimeAsync(5 * 60_000);
		assert.strictEqual(calls.length, 4);
	});
});
