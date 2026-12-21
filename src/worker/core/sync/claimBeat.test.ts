import { assert, describe, test } from "vitest";
import { HOLDER_QUIET_MS, type AdvanceClaimDoc } from "./advanceClaimPolicy.ts";
import { ClaimBeatWatch, FRESH_READ_TRUST_MS } from "./claimBeat.ts";

const claim = (
	n: number,
	over: Partial<AdvanceClaimDoc> = {},
): AdvanceClaimDoc => ({
	holderId: "dom",
	holderRun: "dom-run",
	draftKey: "2027-8",
	pick: 980,
	at: 1_000,
	maxPick: 980,
	completed: false,
	beat: { run: "dom-run", pick: 980, n },
	...over,
});

describe("ClaimBeatWatch", () => {
	test("a beat that keeps moving is never quiet", () => {
		const watch = new ClaimBeatWatch();
		for (let t = 0, n = 1; t < 5 * 60_000; t += 10_000, n++) {
			watch.see(claim(n), t, true);
			assert.isUndefined(watch.quietProof(claim(n), t));
		}
	});

	test("a beat that stops is quiet after HOLDER_QUIET_MS, once a server read says so", () => {
		const watch = new ClaimBeatWatch();
		watch.see(claim(4), 0);
		// Only the listener's word: not enough.
		assert.isUndefined(watch.quietProof(claim(4), HOLDER_QUIET_MS + 1_000));
		assert.isTrue(watch.wantsFreshRead(claim(4), HOLDER_QUIET_MS - 4_000));
		// A server read before the quiet stretch is up: not enough either.
		watch.see(claim(4), HOLDER_QUIET_MS - 4_000, true);
		assert.isUndefined(watch.quietProof(claim(4), HOLDER_QUIET_MS));
		watch.see(claim(4), HOLDER_QUIET_MS, true);
		assert.deepStrictEqual(watch.quietProof(claim(4), HOLDER_QUIET_MS + 1), {
			holderId: "dom",
			holderRun: "dom-run",
			pick: 980,
			at: 1_000,
			beat: { run: "dom-run", pick: 980, n: 4 },
		});
		// A server read that has grown old proves nothing any more.
		assert.isUndefined(
			watch.quietProof(claim(4), HOLDER_QUIET_MS + FRESH_READ_TRUST_MS + 1),
		);
	});

	test("a listener stuck on an old copy can't hand a beating step over: the server's read starts the watch again", () => {
		const watch = new ClaimBeatWatch();
		watch.see(claim(4), 0);
		// The listener never says more; the server has the beat at 11.
		watch.see(claim(11), HOLDER_QUIET_MS, true);
		assert.isUndefined(watch.quietProof(claim(11), HOLDER_QUIET_MS + 1));
	});

	test("a page that never beat, or a finished step, is never quiet", () => {
		const watch = new ClaimBeatWatch();
		watch.see(claim(0), 0, true);
		watch.see(claim(0), HOLDER_QUIET_MS, true);
		assert.isUndefined(watch.quietProof(claim(0), HOLDER_QUIET_MS));
		const done = claim(4, { completed: true });
		watch.see(done, 0, true);
		watch.see(done, HOLDER_QUIET_MS, true);
		assert.isUndefined(watch.quietProof(done, HOLDER_QUIET_MS));
	});
});
