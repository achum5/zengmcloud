import { afterEach, assert, describe, test } from "vitest";
import { setRoomClockOffset } from "../../../common/roomClock.ts";
import {
	claimBehind,
	clearReadyPosition,
	clearStepClaim,
	foreignStepClaim,
	POSITION_TRUST_MS,
	runningClaim,
	setReadyPosition,
	setStepClaim,
} from "./stepClaim.ts";

// A ready-up step run on a league mate's phone can't stamp the room busy
// (only the device in charge can), so its claim is the busy signal.
describe("stepClaim", () => {
	afterEach(() => {
		clearStepClaim();
		setRoomClockOffset(0);
	});

	const claim = (holderId: string, at: number, completed = false) => ({
		holderId,
		draftKey: "2026-5",
		pick: 3,
		at,
		completed,
	});

	test("another device's running step counts", () => {
		setStepClaim(claim("B", 1000), 600_000);
		assert.isDefined(foreignStepClaim("A", 2000));
	});

	test("our own, a completed one, or one past its lease does not", () => {
		setStepClaim(claim("A", 1000), 600_000);
		assert.isUndefined(foreignStepClaim("A", 2000));
		setStepClaim(claim("B", 1000, true), 600_000);
		assert.isUndefined(foreignStepClaim("A", 2000));
		setStepClaim(claim("B", 1000), 600_000);
		assert.isUndefined(foreignStepClaim("A", 1000 + 600_001));
	});

	test("nothing known, nothing claimed", () => {
		assert.isUndefined(foreignStepClaim("A"));
	});

	// (A claim says when by the room's clock: this device's own, 11 minutes
	// ahead of it, had the step past its lease while it was being run.)
	test("this device's clock being out changes nothing", () => {
		const ahead = 11 * 60_000;
		setRoomClockOffset(-ahead);
		setStepClaim(claim("B", 1000), 600_000);
		assert.isDefined(foreignStepClaim("A", 2000 + ahead));
		assert.isUndefined(foreignStepClaim("A", 1000 + 600_001 + ahead));
	});
});

// A claim's "done" mark can be lost (a connection restart drops it). The league
// is the truth: a caught-up device already past the step has its result, so
// nobody is running it. A free agency room once showed "Simming..." for ten
// minutes over a day published seconds after it was claimed.
describe("claimBehind", () => {
	const fa = (pick: number) => ({ draftKey: "2026-8", pick });

	test("same stage: a step below the league's next step is done", () => {
		assert.isTrue(claimBehind(fa(992), { season: 2026, phase: 8, step: 993 }));
	});

	test("same stage: the league's next step, or one ahead of it, is not", () => {
		assert.isFalse(claimBehind(fa(993), { season: 2026, phase: 8, step: 993 }));
		assert.isFalse(claimBehind(fa(994), { season: 2026, phase: 8, step: 993 }));
	});

	test("same stage, no step known: not judged", () => {
		assert.isFalse(claimBehind(fa(992), { season: 2026, phase: 8 }));
	});

	test("an earlier phase or season is done; a later one is not", () => {
		assert.isTrue(claimBehind(fa(1000), { season: 2027, phase: 0, step: 1 }));
		assert.isTrue(claimBehind(fa(1000), { season: 2026, phase: 9 }));
		assert.isFalse(
			claimBehind({ draftKey: "2027-0", pick: 1 }, { season: 2026, phase: 8 }),
		);
	});

	test("the expansion and fantasy drafts (phases below zero) are not ordered", () => {
		assert.isFalse(
			claimBehind({ draftKey: "2026--2", pick: 3 }, { season: 2026, phase: 4 }),
		);
		assert.isFalse(
			claimBehind({ draftKey: "2026-4", pick: 1 }, { season: 2026, phase: -2 }),
		);
		assert.isTrue(
			claimBehind(
				{ draftKey: "2026--2", pick: 3 },
				{ season: 2026, phase: -2, step: 4 },
			),
		);
	});

	test("an unreadable stage key is never judged done", () => {
		assert.isFalse(
			claimBehind({ draftKey: "draft", pick: 1 }, { season: 2026, phase: 8 }),
		);
	});
});

describe("runningClaim with the league's position", () => {
	const claim = {
		holderId: "B",
		draftKey: "2026-8",
		pick: 992,
		at: 1000,
		completed: false,
	};
	const base = { clientId: "A", now: 2000, leaseMs: 600_000 };

	test("REGRESSION: a claim whose done mark was lost stops counting once the league is past it", () => {
		assert.isDefined(runningClaim(claim, base));
		assert.isUndefined(
			runningClaim(claim, {
				...base,
				position: { season: 2026, phase: 8, step: 993 },
			}),
		);
	});

	test("the step the league is on still counts", () => {
		assert.isDefined(
			runningClaim(claim, {
				...base,
				position: { season: 2026, phase: 8, step: 992 },
			}),
		);
	});

	test("a released claim doesn't count", () => {
		assert.isUndefined(runningClaim({ ...claim, released: true }, base));
	});
});

describe("foreignStepClaim trusts the position only when told to, and fresh", () => {
	afterEach(() => {
		clearStepClaim();
	});
	const claim = {
		holderId: "B",
		draftKey: "2026-8",
		pick: 992,
		at: 1000,
		completed: false,
	};

	test("caught up and fresh: the done step stops counting", () => {
		setStepClaim(claim, 600_000);
		setReadyPosition({ season: 2026, phase: 8, step: 993 }, 1500);
		assert.isUndefined(foreignStepClaim("A", 2000, true));
	});

	test("not caught up: still counts", () => {
		setStepClaim(claim, 600_000);
		setReadyPosition({ season: 2026, phase: 8, step: 993 }, 1500);
		assert.isDefined(foreignStepClaim("A", 2000, false));
	});

	test("a stale position: still counts", () => {
		setStepClaim(claim, 600_000);
		setReadyPosition({ season: 2026, phase: 8, step: 993 }, 1500);
		assert.isDefined(foreignStepClaim("A", 1500 + POSITION_TRUST_MS + 1, true));
	});

	test("no position, or a cleared one: still counts", () => {
		setStepClaim(claim, 600_000);
		assert.isDefined(foreignStepClaim("A", 2000, true));
		setReadyPosition({ season: 2026, phase: 8, step: 993 }, 1500);
		clearReadyPosition();
		assert.isDefined(foreignStepClaim("A", 2000, true));
	});
});
