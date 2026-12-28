import { assert, beforeEach, describe, test, vi } from "vitest";
import {
	beginLiveSimNotificationHold,
	endLiveSimNotificationHold,
	isLiveSimNotificationHoldActive,
	untoldInLiveSim,
} from "./liveSimNotificationHold.ts";
import type { SyncNotification } from "./notifications.ts";

const notif = (title: string, body = "b"): SyncNotification => ({
	title,
	body,
	targetTids: null,
});

describe("the live sim window", () => {
	beforeEach(endLiveSimNotificationHold);

	test("on from the click to the end of the playback, or half an hour", () => {
		assert.isFalse(isLiveSimNotificationHoldActive());
		beginLiveSimNotificationHold();
		assert.isTrue(isLiveSimNotificationHoldActive());
		endLiveSimNotificationHold();
		assert.isFalse(isLiveSimNotificationHoldActive());

		beginLiveSimNotificationHold();
		vi.useFakeTimers({ now: Date.now() + 31 * 60 * 1000 });
		try {
			assert.isFalse(isLiveSimNotificationHoldActive());
		} finally {
			vi.useRealTimers();
		}
	});

	test("what repeated drains build again is told once, in each game", () => {
		const news = [notif("Celtics 102, Heat 98")];
		beginLiveSimNotificationHold();
		assert.lengthOf(untoldInLiveSim(news), 1);
		assert.lengthOf(untoldInLiveSim(news), 0);
		assert.lengthOf(untoldInLiveSim([notif("Celtics 102, Heat 98", "c")]), 1);
		beginLiveSimNotificationHold();
		assert.lengthOf(untoldInLiveSim(news), 1);
	});
});
