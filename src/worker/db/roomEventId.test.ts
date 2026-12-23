import { afterEach, assert, test } from "vitest";
import { setRoomClockOffset } from "../../common/roomClock.ts";
import { roomEventId } from "./roomEventId.ts";

afterEach(() => {
	setRoomClockOffset(0);
});

test("ids only go up on a device, and stay exact numbers", () => {
	let last = 12_345;
	for (let i = 0; i < 2000; i++) {
		const id = roomEventId(last);
		assert.isAbove(id, last);
		assert.isTrue(Number.isSafeInteger(id));
		last = id;
	}
});

test("devices that had the same last event don't pick the same next one", () => {
	const ids = new Set<number>();
	// Sixty at the same moment, three events each. (Two the same would be one
	// time in a few hundred: ten tries, and never most of them.)
	let clashes = 0;
	for (let round = 0; round < 10; round++) {
		ids.clear();
		for (let device = 0; device < 60; device++) {
			let last = 500;
			for (let i = 0; i < 3; i++) {
				last = roomEventId(last);
				ids.add(last);
			}
		}
		clashes += 180 - ids.size;
	}
	assert.isBelow(clashes, 20);
});

test("a last event from a clock ahead of this one is still passed", () => {
	const last = roomEventId(0);
	setRoomClockOffset(-60_000);
	const id = roomEventId(last);
	assert.isAbove(id, last);
});
