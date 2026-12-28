import { afterEach, assert, test } from "vitest";
import { setRoomClockOffset } from "../../common/roomClock.ts";
import { roomPid, roomTimeId } from "./roomIds.ts";

afterEach(() => {
	setRoomClockOffset(0);
});

test("ids only go up on a device, and stay exact numbers", () => {
	let last = 12_345;
	for (let i = 0; i < 2000; i++) {
		const id = roomTimeId(last);
		assert.isAbove(id, last);
		assert.isTrue(Number.isSafeInteger(id));
		last = id;
	}
});

test("devices that had the same last event don't pick the same next one", () => {
	const ids = new Set<number>();
	// Sixty at the same moment, three events each, ten times over: about 20
	// clashes in 1,800, where picking the last one plus one makes 1,770.
	let clashes = 0;
	for (let round = 0; round < 10; round++) {
		ids.clear();
		for (let device = 0; device < 60; device++) {
			let last = 500;
			for (let i = 0; i < 3; i++) {
				last = roomTimeId(last);
				ids.add(last);
			}
		}
		clashes += 180 - ids.size;
	}
	assert.isBelow(clashes, 60);
});

test("a last event from a clock ahead of this one is still passed", () => {
	const last = roomTimeId(0);
	setRoomClockOffset(-60_000);
	const id = roomTimeId(last);
	assert.isAbove(id, last);
});

test("players added on two devices at the same moment don't get the same number", () => {
	let clashes = 0;
	for (let i = 0; i < 300; i++) {
		const last = 5000 + i * 20_000;
		// (As two devices would: neither has given the last one.)
		const mine = roomPid(last, false);
		roomPid(1, false);
		const theirs = roomPid(last, false);
		clashes += mine === theirs ? 1 : 0;
	}
	assert.isBelow(clashes, 5);
});

test("players added in a row count on, and so do a day's", () => {
	const first = roomPid(5000, false);
	assert.isAbove(first, 7000);
	assert.isBelow(first, 17_002);
	assert.strictEqual(roomPid(first, false), first + 1);
	assert.strictEqual(roomPid(first + 1, false), first + 2);
	assert.strictEqual(roomPid(900, true), 901);
});
