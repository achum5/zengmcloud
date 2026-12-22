import { afterEach, assert, beforeEach, describe, test } from "vitest";
import {
	getRoomClockOffset,
	roomNow,
	setRoomClockOffset,
} from "../../../common/roomClock.ts";
import { createRoomClockCheck, loadRoomClock } from "./roomClock.ts";

// A device whose clock is out by `out`, over a connection with a round trip
// of `trip`, half of it each way.
const makeDevice = ({ out, trip = 200 }: { out: number; trip?: number }) => {
	let real = 1_800_000_000_000;
	let asked = 0;
	const state = { out, online: true };
	const clock = () => real + state.out;
	const check = createRoomClockCheck({
		ask: async () => {
			if (!state.online) {
				throw new Error("offline");
			}
			asked += 1;
			const sentAt = clock();
			real += trip / 2;
			const serverAt = real;
			real += trip / 2;
			return { sentAt, serverAt, heardAt: clock() };
		},
		onChange: setRoomClockOffset,
		now: clock,
		steady: () => real - 1_800_000_000_000,
	});
	return {
		state,
		pass: (ms: number) => {
			real += ms;
		},
		real: () => real,
		clock,
		asked: () => asked,
		check,
	};
};

describe("the room's time on a device", () => {
	beforeEach(() => {
		setRoomClockOffset(0);
	});
	afterEach(() => {
		setRoomClockOffset(0);
	});

	const outBy = (device: ReturnType<typeof makeDevice>) =>
		Math.abs(device.clock() + getRoomClockOffset() - device.real());

	test.each([0, 1500, -90_000, 3 * 3_600_000, -26 * 3_600_000])(
		"is the server's, with this device's clock out by %d ms",
		async (out) => {
			const device = makeDevice({ out });
			await device.check.connected();
			assert.isAtMost(outBy(device), 1000);
		},
	);

	test("is found again when the device's clock is set while it runs", async () => {
		const device = makeDevice({ out: 600_000 });
		await device.check.connected();
		await device.check.tick();
		device.pass(5000);
		await device.check.tick();
		assert.strictEqual(device.asked(), 1);
		device.state.out = 0;
		device.pass(5000);
		await device.check.tick();
		assert.strictEqual(device.asked(), 2);
		assert.isAtMost(outBy(device), 1000);
	});

	test("is asked for once an hour, and soon again after a failure", async () => {
		const device = makeDevice({ out: 0 });
		device.state.online = false;
		await device.check.connected();
		device.state.online = true;
		await device.check.tick();
		assert.strictEqual(device.asked(), 0);
		device.pass(25_000);
		await device.check.tick();
		assert.strictEqual(device.asked(), 1);
		for (let i = 0; i < 59; i++) {
			device.pass(60_000);
			await device.check.tick();
		}
		assert.strictEqual(device.asked(), 1);
		device.pass(120_000);
		await device.check.tick();
		assert.strictEqual(device.asked(), 2);
		// (Back in front: not if it was just asked.)
		await device.check.woke();
		assert.strictEqual(device.asked(), 2);
		device.pass(11 * 60_000);
		await device.check.woke();
		assert.strictEqual(device.asked(), 3);
	});

	test("is right from the moment a league is opened, and no other's", () => {
		loadRoomClock({ syncCode: "ABC", syncClockOffset: -5000 });
		assert.approximately(roomNow(), Date.now() - 5000, 50);
		loadRoomClock({ syncClockOffset: -5000 });
		assert.approximately(roomNow(), Date.now(), 50);
	});
});
