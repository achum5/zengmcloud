// node build/trial/room.mjs CODE COPY MINUTES|every:MINUTES|off: a made-up league
// put online on the trial's server, as the game does it: its copy in the room
// (src/worker/core/sync/roomDoor.ts), then /start with the owner's key
// (OWNER_KEY). On the auto play schedule asked for (MINUTES: real-time days,
// each that long). COMMISSIONER is its commissioner's key.

import "../shims.ts";
import "../../src/worker/index.ts";
import { readFile } from "node:fs/promises";
import { newRule } from "../../src/common/scheduleTime.ts";
import { hashOfKey } from "../key.ts";
import { GoogleRoom } from "../google.ts";
import { openCopy, packDevicesCopy, takeOverHooks } from "../league.ts";
import { asOwner, device, documents, google } from "./google.ts";

const [code, copy, schedule] = process.argv.slice(2) as [
	string,
	string,
	string,
];
takeOverHooks();
const version = await openCopy(await readFile(copy));
const door = await packDevicesCopy(version);
const put = (name: string, fields: object) =>
	asOwner.firestore(`${documents}/leagues/${code}${name}`, {
		method: "PATCH",
		body: { fields },
	});
// (Which league file is the room's. Left to the first device in, two that come
// at once would each write their own.)
await put("", {
	code: { stringValue: code },
	leagueId: { stringValue: crypto.randomUUID() },
});
await put("/control/v2state", { version: { integerValue: String(version) } });
await new GoogleRoom(google, code).putDevicesCopy(door);
const commissioner = process.env.COMMISSIONER!;
const started = performance.now();
const response = await fetch(`${google.wakeUrl}/start/${code}`, {
	method: "POST",
	body: JSON.stringify({
		key: process.env.OWNER_KEY,
		commissioner: hashOfKey(commissioner),
		tid: 0,
		seat: {
			name: "Commissioner",
			key: hashOfKey(commissioner),
			uid: "nobody's",
		},
	}),
});
if (!response.ok) {
	throw new Error(`/start: ${response.status} ${await response.text()}`);
}
console.log(
	`It started in ${Math.round(performance.now() - started)} ms, a copy of ${Math.round(door.pieces.reduce((sum, { length }) => sum + length, 0) / 1000)} kB`,
);

if (schedule !== "off") {
	const phone = await device();
	await phone.order(code, {
		tid: 0,
		name: "autoPlay",
		param: {
			enabled: true,
			rules: [
				schedule.startsWith("every:")
					? {
							...newRule(),
							mode: "every",
							everyMinutes: Number(schedule.slice(6)),
						}
					: { ...newRule(), mode: "clock", everyMinutes: Number(schedule) },
			],
			timeZone: "America/New_York",
		},
		key: commissioner,
	});
	await phone.wake(code);
}
console.log(`On ${schedule}`);
process.exit(0);
