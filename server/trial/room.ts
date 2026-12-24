// node build/trial/room.mjs CODE COPY MINUTES|every:MINUTES|off: a room for a
// made-up league, on the auto play schedule asked for (MINUTES: real-time days,
// each that long). COMMISSIONER is its commissioners' key.

import { readFile } from "node:fs/promises";
import { hashOfKey } from "../commissioner.ts";
import type { HostState } from "../host.ts";
import { asOwner, documents } from "./google.ts";

const [code, copy, schedule] = process.argv.slice(2) as [
	string,
	string,
	string,
];
const path = `rooms/${code}/0-first.gz`;
await asOwner.upload(path, await readFile(copy));

const rule = {
	id: "r1",
	enabled: true,
	days: [],
	times: [],
	start: "00:00",
	end: "23:59",
	amount: "day",
	numDays: 1,
	...(schedule.startsWith("every:")
		? { mode: "every", everyMinutes: Number(schedule.slice(6)) }
		: { mode: "clock", everyMinutes: Number(schedule) }),
};
const host = {
	n: 0,
	copy: { version: 0, path },
	commissioner: hashOfKey(process.env.COMMISSIONER!),
	...(schedule === "off"
		? {}
		: {
				autoPlay: {
					enabled: true,
					rules: [rule],
					timeZone: "America/New_York",
				},
			}),
} as unknown as HostState;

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
await put("/control/host", { json: { stringValue: JSON.stringify(host) } });
await put("/control/v2state", { version: { integerValue: "0" } });
console.log(`A room on ${schedule}`);
