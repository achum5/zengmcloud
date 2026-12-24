// node build/trial/commissioner.mjs CODE: a commissioner's device (its key is
// COMMISSIONER) that has the league's server sim, stop, and change auto play,
// and a stranger's that tries to. Says how long each took, by Google's clock.

import "../shims.ts";
import "../../src/worker/index.ts";
import type { CommissionerCall } from "../../src/common/leagueServer.ts";
import { newRule } from "../../src/common/scheduleTime.ts";
import {
	compressSerialized,
	serializeChangeset,
} from "../../src/worker/core/sync/serialize.ts";
import { asOwner, device, documents } from "./google.ts";

const [code] = process.argv.slice(2) as [string];
const phone = await device();
const sleep = (ms: number) =>
	new Promise((resolve) => {
		setTimeout(resolve, ms);
	});
const read = async (name: string) =>
	(await asOwner.firestore(`${documents}/leagues/${code}/${name}`)).fields;
const version = async () =>
	Number((await read("control/v2state")).version.integerValue);
const simming = async () =>
	(await read("control/authority")).server.mapValue.fields.simming?.stringValue;

const ask = async (
	what: string,
	name: string,
	param: unknown,
	key = process.env.COMMISSIONER,
) => {
	const id = await phone.order(code, 0, name, param, key);
	void phone.wake(code).catch(() => {});
	for (;;) {
		const { answer, answeredAt, at } = await read(`orders/${id}`);
		const fields = answer.mapValue?.fields;
		if (fields) {
			const ms =
				Date.parse(answeredAt.timestampValue) - Date.parse(at.timestampValue);
			console.log(
				JSON.stringify({
					what,
					ms,
					why: fields.why?.stringValue,
					version: await version(),
					simming: await simming(),
				}),
			);
			return;
		}
		await sleep(300);
	}
};
const call = async (name: string, key?: string) => {
	const call: CommissionerCall = {
		type: "playMenu",
		name,
		param: undefined,
		tid: 0,
	};
	await ask(
		name,
		"call",
		await compressSerialized(serializeChangeset(call as any)),
		key,
	);
};
const done = async () => {
	const from = Date.now();
	while ((await simming()) !== undefined) {
		await sleep(1000);
	}
	console.log(
		`It ended ${Math.round((Date.now() - from) / 1000)} s later, at version ${await version()}`,
	);
};

await call("day", "somebody else's key");
await call("day");
await call("week");
await done();
await call("month");
await sleep(6000);
await call("stop");
await done();
const autoPlay = (enabled: boolean) =>
	ask(`auto play ${enabled ? "on" : "off"}`, "autoPlay", {
		enabled,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 1 }],
		timeZone: "America/New_York",
	});
await autoPlay(true);
await sleep(75_000);
await autoPlay(false);
console.log(`Auto play took it to version ${await version()}`);
process.exit(0);
