// node build/trial/commissioner.mjs CODE: a commissioner's device (its key is
// COMMISSIONER) that has the league's server sim, stop, and change auto play,
// and a stranger's that tries to. Says how long each took, by Google's clock.

import "../shims.ts";
import "../../src/worker/index.ts";
import type { OnlineSaves } from "../../src/common/onlineLeague.ts";
import { newRule } from "../../src/common/scheduleTime.ts";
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

const answerTo = async (what: string, id: string) => {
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
const press = async (name: string, key = process.env.COMMISSIONER) =>
	answerTo(
		name,
		await phone.call(
			code,
			{ type: "playMenu", name, param: undefined, tid: 0 },
			key,
		),
	);
const done = async () => {
	const from = Date.now();
	while ((await simming()) !== undefined) {
		await sleep(1000);
	}
	console.log(
		`It ended ${Math.round((Date.now() - from) / 1000)} s later, at version ${await version()}`,
	);
};

await press("day", "somebody else's key");
await press("day");
await press("week");
await done();
await press("month");
await sleep(6000);
await press("stop");
await done();
const autoPlay = async (enabled: boolean) =>
	answerTo(
		`auto play ${enabled ? "on" : "off"}`,
		await phone.order(code, {
			tid: 0,
			name: "autoPlay",
			param: {
				enabled,
				rules: [{ ...newRule(), mode: "every", everyMinutes: 1 }],
				timeZone: "America/New_York",
			},
			key: process.env.COMMISSIONER,
		}),
	);
await autoPlay(true);
await sleep(75_000);
await autoPlay(false);
console.log(`Auto play took it to version ${await version()}`);

const saves = async (): Promise<OnlineSaves> =>
	JSON.parse((await read("control/saves")).json.stringValue);
const rewind = async (what: string, to: string, key?: string) =>
	answerTo(
		what,
		await phone.order(code, { tid: 0, name: "rewind", param: { to }, key }),
	);
const first = (await saves()).saves[0]!;
await rewind("a stranger's rewind", first.id, "somebody else's key");
await rewind("rewind", first.id, process.env.COMMISSIONER);
await rewind(
	"the rewind undone",
	(await saves()).rewinds.at(-1)!.undo,
	process.env.COMMISSIONER,
);
const { saves: kept, rewinds } = await saves();
console.log(
	JSON.stringify({
		saves: kept.map(({ text, kept }) => `${text}${kept ? "" : " (a month)"}`),
		rewinds: rewinds.map(({ by, to }) => `${by}: ${to.text}`),
	}),
);
process.exit(0);
