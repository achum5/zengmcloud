// Whoever is in a made-up league, each on a device of their own, who got their
// part in it the way people do. (COMMISSIONER is its commissioner's key.)

import {
	decompressSerialized,
	deserializeChangeset,
} from "../../src/worker/core/sync/serialize.ts";
import type { Level, Part } from "../../src/common/leaguePeople.ts";
import { hashOfKey } from "../key.ts";
import { device, documents } from "./google.ts";

export type Device = Awaited<ReturnType<typeof device>>;
export type Somebody = { who: Device; key?: string };

// What the server says to an order: what it gives back, or why not.
export const answerTo = async (
	code: string,
	who: Device,
	id: string,
): Promise<{ value?: any; why?: string }> => {
	void who.wake(code).catch(() => {});
	for (;;) {
		const { answer } = (
			await who.firestore(`${documents}/leagues/${code}/orders/${id}`)
		).fields;
		const fields = answer.mapValue?.fields;
		if (fields) {
			if (fields.ok.booleanValue !== true) {
				return { why: fields.why.stringValue };
			}
			const value = fields.value?.stringValue;
			return {
				value: value && deserializeChangeset(await decompressSerialized(value)),
			};
		}
		await new Promise((resolve) => {
			setTimeout(resolve, 200);
		});
	}
};

export const newKey = () => hashOfKey(crypto.randomUUID());

export const askOf = async (
	code: string,
	{ who, key }: Somebody,
	name: string,
	param: unknown = {},
	isPastRules = false,
) =>
	answerTo(
		code,
		who,
		await who.order(code, { tid: 0, name, param, key }, isPastRules),
	);

// The same, when it has to work.
export const askFor = async (...asked: Parameters<typeof askOf>) => {
	const { value, why } = await askOf(...asked);
	if (why !== undefined) {
		throw new Error(`${asked[2]}: ${why}`);
	}
	return value;
};

export const theCommissioner = async (code: string): Promise<Somebody> => {
	const boss = { who: await device(), key: process.env.COMMISSIONER! };
	await askFor(code, boss, "hello", { name: "Commissioner" });
	return boss;
};

export const passwordFor = async (
	code: string,
	by: Somebody,
	part: { level?: Level; team?: Part["team"]; device?: true },
): Promise<string> => (await askFor(code, by, "makePassword", part)).password;

export const newcomer = async (
	code: string,
	by: Somebody,
	name: string,
	part: Part,
	key = newKey(),
): Promise<Somebody> => {
	const somebody = { who: await device(), key };
	const password = await passwordFor(code, by, part);
	await askFor(code, somebody, "password", { password, name });
	return somebody;
};
