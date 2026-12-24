// node build/trial/check.mjs CODE COPY: the league as a device has it that was
// there from the start (the first copy and every version since) beside the
// server's own newest copy, record by record. And whether each signing and
// release that got a yes is in it exactly once.

import "../shims.ts";
import "../../src/worker/index.ts";
import { readFile } from "node:fs/promises";
import type { ServerCall } from "../../src/common/leagueServer.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../../src/worker/core/sync/serialize.ts";
import { idb } from "../../src/worker/db/index.ts";
import { g } from "../../src/worker/util/index.ts";
import { GoogleRoom } from "../google.ts";
import {
	applyVersion,
	openCopy,
	sharedRows,
	takeOverHooks,
} from "../league.ts";
import { asOwner, documents, google } from "./google.ts";

const [code, first] = process.argv.slice(2) as [string, string];
takeOverHooks();
const room = new GoogleRoom(google, code);
const { version, host, orders } = await room.read();

// (What had happened by the first copy isn't the room's.)
let before = new Set<number>();
const open = async (packed: Uint8Array) => {
	let at = await openCopy(packed);
	before = new Set((await idb.league.getAll("events")).map(({ eid }) => eid));
	while (at < version) {
		at += 1;
		const { action, serialized } = (await room.fetchVersion(at))!;
		await applyVersion(at, action, serialized);
	}
	return sharedRows();
};

const theirs = await open(await room.fetchCopy(host.copy.path));
const ours = await open(await readFile(first));
const differ = [...new Set([...ours.keys(), ...theirs.keys()])].filter(
	(key) => ours.get(key) !== theirs.get(key),
);

const count = (keys: string[]) => {
	const times = new Map<string, number>();
	for (const key of keys) {
		times.set(key, (times.get(key) ?? 0) + 1);
	}
	return times;
};
const found: any[] = await asOwner.firestore(
	`${documents}/leagues/${code}:runQuery`,
	{ body: { structuredQuery: { from: [{ collectionId: "orders" }] } } },
);
const signedAndReleased = await Promise.all(
	found.map(async ({ document }) => {
		const { answer, name, param } = document?.fields ?? {};
		if (
			name?.stringValue !== "call" ||
			!answer.mapValue?.fields.ok.booleanValue
		) {
			return [];
		}
		const call = deserializeChangeset(
			await decompressSerialized(JSON.parse(param.stringValue)),
		) as unknown as ServerCall;
		const type = {
			acceptContractNegotiation: "freeAgent",
			releasePlayer: "release",
		}[call.name];
		if (!type) {
			return [];
		}
		const { pid, pids = [pid] } = call.param as any;
		return pids.map((one: number) => `${type} ${one} ${call.tid}`) as string[];
	}),
);
const asked = count(signedAndReleased.flat());
const happened = count(
	(await idb.league.getAll("events")).flatMap((event) =>
		!before.has(event.eid) &&
		(event.type === "freeAgent" || event.type === "release")
			? [`${event.type} ${event.pids![0]} ${event.tids![0]}`]
			: [],
	),
);
// (A team nobody has is the computer's, which signs whom it likes.)
const notOnce = [...asked.keys()].filter(
	(key) => asked.get(key) !== happened.get(key),
);

const games = (await idb.league.getAll("games")).filter(
	(game) => game.season === g.get("season"),
);
console.log(
	JSON.stringify({
		version,
		copyAt: host.copy.version,
		records: ours.size,
		differ: differ.length,
		some: differ.slice(0, 5),
		signingsAndReleases: [...asked.values()].reduce((a, b) => a + b, 0),
		notOnce,
		waiting: orders.length,
		day: Math.max(0, ...games.map((game) => game.day ?? 0)),
		games: games.length,
	}),
);
process.exit(differ.length + notOnce.length > 0 ? 1 : 0);
