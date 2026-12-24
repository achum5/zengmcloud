// node build/trial/door.mjs CODE COPY NAME: a made-up league's copy where its
// link finds it (src/worker/core/sync/roomDoor.ts), as a device in the league
// would put it there.

import "../shims.ts";
import "../../src/worker/index.ts";
import { readFile } from "node:fs/promises";
import { LEAGUE_DATABASE_VERSION } from "../../src/common/constants.ts";
import { SERVER_ID, SERVER_LID } from "../../src/common/leagueServer.ts";
import {
	COPY_FORMAT,
	packLeague,
} from "../../src/worker/core/sync/leagueCopy.ts";
import { leagueAbout } from "../../src/worker/core/sync/roomKeeper.ts";
import { idb } from "../../src/worker/db/index.ts";
import { openCopy, takeOverHooks } from "../league.ts";
import { asOwner, documents } from "./google.ts";

const [code, copy, name] = process.argv.slice(2) as [string, string, string];
takeOverHooks();
const version = await openCopy(await readFile(copy));
await idb.meta.put("leagues", {
	...(await idb.meta.get("leagues", SERVER_LID))!,
	name,
});

const put = (id: string, fields: object) =>
	asOwner.firestore(`${documents}/leagues/${code}/control/${id}`, {
		method: "PATCH",
		body: { fields: { holderId: { stringValue: SERVER_ID }, ...fields } },
	});
const pieces = await packLeague(idb.league);
for (const [i, piece] of pieces.entries()) {
	await put(`copy_first_${i}`, {
		data: { bytesValue: Buffer.from(piece).toString("base64") },
	});
}
await put("about", {
	json: { stringValue: JSON.stringify(await leagueAbout()) },
});
const bytes = pieces.reduce((sum, { length }) => sum + length, 0);
const numbers = {
	pieces: pieces.length,
	bytes,
	version,
	since: version + 1,
	format: COPY_FORMAT,
	database: LEAGUE_DATABASE_VERSION,
	at: Date.now(),
};
await put("copy", {
	generation: { stringValue: "first" },
	...Object.fromEntries(
		Object.entries(numbers).map(([key, value]) => [
			key,
			{ integerValue: String(value) },
		]),
	),
});
console.log(
	`Its copy: ${pieces.length} pieces, ${Math.round(bytes / 1000)} kB`,
);
process.exit(0);
