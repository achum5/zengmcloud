import { afterAll, assert, beforeAll, test } from "vitest";
import { LEAGUE_DATABASE_VERSION, PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { differences, dump, loadLeague } from "../../../test/twoDevices.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { game, phase } from "../index.ts";
import { DEVICE_LOCAL_GAME_ATTRIBUTES } from "./changeset.ts";
import { readAppliedVersion } from "./v2/applyVersion.ts";
import {
	COPY_PIECE_BYTES,
	CopyUnusableError,
	layLeague,
	packLeague,
} from "./leagueCopy.ts";

// A league put on a device that doesn't have it, from its copy: every record
// the same, except what a device keeps for itself, and it plays on.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const THERE = 9971;
const HERE = 9972;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(31);
	(idb as any).league = undefined;
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const from = async function* (pieces: Uint8Array[]) {
	yield* pieces;
};

test("the league laid down from its copy is the league", async () => {
	await createArenaLeague(THERE);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(3, conditions);
	await idb.cache.flush();
	// Things this device keeps for itself.
	const marked = (await idb.league.getAll("players"))[5]!;
	await idb.league.put("players", { ...marked, watch: 1 } as any);
	await idb.league.put("gameAttributes", {
		key: "syncV2ReplayThrough",
		value: 3,
	} as any);

	const pieces = await packLeague(idb.league);
	assert.isAbove(pieces.length, 0);
	for (const piece of pieces) {
		assert.isAtMost(piece.length, COPY_PIECE_BYTES);
	}
	const there = await dump(idb.league);

	await layLeague({
		lid: HERE,
		pieces: from(pieces),
		version: 12,
		room: "a-room",
		userTid: 7,
	});
	const db = await connectLeague(HERE);
	const here = await dump(db);
	db.close();

	const differing = differences(there, here);
	const own = differing.filter((line) => line.startsWith("gameAttributes"));
	for (const line of own) {
		assert.isTrue(DEVICE_LOCAL_GAME_ATTRIBUTES.has(line.split('"')[1]!), line);
	}
	assert.include(own, 'gameAttributes "userTid": differs');
	assert.sameMembers(
		differing.filter((line) => !own.includes(line)),
		[`players ${marked.pid}: differs`, "trade 0: differs"],
	);
	assert.isUndefined(
		(here.get("players")!.get(String(marked.pid)) as any).watch,
	);

	await loadLeague(HERE);
	assert.strictEqual(g.get("userTid"), 7);
	assert.strictEqual(await readAppliedVersion(), 12);
	await game.play(1, conditions);
	assert.isAbove((await idb.league.getAll("games")).length, 0);
}, 600_000);

test("a copy kept since before the game's last update opens as it is now", async () => {
	const pieces = await packLeague(idb.league);
	const now = await dump(idb.league);
	const text = await new Response(
		new Blob(pieces as any)
			.stream()
			.pipeThrough(new DecompressionStream("gzip")),
	).text();
	const [head, ...rows] = text.split("\n");
	const old = JSON.parse(head!);
	old.database -= 1;
	old.layout.db -= 1;
	// (A store that has come since.)
	const store = old.layout.stores.pop().name;
	const at = rows.indexOf(JSON.stringify({ store }));
	const next = rows.findIndex((row, i) => i > at && row.startsWith('{"'));
	const packed = new Uint8Array(
		await new Response(
			new Blob([
				[JSON.stringify(old), ...rows.toSpliced(at, next - at)].join("\n"),
			])
				.stream()
				.pipeThrough(new CompressionStream("gzip")),
		).arrayBuffer(),
	);
	await layLeague({ lid: 9975, pieces: from([packed]), userTid: 7 });
	const db = await connectLeague(9975);
	const then = await dump(db);
	assert.strictEqual(db.version, LEAGUE_DATABASE_VERSION);
	db.close();
	assert.isUndefined(
		then.get("gameAttributes")!.get(JSON.stringify("syncV2Room")),
	);
	assert.deepEqual(
		differences(now, then).filter(
			(line) =>
				!line.startsWith("gameAttributes") &&
				!line.startsWith("trade ") &&
				!line.startsWith(store),
		),
		[],
	);
}, 600_000);

test("a copy cut short, or of another make, is refused", async () => {
	const pieces = await packLeague(idb.league);
	const refused = async (given: Uint8Array[], lid: number) => {
		try {
			await layLeague({
				lid,
				pieces: from(given),
				version: 1,
				room: "a-room",
				userTid: 0,
			});
		} catch (error) {
			return error;
		}
	};
	const last = pieces.at(-1)!;
	const short = [...pieces.slice(0, -1), last.slice(0, last.length >> 1)];
	assert.instanceOf(await refused(short, 9973), Error);

	const text = `${JSON.stringify({ format: 99, database: 1 })}\n`;
	const other = new Uint8Array(
		await new Response(
			new Blob([text]).stream().pipeThrough(new CompressionStream("gzip")),
		).arrayBuffer(),
	);
	assert.instanceOf(await refused([other], 9974), CopyUnusableError);
}, 600_000);
