import type { SyncChange } from "../changeset.ts";
import {
	compressSerialized,
	serializeChangeset,
	SYNC_FORMAT,
} from "../serialize.ts";

// ONE CHANGE TOO BIG TO GO UP AS ONE VERSION GOES UP AS SEVERAL.
//
// A version's payload is written in a single Firestore request, and a request
// over 18 MiB is refused outright - every time, so the change sat at the head
// of the queue and held the room busy for good. That was League Settings'
// Apply Team Info in a league with seasons of saved replays: every replay is a
// whole record, play-by-play and all. And a version that size is no good to
// the others either: each device reads a version against a few seconds'
// timeout, and a phone would never get through one.
//
// Records are whole, so a change's records can be applied over consecutive
// versions and land exactly as they would have in one. The settings among
// them go up with the last part: a changeset's game attributes are its commit
// point, applied after its records on every device.

// Big enough that a sim day goes up whole, small enough for a phone to read
// in one go.
export const PART_LIMIT = 2_000_000;

export type PayloadPart = {
	// The serialized (compressed) payload of `changes`.
	serialized: string;
	changes: SyncChange[];
	// What is left for the versions after this one (empty: this is all of it).
	rest: SyncChange[];
};

// A change as it goes up: a player carrying a patch (fieldPaths.ts PatchSet)
// goes as the patch alone. The outbox keeps it whole. The other records a sim
// keeps a patch of (changeTracker.ts SIM_BASE_STORES) are few and small, and go
// whole, so each one that goes up puts every copy right again.
export const wireChange = (change: SyncChange): unknown => {
	if (change.type === "put" && change.patch !== undefined) {
		if (change.store !== "players") {
			const { patch: _patch, ...whole } = change;
			return whole;
		}
		return {
			store: change.store,
			id: change.id,
			type: "put",
			patch: change.patch,
		};
	}
	return change;
};

// The same, written out: the text a payload is made of.
export const wireText = (change: SyncChange) =>
	serializeChangeset(wireChange(change));

// A payload from its records' texts (the JSON of `{ changes }`, without
// writing every record out a second time).
const pack = (texts: string[]) =>
	compressSerialized(`{"changes":[${texts.join(",")}]}`, SYNC_FORMAT);

// Packing never does better than this (gzip's ~10x on records, less the
// third base64 gives back), so a change this much bigger than the limit is
// never packed whole just to find out it does not fit.
const BEST_PACKING = 12;

export const settingsLast = (changes: SyncChange[]) => [
	...changes.filter((change) => change.store !== "gameAttributes"),
	...changes.filter((change) => change.store === "gameAttributes"),
];

export const firstPart = async (
	changes: SyncChange[],
	limit = PART_LIMIT,
): Promise<PayloadPart> => {
	if (changes.length <= 1) {
		return {
			serialized: await pack(changes.map(wireText)),
			changes,
			rest: [],
		};
	}
	const ordered = settingsLast(changes);

	// Each record written out, from the front, as far as is asked.
	const texts: string[] = [];
	let sized = 0;
	const sizeUpTo = (upTo: number) => {
		while (texts.length < ordered.length && sized <= upTo) {
			const text = wireText(ordered[texts.length]!);
			texts.push(text);
			sized += text.length;
		}
	};
	const unpacked = (count: number) =>
		texts.slice(0, count).reduce((sum, text) => sum + text.length, 0);
	// How many records from the front come to `budget` unpacked: at least
	// one, never all.
	const countFor = (budget: number) => {
		sizeUpTo(budget);
		let count = 0;
		let used = 0;
		while (count < texts.length && used + texts[count]!.length <= budget) {
			used += texts[count]!.length;
			count += 1;
		}
		return Math.max(1, Math.min(count, ordered.length - 1));
	};

	sizeUpTo(limit * BEST_PACKING);
	if (texts.length === ordered.length && sized <= limit * BEST_PACKING) {
		const whole = await pack(texts);
		if (whole.length <= limit) {
			return { serialized: whole, changes: ordered, rest: [] };
		}
	}

	// A first guess at how well the records pack, then as many from the
	// front as that says come to the limit; fewer until they do.
	let count = countFor(limit * (BEST_PACKING / 2));
	let packed = await pack(texts.slice(0, count));
	if (packed.length <= limit) {
		const more = countFor(((limit * 0.85) / packed.length) * unpacked(count));
		if (more > count) {
			const tried = await pack(texts.slice(0, more));
			if (tried.length <= limit) {
				count = more;
				packed = tried;
			}
		}
	}
	while (packed.length > limit && count > 1) {
		count = Math.max(
			1,
			Math.min(count - 1, Math.floor((count * limit * 0.85) / packed.length)),
		);
		packed = await pack(texts.slice(0, count));
	}
	return {
		serialized: packed,
		changes: ordered.slice(0, count),
		rest: ordered.slice(count),
	};
};

// A BIG CHANGE IS QUEUED AS PIECES, WHAT HAPPENED FIRST.
//
// The queue keeps each change as one saved record, read back to go up and
// written back for what is left of it. Apply Team Info pressed again in the
// same league queued 5,842 saved replays as one change: well over a gigabyte
// read and written back for each 2 MB that went up. And a night with a hundred
// college games is four fifths saved replays (12-22): with the replays among
// the rest, the last of the night's results reached the others behind most of
// them.
//
// So a change is cut once, when it is queued, into pieces that each go up as
// one version: first the results (settings last of them, as above), then the
// keepsakes - what is only ever looked back at, which nothing in the league is
// worked out from. A piece goes up whole, so it is read once, never written
// back, and one whose answer was lost is known when it is seen in the room
// (types.ts ChangesetEntry.sent).

// Unpacked sizes that pack to well under PART_LIMIT: player and game records
// come to about a quarter, play-by-play to about a seventh.
export type PieceLimits = { results: number; keepsakes: number };
export const PIECE_LIMITS: PieceLimits = {
	results: 6_000_000,
	keepsakes: 12_000_000,
};

// (A replay still being shown live is what the others hide its result by -
// changeset.ts noticeLiveResults - so it goes with the result.)
const isKeepsake = (change: SyncChange) =>
	(change.store as string) === "recapReels" ||
	(change.store as string) === "gameStories" ||
	(change.store === "liveGamePlayByPlay" &&
		(change.type === "delete" ||
			(change.value as { liveAt?: number } | undefined)?.liveAt === undefined));

export type QueuePiece = {
	changes: SyncChange[];
	// Its payload's text, record by record.
	texts: string[];
	// Nothing but keepsakes: the results are in the pieces before it.
	keepsakes?: boolean;
};

// The pieces, in the order they go up: one when it is not worth cutting.
export const queuePieces = (
	changes: SyncChange[],
	limits: PieceLimits = PIECE_LIMITS,
): QueuePiece[] => {
	const texts = new Map(changes.map((change) => [change, wireText(change)]));
	const total = [...texts.values()].reduce((sum, text) => sum + text.length, 0);
	if (total <= limits.results) {
		return [{ changes, texts: [...texts.values()] }];
	}
	const pieces: QueuePiece[] = [];
	const cut = (group: SyncChange[], limit: number, keepsakes?: boolean) => {
		let piece: QueuePiece | undefined;
		let used = 0;
		for (const change of group) {
			const text = texts.get(change)!;
			if (!piece || used + text.length > limit) {
				piece = { changes: [], texts: [], keepsakes };
				pieces.push(piece);
				used = 0;
			}
			piece.changes.push(change);
			piece.texts.push(text);
			used += text.length;
		}
	};
	cut(
		settingsLast(changes.filter((change) => !isKeepsake(change))),
		limits.results,
	);
	cut(changes.filter(isKeepsake), limits.keepsakes, true);
	return pieces;
};

// A piece's payload, or undefined when it does not fit in one version after
// all (firstPart then finds what does).
export const packPiece = async (
	piece: QueuePiece,
	limit = PART_LIMIT,
): Promise<string | undefined> => {
	const serialized = await pack(piece.texts);
	return serialized.length <= limit ? serialized : undefined;
};
