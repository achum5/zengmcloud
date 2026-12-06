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

// A change as it goes up: a record carrying a patch (fieldPaths.ts PatchSet)
// goes as the patch alone. The outbox keeps it whole.
export const wireChange = (change: SyncChange): unknown => {
	if (change.type === "put" && change.patch !== undefined) {
		return {
			store: change.store,
			id: change.id,
			type: "put",
			patch: change.patch,
		};
	}
	return change;
};

const pack = (changes: SyncChange[]) =>
	compressSerialized(
		serializeChangeset({ changes: changes.map(wireChange) }),
		SYNC_FORMAT,
	);

// Packing never does better than this (gzip's ~10x on records, less the
// third base64 gives back), so a change this much bigger than the limit is
// never packed whole just to find out it does not fit.
const BEST_PACKING = 12;

export const firstPart = async (
	changes: SyncChange[],
	limit = PART_LIMIT,
): Promise<PayloadPart> => {
	if (changes.length <= 1) {
		return { serialized: await pack(changes), changes, rest: [] };
	}
	const ordered = [
		...changes.filter((change) => change.store !== "gameAttributes"),
		...changes.filter((change) => change.store === "gameAttributes"),
	];

	// Each record's size unpacked, from the front, as far as is asked.
	const sizes: number[] = [];
	let sized = 0;
	const sizeUpTo = (upTo: number) => {
		while (sizes.length < ordered.length && sized <= upTo) {
			const size = serializeChangeset(
				wireChange(ordered[sizes.length]!),
			).length;
			sizes.push(size);
			sized += size;
		}
	};
	const unpacked = (count: number) =>
		sizes.slice(0, count).reduce((sum, size) => sum + size, 0);
	// How many records from the front come to `budget` unpacked: at least
	// one, never all.
	const countFor = (budget: number) => {
		sizeUpTo(budget);
		let count = 0;
		let used = 0;
		while (count < sizes.length && used + sizes[count]! <= budget) {
			used += sizes[count]!;
			count += 1;
		}
		return Math.max(1, Math.min(count, ordered.length - 1));
	};

	sizeUpTo(limit * BEST_PACKING);
	if (sizes.length === ordered.length && sized <= limit * BEST_PACKING) {
		const whole = await pack(changes);
		if (whole.length <= limit) {
			return { serialized: whole, changes, rest: [] };
		}
	}

	// A first guess at how well the records pack, then as many from the
	// front as that says come to the limit; fewer until they do.
	let count = countFor(limit * (BEST_PACKING / 2));
	let packed = await pack(ordered.slice(0, count));
	if (packed.length <= limit) {
		const more = countFor(((limit * 0.85) / packed.length) * unpacked(count));
		if (more > count) {
			const tried = await pack(ordered.slice(0, more));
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
		packed = await pack(ordered.slice(0, count));
	}
	return {
		serialized: packed,
		changes: ordered.slice(0, count),
		rest: ordered.slice(count),
	};
};

// AND A CHANGE TOO BIG TO EVEN QUEUE WHOLE IS QUEUED AS PIECES.
//
// The queue keeps each change as one saved record, read back for every
// version it goes up as. Apply Team Info pressed again in the same league
// queued 5,842 saved replays as one change: well over a gigabyte read and
// written back for each 2 MB that went up. So a change much bigger than a
// piece is cut once, in its place in the queue, into pieces of about this
// much (unpacked) - each then going up as its versions on its own. Settings
// last, as above.
export const PIECE_RAW = 16_000_000;

// The pieces, or undefined when the change is not worth cutting.
export const queuePieces = (
	changes: SyncChange[],
	pieceRaw = PIECE_RAW,
): SyncChange[][] | undefined => {
	if (changes.length <= 1) {
		return undefined;
	}
	const ordered = [
		...changes.filter((change) => change.store !== "gameAttributes"),
		...changes.filter((change) => change.store === "gameAttributes"),
	];
	const pieces: SyncChange[][] = [];
	let piece: SyncChange[] = [];
	let used = 0;
	let total = 0;
	for (const change of ordered) {
		const size = serializeChangeset(wireChange(change)).length;
		if (piece.length > 0 && used + size > pieceRaw) {
			pieces.push(piece);
			piece = [];
			used = 0;
		}
		piece.push(change);
		used += size;
		total += size;
	}
	pieces.push(piece);
	return total > 2 * pieceRaw && pieces.length > 1 ? pieces : undefined;
};
