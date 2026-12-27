// JSON serialization that preserves Infinity / -Infinity / NaN. These appear in
// real game records (e.g. an active player's `retiredYear` is Infinity), and a
// plain JSON.stringify would turn them into null and corrupt the data on the
// receiving device. We store changesets as strings in Firestore anyway (to
// dodge its nested-array restrictions), so this is the single choke point.

const INF = "__Infinity__";
const NEG_INF = "__-Infinity__";
const NAN = "__NaN__";

const replacer = (_key: string, value: unknown) => {
	if (typeof value === "number") {
		if (value === Infinity) {
			return INF;
		}
		if (value === -Infinity) {
			return NEG_INF;
		}
		if (Number.isNaN(value)) {
			return NAN;
		}
	}
	return value;
};

// The number a marker stands for, or undefined for any other string.
const markerValue = (value: string): number | undefined => {
	// (All three start "__" - nearly every other string is ruled out by its
	// first character.)
	if (value.charCodeAt(0) !== 95 || value.charCodeAt(1) !== 95) {
		return undefined;
	}
	if (value === INF) {
		return Infinity;
	}
	if (value === NEG_INF) {
		return -Infinity;
	}
	if (value === NAN) {
		return Number.NaN;
	}
	return undefined;
};

// The markers in a parsed value, put back as their numbers in place. Same
// result as JSON.parse's reviver, at a third of the time: the reviver calls
// back for every value in a payload of thousands of records, and was most of
// unpacking a sim day.
const restoreMarkers = (value: any): void => {
	if (Array.isArray(value)) {
		for (let i = 0; i < value.length; i++) {
			const item = value[i];
			if (typeof item === "string") {
				const number = markerValue(item);
				if (number !== undefined) {
					value[i] = number;
				}
			} else if (typeof item === "object" && item !== null) {
				restoreMarkers(item);
			}
		}
		return;
	}
	for (const key of Object.keys(value)) {
		const item = value[key];
		if (typeof item === "string") {
			const number = markerValue(item);
			if (number !== undefined) {
				// (defineProperty: a "__proto__" field is a field here.)
				Object.defineProperty(value, key, {
					value: number,
					writable: true,
					enumerable: true,
					configurable: true,
				});
			}
		} else if (typeof item === "object" && item !== null) {
			restoreMarkers(item);
		}
	}
};

export const serializeChangeset = (changeset: unknown): string =>
	JSON.stringify(changeset, replacer);

export const deserializeChangeset = (serialized: string): any => {
	const parsed = JSON.parse(serialized);
	if (typeof parsed === "string") {
		return markerValue(parsed) ?? parsed;
	}
	if (typeof parsed === "object" && parsed !== null) {
		restoreMarkers(parsed);
	}
	return parsed;
};

// --- Bulk payload compression -------------------------------------------------
//
// A single sim day's changeset is ~6 MB of JSON in a 30-team league: hundreds of
// whole player records, each repeating the same keys, each carrying that
// player's full career arrays. That is why one sim publishes ~20 chunk docs and
// why a device that falls behind has thousands of entries to page through.
//
// gzip typically shrinks that by ~10x. base64 gives a third of it back (+33%),
// but keeps the wire format a plain STRING - so chunk splitting, `payloadPart`,
// the outbox, and the activity page all keep working unchanged. Net is still a
// large reduction in both bytes AND the number of log entries, which is what
// actually makes catch-up fast.
//
// Only bulk (chunked) payloads are compressed. Small single-doc changesets stay
// plain: they save little, and leaving them alone keeps the transport's
// synchronous entry parsing untouched.
const GZIP_PREFIX = "GZ1:";

// WHICH BUILDS CAN READ A PAYLOAD.
//
// A league mate on an older build reads whatever the room sends with the
// code it has, and some of it that code reads wrong: a school's row in the
// teams store is a pro team to a build from before schools moved there (DB
// version 102), and a player sent as his changed fields (fieldPaths.ts
// PatchSet) is no player at all. Nothing used to stop that - sync had no
// build check - so an out-of-date phone could write schools into its league
// as pro teams.
//
// So a version's payload says which format it is in: "GZ<n>:" (gzipped) or
// "PJ<n>:" (plain JSON, where the browser can't gzip). Format 1 is "GZ1:" and
// unmarked JSON, the only formats there were. A build reads the formats up to
// its own SYNC_FORMAT and stops at a newer one (NewerAppNeededError), and the
// sync engine has the page load the new build before anything is applied.
// Builds from before this check read any "GZ<n>:" other than "GZ1:" as plain
// JSON, fail to parse it, and stay put until they update - also without
// applying anything.
//
// Bump SYNC_FORMAT whenever a newer build sends something an older one would
// read wrong.
//   2: players as patches; schools as rows of the pro stores (DB 102).
//   3: the college level's news on BBGM's event types (DB 105), its feats as
//      rows of playerFeats and its Hall of Fame as p.collegeHof (DB 106). A
//      build before those shows college signings and feats as the pros' and
//      loses the College Hall of Fame.
//   4: high schoolers committed to a school when college arrived wait at
//      the college level (DB 108), not as draft prospects. A build before
//      that develops them every preseason and counts them on rosters.
//   5: daily progs - a player's year of progs travels with him
//      (p.dailyProgs) and moves every sim day. A build before that doesn't
//      move it, so a league mate simming on one froze everyone's ratings
//      mid-year and progged them again at preseason.
//   6: a year of daily progs keeps the spread its dice began with
//      (p.dailyProgs.startVariance). A build before that reads a new year's
//      dice at the old spread: wrong ratings mid-year, a wider year's end.
//   7: a season's ratings day by day (p.ratingsLog), written every sim day
//      that moves one. A build before that sims without writing them, so the
//      days it simmed go missing from everyone's ratings table.
//   8: where each of a season's later ratings rows (a long injury's) began in
//      its log (p.ratingsLog rows). A build before that sims without writing
//      it, so those days' injuries show out of place in the ratings table.
//   9: a year of daily progs ends with the regular season
//      (p.dailyProgs.ends). A build before that runs it on to the end of the
//      playoffs, so a league mate simming on one would slow everyone's down.
//  10: games' stories (the gameStories store, DB 110). A build before that has
//      no such store to put them in.
export const SYNC_FORMAT = 10;

const FORMAT_PREFIX = /^(GZ|PJ)(\d+):/;

export class NewerAppNeededError extends Error {
	format: number;
	constructor(format: number) {
		super(
			`This league's data needs a newer version of the app (format ${format})`,
		);
		this.name = "NewerAppNeededError";
		this.format = format;
	}
}

// Safari only got these in 16.4, so every use is feature-checked and falls back
// to plain JSON (the format is self-describing, so a mixed room still works).
const compressionSupported = () =>
	typeof CompressionStream !== "undefined" &&
	typeof DecompressionStream !== "undefined";

// Chunked so a multi-MB payload can't blow the argument limit on spread.
const bytesToBase64 = (bytes: Uint8Array): string => {
	let binary = "";
	const CHUNK = 0x8000;
	for (let i = 0; i < bytes.length; i += CHUNK) {
		binary += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
	}
	return btoa(binary);
};

const base64ToBytes = (base64: string): Uint8Array => {
	// Built in where the browser has it (several times faster).
	const native = Uint8Array as unknown as {
		fromBase64?: (text: string) => Uint8Array;
	};
	if (typeof native.fromBase64 === "function") {
		return native.fromBase64(base64);
	}
	const binary = atob(base64);
	const bytes = new Uint8Array(binary.length);
	for (let i = 0; i < binary.length; i += 1) {
		bytes[i] = binary.charCodeAt(i);
	}
	return bytes;
};

// Compress an already-serialized changeset for shipping as bulk chunks. Returns
// the input unchanged when compression is unavailable or fails, so a publish can
// never be blocked by it - the reader detects the format either way.
//
// `format`: the payload's SYNC_FORMAT (1, the default, for anything that isn't
// a sync version: those keep "GZ1:" and plain JSON).
export const compressSerialized = async (
	serialized: string,
	format = 1,
): Promise<string> => {
	const plain = format > 1 ? `PJ${format}:${serialized}` : serialized;
	if (!compressionSupported()) {
		return plain;
	}
	try {
		const stream = new Blob([serialized])
			.stream()
			.pipeThrough(new CompressionStream("gzip"));
		const buffer = await new Response(stream).arrayBuffer();
		return (
			(format > 1 ? `GZ${format}:` : GZIP_PREFIX) +
			bytesToBase64(new Uint8Array(buffer))
		);
	} catch (error) {
		console.error("Sync payload compression failed; sending plain", error);
		return plain;
	}
};

// Inverse of compressSerialized. A payload without the marker is plain JSON from
// an older client (or one without CompressionStream) and passes straight
// through, so both formats coexist in one room's log forever.
export const decompressSerialized = async (
	payload: string,
): Promise<string> => {
	const marked = FORMAT_PREFIX.exec(payload.slice(0, 12));
	if (!marked) {
		return payload;
	}
	const format = Number(marked[2]);
	if (format > SYNC_FORMAT) {
		throw new NewerAppNeededError(format);
	}
	const body = payload.slice(marked[0].length);
	if (marked[1] === "PJ") {
		return body;
	}
	const stream = new Blob([base64ToBytes(body)])
		.stream()
		.pipeThrough(new DecompressionStream("gzip"));
	return await new Response(stream).text();
};
