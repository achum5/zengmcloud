import { base64ToBytes } from "../base64.ts";
import {
	doneReading,
	PackedRowError,
	startReading,
	startWriting,
	written,
} from "./coder.ts";
import { FIRST_ROWS } from "./firstRows.ts";
import { learned, tellFirst, tellLater, unlearn } from "./values.ts";

// PACKED ROWS: a saved replay or an old box score kept in a thirtieth or a
// tenth of the room, and opened exactly as it was. A replay's 5,000 events and
// a box score's 1,000 numbers mostly say what could be told from the ones
// before (who gets a minute when ten men do, what counts as a two), and are
// written as no more than what couldn't (values.ts, coder.ts).
//
// Its long lists (a box score's players, a replay's events) are at the end:
// the rest can be read without them, so that a walk over a season's games to
// see who won doesn't open the box scores.
//
// Any row of plain data can be packed, whatever is in it or is added later:
// what the packer doesn't expect takes more room, and nothing is ever left out
// or rounded. A row is only called packed once it has been opened again and
// found the same.

// The only one so far. Every format there has been has to be read for good:
// rows are never packed again for a new one.
const FORMAT = 1;
// The format, then a sum of everything after it.
const HEADER_BYTES = 5;

const sumOf = (bytes: Uint8Array): number => {
	let sum = bytes.length;
	for (let i = HEADER_BYTES; i < bytes.length; i++) {
		sum = Math.imul(sum ^ bytes[i]!, 0x01000193);
	}
	return (sum ^ (sum >>> 15)) >>> 0;
};

// Every row is packed as though it came after these few (one of each kind), so
// that the words and columns all of them have needn't be told in each.
let known: (() => void) | undefined;
const recall = () => {
	if (!known) {
		unlearn();
		for (const text of FIRST_ROWS) {
			read(base64ToBytes(text), 0);
		}
		known = learned();
	}
	known();
};

const read = (packed: Uint8Array, from: number) => {
	startReading(packed, from);
	try {
		const { row, later } = tellFirst(undefined);
		const values = tellLater(later);
		for (const [i, { parent, key }] of later.entries()) {
			parent[key] = values[i];
		}
		return row;
	} finally {
		doneReading();
	}
};

// Plain data and nothing else: what a league file could hold, and the few
// values it couldn't (undefined, NaN...). Not dates, typed arrays, or a list
// with gaps or names in it. (Reading everything in it also opens what may be
// folded, foldedRows.ts, before the packer starts.)
const isPlain = (v: unknown): boolean => {
	switch (typeof v) {
		case "string":
		case "number":
		case "boolean":
		case "undefined":
			return true;
		case "object":
			break;
		default:
			return false;
	}
	if (v === null) {
		return true;
	}
	if (Array.isArray(v)) {
		for (const x of v) {
			if (!isPlain(x)) {
				return false;
			}
		}
		return Object.keys(v).length === v.length;
	}
	const prototype = Object.getPrototypeOf(v);
	if (prototype !== Object.prototype && prototype !== null) {
		return false;
	}
	for (const key of Object.keys(v)) {
		if (key === "__proto__" || !isPlain((v as any)[key])) {
			return false;
		}
	}
	return true;
};

const isSame = (a: any, b: any): boolean => {
	if (typeof a !== "object" || a === null) {
		return Object.is(a, b);
	}
	if (typeof b !== "object" || b === null) {
		return false;
	}
	if (Array.isArray(a)) {
		if (!Array.isArray(b) || a.length !== b.length) {
			return false;
		}
		for (let i = 0; i < a.length; i++) {
			if (!isSame(a[i], b[i])) {
				return false;
			}
		}
		return true;
	}
	if (Array.isArray(b)) {
		return false;
	}
	const keys = Object.keys(a);
	const keysB = Object.keys(b);
	if (keys.length !== keysB.length) {
		return false;
	}
	for (let i = 0; i < keys.length; i++) {
		const key = keys[i]!;
		// (In the same order too.)
		if (key !== keysB[i] || !isSame(a[key], b[key])) {
			return false;
		}
	}
	return true;
};

// The row packed, or nothing if it can't be: it is then kept as it is.
export const packRow = (row: object): Uint8Array<ArrayBuffer> | undefined => {
	try {
		if (!isPlain(row)) {
			return undefined;
		}
		recall();
		startWriting();
		tellLater(tellFirst(row).later);
		const packed = written(HEADER_BYTES);
		packed[0] = FORMAT;
		new DataView(packed.buffer).setUint32(1, sumOf(packed));
		return isSame(row, openRow(packed)) ? packed : undefined;
	} catch (error) {
		console.error("A row couldn't be packed", error);
		return undefined;
	}
};

// The sum written in it.
export const sumOfPacked = (packed: Uint8Array): number =>
	new DataView(packed.buffer, packed.byteOffset).getUint32(1);

const check = (packed: Uint8Array) => {
	if (packed[0] !== FORMAT) {
		throw new PackedRowError(`of a format this game doesn't know`);
	}
	if (sumOfPacked(packed) !== sumOf(packed)) {
		throw new PackedRowError("damaged");
	}
};

// Whether it is a packed row, and whole.
export const isWhole = (packed: Uint8Array): boolean => {
	try {
		check(packed);
		return true;
	} catch {
		return false;
	}
};

export const openRow = (packed: Uint8Array): any => {
	check(packed);
	recall();
	return read(packed, HEADER_BYTES);
};

// The row without its long lists, and where those go: `open` reads them, in
// the same order.
export const openRowFirst = (
	packed: Uint8Array,
): {
	row: any;
	missing: { parent: any; key: string }[];
	open: () => unknown[];
} => {
	check(packed);
	recall();
	startReading(packed, HEADER_BYTES);
	try {
		const { row, later } = tellFirst(undefined);
		return {
			row,
			missing: later.map(({ parent, key }) => ({ parent, key })),
			open: () => {
				recall();
				startReading(packed, HEADER_BYTES);
				try {
					return tellLater(tellFirst(undefined).later);
				} finally {
					doneReading();
				}
			},
		};
	} finally {
		doneReading();
	}
};
