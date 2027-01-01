import { openRowFirst, sumOfPacked } from "../../common/packedRow/packRow.ts";
import {
	LIKE_BYTES,
	likeOf,
	openText,
	packText,
	type Like,
} from "./smallText.ts";

// ROWS FOLDED UP: a row of the cache (Cache.ts) stays the object it is, but
// its big parts (a player's stats and ratings, a game's box score) are held as
// a few bytes until somebody asks for one of them. Reading or setting any of
// them opens them all, and the row is a plain one again. Everything that reads
// rows works as ever: loops over keys, copies, JSON and structured clones ask
// for a part the way any other reader does.
//
// It is for memory: a college league's worker holds some 150 MB, nearly all of
// it players and box scores nobody is looking at, and a phone gives the whole
// tab little more than a gigabyte.

type Folded = { packed: Uint8Array; like: Uint8Array };

// A row that is packed in the database (packedStores.ts) comes from it folded
// too: all of its long lists, wherever they go in it, are opened at once.
type Together = {
	parts: { parent: any; key: string }[];
	open: () => unknown[];
};

// Rows of one kind have the same parts, and pack well after one another.
export type Kind = { readonly parts: readonly string[]; like?: Like };
export const kindOf = (parts: readonly string[]): Kind => ({ parts });

const folded = new WeakMap<object, Folded | Together>();
// When a row was last opened, or handed to somebody who may be working on it.
const usedAt = new WeakMap<object, number>();

export const isFolded = (row: object) => folded.has(row);
export const lastUsed = (row: object) => usedAt.get(row) ?? -Infinity;
export const noteUsed = (row: object) => {
	usedAt.set(row, Date.now());
};

const setPlain = (row: object, part: string, value: unknown) => {
	Object.defineProperty(row, part, {
		value,
		configurable: true,
		enumerable: true,
		writable: true,
	});
};

// (What was looked at last: a game's one team is looked at after the other.)
let looked: { at: Together; values: unknown[] } | undefined;

const valuesOf = (
	row: object,
	held: Folded | Together,
): Record<string, unknown> => {
	if ("packed" in held) {
		return JSON.parse(openText(held.packed, held.like));
	}
	if (looked?.at !== held) {
		looked = { at: held, values: held.open() };
	}
	const values: Record<string, unknown> = {};
	for (const [i, { parent, key }] of held.parts.entries()) {
		if (parent === row) {
			values[key] = looked.values[i];
		}
	}
	return values;
};

// A part to look at and let go of, with the row left folded: for a walk over
// a whole season's rows. It may be a copy, so nothing is to be written to it.
export const glimpse = <T extends object, P extends keyof T & string>(
	row: T,
	part: P,
): T[P] => {
	const held = folded.get(row);
	if (held) {
		const values = valuesOf(row, held);
		if (Object.hasOwn(values, part)) {
			return values[part] as T[P];
		}
	}
	return row[part];
};

const open = (row: object) => {
	const held = folded.get(row);
	if (!held) {
		return;
	}
	if ("packed" in held) {
		const values = valuesOf(row, held);
		folded.delete(row);
		for (const part of Object.keys(values)) {
			setPlain(row, part, values[part]);
		}
		noteUsed(row);
		return;
	}
	const values = held.open();
	if (looked?.at === held) {
		looked = undefined;
	}
	for (const [i, { parent, key }] of held.parts.entries()) {
		folded.delete(parent);
		setPlain(parent, key, values[i]);
		noteUsed(parent);
	}
};

// One pair for each name, whichever the row.
const asked = new Map<string, PropertyDescriptor>();
const askedFor = (part: string) => {
	let descriptor = asked.get(part);
	if (!descriptor) {
		descriptor = {
			configurable: true,
			enumerable: true,
			get(this: any) {
				open(this);
				return this[part];
			},
			set(this: any, value: unknown) {
				open(this);
				setPlain(this, part, value);
			},
		};
		asked.set(part, descriptor);
	}
	return descriptor;
};

// THE BOX SCORES OPENED LAST, as text a hundred times quicker to read than
// their packed rows (a season's: some 8 MB). A page about a season over goes
// through all of its games, and so does the next one. They are found by the
// packed rows themselves, so that one that was changed is never taken for what
// it was.
const MOST_LATELY_BYTES = 10_000_000;
const lately = new Map<number, { packed: Uint8Array; text: Uint8Array }>();
let latelyBytes = 0;
let latelyLike: Like | undefined;
// (A replay is watched by itself.)
const LARGEST_BOX_SCORE = 5000;

const sameBytes = (a: Uint8Array, b: Uint8Array) =>
	a.length === b.length && a.every((byte, i) => byte === b[i]);

const forgetLately = (key: number) => {
	const had = lately.get(key);
	if (had) {
		latelyBytes -= had.packed.length + had.text.length;
		lately.delete(key);
	}
};

const openedLately = (packed: Uint8Array, open: () => unknown[]) => {
	if (packed.length > LARGEST_BOX_SCORE) {
		return open();
	}
	const key = sumOfPacked(packed);
	let had = lately.get(key);
	if (had && sameBytes(had.packed, packed)) {
		// (Now the last one again.)
		lately.delete(key);
		lately.set(key, had);
		return JSON.parse(openText(had.text, latelyLike!.bytes)) as unknown[];
	}
	const values = open();
	if (saidByJson(values)) {
		const text = JSON.stringify(values);
		latelyLike ??= likeOf(text);
		forgetLately(key);
		had = { packed, text: packText(text, latelyLike) };
		lately.set(key, had);
		latelyBytes += packed.length + had.text.length;
		for (const first of lately.keys()) {
			if (latelyBytes <= MOST_LATELY_BYTES) {
				break;
			}
			forgetLately(first);
		}
	}
	return values;
};

// A row as it is packed in the database, its long lists folded.
export const openFolded = (packed: Uint8Array): any => {
	const { row, missing, open } = openRowFirst(packed);
	if (missing.length > 0) {
		const together: Together = {
			parts: missing,
			open: () => openedLately(packed, open),
		};
		for (const { parent, key } of missing) {
			Object.defineProperty(parent, key, askedFor(key));
			folded.set(parent, together);
		}
	}
	return row;
};

// Whether JSON gives back exactly this: not for undefined, NaN, Infinity, -0,
// dates, typed arrays, or a list with names or gaps in it.
const saidByJson = (x: unknown): boolean => {
	switch (typeof x) {
		case "string":
		case "boolean":
			return true;
		case "number":
			return Number.isFinite(x) && !Object.is(x, -0);
		case "object":
			break;
		default:
			return false;
	}
	if (x === null) {
		return true;
	}
	if (Array.isArray(x)) {
		let rows = false;
		for (let i = 0; i < x.length; i++) {
			const value = x[i];
			if (!saidByJson(value)) {
				return false;
			}
			rows ||= typeof value === "object";
		}
		// (Names end up on lists of rows by accident, like ratings with a season
		// of their own. Long lists of numbers aren't gone through for them.)
		return !rows || Object.keys(x).length === x.length;
	}
	if (Object.getPrototypeOf(x) !== Object.prototype) {
		return false;
	}
	for (const key in x) {
		if (!saidByJson((x as any)[key])) {
			return false;
		}
	}
	return !Object.hasOwn(x, "toJSON") && !Object.hasOwn(x, "__proto__");
};

// False (and the row as it was) when there is nothing to fold, or the parts
// wouldn't come back exactly as they are.
export const foldRow = (row: object, kind: Kind): boolean => {
	if (folded.has(row)) {
		return false;
	}
	const values: Record<string, unknown> = {};
	for (const part of kind.parts) {
		const own = Object.getOwnPropertyDescriptor(row, part);
		const value = own?.value;
		// (An empty one is as small as it gets, and is asked for a lot: has he
		// any awards?)
		if (
			typeof value === "object" &&
			value !== null &&
			(Array.isArray(value) ? value.length : Object.keys(value).length) > 0
		) {
			values[part] = value;
		}
	}
	const parts = Object.keys(values);
	if (parts.length === 0 || !saidByJson(values)) {
		return false;
	}
	const text = JSON.stringify(values);
	// (The first ones can be a freshman's, with no season to be like: a much
	// fuller row takes over for the rows after it.)
	if (
		!kind.like ||
		(kind.like.bytes.length < LIKE_BYTES &&
			text.length > 2 * kind.like.bytes.length)
	) {
		kind.like = likeOf(text);
	}
	const like = kind.like.bytes;
	const packed = packText(text, kind.like);
	for (const part of parts) {
		Object.defineProperty(row, part, askedFor(part));
	}
	folded.set(row, { packed, like });
	return true;
};
