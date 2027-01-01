import { base64ToBytes, bytesToBase64 } from "../base64.ts";
import { isWhole, packRow } from "./packRow.ts";

// HOW A PACKED ROW IS KEPT in the league's database: its key and what the
// store's indexes go by, as they are, so that it is found like any other; and
// the whole row, those included, packed. A store can hold packed rows and plain
// ones together.
// (A name nothing else in a league has: a recap reel has a `packed` of its own.)
export type StoredRow = { packedRow: Uint8Array };

export const isStoredPacked = (row: any): row is StoredRow =>
	row?.packedRow instanceof Uint8Array;

// The names at the start of what a store finds its rows by ("won" for
// "won.tid").
export const namesKept = (
	store: Pick<IDBObjectStore, "keyPath" | "indexNames" | "index">,
): string[] => {
	const paths = [
		store.keyPath,
		...Array.from(store.indexNames, (name) => store.index(name).keyPath),
	].flat();
	return Array.from(
		new Set(
			paths.filter((path) => path !== null).map((path) => path.split(".")[0]!),
		),
	);
};

export const packStored = (row: any, names: readonly string[]): any => {
	const packed = packRow(row);
	if (!packed) {
		return row;
	}
	const stored: Record<string, unknown> = {};
	for (const name of names) {
		if (Object.hasOwn(row, name)) {
			stored[name] = row[name];
		}
	}
	stored.packedRow = packed;
	return stored;
};

// In a file or anything else that is text, a packed row's bytes are letters.
export const storedToText = <T extends StoredRow>(row: T) => ({
	...row,
	packedRow: bytesToBase64(row.packedRow),
});

export const storedFromText = (row: any): any => {
	if (typeof row?.packedRow !== "string") {
		return row;
	}
	const packedRow = base64ToBytes(row.packedRow);
	if (!isWhole(packedRow)) {
		throw new Error("A packed game is damaged");
	}
	return { ...row, packedRow };
};
