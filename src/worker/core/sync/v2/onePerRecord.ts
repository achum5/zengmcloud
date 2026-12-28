import type { SyncChange } from "../changeset.ts";
import { applyPatch } from "../fieldPaths.ts";
import { recordKey } from "./moves.ts";

// A VERSION HOLDS EACH RECORD ONCE.
//
// A device applying a version lays every record in it on its own copy, which is
// the record as it was before the version. So of two changes to one record, the
// second would be laid as if the first had never been. A league's own server
// saves all that is done in a wake at once (a GM's game, then the roster order
// that came in behind it), each written down by itself, and what those did to
// the same player has to be one change.

// `second`, made after `first`, as one change that does what both did.
const both = (first: SyncChange, second: SyncChange): SyncChange => {
	if (second.type === "delete") {
		return second;
	}
	if (second.patch === undefined) {
		// (Its fields are only what the second one changed.)
		const { paths: _paths, ...whole } = second;
		return whole;
	}
	if (first.type === "delete") {
		return second;
	}
	if (first.patch !== undefined) {
		return { ...second, patch: [...first.patch, ...second.patch] };
	}
	// (A patch as it comes has no record with it.)
	const { patch, ...whole } = second;
	return { ...whole, value: whole.value ?? applyPatch(first.value, patch) };
};

// Each where the last change to its record was.
export const onePerRecord = (changes: SyncChange[]): SyncChange[] => {
	const byRecord = new Map<string, SyncChange>();
	for (const change of changes) {
		const k = recordKey(change.store, change.id);
		const first = byRecord.get(k);
		byRecord.delete(k);
		byRecord.set(k, first ? both(first, change) : change);
	}
	return byRecord.size === changes.length ? changes : [...byRecord.values()];
};
