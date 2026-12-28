// WHAT AN EDIT CHANGED, FIELD BY FIELD.
//
// A changeset carries whole records, and whole records lose a race: a league
// mate's trade queued while the room simmed went out after the sim and its
// player and team-season rows - captured before the sim - landed over the
// days of stats, injuries and wins the sim had just written. Its whole
// records said "everything about this player is as I last saw it", when all
// the trade meant was "he plays for this team now".
//
// So an ordinary edit (not a timeline advance) also carries the paths it
// changed, worked out against the record as the edit first read it
// (changeTracker's bases). A device applying it sets only those paths on its
// own copy; a device holding its own edit to the same record layers that
// back on top. Whole-record behavior is the fallback whenever the paths can't
// be trusted: no base, too many paths, a structure that doesn't line up.

export type FieldPath = (string | number)[];

// Deeper than this, a change is taken whole from its ancestor at this depth:
// ["stats", 12, "pts"] is a path; a nested array inside it is set whole.
const MAX_DEPTH = 3;
// More paths than this and the edit is shipped as a whole record, as before.
const MAX_PATHS = 200;

const isObject = (x: unknown): x is Record<string | number, unknown> =>
	typeof x === "object" && x !== null;

export const deepEqual = (a: unknown, b: unknown): boolean => {
	if (a === b) {
		return true;
	}
	if (typeof a === "number" && typeof b === "number") {
		return Number.isNaN(a) && Number.isNaN(b);
	}
	if (!isObject(a) || !isObject(b)) {
		return false;
	}
	if (Array.isArray(a) !== Array.isArray(b)) {
		return false;
	}
	if (Array.isArray(a)) {
		const bArray = b as unknown as unknown[];
		if (a.length !== bArray.length) {
			return false;
		}
		for (let i = 0; i < a.length; i++) {
			if (!deepEqual(a[i], bArray[i])) {
				return false;
			}
		}
		return true;
	}
	const aKeys = Object.keys(a).filter((k) => a[k] !== undefined);
	const bKeys = Object.keys(b).filter((k) => b[k] !== undefined);
	if (aKeys.length !== bKeys.length) {
		return false;
	}
	for (const k of aKeys) {
		if (!deepEqual(a[k], b[k])) {
			return false;
		}
	}
	return true;
};

// The paths at which `value` differs from `base`, or undefined when the
// record should travel whole (the whole record changed, or too many paths).
export const diffPaths = (
	base: unknown,
	value: unknown,
): FieldPath[] | undefined => {
	const out: FieldPath[] = [];
	const walk = (b: unknown, v: unknown, prefix: FieldPath) => {
		if (out.length > MAX_PATHS || deepEqual(b, v)) {
			return;
		}
		if (
			prefix.length >= MAX_DEPTH ||
			!isObject(b) ||
			!isObject(v) ||
			Array.isArray(b) !== Array.isArray(v)
		) {
			out.push(prefix);
			return;
		}
		if (Array.isArray(v)) {
			const bArray = b as unknown as unknown[];
			// Shrunk: the array as a whole (an index path can't say "gone").
			if (v.length < bArray.length) {
				out.push(prefix);
				return;
			}
			for (let i = 0; i < bArray.length; i++) {
				walk(bArray[i], v[i], [...prefix, i]);
			}
			for (let i = bArray.length; i < v.length; i++) {
				out.push([...prefix, i]);
			}
			return;
		}
		const keys = new Set([...Object.keys(b), ...Object.keys(v)]);
		for (const k of keys) {
			walk(b[k], v[k], [...prefix, k]);
		}
	};
	walk(base, value, []);
	if (out.length > MAX_PATHS || out.some((path) => path.length === 0)) {
		return undefined;
	}
	return out;
};

// (A number or a string is its own copy: most of what a patch sets, and
// structuredClone on each was most of applying one.)
const clone = <T>(x: T): T =>
	typeof x !== "object" || x === null ? x : (structuredClone(x) as T);

// `target` with each path set to `source`'s value there (removed where
// `source` has none). A path that doesn't line up with `target` (a parent
// missing or of another shape, an index past the end) takes the whole
// top-level field from `source` instead. Returns a new object; neither input
// is changed.
export const applyPaths = <T>(
	target: T,
	source: T,
	paths: readonly FieldPath[],
): T => {
	if (!isObject(target) || !isObject(source)) {
		return clone(source);
	}
	const out = structuredClone(target) as Record<string | number, any>;
	const src = source as Record<string | number, any>;
	for (const path of paths) {
		if (path.length === 0) {
			return clone(source);
		}
		const top = path[0]!;
		let t: any = out;
		let s: any = src;
		let fits = true;
		for (let i = 0; i < path.length - 1; i++) {
			const k = path[i]!;
			s = isObject(s) ? s[k] : undefined;
			const next = t[k];
			if (
				!isObject(next) ||
				!isObject(s) ||
				Array.isArray(next) !== Array.isArray(s)
			) {
				fits = false;
				break;
			}
			t = next;
		}
		const last = path.at(-1)!;
		if (fits && Array.isArray(t) && typeof last === "number") {
			// Past the end would leave a hole.
			fits = last <= t.length;
		}
		if (!fits) {
			if (Object.hasOwn(src, top)) {
				out[top] = clone(src[top]);
			} else {
				delete out[top];
			}
			continue;
		}
		if (isObject(s) && Object.hasOwn(s, last)) {
			t[last] = clone(s[last]);
		} else if (Array.isArray(t)) {
			// (An index the source lacks: the source array is shorter, which
			// diffPaths ships as the whole array - not reached in practice.)
			t[last as number] = undefined;
		} else {
			delete t[last];
		}
	}
	return out as T;
};

// WHAT A SIM CHANGED IN A RECORD, AS THE WIRE CARRIES IT.
//
// A sim day rewrites hundreds of player records (thousands with the college
// level on), and a whole player is his whole career: every season's stats and
// ratings, every contract. The day changed one stats row and a few fields. So
// a record the sim read before it wrote travels as its changed fields and
// their new values - a patch - and each device applying the version sets them
// on its own copy, which (versions apply in order, each exactly once) is the
// record the sim started from. Same record on every device, a fraction of the
// bytes. The record stays whole everywhere else: in the outbox, in every store,
// on every device once applied.
//
// [path, value] sets the value there; [path] removes it.
export type PatchSet = [FieldPath, unknown] | [FieldPath];

export const valueAt = (record: unknown, path: FieldPath): unknown => {
	let v: unknown = record;
	for (const k of path) {
		if (!isObject(v)) {
			return undefined;
		}
		v = (v as Record<string | number, unknown>)[k];
	}
	return v;
};

// `value` as changes to `base`, or undefined when it should travel whole.
export const patchOf = (
	base: unknown,
	value: unknown,
): PatchSet[] | undefined => {
	const paths = diffPaths(base, value);
	if (paths === undefined) {
		return undefined;
	}
	return paths.map((path) => {
		const v = valueAt(value, path);
		return v === undefined ? [path] : [path, clone(v)];
	});
};

// What takes the record with `patch` on it back to `base`, which the patch was
// made from: the same fields, as they were. An array the patch made longer goes
// back whole (no path says "gone" of an item).
export const undoOf = (base: unknown, patch: PatchSet[]): PatchSet[] => {
	const out = new Map<string, PatchSet>();
	for (const [path] of patch) {
		const last = path.at(-1);
		const parent = path.slice(0, -1);
		const list = typeof last === "number" ? valueAt(base, parent) : undefined;
		const back =
			Array.isArray(list) && typeof last === "number" && last >= list.length
				? parent
				: path;
		const v = valueAt(base, back);
		out.set(JSON.stringify(back), v === undefined ? [back] : [back, clone(v)]);
	}
	// (An array that goes back whole last, over any of its items.)
	return [...out.values()].sort((a, b) => b[0].length - a[0].length);
};

export class PatchMismatchError extends Error {}

export type LayPatch = { loose?: boolean; whatFits?: boolean };

// A copy of one level of a record: an array's items or an object's fields,
// the values themselves shared.
const copyLevel = (x: Record<string | number, any>) => {
	if (Array.isArray(x)) {
		return x.slice();
	}
	const proto = Object.getPrototypeOf(x);
	return proto === Object.prototype || proto === null
		? { ...x }
		: structuredClone(x);
};

// `target` (this device's copy) with the patch set on it. Throws when the
// patch doesn't line up with it - this device's copy isn't the record the sim
// started from, which a version applied in order can't produce. Returns a new
// object; `target` is unchanged.
//
// Only what the patch goes through is copied: the record, then each array or
// object on the way down to a set field. The rest of the new record is
// `target`'s own, shared, as it is the same value. A day's patch sets a stats
// row and a few fields of a player whose whole career is the rest, and
// copying all of it, player after player, was a fifth of a league mate's
// catch-up.
//
// `loose` lays a patch that doesn't line up anyway: a missing or mistyped
// level on the way down is made (an array where the next step is an index),
// and an index past the end is set there. Only for a walk that goes on
// through the room's head (see REPLAY_THROUGH_KEY in v2/applyVersion.ts):
// each later version sets its own fields in turn, so every field the walk
// touches ends as the room has it, whatever shape this copy was in.
//
// `whatFits` leaves out what doesn't line up, and lays the rest: for a version
// this copy will never line up with (the engine's mendMisfit). A field of
// something this copy doesn't have says nothing on its own: a contract demand
// with an expiration and no amount is worse than none.
export const applyPatch = <T>(
	target: T,
	sets: readonly PatchSet[],
	{ loose = false, whatFits = false }: LayPatch = {},
): T => {
	if (!isObject(target)) {
		throw new PatchMismatchError("no record to patch");
	}
	const out = copyLevel(target);
	// The levels copied so far (each copied once, however many sets go
	// through it).
	const copied = new Set<object>([out]);
	sets: for (const set of sets) {
		const path = set[0];
		if (path.length === 0) {
			throw new PatchMismatchError("empty path");
		}
		let t: any = out;
		for (let i = 0; i < path.length - 1; i++) {
			let next = t[path[i]!];
			const misfit =
				!isObject(next) ||
				(Array.isArray(next) && typeof path[i + 1] !== "number");
			if (misfit) {
				if (whatFits) {
					continue sets;
				}
				if (!loose) {
					throw new PatchMismatchError(`no ${path.slice(0, i + 1).join(".")}`);
				}
				next = typeof path[i + 1] === "number" ? [] : {};
				copied.add(next);
				t[path[i]!] = next;
			}
			if (!copied.has(next)) {
				next = copyLevel(next);
				copied.add(next);
				t[path[i]!] = next;
			}
			t = next;
		}
		const last = path.at(-1)!;
		if (Array.isArray(t)) {
			if (typeof last !== "number" || (last > t.length && !loose)) {
				if (whatFits) {
					continue;
				}
				throw new PatchMismatchError(`past the end at ${path.join(".")}`);
			}
		}
		if (set.length === 2) {
			t[last] = clone(set[1]);
		} else if (Array.isArray(t)) {
			t[last as number] = undefined;
		} else {
			delete t[last];
		}
	}
	return out as T;
};
