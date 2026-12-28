import { mergeWallets } from "../../../common/sportsbookWallets.ts";
import { deepEqual } from "./fieldPaths.ts";

// TWO DEVICES CHANGED THE SAME RECORD, both from `base`: one is the room's
// already (`room`), the other is about to go up on top of it (`mine`). What both
// did is in what goes up.
//
// Field by field that is simple: what this device changed is its own, the rest
// is the room's. But a list's items were fields as well, by their place in it,
// and two that each added one at the end both filled the same place: of two
// coaches who went after the same recruit in the same second only one was
// recruiting him, and of two GMs who each picked a school only one had it. And a
// list that had got shorter went up whole, without what the other had added. So
// lists are gone through by what is in them.
//
// Only at the device that goes second, which has all three: what it sends is
// made against the room's copy again.

type Row = Record<string, unknown>;

// What a list's items are told apart by, where every one of them has it.
const IDS = ["pid", "sid", "gid", "dpid", "eid", "betID", "id"];

// Two items that say the same thing, written by both.
const SAME = ["season", "playoffs", "tid", "type", "week", "sid"];

// A field that is only right as a whole.
const WHOLES: Record<
	string,
	((base: any, mine: any, room: any) => unknown) | undefined
> = {
	"teams.sportsbook": mergeWallets,
};

const isRow = (x: unknown): x is Row =>
	typeof x === "object" && x !== null && !Array.isArray(x);
const isValue = (x: unknown) =>
	typeof x === "number" || typeof x === "string" || typeof x === "boolean";

// How to tell the items of these lists apart, if there is a way that goes for
// all of them.
const keyFor = (lists: unknown[][]): ((item: any) => unknown) | undefined => {
	const tellsApart = (key: (item: any) => unknown) =>
		lists.every((list) => new Set(list.map(key)).size === list.length);
	if (lists.every((list) => list.every(isRow))) {
		const id = IDS.find(
			(name) =>
				lists.every((list) => list.every((item: any) => isValue(item[name]))) &&
				tellsApart((item) => item[name]),
		);
		return id === undefined ? undefined : (item) => item[id];
	}
	// (Plain values of one length are places: a score, a setting per round.)
	const lengths = new Set(lists.map((list) => list.length));
	const itself = (item: unknown) => item;
	if (
		lengths.size > 1 &&
		lists.every((list) => list.every(isValue)) &&
		tellsApart(itself)
	) {
		return itself;
	}
};

const mergeKeyed = (
	key: (item: any) => unknown,
	base: unknown[],
	mine: unknown[],
	room: unknown[],
): unknown[] | undefined => {
	const inBase = new Map(base.map((item) => [key(item), item]));
	const inMine = new Map(mine.map((item) => [key(item), item]));
	// Put in another order here: that is about the whole list.
	const order = (list: unknown[], other: Map<unknown, unknown>) =>
		list.map(key).filter((k) => inBase.has(k) && other.has(k));
	if (!deepEqual(order(mine, inBase), order(base, inMine))) {
		return undefined;
	}
	const out = room.flatMap((item) => {
		const k = key(item);
		if (inMine.has(k)) {
			return [merge(inBase.get(k), inMine.get(k), item)];
		}
		return inBase.has(k) ? [] : [item];
	});
	const there = new Set(out.map(key));
	const lastOld = mine.findLastIndex((item) => inBase.has(key(item)));
	for (const [i, item] of mine.entries()) {
		const k = key(item);
		if (inBase.has(k) || there.has(k)) {
			continue;
		}
		// At the end if it was added there, else after the one it came after.
		const before = i === 0 ? undefined : key(mine[i - 1]);
		const at = out.findIndex((other) => key(other) === before);
		if (i > lastOld) {
			out.push(item);
		} else {
			out.splice(at + 1, 0, item);
		}
		there.add(k);
	}
	return out;
};

const mergeLists = (
	base: unknown[],
	mine: unknown[],
	room: unknown[],
): unknown[] => {
	const key = keyFor([base, mine, room]);
	const keyed = key && mergeKeyed(key, base, mine, room);
	if (keyed) {
		return keyed;
	}
	if (mine.length < base.length || room.length < base.length) {
		return mine;
	}
	// By place, and what each added after that.
	const added = room.slice(base.length);
	const mineToo = mine.slice(base.length);
	for (const [i, item] of added.entries()) {
		const same = mineToo.findIndex(
			(other) =>
				deepEqual(item, other) ||
				(isRow(item) &&
					isRow(other) &&
					SAME.every((name) => item[name] === other[name])),
		);
		if (same !== -1) {
			added[i] = mineToo[same];
			mineToo.splice(same, 1);
		}
	}
	return [
		...base.map((item, i) => merge(item, mine[i], room[i])),
		...added,
		...mineToo,
	];
};

// A new object in both, by somebody's or something's number: { [sid]: … }.
const byNumber = (x: Row) => Object.keys(x).every((k) => /^\d+$/.test(k));

const merge = (
	base: unknown,
	mine: unknown,
	room: unknown,
	path?: string,
): unknown => {
	if (deepEqual(mine, base)) {
		return room;
	}
	if (deepEqual(room, base) || deepEqual(room, mine)) {
		return mine;
	}
	const whole = path === undefined ? undefined : WHOLES[path];
	if (whole && isRow(mine) && isRow(room)) {
		return whole(base, mine, room);
	}
	if (Array.isArray(mine) && Array.isArray(room)) {
		if (Array.isArray(base) || base === undefined) {
			return mergeLists(base ?? [], mine, room);
		}
		return mine;
	}
	if (!isRow(mine) || !isRow(room)) {
		return mine;
	}
	let had = base;
	if (!isRow(had)) {
		if (had !== undefined || !byNumber(mine) || !byNumber(room)) {
			return mine;
		}
		had = {};
	}
	const out: Row = {};
	for (const k of new Set([...Object.keys(room), ...Object.keys(mine)])) {
		const value = merge(
			(had as Row)[k],
			mine[k],
			room[k],
			path !== undefined && !path.includes(".") ? `${path}.${k}` : undefined,
		);
		if (value !== undefined) {
			out[k] = value;
		}
	}
	return out;
};

// (A copy: none of it is any of the three's.)
export const mergeRows = <T>(
	store: string,
	base: unknown,
	mine: T,
	room: unknown,
): T => structuredClone(merge(base, mine, room, store)) as T;
