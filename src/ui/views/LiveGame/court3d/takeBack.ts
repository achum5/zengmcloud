// TAKING IT BACK.
//
// The director stages a trip by adding up what happens in it, and only knows
// how long it came out once it is staged. To have it happen when the sim's
// clock says it did, he stages it, looks, and - if it came out long or short
// - takes it back and stages it again another way (see Director.onTime).
//
// A mark remembers everything of his that staging can change, as it stands:
// every object he can reach, each with a copy of what it holds. Taking it
// back puts each object's own contents back - the same objects, so whatever
// else points at them still does - and whatever was made since is dropped
// with the lists that held it.
//
// What he staged long ago is over and done with: a long list in order of
// time (a man's runs, the ball's path) is only watched back to `since`, and
// what is before that is taken as it is. (fingerprintOf says whether that
// holds: see takeBack.test.ts.)

// A list longer than this is watched from its tail only ...
const LONG = 48;
// ... back to this many in a row all over before `since`.
const OVER = 16;

// When something on the timeline is over, as near as its fields say.
const whenOf = (el: unknown): number | undefined => {
	if (Array.isArray(el)) {
		const a = el[0];
		const b = el[1];
		return typeof a !== "number"
			? undefined
			: typeof b === "number"
				? Math.max(a, b)
				: a;
	}
	if (el !== null && typeof el === "object") {
		const o = el as Record<string, unknown>;
		for (const k of ["t1", "end", "until", "t", "t0"]) {
			const v = o[k];
			if (typeof v === "number") {
				return v;
			}
		}
	}
	return undefined;
};

// From where in a long list it is watched: past the last run of OVER in a
// row that were all over before `since`.
const tailFrom = (list: readonly unknown[], since: number): number => {
	if (list.length <= LONG) {
		return 0;
	}
	let over = 0;
	for (let k = list.length - 1; k >= 0; k--) {
		const w = whenOf(list[k]);
		if (w === undefined) {
			// (Nothing to say when: watched whole.)
			return 0;
		}
		if (w < since) {
			over += 1;
			if (over >= OVER) {
				return k + OVER;
			}
		} else {
			over = 0;
		}
	}
	return 0;
};

const isPlain = (v: object): boolean => {
	const p = Object.getPrototypeOf(v);
	return p === Object.prototype || p === null;
};

// What a mark keeps of each thing it watches (see markOf): a list from
// where it is watched on, a map's or a set's entries in order, a block of
// numbers, or an object's own fields.
const LIST = 0;
const MAP = 1;
const SET = 2;
const NUMBERS = 3;
const FIELDS = 4;

// PUT BACK ONLY WHAT CHANGED. A line is staged some ten ways before one is
// kept (see Director.onTime), and each time the mark is gone through
// again: thousands of things a man has staged over the last few minutes,
// nearly all as they were. Each is looked at first and put back only if it
// is not as it stood - the very same contents either way (the same fields,
// the same order, -0 not 0: see sameAs) - not taken apart and put together
// again every time: by the fourth quarter, a part's staging spent two
// seconds doing that.
const sameAs = Object.is;
// (And what was only added on at the end, most of what is not as it stood,
// is taken off the end - all that was there not put in afresh.)
const putList = (v: unknown[], copy: unknown[], from: number): void => {
	const n = from + copy.length;
	if (v.length >= n) {
		let same = true;
		for (let j = 0; j < copy.length; j++) {
			// (A hole is not the same as an undefined put in its place.)
			if (!sameAs(v[from + j], copy[j]) || !(from + j in v)) {
				same = false;
				break;
			}
		}
		if (same) {
			if (v.length !== n) {
				v.length = n;
			}
			return;
		}
	}
	v.length = from;
	for (const x of copy) {
		v.push(x);
	}
};
// (A map's entries kept as its keys, then what each holds.)
const putMap = (v: Map<unknown, unknown>, copy: unknown[]) => {
	const n = copy.length / 2;
	if (v.size >= n) {
		let j = 0;
		let same = true;
		for (const [k, x] of v) {
			if (j < n) {
				if (!sameAs(k, copy[j]) || !sameAs(x, copy[n + j])) {
					same = false;
					break;
				}
				j++;
			} else {
				v.delete(k);
			}
		}
		if (same) {
			return;
		}
	}
	v.clear();
	for (let j = 0; j < n; j++) {
		v.set(copy[j], copy[n + j]);
	}
};
const putSet = (v: Set<unknown>, copy: unknown[]) => {
	if (v.size >= copy.length) {
		let j = 0;
		let same = true;
		for (const x of v) {
			if (j < copy.length) {
				if (!sameAs(x, copy[j])) {
					same = false;
					break;
				}
				j++;
			} else {
				v.delete(x);
			}
		}
		if (same) {
			return;
		}
	}
	v.clear();
	for (const x of copy) {
		v.add(x);
	}
};
// (How many fields of its own it has - as Object.keys's length, no list
// made for it: asked of every thing put back, each take-back.)
const ownCount = (o: object): number => {
	let n = 0;
	for (const k in o) {
		if (Object.hasOwn(o, k)) {
			n++;
		}
	}
	return n;
};
const putFields = (
	o: Record<string, unknown>,
	copy: Record<string, unknown>,
	n: number,
) => {
	let same = true;
	for (const k in copy) {
		const x = o[k];
		if (!sameAs(x, copy[k]) || (x === undefined && !Object.hasOwn(o, k))) {
			same = false;
			break;
		}
	}
	if (same && ownCount(o) === n) {
		return;
	}
	for (const k of Object.keys(o)) {
		if (!(k in copy)) {
			delete o[k];
		}
	}
	Object.assign(o, copy);
};

// Everything `root` holds (its own fields but `skip`) as it stands, things
// on the timeline back to `since`. Returns the way back to it.
export const markOf = (
	root: object,
	skip: ReadonlySet<string>,
	since: number,
): (() => void) => {
	const seen = new Set<object>();
	const todo: unknown[] = [];
	const look = (v: unknown) => {
		if (v !== null && typeof v === "object" && !seen.has(v)) {
			seen.add(v);
			todo.push(v);
		}
	};
	const held: Record<string, unknown> = {};
	for (const k of Object.keys(root)) {
		if (!skip.has(k)) {
			const v = (root as Record<string, unknown>)[k];
			if (typeof v !== "function") {
				held[k] = v;
				look(v);
			}
		}
	}
	// Each thing watched, what it is, what it held - and, a list, where it
	// is watched from; an object, how many fields it had.
	const things: object[] = [];
	const kinds: number[] = [];
	const copies: unknown[] = [];
	const ns: number[] = [];
	while (todo.length > 0) {
		const v = todo.pop() as object;
		if (Array.isArray(v)) {
			const from = tailFrom(v, since);
			const copy = from === 0 ? [...v] : v.slice(from);
			things.push(v);
			kinds.push(LIST);
			copies.push(copy);
			ns.push(from);
			for (const x of copy) {
				look(x);
			}
		} else if (v instanceof Map) {
			const keys: unknown[] = [];
			const held: unknown[] = [];
			v.forEach((x, k) => {
				keys.push(k);
				held.push(x);
			});
			things.push(v);
			kinds.push(MAP);
			copies.push(keys.concat(held));
			ns.push(0);
			// (What it is keyed by is somebody else's - a run in a man's list
			// - and watched there.)
			for (const x of held) {
				look(x);
			}
		} else if (v instanceof Set) {
			things.push(v);
			kinds.push(SET);
			copies.push([...v]);
			ns.push(0);
		} else if (ArrayBuffer.isView(v)) {
			things.push(v);
			kinds.push(NUMBERS);
			copies.push((v as unknown as { slice(): ArrayLike<number> }).slice());
			ns.push(0);
		} else if (isPlain(v)) {
			const copy = { ...(v as Record<string, unknown>) };
			things.push(v);
			kinds.push(FIELDS);
			copies.push(copy);
			ns.push(ownCount(copy));
			for (const k in copy) {
				look(copy[k]);
			}
		}
		// (Anything else - a WeakSet of sets run - is left as it is.)
	}
	return () => {
		Object.assign(root, held);
		for (let i = 0; i < things.length; i++) {
			const v = things[i]!;
			switch (kinds[i]) {
				case LIST:
					putList(v as unknown[], copies[i] as unknown[], ns[i]!);
					break;
				case MAP:
					putMap(v as Map<unknown, unknown>, copies[i] as unknown[]);
					break;
				case SET:
					putSet(v as Set<unknown>, copies[i] as unknown[]);
					break;
				case NUMBERS:
					(v as unknown as { set(from: ArrayLike<number>): void }).set(
						copies[i] as ArrayLike<number>,
					);
					break;
				default:
					putFields(
						v as Record<string, unknown>,
						copies[i] as Record<string, unknown>,
						ns[i]!,
					);
			}
		}
	};
};

// A copy of all `root` holds, its own to the bottom (structuredClone's: a
// thing two hold is one thing in the copy too) - each thing in it laid out
// in memory as the one it is a copy of. What structuredClone makes is laid
// out its own way: all that reads the game, compiled for how the director
// lays it, was compiled again for each kind of thing in the copy.
export const copyOf = <T>(root: T): T => {
	const had = new Map<object, object>();
	const copy = (v: object): object => {
		const was = had.get(v);
		if (was !== undefined) {
			return was;
		}
		if (Array.isArray(v)) {
			const out: unknown[] = v.slice();
			had.set(v, out);
			for (let i = 0; i < out.length; i++) {
				const x = out[i];
				if (typeof x === "object" && x !== null) {
					out[i] = copy(x);
				}
			}
			return out;
		}
		if (isPlain(v)) {
			const out: Record<string, unknown> = { ...v };
			had.set(v, out);
			for (const k in out) {
				const x = out[k];
				if (typeof x === "object" && x !== null) {
					out[k] = copy(x);
				}
			}
			return out;
		}
		if (v instanceof Map) {
			const out = new Map<unknown, unknown>();
			had.set(v, out);
			for (const [k, x] of v) {
				out.set(
					typeof k === "object" && k !== null ? copy(k) : k,
					typeof x === "object" && x !== null ? copy(x) : x,
				);
			}
			return out;
		}
		if (v instanceof Set) {
			const out = new Set<unknown>();
			had.set(v, out);
			for (const x of v) {
				out.add(typeof x === "object" && x !== null ? copy(x) : x);
			}
			return out;
		}
		const out = structuredClone(v);
		had.set(v, out);
		return out;
	};
	return typeof root === "object" && root !== null ? (copy(root) as T) : root;
};

// A number that is the same for the same state, whole: every object `root`
// can reach, however long ago it was staged. For tests - it goes through
// all of it.
export const fingerprintOf = (
	root: object,
	skip: ReadonlySet<string>,
): number => {
	const ids = new Map<object, number>();
	const f64 = new Float64Array(1);
	const u32 = new Uint32Array(f64.buffer);
	let h = 2166136261;
	const mix = (x: number) => {
		h = Math.imul(h ^ (x | 0), 16777619);
	};
	const num = (x: number) => {
		f64[0] = x;
		mix(u32[0]!);
		mix(u32[1]!);
	};
	const str = (s: string) => {
		mix(s.length);
		for (let i = 0; i < s.length; i++) {
			mix(s.charCodeAt(i));
		}
	};
	// (No deeper than the stack: a list to do, in order.)
	const todo: unknown[] = [];
	const put = (v: unknown) => {
		switch (typeof v) {
			case "number":
				mix(1);
				num(v);
				return;
			case "string":
				mix(2);
				str(v);
				return;
			case "boolean":
				mix(v ? 3 : 4);
				return;
			case "undefined":
				mix(5);
				return;
			case "function":
				mix(6);
				return;
			case "object": {
				if (v === null) {
					mix(7);
					return;
				}
				const id = ids.get(v);
				if (id !== undefined) {
					mix(8);
					mix(id);
					return;
				}
				ids.set(v, ids.size);
				mix(9);
				mix(ids.size);
				todo.push(v);
				return;
			}
			default:
				mix(10);
		}
	};
	const keys = Object.keys(root)
		.filter((k) => !skip.has(k))
		.sort();
	for (const k of keys) {
		str(k);
		put((root as Record<string, unknown>)[k]);
	}
	for (let n = 0; n < todo.length; n++) {
		const v = todo[n] as object;
		mix(ids.get(v)!);
		if (Array.isArray(v)) {
			mix(11);
			mix(v.length);
			for (const x of v) {
				put(x);
			}
		} else if (v instanceof Map) {
			mix(12);
			mix(v.size);
			for (const [k, x] of v) {
				put(k);
				put(x);
			}
		} else if (v instanceof Set) {
			mix(13);
			mix(v.size);
			for (const x of v) {
				put(x);
			}
		} else if (ArrayBuffer.isView(v)) {
			mix(14);
			const a = v as unknown as ArrayLike<number>;
			mix(a.length);
			for (let i = 0; i < a.length; i++) {
				num(a[i]!);
			}
		} else if (isPlain(v)) {
			mix(15);
			const o = v as Record<string, unknown>;
			for (const k of Object.keys(o).sort()) {
				if (o[k] !== undefined) {
					str(k);
					put(o[k]);
				}
			}
		} else {
			mix(16);
		}
	}
	return h >>> 0;
};
