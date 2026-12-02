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

// Everything `root` holds (its own fields but `skip`) as it stands, things
// on the timeline back to `since`. Returns the way back to it.
export const markOf = (
	root: object,
	skip: ReadonlySet<string>,
	since: number,
): (() => void) => {
	const seen = new Set<object>();
	const back: (() => void)[] = [];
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
	back.push(() => {
		Object.assign(root, held);
	});
	while (todo.length > 0) {
		const v = todo.pop() as object;
		if (Array.isArray(v)) {
			const from = tailFrom(v, since);
			const copy = from === 0 ? [...v] : v.slice(from);
			back.push(() => {
				v.length = from;
				for (const x of copy) {
					v.push(x);
				}
			});
			for (const x of copy) {
				look(x);
			}
		} else if (v instanceof Map) {
			const copy = [...v];
			back.push(() => {
				v.clear();
				for (const [k, x] of copy) {
					v.set(k, x);
				}
			});
			// (What it is keyed by is somebody else's - a run in a man's list
			// - and watched there.)
			for (const [, x] of copy) {
				look(x);
			}
		} else if (v instanceof Set) {
			const copy = [...v];
			back.push(() => {
				v.clear();
				for (const x of copy) {
					v.add(x);
				}
			});
		} else if (ArrayBuffer.isView(v)) {
			const a = v as unknown as { slice(): ArrayLike<number> };
			const copy = a.slice();
			back.push(() => {
				(v as unknown as { set(from: ArrayLike<number>): void }).set(copy);
			});
		} else if (isPlain(v)) {
			const o = v as Record<string, unknown>;
			const copy = { ...o };
			back.push(() => {
				for (const k of Object.keys(o)) {
					if (!(k in copy)) {
						delete o[k];
					}
				}
				Object.assign(o, copy);
			});
			for (const k in copy) {
				look(copy[k]);
			}
		}
		// (Anything else - a WeakSet of sets run - is left as it is.)
	}
	return () => {
		for (const b of back) {
			b();
		}
	};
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
