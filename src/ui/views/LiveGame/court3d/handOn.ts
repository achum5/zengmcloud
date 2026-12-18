// HANDED ON: everything a director holds, as it stands, written out into a
// block of bytes - and read back in, anywhere, as the very same things.
//
// A game is staged a piece at a time (see parts.ts), each piece's director
// going on from where the last left him (see director.ts's SAVE POINTS). A
// phone short of memory puts its builder down between two pieces (see
// stager.ts) - and a fresh one, with no director of its own, went through
// the whole game from the tip to get to its piece: every piece of a
// game's second half following the first half again before it staged a
// line of its own (Alex's iPhone, 12-18: a Key Plays reel held 37 s at the
// start of the second quarter, each of its four pieces 14-20 s). So what
// the director stands on at the end of each piece goes with the piece, and
// a fresh builder takes it up and goes on from there.
//
// What a director holds is plain things - lists, maps, sets, objects of
// fields, numbers and words - many held from more than one place, some
// holding each other. Each is written once, and each place it is held from
// says which: read back, the same things hold the same things. What is not
// his own - the game's lines, its players, their ratings (`outside`: what
// he was made from) - is written as where it is in those, and read back as
// the one there in the reader's own: the same one, as a director begun
// from the tip has it. (A set that holds what it holds weakly - a WeakSet -
// is read back holding whichever of the things written it held.)
//
// Anything else - a function, a class's own kind of thing, a WeakMap -
// can't be written: no block, and the builder that takes the piece up goes
// through the game from the tip, as before.

// (What kind each thing is, and each value in it.)
const ARRAY = 1;
const PLAIN = 2;
const BARE = 3;
const MAP = 4;
const SET = 5;
const NUMBERS = 6;
const OUTSIDE = 7;
const WEAK_SET = 8;

const UNDEF = 0;
const NULL = 1;
const TRUE = 2;
const FALSE = 3;
const NUM = 4;
const STR = 5;
const REF = 6;
const HOLE = 7;

// The blocks of numbers it can carry, by kind.
const NUMBER_KINDS = [
	Float64Array,
	Float32Array,
	Int32Array,
	Uint32Array,
	Int16Array,
	Uint16Array,
	Int8Array,
	Uint8Array,
	Uint8ClampedArray,
] as const;
type Numbers = InstanceType<(typeof NUMBER_KINDS)[number]>;
const numbersKind = (v: ArrayBufferView): number => {
	for (let k = 0; k < NUMBER_KINDS.length; k++) {
		if (v.constructor === NUMBER_KINDS[k]) {
			return k;
		}
	}
	return -1;
};

const VERSION = 1;
// (Its head: the version, then how long each of its blocks is.)
const HEAD = 8;

const isPlainProto = (p: unknown) => p === Object.prototype;

// Everything `outside` holds, in order - the same order wherever it is
// gone through, so a thing's place in it says which it is.
const outsideOf = (outside: readonly unknown[]): object[] => {
	const list: object[] = [];
	const seen = new Set<object>();
	const todo: unknown[] = [];
	for (let k = outside.length - 1; k >= 0; k--) {
		todo.push(outside[k]);
	}
	while (todo.length > 0) {
		const v = todo.pop();
		if (v === null || typeof v !== "object" || seen.has(v)) {
			continue;
		}
		seen.add(v);
		list.push(v);
		if (Array.isArray(v)) {
			for (let k = v.length - 1; k >= 0; k--) {
				todo.push(v[k]);
			}
		} else if (!ArrayBuffer.isView(v)) {
			const keys = Object.keys(v);
			for (let k = keys.length - 1; k >= 0; k--) {
				todo.push((v as Record<string, unknown>)[keys[k]!]);
			}
		}
	}
	return list;
};

export class CannotHandOn extends Error {}

// (A long key, short: cyrb53, as a word.)
export const keyHash = (s: string): string => {
	let h1 = 0xdeadbeef;
	let h2 = 0x41c6ce57;
	for (let i = 0; i < s.length; i++) {
		const c = s.charCodeAt(i);
		h1 = Math.imul(h1 ^ c, 2654435761);
		h2 = Math.imul(h2 ^ c, 1597334677);
	}
	h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507);
	h1 ^= Math.imul(h2 ^ (h2 >>> 13), 3266489909);
	h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507);
	h2 ^= Math.imul(h1 ^ (h1 >>> 13), 3266489909);
	return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(36);
};

// `root`'s own fields but `skip` (and its functions), written out.
export const handOnOf = (
	root: object,
	skip: ReadonlySet<string>,
	outside: readonly unknown[],
): ArrayBuffer => {
	const outsides = new Map<object, number>();
	outsideOf(outside).forEach((v, k) => {
		outsides.set(v, k);
	});
	// Each thing, by the number it is written as.
	const things: object[] = [];
	const ids = new Map<object, number>();
	const idOf = (v: object): number => {
		let id = ids.get(v);
		if (id === undefined) {
			id = things.length;
			ids.set(v, id);
			things.push(v);
		}
		return id;
	};
	const ops: number[] = [];
	const u32: number[] = [];
	const f64: number[] = [];
	const words: string[] = [];
	const wordIds = new Map<string, number>();
	const value = (v: unknown) => {
		switch (typeof v) {
			case "undefined":
				ops.push(UNDEF);
				return;
			case "boolean":
				ops.push(v ? TRUE : FALSE);
				return;
			case "number":
				ops.push(NUM);
				f64.push(v);
				return;
			case "string": {
				let w = wordIds.get(v);
				if (w === undefined) {
					w = words.length;
					words.push(v);
					wordIds.set(v, w);
				}
				ops.push(STR);
				u32.push(w);
				return;
			}
			case "object":
				if (v === null) {
					ops.push(NULL);
					return;
				}
				ops.push(REF);
				u32.push(idOf(v));
				return;
			default:
				throw new CannotHandOn(`a ${typeof v}`);
		}
	};
	// (What it is made of: the root's fields, as a thing of its own.)
	const fields: Record<string, unknown> = {};
	for (const k of Object.keys(root)) {
		const v = (root as Record<string, unknown>)[k];
		if (!skip.has(k) && typeof v !== "function") {
			fields[k] = v;
		}
	}
	idOf(fields);
	// Each thing's kind (and what it takes to make it), in order; then what
	// each holds.
	const kinds: number[] = [];
	const made: number[] = [];
	const bytes: Uint8Array[] = [];
	let byteLength = 0;
	const weakSets: number[] = [];
	for (let id = 0; id < things.length; id++) {
		const v = things[id]!;
		const out = outsides.get(v);
		if (out !== undefined) {
			kinds.push(OUTSIDE);
			made.push(out);
			continue;
		}
		if (Array.isArray(v)) {
			kinds.push(ARRAY);
			const n = v.length;
			u32.push(n);
			for (let k = 0; k < n; k++) {
				if (k in v) {
					value(v[k]);
				} else {
					ops.push(HOLE);
				}
			}
		} else if (v instanceof Map) {
			kinds.push(MAP);
			u32.push(v.size);
			v.forEach((x, k) => {
				value(k);
				value(x);
			});
		} else if (v instanceof Set) {
			kinds.push(SET);
			u32.push(v.size);
			v.forEach((x) => {
				value(x);
			});
		} else if (v instanceof WeakSet) {
			kinds.push(WEAK_SET);
			weakSets.push(id);
		} else if (ArrayBuffer.isView(v)) {
			const kind = numbersKind(v);
			if (kind < 0) {
				throw new CannotHandOn(v.constructor.name);
			}
			kinds.push(NUMBERS);
			made.push(kind, byteLength, (v as Numbers).length);
			const b = new Uint8Array(v.byteLength);
			b.set(new Uint8Array(v.buffer, v.byteOffset, v.byteLength));
			bytes.push(b);
			byteLength += b.byteLength;
		} else {
			const proto = Object.getPrototypeOf(v);
			if (!isPlainProto(proto) && proto !== null) {
				throw new CannotHandOn(
					(v as { constructor?: { name?: string } }).constructor?.name ??
						"a thing of its own kind",
				);
			}
			kinds.push(proto === null ? BARE : PLAIN);
			const keys = Object.keys(v);
			u32.push(keys.length);
			for (const k of keys) {
				value(k);
				value((v as Record<string, unknown>)[k]);
			}
		}
	}
	// (What each weak set held of what is written - gone through once all
	// of it is.)
	for (const id of weakSets) {
		const ws = things[id] as WeakSet<object>;
		const held: number[] = [];
		for (let k = 0; k < things.length; k++) {
			if (ws.has(things[k]!)) {
				held.push(k);
			}
		}
		u32.push(held.length, ...held);
	}
	const wordBytes = new TextEncoder().encode(JSON.stringify(words));
	// Laid out: the head, the numbers (eight bytes each), the counts, the
	// kinds and values (a byte each), the words, the blocks of numbers.
	const at = [HEAD * 4];
	const sizes = [
		f64.length * 8,
		u32.length * 4,
		made.length * 4,
		kinds.length,
		ops.length,
		wordBytes.byteLength,
		byteLength,
	];
	for (const s of sizes) {
		const end = at.at(-1)! + s;
		at.push(Math.ceil(end / 8) * 8);
	}
	const buf = new ArrayBuffer(at.at(-1)!);
	const head = new Uint32Array(buf, 0, HEAD);
	head[0] = VERSION;
	for (let k = 0; k < sizes.length; k++) {
		head[k + 1] = sizes[k]!;
	}
	new Float64Array(buf, at[0], f64.length).set(f64);
	new Uint32Array(buf, at[1], u32.length).set(u32);
	new Uint32Array(buf, at[2], made.length).set(made);
	new Uint8Array(buf, at[3], kinds.length).set(kinds);
	new Uint8Array(buf, at[4], ops.length).set(ops);
	new Uint8Array(buf, at[5], wordBytes.byteLength).set(wordBytes);
	const blocks = new Uint8Array(buf, at[6], byteLength);
	let o = 0;
	for (const b of bytes) {
		blocks.set(b, o);
		o += b.byteLength;
	}
	return buf;
};

// The fields written out by handOnOf, read back - what they hold from
// `outside` the reader's own.
export const takenUp = (
	buf: ArrayBuffer,
	outside: readonly unknown[],
): Record<string, unknown> => {
	const head = new Uint32Array(buf, 0, HEAD);
	if (head[0] !== VERSION) {
		throw new CannotHandOn(`written as version ${head[0]}`);
	}
	const sizes = [...head.subarray(1, 8)];
	const at = [HEAD * 4];
	for (const s of sizes) {
		at.push(Math.ceil((at.at(-1)! + s) / 8) * 8);
	}
	const f64 = new Float64Array(buf, at[0], sizes[0]! / 8);
	const u32 = new Uint32Array(buf, at[1], sizes[1]! / 4);
	const made = new Uint32Array(buf, at[2], sizes[2]! / 4);
	const kinds = new Uint8Array(buf, at[3], sizes[3]);
	const ops = new Uint8Array(buf, at[4], sizes[4]);
	const words = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, at[5], sizes[5])),
	) as string[];
	const blocks = at[6]!;
	let outsides: object[] | undefined;
	// Every thing made first, empty - then filled, in order.
	const things: unknown[] = new Array(kinds.length);
	let m = 0;
	for (let id = 0; id < kinds.length; id++) {
		switch (kinds[id]) {
			case ARRAY:
				things[id] = [];
				break;
			case PLAIN:
				things[id] = {};
				break;
			case BARE:
				things[id] = Object.create(null);
				break;
			case MAP:
				things[id] = new Map();
				break;
			case SET:
				things[id] = new Set();
				break;
			case WEAK_SET:
				things[id] = new WeakSet();
				break;
			case NUMBERS: {
				const Kind = NUMBER_KINDS[made[m]!]!;
				const from = made[m + 1]!;
				const n = made[m + 2]!;
				m += 3;
				const copy = buf.slice(
					blocks + from,
					blocks + from + n * Kind.BYTES_PER_ELEMENT,
				);
				things[id] = new Kind(copy);
				break;
			}
			case OUTSIDE: {
				outsides ??= outsideOf(outside);
				const v = outsides[made[m]!];
				m += 1;
				if (v === undefined) {
					throw new CannotHandOn("not made from the same things");
				}
				things[id] = v;
				break;
			}
			default:
				throw new CannotHandOn(`a kind ${kinds[id]}`);
		}
	}
	let op = 0;
	let n32 = 0;
	let nf = 0;
	const value = (): unknown => {
		const tag = ops[op++];
		switch (tag) {
			case UNDEF:
				return undefined;
			case NULL:
				return null;
			case TRUE:
				return true;
			case FALSE:
				return false;
			case NUM:
				return f64[nf++];
			case STR:
				return words[u32[n32++]!];
			case REF:
				return things[u32[n32++]!];
			default:
				throw new CannotHandOn(`a value ${tag}`);
		}
	};
	const weakSets: number[] = [];
	for (let id = 0; id < kinds.length; id++) {
		const v = things[id];
		switch (kinds[id]) {
			case ARRAY: {
				const list = v as unknown[];
				const n = u32[n32++]!;
				for (let k = 0; k < n; k++) {
					if (ops[op] === HOLE) {
						op++;
						list.length = k + 1;
					} else {
						list.push(value());
					}
				}
				// (A hole last: as long as it was.)
				list.length = n;
				break;
			}
			case PLAIN:
			case BARE: {
				const o = v as Record<string, unknown>;
				const n = u32[n32++]!;
				for (let k = 0; k < n; k++) {
					const key = value() as string;
					const x = value();
					if (key === "__proto__") {
						Object.defineProperty(o, key, {
							value: x,
							writable: true,
							enumerable: true,
							configurable: true,
						});
					} else {
						o[key] = x;
					}
				}
				break;
			}
			case MAP: {
				const map = v as Map<unknown, unknown>;
				const n = u32[n32++]!;
				for (let k = 0; k < n; k++) {
					const key = value();
					map.set(key, value());
				}
				break;
			}
			case SET: {
				const set = v as Set<unknown>;
				const n = u32[n32++]!;
				for (let k = 0; k < n; k++) {
					set.add(value());
				}
				break;
			}
			case WEAK_SET:
				weakSets.push(id);
				break;
		}
	}
	for (const id of weakSets) {
		const ws = things[id] as WeakSet<object>;
		const n = u32[n32++]!;
		for (let k = 0; k < n; k++) {
			ws.add(things[u32[n32++]!] as object);
		}
	}
	return things[0] as Record<string, unknown>;
};
