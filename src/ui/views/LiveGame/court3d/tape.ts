// A STAGED PART AS A TAPE: plain numbers, laid end to end in typed arrays -
// for a part staged somewhere else than on this device (see tapes.ts) and
// brought here as it was staged. What a worker sends the page, the browser
// copies over itself (structured clone); a tape is the same copy made by
// hand, so that a computer that is not a browser - a server, staging the
// game once for every device - can make it, and a page can read it back.
//
// Read back, it is the very same thing to the bit: every number (-0 and NaN
// too), every string, every list, Map and Set and typed array, in the same
// order, the same keys in the same order on every object - and what was one
// object in two places is one object in two places again, as a browser's
// own copy has it.
//
// Laid out as five runs, one after another:
//   ops    - what comes next, a byte each, and the counts and small whole
//            numbers that go with it (7 bits a byte);
//   nums   - every other number, 8 bytes each (a Float64Array);
//   raw    - every typed array's own bytes, each from a multiple of 8;
//   text   - every string, once, in UTF-8;
//   shapes - each kind of object's keys (as strings of the text).
// Most of a staged game is many objects of the same few kinds (a man's
// runs, the ball's pieces, the beats), each kind's keys said once.

const MAGIC = 0x31544242; // "BBT1"
const VERSION = 1;
const HEAD = 4 * 8;

// What comes next.
const UNDEF = 0;
const NULL = 1;
const FALSE = 2;
const TRUE = 3;
// A number in nums.
const F64 = 4;
// A whole number in ops (zigzag): one that fits 31 bits, not -0.
const INT = 5;
// A string (which of the text).
const STR = 6;
// An object: its kind (which of the shapes), then each key's value in turn.
const OBJ = 7;
// A list: how long, then each (or HOLE).
const ARR = 8;
const HOLE = 9;
const MAP = 10;
const SET = 11;
// One already read back (which, by the order they were first met).
const REF = 12;
// A typed array: which kind, how many, its bytes in raw.
const TYPED = 13;

const TYPED_KINDS = [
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
type AnyTyped = InstanceType<(typeof TYPED_KINDS)[number]>;
const typedKind = (v: ArrayBufferView): number => {
	for (let k = 0; k < TYPED_KINDS.length; k++) {
		if (v instanceof TYPED_KINDS[k]!) {
			return k;
		}
	}
	return -1;
};

// A run of bytes that grows as it is written.
class Bytes {
	a = new Uint8Array(1 << 16);
	n = 0;
	room(k: number) {
		if (this.n + k > this.a.length) {
			let size = this.a.length * 2;
			while (size < this.n + k) {
				size *= 2;
			}
			const b = new Uint8Array(size);
			b.set(this.a.subarray(0, this.n));
			this.a = b;
		}
	}
	byte(x: number) {
		this.room(1);
		this.a[this.n++] = x;
	}
	// (0 to 2^32 - 1, 7 bits a byte.)
	count(x: number) {
		this.room(5);
		while (x >= 0x80) {
			this.a[this.n++] = (x & 0x7f) | 0x80;
			x >>>= 7;
		}
		this.a[this.n++] = x;
	}
	bytes(b: Uint8Array) {
		this.room(b.length);
		this.a.set(b, this.n);
		this.n += b.length;
	}
	pad8() {
		while (this.n % 8 !== 0) {
			this.byte(0);
		}
	}
}

const isPlain = (v: object) => {
	const proto = Object.getPrototypeOf(v);
	return proto === Object.prototype || proto === null;
};

// THE TAPE OF ANYTHING A WORKER COULD SEND THE PAGE (of what a staged game
// is made of: anything else is an error, not quietly something else).
export const packTape = (root: unknown): Uint8Array => {
	const ops = new Bytes();
	const raw = new Bytes();
	let nums = new Float64Array(1 << 14);
	let numN = 0;
	const text: string[] = [];
	const textAt = new Map<string, number>();
	const shapes: number[][] = [];
	const shapeAt = new Map<string, number>();
	const seen = new Map<object, number>();
	let objects = 0;

	const str = (s: string) => {
		let i = textAt.get(s);
		if (i === undefined) {
			i = text.length;
			text.push(s);
			textAt.set(s, i);
		}
		return i;
	};
	const num = (x: number) => {
		if ((x | 0) === x && !(x === 0 && 1 / x < 0)) {
			ops.byte(INT);
			ops.count(((x << 1) ^ (x >> 31)) >>> 0);
			return;
		}
		ops.byte(F64);
		if (numN === nums.length) {
			const b = new Float64Array(nums.length * 2);
			b.set(nums);
			nums = b;
		}
		nums[numN++] = x;
	};

	const put = (v: unknown): void => {
		switch (typeof v) {
			case "number":
				num(v);
				return;
			case "string":
				ops.byte(STR);
				ops.count(str(v));
				return;
			case "boolean":
				ops.byte(v ? TRUE : FALSE);
				return;
			case "undefined":
				ops.byte(UNDEF);
				return;
			case "object":
				break;
			default:
				throw new Error(`tape: no way to lay down a ${typeof v}`);
		}
		if (v === null) {
			ops.byte(NULL);
			return;
		}
		const at = seen.get(v);
		if (at !== undefined) {
			ops.byte(REF);
			ops.count(at);
			return;
		}
		seen.set(v, objects++);
		if (Array.isArray(v)) {
			ops.byte(ARR);
			ops.count(v.length);
			for (let i = 0; i < v.length; i++) {
				if (i in v) {
					put(v[i]);
				} else {
					ops.byte(HOLE);
				}
			}
			return;
		}
		if (ArrayBuffer.isView(v)) {
			const kind = typedKind(v);
			if (kind < 0) {
				throw new Error(
					`tape: no way to lay down a ${v.constructor?.name ?? "view"}`,
				);
			}
			const t = v as AnyTyped;
			ops.byte(TYPED);
			ops.byte(kind);
			ops.count(t.length);
			raw.pad8();
			raw.bytes(new Uint8Array(t.buffer, t.byteOffset, t.byteLength));
			return;
		}
		if (v instanceof Map) {
			ops.byte(MAP);
			ops.count(v.size);
			for (const [k, x] of v) {
				put(k);
				put(x);
			}
			return;
		}
		if (v instanceof Set) {
			ops.byte(SET);
			ops.count(v.size);
			for (const x of v) {
				put(x);
			}
			return;
		}
		if (!isPlain(v)) {
			throw new Error(
				`tape: no way to lay down a ${Object.getPrototypeOf(v)?.constructor?.name ?? "thing"}`,
			);
		}
		const keys = Object.keys(v);
		const sig = keys.join("\u0000");
		let shape = shapeAt.get(sig);
		if (shape === undefined) {
			shape = shapes.length;
			shapes.push(keys.map(str));
			shapeAt.set(sig, shape);
		}
		ops.byte(OBJ);
		ops.count(shape);
		for (const k of keys) {
			put((v as Record<string, unknown>)[k]);
		}
	};
	put(root);

	const textBytes = new Bytes();
	const enc = new TextEncoder();
	textBytes.count(text.length);
	for (const s of text) {
		const b = enc.encode(s);
		textBytes.count(b.length);
		textBytes.bytes(b);
	}
	const shapeBytes = new Bytes();
	shapeBytes.count(shapes.length);
	for (const keys of shapes) {
		shapeBytes.count(keys.length);
		for (const k of keys) {
			shapeBytes.count(k);
		}
	}

	// Head, then nums and raw (each from a multiple of 8, to be read where
	// they lie), then ops, text and shapes.
	const runs = [
		new Uint8Array(nums.buffer, 0, numN * 8),
		raw.a.subarray(0, raw.n),
		ops.a.subarray(0, ops.n),
		textBytes.a.subarray(0, textBytes.n),
		shapeBytes.a.subarray(0, shapeBytes.n),
	];
	let size = HEAD;
	for (const r of runs) {
		size += Math.ceil(r.length / 8) * 8;
	}
	const out = new Uint8Array(size);
	const head = new DataView(out.buffer);
	head.setUint32(0, MAGIC, true);
	head.setUint32(4, VERSION, true);
	let at = HEAD;
	runs.forEach((r, k) => {
		head.setUint32(8 + k * 4, r.length, true);
		out.set(r, at);
		at += Math.ceil(r.length / 8) * 8;
	});
	head.setUint32(28, objects, true);
	return out;
};

// READ BACK. (`bytes` from where they start in their buffer: nums and raw
// are read where they lie, so from a multiple of 8 - or copied first.)
export const unpackTape = (bytes: Uint8Array): unknown => {
	let b = bytes;
	if (b.byteOffset % 8 !== 0) {
		b = b.slice();
	}
	if (b.length < HEAD) {
		throw new Error("tape: too short");
	}
	const head = new DataView(b.buffer, b.byteOffset, HEAD);
	if (head.getUint32(0, true) !== MAGIC) {
		throw new Error("tape: not a tape");
	}
	if (head.getUint32(4, true) !== VERSION) {
		throw new Error(`tape: version ${head.getUint32(4, true)}`);
	}
	const lens: number[] = [];
	const starts: number[] = [];
	let at = HEAD;
	for (let k = 0; k < 5; k++) {
		const n = head.getUint32(8 + k * 4, true);
		lens.push(n);
		starts.push(at);
		at += Math.ceil(n / 8) * 8;
	}
	if (at > b.length) {
		throw new Error("tape: cut short");
	}
	const nums = new Float64Array(
		b.buffer,
		b.byteOffset + starts[0]!,
		lens[0]! / 8,
	);
	const rawAt = b.byteOffset + starts[1]!;
	const ops = b.subarray(starts[2]!, starts[2]! + lens[2]!);
	const textRun = b.subarray(starts[3]!, starts[3]! + lens[3]!);
	const shapeRun = b.subarray(starts[4]!, starts[4]! + lens[4]!);
	const objects: unknown[] = new Array(head.getUint32(28, true));
	let objN = 0;

	// (A count, from run `r` at `p.i`.)
	const countIn = (r: Uint8Array, p: { i: number }) => {
		let x = 0;
		let shift = 0;
		for (;;) {
			const c = r[p.i++]!;
			x += (c & 0x7f) * 2 ** shift;
			if (c < 0x80) {
				return x;
			}
			shift += 7;
		}
	};
	const dec = new TextDecoder();
	const tp = { i: 0 };
	const text: string[] = new Array(countIn(textRun, tp));
	for (let k = 0; k < text.length; k++) {
		const n = countIn(textRun, tp);
		text[k] = dec.decode(textRun.subarray(tp.i, tp.i + n));
		tp.i += n;
	}
	const sp = { i: 0 };
	const shapes: string[][] = new Array(countIn(shapeRun, sp));
	for (let k = 0; k < shapes.length; k++) {
		const keys: string[] = new Array(countIn(shapeRun, sp));
		for (let j = 0; j < keys.length; j++) {
			keys[j] = text[countIn(shapeRun, sp)]!;
		}
		shapes[k] = keys;
	}

	let i = 0;
	let numI = 0;
	let rawI = 0;
	const count = () => {
		let x = ops[i++]!;
		if (x < 0x80) {
			return x;
		}
		x &= 0x7f;
		let shift = 7;
		for (;;) {
			const c = ops[i++]!;
			x += (c & 0x7f) * 2 ** shift;
			if (c < 0x80) {
				return x;
			}
			shift += 7;
		}
	};
	const get = (): unknown => {
		const op = ops[i++];
		switch (op) {
			case INT: {
				const z = count();
				return (z >>> 1) ^ -(z & 1);
			}
			case F64:
				return nums[numI++];
			case STR:
				return text[count()];
			case OBJ: {
				const keys = shapes[count()]!;
				const o: Record<string, unknown> = {};
				objects[objN++] = o;
				for (let k = 0; k < keys.length; k++) {
					o[keys[k]!] = get();
				}
				return o;
			}
			case ARR: {
				const n = count();
				// (Filled in turn, not made n long first: a list with no holes
				// in it, as the copied one has - the engine's quicker kind.)
				const a: unknown[] = [];
				objects[objN++] = a;
				for (let k = 0; k < n; k++) {
					if (ops[i] === HOLE) {
						i++;
						a.length = k + 1;
					} else {
						a.push(get());
					}
				}
				return a;
			}
			case TRUE:
				return true;
			case FALSE:
				return false;
			case UNDEF:
				return undefined;
			case NULL:
				return null;
			case REF:
				return objects[count()];
			case MAP: {
				const n = count();
				const m = new Map<unknown, unknown>();
				objects[objN++] = m;
				for (let k = 0; k < n; k++) {
					const key = get();
					m.set(key, get());
				}
				return m;
			}
			case SET: {
				const n = count();
				const s = new Set<unknown>();
				objects[objN++] = s;
				for (let k = 0; k < n; k++) {
					s.add(get());
				}
				return s;
			}
			case TYPED: {
				const Kind = TYPED_KINDS[ops[i++]!]!;
				const n = count();
				rawI = Math.ceil(rawI / 8) * 8;
				const bytesLen = n * Kind.BYTES_PER_ELEMENT;
				// (A copy of its own, as the browser's copy has: not a view on
				// the tape, which would keep the whole of it.)
				const t = new Kind(n);
				new Uint8Array(t.buffer).set(
					new Uint8Array(b.buffer, rawAt + rawI, bytesLen),
				);
				rawI += bytesLen;
				objects[objN++] = t;
				return t;
			}
			default:
				throw new Error(`tape: unknown op ${op} at ${i - 1}`);
		}
	};
	const out = get();
	if (i !== ops.length) {
		throw new Error("tape: more on it than was read");
	}
	return out;
};

// A PART OF A GAME TO STAGE, ASKED OF THE SERVER (see tapes.ts): the
// engine the asker stages with, the part, and the game it is a part of - as
// a tape of its own (`input`), so the server stages the very game the asker
// would have to the bit (a game sent as JSON comes out another: -0 as 0,
// no undefined), and the game is named by its bytes (see tapeName).
export type TapeAsk = {
	engine: string;
	from: number;
	to: number;
	last: boolean;
	input: Uint8Array;
};
export const packAsk = (ask: TapeAsk): Uint8Array => packTape(ask);
export const readAsk = (bytes: Uint8Array): TapeAsk => {
	const ask = unpackTape(bytes) as Partial<TapeAsk> | undefined;
	if (
		!ask ||
		typeof ask.engine !== "string" ||
		!/^[\da-f]{8,64}$/.test(ask.engine) ||
		!Number.isInteger(ask.from) ||
		!Number.isInteger(ask.to) ||
		ask.from! < 0 ||
		ask.to! < ask.from! ||
		typeof ask.last !== "boolean" ||
		!(ask.input instanceof Uint8Array)
	) {
		throw new Error("tape: not a part to stage");
	}
	return ask as TapeAsk;
};

// WHERE A PART'S TAPES ARE KEPT: by the engine that staged it, the game
// (`hash`: the SHA-256 of its tape, hex) and the lines of it the part is -
// its staging (".tl") and, once worked out, its strides (".st", see
// starts.ts).
export const tapeName = (
	engine: string,
	hash: string,
	ask: { from: number; to: number; last: boolean },
	what: "tl" | "st",
) =>
	`court/${engine}/${hash}/${ask.from}-${ask.to}${ask.last ? "z" : ""}.${what}`;
