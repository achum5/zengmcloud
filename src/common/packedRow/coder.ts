// THE BITS OF A PACKED ROW (see packRow.ts): how a row's values become bits,
// each taking as much room as it was unexpected. The coder guesses every bit
// from what it has been through so far, writes only how wrong it was, and
// learns; the reader makes the same guesses, so it needs only the same
// writings to be right again. (An arithmetic coder over mixed contexts, after
// lpaq.)
//
// Rows on people's devices are written this way, so NOTHING HERE MAY CHANGE
// WHAT IS WRITTEN OR READ: a better guess needs a format of its own beside
// this one (FORMAT in packRow.ts). packRow.test.ts holds rows packed by this
// one. All sums are of whole numbers: those come out the same in every browser.

// How far a guess is from even (-2047 to 2047), as a chance of 4096, and back.
const SQUASH_POINTS = [
	1, 2, 3, 6, 10, 16, 27, 45, 73, 120, 194, 310, 488, 747, 1101, 1546, 2047,
	2549, 2994, 3348, 3607, 3785, 3901, 3975, 4022, 4050, 4068, 4079, 4085, 4089,
	4092, 4093, 4094,
];
const SQUASH = new Int16Array(4096);
const STRETCH = new Int16Array(4096);
{
	let from = 0;
	for (let d = -2048; d < 2048; d++) {
		const i = (d >> 7) + 16;
		const w = d & 127;
		const chance =
			(SQUASH_POINTS[i]! * (128 - w) +
				SQUASH_POINTS[Math.min(i + 1, 32)]! * w +
				64) >>
			7;
		SQUASH[d + 2048] = chance;
		for (; from <= chance; from++) {
			STRETCH[from] = d;
		}
	}
	STRETCH.fill(2047, from);
}

// How much one more bit seen changes a guess, by how many it is made of.
const RATES = new Int32Array(1024);
for (let n = 0; n < RATES.length; n++) {
	RATES[n] = Math.floor(65_536 / (Math.min(n, 60) + 1.6));
}

// What has been learned: the chance of a 1 (22 bits) and how many bits that is
// from (10 bits), 16 to a line. A line is a place in the row (a hash of it),
// and what is asked there.
const PROB_BITS = 17;
export const prob = new Int32Array(1 << PROB_BITS);
export const EVEN = -(2 ** 31);
export const LINE = 16;
const LINES_MASK = prob.length - LINE;

// How much each of three guesses is listened to, by what is being told.
export const weights = new Int32Array(32 * 4);
export const EVEN_WEIGHT = 5600;
const MOST_WEIGHT = 100_000;

export const mix = (a: number, b: number) => {
	const h = Math.imul(a ^ (b + 0x9e3779b9 + (a << 6)), 0x2c1b3c6d);
	return h ^ (h >>> 15);
};

export const line = (hash: number) => {
	const h = Math.imul(hash, 0x2c1b3c6d);
	return (h ^ (h >>> 13)) & LINES_MASK;
};

export class PackedRowError extends Error {
	override name = "PackedRowError";
}

export let writing = true;
let low = 0;
let high = -1;
let read = 0;
let bytes: Uint8Array = new Uint8Array(1 << 15);
let at = 0;
let end = 0;
// Bits nobody can guess (the last ones of a fraction) go as they are, on a pile
// of their own: a packed row has it at its end, backwards.
let plain: Uint8Array = new Uint8Array(1 << 13);
let numPlain = 0;

const larger = (b: Uint8Array) => {
	const more = new Uint8Array(b.length * 2);
	more.set(b);
	return more;
};

export const startWriting = () => {
	writing = true;
	low = 0;
	high = -1;
	at = 0;
	numPlain = 0;
};

// What was written, after `before` bytes left free.
export const written = (before: number): Uint8Array<ArrayBuffer> => {
	const numPlainBytes = (numPlain + 7) >> 3;
	const all = new Uint8Array(before + at + 4 + numPlainBytes);
	all.set(bytes.subarray(0, at), before);
	for (let i = 0; i < 4; i++) {
		all[before + at + i] = low >>> (24 - 8 * i);
	}
	for (let i = 0; i < numPlainBytes; i++) {
		all[all.length - 1 - i] = plain[i]!;
	}
	return all;
};

// (`reading`, then `doneReading` whatever happens: the room written in is kept.)
let room = bytes;
export const startReading = (packed: Uint8Array, from: number) => {
	writing = false;
	room = bytes;
	bytes = packed;
	low = 0;
	high = -1;
	read = 0;
	at = from;
	end = packed.length;
	numPlain = 0;
	for (let i = 0; i < 4; i++) {
		read = (read << 8) | (at < end ? bytes[at]! : 0);
		at += 1;
	}
};
export const doneReading = () => {
	bytes = room;
	writing = true;
};

// One bit, with the chance of a 1 of 65536. (Told the bit when writing, tells it
// when reading; as everything below.)
const code = (chance: number, bit: number): number => {
	const range = (high - low) | 0;
	const middle =
		(low +
			Math.imul(range >>> 16, chance) +
			(Math.imul(range & 0xffff, chance) >>> 16)) |
		0;
	if (!writing) {
		bit = read >>> 0 <= middle >>> 0 ? 1 : 0;
	}
	if (bit) {
		high = middle;
	} else {
		low = (middle + 1) | 0;
	}
	while (((low ^ high) & 0xff000000) === 0) {
		if (writing) {
			if (at === bytes.length) {
				bytes = larger(bytes);
			}
			bytes[at] = high >>> 24;
		} else {
			if (at > end + 8) {
				throw new PackedRowError("cut short");
			}
			read = (read << 8) | (at < end ? bytes[at]! : 0);
		}
		at += 1;
		low <<= 8;
		high = (high << 8) | 255;
	}
	return bit;
};

const learn = (slot: number, known: number, bit: number) => {
	const n = known & 1023;
	const p = known >>> 10;
	const now = bit
		? p + ((((4_194_303 - p) >>> 6) * RATES[n]!) >>> 10)
		: p - (((p >>> 6) * RATES[n]!) >>> 10);
	prob[slot] = (now << 10) | (n < 1023 ? n + 1 : n);
};

// A bit guessed from one line.
export const bit1 = (from: number, node: number, bit: number): number => {
	const slot = from + node;
	const known = prob[slot]!;
	const chance = known >>> 16;
	bit = code(chance < 32 ? 32 : chance > 65_504 ? 65_504 : chance, bit);
	learn(slot, known, bit);
	return bit;
};

// A bit guessed from three lines at once, the ones that have been right more
// listened to.
let l0 = 0;
let l1 = 0;
let l2 = 0;
export const ask = (a: number, b: number, c: number) => {
	l0 = a;
	l1 = b;
	l2 = c;
};
const listen = (weight: number, change: number) => {
	const now = weight + ((change + 0x8000) >> 18);
	return now > MOST_WEIGHT
		? MOST_WEIGHT
		: now < -MOST_WEIGHT
			? -MOST_WEIGHT
			: now;
};
export const bit3 = (what: number, node: number, bit: number): number => {
	const s0 = l0 + node;
	const s1 = l1 + node;
	const s2 = l2 + node;
	const k0 = prob[s0]!;
	const k1 = prob[s1]!;
	const k2 = prob[s2]!;
	const t0 = STRETCH[k0 >>> 20]!;
	const t1 = STRETCH[k1 >>> 20]!;
	const t2 = STRETCH[k2 >>> 20]!;
	const w = what << 2;
	const w0 = weights[w]!;
	const w1 = weights[w + 1]!;
	const w2 = weights[w + 2]!;
	const sum = (Math.imul(w0, t0) + Math.imul(w1, t1) + Math.imul(w2, t2)) >> 14;
	const chance = SQUASH[sum > 2047 ? 4095 : sum < -2047 ? 1 : sum + 2048]!;
	bit = code((chance << 4) + 8, bit);
	const wrong = Math.imul((bit << 12) - chance, 10);
	weights[w] = listen(w0, Math.imul(t0, wrong));
	weights[w + 1] = listen(w1, Math.imul(t1, wrong));
	weights[w + 2] = listen(w2, Math.imul(t2, wrong));
	learn(s0, k0, bit);
	learn(s1, k1, bit);
	learn(s2, k2, bit);
	return bit;
};

// Up to 24 bits as they are.
export const plainBits = (value: number, count: number): number => {
	let got = 0;
	for (let i = 0; i < count;) {
		const byte = numPlain >> 3;
		const from = numPlain & 7;
		const some = Math.min(8 - from, count - i);
		const mask = (1 << some) - 1;
		if (writing) {
			if (byte === plain.length) {
				plain = larger(plain);
			}
			if (from === 0) {
				plain[byte] = 0;
			}
			plain[byte]! |= ((value >>> i) & mask) << from;
		} else {
			if (byte >= end) {
				throw new PackedRowError("cut short");
			}
			got |= ((bytes[end - 1 - byte]! >>> from) & mask) << i;
		}
		i += some;
		numPlain += some;
	}
	return writing ? value : got;
};

// One of 2 ** bits things, at most 16.
export const pick = (hash: number, value: number, bits: number): number => {
	const from = line(hash);
	let node = 1;
	for (let i = bits - 1; i >= 0; i--) {
		node = (node << 1) | bit1(from, node, (value >>> i) & 1);
	}
	return node - (1 << bits);
};

// A place in a list of `length`, by `h0`, `h1` and `h2` (hashes, not lines).
export const placeIn = (
	what: number,
	length: number,
	h0: number,
	h1: number,
	h2: number,
	value: number,
): number => {
	let got = 0;
	for (let left = 32 - Math.clz32(length - 1); left > 0;) {
		const some = left > 4 ? ((left - 1) & 3) + 1 : left;
		left -= some;
		const so = got + (left << 16) + 7;
		ask(line(mix(h0, so)), line(mix(h1, so)), line(mix(h2, so)));
		let node = 1;
		for (let i = some - 1; i >= 0; i--) {
			node = (node << 1) | bit3(what, node, (value >>> (left + i)) & 1);
		}
		got = (got << some) | (node - (1 << some));
	}
	if (got >= length) {
		throw new PackedRowError("broken");
	}
	return got;
};

// A whole number from 0 to 2 ** 31, by the lines asked: how many bits it has,
// the first of them guessed, the rest as they are. (Takes two of `what`.)
export const wholeNumber = (what: number, value: number): number => {
	const size = writing ? 32 - Math.clz32(value) : 0;
	let bits = 0;
	while (bit3(what, bits < 15 ? bits : 15, bits < size ? 1 : 0)) {
		bits += 1;
		if (bits > 31) {
			throw new PackedRowError("broken");
		}
	}
	if (bits < 2) {
		return bits;
	}
	const by = bits * 77;
	ask(line(l0 + by + 1), line(l1 + by + 2), line(l2 + by + 3));
	const guessed = bits < 4 ? bits - 1 : 3;
	const left = bits - 1 - guessed;
	let got = 1;
	for (let i = guessed - 1; i >= 0; i--) {
		got = (got << 1) | bit3(what + 1, got, (value >>> (left + i)) & 1);
	}
	if (left > 24) {
		got =
			got * 2 ** (left - 24) +
			plainBits((value >>> 24) & ((1 << (left - 24)) - 1), left - 24);
		return got * 16_777_216 + plainBits(value & 0xffffff, 24);
	}
	return left === 0
		? got
		: got * 2 ** left + plainBits(value & ((1 << left) - 1), left);
};

// The same for one that may be below 0.
export const signedNumber = (
	what: number,
	hash: number,
	value: number,
): number => {
	const below = pick(mix(hash, 71), value < 0 ? 1 : 0, 1);
	const got = wholeNumber(what, below ? -value - 1 : value);
	return below ? -got - 1 : got;
};

// Words, letter by letter from the three before.
export const letters = (text: string): string => {
	let c1 = 0;
	let c2 = 0;
	let c3 = 0;
	let got = "";
	for (let i = 0; ; i++) {
		// (0: that was all. 1: not a plain letter.)
		let letter = 0;
		if (writing && i < text.length) {
			letter = text.charCodeAt(i);
			if (letter < 2 || letter > 127) {
				letter = 1;
			}
		}
		const h1 = 0x5000 + c1;
		const h2 = mix(h1, c2);
		const h3 = mix(h2, c3);
		ask(line(h1), line(h2), line(h3));
		let first = 1;
		for (let j = 6; j >= 4; j--) {
			first = (first << 1) | bit3(1, first, (letter >>> j) & 1);
		}
		ask(line(mix(h1, first)), line(mix(h2, first)), line(mix(h3, first)));
		let last = 1;
		for (let j = 3; j >= 0; j--) {
			last = (last << 1) | bit3(2, last, (letter >>> j) & 1);
		}
		letter = ((first - 8) << 4) | (last - 16);
		if (letter === 0) {
			return writing ? text : got;
		}
		const whole =
			letter === 1 ? plainBits(writing ? text.charCodeAt(i) : 0, 16) : letter;
		if (!writing) {
			got += String.fromCharCode(whole);
		}
		c3 = c2;
		c2 = c1;
		c1 = letter;
	}
};
