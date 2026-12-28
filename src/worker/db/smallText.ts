// TEXT KEPT SMALL, packed and opened at once (no waiting on anything, unlike
// CompressionStream), for rows folded up in memory (foldedRows.ts).
//
// The layout is LZ4's: what has been said before is a step back and a length.
// A row on its own is too short to have said much before, so it is packed as
// though it came after `like`, another row of its kind: the names of a stats
// row's 80 fields are then a few bytes. Opening takes the same `like`.

const HASH_BITS = 12;
const MIN_MATCH = 4;
// (A step back is written in two bytes.)
const FARTHEST = 0xffff;
// The longest `like` taken note of.
export const LIKE_BYTES = 16_384;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export type Like = {
	bytes: Uint8Array;
	// Where each hash was last seen in `bytes`, + 1.
	seen: Int32Array;
};

const hashAt = (b: Uint8Array, i: number) =>
	Math.imul(
		b[i]! | (b[i + 1]! << 8) | (b[i + 2]! << 16) | (b[i + 3]! << 24),
		2654435761,
	) >>>
	(32 - HASH_BITS);

export const likeOf = (text: string): Like => {
	const bytes = encoder.encode(text).slice(0, LIKE_BYTES);
	const seen = new Int32Array(1 << HASH_BITS);
	for (let i = 0; i + MIN_MATCH <= bytes.length; i++) {
		seen[hashAt(bytes, i)] = i + 1;
	}
	return { bytes, seen };
};

// Room worked in, kept from one row to the next.
const seen = new Int32Array(1 << HASH_BITS);
let from = new Uint8Array(0);
let to = new Uint8Array(0);
const roomFor = (room: Uint8Array<ArrayBuffer>, n: number) =>
	room.length >= n ? room : new Uint8Array(Math.max(n, 65_536));

export const packText = (text: string, like: Like): Uint8Array => {
	const start = like.bytes.length;
	from = roomFor(from, start + text.length * 3);
	from.set(like.bytes);
	const end = start + encoder.encodeInto(text, from.subarray(start)).written;
	const n = end - start;
	to = roomFor(to, n + Math.ceil(n / 255) + 32);
	seen.set(like.seen);
	const b = from;
	const out = to;

	// (The first four bytes: how long it is opened.)
	out[0] = n & 255;
	out[1] = (n >>> 8) & 255;
	out[2] = (n >>> 16) & 255;
	out[3] = n >>> 24;
	let o = 4;

	let literals = start;
	let i = start;
	let missed = 0;
	while (true) {
		// The next place that says what was said before, and for how long.
		let at = 0;
		let len = 0;
		while (i + MIN_MATCH <= end) {
			const h = hashAt(b, i);
			at = seen[h]! - 1;
			seen[h] = i + 1;
			if (
				at >= 0 &&
				i - at <= FARTHEST &&
				b[at] === b[i] &&
				b[at + 1] === b[i + 1] &&
				b[at + 2] === b[i + 2] &&
				b[at + 3] === b[i + 3]
			) {
				len = MIN_MATCH;
				while (i + len < end && b[at + len] === b[i + len]) {
					len += 1;
				}
				break;
			}
			// (Nothing for a while: looked for less often.)
			missed += 1;
			i += 1 + (missed >>> 6);
		}

		// What is new up to there, then the step back and its length. One that
		// doesn't fit its half byte goes on in bytes of 255.
		const count = (len > 0 ? i : end) - literals;
		const more = len > 0 ? len - MIN_MATCH : 0;
		out[o++] = ((count < 15 ? count : 15) << 4) | (more < 15 ? more : 15);
		if (count >= 15) {
			let rest = count - 15;
			for (; rest >= 255; rest -= 255) {
				out[o++] = 255;
			}
			out[o++] = rest;
		}
		for (let k = 0; k < count; k++) {
			out[o++] = b[literals + k]!;
		}
		if (len === 0) {
			return out.slice(0, o);
		}
		const back = i - at;
		out[o++] = back & 255;
		out[o++] = back >>> 8;
		if (more >= 15) {
			let rest = more - 15;
			for (; rest >= 255; rest -= 255) {
				out[o++] = 255;
			}
			out[o++] = rest;
		}
		if (i + 2 + MIN_MATCH <= end) {
			seen[hashAt(b, i + 2)] = i + 3;
		}
		missed = 0;
		i += len;
		literals = i;
	}
};

// (`like`: the bytes of the one it was packed with.)
export const openText = (packed: Uint8Array, like: Uint8Array): string => {
	const n =
		(packed[0]! |
			(packed[1]! << 8) |
			(packed[2]! << 16) |
			(packed[3]! << 24)) >>>
		0;
	const start = like.length;
	from = roomFor(from, start + n);
	from.set(like);
	const end = start + n;
	let i = 4;
	let o = start;
	while (i < packed.length) {
		const token = packed[i++]!;
		let count = token >>> 4;
		if (count === 15) {
			let more;
			do {
				more = packed[i++]!;
				count += more;
			} while (more === 255);
		}
		for (let k = 0; k < count; k++) {
			from[o++] = packed[i++]!;
		}
		if (i >= packed.length) {
			break;
		}
		const at = o - (packed[i]! | (packed[i + 1]! << 8));
		i += 2;
		let len = token & 15;
		if (len === 15) {
			let more;
			do {
				more = packed[i++]!;
				len += more;
			} while (more === 255);
		}
		len += MIN_MATCH;
		for (let k = 0; k < len; k++) {
			from[o++] = from[at + k]!;
		}
	}
	if (o !== end) {
		throw new Error(`Opened ${o - start} bytes of ${n}`);
	}
	return decoder.decode(from.subarray(start, end));
};
