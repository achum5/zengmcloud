// THE SAME LIST SENT EVERY FRAME, ONLY AS FAR AS IT HAS MOVED ON. Most of what
// a frame tells the card is a few long lists of numbers - every man's bones,
// his light, his paint - written afresh each frame, half of it as it was and
// the rest a little way on. Sent whole, that was half a megabyte a frame from
// the court's thread to the page, thirty a second, each of them the browser's
// to clear up after on both sides.
//
// So both ends keep the list as the last frame left it, and a BLOCK of its
// numbers at a time only what has changed is sent: nothing, if none of it has;
// how far each has gone, in two bytes - a whole number of steps of 1 in STEPS,
// from what was a whole number of them too, so whole numbers stay whole and
// nothing adds up from frame to frame; or, gone further than that holds,
// themselves. (In as little time as it can be: once through, on every frame of
// a phone's - 0.3 ms for all of a frame's in a cloud browser, against 2.6 for
// one that measured each block first and sent a quarter less. The court's end of it
// is worked out four numbers at a time since: quickFollow.ts.)
export const BLOCK = 32;
// (A hundredth of a millimeter where they are feet; and so far a frame at the
// most.)
export const STEPS = 32768;
const STEP = 1 / STEPS;
const FAR = 32767;
// (Those that can be told in steps: nothing, or of a size between these - as
// they are written, the sign left out. Whole numbers written as such in among
// them are of no such size: only ever themselves.)
const SMALL = 0x20000000;
const LARGE = 0x47000000;

// How a block came.
const AS_IT_WAS = 0;
const MOVED = 1;
const THEMSELVES = 2;

// The list as the last frame left it: at the court's end as it was written
// (`i`), at the page's as it is to be read (`f`), at both in steps - `n` of it
// known.
export type Kept = {
	f: Float32Array<ArrayBuffer>;
	i: Int32Array<ArrayBuffer>;
	steps: Int32Array<ArrayBuffer>;
	n: number;
};
export const makeKept = (): Kept => {
	const i = new Int32Array(0);
	return { f: new Float32Array(i.buffer), i, steps: new Int32Array(0), n: 0 };
};
const roomFor = (k: Kept, n: number) => {
	if (k.f.length >= n) {
		return;
	}
	const more = (was: Int32Array) => {
		const now = new Int32Array(Math.ceil((n * 1.25) / BLOCK) * BLOCK);
		now.set(was);
		return now;
	};
	k.i = more(k.i);
	k.f = new Float32Array(k.i.buffer);
	k.steps = more(k.steps);
};
// (A frame's words, as each kind of number.)
export type Views = {
	i: Int32Array;
	f: Float32Array;
	b: Int8Array;
	s: Int16Array;
};
export const viewsOf = (buffer: ArrayBufferLike): Views => ({
	i: new Int32Array(buffer),
	f: new Float32Array(buffer),
	b: new Int8Array(buffer),
	s: new Int16Array(buffer),
});

// The whole of it, as it is (`n` numbers at `at`).
export const keepWhole = (k: Kept, w: Views, at: number, n: number) => {
	roomFor(k, n);
	const { f, i, steps } = k;
	i.set(w.i.subarray(at, at + n));
	for (let j = 0; j < n; j++) {
		steps[j] = Math.floor(f[j]! * STEPS + 0.5);
	}
	k.n = n;
};

const blocksOf = (n: number) => Math.ceil(n / BLOCK);
const howsOf = (n: number) => (blocksOf(n) + 3) >> 2;
// (The most room it can take.)
export const mostWords = (n: number) => howsOf(n) + n;

// `n` numbers of `list` written at `at`, as far as they have moved on. (Where
// what comes after goes.)
export const putMoved = (
	k: Kept,
	list: Float32Array,
	n: number,
	w: Views,
	at: number,
): number => {
	roomFor(k, n);
	const { i, steps } = k;
	const { i: I, b: B, s: S } = w;
	const listI = new Int32Array(list.buffer, list.byteOffset, n);
	const hows = at * 4;
	let to = at + howsOf(n);
	for (let from = 0, block = 0; from < n; from += BLOCK, block++) {
		const end = from + BLOCK < n ? from + BLOCK : n;
		const known = end <= k.n;
		let j = from;
		if (known) {
			while (j < end && listI[j] === i[j]) {
				j++;
			}
			if (j === end) {
				B[hows + block] = AS_IT_WAS;
				continue;
			}
		}
		// (Written in steps as it goes: found to be too far or of no such size,
		// all of it written over with the numbers themselves.)
		const first = to * 2 - from;
		let fits = known ? 1 : 0;
		for (j = from; j < end; j++) {
			const as = listI[j]!;
			const size = as & 0x7fffffff;
			const now = Math.floor(list[j]! * STEPS + 0.5) | 0;
			const by = (now - steps[j]!) | 0;
			fits &=
				((size === 0 ? 1 : 0) | (size > SMALL && size < LARGE ? 1 : 0)) &
				(by <= FAR && by >= -FAR ? 1 : 0);
			S[first + j] = by;
			i[j] = as;
			steps[j] = now;
		}
		if (fits === 1) {
			B[hows + block] = MOVED;
			to += (end - from + 1) >> 1;
		} else {
			B[hows + block] = THEMSELVES;
			for (j = from; j < end; j++) {
				I[to + j - from] = i[j]!;
			}
			to += end - from;
		}
	}
	k.n = Math.max(k.n, n);
	return to;
};

// The same read at the other end: kept (`k.f`, as it is to be now). (Where what
// comes after is.)
export const readMoved = (k: Kept, w: Views, at: number, n: number): number => {
	roomFor(k, n);
	const { f, i, steps } = k;
	const { i: I, b: B, s: S } = w;
	const hows = at * 4;
	let to = at + howsOf(n);
	for (let from = 0, block = 0; from < n; from += BLOCK, block++) {
		const how = B[hows + block]!;
		if (how === AS_IT_WAS) {
			continue;
		}
		const end = from + BLOCK < n ? from + BLOCK : n;
		if (how === MOVED) {
			const first = to * 2 - from;
			for (let j = from; j < end; j++) {
				const now = (steps[j]! + S[first + j]!) | 0;
				steps[j] = now;
				f[j] = now * STEP;
			}
			to += (end - from + 1) >> 1;
		} else {
			for (let j = from; j < end; j++) {
				i[j] = I[to + j - from]!;
				steps[j] = Math.floor(f[j]! * STEPS + 0.5) | 0;
			}
			to += end - from;
		}
	}
	k.n = Math.max(k.n, n);
	return to;
};

// (Not while the court has hardly a frame in hand (`on`): each sent as any
// other then, the time it takes to see what has moved better spent on the next
// frame - and followed from the start again after.)
//
// WHICH LISTS: those sent again and again, by the list itself (the court writes
// each frame's in the one it has) - from the second time on, each a place of
// its own in as many as are kept at both ends; the one longest not sent let go
// of for a new one.
export const PLACES = 24;
// (Shorter than this, not worth it; longer, a game's start.)
const LEAST_NUMBERS = 1024;
const MOST_NUMBERS = 1 << 18;
export type Followed<K = Kept> = {
	// The place of a list about to be sent (`begins`: whole, and kept from now
	// on) - none: sent as any other.
	placeOf: (
		list: ArrayBufferView,
		n: number,
	) => { place: number; kept: K; begins: boolean } | undefined;
};
// (`make`: what a list is kept in at this end - see quickFollow.ts.)
export const makeFollowed = <K>(
	on: () => boolean,
	make: () => K,
): Followed<K> => {
	type One = { place: number; at: number };
	const known = new WeakMap<object, One>();
	let places: (One | undefined)[] = [];
	const kept: K[] = [];
	let turn = 0;
	return {
		placeOf: (list, n) => {
			if (n < LEAST_NUMBERS || n > MOST_NUMBERS) {
				return undefined;
			}
			if (!on()) {
				places = [];
				return undefined;
			}
			turn += 1;
			const one = known.get(list);
			if (!one) {
				known.set(list, { place: -1, at: turn });
				return undefined;
			}
			one.at = turn;
			if (one.place >= 0 && places[one.place] === one) {
				return { place: one.place, kept: kept[one.place]!, begins: false };
			}
			let place = 0;
			if (places.length < PLACES) {
				place = places.length;
			} else {
				for (const [k, p] of places.entries()) {
					if (p!.at < places[place]!.at) {
						place = k;
					}
				}
			}
			one.place = place;
			places[place] = one;
			return { place, kept: (kept[place] ??= make()), begins: true };
		},
	};
};
