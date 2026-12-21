// KEPT BY THE BEAT, AS NUMBERS. What is worked out for a man on a steady
// beat - which way he is turned each 40 ms (see evaluate.ts's yawFrom), the
// way his feet go each 50 (stepWayAt) - and asked again and again, kept in
// rows of plain numbers a stretch of beats long: no object made for any of
// it, found again by its beat, not looked up by a key in a map.
//
// While a part of the game is staged (see keepingAll), all of it is kept:
// the staging asks of every man from one end of the part to the other, and
// back again, and each beat let go of is worked out all over again from the
// moment it was settled at (see yawSince) - most of the time it took. It
// goes with the part. Played on the page, only the last few stretches are
// kept (`most`), the oldest let go as another is wanted: the game is
// watched one way, on through it. (The same either way: only what is
// worked out again differs, never what it comes to.)

// Beats a stretch (a whole number of them a beat in a stretch: b >> SPAN_BITS,
// b & (SPAN - 1) - a beat from before the tip too).
const SPAN_BITS = 8;
const SPAN = 1 << SPAN_BITS;

let keepAll = false;
// Everything kept while `f` stages a part (see director.ts's compileStaged,
// starts.ts's startsOf).
export const keepingAll = <T>(f: () => T): T => {
	const was = keepAll;
	keepAll = true;
	try {
		return f();
	} finally {
		keepAll = was;
	}
};

type Row = Float64Array | Int8Array;
// (A small whole number - from -127 to 127 - kept in a byte: `small`. None
// kept there reads NaN, either way.)
const NONE_SMALL = -128;
// (No stretch looked at yet: a whole number no stretch is - b >> SPAN_BITS
// is far under it - not NaN. The last one looked at is asked for on every
// read, in code compiled for whole numbers: each new grid starting on a NaN
// threw that code away, and everybody's it was built into.)
const NO_STRETCH = 0x7fffffff;

export class BeatGrid {
	private readonly rows = new Map<number, Row>();
	private lastAt = NO_STRETCH;
	private last: Row | undefined;
	// (Anything off the beat - none expected - or past the reach of a whole
	// number in 32 bits: kept as asked, all the same.)
	private off: Map<number, number> | undefined;
	private readonly width: number;
	private readonly most: number;
	private readonly small: boolean;
	// `width` numbers a beat; `most` stretches kept, played on the page.
	constructor(width: number, most: number, small = false) {
		this.width = width;
		this.most = most;
		this.small = small;
	}
	private rowOf(s: number, make: boolean): Row | undefined {
		if (s === this.lastAt) {
			return this.last;
		}
		let row = this.rows.get(s);
		if (!row) {
			if (!make) {
				return undefined;
			}
			row = this.small
				? new Int8Array(SPAN * this.width).fill(NONE_SMALL)
				: new Float64Array(SPAN * this.width).fill(Number.NaN);
			this.rows.set(s, row);
			if (!keepAll) {
				while (this.rows.size > this.most) {
					const old = this.rows.keys().next().value!;
					this.rows.delete(old);
					if (old === this.lastAt) {
						this.lastAt = NO_STRETCH;
						this.last = undefined;
					}
				}
			}
		}
		this.lastAt = s;
		this.last = row;
		return row;
	}
	// Kept at beat `b` (a whole number), slot `i`: NaN if not.
	get(b: number, i = 0): number {
		if ((b | 0) !== b) {
			return this.off?.get(b * this.width + i) ?? Number.NaN;
		}
		const row = this.rowOf(b >> SPAN_BITS, false);
		if (!row) {
			return Number.NaN;
		}
		const v = row[(b & (SPAN - 1)) * this.width + i]!;
		return this.small && v === NONE_SMALL ? Number.NaN : v;
	}
	set(b: number, i: number, v: number): void {
		if ((b | 0) !== b) {
			(this.off ??= new Map()).set(b * this.width + i, v);
			return;
		}
		this.rowOf(b >> SPAN_BITS, true)![(b & (SPAN - 1)) * this.width + i] = v;
	}
}
