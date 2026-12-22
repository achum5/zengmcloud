import type { Sample } from "./stepper.ts";

// A MAN'S STEPS, as he is stepped through a part of a game (see stepper.ts):
// when, where and how fast, in rows of numbers - not an object a step. Ten
// men twenty times a second, all of a part's held till each man's are laid
// as runs, they were 10 MB of what a builder held at the most it ever does,
// and as objects near twice the numbers in them.
const PIECE_BITS = 8;
const PIECE = 1 << PIECE_BITS;
const EACH = 5;

export class StepRows {
	n = 0;
	// The last one, as it was put in.
	last: Sample | undefined = undefined;
	// (Which was found last: see loop.ts's sampleAt.)
	seen = -1;
	private readonly pieces: Float64Array[] = [];

	push(q: Sample): void {
		const k = this.n++;
		const j = (k & (PIECE - 1)) * EACH;
		if (j === 0) {
			this.pieces.push(new Float64Array(PIECE * EACH));
		}
		const p = this.pieces[k >> PIECE_BITS]!;
		p[j] = q.t;
		p[j + 1] = q.x;
		p[j + 2] = q.y;
		p[j + 3] = q.vx;
		p[j + 4] = q.vy;
		this.last = q;
	}

	t(k: number): number {
		return this.pieces[k >> PIECE_BITS]![(k & (PIECE - 1)) * EACH]!;
	}

	// The k'th, into `out`.
	read(k: number, out: Sample): Sample {
		const p = this.pieces[k >> PIECE_BITS]!;
		const j = (k & (PIECE - 1)) * EACH;
		out.t = p[j]!;
		out.x = p[j + 1]!;
		out.y = p[j + 2]!;
		out.vx = p[j + 3]!;
		out.vy = p[j + 4]!;
		return out;
	}

	// Which he was on at t: the last not after it, -1 before the first.
	at(t: number): number {
		let lo = 0;
		let hi = this.n;
		while (lo < hi) {
			const mid = (lo + hi) >> 1;
			if (this.t(mid) <= t) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo - 1;
	}

	// All of them, each of its own.
	list(): Sample[] {
		const out: Sample[] = [];
		for (let k = 0; k < this.n; k++) {
			out.push(this.read(k, { t: 0, x: 0, y: 0, vx: 0, vy: 0 }));
		}
		return out;
	}
}
