// THE NEXT PLAY MADE READY OVER THE WHOLE OF THIS ONE. Everybody where the
// picture cuts to next is a few hundred pieces of work (see scene.ts's
// cutAhead), done between the frames before the cut: half a second of a phone's
// time in all. In the last second and a half, that was a third more work in
// every frame of it than a phone had time for: the pictures it had in hand ran
// out, and some were missed just before each cut (Alex's iPhone, 12-26). From
// near the start of the play before, it is a ms or two a frame.
//
// And an even share of the WORK, not of the pieces: the first of them - what
// each man is doing there, and how he came to it - take many times as long as
// those that go on from them, a third of all the work in the first tenth. So
// each is asked for as its turn comes, by how long those of the plays before
// took, in as many bits as this.
const BITS = 24;
// (Learned a play at a time: so much of it from the last. And a piece that took
// far longer than any does - the thread held up by something else - no more
// than this, ms.)
const LEARNED = 0.4;
const PIECE_MOST_MS = 20;

export type Worth = {
	// How much of the work is done with the first `i` of `n` pieces (0 to 1).
	upTo: (i: number, n: number) => number;
	learn: (spent: Float64Array) => void;
};
export const makeWorth = (): Worth => {
	const worth = new Float64Array(BITS).fill(1 / BITS);
	return {
		upTo: (i, n) => {
			const at = Math.min(1, i / Math.max(1, n)) * BITS;
			let sum = 0;
			for (let b = 0; b < at; b++) {
				sum += worth[b]! * Math.min(1, at - b);
			}
			return Math.min(1, sum);
		},
		learn: (spent) => {
			const all = spent.reduce((sum, ms) => sum + ms, 0);
			if (all > 0) {
				for (const [b, ms] of spent.entries()) {
					worth[b]! += (ms / all - worth[b]!) * LEARNED;
				}
			}
		},
	};
};

// A place made ready: `left` of its pieces still to do, `asked` for so far.
export type Ready = {
	pieces: readonly (() => void)[];
	asked: number;
	left: number;
	// (How much of the work is to be done by now, 0 to 1.)
	due: number;
	// (How long they took, a bit each: ms.)
	spent: Float64Array;
};
export const makeReady = (pieces: readonly (() => void)[]): Ready => ({
	pieces,
	asked: 0,
	left: pieces.length,
	due: 0,
	spent: new Float64Array(BITS),
});
// THOSE WHOSE TURN HAS COME, asked for one by one - once a frame, with `frames`
// to go till all of it is wanted (Infinity: not known - all of them, whenever
// there is time): an even share of what is left over the frames that are left,
// so with frames slower than they were, a little more in each from here on -
// not all there would have been by now at once.
export const askReady = (
	ready: Ready,
	frames: number,
	worth: Worth,
	ask: (piece: () => void) => void,
): void => {
	const n = ready.pieces.length;
	ready.due =
		frames > 1 && frames < Infinity ? ready.due + (1 - ready.due) / frames : 1;
	while (
		ready.asked < n &&
		(ready.due >= 1 || worth.upTo(ready.asked, n) < ready.due)
	) {
		const i = ready.asked++;
		ask(() => {
			const from = performance.now();
			ready.pieces[i]!();
			ready.spent[Math.floor((i / n) * BITS)]! += Math.min(
				PIECE_MOST_MS,
				performance.now() - from,
			);
			ready.left -= 1;
			if (ready.left === 0) {
				worth.learn(ready.spent);
			}
		});
	}
};
