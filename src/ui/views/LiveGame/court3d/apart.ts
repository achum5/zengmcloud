// A PIECE OF A LONG FUNCTION'S WORK, in a function of its own - called there
// and then, the very same work in the very same order.
//
// The script engine compiles a function whole: a little at first, and again,
// properly, once it is run enough - and what that takes grows with the
// function's length times all it keeps in hand. The builder's longest (the
// possession engine's `decide`, the floor's `spliceFloor`, thousands of
// lines each) took 100 MB and 50 MB for a moment as they were compiled, and
// a sixth of a second of the builder's: a phone's tab at its fullest, for
// memory nobody was using (JavaScriptCore, 2026-12-22). With their longest
// blocks each a function of its own, those are compiled one at a time, a few
// megabytes each, and run as quickly.
export const apart = (work: () => void): void => {
	work();
};

// ... and one that may be the last of what it is in: true, and the loop round
// it goes on to its next, or the function it is in is done.
export const apartDone = (work: () => boolean): boolean => work();
