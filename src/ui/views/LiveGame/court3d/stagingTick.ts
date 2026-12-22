import { clearUp, TIDY_BUILDER } from "./clearUp.ts";

// A WORKER STAGING A GAME SAYS, EVERY SECOND OR SO, THAT IT IS STILL AT IT
// (see stager.ts) - so the page waiting on it can tell a phone slowly
// working through a whole game from a worker the phone has put down for
// the memory it took (which says nothing as it goes: the page was left on
// the warm-ups for good). Called through the work; nothing comes of it but
// the word, and it changes nothing staged.
let hook: (() => void) | undefined;
let last = 0;
let n = 0;
const EVERY_MS = 1000;

export const setStagingTick = (f: (() => void) | undefined) => {
	hook = f;
	last = 0;
	n = 0;
};

// From a loop gone round many times: the clock looked at only so often.
export const stagingTick = () => {
	if (hook && (++n & 255) === 0) {
		stagingBeat();
	}
};

// Between longer pieces of the work.
export const stagingBeat = () => {
	if (!hook) {
		return;
	}
	const now = Date.now();
	if (now - last >= EVERY_MS) {
		last = now;
		hook();
		if (tidy) {
			clearUp(TIDY_BUILDER);
		}
	}
};

// A builder beside a picture clears up as it goes (see clearUp.ts): each
// second or so, between the longer pieces of the work, where most of what the
// last one used is done with. (One with no picture beside it has the room, and
// goes on a few percent quicker without.)
let tidy = false;
export const tidyAsItGoes = (on: boolean) => {
	tidy = on;
};

// WHAT A WORKER STAGING A PIECE OF A GAME CAN TELL BEFORE IT IS DONE: the
// director as he stands once the piece's lines are gone through, before
// its finish (see director.ts's HANDED ON) - all the next piece needs, so a
// second builder goes on into it while this one finishes (see stageCourt.ts
// SIDE BY SIDE). Told as it is had; nothing staged changes for it.
let early: ((value: unknown) => void) | undefined;
export const setStagedEarly = (f: ((value: unknown) => void) | undefined) => {
	early = f;
};
export const stagedEarly = (value: unknown) => {
	early?.(value);
};
