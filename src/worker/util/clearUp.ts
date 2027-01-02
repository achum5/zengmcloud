import {
	clearsThrough,
	needsClearing,
	type Clearing,
} from "../../common/clearUp.ts";

// WHAT SIMMING LEAVES BEHIND, CLEARED UP. Safari clears a worker's memory up
// only as the worker makes more, and the league's makes next to nothing once
// its simming is done. What the last days left (two weeks simmed in a new league:
// half of the 90 MB it held) then stays for as long as its user looks at the
// league or watches a game - on a phone, out of the memory the 3D has.
//
// So once its work is done it is made to: soon after, and again once the sim's
// compiled code is old enough to go too (Safari lets go of code not run for a
// minute, at a clear-up through all of it). And as a phone begins on a 3D game
// (see Court3D.tsx).
const AFTER_MS = [3000, 70_000];

let timers: ReturnType<typeof setTimeout>[] = [];
let under: Clearing | undefined;

export const clearUpNow = () => {
	under?.stop();
	under = clearsThrough();
	return under.done;
};

// (`busy`: its work begun, or done - see lock.ts.)
export const clearUpAfter = (busy: boolean) => {
	for (const timer of timers) {
		clearTimeout(timer);
	}
	timers = [];
	under?.stop();
	under = undefined;
	if (!busy && needsClearing()) {
		timers = AFTER_MS.map((ms) => setTimeout(clearUpNow, ms));
	}
};
