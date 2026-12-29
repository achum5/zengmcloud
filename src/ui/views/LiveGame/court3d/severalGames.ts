import { qualityHere } from "./quality.ts";
import { coarseHere } from "./here.ts";
import { makeTrial } from "./trial.ts";

// SEVERAL 3D GAMES AT ONCE ON A PAGE (the owner, 2026-12-22). They are drawn
// on one card, each on a canvas of its own (see gpu/turns.ts), their men
// worked out in turns (see poseBeat.ts), and on a phone each is built before
// any of them comes up (see buildFirst.ts) and drawn at the plainest step
// (see detail.ts).
//
// On a phone, two at most - and on trial: only on one that asks for it, by
// the log it is judged by (Global Settings). Everywhere else on a phone, one.
export const twoGames = makeTrial("court3dTwoGames", "court3dNoRoomSeveral");
const PHONE_MOST = 2;
const COMPUTER_MOST = 4;

// How many 3D courts a page may have up at once on this device.
// (One, where none is built before it is asked for: see quality.ts.)
export const gamesAtOnce = (): number =>
	!qualityHere().ahead
		? 1
		: coarseHere()
			? twoGames.now()
				? PHONE_MOST
				: 1
			: COMPUTER_MOST;
