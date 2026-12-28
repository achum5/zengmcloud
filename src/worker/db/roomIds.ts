import { roomNow } from "../../common/roomClock.ts";

// THE NUMBER OF SOMETHING NEW IN A SHARED LEAGUE.
//
// Everywhere else it is the last one's plus one. Two devices adding something at
// the same moment have the same last one, so both got the same number, and the
// second to arrive replaced the first: a trade's players linked to somebody
// else's trade, one of two big games on the same night was missing from the
// Statistical Feats, one school's walk-on was another school's.
//
// (Teams' seasons, their stats and draft picks are told apart by whose they are:
// RECONCILE_BY_IDENTITY in sync/changeset.ts. The schedule is made by whoever is
// in charge of simming.)

// NEWS EVENTS AND STATISTICAL FEATS, which nobody sees the number of. It comes
// from the time, the same on every device (roomNow), and a random part: still a
// number that only goes up on a device, and across devices to the millisecond,
// as everything that reads ids for their order needs. With 4,096 to a
// millisecond they stay exact numbers until the 2090s.
const SINCE = Date.UTC(2026, 0, 1);
const PER_MS = 4096;

// (Not Math.random, which a game played out by the clock seeds.)
const random = (below: number) =>
	crypto.getRandomValues(new Uint32Array(1))[0]! % below;

export const roomTimeId = (last: number) =>
	// (Past the last one, whoever's clock it was made by. The random part is
	// there too, as two devices can have the same last one.)
	Math.max((roomNow() - SINCE) * PER_MS, last + 1) + random(PER_MS);

// PLAYERS, whose number is in links and seeds what is drawn for them, and so
// stays small. A day's sim or a new phase counts on as ever: the room takes one
// device's or the other's, never both. Anything else - the walk-on a school
// needs for the game about to be played here - leaves a gap first, of a random
// size, past what a day adds.
const GAP = 2000;
const GAPS = 10_000;
let given: number | undefined;

export const roomPid = (last: number, advancing: boolean) => {
	// (Counts on from the last one that was given here.)
	const gap = advancing || last === given ? 0 : GAP + random(GAPS);
	given = last + 1 + gap;
	return given;
};
