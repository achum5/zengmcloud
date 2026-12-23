import { roomNow } from "../../common/roomClock.ts";

// THE ID OF A NEWS EVENT IN A SHARED LEAGUE.
//
// Everywhere else an event's id is the last one plus one, and events are the
// one numbered store that anybody's ordinary move adds to: two league mates
// each making a move at the same moment both had the same last one, so both
// events were saved under one id. The second to arrive replaced the first in
// the news, and the first trade's players (whose transactions point at the
// event by its id) linked to somebody else's trade.
//
// So in a shared league the id comes from the time, the same on every device
// (roomNow), and a random part: still a number that only goes up on a device,
// and across devices to the millisecond, as everything that reads ids for
// their order needs. With 4,096 to a millisecond they stay exact numbers until
// the 2090s.
const SINCE = Date.UTC(2026, 0, 1);
const PER_MS = 4096;

export const roomEventId = (last: number) =>
	// (Past the last one, whoever's clock it was made by. The random part is
	// there too, as two devices can have the same last one.)
	Math.max((roomNow() - SINCE) * PER_MS, last + 1) +
	// (Not Math.random, which a game played out by the clock seeds.)
	(crypto.getRandomValues(new Uint32Array(1))[0]! % PER_MS);
