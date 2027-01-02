// WHO HAS THE BALL ON THE WAY TO IT, AS THE GAME SAYS. The realistic sim decides
// every pass of a trip: its line has each man who had it, and the clock as he got
// it (`touches` in the sim's PlayByPlayLogger.ts). Here they are as the floor lays
// them: in tenths from when it begins - the man it begins with first - at the same
// time before the end of it as in the game, or, begun later than the sim's trip
// did, all of them that much closer together.

export type Touches = readonly (readonly [pid: number, clock: number])[];
// (And two of theirs whose men trade them on the way, and the clock as they do.)
export type Switched = readonly [man: number, other: number, clock: number];

// (From one man's catch to the next one's, tenths: the pass on its way, and a
// moment in his hands. And so long the last has it at least.)
const APART = 4;
const LAST = 2;

export const saidTouches = (
	{ touches, clock }: { touches: Touches; clock: number },
	{
		holder,
		ender,
		n,
		caught,
	}: {
		// Who has it as it begins, and as it ends, how long it is, and the first
		// moment anybody can have it off a throw-in, where he is to throw it in.
		holder: number;
		ender: number;
		n: number;
		caught?: number;
	},
): { pid: number; at: number }[] | undefined => {
	if (touches.at(-1)?.[0] !== ender) {
		return undefined;
	}
	// (Begun with the ball in somebody else's hands than the game has it: he is
	// one of those on its way, or it goes from him to the first of them.)
	const from =
		caught === undefined ? touches.findIndex(([pid]) => pid === holder) : -1;
	const rest = touches.slice(from + 1);
	const first = caught ?? APART;
	const before = (k: number) => 10 * (rest[k]![1] - clock);
	const long = rest.length > 0 ? before(0) : 0;
	const pace = long > n - first ? Math.max(0, n - first) / long : 1;
	const men = rest.map(([pid], k) => ({ pid, at: n - before(k) * pace }));
	// (Too many for the time there is: one the ball went to and came back from
	// was not in it, nor one it could have gone past.)
	while (first + (men.length - 1) * APART > n - LAST && men.length > 1) {
		let k = 0;
		for (let j = 1; j < men.length - 1; j++) {
			if (men[j + 1]!.at - men[j]!.at < men[k + 1]!.at - men[k]!.at) {
				k = j;
			}
		}
		const had = k > 0 ? men[k - 1]!.pid : holder;
		men.splice(k, men[k + 1]!.pid === had ? 2 : 1);
	}
	if (
		(men.at(-1)?.pid ?? holder) !== ender ||
		(caught !== undefined && men.length === 0)
	) {
		return undefined;
	}
	// (No sooner than each can have it off the one before him, nor later than
	// leaves the rest of them time.)
	for (const [k, man] of men.entries()) {
		man.at = Math.max(man.at, k > 0 ? men[k - 1]!.at + APART : first);
	}
	for (let k = men.length - 1, by = n - LAST; k >= 0; k--, by -= APART) {
		men[k]!.at = Math.min(men[k]!.at, by);
	}
	return [{ pid: holder, at: 0 }, ...men];
};
