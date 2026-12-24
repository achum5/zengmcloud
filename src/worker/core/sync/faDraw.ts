// WHO GETS WHOM on a day of free agency in a league with a server of its own,
// worked out from everybody's boards at once.
//
// Each team goes after the first on its board. Whoever several are after is
// drawn for, by their odds (common/faOffers.ts), and a team that loses goes
// after its next one, also where another team has him in hand already: that one
// is then drawn for among all of them. So nobody loses their second choice for
// having tried for their first, and there is nothing to gain by ranking players
// in any other order than one wants them.

import { faPoints, faWeight } from "../../../common/faOffers.ts";

export type Want = {
	pid: number;
	// His mood toward the team, and his price before it.
	mood: number;
	normal: number;
};
export type Claim<W extends Want = Want> = { want: W; amount: number };

export type TeamAfter<W extends Want = Want> = {
	tid: number;
	// How many it can sign.
	places: number;
	// Best first.
	wants: W[];
	// What it pays him on top of the ones in hand. (Undefined: it can't.)
	pays: (want: W, inHand: Claim<W>[]) => number | undefined;
};

export type Drawn<W extends Want = Want> = {
	pid: number;
	// Everybody who went after him, in the order they did.
	after: (Claim<W> & { tid: number; weight: number })[];
	winner: number;
};

export const drawFreeAgents = <W extends Want>(
	teams: TeamAfter<W>[],
	random: () => number = Math.random,
): Drawn<W>[] => {
	const drawn = new Map<number, Drawn<W>>();
	const inHand = new Map(teams.map(({ tid }) => [tid, [] as Claim<W>[]]));
	const waiting = [...teams];
	while (waiting.length > 0) {
		const team = waiting.shift()!;
		const { tid, places, wants, pays } = team;
		const mine = inHand.get(tid)!;
		if (mine.length >= places) {
			continue;
		}
		let claim: Claim<W> | undefined;
		for (const want of wants) {
			if (drawn.get(want.pid)?.after.some((other) => other.tid === tid)) {
				// (In hand, or lost.)
				continue;
			}
			const amount = pays(want, mine);
			if (amount !== undefined) {
				claim = { want, amount };
				break;
			}
		}
		if (!claim) {
			continue;
		}
		const { want, amount } = claim;
		const weight = faWeight(faPoints(want.mood, want.normal, amount));
		const draw = drawn.get(want.pid);
		waiting.push(team);
		if (!draw) {
			drawn.set(want.pid, {
				pid: want.pid,
				after: [{ ...claim, tid, weight }],
				winner: tid,
			});
			mine.push(claim);
			continue;
		}
		// (Drawn for one more at a time, each ends up with its share of all the
		// weight there is, whatever order they came in.)
		draw.after.push({ ...claim, tid, weight });
		const all = draw.after.reduce((sum, other) => sum + other.weight, 0);
		if (random() * all < weight) {
			const loser = teams.find((other) => other.tid === draw.winner)!;
			inHand.set(
				loser.tid,
				inHand.get(loser.tid)!.filter((other) => other.want.pid !== want.pid),
			);
			mine.push(claim);
			draw.winner = tid;
			waiting.push(loser);
		}
	}
	return [...drawn.values()];
};
