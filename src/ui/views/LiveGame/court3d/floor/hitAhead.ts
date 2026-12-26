// THE PASS AHEAD ON THE WAY UP: the man bringing it up looks up, sees a mate out
// ahead of him on the wing with nobody near him, and it is there before
// everybody is over half court - and he plays from there.
//
// NBA men threw one 4.9 times in 100 trips up from their own end (81 SportVU
// games of 2015-16, 9,460 trips that still went on 5 s or more once all ten were
// over); ours 1.8 - only what the game's word had them throw. The learned engine
// can throw none of these: its trips begin with everybody over.
//
// So whoever brings it up does as they did, by how it looks each tenth of a second
// (throwOdds, a logit on where everybody was): coming up quickly with it, a
// mate ahead out wide, 15 to 28 ft from him, on his own side, nobody by him.
// From where ours are, theirs would have thrown it 7 times in 100 (LESS brings
// that down to what they did).
// Tools: /mnt/project-files/threads/passes-ahead/ (hit1.py, hit2.py).

import type { Pt } from "../geometry.ts";

const share = (v: number, a: number, b: number) =>
	Math.max(0, Math.min(1, (v - a) / (b - a)));

export type Upcourt = {
	// How far he is from the rim up the floor, and off the middle (ft, either
	// way): the man with it - and how fast he comes up it (ft/s) - and a mate.
	ball: Pt;
	pace: number;
	mate: Pt;
	matePace: number;
	// How near the mate, and how near the way to him, any of theirs is (ft).
	open: number;
	lane: number;
};

// Not from nearer the rim than this or farther; nor to a mate who is not this
// much nearer it (ft).
export const THROW_FROM = [36, 66] as const;
export const AHEAD_BY = 8;
const LESS = 0.55;

// The odds that he throws it to that mate in this tenth of a second.
export const throwOdds = (s: Upcourt): number => {
	const { ball, mate } = s;
	if (
		ball.x < THROW_FROM[0] ||
		ball.x >= THROW_FROM[1] ||
		mate.x > ball.x - AHEAD_BY
	) {
		return 0;
	}
	const wide = Math.abs(mate.y);
	const d = Math.hypot(mate.x - ball.x, mate.y - ball.y);
	const same = mate.y * ball.y > 0 ? share(Math.abs(ball.y), 2, 8) : 0;
	const u =
		-12.04 -
		LESS +
		2.55 * share(wide, 6, 18) -
		1.72 * share(wide, 21, 24.5) +
		0.53 * share(d, 20, 28) -
		3 * share(d, 28, 46) +
		2.93 * share(s.open, 3, 16) -
		0.44 * share(s.lane, 0, 8) +
		3.27 * share(s.pace, 7, 16) +
		0.86 * share(mate.x, 8, 22) +
		1.8 * same -
		0.86 * share(ball.x, 42, 48) -
		0.82 * share(ball.x, 48, 62) -
		1.6 * share(s.matePace, 12, 18);
	return 1 / (1 + Math.exp(-u));
};

export type UpMen = {
	// Everybody's place now and 0.3 s ago, the offense's x toward the rim: see
	// Upcourt.
	at: Pt;
	was: Pt;
	off: boolean;
};

// Who he throws it to in this tenth, of the ten (`by` has it) - `u` his draw for
// it - if anybody.
export const throwsTo = (
	men: readonly UpMen[],
	by: number,
	u: number,
): number | undefined => {
	const B = men[by]!;
	const pace = (m: UpMen) => (m.was.x - m.at.x) / 0.3;
	let left = u;
	for (const [i, m] of men.entries()) {
		if (!m.off || i === by || m.at.x > B.at.x - AHEAD_BY) {
			continue;
		}
		const d = Math.hypot(m.at.x - B.at.x, m.at.y - B.at.y);
		const ux = (m.at.x - B.at.x) / d;
		const uy = (m.at.y - B.at.y) / d;
		let open = 20;
		let lane = 12;
		for (const g of men) {
			if (g.off) {
				continue;
			}
			open = Math.min(open, Math.hypot(g.at.x - m.at.x, g.at.y - m.at.y));
			const dx = g.at.x - B.at.x;
			const dy = g.at.y - B.at.y;
			const along = dx * ux + dy * uy;
			if (along > 3 && along < d - 2) {
				lane = Math.min(lane, Math.abs(dx * uy - dy * ux));
			}
		}
		left -= throwOdds({
			ball: B.at,
			pace: pace(B),
			mate: m.at,
			matePace: pace(m),
			open,
			lane,
		});
		if (left < 0) {
			return i;
		}
	}
	return undefined;
};
