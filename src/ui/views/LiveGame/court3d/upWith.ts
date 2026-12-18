// WHO HAS IT AS THE HALF COURT STARTS: which of the five brings the ball up
// and has it once all ten are up the floor, as NBA teams had it - by each
// man's part in the trip's word and how he handles it, not always the one
// ball handler.
//
// SportVU 2015-16, 21 games: 2,219 trips brought up from the backcourt that
// end in a shot, with the play-by-play's word on each. The ball handler the
// director brought every trip up with (handlerOf: the first by position with
// the B skill) had it as the half court started on 52% of them; ours, 87%.
// A man who scores with no pass credited had it from the start on 52% of
// his (ours 33%): when he is that handler 77%, when he is not 39% - the
// rest, often enough, he brought it up himself. Off a credited pass, its
// passer had it 41%. 85% of the time the man who has it then brought it
// over half court himself.
//
// Fitted as one choice among the five (a conditional logit: the odds of
// each man in proportion to exp of his sum below), on the train games,
// checked on the six held out (log-likelihood a trip -0.85; by how each
// handles it alone, -0.96), then refitted on all 21. Each man's ratings and position as
// BBGM has the real players: skills from his 2016 ratings, position his
// bio's (see realRosters/formatPlayerFactory.ts).
// - His part in the word: the shooter of a basket with no pass credited, of
//   one off a pass, of a miss; the man credited with the pass. Each by the
//   trip's clock (the clock since the line before the shot's, as the
//   director has it: clockGap), in a line up to UP_KNOT s and another after
//   - the trip quick but not a race up the floor, the more likely he had it
//   from the start; the longer after, the less. (A man who scores with no
//   pass credited had it from the start on 89% of trips of 8-11 s, 69% of
//   11-14, 51% of 14-18, 25% of 18 and more; in a race of under 8, 56%. The
//   first fit, one line in log of the clock, had him at 65 / 59 / 55 / 38:
//   flat - in the game he had it as often in a long trip as a short, and
//   kept it there as long as the trip let him, where NBA men who keep it to
//   their own shot do it in a quick one. Held out, -0.850 a trip, from
//   -0.880.)
// - How he handles it: his place in a lineup's positions (guards first, see
//   POS_RANK), his passing, the B skill (given the first two, a man with it
//   is a driver more than the one who brings it up).
// - He won the ball, the line before: the defensive board, the steal.
// Measured with the tools in /mnt/project-files/threads/nba-look/bringup/.

// (The clock, s, where the lines for each part meet.)
const UP_KNOT = 6;
// prettier-ignore
const W = {
	// The shooter: a basket with no pass credited, one off a pass, a miss -
	// each, plus a second of the trip's clock up to UP_KNOT times its first
	// line (Up), and one past it times its second (Down).
	shotOwn: -0.645, shotOwnUp: 0.552, shotOwnDown: -0.173,
	shotAst: 0.083, shotAstUp: 0.334, shotAstDown: -0.187,
	shotMiss: -0.139, shotMissUp: 0.314, shotMissDown: -0.131,
	// The man credited with the pass, the same way.
	passer: 0.303, passerUp: 0.294, passerDown: -0.157,
	// B skill; place in the lineup's positions (0 point guard .. 8 center) / 8;
	// passing (pss - 50) / 20.
	skillB: -0.701, rank: -2.591, pss: 1.022,
	// He won it the line before.
	won: 1.072,
};

export type UpMan = {
	pid: number;
	// POS_RANK of his position (0..8; 4 if not known).
	rank: number;
	// His pss rating, if known.
	pss?: number;
	skills?: readonly string[];
};

export type TripWord = {
	shooter: number;
	// A basket; a basket off a credited pass (its passer); else a miss.
	made: boolean;
	passer?: number;
	// The clock since the line before the shot's, s.
	gap?: number;
	// Who won the ball the line before: the board, the steal.
	won?: number;
};

// The odds of each of the five having it as the half court starts.
export const upOdds = (five: readonly UpMan[], w: TripWord): number[] => {
	const gap = w.gap ?? 14;
	const up = Math.min(gap, UP_KNOT);
	const down = Math.max(0, gap - UP_KNOT);
	const ast = w.made && w.passer !== undefined && w.passer !== w.shooter;
	const u = five.map((m) => {
		let s =
			W.rank * (m.rank / 8) +
			(m.pss === undefined ? 0 : W.pss * ((m.pss - 50) / 20)) +
			(m.skills?.includes("B") ? W.skillB : 0);
		if (m.pid === w.shooter) {
			s += !w.made
				? W.shotMiss + W.shotMissUp * up + W.shotMissDown * down
				: ast
					? W.shotAst + W.shotAstUp * up + W.shotAstDown * down
					: W.shotOwn + W.shotOwnUp * up + W.shotOwnDown * down;
		}
		if (ast && m.pid === w.passer) {
			s += W.passer + W.passerUp * up + W.passerDown * down;
		}
		if (m.pid === w.won) {
			s += W.won;
		}
		return s;
	});
	const top = Math.max(...u);
	const e = u.map((x) => Math.exp(x - top));
	const sum = e.reduce((a, b) => a + b, 0);
	return e.map((x) => x / sum);
};

// The man of the five, for a draw `r` in [0, 1).
export const upPick = (
	five: readonly UpMan[],
	w: TripWord,
	r: number,
): number => {
	const p = upOdds(five, w);
	let acc = 0;
	for (let i = 0; i < five.length; i++) {
		acc += p[i]!;
		if (r < acc) {
			return five[i]!.pid;
		}
	}
	return five.at(-1)!.pid;
};
