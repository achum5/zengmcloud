// A BUILD JUDGED ON THE MIDDLE OF UP TO THREE GAMES (see budget.ts gate).
//
// WebKit's own memory at its most in one game says little: the same build in
// the same league, on the same machine, came out 34 MB apart from one game to
// the next, typically, and 118 at the most (18 games on six of GitHub's
// machines, 2026-12-24) - when its clean-ups fell, how far the machine had got
// with the rest of the game by then. The line is some 50 MB over a usual game,
// so one build in 35 was held back by chance, the same code let through on the
// next push - and one a good deal too heavy let through as often.
//
// So one game settles it only when all it holds is well clear of its line. Any
// of it near the line, or over it, and the game is played again, till two of
// them say the same of each holder: within its line, or over it. (Two of
// three on one side is the middle of the three on that side.) The lines
// themselves are as they were.
export type Held = { holder: string; most: number; line: number };

// How near its line is too near to go by one game: this share of it (40 MB of
// the plain 3D's 730 - a little more than one game is from the next).
const NEAR = 0.055;
export const GAMES_MOST = 3;

const settled = (games: readonly number[], line: number): boolean => {
	if (games.length === 1) {
		return games[0]! <= line * (1 - NEAR);
	}
	const over = games.filter((x) => x > line).length;
	return over >= 2 || games.length - over >= 2;
};

// Each holder's, game by game, in the first's order.
const byHolder = (games: readonly (readonly Held[])[]) =>
	(games[0] ?? []).map(({ holder, line }) => ({
		holder,
		line,
		each: games.map((g) => g.find((x) => x.holder === holder)?.most ?? 0),
	}));

// Whether another game is wanted before it can be said.
export const wantsAnother = (games: readonly (readonly Held[])[]): boolean =>
	games.length < GAMES_MOST &&
	byHolder(games).some(({ each, line }) => !settled(each, line));

// Each holder at the middle of its games. (Of two that agree: the one nearer
// the line, as the third can't put the middle past it.)
export const middleOf = (
	games: readonly (readonly Held[])[],
): (Held & { each: number[] })[] =>
	byHolder(games).map(({ holder, line, each }) => {
		const s = [...each].sort((a, b) => a - b);
		const most =
			s.length === 2 ? (s[0]! > line ? s[0]! : s[1]!) : s[s.length >> 1]!;
		return { holder, line, each, most };
	});
