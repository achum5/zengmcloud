// WHO SCREENS FOR WHOM GOES BY WHERE THEY ARE GOING. Two men whose ways to
// their next spots cross are two men in a screen: the one gets in the way of
// the other's man, and the other runs off him.
//
// The five's next spots are laid at each catch (engine.ts lay), and what is
// run on the way there is called by the action planner - from where men
// stand, not from where they were just sent. Each was right on its own, and
// the two did not go together: ours were sent on ways that came within 2 ft
// of each other as often as NBA men went on them (21 in 100 catches, NBA 22),
// but only 11 in 100 of those were called a screen, about as many as if the
// ways had nothing to do with it - while the screens called were for men
// going other ways. So men ran by one another with no screen in it, which
// nobody with the ball looks for, and more than half of what looked like a
// screen off the ball was that (NBA 16 in 100).
//
// So the call is weighed by the ways: how much likelier (log odds) a screen
// of one mate for another is, by how near their ways come (each straight, at
// one pace, both there as the ball is), how near the man coming off it
// passes to where the other ends, how far he goes, and how far apart they
// are now. Fitted on top of the action planner's own odds over 40,393 of its
// states in 81 SportVU games of 2015-16; on 21 held out of the fit 1.9
// hundredths of a nat a state nearer (0.968 -> 0.949), all of it on the 14 in
// 100 with a screen off the ball; said 6/14/51 in 100, ran 6/15/45.

// (Straight between the knots, flat past the ends.)
type Line = { at: readonly number[]; is: readonly number[] };
// How near their ways come, ft.
const NEAR: Line = {
	at: [0, 2, 4, 6, 8, 12, 18],
	is: [0.44, 0.44, 0.33, 0.36, -0.2, -0.72, -1.37],
};
// How near his way comes to where the man setting it ends, ft.
const BY_END: Line = {
	at: [0, 2, 4, 6, 9, 14],
	is: [0.08, -0.04, -0.09, -0.03, -0.3, -0.34],
};
// How far he goes, ft.
const GOES: Line = {
	at: [0, 3, 6, 10, 15, 25],
	is: [-1.41, -0.41, -0.04, 0.3, 0.25, 0.59],
};
// How far apart they are now, ft.
const APART: Line = {
	at: [2, 6, 10, 15, 22, 30],
	is: [-0.69, -0.24, -0.27, -0.08, 0.21, 0.36],
};

const read = ({ at, is }: Line, x: number): number => {
	const top = at.length - 1;
	if (x <= at[0]!) {
		return is[0]!;
	}
	for (let k = 1; k <= top; k++) {
		if (x < at[k]!) {
			const w = (x - at[k - 1]!) / (at[k]! - at[k - 1]!);
			return is[k - 1]! + (is[k]! - is[k - 1]!) * w;
		}
	}
	return is[top]!;
};

// (How near x, y comes to 0 going dx, dy.)
const nearest = (x: number, y: number, dx: number, dy: number): number => {
	const L = dx * dx + dy * dy;
	const w = L < 1e-9 ? 0 : Math.min(1, Math.max(0, -(x * dx + y * dy) / L));
	return Math.hypot(x + dx * w, y + dy * w);
};

// The log odds a screen by the man going from sx, sy to ex, ey, for the one
// going from ux, uy to vx, vy, gains by it.
export const wayPull = (
	ux: number,
	uy: number,
	vx: number,
	vy: number,
	sx: number,
	sy: number,
	ex: number,
	ey: number,
): number =>
	read(NEAR, nearest(ux - sx, uy - sy, vx - ux - ex + sx, vy - uy - ey + sy)) +
	read(BY_END, nearest(ux - ex, uy - ey, vx - ux, vy - uy)) +
	read(GOES, Math.hypot(vx - ux, vy - uy)) +
	read(APART, Math.hypot(ux - sx, uy - sy));
