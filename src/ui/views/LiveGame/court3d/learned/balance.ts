// BOTH SIDES OF THE FLOOR KEPT. NBA fives have nobody on one side of the floor
// 3% of the time and four or more on one 2%; ours 7 and 5, twice as often there
// and twice as long. They started up the floor as well spread as theirs. But a
// man's next steps never asked how many were with him: NBA men on a side with
// three mates left it twice as often as ours did, and the man in the middle went
// to the emptier side two times in three, ours one in two. And the five were
// laid out for the next catch or shot as unevenly: nobody on the weak side 4% of
// the time, NBA plans 2.
//
// So what the five are worth by how many stand on each side (BALANCE) is in both:
// where each is laid, and which way across the floor each leans now. Only the
// lopsided ones cost anything: a table for every split, fitted to how often NBA
// fives stood in each, pulled at everybody all the time and had them cutting
// back and forth. Eight whole games, before | with it | NBA: nobody on one side
// 6.5 | 3.2 | 3.2% of the time, four or more on one 5.0 | 2.0 | 1.9.
// (Worth half as much again since the man with it comes in to throw it, and his
// mates nearer him: 3.9 and 2.6 at what it was, 3.3 and 2.0 at this, NBA 3.3
// and 1.8 on their own 2,102 trips replayed.)

// (A side is past this far off the middle, ft.)
const SIDE_FROM = 6;
// BALANCE[few][more]: what it is worth (logits) with so many on the side with
// fewer and so many more than that on the other, the rest in the middle.
export const BALANCE = [
	[0, 0, -8, -14, -20, -20],
	[0, 0, 0, -20],
	[0, 0],
];
// (A foot across the floor for a man as he moves is worth this much of what the
// next part of the floor over is.)
export const SIDE_LEAN = 2.5;
// (Each counts where he is going, if he is due there this soon, tenths.)
export const HEADED = 30;

// Which part of the floor across a spot is in: the left side (0), the middle
// (1), the right side (2).
export const sideOf = (y: number): 0 | 1 | 2 =>
	y < 25 - SIDE_FROM ? 0 : y > 25 + SIDE_FROM ? 2 : 1;

// What a man in each part is worth, his four mates `on` them so many each.
export const sidesWorth = (
	on: readonly [number, number, number],
	table: number[][] = BALANCE,
): [number, number, number] => {
	const at = (l: number, r: number) => table[Math.min(l, r)]![Math.abs(l - r)]!;
	const [l, , r] = on;
	return [at(l + 1, r), at(l, r), at(l, r + 1)];
};

// How much more the next part of the floor over toward the right is worth than
// where he is, for a man at y.
export const sidesLean = (
	y: number,
	worth: readonly [number, number, number],
): number => {
	const at = sideOf(y);
	return at === 0
		? worth[1] - worth[0]
		: at === 2
			? worth[2] - worth[1]
			: (worth[2] - worth[0]) / 2;
};
