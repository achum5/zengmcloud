// ROOM BETWEEN TWO DEFENDERS. What `pairRoom.dd` in engine.bin is for - two
// of them come as near each other as NBA defenders did - fitted again on what
// the game plays now. That one was fitted before the defenders were held to
// their own men, their places, the ball's line and the coverage called; each
// of those pulls on a man by himself, none knows where his mates are, and
// together they stood two or three of them on one spot. Pairs within 3.5 ft
// of each other in the half court, per 1,000: ours 24, NBA men whose own two
// men were as far apart with the ball as deep 12 (81 SportVU games of
// 2015-16); with this 11, on games it was not fitted on, and NBA's at every
// distance past it. Three of them inside 6 ft: 4.5% of the time to 2.0.
//
// How likely a move is by how near it takes him to where a mate is going, in
// logits, every quarter foot out from 0 (`pairRoom.step`) as far as it goes -
// 8 ft, where the first stopped at 6 and left them stood in a ring there:
// each round, what NBA pairs there were over ours put on top, on 860 plays
// played again. Two in a screen together are not in it (engine.ts roomFrom).
// prettier-ignore
export const DEF_ROOM: number[] = [
	-20.16, -20.16, -20.16, -20.16, -20.16, -20.16, -20.16, -20.16, -20.16,
	-18.32, -16.11, -14.31, -12.88, -11.5, -10.07, -8.75, -7.7, -6.85,
	-6.13, -5.54, -5.05, -4.57, -4.04, -3.52, -3.06, -2.65, -2.26,
	-1.89, -1.51, -1.17, -0.86, -0.52, 0,
];
