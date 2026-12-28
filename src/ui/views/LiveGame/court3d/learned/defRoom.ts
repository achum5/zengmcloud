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
//
// And 12.8 times that since: every pull put on a defender after it is so much
// stronger that two were within 3 ft of each other 7.2% of the time again, NBA
// 5.6; 6.0 with it (1,494 possessions of 8 games played again). All of what was
// too much was the man on the ball and a helper, on a drive.
// prettier-ignore
export const DEF_ROOM: number[] = [
	-258, -258, -258, -258, -258, -258, -258, -258,
	-258, -234.5, -206.2, -183.2, -164.9, -147.2, -128.9, -112,
	-98.6, -87.7, -78.5, -70.9, -64.6, -58.5, -51.7, -45.1,
	-39.2, -33.9, -28.9, -24.2, -19.3, -15, -11, -6.7,
	0,
];

// (The man on the ball, or on the one it is in the air to, gives them this
// share of it: he goes with his man, and the helper is the one who makes room.)
export const ON_ROOM = 0.08;
