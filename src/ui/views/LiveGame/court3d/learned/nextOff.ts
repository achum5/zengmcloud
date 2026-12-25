// OFF THE MAN IT GOES TO NEXT, BEFORE THE THROW: in the 3 s before a pass the
// man on the one who is to catch it is farther off him than he would be else -
// most of all off one who shoots it straight off the pass, which is why he was
// open and why it went to him. So he may be farther out of his place off the
// ball (place.ts) by then.
//
// That far off he is because he was in there helping. How he goes from step to
// step is his own (helpStep.ts), which knows a shot is coming off the man he is
// on. He was once told, too, by itself, how far off that man to be, and it took
// him out of that: he got no farther off him for it, and with the ball 6 to 15
// ft out nobody was between it and the rim 13.6% of the time and not 11.5 (NBA
// 5.5).

// (He shoots it off the pass: within so many tenths of the catch. The tracking
// calls it his .2 s late, and its men were as far off one who let it go 1.4 s
// after that, 15 ft, as off one who did at 1.)
export const NEXT_SHOOTS = 15;
// (Off a pass for the shot he has it this long, and it is this long in the
// air, tenths: when it is to be thrown, before the ball plan has got to it.)
export const NEXT_USUAL = 9;
export const NEXT_AIR = 7;
// (By how long till the throw: up to each, tenths.)
export const NEXT_TO = [8, 14, 21, 30];

// How many times as far out of his place he may be: at the 50th, 70th, 90th and
// 97th percentiles of NBA ones alike.
// (By NEXT_TO; the first for one who shoots it at once.)
const NEXT_PLACE = [
	[1.45, 1.2, 1.1, 1],
	[1.17, 1.07, 1.04, 1],
];
export const nextPlace = (shoots: boolean, to: number): number => {
	if (to > NEXT_TO.at(-1)!) {
		return 1;
	}
	let k = 0;
	while (to > NEXT_TO[k]!) {
		k++;
	}
	return NEXT_PLACE[shoots ? 0 : 1]![k]!;
};
