// OFF THE MAN IT GOES TO NEXT, BEFORE THE THROW: in the 3 s before a pass
// the man on the one who is to catch it leaves him as NBA men did - most of
// all off one who shoots it straight off the pass, which is why he was open
// and why it went to him. (From 0.4 s before the throw: recover.ts.)
//
// Off NBA men who then caught and shot a three from the corner their
// defenders went from 9.0 ft 2.6 s before the throw to 14.8 at it, on the
// arc 8.8 to 14.3; off men who only moved it on, 6.5 to 8.1. Ours, who kept
// so far from the ball whoever it went to next, stood 10.7 to 11.5 off the
// first, 8.4 to 9.9, and 7.0 to 8.1: the man left alone was as often one
// who held it, with nobody on him, as the one who let it go.
//
// HE GOES ON AS HE IS: how much farther off him he is 0.4 s on is nearly all
// in how he is going already (0.9 of it in common). Beyond that NBA men
// drifted off him by a tenth of a foot each 0.4 s, and came back at him by a
// third of one in the last of it, whoever he was; how far off he was already
// told nothing more. (Told how much farther off by that distance alone, a man
// on his way in was as likely to be sent out as one on his way out: with 1 to
// 3 s to go he set off at 12 ft/s/s or harder 20 to 26% of the time, NBA men
// 8 to 12, was a foot too far off by the throw and had to run back at him at
// 14 ft/s and more over twice as often.) Fitted on 60 SportVU games of 2015-16
// (set half court; 259,000 tenths of the next catcher's man) to within 0.73 ft,
// 21 more held out 0.72.

// (How hard he is kept to it: over his place off the ball, place.ts, and how
// deep he is in it, depth.ts, which are what he does whoever it goes to next.
// Kept to all three alike he had gone 3.4 ft farther off by the throw where
// they had gone 5.5. And the move he makes is put right to it, by so much at
// most, ft: nextStep.ts STEP_PUT.)
export const NEXT_W = 8;
export const NEXT_PUT = 0.6;
// (He shoots it off the pass: within so many tenths of the catch. The tracking
// calls it his .2 s late, and its men were as far off one who let it go 1.4 s
// after that, 15 ft, as off one who did at 1.)
export const NEXT_SHOOTS = 15;
// (Off a pass for the shot he has it this long, and it is this long in the
// air, tenths: when it is to be thrown, before the ball plan has got to it.)
export const NEXT_USUAL = 9;
export const NEXT_AIR = 7;
// (How far off that he is, ft: standing, and more each ft/s he goes; and how
// much more or less than his draw of it he may be, in shares of it.)
export const NEXT_SD = 0.6;
export const NEXT_SD_PACE = 0.024;
export const NEXT_BAND = 0.25;
// (How much of his draw he keeps from one decision to the next, 0.2 s on:
// NBA ones' went together 0.65 at 0.2 s, 0.28 at 0.4 s.)
export const NEXT_KEEP = 0.65;
// (How much of his own share of how he is going he loses by then.)
export const NEXT_EASE = 0.1;
// (By how long till the throw: up to each, tenths.)
export const NEXT_TO = [8, 14, 21, 30];
// (Who is to catch it: one who shoots it within a second - a three from the
// corner 0, another 1, from NEXT_CLOSE ft out or more 2, nearer in 5 - or
// one who does not, NEXT_OUT ft out or more 3, nearer in 4.)
export const NEXT_CLOSE = 14;
export const NEXT_OUT = 20;
export const NEXT_THREE = 22;
export const nextKind = (shoots: boolean, r: number, corner: boolean) =>
	shoots
		? corner
			? 0
			: r >= NEXT_THREE
				? 1
				: r >= NEXT_CLOSE
					? 2
					: 5
		: r >= NEXT_OUT
			? 3
			: 4;

// NEXT_ON[c][k]: catcher kind c (nextKind), so long before the throw (k,
// NEXT_TO): how much farther from him he is 0.4 s on than going on as he is
// would have him, ft.
export const NEXT_ON = [
	[-0.31, 0.13, 0.17, 0.05],
	[-0.33, 0.08, 0.1, 0.02],
	[-0.3, -0.01, 0.07, -0.01],
	[-0.4, -0.11, -0.04, -0.05],
	[-0.36, -0.1, -0.05, -0.03],
	[-0.24, 0.09, 0.09, -0.06],
];

// How far from where his man will be he is 0.4 s on, ft: catcher kind c, `to`
// tenths before the throw; going on as he is he would be `on` from there, and
// stopped where he is `now`.
export const nextOn = (
	c: number,
	to: number,
	on: number,
	now: number,
): number => {
	let k = 0;
	while (k < NEXT_TO.length - 1 && to > NEXT_TO[k]!) {
		k++;
	}
	return on + NEXT_ON[c]![k]! - NEXT_EASE * (on - now);
};

// NEXT_AT[c][k][q]: how far off him he was then, tenths of a foot - his
// own place among them (as far out of it as he is: place.ts), so many steps
// each a little short do not leave him near.
// prettier-ignore
export const NEXT_AT: number[][][] = [
	[[89,123,150,177,213], [71,110,139,165,201], [55,94,122,144,178], [45,81,105,130,156]],
	[[80,119,144,168,203], [62,100,126,152,191], [39,80,108,133,166], [35,72,98,120,151]],
	[[44,79,102,121,145], [28,62,85,107,133], [28,50,71,94,121], [21,47,65,85,116]],
	[[38,69,94,123,166], [30,63,90,119,161], [27,57,85,113,151], [27,56,82,108,144]],
	[[16,30,51,80,115], [17,30,53,79,114], [19,33,52,75,114], [19,35,53,74,111]],
	[[31,60,77,93,123], [32,58,75,95,124], [28,54,74,93,128], [26,49,68,88,129]],
];
export const nextAt = (c: number, to: number, u: number): number => {
	let k = 0;
	while (k < NEXT_TO.length - 1 && to > NEXT_TO[k]!) {
		k++;
	}
	const v = NEXT_AT[c]![k]!;
	const q = Math.min(4, Math.max(0, (u - 0.1) / 0.2));
	const q0 = Math.min(3, Math.floor(q));
	return (v[q0]! + (v[q0 + 1]! - v[q0]!) * (q - q0)) / 10;
};
// (Short of it, or past it: so much of the way there by then, and no more than
// this, ft.)
export const NEXT_BACK = 0.1;
export const NEXT_BACK_MOST = 0.4;

// And how many times as far out of his place off the ball (place.ts) he may
// be: at the 50th, 70th, 90th and 97th percentiles of NBA ones alike.
// (By NEXT_TO; the first for one who shoots it at once.)
export const NEXT_PLACE = [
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
