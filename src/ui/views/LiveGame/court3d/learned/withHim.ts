// ALONG WITH HIS MAN: a defender off the ball goes where his man is going, as
// he goes - most of all across him.
//
// NBA men near the rim stay up on each other. Off the ball within 16 ft of it,
// a man had his own defender within 2.5 ft 20.0% of the time (81 SportVU games
// of 2015-16, 451,519 places), ours 14.7: they came up on each other as often
// and came apart sooner. Not for being sent to the wrong place - how far a
// defender is from where his man will be was as NBA men's - but for how he
// goes there: of each foot his man was off somewhere he was not going himself,
// 0.4 s on, an NBA defender within 3 ft had taken up 0.25 across him and 0.27
// toward or away from him; ours 0.16 and 0.22. So the two went the same way at
// the same time less (their pace across each other went together 0.81, ours
// 0.60), all over the floor.
//
// The mover knows where his man is going and takes too little from it, a
// little at each of its decisions. So what is missing is put in there, as with
// depth.ts: each foot of a move that takes him the way his man is off counts
// for it. Nothing says how near he should be, and he covers no more ground.
//
// Fitted by playing 4 games' half courts over (11, 33, 55, 77 of the 8 the 3D
// game is measured with) till those were the NBA's: within 2.5 ft 20.9%, and
// .4 s after being 1.5 to 2 ft apart still so 78% of the time (NBA 79, 71
// before).
//
// And again, up near, once nobody stands in the lane past his three seconds
// (rules.ts): the men in there are on their way out of it more, and theirs lost
// them - in a whole game within 2.5 ft 14.2% of the time, from 16.1, and still
// so .4 s after 52% from 61. Twice as much of it within 4 ft: 16.8 and 60.

// (By how far apart the two are, ft.)
export const WITH_GAP = [0, 2, 4, 6, 9, 12];
// How much each foot of a move counts, in the log of how likely he is to make
// it, for each foot his man is off that he is not: toward him or away, and
// across. (From 4 ft out toward him his place, place.ts, has him do that.)
export const WITH_OUT = [3.2, 3, 0, 0, 0, 0];
export const WITH_SIDE = [6.4, 6, 4, 1.5, 0.6, 0];

const at = (tab: number[], g: number): number => {
	let k = 0;
	while (k < WITH_GAP.length - 2 && g >= WITH_GAP[k + 1]!) {
		k++;
	}
	const f = (g - WITH_GAP[k]!) / (WITH_GAP[k + 1]! - WITH_GAP[k]!);
	return tab[k]! + (tab[k + 1]! - tab[k]!) * f;
};

// Which way he goes for it, and by how much a foot: his man at (gx, gy) from
// him, going (mx, my) by the end of the move, and he himself (vx, vy) if he
// only went on as he is.
export const withHim = (
	gx: number,
	gy: number,
	mx: number,
	my: number,
	vx: number,
	vy: number,
	tab: number[][] = [WITH_OUT, WITH_SIDE],
): [number, number] => {
	const g = Math.sqrt(gx * gx + gy * gy);
	if (g < 0.1 || g >= WITH_GAP.at(-1)!) {
		return [0, 0];
	}
	const ux = gx / g;
	const uy = gy / g;
	const rx = mx - vx;
	const ry = my - vy;
	const out = (rx * ux + ry * uy) * at(tab[0]!, g);
	const side = (ry * ux - rx * uy) * at(tab[1]!, g);
	return [out * ux - side * uy, out * uy + side * ux];
};
