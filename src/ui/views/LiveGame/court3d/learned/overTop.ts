// OVER THE TOP: a pass with a man in its way goes up over him, as NBA
// passes do (see spliceFloor in ../floor/inGame.ts). Nothing scripted: the
// engine throws where it throws, and each pass is then let go from over his
// head - not from his chest - as often as NBA passes with a defender that
// near their way were.
//
// NBA, 21 SportVU games, 2015-16: 9,320 passes 8 ft or longer in live play,
// each from the frame before it was clear of the passer's 3 ft to the catch
// (five steps a frame), the ball not counted while still within 2.5 ft of
// either man. By how near the nearest defender came to it (ft), the share
// thrown over the top (the ball up past 7.5 ft on its way): within 1 ft 90%,
// 1-2 80%, 2-2.5 60%, 2.5-3 42%, 3-4 27%, 4-5 17%, 5-6 9%, farther 7%. Most
// of the near ones went by the passer's own man, 4.9 ft out from him (the
// median), the ball 8.1 ft up there; at body height (3 to 6.5 ft) 97.5% of
// NBA passes came no nearer a defender than 3 ft.
const NEAR = [0.5, 1.5, 2.25, 2.75, 3.5, 4.5, 5.5, 7] as const;
const OVER = [0.9, 0.8, 0.6, 0.42, 0.27, 0.17, 0.09, 0.07] as const;
// (Shorter passes than this are flipped on, never thrown over: ft.)
export const OVER_LEAST = 8;
// Not counted while it is still this near either man (ft): in his hands,
// or his reach.
export const OVER_ENDS = 2.5;

// The chance a pass whose way goes `near` ft from the nearest defender is
// thrown over the top.
export const overOdds = (near: number): number => {
	if (near <= NEAR[0]) {
		return OVER[0];
	}
	for (let k = 1; k < NEAR.length; k++) {
		if (near <= NEAR[k]!) {
			const u = (near - NEAR[k - 1]!) / (NEAR[k]! - NEAR[k - 1]!);
			return OVER[k - 1]! + (OVER[k]! - OVER[k - 1]!) * u;
		}
	}
	return OVER.at(-1)!;
};
