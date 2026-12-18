import { COURT_H, COURT_W, type Pt } from "./geometry.ts";

// THE SIDE OF THE RIM A DUNK GOES UP ON. A dunker attacks the rim: he goes
// up on the side of it he comes at it from and flies in at it along that
// line - the ball out over the front of the iron, the rest of him square
// behind it - not run on across the front of it to a spot off round the
// side of it and dunked there side on, the rim off his shoulder. (NBA
// dunkers, 21 SportVU games: half a second before it leaves their hands
// the middle of them are headed within 10 degrees of the rim, three in four
// within 16.) Round the rim from straight out in front of it, he goes up
// no further than DUNK_SIDE - his hands still come down on the iron from
// in front of the glass - and further round than SLAM_OWN_SIDE he dunks it
// with his outside hand, the one on the baseline's side. (Up from round
// its side, he carries on in under it, across the front of the glass. NBA
// dunkers as it leaves their hands: half of them within 49 degrees round
// the rim, nearly three in four within 75.)
export const DUNK_SIDE = (75 * Math.PI) / 180;
export const SLAM_OWN_SIDE = (30 * Math.PI) / 180;

// (Straight out from the rim at `rimX`, along x: up the floor.)
const outOf = (rimX: number): 1 | -1 => (rimX < COURT_W / 2 ? 1 : -1);

// How far round the rim at `rimX` a spot is, off straight out in front of
// it (radians: + round toward the far sideline, the larger y).
export const sideOf = (rimX: number, p: Pt): number =>
	Math.atan2(p.y - COURT_H / 2, (p.x - rimX) * outOf(rimX));

// The way out from the rim at `rimX`, `side` round it (a unit vector).
export const outAt = (rimX: number, side: number): Pt => ({
	x: Math.cos(side) * outOf(rimX),
	y: Math.sin(side),
});

// The side of the rim at `rimX` a dunker coming at it from `p` goes up on:
// as far round it as he is, no further than DUNK_SIDE.
export const dunkSideFrom = (rimX: number, p: Pt): number =>
	Math.max(-DUNK_SIDE, Math.min(DUNK_SIDE, sideOf(rimX, p)));
