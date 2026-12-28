// HOW A MAN RIDES ON HIS DRIBBLE. A man bringing it up with nobody near him
// runs up tall, taller than men without the ball do. The same man at the same
// pace with his man on him, or going at the basket, is a foot and more
// shorter: down in his legs, his chest out over them. Ours rode at one height
// whatever was in front of them, the same half crouch all game long - too low
// stood with it alone, too high going by somebody.
//
// So how low he is and how far over his chest is come from what he is up
// against: how near the nearest of theirs is, how squarely he faces the
// basket and how close to it he is, how fast he goes and how hard he pushes.
//
// (Off 64 men on their dribble on film, in every look at them, against men
// going as fast without the ball: a third of all there is in how low they
// ride and a quarter of how far over they are, and as much of men left out of
// the working out as of those in it. 91 more, read off film another way, ride
// as low at a run and are as far over with somebody near.)

const share = (x: number, [from, to]: readonly [number, number]): number =>
	Math.max(0, Math.min(1, (x - from) / (to - from)));

// (How near the nearest of theirs is, feet: from the first of these on it
// tells, all of it by the second. And all that his pace tells by this one, ft/s.)
const NEAR = [9, 3] as const;
const PACE = 10;
// How much taller than men mostly are at his pace, in level.ts's measure
// (.3 of a foot at the hips each), at PACE: alone, for the man on him, for the
// basket; and for every 10 ft/s a second he pushes on, back and across.
const ALONE = 0.1;
const LOW_NEAR = -0.7;
const LOW_HOOP = -1;
const LOW_GOING = -0.37;
const LOW_STOPPING = -0.17;
const LOW_ACROSS = -0.37;
// How much further over his chest is than bearing.ts has it (degrees): stood
// with it, less as he goes; for the man on him; stood, for facing the basket;
// and for every 10 ft/s a second he pulls up.
const LEAN_STOOD = -3;
const LEAN_NEAR = [9.7, 3] as const;
const LEAN_HOOP = 4;
const LEAN_STOPPING = 3.2;
// (Pushed harder than this, ft/s a second, no more of it.)
const PUSH_MOST = 20;

const pushed = (push: number) => Math.min(PUSH_MOST, push) / 10;

// How tall he rides: `pace` ft/s, `near` feet off the nearest of theirs, `hoop`
// how squarely he faces it (see bearing.ts facesHoop), pushed `going` on,
// `stopping` back and `across` (each 0 or over).
export const ridesLow = (
	pace: number,
	near: number,
	hoop: number,
	going: number,
	stopping: number,
	across: number,
): number =>
	Math.min(1, pace / PACE) *
		(ALONE + LOW_NEAR * share(near, NEAR) + LOW_HOOP * Math.max(0, hoop)) +
	LOW_GOING * pushed(going) +
	LOW_STOPPING * pushed(stopping) +
	LOW_ACROSS * pushed(across);

export const ridesLean = (
	pace: number,
	near: number,
	hoop: number,
	stopping: number,
): number => {
	const goes = Math.min(1, pace / PACE);
	return (
		(1 - goes) * (LEAN_STOOD + LEAN_HOOP * Math.max(0, hoop)) +
		(LEAN_NEAR[0] + (LEAN_NEAR[1] - LEAN_NEAR[0]) * goes) * share(near, NEAR) +
		LEAN_STOPPING * pushed(stopping)
	);
};
