// THE HOME CROWD'S NIGHT, BY ITS TEAM'S HYPE (BBGM's, 0 to 1 - saved with
// the game: see ArenaLooks). A team the town is behind packs its building and
// has it up on its feet; one it has given up on plays to empty seats up top
// and down the ends, a crowd that stays sat on its hands, and more of it
// looking at its phones. Presentation only: the gate (BBGM's attendance) is
// what was sold - a building can't be fuller than that - and the hype is how
// many of them turned up, and how loud they are.

export type HouseNight = {
	// How many came, of how many it seats (unknown: a full house).
	att?: number;
	capacity?: number;
	// The home team's hype that night (unknown, on a game saved before it
	// was kept: the crowd as it was then).
	hype?: number;
	playoffs?: boolean;
	// The gate is who came, not who bought (a neutral floor's announced
	// crowd - see neutralSite.ts): the hype says only how loud.
	sold?: true;
};

// Even a sellout has a few seats empty; a gate unknown, a few more.
const SOLD_OUT = 0.97;
const GATE_UNKNOWN = 0.93;
const FEWEST = 0.04;
// How many of the seats a hype of 0 leaves empty, beyond those: about half
// the house - and a playoff game, packed whatever the team's season.
const DEAD_EMPTY = 0.5;
const PLAYOFF_EMPTY = 0.1;

const clamp01 = (x: number) => Math.min(1, Math.max(0, x));

// How full the seats are (0 to 1).
export const houseFill = (n?: HouseNight): number => {
	if (n?.att === 0) {
		return 0;
	}
	const gate =
		n?.att !== undefined && n.capacity
			? Math.min(SOLD_OUT, Math.max(FEWEST, n.att / n.capacity))
			: GATE_UNKNOWN;
	if (n?.hype === undefined || n.sold) {
		return gate;
	}
	const cold = (1 - clamp01(n.hype)) ** 2;
	const turnedUp = SOLD_OUT - (n.playoffs ? PLAYOFF_EMPTY : DEAD_EMPTY) * cold;
	return Math.max(FEWEST, Math.min(gate, turnedUp));
};

// How excited it is (0 to 1): the hype - a playoff game's crowd never less
// than PLAYOFF_ENERGY of it. Undefined where the hype isn't known.
const PLAYOFF_ENERGY = 0.6;
export const houseEnergy = (n?: HouseNight): number | undefined => {
	if (n?.hype === undefined) {
		return undefined;
	}
	const h = clamp01(n.hype);
	return n.playoffs ? PLAYOFF_ENERGY + (1 - PLAYOFF_ENERGY) * h : h;
};

// Of the fans in the seats, how many get up when the building does (at its
// loudest): most of the home fans, under half of the rest - a dead building
// half its home fans and a few of the rest, a hyped one nearly everyone.
// (Unknown: as it always was.)
export const riseShare = (homeFan: boolean, energy?: number): number =>
	energy === undefined
		? homeFan
			? 0.88
			: 0.45
		: homeFan
			? 0.5 + 0.45 * energy
			: 0.2 + 0.35 * energy;

// Of those who clap along, how many do.
export const clapShare = (energy?: number): number =>
	energy === undefined ? 1 : 0.4 + 0.6 * energy;

// How many more of them sit there looking at their phones.
export const phoneShare = (energy?: number): number =>
	energy === undefined ? 0 : 0.15 * (1 - energy);
