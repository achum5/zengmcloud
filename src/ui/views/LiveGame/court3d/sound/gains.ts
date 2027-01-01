// What is left of the floor with its microphones down (see mics.ts), and of all
// else (dB).
const FLOOR_DOWN = -8;
const HALL_DOWN = 0;
export const floorGain = (up: number): number =>
	10 ** ((FLOOR_DOWN * (1 - up)) / 20);
export const hallGain = (up: number): number =>
	10 ** ((HALL_DOWN * (1 - up)) / 20);
