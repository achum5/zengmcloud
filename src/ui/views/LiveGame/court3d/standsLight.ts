import type { Bowl, BowlMaterial } from "./bowlData.ts";

// HOW LIGHT A BUILDING'S STANDS ARE ON A GAME NIGHT. No two houses turn their
// lights down as far: San Antonio's and Brooklyn's crowds sit in the dark,
// Denver's and Phoenix's are plain to see - and in all of them the first rows,
// in what spills off the floor, are lighter than the ones up behind them. The
// bakes knew none of that (each building's lamps set by eye: Houston's stands
// four times as light as Oklahoma City's, the eighth row as light as the
// first).
//
// So each is measured, off its own TV broadcasts (a dozen and more plays of
// up to ten games, 2026-27: tools and stills' numbers in the project's files):
// how light the crowd across the court is on the picture, a share of the white
// of the uniforms - its first rows, then the ones over them. What light on the
// seats makes them so (LIGHT_FOR) against what its bake has there
// (`bakedAt`) is how much the house lights are turned up or down: worked out
// here, so a building baked again, or its lamps moved, comes out the same.
export const STANDS_ON_TV: Record<string, readonly [number, number]> = {
	garden: [0.063, 0.05],
	cleveland: [0.031, 0.017],
	charlotte: [0.031, 0.015],
	newyork: [0.042, 0.022],
	losangeles: [0.028, 0.01],
	goldenstate: [0.068, 0.049],
	miami: [0.03, 0.011],
	philadelphia: [0.053, 0.019],
	chicago: [0.04, 0.028],
	dallas: [0.049, 0.033],
	denver: [0.071, 0.072],
	phoenix: [0.072, 0.043],
	sanantonio: [0.011, 0.003],
	toronto: [0.056, 0.045],
	milwaukee: [0.06, 0.04],
	oklahomacity: [0.047, 0.029],
	houston: [0.055, 0.034],
	minnesota: [0.028, 0.015],
	detroit: [0.062, 0.04],
	indiana: [0.039, 0.029],
	atlanta: [0.052, 0.031],
	orlando: [0.085, 0.033],
	memphis: [0.059, 0.04],
	brooklyn: [0.007, 0.005],
	washington: [0.047, 0.035],
	neworleans: [0.05, 0.032],
	utah: [0.056, 0.04],
	portland: [0.046, 0.032],
	sacramento: [0.045, 0.036],
	clippers: [0.054, 0.035],
};

// (The rows: where their seats are over the floor, feet - and where between
// them the one's light gives way to the other's.)
const FIRST = [0, 6] as const;
const OVER = [6, 12] as const;
export const HOUSE_FROM = 3.5;
export const HOUSE_TO = 9.5;
// On the picture, for so much light on a seat (all this over a dozen pictures
// of four buildings, at a tenth to twice the light they were baked in).
const SHOWS = { at: 0.0925, power: 0.92 };
export const lightFor = (shown: number) =>
	(shown / SHOWS.at) ** (1 / SHOWS.power);
// (Never so dark there is nobody there - a phone out in the day -, nor lit
// past what the bake's own shades hold up to.)
const LEAST = 0.07;
const TURNED = [0.12, 3] as const;

// The light on the seats across the court, as baked: those of its rows there.
const bakedAt = (
	bowl: Pick<Bowl, "seat" | "seatLight" | "seats" | "unit" | "brightest">,
	[from, to]: readonly [number, number],
): number | undefined => {
	const { seat, seatLight: l, seats, unit, brightest } = bowl;
	let sum = 0;
	let n = 0;
	for (let i = 0; i < seats * 4; i += 4) {
		const z = seat[i + 2]! * unit;
		if (seat[i + 1]! < 0 && z >= from && z < to) {
			sum +=
				0.2126 * l[i]! ** 2 + 0.7152 * l[i + 1]! ** 2 + 0.0722 * l[i + 2]! ** 2;
			n += 1;
		}
	}
	return n > 0 ? (sum / n / 255 ** 2) * brightest : undefined;
};

// How much lighter than it was baked: the first rows, and all over them.
// (One nobody has measured: as it was baked.)
export type HouseLight = readonly [number, number];
export const houseLight = (
	bowl: Pick<Bowl, "seat" | "seatLight" | "seats" | "unit" | "brightest">,
	tv: readonly [number, number] | undefined,
): HouseLight => {
	if (!tv) {
		return [1, 1];
	}
	const [first, over] = [FIRST, OVER].map((rows, i) => {
		const had = bakedAt(bowl, rows);
		return had
			? Math.min(
					TURNED[1],
					Math.max(TURNED[0], Math.max(LEAST, lightFor(tv[i]!)) / had),
				)
			: undefined;
	});
	return [first ?? over ?? 1, over ?? first ?? 1];
};

// What has its own light, whatever the house's: the rooms (the suites, the
// ways in), and what is up under the roof.
const OWN: BowlMaterial[] = [
	"suiteWall",
	"suiteFloor",
	"suiteCeil",
	"suiteAccent",
	"counter",
	"counterTop",
	"tunnelWall",
	"tunnelFloor",
	"roof",
	"ceiling",
	"steel",
	"banner0",
	"banner1",
	"louvre",
];

// In the shaders: uHouse, the light a byte of 255 stands for - on what has its
// own, in the first rows, over them. (No more to tell the card than the one
// number it was.)
export const HOUSE_GLSL = `
uniform vec3 uHouse;
float houseAt(float z) {
	return mix(uHouse.y, uHouse.z, smoothstep(${HOUSE_FROM.toFixed(1)}, ${HOUSE_TO.toFixed(1)}, z));
}`;
export const houseShellGlsl = (
	materials: readonly BowlMaterial[],
) => `${HOUSE_GLSL}
const bool OWN[${materials.length}] = bool[${materials.length}](${materials.map((m) => OWN.includes(m)).join(", ")});
float houseOn(float z, int mat) {
	return OWN[mat] ? uHouse.x : houseAt(z);
}`;
export const houseTold = (bowl: Pick<Bowl, "brightest" | "house">) =>
	[
		bowl.brightest,
		bowl.brightest * bowl.house[0],
		bowl.brightest * bowl.house[1],
	] as const;
