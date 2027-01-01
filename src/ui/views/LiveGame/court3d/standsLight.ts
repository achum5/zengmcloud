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
// of the uniforms - its first rows, then the ones over them -, as far up from
// where the floor ends as the game's own picture of the building is measured,
// and set so that has them as light. What light on the seats makes them so
// (lightFor) against what its bake has there (`bakedAt`) is how much the
// house lights are turned up or down: worked out here, so a building baked
// again, or its lamps moved, comes out the same.
export const STANDS_ON_TV: Record<string, readonly [number, number]> = {
	garden: [0.101, 0.06],
	// (Off one still of the 1995 playoffs, and as light before: nothing to
	// measure it by.)
	bostonGarden47: [0.15, 0.08],
	bostonGarden: [0.15, 0.08],
	chicagoStadium: [0.1, 0.03],
	forum: [0.07, 0.02],
	spectrum: [0.07, 0.02],
	spectrum68: [0.07, 0.02],
	cleveland: [0.042, 0.016],
	charlotte: [0.053, 0.013],
	newyork: [0.129, 0.023],
	losangeles: [0.046, 0.008],
	goldenstate: [0.129, 0.047],
	oaklandColiseum: [0.07, 0.02],
	// (Off one photo of 2006 as wide as a broadcast's.)
	oracleArena: [0.05, 0.02],
	// (Off a photo each of the 2006 playoffs and January 2015, as wide.)
	palace: [0.11, 0.06],
	palace15: [0.1, 0.018],
	// (Off two photos of April 2011, one as wide.)
	arco: [0.14, 0.05],
	// (Off stills of broadcasts: March 2008; 1992 and 1994, those all of its years'.)
	keyArena: [0.14, 0.06],
	seattleColiseum: [0.15, 0.06],
	// (Off a still of a broadcast of 1990.)
	memorialColiseum: [0.14, 0.05],
	memorialColiseum90: [0.14, 0.05],
	// (Off a still of the 1995 playoffs.)
	marketSquare: [0.15, 0.045],
	mcnichols: [0.15, 0.05],
	hemisfair: [0.15, 0.05],
	hemisfair79: [0.15, 0.05],
	saltPalace: [0.15, 0.05],
	charlotteColiseum: [0.14, 0.045],
	// (Off stills of 1990 and 1997.)
	miamiArena: [0.14, 0.045],
	summit: [0.15, 0.05],
	// (As the Summit's: its stills are of the floor.)
	mecca: [0.14, 0.05],
	richfield: [0.13, 0.045],
	capitalCentre: [0.13, 0.045],
	phoenixColiseum: [0.14, 0.05],
	sunsColiseum: [0.14, 0.05],
	omni: [0.14, 0.05],
	omni96: [0.14, 0.05],
	// (Off stills of broadcasts of 1987, 1988 and 1997, their first rows only: the
	// ones up behind as in the Blazers' and the Kings' of those years.)
	reunion: [0.13, 0.05],
	reunion94: [0.13, 0.05],
	miami: [0.034, 0.007],
	philadelphia: [0.04, 0.006],
	chicago: [0.038, 0.025],
	dallas: [0.096, 0.035],
	denver: [0.075, 0.068],
	phoenix: [0.053, 0.031],
	sanantonio: [0.022, 0.005],
	toronto: [0.072, 0.044],
	milwaukee: [0.077, 0.033],
	oklahomacity: [0.05, 0.021],
	houston: [0.051, 0.023],
	minnesota: [0.035, 0.016],
	detroit: [0.048, 0.024],
	indiana: [0.051, 0.02],
	atlanta: [0.092, 0.029],
	orlando: [0.126, 0.028],
	memphis: [0.056, 0.03],
	brooklyn: [0.017, 0.005],
	washington: [0.047, 0.023],
	neworleans: [0.084, 0.034],
	utah: [0.079, 0.048],
	portland: [0.061, 0.04],
	sacramento: [0.056, 0.042],
	clippers: [0.07, 0.048],
	// (College ones: twelve of Baylor's home games, four of Pacific's; five of
	// Wisconsin's and nine to fourteen of the others'.)
	foster: [0.099, 0.044],
	spanos: [0.072, 0.047],
	college1: [0.096, 0.036],
	college2: [0.059, 0.026],
	college3: [0.047, 0.02],
	"college3-dome": [0.036, 0.024],
	college4: [0.046, 0.019],
	redbird: [0.047, 0.016],
	chaifetz: [0.055, 0.026],
	cameron: [0.05, 0.03],
	// (College: the Robins Center, 39 plays of 16 games.)
	robins: [0.052, 0.025],
	// (The Reilly Center, 51 plays of 28 games.)
	reilly: [0.109, 0.031],
	// (Fifteen of Eastern Washington's home games, 2024 to 2026.)
	reese: [0.061, 0.037],
	// (College: the Smith Center, 43 plays of 16 games.)
	smith: [0.094, 0.039],
	// (College: Gersten Pavilion, 75 plays of its 2025-26 home games: white
	// walls, the lightest stands of them all.)
	gersten: [0.176, 0.104],
	// (College: Levien Gymnasium, 160 plays of 19 home games, 2024 to 2026: the
	// fuller houses - light blue benches show where nobody sits.)
	levien: [0.174, 0.109],
	// (College: Hammel Court, 118 pictures of two home games of 2025: ten rows
	// under a white wall, dark benches, dark coats.)
	hammel: [0.14, 0.09],
	// (College: the Kirby Sports Center, 132 plays of 30 home games, 2023 to
	// 2026.)
	kirby: [0.102, 0.054],
	// (140 plays of 42 of North Carolina's home games.)
	deanDome: [0.152, 0.091],
	// (College: Allen Fieldhouse, 431 pictures of 33 home games.)
	allen: [0.058, 0.025],
	// (College: Assembly Hall, 70 plays of 30 home games, 2024 to 2026.)
	assembly: [0.085, 0.069],
	// (College: McKale Center, 140 plays of 31 home games, 2024 to 2026.)
	mckale: [0.055, 0.025],
	// (College: the Breslin Center, 124 pictures of 40 home games, 2025 and
	// 2026: the men's, its grey benches full.)
	wireless: [0.096, 0.037],
	breslin: [0.092, 0.051],
	// (College: Pauley Pavilion, 195 pictures of 49 home games, 2022 to 2026: the
	// fuller houses, as Levien.)
	pauley: [0.092, 0.054],
	// (Thompson-Boling: 354 pictures of 71 home games, 2023 to 2026. The darkest
	// college house there is, as Brooklyn's.)
	boling: [0.018, 0.0075],
	// (College: Gampel Pavilion, 92 plays of its home games, 2024 to 2026.)
	gampel: [0.063, 0.023],
	// (College: McCarthey, 254 pictures of 71 home games, 2023 to 2026, sold out
	// every one: the middle of them.)
	mccarthey: [0.059, 0.047],
	// (College: the Finneran Pavilion, 77 pictures of 5 home games of 2025 and
	// 2026.)
	finneran: [0.043, 0.0123],
	// (College: Bud Walton Arena, 51 pictures of 11 home games of 2025: the
	// house dark, the first rows in what spills off the floor.)
	budWalton: [0.045, 0.018],
	// (College: Louisville's, 236 pictures of 21 home games.)
	riverfront: [0.109, 0.052],
	// (College: the State Farm Center, 122 pictures of 18 home games, 2024 to
	// 2026.)
	prairie: [0.061, 0.023],
	// (College: the Fertitta Center, 136 pictures of 32 home games, 2024 to
	// 2026: a dark house. Over the first rows a little more than measured, 0.013:
	// what is there to see is the club's black chairs, half of them empty, and
	// its tables' dark fronts.)
	fertitta: [0.04, 0.02],
	// (College: the Moody Center, 127 pictures of 38 home games, 2023 to 2026.)
	moody: [0.079, 0.038],
	// (College: the Crisler Center, 50 pictures of 18 home games, 2024 to 2026:
	// its fuller half, half of it in maize shirts.)
	crisler: [0.115, 0.06],
	// (College: Neville Arena, 124 pictures of 36 home games, 2024 to 2026.)
	neville: [0.092, 0.05],
	// (College: Hilton Coliseum, 113 pictures of 37 home games, 2023 to 2026.)
	hilton: [0.085, 0.036],
	// (College: Coleman Coliseum, 6 home games, 2025 to 2026.)
	coleman: [0.14, 0.062],
	// (College: United Supermarkets Arena, 113 pictures of 33 home games, 2024
	// to 2026.)
	lubbock: [0.055, 0.057],
	// (College: the Marriott Center, 86 pictures of 30 home games, 2024 to 2026.)
	marriott: [0.027, 0.038],
	// (College: John Paul Jones Arena, 62 pictures of 34 home games, 2024 to 2026.)
	jpj: [0.03, 0.033],
	// (College: the CHI Health Center, 122 pictures of 6 home games, 2025 to 2026.)
	omaha: [0.032, 0.028],
	// (College: the O'Connell Center, 27 pictures of 11 home games, 2025 to 2026.)
	oconnell: [0.06, 0.03],
	// (College: the Xfinity Center, 59 pictures of 21 home games, 2024 to 2026.)
	xfinity: [0.026, 0.02],
	// (College: the Schottenstein Center, 132 pictures of 7 home games, December
	// 2026.)
	schott: [0.022, 0.032],
	carver: [0.034, 0.08],
	// (College: Matthew Knight Arena, 268 pictures of 9 home games, 2025 to 2026.)
	knight: [0.032, 0.055],
	// (College: Hinkle Fieldhouse, 34 pictures of 11 home games, 2025 to 2026.)
	hinkle: [0.048, 0.058],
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
//
// SAT IN IT YOURSELF, your eyes are used to the light you are in: up under a
// roof of its own, or the last row under another deck, a counter an arm's
// length off is plain to see, where a broadcast's camera across the building
// has it next to black. So from a seat (uLeast; none from any other camera)
// nothing is darker than a share of what light the seats have - and those
// round him, what is right in front of him, than so much light in any
// building, however dark it is kept: all of it near him, none of it so many
// feet off. The most is given where there is the least, none where there is
// twice that.
const NEAR_LEAST = 0.16;
const NEAR_FT = { all: 8, none: 30 } as const;
export const LEAST_GLSL = `
uniform vec2 uLeast;
vec3 seenLight(vec3 l, float ft) {
	float least = mix(uLeast.y, uLeast.x, smoothstep(${NEAR_FT.all.toFixed(1)}, ${NEAR_FT.none.toFixed(1)}, ft));
	return l + max(least - 0.5 * dot(l, vec3(0.3, 0.59, 0.11)), 0.0);
}`;
export const seenLight = (
	light: number,
	[all, near]: readonly [number, number],
	ft: number,
) => {
	const t = Math.min(
		1,
		Math.max(0, (ft - NEAR_FT.all) / (NEAR_FT.none - NEAR_FT.all)),
	);
	const least = near + (all - near) * t * t * (3 - 2 * t);
	return light + Math.max(least - 0.5 * light, 0);
};
const LEAST_SEEN = 0.3;
const leasts = new WeakMap<object, readonly [number, number]>();
export const leastSeen = (
	bowl: Pick<
		Bowl,
		"seat" | "seatLight" | "seats" | "unit" | "brightest" | "house"
	>,
): readonly [number, number] => {
	let least = leasts.get(bowl);
	if (least === undefined) {
		const { seat, seatLight: l, seats, unit } = bowl;
		let sum = 0;
		let n = 0;
		for (let i = 0; i < seats * 4; i += 32) {
			sum +=
				((0.3 * l[i]! ** 2 + 0.59 * l[i + 1]! ** 2 + 0.11 * l[i + 2]! ** 2) /
					255 ** 2) *
				houseOver(bowl, seat[i + 2]! * unit);
			n += 1;
		}
		const all = (LEAST_SEEN * sum) / Math.max(n, 1);
		least = [all, Math.max(all, NEAR_LEAST)];
		leasts.set(bowl, least);
	}
	return least;
};
export const HOUSE_GLSL = `
${LEAST_GLSL}
uniform vec3 uHouse;
float houseAt(float z) {
	return mix(uHouse.y, uHouse.z, smoothstep(${HOUSE_FROM.toFixed(1)}, ${HOUSE_TO.toFixed(1)}, z));
}`;
// (The same, for someone in a seat so far up: see nearRowPeople.ts.)
export const houseOver = (
	bowl: Pick<Bowl, "brightest" | "house">,
	z: number,
) => {
	const t = Math.min(
		1,
		Math.max(0, (z - HOUSE_FROM) / (HOUSE_TO - HOUSE_FROM)),
	);
	const [first, over] = bowl.house;
	return bowl.brightest * (first + (over - first) * t * t * (3 - 2 * t));
};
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

// DOWN BY THE FLOOR, off the same broadcasts: Golden State's and Los Angeles's
// front rows sit in the light of the floor, Chicago's and Minnesota's back in
// the dark. The people, the chairs and the table there are the same in every
// building, in one light they were all made in - so each building's is turned
// up or down by how light those along the far side of its floor are on the
// picture (a share of the white of the uniforms) next to the middle building's.
//
// And the floor itself: the court's picture lies in every building in the
// same light, and is mostly painted in the same maple. How light a real one
// looks isn't the same: Washington's is under two thirds of Golden State's. So,
// how light its bare wood is on TV (a share of that white) for the picture's.
// (One nobody has measured: as the middle one is.)
export const FLOOR_ON_TV: Record<string, readonly [number, number]> = {
	garden: [0.078, 1.37],
	cleveland: [0.069, 1.14],
	charlotte: [0.069, 0.96],
	newyork: [0.075, 1.01],
	losangeles: [0.093, 1.17],
	goldenstate: [0.115, 1.23],
	oracleArena98: [0.1, 1.02],
	oracleArena: [0.1, 1.02],
	palace00: [0.1, 1.02],
	palace: [0.1, 1.02],
	palace15: [0.1, 1.02],
	palace16: [0.1, 1.02],
	arco: [0.1, 1.02],
	keyArena96: [0.1, 1.02],
	keyArena: [0.1, 1.02],
	seattleColiseum: [0.1, 1.02],
	memorialColiseum: [0.1, 1.02],
	memorialColiseum90: [0.1, 1.02],
	marketSquare: [0.1, 1.02],
	mcnichols: [0.1, 1.02],
	hemisfair: [0.1, 1.02],
	hemisfair79: [0.1, 1.02],
	saltPalace: [0.1, 1.02],
	charlotteColiseum: [0.1, 1.02],
	miamiArena: [0.1, 1.02],
	summit: [0.1, 1.02],
	mecca: [0.1, 1.02],
	richfield: [0.1, 1.02],
	capitalCentre: [0.1, 1.02],
	phoenixColiseum: [0.1, 1.02],
	sunsColiseum: [0.1, 1.02],
	omni: [0.1, 1.02],
	omni96: [0.1, 1.02],
	reunion: [0.1, 1.02],
	reunion94: [0.1, 1.02],
	miami: [0.055, 0.88],
	philadelphia: [0.073, 1.03],
	chicago: [0.046, 0.98],
	dallas: [0.087, 1.02],
	denver: [0.082, 1.02],
	phoenix: [0.064, 1.17],
	sanantonio: [0.054, 1.06],
	toronto: [0.086, 1.08],
	milwaukee: [0.084, 0.98],
	oklahomacity: [0.072, 0.96],
	houston: [0.062, 1.19],
	minnesota: [0.052, 0.92],
	detroit: [0.068, 0.88],
	indiana: [0.058, 1.11],
	atlanta: [0.07, 1.03],
	orlando: [0.087, 1.12],
	memphis: [0.087, 1.44],
	brooklyn: [0.056, 1.68],
	washington: [0.07, 0.75],
	neworleans: [0.089, 1.2],
	utah: [0.074, 0.99],
	portland: [0.078, 1.18],
	sacramento: [0.07, 1.07],
	clippers: [0.063, 0.9],
	foster: [0.081, 0.9],
	spanos: [0.08, 1.04],
	college1: [0.08, 1.28],
	college2: [0.077, 0.81],
	college3: [0.06, 1],
	"college3-dome": [0.077, 1.32],
	college4: [0.055, 1.05],
	redbird: [0.086, 0.88],
	chaifetz: [0.1, 0.92],
	cameron: [0.049, 1.06],
	robins: [0.074, 1.12],
	reilly: [0.06, 1.01],
	reese: [0.077, 0.97],
	smith: [0.115, 1.07],
	gersten: [0.137, 1.02],
	levien: [0.107, 1],
	hammel: [0.113, 1],
	kirby: [0.112, 1],
	deanDome: [0.125, 1.28],
	allen: [0.068, 1.08],
	assembly: [0.085, 0.96],
	wireless: [0.113, 1.07],
	mckale: [0.077, 0.99],
	breslin: [0.094, 1.05],
	pauley: [0.097, 1.07],
	boling: [0.045, 1.09],
	gampel: [0.076, 1.08],
	mccarthey: [0.078, 1.05],
	finneran: [0.069, 1.1],
	budWalton: [0.064, 1.1],
	riverfront: [0.081, 1.07],
	prairie: [0.079, 1.1],
	fertitta: [0.06, 1.1],
	moody: [0.076, 1.1],
	crisler: [0.116, 1.1],
	neville: [0.078, 1.1],
	hilton: [0.101, 1.1],
	coleman: [0.116, 1.1],
	lubbock: [0.111, 1.1],
	marriott: [0.058, 1.1],
	jpj: [0.105, 1.1],
	omaha: [0.08, 1.1],
	oconnell: [0.05, 1.15],
	xfinity: [0.05, 1.17],
	schott: [0.05, 1.03],
	carver: [0.05, 1.05],
	knight: [0.05, 1.05],
	hinkle: [0.05, 0.91],
};
// (The middle building's; what the game's own floor shows with nothing done.)
const DOWN_MIDDLE = 0.072;
const FLOOR_SHOWS = 1.02;
// (Nobody down there in the dark, nor lit like the players. A floor never so
// light that the uniforms on it are darker than it is.)
const DOWN_TURNED = [0.7, 1.4] as const;
const FLOOR_TURNED = [0.7, 1.18] as const;
const within = (x: number, [least, most]: readonly [number, number]) =>
	Math.min(most, Math.max(least, x));
// (`floor` is on the picture as it is shown, not on the light in it.)
export type DownLight = { seats: number; floor: number };
export const downLight = (
	tv: readonly [number, number] | undefined,
): DownLight =>
	tv
		? {
				seats: within((tv[0] / DOWN_MIDDLE) ** (1 / SHOWS.power), DOWN_TURNED),
				floor: within(tv[1] / FLOOR_SHOWS, FLOOR_TURNED) ** (1 / 2.2),
			}
		: { seats: 1, floor: 1 };
