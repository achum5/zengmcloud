import { hash01 } from "../../../../../common/tipTimes.ts";

// THE LIGHT OVER A CITY: where the sun is at the game's own tip (its date,
// its hour, the city's place on the map), and what that does to the sky, the
// air and the streets.

export type V3 = [number, number, number];

const RAD = Math.PI / 180;

// The sun's way (x east, y north, z up) over a place at a moment (UTC ms):
// the usual low-precision almanac, good to a hundredth of a degree.
export const sunAt = (ms: number, lat: number, lon: number): V3 => {
	const d = ms / 86_400_000 - 10_957.5;
	const g = (357.529 + 0.985_600_28 * d) * RAD;
	const l =
		(280.459 +
			0.985_647_36 * d +
			1.915 * Math.sin(g) +
			0.02 * Math.sin(2 * g)) *
		RAD;
	const e = 23.439 * RAD;
	const ra = Math.atan2(Math.cos(e) * Math.sin(l), Math.cos(l));
	const dec = Math.asin(Math.sin(e) * Math.sin(l));
	const lst = (280.460_61 + 360.985_647_366 * d + lon) * RAD;
	const h = lst - ra;
	const p = lat * RAD;
	return [
		-Math.cos(dec) * Math.sin(h),
		Math.sin(dec) * Math.cos(p) - Math.cos(dec) * Math.sin(p) * Math.cos(h),
		Math.sin(dec) * Math.sin(p) + Math.cos(dec) * Math.cos(p) * Math.cos(h),
	];
};

export type Weather = {
	// 0 clear to 1 overcast.
	cloud: number;
	rain: number;
	snow: number;
	// Snow lying.
	lying: number;
	// Low fog.
	fog: number;
};
export const FINE: Weather = {
	cloud: 0.25,
	rain: 0,
	snow: 0,
	lying: 0,
	fog: 0,
};

// A CITY'S OWN YEAR (its file's `climate`): the mean temperature (C), what
// falls (mm a day), cloud and snow lying (shares), January to December.
export type Month = readonly [number, number, number, number];
export type Climate = readonly Month[];

const DAY_MS = 86_400_000;
const YEAR_DAYS = 365.2425;
const clamp01 = (v: number) => Math.min(1, Math.max(0, v));

// The year on a day of it: each month's numbers are its middle's, a day
// between two of them between the two.
export const climateAt = (climate: Climate, ms: number): Month => {
	const x = ((ms / DAY_MS / YEAR_DAYS) % 1) * 12 - 0.5 + 12;
	const a = climate[Math.floor(x) % 12]!;
	const b = climate[(Math.floor(x) + 1) % 12]!;
	const u = x % 1;
	const at = (k: 0 | 1 | 2 | 3) => a[k] + (b[k] - a[k]) * u;
	return [at(0), at(1), at(2), at(3)];
};

export type Season = {
	// Its trees: 0 bare to 1 in leaf, and how far those leaves have turned.
	leaves: number;
	turned: number;
	// Its lawns: 0 straw to 1 green.
	lawns: number;
};

// THE SEASON, off its own year: in spring its trees are bare below a few
// degrees and full by 13; in fall they stay full, turn from about 13 down,
// and are let go of between 8 and 5 (New York's in the middle of November,
// Minneapolis's a month before). Where no month is cold they stay green.
export const seasonOf = (climate: Climate, ms: number): Season => {
	const [temp] = climateAt(climate, ms);
	const fall =
		climateAt(climate, ms + 15 * DAY_MS)[0] <
		climateAt(climate, ms - 15 * DAY_MS)[0];
	const winter = clamp01((10 - Math.min(...climate.map((m) => m[0]))) / 8);
	const leaves = clamp01(fall ? (temp - 5) / 3.5 : (temp - 4) / 9);
	return {
		leaves: 1 - winter * (1 - leaves),
		turned: fall ? winter * clamp01((13.5 - temp) / 5) : 0,
		// (Straw too where the month before was dry: California's in summer.)
		lawns: Math.min(
			1 - winter * (1 - clamp01(temp / 8)),
			0.35 + 0.65 * clamp01(climateAt(climate, ms - 30 * DAY_MS)[1] / 0.8),
		),
	};
};

// Which night it is there (days since 1970), and the hour of it, by its own
// sun: an hour or so off its clocks at most. (A night runs on past midnight.)
export const nightAt = (ms: number, lon: number) => {
	const local = ms / DAY_MS + lon / 360;
	const night = Math.floor(local - 4 / 24);
	return { night, hour: (local - night) * 24 };
};

// Draws from 0 to 1, the same for the same city's same night - or the same
// spell of nights, for what goes on for days.
export type Draw = (k: number, nights?: number) => number;
const SPELL = 5;

// THE NIGHT'S WEATHER: one drawn off the city's own year. (Its share of
// hours with something falling, near enough: this much for each mm a day.)
const WET = 0.034;
export const weatherOf = (
	[temp, mm, cloudy, white]: Month,
	fogs: number,
	draw: Draw,
): Weather => {
	const c = Math.min(0.95, Math.max(0.05, cloudy));
	const cloud = draw(1) ** ((1 - c) / c);
	// (Cold and warm come in spells; snow that has fallen lies through one.)
	const spell = temp + (draw(2, SPELL) - 0.5) * 9;
	const t = spell + (draw(3) - 0.5) * 9;
	// (Twice the map's share: that is over its whole square, shade and
	// slope and street; a city is seen white more nights than that.)
	const lying =
		spell < 4 && draw(7, SPELL) < white * 2 ? 0.45 + 0.5 * draw(8, SPELL) : 0;
	if (draw(4) < Math.min(0.35, mm * WET)) {
		const much = 0.35 + 0.65 * draw(5);
		const snows = t <= 1;
		return {
			cloud: 0.88 + 0.12 * draw(6),
			rain: snows ? 0 : much,
			snow: snows ? much : 0,
			lying: snows ? Math.max(lying, 0.5 + 0.5 * draw(7)) : lying * 0.7,
			fog: 0,
		};
	}
	return {
		cloud,
		rain: 0,
		snow: 0,
		lying,
		fog: draw(9) < fogs ? 0.3 + 0.4 * draw(10) : 0,
	};
};
// The height snow lies from on the mountains (metres over the sea), of a time
// of year at `temp` in a city at `base`: it is 6.5 degrees colder a kilometre
// up.
export const snowFromOf = (temp: number, base: number) =>
	base + (Math.max(0, temp + 3) / 6.5) * 1000;

// Of its rooms, how many are lit at this hour (1: an ordinary evening's):
// its offices full as people leave them, emptying through the evening, fewer
// at a weekend; its homes filling till eight.
export const roomsLit = (night: number, hour: number): [number, number] => {
	const weekend = (night + 4) % 7 === 0 || (night + 4) % 7 === 6;
	return [
		(weekend ? 0.7 : 1) * lerp(1.35, 0.65, clamp01((hour - 17) / 5)),
		lerp(0.65, 1, clamp01((hour - 16.5) / 3)) *
			lerp(1, 0.75, clamp01((hour - 21.5) / 2)),
	];
};

// ALL OF IT, for a film of a city at a moment: the same wherever it is seen.
export type CityTime = {
	sunDir: V3;
	weather: Weather;
	season: Season;
	rooms: [number, number];
	// The height snow lies from out on the mountains (metres over the sea).
	snowFrom: number;
	seed: number;
};
export const timeOf = (
	head: {
		lat: number;
		lon: number;
		base: number;
		sky: { fog?: number };
		climate: Climate;
	},
	key: string,
	at: number,
): CityTime => {
	const { night, hour } = nightAt(at, head.lon);
	const draw: Draw = (k, nights = 1) =>
		hash01(
			"city",
			key,
			nights,
			// (Not every city's spells ending the same night.)
			Math.floor(night / nights + hash01("spell", key)),
			k,
		);
	const day = night * DAY_MS;
	const now = climateAt(head.climate, day);
	return {
		sunDir: sunAt(at, head.lat, head.lon),
		weather: weatherOf(now, head.sky.fog ?? 0, draw),
		season: seasonOf(head.climate, day),
		rooms: roomsLit(night, hour),
		snowFrom: snowFromOf(now[0], head.base),
		seed: draw(0),
	};
};

export type Light = {
	// Toward what lights it (the sun; at night, the moon), and its color.
	dir: V3;
	sun: V3;
	// The sky overhead and at the horizon away from the sun; what there is more
	// of toward it (up, or gone down), and which way that is (east, north).
	zenith: V3;
	horizon: V3;
	glow: V3;
	glowTo: [number, number];
	// How lit the city's own lights are, 0 to 1.
	night: number;
	// Their light come back down off the sky over it: more under cloud, and
	// more again with snow lying to send it up.
	town: V3;
	exposure: number;
	// Metres the air lets through (a third left).
	air: number;
};

// By the sun's height (degrees): [height, sun, zenith, horizon, glow, night,
// exposure].
const KEYS: [number, V3, V3, V3, V3, number, number][] = [
	[
		-18,
		[0, 0, 0],
		[0.0035, 0.007, 0.02],
		[0.014, 0.02, 0.042],
		[0, 0, 0],
		1,
		1.55,
	],
	[
		-9,
		[0, 0, 0],
		[0.009, 0.02, 0.06],
		[0.028, 0.044, 0.096],
		[0.22, 0.092, 0.03],
		1,
		1.5,
	],
	[
		-4.5,
		[0, 0, 0],
		[0.04, 0.075, 0.18],
		[0.105, 0.135, 0.24],
		[1.15, 0.46, 0.1],
		0.95,
		1.3,
	],
	[
		-1,
		[0.12, 0.04, 0.015],
		[0.1, 0.17, 0.35],
		[0.27, 0.28, 0.39],
		[1.75, 0.8, 0.2],
		0.65,
		1.1,
	],
	[
		3,
		[1.5, 0.72, 0.32],
		[0.15, 0.26, 0.5],
		[0.46, 0.47, 0.54],
		[1.5, 0.86, 0.36],
		0.25,
		1,
	],
	[
		10,
		[3.3, 2.2, 1.3],
		[0.16, 0.31, 0.62],
		[0.52, 0.61, 0.71],
		[0.62, 0.46, 0.28],
		0.04,
		0.86,
	],
	[
		30,
		[4.1, 3.5, 2.8],
		[0.13, 0.3, 0.66],
		[0.5, 0.64, 0.8],
		[0.2, 0.18, 0.14],
		0,
		0.74,
	],
	[
		90,
		[4.3, 3.9, 3.3],
		[0.12, 0.29, 0.68],
		[0.5, 0.65, 0.82],
		[0.15, 0.14, 0.12],
		0,
		0.7,
	],
];

const mix = (a: V3, b: V3, u: number): V3 => [
	a[0] + (b[0] - a[0]) * u,
	a[1] + (b[1] - a[1]) * u,
	a[2] + (b[2] - a[2]) * u,
];
const lerp = (a: number, b: number, u: number) => a + (b - a) * u;

export const lightOf = (sunDir: V3, w: Weather, clear = 1): Light => {
	const alt = Math.asin(Math.max(-1, Math.min(1, sunDir[2]))) / RAD;
	let k = 0;
	while (k < KEYS.length - 2 && alt > KEYS[k + 1]![0]) {
		k += 1;
	}
	const [a0, s0, z0, h0, g0, n0, e0] = KEYS[k]!;
	const [a1, s1, z1, h1, g1, n1, e1] = KEYS[k + 1]!;
	const u = Math.max(0, Math.min(1, (alt - a0) / (a1 - a0)));
	const grey = Math.max(0, (w.cloud - 0.55) / 0.45);
	const dull = (c: V3): V3 => {
		const l = c[0] * 0.3 + c[1] * 0.55 + c[2] * 0.15;
		return mix(c, [l * 0.95, l, l * 1.06], grey * 0.85);
	};
	const sun = mix(s0, s1, u).map((v) => v * (1 - grey * 0.94)) as V3;
	const night = Math.max(lerp(n0, n1, u), grey * 0.22);
	const back = night * (1 + 0.8 * w.cloud ** 2) * (1 + w.lying);
	// (Down: a moon, faint, over the shoulder.)
	const moon = alt < -2;
	const flat = Math.hypot(sunDir[0], sunDir[1]) || 1;
	return {
		dir: moon
			? [0.42, -0.5, 0.76]
			: [sunDir[0], sunDir[1], Math.max(0.035, sunDir[2])],
		sun: moon ? [0.012, 0.016, 0.026] : sun,
		zenith: mix(dull(mix(z0, z1, u)), dull(mix(h0, h1, u)), grey * 0.6),
		horizon: dull(mix(h0, h1, u)),
		glow: mix(g0, g1, u).map((v) => v * (1 - grey * 0.9)) as V3,
		glowTo: [sunDir[0] / flat, sunDir[1] / flat],
		night,
		town: [0.026 * back, 0.0205 * back, 0.0165 * back],
		exposure: lerp(e0, e1, u) * (1 + grey * 0.12),
		air:
			clear *
			lerp(
				lerp(42_000, 14_000, w.cloud * w.cloud),
				4200,
				Math.max(w.rain, w.snow) * 0.8,
			),
	};
};
