// HIGH SCHOOLS for the college level's recruits (Alex 2026-12-07: every
// prospect comes from a high school, as pros came from colleges, spread like
// real life). Real ones only come from a file (the School Info part of Team
// Info names a list: collegeLevel/highSchools.ts); without one, made-up
// schools in the recruit's home state.

// Where a recruit went to high school. state: two letters.
export type HighSchool = {
	name: string;
	town?: string;
	state: string;
	// One of the game's own (no real list): a real one replaces it when a
	// list arrives (Apply School Info).
	madeUp?: true;
};

// A real list (bbgmhistoric college/high-schools.json): national prep
// programs [name, town, state, power] and every state's schools [name,
// town, boys in grades 9-12, power?]. Power: how often it turned out a
// McDonald's All-American (recent ones count more).
export type HighSchoolList = {
	version: 1;
	preps: [string, string, string, number][];
	states: Record<
		string,
		([string, string, number] | [string, string, number, number])[]
	>;
};

// Where D1 players are from: ESPN rosters 2022-23 to 2026-27, US-born
// players by home state (4,686 of them; bbgmhistoric
// college/high-schools/d1-hometown-states.csv).
export const D1_HOME_STATES: Record<string, number> = {
	TX: 414,
	CA: 405,
	NY: 260,
	FL: 245,
	GA: 232,
	NC: 224,
	IL: 220,
	PA: 182,
	OH: 177,
	MD: 165,
	VA: 151,
	NJ: 140,
	IN: 136,
	TN: 124,
	MI: 114,
	MA: 94,
	MO: 89,
	WI: 89,
	WA: 88,
	MN: 84,
	KY: 82,
	AZ: 76,
	AL: 71,
	SC: 69,
	LA: 67,
	UT: 63,
	OK: 59,
	CT: 57,
	CO: 49,
	MS: 48,
	IA: 45,
	AR: 45,
	OR: 42,
	NE: 41,
	NV: 37,
	DC: 36,
	KS: 35,
	ID: 18,
	SD: 17,
	RI: 16,
	WV: 15,
	DE: 13,
	NH: 10,
	ND: 9,
	ME: 8,
	NM: 8,
	HI: 7,
	AK: 5,
	MT: 3,
	WY: 1,
	VT: 1,
};

// "Montverde Academy (Montverde, FL)", "Cedar Ridge High School (KY)".
export const highSchoolText = (hs: HighSchool) =>
	`${hs.name} (${hs.town ? `${hs.town}, ` : ""}${hs.state})`;

const isRow = (row: unknown, n: number) =>
	Array.isArray(row) &&
	row.length >= n &&
	typeof row[0] === "string" &&
	typeof row[1] === "string";

// A list that checks out, or undefined.
export const parseHighSchoolList = (
	data: unknown,
): HighSchoolList | undefined => {
	if (typeof data !== "object" || data === null) {
		return undefined;
	}
	const { version, preps, states } = data as Record<string, unknown>;
	if (
		version !== 1 ||
		!Array.isArray(preps) ||
		typeof states !== "object" ||
		states === null
	) {
		return undefined;
	}
	if (!preps.every((row) => isRow(row, 4) && typeof row[3] === "number")) {
		return undefined;
	}
	for (const rows of Object.values(states)) {
		if (
			!Array.isArray(rows) ||
			!rows.every((row) => isRow(row, 3) && typeof row[2] === "number")
		) {
			return undefined;
		}
	}
	return data as HighSchoolList;
};
