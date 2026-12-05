import { COLLEGE_CONFERENCES } from "./collegeSchools.ts";

// A school's logo: its own (School Info's, see collegeLevel/schoolInfo.ts),
// or the letter mark built for it (public/img/college,
// tools/college-logos/make_logos.py) while it keeps its built-in
// abbreviation.

// Built-in abbreviations, by sid (schools are made in this order, setup.ts
// makeSchools).
export const BUILT_IN_ABBREVS = COLLEGE_CONFERENCES.flatMap((conf) =>
	conf.schools.map((s) => s.abbrev),
);
const BUILT_IN = new Set(BUILT_IN_ABBREVS);

export const schoolLogo = (s: {
	sid?: number;
	abbrev: string;
	imgURL?: string;
}) => {
	if (s.imgURL) {
		return s.imgURL;
	}
	const builtIn =
		s.sid === undefined
			? BUILT_IN.has(s.abbrev)
			: BUILT_IN_ABBREVS[s.sid] === s.abbrev;
	return builtIn ? `/img/college/${s.abbrev}.svg` : undefined;
};
