import { COLLEGE_CONFERENCES } from "./collegeSchools.ts";

// A school's logo: its own (a Team Info-style import's), or the letter mark
// built for it (public/img/college, tools/college-logos/make_logos.py) while
// it keeps its built-in abbreviation.

const BUILT_IN = new Set(
	COLLEGE_CONFERENCES.flatMap((conf) => conf.schools.map((s) => s.abbrev)),
);

export const schoolLogo = (s: { abbrev: string; imgURL?: string }) =>
	s.imgURL ||
	(BUILT_IN.has(s.abbrev) ? `/img/college/${s.abbrev}.svg` : undefined);
