// The college level's awards (collegeLevel/awards.ts): their short names,
// names, and the names their winners' own lists keep them under. Data only,
// so the sportsbook's lines can read them as they load.

export const NATIONAL_AWARDS = {
	poy: {
		shortName: "POY",
		name: "Player of the Year",
		playerAward: "College Player of the Year",
	},
	dpoy: {
		shortName: "DPOY",
		name: "Defensive Player of the Year",
		playerAward: "College Defensive Player of the Year",
	},
	foy: {
		shortName: "FOY",
		name: "Freshman of the Year",
		playerAward: "College Freshman of the Year",
	},
	smoy: {
		shortName: "SMOY",
		name: "Sixth Man of the Year",
		playerAward: "College Sixth Man of the Year",
	},
	mip: {
		shortName: "MIP",
		name: "Most Improved Player",
		playerAward: "College Most Improved Player",
	},
	mop: {
		shortName: "MOP",
		name: "Most Outstanding Player",
	},
	// Each conference tournament's MVP (grouped by conference), as BBGM's
	// conference finals MVPs.
	ctmvp: {
		shortName: "CTMVP",
		name: "Conference Tournament MVP",
	},
	aa: {
		shortName: "AA",
		name: "All-America",
		playerAward: "All-America",
	},
	def: {
		shortName: "DEF",
		name: "All-Defensive",
		playerAward: "College All-Defensive",
	},
	af: {
		shortName: "AF",
		name: "All-Freshman",
		playerAward: "All-Freshman",
	},
	cpoy: {
		shortName: "CPOY",
		name: "Player of the Year",
	},
	alc: {
		shortName: "ALC",
		name: "All-Conference",
	},
} as const;
