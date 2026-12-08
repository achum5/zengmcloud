// WHAT THE COLLEGE LEVEL'S PAGES, POLL AND NATIONAL AWARDS ARE CALLED, and
// their logos. The game's own names are plain ones (Alex 12-04: no real
// names built in); a School Info file can give each its real name and logo
// (its `brands`, put on as the game attribute collegeBrands by
// collegeLevel/schoolInfo.ts): Power Rankings (the efficiency ratings) as
// the real ratings site, the Projected Bracket as the real bracket forecast,
// the Top 25 as the real media poll, the national awards as the real
// trophies.

export const COLLEGE_BRAND_NAMES = {
	efficiencyRatings: "Power Rankings",
	bracketology: "Projected Bracket",
	top25: "Top 25",
	classRankings: "Class Rankings",
	hallOfFame: "College Hall of Fame",
	// The national awards, by their short names (collegeLevel/awards.ts
	// NATIONAL_AWARDS) in lower case.
	poy: "Player of the Year",
	dpoy: "Defensive Player of the Year",
	foy: "Freshman of the Year",
	smoy: "Sixth Man of the Year",
	mip: "Most Improved Player",
	aa: "All-America",
	def: "All-Defensive",
	af: "All-Freshman",
} as const;

export type CollegeBrandKey = keyof typeof COLLEGE_BRAND_NAMES;
export const COLLEGE_BRAND_KEYS = Object.keys(
	COLLEGE_BRAND_NAMES,
) as CollegeBrandKey[];

export type CollegeBrand = { name?: string; imgURL?: string };
export type CollegeBrands = Partial<Record<CollegeBrandKey, CollegeBrand>>;

export const collegeBrandName = (
	brands: CollegeBrands | undefined,
	key: CollegeBrandKey,
) => brands?.[key]?.name || COLLEGE_BRAND_NAMES[key];

export const collegeBrandLogo = (
	brands: CollegeBrands | undefined,
	key: CollegeBrandKey,
) => brands?.[key]?.imgURL || undefined;

// A page titled by a brand with a logo shows the logo as its title, with
// the words of the name the logo doesn't say after it. A logo's picture is
// named for what it says: kenpom.png is all of "KenPom" (logo alone),
// ap.png the "AP" of "AP Top 25" (logo, then "Top 25"); a name it doesn't
// start with follows it whole (espn.png, then "Bracketology").
export const collegeBrandTitleText = (name: string, imgURL: string) => {
	const file = imgURL.split(/[#?]/)[0]!.split("/").pop() ?? "";
	const said = file
		.replace(/\.[\da-z]+$/i, "")
		.toLowerCase()
		.replace(/[^\da-z]/g, "");
	if (said === "") {
		return name;
	}
	let matched = 0;
	let i = 0;
	for (; i < name.length && matched < said.length; i++) {
		const c = name[i]!.toLowerCase();
		if (!/[\da-z]/.test(c)) {
			continue;
		}
		if (c !== said[matched]) {
			return name;
		}
		matched += 1;
	}
	// (Only whole words: "AP" isn't the start of "APR Rankings".)
	if (matched < said.length || /[\da-z]/i.test(name[i] ?? "")) {
		return name;
	}
	return name.slice(i).replace(/^[^\da-z]+/i, "");
};

// Only the keys the game knows, each with a name or a logo; undefined if
// none.
export const collegeBrandsOf = (raw: unknown): CollegeBrands | undefined => {
	if (!raw || typeof raw !== "object") {
		return;
	}
	const out: CollegeBrands = {};
	for (const key of COLLEGE_BRAND_KEYS) {
		const entry = (raw as Record<string, unknown>)[key];
		if (!entry || typeof entry !== "object") {
			continue;
		}
		const { name, imgURL } = entry as Record<string, unknown>;
		const brand: CollegeBrand = {};
		if (typeof name === "string" && name.trim() !== "") {
			brand.name = name.trim();
		}
		if (typeof imgURL === "string" && imgURL.trim() !== "") {
			brand.imgURL = imgURL.trim();
		}
		if (brand.name !== undefined || brand.imgURL !== undefined) {
			out[key] = brand;
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

// A national award's name (an awards row's, by its short name; a
// conference's own awards keep theirs).
export const collegeAwardBrandName = (
	brands: CollegeBrands | undefined,
	award: { shortName: string; name: string; group?: unknown },
) => {
	if (award.group !== undefined) {
		return award.name;
	}
	const key = award.shortName.toLowerCase();
	return Object.hasOwn(COLLEGE_BRAND_NAMES, key)
		? brands?.[key as CollegeBrandKey]?.name || award.name
		: award.name;
};

// A college award on a player's own list (collegeLevel/awards.ts
// collegePlayerAwardAs, hallOfFame.ts) as it's shown: the national ones by the
// file's names. The list keeps the game's names (common/college.ts
// collegeAwardShort reads them).
const PLAYER_AWARD_KEYS: Record<string, CollegeBrandKey> = {
	"College Player of the Year": "poy",
	"College Defensive Player of the Year": "dpoy",
	"College Freshman of the Year": "foy",
	"College Sixth Man of the Year": "smoy",
	"College Most Improved Player": "mip",
	"All-America": "aa",
	"College All-Defensive": "def",
	"All-Freshman": "af",
};
export const collegeAwardTypeShown = (
	brands: CollegeBrands | undefined,
	type: string,
) => {
	if (!brands) {
		return type;
	}
	const own = PLAYER_AWARD_KEYS[type];
	if (own) {
		return brands[own]?.name || type;
	}
	const team = /^(\w+ Team) (.+)$/.exec(type);
	const teamKey = team ? PLAYER_AWARD_KEYS[team[2]!] : undefined;
	if (team && teamKey && brands[teamKey]?.name) {
		return `${team[1]} ${brands[teamKey].name}`;
	}
	if (type === "Inducted into the College Hall of Fame" && brands.hallOfFame) {
		return brands.hallOfFame.name
			? `Inducted into the ${brands.hallOfFame.name}`
			: type;
	}
	return type;
};
