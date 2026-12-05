import g from "./g.ts";

// Where pro pages name a player's college (the "college" attr, Colleges,
// "Best Players From", trivia): the school he left for the draft, by its
// full name. p.college keeps only the school's name ("Badgers"), which
// schools can share and which School Info can rename. undefined for a
// college-level player who hasn't left for the draft (still in school,
// committed out of high school, or done without ever reaching the pros):
// he isn't on the pro side.
export const proCollege = (p: {
	college?: string;
	school?: { sid: number; exit?: string };
}): { name: string; sid?: number } | undefined => {
	const plain = { name: p.college && p.college !== "" ? p.college : "None" };
	if (!p.school || !g.get("collegeLevel")) {
		return plain;
	}
	if (p.school.exit !== "draft") {
		return undefined;
	}
	const s = g.get("schoolInfoCache")[p.school.sid];
	return s ? { name: `${s.region} ${s.name}`, sid: p.school.sid } : plain;
};
