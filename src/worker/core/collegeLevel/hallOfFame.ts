import { schoolTid } from "../../../common/college.ts";
import { decodeStatsRow } from "../../../common/collegeBox.ts";
import type { CollegeStatsRow } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import { g, logEvent } from "../../util/index.ts";
import { league } from "../index.ts";
import { getPlayerCollegeStats, getSchoolSeason } from "./read.ts";

// THE COLLEGE HALL OF FAME (Alex's stage 24 card). A player goes in when his
// college career ends (to the draft, or out of eligibility) if it was a
// great one: national awards, national titles won as a regular, a big
// career scoring total. Like the real one, it's choosy - a few players a
// year. Inductees are kept in order in g.collegeHof, and the induction goes
// on his award list, with the news, as the pros' does.

export const COLLEGE_HOF_AWARD = "Inducted into the College Hall of Fame";

const AWARD_POINTS: Record<string, number> = {
	"College Player of the Year": 4,
	"First Team All-America": 2,
	"Second Team All-America": 1,
	"Third Team All-America": 0.5,
	"College Defensive Player of the Year": 1,
};
// (The national tournament's; the conference tournaments' and events' are
// "... MVP".)
const MOP_POINTS = 1.5;
const TITLE_POINTS = 1;
// Minutes a game to count as one of the title team's regulars.
const TITLE_MPG = 15;
const POINTS_BY_CAREER_PTS: [number, number][] = [
	[2500, 2],
	[2000, 1],
];
export const COLLEGE_HOF_THRESHOLD = 4;

export const collegeHofScore = async (
	p: Pick<Player, "awards">,
	rows: CollegeStatsRow[],
) => {
	let score = 0;
	for (const { type } of p.awards) {
		if (type === undefined) {
			continue;
		}
		if (type.endsWith(" Most Outstanding Player")) {
			score += MOP_POINTS;
		} else {
			score += AWARD_POINTS[type] ?? 0;
		}
	}

	let pts = 0;
	for (const row of rows) {
		const line = decodeStatsRow(row);
		pts += line.pts;
		if (line.gp > 0 && line.min / line.gp >= TITLE_MPG) {
			const ss = await getSchoolSeason(row.sid, row.season);
			if (ss?.tourneyRoundsWon === 6) {
				score += TITLE_POINTS;
			}
		}
	}
	for (const [min, points] of POINTS_BY_CAREER_PTS) {
		if (pts >= min) {
			score += points;
			break;
		}
	}
	return score;
};

// Players whose college careers just ended (season.ts collegeSeasonEnd):
// the great ones go in. Their award lists change (the caller saves them).
export const inductCollegeHof = async (season: number, players: Player[]) => {
	const hof = [...(g.get("collegeHof") ?? [])];
	const already = new Set(hof);
	for (const p of players) {
		if (already.has(p.pid)) {
			continue;
		}
		const rows = await getPlayerCollegeStats(p.pid);
		if (rows.length === 0) {
			continue;
		}
		if ((await collegeHofScore(p, rows)) < COLLEGE_HOF_THRESHOLD) {
			continue;
		}
		hof.push(p.pid);
		p.awards.push({ season, type: COLLEGE_HOF_AWARD });
		await logEvent({
			type: "collegeHallOfFame",
			text: "",
			college: { pos: p.ratings.at(-1)?.pos ?? "" },
			showNotification: false,
			pids: [p.pid],
			// (Every school he played for.)
			tids: [...new Set(rows.map((row) => schoolTid(row.sid)))],
			score: 20,
		});
	}
	if (hof.length > already.size) {
		await league.setGameAttributes({ collegeHof: hof });
	}
};
