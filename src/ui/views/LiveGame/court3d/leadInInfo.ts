import { schoolSideSid } from "../../../../common/college.ts";
import { schoolConfWL } from "../../../../common/collegeTypes.ts";
import {
	leadInCardsOf,
	type StarLine,
} from "../../../../common/leadInCards.ts";
import type { ScoreBugStyle } from "../../../../common/types.ts";
import { helpers } from "../../../util/helpers.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { seriesLine } from "../gamecast/seriesLine.ts";
import { startersOf } from "./courtInput.ts";
import type {
	LeadInInfo,
	LeadInStar,
	LeadInStarter,
	LeadInTeam,
} from "./LeadIn.tsx";
import { bugTeamOf, standingOf } from "./Picture.tsx";

// WHAT THE BROADCAST'S LEAD-IN PUTS UP (see LeadIn.tsx), off the game's box
// score: the two teams, the game's own line, each side's starters and star,
// the league's name and logo, and the broadcast's own bars, if it has
// any - the same over the 3D court's shots (Court3D.tsx) as before there is a
// court to show (LeadInFront.tsx).

const SHORT_NAME = 5;
// (A figure's label under a man's name, where there's little room.)
const SHORT: Record<string, string> = {
	Points: "PTS",
	Rebounds: "REB",
	Assists: "AST",
	"Field goal %": "FG%",
	"Three-point %": "3P%",
	Steals: "STL",
	Blocks: "BLK",
	Height: "HT",
	Age: "AGE",
};

export type LeadInInputs = {
	boxScore: any;
	// Display order: away, home.
	away: any;
	home: any;
	roster: { pid: number; name: string; jerseyNumber?: string; pos?: string }[];
	// A man's face and build, once in (see useFaces).
	faceOf: (pid: number) => PlayerFace | undefined;
	// His headshot off his 3D man, once taken (see leadInHeads.ts).
	headshots: Record<number, string>;
	// A star's picture for his card, once taken.
	portraits: Record<number, string>;
	// Each side's man the lead-in is in close on, road first.
	closeOn: readonly (number | undefined)[];
	college: boolean;
	leagueLogo?: string;
	collegeLeagueLogo?: string;
	leagueName?: string;
	// The broadcast picked to watch it on (see LocalBroadcasts): its bug -
	// and with it, its lead-in. (Undefined: the game's own; null: the
	// default.)
	scoreBug?: ScoreBugStyle | null;
};

// Each side's star, road first (see worker/views/leadInStars.ts).
export const starsOf = (
	boxScore: any,
): readonly [StarLine | undefined, StarLine | undefined] => {
	const ls: (StarLine | undefined)[] | undefined = boxScore?.gamecast?.stars;
	const of = (tid: unknown) =>
		ls?.find((l) => l !== undefined && l.tid === tid);
	return [of(boxScore?.teams?.[1]?.tid), of(boxScore?.teams?.[0]?.tid)];
};

// The broadcast's own bars (see LeadInBars): a national network's, or the
// bug's it is watched on - a team's own broadcast's.
export const leadInBarsOf = (
	boxScore: any,
	scoreBug: ScoreBugStyle | null | undefined,
) =>
	boxScore?.leadInBars ??
	(scoreBug === undefined
		? (boxScore?.scoreBug as ScoreBugStyle | null | undefined)
		: scoreBug
	)?.leadIn;

export const leadInInfoOf = ({
	boxScore,
	away,
	home,
	roster,
	faceOf,
	headshots,
	portraits,
	closeOn,
	college,
	leagueLogo,
	collegeLeagueLogo,
	leagueName,
	scoreBug,
}: LeadInInputs): LeadInInfo => {
	const bt = boxScore?.teams;
	const info = boxScore?.gamecast;
	const confs: (string | undefined)[] = boxScore?.leadIn?.confs ?? [];
	const classes: Record<number, string> = boxScore?.leadIn?.classes ?? {};
	// (A pro team's place: "3rd West" - its place, "3rd", in its
	// conference, "West".)
	const standing = (tid: number | undefined) =>
		college ? undefined : standingOf(info, tid);
	const placeOf = (tid: number | undefined) => {
		const st = standing(tid);
		return st ? `${helpers.ordinal(st.rank)} ${st.conf}` : undefined;
	};
	const teamOf = (t: any, b: any, conf: string | undefined): LeadInTeam => {
		const bug = bugTeamOf(t, 0, b);
		return {
			abbrev: bug?.abbrev,
			region: bug?.region,
			name: bug?.name,
			colors: bug?.colors,
			imgURL: bug?.imgURL,
			imgURLSmall: bug?.imgURLSmall,
			record: bug?.record,
			// (Its Top 25 rank - a tournament game: its seed.)
			...(typeof b?.seed === "number"
				? { rank: b.seed }
				: typeof b?.rank === "number"
					? { rank: b.rank }
					: {}),
			...(conf ? { conf } : {}),
			// ("14-2 (5-0)": a school's conference record going in, a pro
			// team's place.)
			...(college
				? b && schoolConfWL(b)
					? { confRecord: schoolConfWL(b) }
					: {}
				: placeOf(b?.tid)
					? {
							place: placeOf(b?.tid),
							ord: helpers.ordinal(standing(b?.tid)!.rank),
							group: standing(b?.tid)!.conf,
						}
					: {}),
		};
	};
	const menOf = (t: any): LeadInStarter[] =>
		startersOf(t).map((pid) => {
			const p = roster.find((r) => r.pid === pid);
			const f = faceOf(pid);
			return {
				pid,
				name: p?.name ?? "",
				jerseyNumber: f?.jerseyNumber ?? p?.jerseyNumber,
				cls: classes[pid],
				...(p?.pos ? { pos: p.pos } : {}),
				...(headshots[pid] ? { head: headshots[pid] } : {}),
				hgt: f?.hgt,
				face: f?.face,
				imgURL: f?.imgURL,
				colors: f?.colors,
				jersey: f?.jersey,
				season: f?.season,
				...(f?.tid !== undefined ? { tid: f.tid } : {}),
			};
		});
	// Over the bar: a college game's own line (its conference, event or
	// round - see the college score bug's), else its conference, or none; a
	// pro playoff game's series.
	const real =
		bt?.[0] &&
		bt?.[1] &&
		bt[0].tid >= 0 &&
		bt[1].tid >= 0 &&
		!boxScore?.exhibition;
	const title: string = college
		? boxScore?.bugLine ||
			(confs[0] && confs[0] === confs[1]
				? `${confs[0]} play`
				: "Non-conference")
		: ((real && boxScore?.playoffs
				? seriesLine(info, true, [bt[1], bt[0]])
				: undefined) ?? (boxScore?.playoffs ? "Playoffs" : ""));
	// Each side's star, in close on him and on his own card: what he has done
	// going in - who he is, for a man nothing says that of.
	const lines = starsOf(boxScore);
	// ("3rd in NBA": a league with a short name to say.)
	const among =
		!college && leagueName && leagueName.length <= SHORT_NAME
			? ` in ${leagueName}`
			: "";
	// (Where he stands highest of all, said in words: "Leads NBA in points",
	// "3rd in NBA in rebounds".)
	const HIGH = 10;
	const placeWords = (rows: StarLine["rows"]) => {
		const [best] = rows
			.filter((r) => r.rank !== undefined && r.rank <= HIGH)
			.sort((a, b) => a.rank! - b.rank!);
		return best
			? `${helpers.ordinal(best.rank!)}${among} in ${best.label.toLowerCase()}`
			: undefined;
	};
	const lateOf = (line: StarLine): LeadInStar["lately"] => {
		const note = line.lately?.note ?? placeWords(line.rows);
		const figs =
			line.lately?.figs ??
			line.rows.flatMap(({ label, v }) =>
				SHORT[label] ? [{ v, label: SHORT[label] }] : [],
			);
		const label = line.lately?.label ?? line.label;
		return figs.length > 0 || note
			? {
					...(label ? { label } : {}),
					figs,
					...(note ? { note } : {}),
				}
			: undefined;
	};
	const starOf = (side: 0 | 1): LeadInStar | undefined => {
		const pid = closeOn[side];
		if (pid === undefined) {
			return undefined;
		}
		const p = roster.find((r) => r.pid === pid);
		const f = faceOf(pid);
		const line = lines[side]?.pid === pid ? lines[side] : undefined;
		const late = line ? lateOf(line) : undefined;
		const cls = classes[pid];
		const hgt = f?.hgt;
		const jerseyNumber = f?.jerseyNumber ?? p?.jerseyNumber;
		const pos = p?.pos;
		return {
			pid,
			name: p?.name ?? line?.name ?? "",
			...(jerseyNumber ? { jerseyNumber } : {}),
			sub: [pos, cls].filter(Boolean).join(" "),
			...(line?.label ? { label: line.label } : {}),
			...(late ? { lately: late } : {}),
			rows: line
				? line.rows.map(({ label, v, rank }) => ({
						label,
						v,
						...(rank !== undefined
							? { note: `${helpers.ordinal(rank)}${among}` }
							: {}),
					}))
				: [
						...(pos ? [{ label: "Position", v: pos }] : []),
						...(hgt
							? [
									{
										label: "Height",
										v: `${Math.floor(hgt / 12)}'${Math.round(hgt) % 12}"`,
									},
								]
							: []),
						...(jerseyNumber ? [{ label: "Number", v: jerseyNumber }] : []),
					],
			...(portraits[pid] ? { portrait: portraits[pid] } : {}),
			...(headshots[pid] ? { head: headshots[pid] } : {}),
			face: f?.face,
			imgURL: f?.imgURL,
			colors: f?.colors,
			jersey: f?.jersey,
			season: f?.season,
			...(f?.tid !== undefined ? { tid: f.tid } : {}),
		};
	};
	const logo = college ? collegeLeagueLogo : leagueLogo;
	const teams: LeadInInfo["teams"] = [
		teamOf(away, bt?.[1], college ? confs[1] : undefined),
		teamOf(home, bt?.[0], college ? confs[0] : undefined),
	];
	// (The cards' names for the sides: a school's, a pro team's nickname.)
	const nameOf = (t: LeadInTeam | undefined, b: any) =>
		(schoolSideSid(b) !== undefined
			? t?.region || t?.name
			: t?.name || t?.region) ??
		t?.abbrev ??
		"";
	const cards = leadInCardsOf(
		info?.stories,
		[nameOf(teams[0], bt?.[1]), nameOf(teams[1], bt?.[0])],
		college ? undefined : info?.standings,
	);
	const bars = leadInBarsOf(boxScore, scoreBug);
	const site = boxScore?.leadIn?.site;
	return {
		level: college ? "college" : "pro",
		teams,
		title,
		...(cards.length > 0 ? { cards } : {}),
		starters: [menOf(away), menOf(home)],
		stars: [starOf(0), starOf(1)],
		...(logo ? { leagueLogo: logo } : {}),
		...(!college && leagueName ? { leagueName } : {}),
		// Where it's played (a network's bars write it; the game's own bar
		// too, under the teams).
		...(site ? { site } : {}),
		// (Its broadcast's own bars - see LeadInBar.tsx.)
		...(bars
			? {
					bars,
					barTitle: boxScore?.leadInTitle ?? (college ? "" : title),
				}
			: {}),
	};
};
