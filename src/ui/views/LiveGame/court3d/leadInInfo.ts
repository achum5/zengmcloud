import { schoolConfWL } from "../../../../common/collegeTypes.ts";
import { leadInCardsOf } from "../../../../common/leadInCards.ts";
import type { ScoreBugStyle } from "../../../../common/types.ts";
import type { GameLeader } from "../../../../worker/views/liveGameInfo.ts";
import { helpers } from "../../../util/helpers.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { seriesLine } from "../gamecast/seriesLine.ts";
import { startersOf } from "./courtInput.ts";
import type {
	LeadInInfo,
	LeadInKey,
	LeadInStarter,
	LeadInTeam,
} from "./LeadIn.tsx";
import { bugTeamOf, standingOf } from "./Picture.tsx";

// WHAT THE BROADCAST'S LEAD-IN PUTS UP (see LeadIn.tsx), off the game's box
// score: the two teams, the game's own line, each side's starters and key
// man, the league's name and logo, and the broadcast's own bars, if it has
// any - the same over the 3D court's shots (Court3D.tsx) as over the build
// of the game on a phone (BuildShow.tsx).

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
	// Each side's man the lead-in is in close on: his line goes up only if
	// he's its key man.
	closeOn: readonly (number | undefined)[];
	// Each side's leading scorer going in, road first (see leadersOf).
	leaders: readonly [GameLeader, GameLeader] | undefined;
	college: boolean;
	leagueLogo?: string;
	collegeLeagueLogo?: string;
	leagueName?: string;
	// The broadcast picked to watch it on (see LocalBroadcasts): its bug -
	// and with it, its lead-in. (Undefined: the game's own; null: the
	// default.)
	scoreBug?: ScoreBugStyle | null;
};

// Each side's leading scorer going in, road first.
export const leadersOf = (
	boxScore: any,
): readonly [GameLeader, GameLeader] | undefined => {
	const ls: GameLeader[] | undefined = boxScore?.gamecast?.leaders;
	const bt = boxScore?.teams;
	const road = ls?.find((l) => l.tid === bt?.[1]?.tid);
	const homeL = ls?.find((l) => l.tid === bt?.[0]?.tid);
	return road && homeL ? ([road, homeL] as const) : undefined;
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
	closeOn,
	leaders,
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
	// Each side's key man, in close on him: his line going in.
	const keyOf = (side: 0 | 1): LeadInKey | undefined => {
		const l = leaders?.[side];
		if (!l || closeOn[side] !== l.pid || !(l.gp > 0)) {
			return undefined;
		}
		const p = roster.find((r) => r.pid === l.pid);
		const f = faceOf(l.pid);
		const per = (n: number) => n.toFixed(1);
		const cls = classes[l.pid];
		const hgt = f?.hgt;
		return {
			pid: l.pid,
			name: p?.name ?? l.name,
			jerseyNumber: f?.jerseyNumber ?? p?.jerseyNumber,
			sub: [
				cls ?? p?.pos,
				hgt ? `${Math.floor(hgt / 12)}'${Math.round(hgt) % 12}"` : undefined,
			]
				.filter(Boolean)
				.join(" "),
			label: boxScore?.playoffs ? "Playoffs" : "Season",
			stats: [
				[per(l.pts), "PPG"],
				[per(l.trb), "RPG"],
				[per(l.ast), "APG"],
			],
		};
	};
	const logo = college ? collegeLeagueLogo : leagueLogo;
	const teams: LeadInInfo["teams"] = [
		teamOf(away, bt?.[1], college ? confs[1] : undefined),
		teamOf(home, bt?.[0], college ? confs[0] : undefined),
	];
	// (The cards' names for the sides: a school's, a pro team's nickname.)
	const nameOf = (t: LeadInTeam | undefined) =>
		(college ? t?.region || t?.name : t?.name || t?.region) ?? t?.abbrev ?? "";
	const cards = leadInCardsOf(
		boxScore?.gamecast?.stories,
		[nameOf(teams[0]), nameOf(teams[1])],
		college,
	);
	const bars = leadInBarsOf(boxScore, scoreBug);
	const site = boxScore?.leadIn?.site;
	return {
		level: college ? "college" : "pro",
		teams,
		title,
		...(cards.length > 0 ? { cards } : {}),
		starters: [menOf(away), menOf(home)],
		keys: [keyOf(0), keyOf(1)],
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
