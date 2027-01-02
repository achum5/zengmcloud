import type { ReactNode, RefObject } from "react";
import {
	pictureBoxStyle,
	roomUnderPicture,
} from "../../../components/pictureControls.tsx";
import { schoolConfRecord } from "../../../../common/collegeTypes.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import type { ReplayLooks, ScoreBugStyle } from "../../../../common/types.ts";
import { helpers } from "../../../util/helpers.ts";
import { STARTING_NUM_TIMEOUTS } from "../../../../common/constants.ts";
import { bugDrawn } from "../../../../common/scoreBug.ts";
import { FaceLoader } from "./FaceLoader.tsx";
import { ScoreBug, type BugRefs } from "./ScoreBug.tsx";
import { CustomScoreBug, type CustomBugTeam } from "./CustomScoreBug.tsx";

// THE PICTURE ON THE PAGE, any sport's (see Court3D, Field3D): the box it
// is shown in - 16:9, or 4:3 on a phone so the players stay big - with each
// player's face asked for out of sight (a replay has that night's already:
// see useFaces), and in it the canvas the frames draw on, what is laid over
// it (see Overlays) and the score bug.

export const PictureBox = ({
	wrapRef,
	narrow,
	flush,
	roster,
	looksThen,
	season,
	lid,
	onFace,
	children,
}: {
	wrapRef: RefObject<HTMLDivElement | null>;
	narrow: boolean;
	flush?: boolean;
	roster: { pid: number }[];
	looksThen: ReplayLooks | undefined;
	season: number | undefined;
	lid: number | undefined;
	onFace: (pid: number, face: PlayerFace | null) => void;
	children: ReactNode;
}) => (
	<div
		ref={wrapRef}
		className={roomUnderPicture(flush)}
		style={{
			...pictureBoxStyle(narrow),
			containerType: "inline-size",
			isolation: "isolate",
		}}
	>
		{roster
			.filter((p) => !looksThen?.players[p.pid])
			.map((p) => (
				<FaceLoader
					key={p.pid}
					pid={p.pid}
					season={season}
					lid={lid}
					onFace={onFace}
				/>
			))}
		<style>
			{".court3d-caption .text-body-secondary { color: #c9c3d3 !important; }"}
		</style>
		{children}
	</div>
);

export const PictureCanvas = ({
	canvasRef,
	label,
	smooth,
}: {
	canvasRef: RefObject<HTMLCanvasElement | null>;
	label: string;
	// (Drawn as fine as the screen, or near it, by the graphics card - laid
	// on smoothly, not in blocks: see resolution.ts sizeCard.)
	smooth?: boolean;
}) => (
	<canvas
		ref={canvasRef}
		role="img"
		aria-label={label}
		style={{
			position: "absolute",
			inset: 0,
			width: "100%",
			height: "100%",
			imageRendering: smooth ? "auto" : "pixelated",
		}}
	/>
);

// Where a team stood in its conference at the tip, from the gamecast's
// standings - the conference by its first word, "Eastern" as "East".
export const standingOf = (
	info:
		| { standings?: { name: string; teams: { tid: number; rank: number }[] }[] }
		| undefined,
	tid: number | undefined,
): { rank: number; conf: string } | undefined => {
	for (const c of info?.standings ?? []) {
		const row = c.teams.find((t) => t.tid === tid);
		if (row) {
			const word = c.name.trim().split(/\s+/)[0] ?? "";
			return { rank: row.rank, conf: word.replace(/(?<=..)ern$/i, "") };
		}
	}
	return undefined;
};

// A side as the bug carries it: from its team (as the page has it), its
// points, and its box score team (its timeouts left, and its record where
// the game keeps one) - and where it stands, where that's known.
export const bugTeamOf = (
	t: any,
	pts: number,
	bt:
		| {
				tid?: number;
				timeouts?: number;
				startingTimeouts?: number;
				won?: number;
				lost?: number;
				tied?: number;
				otl?: number;
				rank?: number;
				seed?: number;
				wonConf?: number;
				lostConf?: number;
		  }
		| undefined,
	standing?: { rank: number; conf: string },
): CustomBugTeam | undefined =>
	t && {
		tid: bt?.tid,
		abbrev: t.abbrev,
		region: t.region,
		name: t.name,
		colors: t.colors,
		imgURL: t.imgURL,
		imgURLSmall: t.imgURLSmall,
		pts,
		timeouts: bt?.timeouts,
		startingTimeouts: bt?.startingTimeouts,
		record:
			typeof bt?.won === "number" && typeof bt?.lost === "number"
				? helpers.formatRecord({ ...bt, won: bt.won, lost: bt.lost })
				: undefined,
		// (A tournament game: its seed, as the tournament's broadcasts show.)
		top25: bt?.seed ?? bt?.rank,
		confRecord: bt ? schoolConfRecord(bt) : undefined,
		...standing,
	};

// A series line without its round, for a league's own bug: "Game 3 · BOS
// leads 2-1" (a play-in game's as it is).
export const shortSeries = (line: string | undefined) => {
	const parts = line?.split(" · ") ?? [];
	return parts.length > 1 && /^Game \d/.test(parts[1]!)
		? parts.slice(1).join(" · ")
		: line;
};

// THE SCORE BUG: the league's own, if it has one (see ScoreBugStyle), or
// the standard one - its clocks and marks written by the frames (see
// writeBug), and a playoff game's round and series across its top
// (`series` - the standard one's). `bugRef`: where it is, for what is kept
// clear of it.
export const GameBug = ({
	bugRef,
	own,
	away,
	home,
	quarter,
	late,
	series,
	day,
	refs,
	hidden,
	shotTitle,
}: {
	bugRef: RefObject<HTMLDivElement | null>;
	own: ScoreBugStyle | null | undefined;
	away: CustomBugTeam | undefined;
	home: CustomBugTeam | undefined;
	quarter: string;
	// The last two minutes or overtime (see finalStretchAt).
	late?: boolean;
	series?: string;
	// The game's weekday ("Tuesday"), if it has a date.
	day?: string;
	refs: BugRefs;
	hidden?: boolean;
	shotTitle?: string;
}) => {
	const bug = {
		hidden,
		away,
		home,
		quarter,
		totalTimeouts:
			home?.startingTimeouts ?? away?.startingTimeouts ?? STARTING_NUM_TIMEOUTS,
		refs,
	};
	return (
		<div ref={bugRef} style={{ display: "contents" }}>
			{bugDrawn(own) ? (
				<CustomScoreBug
					style={own}
					{...bug}
					late={late}
					series={shortSeries(series)}
					day={day}
				/>
			) : (
				<ScoreBug {...bug} series={series} shotTitle={shotTitle} />
			)}
		</div>
	);
};
